package main

import (
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/garciaa047/inference-gateway/internal/balancer"
)

// ejectConfig says when to take a backend out of rotation after failed requests.
// A zero threshold turns ejection off.
type ejectConfig struct {
	threshold int           // consecutive 5xx responses that eject a backend
	duration  time.Duration // how long the first ejection lasts
	max       time.Duration // cap on the doubled ejection time
}

// ejector watches the responses of one backend and ejects it after threshold
// 5xx responses in a row. This catches a backend that answers health checks but
// fails real requests, and reacts faster than the next probe when it crashes.
// After an ejection ends the backend gets requests again; if it is ejected again
// before serving a successful one, the ejection lasts twice as long, up to max.
type ejector struct {
	backend *balancer.Backend
	cfg     ejectConfig
	now     func() time.Time

	mu        sync.Mutex
	fails     int
	ejections int       // ejections since the last success, sets the backoff
	until     time.Time // end of the current ejection
}

func newEjector(b *balancer.Backend, cfg ejectConfig) *ejector {
	return &ejector{backend: b, cfg: cfg, now: time.Now}
}

// record counts one finished request by its status code. A request the client
// gave up on says nothing about the backend, so it is neither a failure nor a
// success; counting it as a success would let a hung backend reset its count.
func (e *ejector) record(status int) {
	if status == statusClientClosed {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	if status < 500 {
		e.fails = 0
		if !now.Before(e.until) {
			e.ejections = 0 // a success after re-admission, not one left over from before
		}
		return
	}
	if now.Before(e.until) {
		return // already ejected; requests still in flight don't count
	}
	e.fails++
	if e.fails < e.cfg.threshold {
		return
	}
	e.fails = 0
	d := e.backoff()
	e.ejections++
	e.until = now.Add(d)
	e.backend.EjectUntil(e.until)
	slog.Warn("backend ejected", "backend", e.backend.URL.Redacted(), "for", d, "after_errors", e.cfg.threshold, "ejections", e.ejections)
}

// backoff is how long the next ejection lasts: duration, doubled for each
// ejection since the last success, capped at max.
func (e *ejector) backoff() time.Duration {
	d := e.cfg.duration
	for i := 0; i < e.ejections && d < e.cfg.max; i++ {
		d *= 2
	}
	if e.cfg.max > 0 && d > e.cfg.max {
		d = e.cfg.max
	}
	return d
}

// wrap returns next with every response it serves passed to record.
func (e *ejector) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		if rec.status == 0 {
			rec.status = http.StatusOK
		}
		if shedding(rec.status, rec.Header()) {
			return // busy, not broken: neither a failure nor a success
		}
		e.record(rec.status)
	})
}

// shedding reports whether a response is a backend turning a request away
// because it is overloaded: 503 with Retry-After. The backend works, so such
// responses don't count toward ejection; ejecting it would push its load onto
// the others and make them shed too. The request is still retried elsewhere.
func shedding(status int, h http.Header) bool {
	return status == http.StatusServiceUnavailable && h.Get("Retry-After") != ""
}
