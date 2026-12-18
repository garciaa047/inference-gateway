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
	duration  time.Duration // how long an ejection lasts
}

// ejector watches the responses of one backend and ejects it after threshold
// 5xx responses in a row. This catches a backend that answers health checks but
// fails real requests, and reacts faster than the next probe when it crashes.
type ejector struct {
	backend *balancer.Backend
	cfg     ejectConfig
	now     func() time.Time

	mu    sync.Mutex
	fails int
	until time.Time // end of the current ejection
}

func newEjector(b *balancer.Backend, cfg ejectConfig) *ejector {
	return &ejector{backend: b, cfg: cfg, now: time.Now}
}

// record counts one finished request by its status code.
func (e *ejector) record(status int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	if status < 500 {
		e.fails = 0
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
	e.until = now.Add(e.cfg.duration)
	e.backend.EjectUntil(e.until)
	slog.Warn("backend ejected", "backend", e.backend.URL.Redacted(), "for", e.cfg.duration, "after_errors", e.cfg.threshold)
}

// wrap returns next with every response it serves passed to record.
func (e *ejector) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		if rec.status == 0 {
			rec.status = http.StatusOK
		}
		e.record(rec.status)
	})
}
