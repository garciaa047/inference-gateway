package main

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"

	"github.com/garciaa047/inference-gateway/internal/balancer"
	"github.com/prometheus/client_golang/prometheus"
)

// maxBody is the largest request body the gateway reads into memory so it can
// resend it. It matches the worker's own limit.
const maxBody = 1 << 20

// maxHeldBody caps how much of a failed response is kept in case it is the one
// sent to the client after all. Error bodies are short.
const maxHeldBody = 64 << 10

type retryConfig struct {
	max    int          // extra attempts, each on a backend not tried yet
	budget *retryBudget // nil means no limit

	// Set by newMux; nil in configs that never reach it.
	retries *prometheus.CounterVec
}

func (c retryConfig) count(result string) {
	if c.retries != nil {
		c.retries.WithLabelValues(result).Inc()
	}
}

// retryReserve is how many retries the budget holds when full, so a gateway with
// little traffic can still retry.
const retryReserve = 10

// retryBudget limits retries to a fraction of the requests the gateway gets.
// Without it, when several backends fail at once, every request is sent up to
// 1+max times and the extra load lands on the backends that are left. Each
// request adds ratio to the budget, each retry takes one, and the budget holds
// at most retryReserve.
type retryBudget struct {
	ratio float64

	mu     sync.Mutex
	tokens float64
}

func newRetryBudget(ratio float64) *retryBudget {
	return &retryBudget{ratio: ratio, tokens: retryReserve}
}

// request adds one incoming request's share to the budget.
func (b *retryBudget) request() {
	b.mu.Lock()
	b.tokens = min(b.tokens+b.ratio, retryReserve)
	b.mu.Unlock()
}

// spend takes one retry from the budget and reports whether there was one.
func (b *retryBudget) spend() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// refund gives back a retry that was taken but could not be sent.
func (b *retryBudget) refund() {
	b.mu.Lock()
	b.tokens = min(b.tokens+1, retryReserve)
	b.mu.Unlock()
}

// retryable reports whether a response may be retried on another backend: 502
// (backend unreachable or broken response) and 503 (backend unavailable).
// Embedding requests are idempotent, so sending one twice is safe. A 504 is
// not retried because the request's deadline is already spent.
func retryable(code int) bool {
	return code == http.StatusBadGateway || code == http.StatusServiceUnavailable
}

// attempt is the response writer for one try. A retryable response is held
// back instead of sent, so the request can go to another backend; anything
// else goes straight to the client. With holdAll every response is held, for
// hedged tries that run side by side until one of them wins.
type attempt struct {
	w       http.ResponseWriter
	header  http.Header
	status  int
	held    bool
	holdAll bool
	body    bytes.Buffer
}

func newAttempt(w http.ResponseWriter) *attempt {
	return &attempt{w: w, header: http.Header{}}
}

func (a *attempt) Header() http.Header {
	if a.status != 0 && !a.held {
		return a.w.Header() // passed through; trailers are set here after the body
	}
	return a.header
}

func (a *attempt) WriteHeader(code int) {
	if a.status != 0 {
		return
	}
	a.status = code
	if retryable(code) || a.holdAll {
		a.held = true
		return
	}
	copyHeader(a.w.Header(), a.header)
	a.w.WriteHeader(code)
}

func (a *attempt) Write(p []byte) (int, error) {
	if a.status == 0 {
		a.WriteHeader(http.StatusOK)
	}
	if !a.held {
		return a.w.Write(p)
	}
	if a.holdAll && !retryable(a.status) {
		a.body.Write(p) // may be the answer, so all of it
	} else if room := maxHeldBody - a.body.Len(); room > 0 {
		a.body.Write(p[:min(len(p), room)])
	}
	return len(p), nil
}

// FlushError lets the proxy flush streamed responses; held ones are not sent.
func (a *attempt) FlushError() error {
	if a.status == 0 || a.held {
		return nil
	}
	return http.NewResponseController(a.w).Flush()
}

// send writes a held response to the client.
func (a *attempt) send(w http.ResponseWriter) {
	copyHeader(w.Header(), a.header)
	w.WriteHeader(a.status)
	w.Write(a.body.Bytes())
}

func copyHeader(dst, src http.Header) {
	for k, v := range src {
		dst[k] = v
	}
}

// forward sends the request to a backend the balancer picks. When the answer is
// a 502 or 503 it tries again on another backend, up to cfg.max more times, and
// sends the client the first other answer, or the last failure. Retries stop
// early when the retry budget is spent. With hedging on, each try may also go
// to a second backend when the first is slow (see hedged). keyOf returns the
// balancing key for a request body; nil means the policy needs none.
func forward(w http.ResponseWriter, r *http.Request, bal balancer.Balancer, keyOf func(body []byte) uint64, cfg retryConfig, hedge hedgeConfig) {
	var body []byte
	readBody := cfg.max > 0 || hedge.after > 0 || keyOf != nil
	if readBody {
		var err error
		body, err = io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) {
				http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "reading request body: "+err.Error(), http.StatusBadRequest)
			return
		}
		if cfg.max > 0 && cfg.budget != nil {
			cfg.budget.request()
		}
		if hedge.after > 0 && hedge.budget != nil {
			hedge.budget.request()
		}
	}

	var key uint64
	if keyOf != nil {
		key = keyOf(body)
	}
	pick := func(skip ...*balancer.Backend) *balancer.Backend { return bal.Pick(key, skip...) }

	var tried []*balancer.Backend
	var last *attempt
	for try := 0; try <= cfg.max; try++ {
		// Check the budget before picking: a pick moves the round-robin position.
		if last != nil && cfg.budget != nil && !cfg.budget.spend() {
			cfg.count("budget_exhausted")
			break
		}
		b := pick(tried...)
		if b == nil {
			if last != nil && cfg.budget != nil {
				cfg.budget.refund() // no backend left to retry on, so nothing was spent
			}
			break
		}
		if last != nil {
			cfg.count("sent")
			slog.Info("retrying on another backend", "failed", tried[len(tried)-1].URL.Redacted(), "status", last.status, "next", b.URL.Redacted())
		}
		var a *attempt
		if hedge.after > 0 {
			a, tried = hedged(r, body, b, pick, tried, hedge)
		} else {
			tried = append(tried, b)
			if readBody {
				r.Body = io.NopCloser(bytes.NewReader(body))
				r.ContentLength = int64(len(body))
			}
			a = newAttempt(w)
			b.ServeHTTP(a, r)
		}
		if !retryable(a.status) {
			if a.held {
				a.send(w) // a hedged answer, held until it won
			}
			return
		}
		last = a
		if r.Context().Err() != nil {
			break // client gone or deadline spent
		}
	}
	if last == nil {
		http.Error(w, "no healthy backends", http.StatusServiceUnavailable)
		return
	}
	last.send(w)
}
