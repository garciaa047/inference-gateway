package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/garciaa047/inference-gateway/internal/balancer"
	"github.com/prometheus/client_golang/prometheus"
)

// hedgeConfig controls hedged requests: when a backend is slow to answer, the
// same request is also sent to a second one and the first good answer is used.
type hedgeConfig struct {
	after  time.Duration // wait this long before hedging; 0 turns hedging off
	budget *retryBudget  // nil means no limit

	// Set by newMux; nil in configs that never reach it.
	hedges *prometheus.CounterVec
}

func (c hedgeConfig) count(result string) {
	if c.hedges != nil {
		c.hedges.WithLabelValues(result).Inc()
	}
}

// hedged sends r to b and, when b has not answered within cfg.after, to one
// more backend from pick, not in tried. Both answers are held in memory while they race.
// The first one that is not a 502 or 503 is returned and the other request is
// cancelled; when neither is, the last failure is returned so the caller can
// retry. It also returns tried with the backends it used added. Hedges are
// limited by cfg.budget, so a slow pool does not get twice the load.
func hedged(r *http.Request, body []byte, b *balancer.Backend, pick func(skip ...*balancer.Backend) *balancer.Backend, tried []*balancer.Backend, cfg hedgeConfig) (*attempt, []*balancer.Backend) {
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel() // stops the request that lost

	type result struct {
		a     *attempt
		hedge bool
	}
	done := make(chan result, 2)
	start := func(b *balancer.Backend, hedge bool) {
		req := r.Clone(ctx)
		req.Body = io.NopCloser(bytes.NewReader(body))
		req.ContentLength = int64(len(body))
		go func() {
			a := &attempt{header: http.Header{}, holdAll: true}
			defer func() {
				// The proxy panics when a backend dies in the middle of its
				// response. Outside the server's own goroutine that would end the
				// process, so treat it as the backend failing.
				if p := recover(); p != nil {
					if p != http.ErrAbortHandler {
						slog.Error("panic in hedged request", "backend", b.URL.Redacted(), "panic", p)
					}
					a.header = http.Header{}
					a.status = http.StatusBadGateway
					a.body.Reset()
				}
				done <- result{a, hedge}
			}()
			b.ServeHTTP(a, req)
			if a.status == 0 {
				a.status = http.StatusOK
			}
		}()
	}

	start(b, false)
	tried = append(tried, b)
	running := 1
	timer := time.NewTimer(cfg.after)
	defer timer.Stop()
	var last *attempt
	for running > 0 {
		select {
		case res := <-done:
			running--
			if !retryable(res.a.status) {
				if res.hedge {
					cfg.count("won")
				}
				return res.a, tried
			}
			last = res.a
		case <-timer.C:
			// Check the budget before picking: a pick moves the round-robin position.
			if cfg.budget != nil && !cfg.budget.spend() {
				cfg.count("budget_exhausted")
				continue
			}
			h := pick(tried...)
			if h == nil {
				if cfg.budget != nil {
					cfg.budget.refund()
				}
				continue
			}
			cfg.count("sent")
			slog.Debug("hedging request", "slow", b.URL.Redacted(), "hedge", h.URL.Redacted())
			tried = append(tried, h)
			start(h, true)
			running++
		}
	}
	return last, tried
}
