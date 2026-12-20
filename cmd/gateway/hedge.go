package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/garciaa047/inference-gateway/internal/balancer"
)

// hedgeConfig controls hedged requests: when a backend is slow to answer, the
// same request is also sent to a second one and the first good answer is used.
type hedgeConfig struct {
	after time.Duration // wait this long before hedging; 0 turns hedging off
}

// hedged sends r to b and, when b has not answered within cfg.after, to one
// more backend not in tried. Both answers are held in memory while they race.
// The first one that is not a 502 or 503 is returned and the other request is
// cancelled; when neither is, the last failure is returned so the caller can
// retry. It also returns tried with the backends it used added.
func hedged(r *http.Request, body []byte, b *balancer.Backend, bal balancer.Balancer, tried []*balancer.Backend, cfg hedgeConfig) (*attempt, []*balancer.Backend) {
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel() // stops the request that lost

	done := make(chan *attempt, 2)
	start := func(b *balancer.Backend) {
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
					a.header = http.Header{}
					a.status = http.StatusBadGateway
					a.body.Reset()
				}
				done <- a
			}()
			b.ServeHTTP(a, req)
			if a.status == 0 {
				a.status = http.StatusOK
			}
		}()
	}

	start(b)
	tried = append(tried, b)
	running := 1
	timer := time.NewTimer(cfg.after)
	defer timer.Stop()
	var last *attempt
	for running > 0 {
		select {
		case a := <-done:
			running--
			if !retryable(a.status) {
				return a, tried
			}
			last = a
		case <-timer.C:
			h := bal.Pick(tried...)
			if h == nil {
				continue
			}
			slog.Debug("hedging request", "slow", b.URL.Redacted(), "hedge", h.URL.Redacted())
			tried = append(tried, h)
			start(h)
			running++
		}
	}
	return last, tried
}
