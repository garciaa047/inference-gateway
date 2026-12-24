package main

import (
	"context"
	"net/http"
	"net/http/httputil"
	"net/url"

	"github.com/garciaa047/inference-gateway/internal/balancer"
	"github.com/garciaa047/inference-gateway/internal/workerpb"
)

// newPool builds a set of backends, starting with urls, and the handler that
// forwards requests to them. Health, ejection and the balancer's state belong to
// this pool alone.
func newPool(urls []*url.URL, cfg config, transport http.RoundTripper, m *metrics) (http.Handler, *members, error) {
	retry := cfg.retry
	retry.retries = m.retries
	hedge := cfg.hedge
	hedge.hedges = m.hedges

	var gate *ejectGate // set below, once the pool exists
	probes := &http.Client{Timeout: cfg.health.timeout}
	build := func(u *url.URL) target {
		b := &balancer.Backend{URL: u}
		t := target{backend: b}
		var h http.Handler
		if u.Scheme == "grpc" {
			conn := dialWorker(u)
			h = &grpcBackend{client: workerpb.NewWorkerClient(conn), fail: proxyError(u)}
			t.check = grpcCheck(conn, cfg.health.timeout)
			t.close = func() { conn.Close() }
		} else {
			p := httputil.NewSingleHostReverseProxy(u)
			p.Transport = transport
			p.ErrorHandler = proxyError(u)
			direct := p.Director
			p.Director = func(r *http.Request) {
				direct(r)
				setTimeoutHeader(r)
			}
			h = p
			t.check = httpCheck(probes, u)
		}
		if cfg.eject.threshold > 0 {
			e := newEjector(b, cfg.eject)
			e.gate = gate
			h = e.wrap(h)
		}
		b.Handler = m.instrument(u.Redacted(), h)
		return t
	}
	set := newMembers(build, cfg.health)
	set.drop = func(u *url.URL) { m.forget(u.Redacted()) }
	if cfg.eject.maxFraction > 0 {
		gate = &ejectGate{backends: set.pool.Backends, fraction: cfg.eject.maxFraction}
	}
	bal, err := balancer.New(cfg.policy, set.pool)
	if err != nil {
		return nil, nil, err
	}
	for _, u := range urls {
		set.add(u, true)
	}

	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timeout, err := requestTimeout(r, cfg.timeout)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if timeout > 0 {
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			r = r.WithContext(ctx)
		}
		forward(w, r, bal, retry, hedge)
	})
	return h, set, nil
}
