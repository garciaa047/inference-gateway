package main

import (
	"context"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	"github.com/garciaa047/inference-gateway/internal/balancer"
	"github.com/garciaa047/inference-gateway/internal/workerpb"
)

// poolConfig is a pool of backends that serves one path of the API, usually all
// the workers of one model.
type poolConfig struct {
	name     string
	path     string // as in http.ServeMux: ending in / it covers everything below
	backends []*url.URL
	policy   string
	timeout  time.Duration // per request, 0 for none
	health   string        // path of the health check, empty for /healthz

	prefixBytes int     // for the prefix-hash policy
	loadFactor  float64 // for the prefix-hash policy
	maxInFlight int     // requests served at once, 0 for no limit
}

// apply returns the gateway's settings with the pool's own in their place. The
// pool gets its own retry budget, so failures in one pool can't use up the
// retries of another. Hedging stays off: it holds back the whole response, which
// would defeat streaming.
func (p poolConfig) apply(cfg config) config {
	cfg.policy = p.policy
	cfg.prefix = p.prefixBytes
	cfg.load = p.loadFactor
	cfg.timeout = p.timeout
	cfg.health.path = p.health
	if cfg.retry.budget != nil {
		cfg.retry.budget = newRetryBudget(cfg.retry.budget.ratio)
	}
	cfg.hedge = hedgeConfig{}
	return cfg
}

// newPool builds a set of backends, starting with urls, and the handler that
// forwards requests to them. Health, ejection and the balancer's state belong to
// this pool alone.
func newPool(urls []*url.URL, cfg config, transport http.RoundTripper, m *metrics) (http.Handler, *members, error) {
	retry := cfg.retry
	retry.retries = m.retries
	hedge := cfg.hedge
	hedge.hedges = m.hedges

	// Set below, once the pool exists.
	var gate *ejectGate
	var set *members
	probes := &http.Client{Timeout: cfg.health.timeout}
	healthPath := cfg.health.path
	if healthPath == "" {
		healthPath = "/healthz"
	}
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
			t.check = httpCheck(probes, u, healthPath)
		}
		if cfg.eject.threshold > 0 {
			e := newEjector(b, cfg.eject)
			e.gate = gate
			h = e.wrap(h)
		}
		b.Handler = m.instrument(u.Redacted(), set.watch(b, h))
		return t
	}
	set = newMembers(build, cfg.health)
	set.drop = func(u *url.URL) { m.forget(u.Redacted()) }
	if cfg.eject.maxFraction > 0 {
		gate = &ejectGate{backends: set.pool.Backends, fraction: cfg.eject.maxFraction}
	}
	var err error
	if set.split.stable, err = balancer.New(cfg.policy, set.stable, cfg.load); err != nil {
		return nil, nil, err
	}
	if set.split.canary, err = balancer.New(cfg.policy, set.canary, cfg.load); err != nil {
		return nil, nil, err
	}
	for _, u := range urls {
		set.add(u, true, backendRequest{})
	}
	var key func(body []byte) uint64
	if cfg.policy == prefixPolicy {
		key = func(body []byte) uint64 { return prefixKey(body, cfg.prefix) }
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
		forward(w, r, set.split, key, retry, hedge)
	})
	return h, set, nil
}
