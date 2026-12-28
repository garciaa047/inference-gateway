package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/garciaa047/inference-gateway/internal/registry"
)

// statusClientClosed is the status recorded when the client went away before the
// backend answered. It is the code nginx uses for this; the client never sees it.
const statusClientClosed = 499

// proxyError returns an error handler for one backend. It answers 504 when the
// upstream timeout fired, 499 when the client gave up first, and 502 for any
// other failure to get a response.
func proxyError(backend *url.URL) func(http.ResponseWriter, *http.Request, error) {
	return func(w http.ResponseWriter, r *http.Request, err error) {
		if errors.Is(r.Context().Err(), context.Canceled) {
			// Not the backend's fault, so don't count it as a 502 against it.
			slog.Info("client closed request", "backend", backend.String(), "method", r.Method, "path", r.URL.Path)
			w.WriteHeader(statusClientClosed)
			return
		}
		status := http.StatusBadGateway
		if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
		}
		slog.Warn("proxy error", "backend", backend.String(), "method", r.Method, "path", r.URL.Path, "status", status, "err", err)
		http.Error(w, http.StatusText(status), status)
	}
}

// statusRecorder remembers the status code written through it.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach the underlying writer (for Flush).
func (s *statusRecorder) Unwrap() http.ResponseWriter {
	return s.ResponseWriter
}

// logRequests logs one line per request with its status and duration.
func logRequests(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		if rec.status == 0 {
			rec.status = http.StatusOK
		}
		logger.Info("request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"duration_ms", float64(time.Since(start).Microseconds())/1000,
		)
	})
}

// maxIdlePerBackend is how many idle connections the gateway keeps open to each
// backend. Go's default is 2, so under load almost every request dialed a new
// connection, and at around 1000 requests/s the closed ones in TIME_WAIT used up the
// local ports and requests failed with 502.
const maxIdlePerBackend = 1024

// config holds the settings for how the gateway forwards requests.
type config struct {
	policy  string        // balancing policy name
	prefix  int           // how much of the prompt the prefix-hash policy looks at, in bytes
	load    float64       // load factor of the prefix-hash policy, 0 for no bound
	timeout time.Duration // upstream timeout per request, 0 for none
	eject   ejectConfig
	retry   retryConfig
	hedge   hedgeConfig
	health  healthConfig
	limit   *rateLimiter // nil when rate limiting is off

	pools    []poolConfig // pools for certain paths, next to the default one
	register bool         // workers may join the default pool by registering
}

// newMux builds the gateway handler. Paths that belong to one of cfg.pools go to
// that pool's backends, all others to the default pool, which starts with the
// static backends in urls. It also returns the default pool's backend set.
func newMux(urls []*url.URL, cfg config) (*http.ServeMux, *members, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 0 // no limit across backends
	transport.MaxIdleConnsPerHost = maxIdlePerBackend

	m := newMetrics()
	if cfg.hedge.after > 0 {
		for _, result := range []string{"sent", "won", "budget_exhausted"} {
			m.hedges.WithLabelValues(result)
		}
	}
	limited := func(h http.Handler) http.Handler { return h }
	if cfg.limit != nil {
		cfg.limit.results = m.limited
		for _, result := range []string{"allowed", "limited", "error"} {
			m.limited.WithLabelValues(result)
		}
		limited = cfg.limit.wrap
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Write([]byte("ok\n"))
	})
	mux.Handle("GET /metrics", m.handler())
	for _, p := range cfg.pools {
		h, _, err := newPool(p.backends, p.apply(cfg), transport, m)
		if err != nil {
			return nil, nil, fmt.Errorf("pool %s: %w", p.name, err)
		}
		if p.maxInFlight > 0 {
			a := &admission{limit: int64(p.maxInFlight), rejected: m.rejected.WithLabelValues(p.name)}
			h = a.wrap(h)
		}
		mux.Handle(p.path, limited(h))
	}
	h, set, err := newPool(urls, cfg, transport, m)
	if err != nil {
		return nil, nil, err
	}
	// With pools given and nothing that could ever be in the default one, other
	// paths are unknown (404) rather than unavailable (503).
	if len(cfg.pools) == 0 || len(urls) > 0 || cfg.register {
		mux.Handle("/", limited(h))
	}
	return mux, set, nil
}

// parseBackends parses a comma-separated list of backend URLs.
func parseBackends(s string) ([]*url.URL, error) {
	var urls []*url.URL
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		u, err := parseBackend(part)
		if err != nil {
			return nil, err
		}
		urls = append(urls, u)
	}
	if len(urls) == 0 {
		return nil, errors.New("no backends given")
	}
	return urls, nil
}

// parseBackend parses one backend URL. The scheme says how to talk to it: http
// or https, or grpc, which needs a port because it has no default one.
func parseBackend(s string) (*url.URL, error) {
	u, err := url.Parse(s)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid backend %q: want a URL like http://localhost:9000", s)
	}
	switch u.Scheme {
	case "http", "https":
	case "grpc":
		if u.Port() == "" {
			return nil, fmt.Errorf("invalid backend %q: a grpc:// URL needs a port", s)
		}
	default:
		return nil, fmt.Errorf("invalid backend %q: scheme must be http, https or grpc", s)
	}
	return u, nil
}

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	backendFlag := flag.String("backend", "", "comma-separated backend URLs, http:// or grpc://, to forward requests to (required without -admin-addr or -pools)")
	poolsFile := flag.String("pools", "", "JSON file with separate backend pools for certain paths (empty for none)")
	adminAddr := flag.String("admin-addr", "", "listen address for the admin port where workers register (empty disables)")
	heartbeatTTL := flag.Duration("heartbeat-ttl", 6*time.Second, "remove a registered worker after this long without a heartbeat")
	policy := flag.String("policy", "round-robin", "balancing policy: round-robin, least-conn, p2c (the less busy of two random backends) or prefix-hash (prompts that start the same go to the same backend)")
	prefixBytes := flag.Int("prefix-bytes", 256, "how many bytes at the start of a prompt the prefix-hash policy compares")
	loadFactor := flag.Float64("load-factor", 1.25, "with prefix-hash, how many times the average number of requests in flight one backend may have before others take its requests (0 for no bound)")
	timeout := flag.Duration("timeout", 10*time.Second, "upstream timeout per request (0 disables)")
	retries := flag.Int("retries", 1, "times to retry a request that got 502 or 503, each time on another backend")
	retryBudgetRatio := flag.Float64("retry-budget", 0.2, "retries allowed as a fraction of requests, on top of a reserve of 10 (0 = no limit)")
	hedgeAfter := flag.Duration("hedge-after", 0, "also send a request to a second backend when the first has not answered after this long (0 disables)")
	hedgeBudgetRatio := flag.Float64("hedge-budget", 0.1, "hedges allowed as a fraction of requests, on top of a reserve of 10 (0 = no limit)")
	healthInterval := flag.Duration("health-interval", 2*time.Second, "how often to probe each backend's /healthz (0 disables)")
	healthTimeout := flag.Duration("health-timeout", time.Second, "timeout for one health probe")
	ejectAfter := flag.Int("eject-after", 5, "eject a backend after this many 5xx responses in a row (0 disables)")
	ejectTime := flag.Duration("eject-time", 5*time.Second, "how long a first ejection lasts; it doubles each time the backend is ejected again before a success")
	ejectMax := flag.Duration("eject-max-time", time.Minute, "longest ejection")
	ejectFrac := flag.Float64("eject-max-fraction", 0.5, "largest share of the backends that may be ejected at once (1 for no limit)")
	redisAddr := flag.String("redis-addr", "", "Redis address for rate limiting, e.g. localhost:6379 (empty disables)")
	rateLimit := flag.Int("rate-limit", 0, "requests each client may send per -rate-window (0 disables; needs -redis-addr)")
	rateWindow := flag.Duration("rate-window", time.Second, "length of a rate limit window")
	postgresURL := flag.String("postgres-url", "", "Postgres URL for the registry of model versions, e.g. postgres://user@localhost:5432/gateway (empty disables; needs -admin-addr)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	slog.SetDefault(logger)

	if *backendFlag == "" && *adminAddr == "" && *poolsFile == "" {
		fatal("-backend is required unless workers register through -admin-addr or -pools is set")
	}
	if *prefixBytes < 1 {
		fatal("-prefix-bytes must be at least 1")
	}
	if !validLoadFactor(*loadFactor) {
		fatal("-load-factor must be 0 or at least 1")
	}
	if *retries < 0 || *retryBudgetRatio < 0 {
		fatal("-retries and -retry-budget must be >= 0")
	}
	retry := retryConfig{max: *retries}
	if *retryBudgetRatio > 0 {
		retry.budget = newRetryBudget(*retryBudgetRatio)
	}
	if *hedgeAfter < 0 || *hedgeBudgetRatio < 0 {
		fatal("-hedge-after and -hedge-budget must be >= 0")
	}
	hedge := hedgeConfig{after: *hedgeAfter}
	if *hedgeBudgetRatio > 0 {
		hedge.budget = newRetryBudget(*hedgeBudgetRatio)
	}
	if *ejectAfter < 0 || (*ejectAfter > 0 && (*ejectTime <= 0 || *ejectMax < *ejectTime)) {
		fatal("-eject-after must be >= 0, -eject-time > 0 and -eject-max-time >= -eject-time")
	}
	if *ejectFrac <= 0 || *ejectFrac > 1 {
		fatal("-eject-max-fraction must be above 0 and at most 1")
	}
	var limiter *rateLimiter
	if *rateLimit < 0 || *rateWindow <= 0 {
		fatal("-rate-limit must be >= 0 and -rate-window > 0")
	}
	if *rateLimit > 0 {
		if *redisAddr == "" {
			fatal("-rate-limit needs -redis-addr")
		}
		limiter = newRateLimiter(newRedisClient(*redisAddr), *rateLimit, *rateWindow)
	}
	if *postgresURL != "" && *adminAddr == "" {
		fatal("-postgres-url needs -admin-addr")
	}
	var backends []*url.URL
	if *backendFlag != "" {
		var err error
		if backends, err = parseBackends(*backendFlag); err != nil {
			fatal(err.Error())
		}
	}

	cfg := config{
		policy:   *policy,
		prefix:   *prefixBytes,
		load:     *loadFactor,
		timeout:  *timeout,
		register: *adminAddr != "",
		eject:    ejectConfig{threshold: *ejectAfter, duration: *ejectTime, max: *ejectMax, maxFraction: *ejectFrac},
		retry:    retry,
		hedge:    hedge,
		health:   healthConfig{interval: *healthInterval, timeout: *healthTimeout},
		limit:    limiter,
	}
	if *poolsFile != "" {
		var err error
		if cfg.pools, err = loadPools(*poolsFile, cfg, backends); err != nil {
			fatal(err.Error())
		}
	}
	mux, set, err := newMux(backends, cfg)
	if err != nil {
		fatal(err.Error())
	}

	if *adminAddr != "" {
		if *heartbeatTTL <= 0 {
			fatal("-heartbeat-ttl must be > 0")
		}
		go set.expireEvery(context.Background(), *heartbeatTTL)
		adminMux := set.adminMux()
		if *postgresURL != "" {
			reg, err := registry.Open(context.Background(), *postgresURL)
			if err != nil {
				fatal("-postgres-url: " + err.Error())
			}
			go migrateRetry(context.Background(), reg.Migrate, 2*time.Second)
			handleModels(adminMux, reg)
		}
		admin := &http.Server{
			Addr:              *adminAddr,
			Handler:           adminMux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			slog.Info("admin listening", "addr", *adminAddr)
			if err := admin.ListenAndServe(); err != nil {
				fatal(err.Error())
			}
		}()
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           logRequests(logger, mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	for _, p := range cfg.pools {
		slog.Info("pool", "name", p.name, "path", p.path, "backends", fmt.Sprint(p.backends), "policy", p.policy, "timeout", p.timeout, "max_in_flight", p.maxInFlight)
	}
	slog.Info("gateway listening", "addr", *addr, "backends", fmt.Sprint(backends), "policy", *policy, "timeout", *timeout, "health_interval", *healthInterval)
	if err := srv.ListenAndServe(); err != nil {
		fatal(err.Error())
	}
}

func fatal(msg string) {
	slog.Error(msg)
	os.Exit(1)
}
