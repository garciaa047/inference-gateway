package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/garciaa047/inference-gateway/internal/balancer"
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
	timeout time.Duration // upstream timeout per request, 0 for none
	eject   ejectConfig
	retry   retryConfig
}

// newMux builds the gateway handler and returns it with its backends.
func newMux(urls []*url.URL, cfg config) (*http.ServeMux, []*balancer.Backend, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 0 // no limit across backends
	transport.MaxIdleConnsPerHost = maxIdlePerBackend

	m := newMetrics()
	retry := cfg.retry
	retry.retries = m.retries
	var backends []*balancer.Backend
	for _, u := range urls {
		p := httputil.NewSingleHostReverseProxy(u)
		p.Transport = transport
		p.ErrorHandler = proxyError(u)
		b := &balancer.Backend{URL: u}
		var h http.Handler = p
		if cfg.eject.threshold > 0 {
			h = newEjector(b, cfg.eject).wrap(h)
		}
		b.Handler = m.instrument(u.Redacted(), h)
		backends = append(backends, b)
	}
	bal, err := balancer.New(cfg.policy, balancer.NewPool(backends...))
	if err != nil {
		return nil, nil, err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Write([]byte("ok\n"))
	})
	mux.Handle("GET /metrics", m.handler())
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if cfg.timeout > 0 {
			ctx, cancel := context.WithTimeout(r.Context(), cfg.timeout)
			defer cancel()
			r = r.WithContext(ctx)
		}
		forward(w, r, bal, retry)
	})
	return mux, backends, nil
}

// parseBackends parses a comma-separated list of backend URLs.
func parseBackends(s string) ([]*url.URL, error) {
	var urls []*url.URL
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		u, err := url.Parse(part)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return nil, fmt.Errorf("invalid backend %q: want a URL like http://localhost:9000", part)
		}
		urls = append(urls, u)
	}
	if len(urls) == 0 {
		return nil, errors.New("no backends given")
	}
	return urls, nil
}

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	backendFlag := flag.String("backend", "", "comma-separated backend URLs to forward requests to (required)")
	policy := flag.String("policy", "round-robin", "balancing policy: round-robin or least-conn")
	timeout := flag.Duration("timeout", 10*time.Second, "upstream timeout per request (0 disables)")
	retries := flag.Int("retries", 1, "times to retry a request that got 502 or 503, each time on another backend")
	retryBudgetRatio := flag.Float64("retry-budget", 0.2, "retries allowed as a fraction of requests, on top of a reserve of 10 (0 = no limit)")
	healthInterval := flag.Duration("health-interval", 2*time.Second, "how often to probe each backend's /healthz (0 disables)")
	healthTimeout := flag.Duration("health-timeout", time.Second, "timeout for one health probe")
	ejectAfter := flag.Int("eject-after", 5, "eject a backend after this many 5xx responses in a row (0 disables)")
	ejectTime := flag.Duration("eject-time", 5*time.Second, "how long a first ejection lasts; it doubles each time the backend is ejected again before a success")
	ejectMax := flag.Duration("eject-max-time", time.Minute, "longest ejection")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	slog.SetDefault(logger)

	if *backendFlag == "" {
		fatal("-backend is required")
	}
	if *retries < 0 || *retryBudgetRatio < 0 {
		fatal("-retries and -retry-budget must be >= 0")
	}
	retry := retryConfig{max: *retries}
	if *retryBudgetRatio > 0 {
		retry.budget = newRetryBudget(*retryBudgetRatio)
	}
	if *ejectAfter < 0 || (*ejectAfter > 0 && (*ejectTime <= 0 || *ejectMax < *ejectTime)) {
		fatal("-eject-after must be >= 0, -eject-time > 0 and -eject-max-time >= -eject-time")
	}
	backends, err := parseBackends(*backendFlag)
	if err != nil {
		fatal(err.Error())
	}

	mux, pool, err := newMux(backends, config{
		policy:  *policy,
		timeout: *timeout,
		eject:   ejectConfig{threshold: *ejectAfter, duration: *ejectTime, max: *ejectMax},
		retry:   retry,
	})
	if err != nil {
		fatal(err.Error())
	}
	if *healthInterval > 0 {
		client := &http.Client{Timeout: *healthTimeout}
		for _, b := range pool {
			go checkHealth(context.Background(), client, b, *healthInterval)
		}
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           logRequests(logger, mux),
		ReadHeaderTimeout: 5 * time.Second,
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
