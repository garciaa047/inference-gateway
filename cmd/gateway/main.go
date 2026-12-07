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
	"sync/atomic"
	"time"
)

type backend struct {
	url   *url.URL
	proxy *httputil.ReverseProxy
}

// roundRobin hands out backends in turn. It is safe for concurrent use.
type roundRobin struct {
	backends []*backend
	next     atomic.Uint64
}

func (rr *roundRobin) pick() *backend {
	n := rr.next.Add(1) - 1
	return rr.backends[n%uint64(len(rr.backends))]
}

// proxyError returns an error handler for one backend. It answers 504 when the
// upstream timeout fired and 502 for any other failure to get a response.
func proxyError(backend *url.URL) func(http.ResponseWriter, *http.Request, error) {
	return func(w http.ResponseWriter, r *http.Request, err error) {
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

// newMux builds the gateway handler. A timeout of zero means no upstream timeout.
func newMux(urls []*url.URL, timeout time.Duration) *http.ServeMux {
	rr := &roundRobin{}
	for _, u := range urls {
		p := httputil.NewSingleHostReverseProxy(u)
		p.ErrorHandler = proxyError(u)
		rr.backends = append(rr.backends, &backend{url: u, proxy: p})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if timeout > 0 {
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			r = r.WithContext(ctx)
		}
		rr.pick().proxy.ServeHTTP(w, r)
	})
	return mux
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
	timeout := flag.Duration("timeout", 10*time.Second, "upstream timeout per request (0 disables)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	slog.SetDefault(logger)

	if *backendFlag == "" {
		fatal("-backend is required")
	}
	backends, err := parseBackends(*backendFlag)
	if err != nil {
		fatal(err.Error())
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           logRequests(logger, newMux(backends, *timeout)),
		ReadHeaderTimeout: 5 * time.Second,
	}

	slog.Info("gateway listening", "addr", *addr, "backends", fmt.Sprint(backends), "timeout", *timeout)
	if err := srv.ListenAndServe(); err != nil {
		fatal(err.Error())
	}
}

func fatal(msg string) {
	slog.Error(msg)
	os.Exit(1)
}
