package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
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

// proxyError answers 504 when the upstream timeout fired and 502 for any other
// failure to get a response from the backend.
func proxyError(w http.ResponseWriter, r *http.Request, err error) {
	status := http.StatusBadGateway
	if errors.Is(err, context.DeadlineExceeded) {
		status = http.StatusGatewayTimeout
	}
	log.Printf("proxy error: %s %s: %v", r.Method, r.URL.Path, err)
	http.Error(w, http.StatusText(status), status)
}

// newMux builds the gateway handler. A timeout of zero means no upstream timeout.
func newMux(urls []*url.URL, timeout time.Duration) *http.ServeMux {
	rr := &roundRobin{}
	for _, u := range urls {
		p := httputil.NewSingleHostReverseProxy(u)
		p.ErrorHandler = proxyError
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

	if *backendFlag == "" {
		log.Fatal("-backend is required")
	}
	backends, err := parseBackends(*backendFlag)
	if err != nil {
		log.Fatal(err)
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           newMux(backends, *timeout),
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("gateway listening on %s, forwarding to %d backend(s): %v", *addr, len(backends), backends)
	if err := srv.ListenAndServe(); err != nil {
		log.Fatal(err)
	}
}
