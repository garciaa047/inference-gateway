package main

import (
	"flag"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"
)

func newMux(backend *url.URL) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Write([]byte("ok\n"))
	})
	mux.Handle("/", httputil.NewSingleHostReverseProxy(backend))
	return mux
}

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	backendFlag := flag.String("backend", "", "backend URL to forward requests to (required)")
	flag.Parse()

	if *backendFlag == "" {
		log.Fatal("-backend is required")
	}
	backend, err := url.Parse(*backendFlag)
	if err != nil || backend.Scheme == "" || backend.Host == "" {
		log.Fatalf("invalid -backend %q: want a URL like http://localhost:9000", *backendFlag)
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           newMux(backend),
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("gateway listening on %s, forwarding to %s", *addr, backend)
	if err := srv.ListenAndServe(); err != nil {
		log.Fatal(err)
	}
}
