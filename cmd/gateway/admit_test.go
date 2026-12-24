package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

func TestPoolInFlightLimit(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	llm, n := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		<-release
	})
	embed, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {})
	mux, _, err := newMux([]*url.URL{embed}, config{
		policy: "round-robin",
		pools:  []poolConfig{{name: "llm", path: "/v1/", backends: []*url.URL{llm}, policy: "round-robin", maxInFlight: 2}},
	})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if rec := postPath(mux, "/v1/completions"); rec.Code != http.StatusOK {
				t.Errorf("request within the limit: status = %d, want 200", rec.Code)
			}
		}()
		<-started
	}
	rec := postPath(mux, "/v1/completions")
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Errorf("over the limit: status = %d, Retry-After = %q, want 503 with one", rec.Code, rec.Header().Get("Retry-After"))
	}
	if rec := postPath(mux, "/embed"); rec.Code != http.StatusOK {
		t.Errorf("other pool: status = %d, want 200", rec.Code)
	}
	close(release)
	wg.Wait()

	go func() { <-started }()
	if rec := postPath(mux, "/v1/completions"); rec.Code != http.StatusOK {
		t.Errorf("after the others finished: status = %d, want 200", rec.Code)
	}
	if n.Load() != 3 {
		t.Errorf("backend got %d requests, want 3", n.Load())
	}
	if body := scrape(t, mux); !strings.Contains(body, `gateway_pool_rejected_total{pool="llm"} 1`) {
		t.Error("metrics should count one rejected request")
	}
}

func TestAdmissionReleasesOnPanic(t *testing.T) {
	a := &admission{limit: 1, rejected: newMetrics().rejected.WithLabelValues("p")}
	h := a.wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	func() {
		defer func() { recover() }()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil))
	}()
	if got := a.inflight.Load(); got != 0 {
		t.Errorf("%d requests still counted, want 0", got)
	}
}
