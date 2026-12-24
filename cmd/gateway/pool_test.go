package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func postPath(h http.Handler, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}")))
	return rec
}

func TestPoolsServeTheirOwnPaths(t *testing.T) {
	ok := func(w http.ResponseWriter, r *http.Request) {}
	embed, embeds := countingServer(t, ok)
	llm, completions := countingServer(t, ok)
	mux, _, err := newMux([]*url.URL{embed}, config{
		policy: "round-robin",
		pools:  []poolConfig{{name: "llm", path: "/v1/", backends: []*url.URL{llm}, policy: "least-conn"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/embed", "/v1/completions", "/v1/chat/completions"} {
		if rec := postPath(mux, path); rec.Code != http.StatusOK {
			t.Errorf("%s: status = %d, want 200", path, rec.Code)
		}
	}
	if e, c := embeds.Load(), completions.Load(); e != 1 || c != 2 {
		t.Errorf("embed pool got %d requests and llm pool %d, want 1 and 2", e, c)
	}
}

func TestUnknownPathWithoutDefaultPool(t *testing.T) {
	llm, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {})
	cfg := config{
		policy: "round-robin",
		pools:  []poolConfig{{name: "llm", path: "/v1/completions", backends: []*url.URL{llm}, policy: "round-robin"}},
	}
	mux, _, err := newMux(nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if rec := postPath(mux, "/embed"); rec.Code != http.StatusNotFound {
		t.Errorf("no default pool: status = %d, want 404", rec.Code)
	}

	cfg.register = true
	mux, _, err = newMux(nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if rec := postPath(mux, "/embed"); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("default pool still empty: status = %d, want 503", rec.Code)
	}
}

func TestPoolsKeepTheirOwnTimeout(t *testing.T) {
	slow, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(150 * time.Millisecond):
		case <-r.Context().Done():
		}
	})
	mux, _, err := newMux([]*url.URL{slow}, config{
		policy:  "round-robin",
		timeout: 20 * time.Millisecond,
		pools:   []poolConfig{{name: "llm", path: "/v1/", backends: []*url.URL{slow}, policy: "round-robin", timeout: 10 * time.Second}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec := postPath(mux, "/embed"); rec.Code != http.StatusGatewayTimeout {
		t.Errorf("default pool: status = %d, want 504", rec.Code)
	}
	if rec := postPath(mux, "/v1/completions"); rec.Code != http.StatusOK {
		t.Errorf("llm pool: status = %d, want 200", rec.Code)
	}
}

func TestPoolsKeepTheirOwnRetryBudget(t *testing.T) {
	shared := newRetryBudget(0.2)
	cfg := poolConfig{policy: "round-robin"}.apply(config{
		retry: retryConfig{max: 1, budget: shared},
		hedge: hedgeConfig{after: time.Second},
	})
	if cfg.retry.budget == shared || cfg.retry.budget.ratio != 0.2 {
		t.Error("pool should get its own retry budget with the same ratio")
	}
	if cfg.hedge.after != 0 {
		t.Error("pool should not hedge")
	}
}

func TestPoolHealthPath(t *testing.T) {
	probed := make(chan string, 16)
	llm, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case probed <- r.URL.Path:
		default:
		}
	})
	_, _, err := newMux(nil, config{
		policy: "round-robin",
		health: healthConfig{interval: time.Hour, timeout: time.Second},
		pools:  []poolConfig{{name: "llm", path: "/v1/", backends: []*url.URL{llm}, policy: "round-robin", health: "/health"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case path := <-probed:
		if path != "/health" {
			t.Errorf("probed %s, want /health", path)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("backend was never probed")
	}
}
