package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/garciaa047/inference-gateway/internal/balancer"
)

// flakyBackend answers /healthz with 200 while up is true and 503 otherwise.
func flakyBackend(t *testing.T, up *atomic.Bool) *balancer.Backend {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			t.Errorf("probe hit %s, want /healthz", r.URL.Path)
		}
		if !up.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	return &balancer.Backend{URL: u}
}

func TestProbeMarksBackendDownAndUp(t *testing.T) {
	var up atomic.Bool
	b := flakyBackend(t, &up)
	check := httpCheck(&http.Client{Timeout: time.Second}, b.URL, "/healthz")
	ctx := context.Background()

	probe(ctx, check, b)
	if b.Healthy() {
		t.Fatal("backend answering 503 is still healthy")
	}
	up.Store(true)
	probe(ctx, check, b)
	if !b.Healthy() {
		t.Fatal("backend answering 200 is still down")
	}
}

func TestProbeMarksUnreachableBackendDown(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	u, _ := url.Parse(srv.URL)
	srv.Close()
	b := &balancer.Backend{URL: u}

	probe(context.Background(), httpCheck(&http.Client{Timeout: time.Second}, u, "/healthz"), b)
	if b.Healthy() {
		t.Fatal("unreachable backend is still healthy")
	}
}

func TestProbeTimesOut(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer srv.Close()
	defer close(release)
	u, _ := url.Parse(srv.URL)
	b := &balancer.Backend{URL: u}

	probe(context.Background(), httpCheck(&http.Client{Timeout: 20 * time.Millisecond}, u, "/healthz"), b)
	if b.Healthy() {
		t.Fatal("backend that never answered is still healthy")
	}
}

func TestCheckHealthLoop(t *testing.T) {
	var up atomic.Bool
	up.Store(true)
	b := flakyBackend(t, &up)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		checkHealth(ctx, httpCheck(&http.Client{Timeout: time.Second}, b.URL, "/healthz"), b, 5*time.Millisecond)
		close(done)
	}()

	waitFor := func(want bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); b.Healthy() != want; {
			if time.Now().After(deadline) {
				t.Fatalf("backend healthy = %v, want %v", b.Healthy(), want)
			}
			time.Sleep(time.Millisecond)
		}
	}
	up.Store(false)
	waitFor(false)
	up.Store(true)
	waitFor(true)

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("checkHealth did not stop")
	}
}

func TestGatewayAnswers503WhenAllBackendsDown(t *testing.T) {
	mux, set, err := newMux([]*url.URL{{Scheme: "http", Host: "127.0.0.1:1"}}, config{policy: "least-conn"})
	if err != nil {
		t.Fatal(err)
	}
	set.pool.Backends()[0].SetHealthy(false)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}
