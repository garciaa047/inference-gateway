package heartbeat

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunSendsHeartbeats(t *testing.T) {
	var n atomic.Int32
	var instance atomic.Value
	var failFirst atomic.Bool
	failFirst.Store(true)
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/register" {
			t.Errorf("got %s %s, want POST /register", r.Method, r.URL.Path)
		}
		var req struct{ URL, Instance, Model, Version string }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.URL != "http://localhost:9000" {
			t.Errorf("body url = %q (err %v), want http://localhost:9000", req.URL, err)
		}
		if req.Model != "minilm" || req.Version != "v2" {
			t.Errorf("model = %q %q, want minilm v2", req.Model, req.Version)
		}
		if old := instance.Swap(req.Instance); req.Instance == "" || old != nil && old != req.Instance {
			t.Errorf("instance = %q after %v, want the same ID every time", req.Instance, old)
		}
		if failFirst.Swap(false) {
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		n.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer gw.Close()
	admin, _ := url.Parse(gw.URL)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		Run(ctx, gw.Client(), admin, Worker{URL: "http://localhost:9000", Model: "minilm", Version: "v2"}, 10*time.Millisecond)
		close(done)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for n.Load() < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("got %d heartbeats after a failed one, want 3", n.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
}

func TestLeaveDrainsWorker(t *testing.T) {
	drained := make(chan string, 1)
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/drain" {
			var req struct{ URL string }
			json.NewDecoder(r.Body).Decode(&req)
			drained <- req.URL
		}
	}))
	defer gw.Close()

	leave, err := Start(gw.URL, Worker{}, ":9000", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	leave()
	select {
	case got := <-drained:
		if got != "http://localhost:9000" {
			t.Errorf("drained %q, want http://localhost:9000", got)
		}
	default:
		t.Error("leave returned without draining")
	}

	leave, err = Start("", Worker{}, ":9000", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	leave() // no gateway, nothing to do
}

func TestSelfURL(t *testing.T) {
	for addr, want := range map[string]string{
		":9000":          "http://localhost:9000",
		"worker1:9000":   "http://worker1:9000",
		"127.0.0.1:9001": "http://127.0.0.1:9001",
	} {
		if got := SelfURL(addr); got != want {
			t.Errorf("SelfURL(%q) = %q, want %q", addr, got, want)
		}
	}
}
