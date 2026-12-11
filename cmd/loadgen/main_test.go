package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunSendsAtFixedRate(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Method == http.MethodPost && string(body) == "hi" {
			hits.Add(1)
		}
	}))
	defer srv.Close()

	start := time.Now()
	results := run(srv.Client(), srv.URL, "hi", 100, 300*time.Millisecond)
	elapsed := time.Since(start)

	if len(results) != 30 || hits.Load() != 30 {
		t.Fatalf("got %d results and %d hits, want 30 of each", len(results), hits.Load())
	}
	for i, r := range results {
		if r.status != http.StatusOK || r.latency <= 0 {
			t.Errorf("result %d = %+v, want status 200 and a latency", i, r)
		}
	}
	// The last request is due 290ms after the first.
	if elapsed < 290*time.Millisecond {
		t.Errorf("run took %v, requests were sent too fast", elapsed)
	}
}

func TestRunDoesNotWaitForResponses(t *testing.T) {
	const n = 10
	var arrived atomic.Int64
	all := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if arrived.Add(1) == n {
			close(all)
		}
		// Only answer once every request is here.
		select {
		case <-all:
		case <-time.After(5 * time.Second):
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	for i, r := range run(srv.Client(), srv.URL, "", 100, n*10*time.Millisecond) {
		if r.status != http.StatusOK {
			t.Errorf("request %d: status = %d, want 200", i, r.status)
		}
	}
}

func TestRunServerDown(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()

	for i, r := range run(http.DefaultClient, srv.URL, "", 100, 30*time.Millisecond) {
		if r.status != 0 {
			t.Errorf("request %d: status = %d, want 0", i, r.status)
		}
	}
}

func TestPrintSummary(t *testing.T) {
	var out strings.Builder
	printSummary(&out, []result{
		{status: 200, latency: 10 * time.Millisecond},
		{status: 200, latency: 30 * time.Millisecond},
		{status: 502, latency: 900 * time.Millisecond},
		{status: 0, latency: time.Second},
	}, 2*time.Second)

	want := `sent:        4 in 2.0s
successful:  2 (1.0/s)
latency:     mean 20.0ms, max 30.0ms
no response: 1
status 200:  2
status 502:  1
`
	if out.String() != want {
		t.Errorf("summary:\n%swant:\n%s", out.String(), want)
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		rate     float64
		duration time.Duration
		ok       bool
	}{
		{100, time.Second, true},
		{0.5, 2 * time.Second, true},
		{0, time.Second, false},
		{-1, time.Second, false},
		{100, 0, false},
		{0.5, time.Second, false},
	}
	for _, tt := range tests {
		if err := validate(tt.rate, tt.duration); (err == nil) != tt.ok {
			t.Errorf("validate(%v, %v) = %v, want ok = %v", tt.rate, tt.duration, err, tt.ok)
		}
	}
}
