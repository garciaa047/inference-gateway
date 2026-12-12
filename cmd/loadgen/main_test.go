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
	for i := 1; i < len(results); i++ {
		if gap := results[i].due - results[i-1].due; gap != 10*time.Millisecond {
			t.Errorf("request %d due %v after the one before, want 10ms", i, gap)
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
percentiles: p50 10.0ms, p90 30.0ms, p99 30.0ms, p99.9 30.0ms
no response: 1
status 200:  2
status 502:  1
`
	if out.String() != want {
		t.Errorf("summary:\n%swant:\n%s", out.String(), want)
	}
}

func TestWriteCSV(t *testing.T) {
	var out strings.Builder
	err := writeCSV(&out, []result{
		{due: 0, status: 200, latency: 12345 * time.Microsecond},
		{due: 10 * time.Millisecond, status: 0, latency: time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "due_ms,status,latency_ms\n0.000,200,12.345\n10.000,0,1000.000\n"
	if out.String() != want {
		t.Errorf("csv:\n%swant:\n%s", out.String(), want)
	}
}

func TestPercentile(t *testing.T) {
	sorted := make([]time.Duration, 1000)
	for i := range sorted {
		sorted[i] = time.Duration(i+1) * time.Millisecond
	}
	tests := []struct {
		p    float64
		want time.Duration
	}{
		{0, 1 * time.Millisecond},
		{50, 500 * time.Millisecond},
		{90, 900 * time.Millisecond},
		{99, 990 * time.Millisecond},
		{99.9, 999 * time.Millisecond},
		{100, 1000 * time.Millisecond},
	}
	for _, tt := range tests {
		if got := percentile(sorted, tt.p); got != tt.want {
			t.Errorf("percentile(1..1000ms, %v) = %v, want %v", tt.p, got, tt.want)
		}
	}
	if got := percentile([]time.Duration{7}, 99.9); got != 7 {
		t.Errorf("percentile of one sample = %v, want 7ns", got)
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
