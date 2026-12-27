package main

import (
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func steady(rate float64, d time.Duration) curve {
	return curve{start: rate, end: rate, duration: d}
}

func always(body string) func() string {
	return func() string { return body }
}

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
	results := run(srv.Client(), srv.URL, always("hi"), fixedSchedule(steady(100, 300*time.Millisecond)))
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

	for i, r := range run(srv.Client(), srv.URL, always(""), fixedSchedule(steady(100, n*10*time.Millisecond))) {
		if r.status != http.StatusOK {
			t.Errorf("request %d: status = %d, want 200", i, r.status)
		}
	}
}

func TestRunServerDown(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()

	for i, r := range run(http.DefaultClient, srv.URL, always(""), fixedSchedule(steady(100, 30*time.Millisecond))) {
		if r.status != 0 {
			t.Errorf("request %d: status = %d, want 0", i, r.status)
		}
	}
}

func TestFirstByteOfStreamedResponse(t *testing.T) {
	const pause = 100 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		http.NewResponseController(w).Flush() // headers alone are not the first byte
		time.Sleep(pause)
		io.WriteString(w, "a")
		http.NewResponseController(w).Flush()
		time.Sleep(pause)
		io.WriteString(w, "b")
	}))
	defer srv.Close()

	res := run(srv.Client(), srv.URL, always(""), fixedSchedule(steady(10, 100*time.Millisecond)))[0]
	if res.status != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.status)
	}
	if res.firstByte < pause {
		t.Errorf("first byte after %v, before the body started", res.firstByte)
	}
	if rest := res.latency - res.firstByte; rest < pause/2 {
		t.Errorf("response ended %v after its first byte, want about %v", rest, pause)
	}
}

func TestPoissonSchedule(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	due := poissonSchedule(steady(1000, 10*time.Second), rng)

	// The count is Poisson with mean 10000, so its standard deviation is 100.
	if len(due) < 9500 || len(due) > 10500 {
		t.Fatalf("got %d arrivals in 10s at 1000/s, want about 10000", len(due))
	}
	if due[0] != 0 || due[len(due)-1] >= 10*time.Second {
		t.Errorf("arrivals span %v to %v, want within [0, 10s)", due[0], due[len(due)-1])
	}
	// Exponential gaps: about 1 - 1/e (63%) are shorter than the 1ms mean.
	short := 0
	for i := 1; i < len(due); i++ {
		if due[i] < due[i-1] {
			t.Fatalf("arrival %d is before the one before it", i)
		}
		if due[i]-due[i-1] < time.Millisecond {
			short++
		}
	}
	if frac := float64(short) / float64(len(due)-1); frac < 0.6 || frac > 0.66 {
		t.Errorf("%.3f of gaps are under the mean, want about 0.632", frac)
	}
}

func TestRampSchedule(t *testing.T) {
	// 10/s rising to 30/s over 10s is 200 requests, 75 in the first half.
	c := curve{start: 10, end: 30, duration: 10 * time.Second}
	due := fixedSchedule(c)
	if len(due) != 200 {
		t.Fatalf("got %d requests, want 200", len(due))
	}
	if got := due[75]; got < 4999*time.Millisecond || got > 5001*time.Millisecond {
		t.Errorf("request 75 due at %v, want 5s", got)
	}
	// Gaps start at 1/10s and shrink towards 1/30s.
	if gap := due[1] - due[0]; gap < 99*time.Millisecond || gap > 100*time.Millisecond {
		t.Errorf("first gap = %v, want just under 100ms", gap)
	}
	if gap := due[199] - due[198]; gap < 33*time.Millisecond || gap > 34*time.Millisecond {
		t.Errorf("last gap = %v, want about 33ms", gap)
	}

	// Ramping down mirrors it: 125 requests in the first half.
	down := fixedSchedule(curve{start: 30, end: 10, duration: 10 * time.Second})
	if len(down) != 200 || down[125] < 4999*time.Millisecond || down[125] > 5001*time.Millisecond {
		t.Errorf("ramp down: %d requests, request 125 at %v; want 200 and 5s", len(down), down[125])
	}

	rng := rand.New(rand.NewPCG(1, 2))
	p := poissonSchedule(curve{start: 100, end: 1900, duration: 10 * time.Second}, rng)
	firstHalf := 0
	for _, d := range p {
		if d < 5*time.Second {
			firstHalf++
		}
	}
	// Expected 10000 in total and 2750 in the first half.
	if len(p) < 9600 || len(p) > 10400 || firstHalf < 2550 || firstHalf > 2950 {
		t.Errorf("poisson ramp: %d requests, %d in the first half; want about 10000 and 2750", len(p), firstHalf)
	}
}

func TestPrintSummary(t *testing.T) {
	var out strings.Builder
	printSummary(&out, []result{
		{status: 200, firstByte: 4 * time.Millisecond, latency: 10 * time.Millisecond},
		{status: 200, firstByte: 6 * time.Millisecond, latency: 30 * time.Millisecond},
		{status: 502, latency: 900 * time.Millisecond},
		{status: 0, latency: time.Second},
	}, 2*time.Second)

	want := `sent:        4 in 2.0s
successful:  2 (1.0/s)
latency:     mean 20.0ms, max 30.0ms
percentiles: p50 10.0ms, p90 30.0ms, p99 30.0ms, p99.9 30.0ms
first byte:  p50 4.0ms, p90 6.0ms, p99 6.0ms, p99.9 6.0ms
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
		{due: 0, status: 200, firstByte: 2 * time.Millisecond, latency: 12345 * time.Microsecond},
		{due: 10 * time.Millisecond, status: 0, latency: time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "due_ms,status,latency_ms,first_byte_ms\n0.000,200,12.345,2.000\n10.000,0,1000.000,0.000\n"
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
		load    curve
		arrival string
		ok      bool
	}{
		{steady(100, time.Second), "fixed", true},
		{steady(100, time.Second), "poisson", true},
		{steady(0.5, 2*time.Second), "fixed", true},
		{curve{10, 100, time.Second}, "fixed", true},
		{curve{100, 10, time.Second}, "poisson", true},
		{steady(100, time.Second), "random", false},
		{steady(0, time.Second), "fixed", false},
		{steady(-1, time.Second), "fixed", false},
		{curve{10, -5, time.Second}, "fixed", false},
		{steady(100, 0), "fixed", false},
		{steady(0.5, time.Second), "fixed", false},
	}
	for _, tt := range tests {
		err := validate(tt.load, tt.arrival)
		if (err == nil) != tt.ok {
			t.Errorf("validate(%+v, %q) = %v, want ok = %v", tt.load, tt.arrival, err, tt.ok)
		}
	}
}
