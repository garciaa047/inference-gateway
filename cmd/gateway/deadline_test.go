package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"
)

// timeoutSeen starts a backend that reports the timeout header of each request
// it gets on the returned channel ("" when absent).
func timeoutSeen(t *testing.T) (*url.URL, <-chan string) {
	t.Helper()
	seen := make(chan string, 10)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get(timeoutHeader)
	}))
	t.Cleanup(backend.Close)
	u, _ := url.Parse(backend.URL)
	return u, seen
}

func TestTimeoutSentToBackend(t *testing.T) {
	u, seen := timeoutSeen(t)
	rec := httptest.NewRecorder()
	mustMux(t, []*url.URL{u}, "round-robin", 2*time.Second).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", nil))

	ms, err := strconv.Atoi(<-seen)
	if err != nil {
		t.Fatal(err)
	}
	if ms <= 0 || ms > 2000 {
		t.Fatalf("backend got %d ms, want between 1 and 2000", ms)
	}
}

func TestNoTimeoutHeaderWithoutDeadline(t *testing.T) {
	u, seen := timeoutSeen(t)
	rec := httptest.NewRecorder()
	mustMux(t, []*url.URL{u}, "round-robin", 0).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", nil))

	if got := <-seen; got != "" {
		t.Fatalf("backend got %s %q, want no header", timeoutHeader, got)
	}
}

func TestClientTimeoutShortensDeadline(t *testing.T) {
	u, seen := timeoutSeen(t)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/embed", nil)
	req.Header.Set(timeoutHeader, "300")
	mustMux(t, []*url.URL{u}, "round-robin", 10*time.Second).ServeHTTP(rec, req)

	ms, err := strconv.Atoi(<-seen)
	if err != nil {
		t.Fatal(err)
	}
	if ms <= 0 || ms > 300 {
		t.Fatalf("backend got %d ms, want between 1 and 300", ms)
	}
}

func TestRequestTimeout(t *testing.T) {
	cases := []struct {
		header  string
		limit   time.Duration
		want    time.Duration
		wantErr bool
	}{
		{"", time.Second, time.Second, false},
		{"", 0, 0, false},
		{"200", time.Second, 200 * time.Millisecond, false},
		{"5000", time.Second, time.Second, false},
		{"5000", 0, 5 * time.Second, false},
		{"99999999999999999", 0, maxClientTimeout, false},
		{"0", time.Second, 0, true},
		{"-1", time.Second, 0, true},
		{"soon", time.Second, 0, true},
	}
	for _, c := range cases {
		req := httptest.NewRequest(http.MethodPost, "/embed", nil)
		if c.header != "" {
			req.Header.Set(timeoutHeader, c.header)
		}
		got, err := requestTimeout(req, c.limit)
		if (err != nil) != c.wantErr || got != c.want {
			t.Errorf("header %q, limit %v: got %v, %v; want %v, error %v", c.header, c.limit, got, err, c.want, c.wantErr)
		}
	}
}

func TestRetryCarriesRemainingTime(t *testing.T) {
	// The first backend takes 300ms and fails, so the retry has less time left.
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer slow.Close()
	s, _ := url.Parse(slow.URL)
	u, seen := timeoutSeen(t)

	mux, _, err := newMux([]*url.URL{s, u}, config{policy: "round-robin", timeout: time.Second, retry: retryConfig{max: 1}})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", nil))

	ms, err := strconv.Atoi(<-seen)
	if err != nil {
		t.Fatal(err)
	}
	if ms > 700 {
		t.Fatalf("retry got %d ms, want at most 700", ms)
	}
}
