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
	req := httptest.NewRequest(http.MethodPost, "/embed", nil)
	req.Header.Set(timeoutHeader, "5")
	mustMux(t, []*url.URL{u}, "round-robin", 0).ServeHTTP(rec, req)

	if got := <-seen; got != "" {
		t.Fatalf("backend got %s %q, want no header", timeoutHeader, got)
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
