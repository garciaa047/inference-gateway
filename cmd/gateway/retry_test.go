package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

// countingServer serves h and counts the requests it gets.
func countingServer(t *testing.T, h http.HandlerFunc) (*url.URL, *atomic.Int32) {
	t.Helper()
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		h(w, r)
	}))
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	return u, &n
}

func deadURL(t *testing.T) *url.URL {
	t.Helper()
	srv := httptest.NewServer(http.NotFoundHandler())
	u, _ := url.Parse(srv.URL)
	srv.Close()
	return u
}

func retryMux(t *testing.T, urls []*url.URL, retries int) *http.ServeMux {
	t.Helper()
	mux, _, err := newMux(urls, config{policy: "round-robin", retry: retryConfig{max: retries}})
	if err != nil {
		t.Fatal(err)
	}
	return mux
}

func post(mux http.Handler, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", strings.NewReader(body)))
	return rec
}

func TestRetryOnAnotherBackend(t *testing.T) {
	good, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {})
	mux := retryMux(t, []*url.URL{deadURL(t), good}, 1)

	for i := 0; i < 4; i++ {
		if rec := post(mux, "{}"); rec.Code != http.StatusOK {
			t.Fatalf("request %d: status = %d, want 200 after a retry", i, rec.Code)
		}
	}
}

func TestRetryResendsBodyAndDropsFailedHeaders(t *testing.T) {
	busy, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		w.Header().Set("X-From", "busy")
		w.WriteHeader(http.StatusServiceUnavailable)
		io.WriteString(w, "busy\n")
	})
	echo, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(w, r.Body)
	})
	mux := retryMux(t, []*url.URL{busy, echo}, 1)

	rec := post(mux, `{"inputs":["hello"]}`)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"inputs":["hello"]}` {
		t.Fatalf("got %d %q, want 200 with the request body echoed", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-From"); got != "" {
		t.Errorf("header from the failed attempt leaked into the response: X-From=%q", got)
	}
}

func TestRetryGivesUpWithLastFailure(t *testing.T) {
	failing := func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		io.WriteString(w, "overloaded\n")
	}
	a, na := countingServer(t, failing)
	b, nb := countingServer(t, failing)
	c, nc := countingServer(t, failing)
	mux := retryMux(t, []*url.URL{a, b, c}, 1)

	rec := post(mux, "{}")
	if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "overloaded\n" {
		t.Fatalf("got %d %q, want the backend's 503", rec.Code, rec.Body.String())
	}
	if n := na.Load() + nb.Load() + nc.Load(); n != 2 {
		t.Errorf("backends got %d attempts, want 2 (one retry)", n)
	}
}

func TestNoRetryOnServerError(t *testing.T) {
	broken, nb := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	good, ng := countingServer(t, func(w http.ResponseWriter, r *http.Request) {})
	mux := retryMux(t, []*url.URL{broken, good}, 1)

	if rec := post(mux, "{}"); rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500 passed through", rec.Code)
	}
	if nb.Load() != 1 || ng.Load() != 0 {
		t.Errorf("attempts: broken %d, good %d; want 1 and 0", nb.Load(), ng.Load())
	}
}

func TestRetryRejectsLargeBody(t *testing.T) {
	good, n := countingServer(t, func(w http.ResponseWriter, r *http.Request) {})
	mux := retryMux(t, []*url.URL{good}, 1)

	if rec := post(mux, strings.Repeat("x", maxBody+1)); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", rec.Code)
	}
	if n.Load() != 0 {
		t.Error("oversized request was forwarded")
	}
}

func TestRetryBudget(t *testing.T) {
	b := newRetryBudget(0.5)
	for i := 0; i < retryReserve; i++ {
		if !b.spend() {
			t.Fatalf("retry %d refused, want the full reserve of %d", i, retryReserve)
		}
	}
	if b.spend() {
		t.Fatal("retry allowed with the reserve spent")
	}
	b.request()
	if b.spend() {
		t.Fatal("half a token allowed a retry")
	}
	b.request()
	if !b.spend() {
		t.Fatal("two requests at ratio 0.5 did not earn a retry")
	}
	for i := 0; i < 100; i++ {
		b.request()
	}
	if b.tokens != retryReserve {
		t.Fatalf("budget grew to %v, want it capped at %d", b.tokens, retryReserve)
	}
}

func TestRetriesStopWhenBudgetSpent(t *testing.T) {
	busy := func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }
	a, na := countingServer(t, busy)
	b, nb := countingServer(t, busy)
	// An empty budget at 0.25 earns one retry every 4 requests.
	mux, _, err := newMux([]*url.URL{a, b}, config{
		policy: "round-robin",
		retry:  retryConfig{max: 1, budget: &retryBudget{ratio: 0.25}},
	})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 20; i++ {
		post(mux, "{}")
	}
	if n := na.Load() + nb.Load(); n != 25 {
		t.Errorf("backends got %d attempts for 20 requests, want 25 (5 retries)", n)
	}
	body := scrape(t, mux)
	wantMetric(t, body, `gateway_retries_total{result="sent"} 5`)
	wantMetric(t, body, `gateway_retries_total{result="budget_exhausted"} 15`)
}

func TestRetryBudgetRefundedWithNoBackendLeft(t *testing.T) {
	busy := func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }
	a, _ := countingServer(t, busy)
	budget := newRetryBudget(0.1)
	mux, _, err := newMux([]*url.URL{a}, config{
		policy: "round-robin",
		retry:  retryConfig{max: 1, budget: budget},
	})
	if err != nil {
		t.Fatal(err)
	}

	// With one backend no retry can be sent, so the budget stays full.
	for i := 0; i < 20; i++ {
		post(mux, "{}")
	}
	if budget.tokens != retryReserve {
		t.Errorf("budget at %v after 20 requests to one backend, want %d", budget.tokens, retryReserve)
	}
	wantMetric(t, scrape(t, mux), `gateway_retries_total{result="budget_exhausted"} 0`)
}
