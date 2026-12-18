package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// scrape returns the body of GET /metrics.
func scrape(t *testing.T, h http.Handler) string {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics: status = %d, want 200", rec.Code)
	}
	return rec.Body.String()
}

func wantMetric(t *testing.T, body, line string) {
	t.Helper()
	if !strings.Contains(body, line+"\n") {
		t.Errorf("metrics are missing %q", line)
	}
}

func TestMetricsCountRequestsPerBackend(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/bad" {
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer up.Close()
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()

	uu, _ := url.Parse(up.URL)
	du, _ := url.Parse(down.URL)
	mux := mustMux(t, []*url.URL{uu, du}, "round-robin", 0)

	// Round-robin sends the first and third request to the live backend.
	for _, path := range []string{"/embed", "/embed", "/bad", "/embed"} {
		mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, path, nil))
	}

	body := scrape(t, mux)
	wantMetric(t, body, `gateway_requests_total{backend="`+up.URL+`",code="200"} 1`)
	wantMetric(t, body, `gateway_requests_total{backend="`+up.URL+`",code="400"} 1`)
	wantMetric(t, body, `gateway_requests_total{backend="`+down.URL+`",code="502"} 2`)
	wantMetric(t, body, `gateway_request_duration_seconds_count{backend="`+up.URL+`"} 2`)
	wantMetric(t, body, `gateway_request_duration_seconds_count{backend="`+down.URL+`"} 2`)
}

func TestMetricsCountAbortedResponse(t *testing.T) {
	m := newMetrics()
	h := m.instrument("b", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		panic(http.ErrAbortHandler)
	}))

	func() {
		defer func() { recover() }()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/embed", nil))
	}()

	wantMetric(t, scrape(t, m.handler()), `gateway_requests_total{backend="b",code="200"} 1`)
}

func TestMetricsInFlight(t *testing.T) {
	m := newMetrics()
	var during string
	h := m.instrument("b", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		during = scrape(t, m.handler())
	}))

	wantMetric(t, scrape(t, m.handler()), `gateway_requests_in_flight{backend="b"} 0`)
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/embed", nil))
	wantMetric(t, during, `gateway_requests_in_flight{backend="b"} 1`)
	wantMetric(t, scrape(t, m.handler()), `gateway_requests_in_flight{backend="b"} 0`)
}

func TestClientCancelNotCountedAs502(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer backend.Close()
	u, _ := url.Parse(backend.URL)
	mux := mustMux(t, []*url.URL{u}, "round-robin", 0)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the client is gone before the gateway forwards the request
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", nil).WithContext(ctx))

	if rec.Code != statusClientClosed {
		t.Errorf("status = %d, want %d", rec.Code, statusClientClosed)
	}
	body := scrape(t, mux)
	wantMetric(t, body, `gateway_requests_total{backend="`+backend.URL+`",code="499"} 1`)
	if strings.Contains(body, `code="502"`) {
		t.Error("client cancellation was counted as a 502")
	}
}
