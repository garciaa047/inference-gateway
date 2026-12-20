package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

// limitedMux returns a gateway in front of one healthy backend that lets each
// client send limit requests per second, counted in an in-memory Redis.
func limitedMux(t *testing.T, limit int) (http.Handler, *rateLimiter, *miniredis.Miniredis) {
	t.Helper()
	backend, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {})
	mr := miniredis.RunT(t)
	l := newRateLimiter(newRedisClient(mr.Addr()), limit, time.Second)
	l.now = func() time.Time { return time.Unix(100, 0) }
	mux, _, err := newMux([]*url.URL{backend}, config{policy: "round-robin", limit: l})
	if err != nil {
		t.Fatal(err)
	}
	return mux, l, mr
}

func send(h http.Handler, path, apiKey, remote string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, nil)
	if apiKey != "" {
		req.Header.Set("X-Api-Key", apiKey)
	}
	req.RemoteAddr = remote
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestRateLimitPerKey(t *testing.T) {
	mux, _, _ := limitedMux(t, 2)

	for i := 0; i < 2; i++ {
		if rec := send(mux, "/embed", "a", "192.0.2.1:1000"); rec.Code != http.StatusOK {
			t.Fatalf("request %d: status = %d, want 200", i, rec.Code)
		}
	}
	rec := send(mux, "/embed", "a", "192.0.2.1:1000")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("third request: status = %d, want 429", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want 1", got)
	}
	// Another key from the same address has its own count.
	if rec := send(mux, "/embed", "b", "192.0.2.1:1000"); rec.Code != http.StatusOK {
		t.Errorf("other key: status = %d, want 200", rec.Code)
	}
}

func TestRateLimitFallsBackToClientAddress(t *testing.T) {
	mux, _, _ := limitedMux(t, 1)

	send(mux, "/embed", "", "192.0.2.1:1000")
	// Same host from another port is the same client.
	if rec := send(mux, "/embed", "", "192.0.2.1:2000"); rec.Code != http.StatusTooManyRequests {
		t.Errorf("same address: status = %d, want 429", rec.Code)
	}
	if rec := send(mux, "/embed", "", "192.0.2.2:1000"); rec.Code != http.StatusOK {
		t.Errorf("other address: status = %d, want 200", rec.Code)
	}
}

func TestRateLimitResetsInNextWindow(t *testing.T) {
	mux, l, _ := limitedMux(t, 1)
	l.now = func() time.Time { return time.Unix(100, 600*int64(time.Millisecond)) }

	send(mux, "/embed", "a", "192.0.2.1:1000")
	rec := send(mux, "/embed", "a", "192.0.2.1:1000")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	// 400ms left in the window still asks for a whole second.
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want 1", got)
	}

	l.now = func() time.Time { return time.Unix(101, 0) }
	if rec := send(mux, "/embed", "a", "192.0.2.1:1000"); rec.Code != http.StatusOK {
		t.Errorf("next window: status = %d, want 200", rec.Code)
	}
}

func TestRateLimitKeysExpire(t *testing.T) {
	mux, _, mr := limitedMux(t, 5)

	send(mux, "/embed", "a", "192.0.2.1:1000")
	keys := mr.Keys()
	if len(keys) != 1 {
		t.Fatalf("keys = %v, want one", keys)
	}
	if ttl := mr.TTL(keys[0]); ttl <= 0 || ttl > time.Second {
		t.Errorf("ttl = %v, want at most one window", ttl)
	}
}

func TestRateLimitSkipsLocalEndpoints(t *testing.T) {
	mux, _, _ := limitedMux(t, 1)

	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("healthz %d: status = %d, want 200", i, rec.Code)
		}
	}
}

func TestRateLimitFailsOpenWithoutRedis(t *testing.T) {
	mux, _, mr := limitedMux(t, 1)
	mr.Close()

	for i := 0; i < 3; i++ {
		start := time.Now()
		if rec := send(mux, "/embed", "a", "192.0.2.1:1000"); rec.Code != http.StatusOK {
			t.Fatalf("request %d: status = %d, want 200 with Redis down", i, rec.Code)
		}
		if d := time.Since(start); d > time.Second {
			t.Errorf("request %d took %v with Redis down", i, d)
		}
	}
}

func TestRateLimitMetrics(t *testing.T) {
	mux, _, mr := limitedMux(t, 1)

	send(mux, "/embed", "a", "192.0.2.1:1000")
	send(mux, "/embed", "a", "192.0.2.1:1000")
	mr.Close()
	send(mux, "/embed", "a", "192.0.2.1:1000")

	body := scrape(t, mux)
	wantMetric(t, body, `gateway_rate_limit_total{result="allowed"} 1`)
	wantMetric(t, body, `gateway_rate_limit_total{result="limited"} 1`)
	wantMetric(t, body, `gateway_rate_limit_total{result="error"} 1`)
}
