package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func hedgeMux(t *testing.T, urls []*url.URL, after time.Duration, retries int) *http.ServeMux {
	t.Helper()
	mux, _, err := newMux(urls, config{
		policy: "round-robin",
		retry:  retryConfig{max: retries},
		hedge:  hedgeConfig{after: after},
	})
	if err != nil {
		t.Fatal(err)
	}
	return mux
}

// slowServer answers after delay, or notes that the request was cancelled first.
func slowServer(t *testing.T, delay time.Duration, cancelled *atomic.Int32) *url.URL {
	t.Helper()
	u, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		// The server only notices a closed connection once the body is read.
		io.Copy(io.Discard, r.Body)
		select {
		case <-time.After(delay):
			w.Write([]byte("slow"))
		case <-r.Context().Done():
			cancelled.Add(1)
		}
	})
	return u
}

func TestHedgeUsesFasterBackend(t *testing.T) {
	var cancelled atomic.Int32
	slow := slowServer(t, time.Second, &cancelled)
	fast, fastHits := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Write(append([]byte("fast:"), body...))
	})
	mux := hedgeMux(t, []*url.URL{slow, fast}, 20*time.Millisecond, 0)

	start := time.Now()
	rec := post(mux, "hello")
	if rec.Code != http.StatusOK || rec.Body.String() != "fast:hello" {
		t.Fatalf("got %d %q, want 200 from the fast backend with the body resent", rec.Code, rec.Body.String())
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("took %v, want about the hedge delay", d)
	}
	if fastHits.Load() != 1 {
		t.Errorf("fast backend got %d requests, want 1", fastHits.Load())
	}
	// The losing request is cancelled, so the slow backend can drop it.
	deadline := time.Now().Add(time.Second)
	for cancelled.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if cancelled.Load() != 1 {
		t.Error("slow backend's request was not cancelled")
	}
}

func TestNoHedgeWhenFirstAnswersInTime(t *testing.T) {
	first, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("first")) })
	second, secondHits := countingServer(t, func(w http.ResponseWriter, r *http.Request) {})
	mux := hedgeMux(t, []*url.URL{first, second}, 200*time.Millisecond, 0)

	rec := post(mux, "{}")
	if rec.Code != http.StatusOK || rec.Body.String() != "first" {
		t.Fatalf("got %d %q, want 200 first", rec.Code, rec.Body.String())
	}
	if secondHits.Load() != 0 {
		t.Errorf("second backend got %d requests, want none", secondHits.Load())
	}
}

func TestHedgeWaitsForOtherAfterFailure(t *testing.T) {
	// The first backend is slow and then fails; the hedge answers later but well.
	failing, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(40 * time.Millisecond)
		w.WriteHeader(http.StatusBadGateway)
	})
	good, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(60 * time.Millisecond)
		w.Write([]byte("ok"))
	})
	mux := hedgeMux(t, []*url.URL{failing, good}, 10*time.Millisecond, 0)

	if rec := post(mux, "{}"); rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("got %d %q, want 200 from the hedge", rec.Code, rec.Body.String())
	}
}

func TestHedgeFailuresFallBackToRetry(t *testing.T) {
	slowFail, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(50 * time.Millisecond)
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	fail, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	})
	good, goodHits := countingServer(t, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })
	mux := hedgeMux(t, []*url.URL{slowFail, fail, good}, 10*time.Millisecond, 1)

	if rec := post(mux, "{}"); rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("got %d %q, want 200 from the retry", rec.Code, rec.Body.String())
	}
	if goodHits.Load() != 1 {
		t.Errorf("good backend got %d requests, want 1", goodHits.Load())
	}
}

func TestHedgeSurvivesBackendDyingMidResponse(t *testing.T) {
	// Promises 100 bytes, sends 3 and hangs up. Behind a real server the proxy
	// panics here; the gateway must turn that into a 502, not crash.
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, buf, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		buf.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nabc")
		buf.Flush()
		conn.Close()
	}))
	defer broken.Close()
	bu, _ := url.Parse(broken.URL)
	gw := httptest.NewServer(hedgeMux(t, []*url.URL{bu}, 50*time.Millisecond, 0))
	defer gw.Close()

	resp, err := http.Post(gw.URL+"/embed", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", resp.StatusCode)
	}
}

func TestHedgeBudgetAndMetrics(t *testing.T) {
	var cancelled atomic.Int32
	slow := slowServer(t, 100*time.Millisecond, &cancelled)
	fast, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {})
	mux, _, err := newMux([]*url.URL{slow, fast}, config{
		policy: "round-robin",
		// Ratio 0 never refills, so only the reserve of 10 hedges is there.
		hedge: hedgeConfig{after: 10 * time.Millisecond, budget: newRetryBudget(0)},
	})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 24; i++ {
		if rec := post(mux, "{}"); rec.Code != http.StatusOK {
			t.Fatalf("request %d: status = %d, want 200", i, rec.Code)
		}
	}
	body := scrape(t, mux)
	wantMetric(t, body, `gateway_hedges_total{result="sent"} 10`)
	wantMetric(t, body, `gateway_hedges_total{result="won"} 10`)
	// How many requests start on the slow backend depends on where the hedges
	// left round-robin, so only check that some were denied.
	if strings.Contains(body, `gateway_hedges_total{result="budget_exhausted"} 0`+"\n") {
		t.Error("no hedge was denied after the budget ran out")
	}
}
