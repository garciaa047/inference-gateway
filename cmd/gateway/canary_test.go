package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

// canaryCall sends a request for /canary to the admin port.
func canaryCall(set *members, method, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	set.adminMux().ServeHTTP(rec, httptest.NewRequest(method, "/canary", strings.NewReader(body)))
	return rec
}

// join registers a worker that serves the given version of model m.
func join(t *testing.T, set *members, u *url.URL, version string) {
	t.Helper()
	register(t, set, `{"url":"`+u.String()+`","instance":"`+version+`","model":"m","version":"`+version+`"}`)
}

// canaryGateway returns a gateway with a worker on v1 and one on v2 of model m.
func canaryGateway(t *testing.T, cfg config, h1, h2 http.HandlerFunc) (mux http.Handler, set *members, n1, n2 *atomic.Int32) {
	t.Helper()
	cfg.policy = "round-robin"
	mux, set, err := newMux(nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	u1, n1 := countingServer(t, h1)
	u2, n2 := countingServer(t, h2)
	join(t, set, u1, "v1")
	join(t, set, u2, "v2")
	return mux, set, n1, n2
}

func ok(w http.ResponseWriter, r *http.Request) {}

func TestCanaryGetsItsShare(t *testing.T) {
	mux, set, n1, n2 := canaryGateway(t, config{}, ok, ok)
	if rec := canaryCall(set, "POST", `{"model":"m","version":"v2","weight":0.2}`); rec.Code != http.StatusOK {
		t.Fatalf("POST /canary = %d %s", rec.Code, rec.Body)
	}
	for i := 0; i < 1000; i++ {
		post(mux, "{}")
	}
	// 200 expected, with a standard deviation of about 13.
	if got := n2.Load(); got < 120 || got > 280 || n1.Load()+got != 1000 {
		t.Errorf("canary got %d requests and the other worker %d, want about 200 and 800", got, n1.Load())
	}

	if rec := canaryCall(set, "DELETE", ""); rec.Code != http.StatusNoContent {
		t.Errorf("DELETE /canary = %d, want 204", rec.Code)
	}
	n1.Store(0)
	n2.Store(0)
	for i := 0; i < 10; i++ {
		post(mux, "{}")
	}
	if n1.Load() != 5 || n2.Load() != 5 {
		t.Errorf("after the canary ended the workers got %d and %d requests, want 5 each", n1.Load(), n2.Load())
	}
}

func TestCanaryFollowsReportedVersion(t *testing.T) {
	_, set, err := newMux(nil, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	canaryCall(set, "POST", `{"model":"m","version":"v2","weight":0.1}`)
	u, _ := url.Parse("http://127.0.0.1:1")
	for _, tc := range []struct {
		version        string
		stable, canary int
	}{{"v1", 1, 0}, {"v2", 0, 1}, {"v1", 1, 0}} { // upgraded in place, then back
		join(t, set, u, tc.version)
		if s, c := len(set.stable.Backends()), len(set.canary.Backends()); s != tc.stable || c != tc.canary {
			t.Errorf("worker on %s: %d stable and %d canary backends, want %d and %d", tc.version, s, c, tc.stable, tc.canary)
		}
	}
}

func TestFailedCanaryRequestIsRetriedOnStable(t *testing.T) {
	fail := func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }
	mux, set, n1, n2 := canaryGateway(t, config{retry: retryConfig{max: 1}}, ok, fail)
	canaryCall(set, "POST", `{"model":"m","version":"v2","weight":1}`)
	for i := 0; i < 5; i++ {
		if rec := post(mux, "{}"); rec.Code != http.StatusOK {
			t.Errorf("status = %d, want 200 from the stable worker", rec.Code)
		}
	}
	if n1.Load() != 5 || n2.Load() != 5 {
		t.Errorf("stable got %d requests and the canary %d, want 5 each", n1.Load(), n2.Load())
	}
}

func TestCanaryGroupsStandInForEachOther(t *testing.T) {
	mux, set, n1, n2 := canaryGateway(t, config{}, ok, ok)
	for _, tc := range []struct {
		weight string
		down   int // backend that is down
		n      *atomic.Int32
	}{{"1", 1, n1}, {"0.000001", 0, n2}} {
		canaryCall(set, "POST", `{"model":"m","version":"v2","weight":`+tc.weight+`}`)
		b := set.pool.Backends()[tc.down]
		b.SetHealthy(false)
		before := tc.n.Load()
		if rec := post(mux, "{}"); rec.Code != http.StatusOK || tc.n.Load() != before+1 {
			t.Errorf("backend %d down: status = %d, want 200 from the other one", tc.down, rec.Code)
		}
		b.SetHealthy(true)
	}
}

func TestCanaryRequests(t *testing.T) {
	_, set, err := newMux(nil, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, body string
		want         int
	}{
		{"GET", "", http.StatusNotFound},
		{"DELETE", "", http.StatusNotFound},
		{"POST", "v2", http.StatusBadRequest},
		{"POST", `{"model":"m","weight":0.1}`, http.StatusBadRequest},
		{"POST", `{"model":"m","version":"v2"}`, http.StatusBadRequest},
		{"POST", `{"model":"m","version":"v2","weight":1.1}`, http.StatusBadRequest},
		{"POST", `{"model":"m","version":"v2","weight":0.1,"max_errors":2}`, http.StatusBadRequest},
		{"POST", `{"model":"m","version":"v2","weight":0.1}`, http.StatusOK},
		{"POST", `{"model":"m","version":"v2","weight":0.5}`, http.StatusOK},
		{"POST", `{"model":"m","version":"v3","weight":0.1}`, http.StatusConflict},
		{"GET", "", http.StatusOK},
	} {
		if rec := canaryCall(set, tc.method, tc.body); rec.Code != tc.want {
			t.Errorf("%s %s = %d, want %d", tc.method, tc.body, rec.Code, tc.want)
		}
	}
	if got, want := strings.TrimSpace(canaryCall(set, "GET", "").Body.String()), `{"model":"m","version":"v2","weight":0.5,"max_errors":0.1,"rolled_back":false,"backends":0,"canary":{"requests":0,"errors":0},"stable":{"requests":0,"errors":0}}`; got != want {
		t.Errorf("GET /canary = %s, want %s", got, want)
	}
}
