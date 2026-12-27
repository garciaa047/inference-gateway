package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/garciaa047/inference-gateway/internal/balancer"
)

// fakeClock is a settable time source for ejectors.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func testEjector(threshold int, d time.Duration) (*ejector, *fakeClock) {
	u, _ := url.Parse("http://backend:9000")
	clock := &fakeClock{t: time.Now()}
	e := newEjector(&balancer.Backend{URL: u}, ejectConfig{threshold: threshold, duration: d, max: 8 * d})
	e.now = clock.now
	return e, clock
}

func TestEjectAfterConsecutiveErrors(t *testing.T) {
	e, _ := testEjector(3, time.Hour)
	for _, code := range []int{500, 502, 200, 503, 504, 404} {
		e.record(code)
	}
	if !e.backend.Healthy() {
		t.Fatal("ejected although errors were never 3 in a row")
	}
	for i := 0; i < 3; i++ {
		e.record(502)
	}
	if e.backend.Healthy() {
		t.Fatal("not ejected after 3 errors in a row")
	}
}

func TestClientCancellationsIgnored(t *testing.T) {
	e, _ := testEjector(3, time.Hour)
	for _, code := range []int{502, 502, statusClientClosed, 502} {
		e.record(code)
	}
	if e.backend.Healthy() {
		t.Fatal("a cancelled request reset the error count")
	}
}

func TestEjectionEnds(t *testing.T) {
	e, clock := testEjector(2, 10*time.Second)
	e.record(502)
	e.record(502)
	e.backend.EjectUntil(clock.t.Add(-time.Second)) // the real clock can't be moved; end it by hand
	clock.advance(10 * time.Second)

	// Errors from requests that were in flight count again only after the end.
	e.record(502)
	if !e.backend.Healthy() {
		t.Fatal("one error after the ejection ended ejected the backend again")
	}
	e.record(502)
	if e.backend.Healthy() {
		t.Fatal("backend that keeps failing was not ejected again")
	}
}

func TestErrorsDuringEjectionIgnored(t *testing.T) {
	e, clock := testEjector(2, 10*time.Second)
	e.record(502)
	e.record(502)
	first := e.until
	clock.advance(time.Second)
	for i := 0; i < 4; i++ {
		e.record(502)
	}
	if e.until != first {
		t.Fatalf("errors during an ejection moved its end from %v to %v", first, e.until)
	}
}

func TestGatewayEjectsFailingBackend(t *testing.T) {
	var badHits atomic.Int32
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		badHits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer bad.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer good.Close()

	bu, _ := url.Parse(bad.URL)
	gu, _ := url.Parse(good.URL)
	mux, _, err := newMux([]*url.URL{bu, gu}, config{policy: "round-robin", eject: ejectConfig{threshold: 2, duration: time.Hour}})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 10; i++ {
		mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/embed", nil))
	}
	if n := badHits.Load(); n != 2 {
		t.Fatalf("failing backend got %d requests, want 2 before it was ejected", n)
	}
}

// ejectAgain lets the current ejection end and fails threshold requests, and
// returns how long the new ejection lasts.
func ejectAgain(e *ejector, clock *fakeClock) time.Duration {
	clock.t = e.until
	for i := 0; i < e.cfg.threshold; i++ {
		e.record(502)
	}
	return e.until.Sub(clock.t)
}

func TestEjectionBackoffDoublesAndCaps(t *testing.T) {
	e, clock := testEjector(1, time.Second)
	var got []time.Duration
	for i := 0; i < 6; i++ {
		got = append(got, ejectAgain(e, clock))
	}
	want := []time.Duration{1, 2, 4, 8, 8, 8}
	for i := range want {
		if got[i] != want[i]*time.Second {
			t.Fatalf("ejection times = %v, want %v seconds", got, want)
		}
	}
}

func TestSuccessAfterReadmissionResetsBackoff(t *testing.T) {
	e, clock := testEjector(1, time.Second)
	ejectAgain(e, clock)
	ejectAgain(e, clock) // 2s

	// A success from a request that started before the ejection keeps the backoff.
	e.record(200)
	if d := ejectAgain(e, clock); d != 4*time.Second {
		t.Fatalf("ejection after a stale success lasted %v, want 4s", d)
	}

	clock.t = e.until
	e.record(200)
	if d := ejectAgain(e, clock); d != time.Second {
		t.Fatalf("ejection after a success lasted %v, want the base 1s", d)
	}
}

func TestSheddingBackendNotEjected(t *testing.T) {
	var busyHits atomic.Int32
	busy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		busyHits.Add(1)
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer busy.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer good.Close()

	bu, _ := url.Parse(busy.URL)
	gu, _ := url.Parse(good.URL)
	mux, _, err := newMux([]*url.URL{bu, gu}, config{policy: "round-robin", eject: ejectConfig{threshold: 2, duration: time.Hour}})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 10; i++ {
		mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/embed", nil))
	}
	if n := busyHits.Load(); n != 5 {
		t.Fatalf("shedding backend got %d requests, want 5 (not ejected)", n)
	}
}

func TestSheddingWithRetryReachesAnotherBackend(t *testing.T) {
	busy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer busy.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer good.Close()

	bu, _ := url.Parse(busy.URL)
	gu, _ := url.Parse(good.URL)
	mux, _, err := newMux([]*url.URL{bu, gu}, config{
		policy: "round-robin",
		eject:  ejectConfig{threshold: 2, duration: time.Hour},
		retry:  retryConfig{max: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d: status %d, want 200 after a retry", i, rec.Code)
		}
	}
}

func TestShedding(t *testing.T) {
	with := http.Header{"Retry-After": {"1"}}
	if !shedding(503, with) {
		t.Error("503 with Retry-After should count as shedding")
	}
	if shedding(503, http.Header{}) {
		t.Error("503 without Retry-After should count as a failure")
	}
	if shedding(502, with) {
		t.Error("502 should count as a failure")
	}
}

func TestEjectGateCapsEjections(t *testing.T) {
	for _, tc := range []struct {
		backends int
		fraction float64
		want     int // backends ejected after all of them fail
	}{
		{1, 0.5, 0},
		{2, 0.5, 1},
		{3, 0.5, 1},
		{4, 0.5, 2},
		{3, 1, 3},
	} {
		var all []*balancer.Backend
		for i := 0; i < tc.backends; i++ {
			u, _ := url.Parse(fmt.Sprintf("http://backend%d:9000", i))
			all = append(all, &balancer.Backend{URL: u})
		}
		gate := &ejectGate{backends: func() []*balancer.Backend { return all }, fraction: tc.fraction}
		for _, b := range all {
			e := newEjector(b, ejectConfig{threshold: 2, duration: time.Hour, max: time.Hour})
			e.gate = gate
			e.record(502)
			e.record(502)
		}
		got := 0
		for _, b := range all {
			if b.Ejected() {
				got++
			}
		}
		if got != tc.want {
			t.Errorf("%d backends, fraction %v: %d ejected, want %d", tc.backends, tc.fraction, got, tc.want)
		}
	}
}

func TestEjectGateAllowsAnotherOnceOneReturns(t *testing.T) {
	ua, _ := url.Parse("http://a:9000")
	ub, _ := url.Parse("http://b:9000")
	a, b := &balancer.Backend{URL: ua}, &balancer.Backend{URL: ub}
	gate := &ejectGate{backends: func() []*balancer.Backend { return []*balancer.Backend{a, b} }, fraction: 0.5}
	if !gate.eject(a, time.Now().Add(time.Hour)) {
		t.Fatal("first ejection refused")
	}
	if gate.eject(b, time.Now().Add(time.Hour)) {
		t.Fatal("second ejection allowed while the first lasts")
	}
	a.EjectUntil(time.Now().Add(-time.Millisecond)) // first ejection over
	if !gate.eject(b, time.Now().Add(time.Hour)) {
		t.Fatal("ejection refused after the first one ended")
	}
}

func TestEjectGateDoesNotCountDrainingBackends(t *testing.T) {
	ua, _ := url.Parse("http://a:9000")
	ub, _ := url.Parse("http://b:9000")
	a, b := &balancer.Backend{URL: ua}, &balancer.Backend{URL: ub}
	gate := &ejectGate{backends: func() []*balancer.Backend { return []*balancer.Backend{a, b} }, fraction: 0.5}
	a.SetDraining(true)
	if gate.eject(b, time.Now().Add(time.Hour)) {
		t.Error("ejected the only backend that still takes requests")
	}
}
