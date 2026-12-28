package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"
)

func register(t *testing.T, set *members, body string) int {
	t.Helper()
	rec := httptest.NewRecorder()
	set.adminMux().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/register", strings.NewReader(body)))
	return rec.Code
}

func TestRegisteredBackendGetsRequests(t *testing.T) {
	worker, n := countingServer(t, func(w http.ResponseWriter, r *http.Request) {})
	mux, set, err := newMux(nil, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}

	if rec := post(mux, "{}"); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("before registration: status = %d, want 503", rec.Code)
	}
	if code := register(t, set, `{"url":"`+worker.String()+`"}`); code != http.StatusNoContent {
		t.Fatalf("register: status = %d, want 204", code)
	}
	if rec := post(mux, "{}"); rec.Code != http.StatusOK {
		t.Fatalf("after registration: status = %d, want 200", rec.Code)
	}
	if n.Load() != 1 {
		t.Errorf("worker got %d requests, want 1", n.Load())
	}
}

func TestRegisterTwiceKeepsOneBackend(t *testing.T) {
	static, _ := url.Parse("http://127.0.0.1:1")
	_, set, err := newMux([]*url.URL{static}, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		register(t, set, `{"url":"http://127.0.0.1:2"}`)
	}
	register(t, set, `{"url":"http://127.0.0.1:1"}`) // same as the static one
	if got := len(set.pool.Backends()); got != 2 {
		t.Errorf("pool has %d backends, want 2", got)
	}
}

func TestRegisterRejectsBadRequests(t *testing.T) {
	_, set, err := newMux(nil, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{`not json`, `{}`, `{"url":"localhost:9000"}`, `{"url":"/embed"}`} {
		if code := register(t, set, body); code != http.StatusBadRequest {
			t.Errorf("body %s: status = %d, want 400", body, code)
		}
	}
	if got := len(set.pool.Backends()); got != 0 {
		t.Errorf("pool has %d backends after bad requests, want 0", got)
	}
}

func TestSilentBackendsExpire(t *testing.T) {
	static, _ := url.Parse("http://127.0.0.1:1")
	mux, set, err := newMux([]*url.URL{static}, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1000, 0)
	set.now = func() time.Time { return now }

	register(t, set, `{"url":"http://127.0.0.1:2"}`)
	register(t, set, `{"url":"http://127.0.0.1:3"}`)
	post(mux, "{}") // gives the backends metric series
	post(mux, "{}")
	post(mux, "{}")

	now = now.Add(4 * time.Second)
	register(t, set, `{"url":"http://127.0.0.1:3"}`) // heartbeat
	now = now.Add(4 * time.Second)
	set.expire(6 * time.Second)

	var got []string
	for _, b := range set.pool.Backends() {
		got = append(got, b.URL.String())
	}
	want := []string{"http://127.0.0.1:1", "http://127.0.0.1:3"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("backends after expiry = %v, want %v", got, want)
	}
	if body := scrape(t, mux); strings.Contains(body, "127.0.0.1:2") {
		t.Error("metrics still list the expired backend")
	}

	// It comes back when it registers again.
	register(t, set, `{"url":"http://127.0.0.1:2"}`)
	if n := len(set.pool.Backends()); n != 3 {
		t.Errorf("%d backends after re-registering, want 3", n)
	}
}

func TestBackendsShowReportedModel(t *testing.T) {
	_, set, err := newMux(nil, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{"v1", "v2"} { // the worker is upgraded in place
		register(t, set, `{"url":"http://127.0.0.1:2","instance":"`+version+`","model":"minilm","version":"`+version+`"}`)
		rec := httptest.NewRecorder()
		set.adminMux().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/backends", nil))
		if want := `"model":"minilm","version":"` + version + `"`; !strings.Contains(rec.Body.String(), want) {
			t.Errorf("GET /backends = %s, want %s in it", rec.Body, want)
		}
	}
}
