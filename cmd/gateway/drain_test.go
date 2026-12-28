package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"
)

// adminPost sends url to a path of the admin port.
func adminPost(set *members, path, url string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	set.adminMux().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"url":"`+url+`"}`)))
	return rec
}

func listBackends(t *testing.T, set *members) []backendState {
	t.Helper()
	rec := httptest.NewRecorder()
	set.adminMux().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/backends", nil))
	var states []backendState
	if err := json.Unmarshal(rec.Body.Bytes(), &states); err != nil || states == nil {
		t.Fatalf("GET /backends = %d %q, want a JSON list", rec.Code, rec.Body)
	}
	return states
}

func TestListBackends(t *testing.T) {
	static, _ := url.Parse("http://127.0.0.1:1")
	_, set, err := newMux([]*url.URL{static}, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	register(t, set, `{"url":"http://127.0.0.1:2"}`)
	set.pool.Backends()[1].SetHealthy(false)

	want := []backendState{{URL: "http://127.0.0.1:1", Healthy: true}, {URL: "http://127.0.0.1:2"}}
	if got := listBackends(t, set); !reflect.DeepEqual(got, want) {
		t.Errorf("backends = %+v, want %+v", got, want)
	}
}

func TestListBackendsEmpty(t *testing.T) {
	_, set, err := newMux(nil, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	if got := listBackends(t, set); len(got) != 0 {
		t.Errorf("backends = %+v, want none", got)
	}
}

func TestDrainFinishesRequestsInFlight(t *testing.T) {
	arrived, release := make(chan struct{}), make(chan struct{})
	old, oldHits := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
		close(arrived) // panics on a second request, which must not come
		<-release
	})
	mux, set, err := newMux([]*url.URL{old}, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan int)
	go func() { done <- post(mux, "{}").Code }()
	<-arrived

	other, otherHits := countingServer(t, func(w http.ResponseWriter, r *http.Request) {})
	set.add(other, true, backendRequest{})
	rec := adminPost(set, "/drain", old.String())
	var state backendState
	json.Unmarshal(rec.Body.Bytes(), &state)
	if want := (backendState{URL: old.String(), Healthy: true, Draining: true, InFlight: 1}); state != want {
		t.Errorf("drain answered %d %+v, want %+v", rec.Code, state, want)
	}
	for i := 0; i < 4; i++ {
		if rec := post(mux, "{}"); rec.Code != http.StatusOK {
			t.Errorf("request while draining: status = %d, want 200", rec.Code)
		}
	}
	if oldHits.Load() != 1 || otherHits.Load() != 4 {
		t.Errorf("draining backend got %d requests and the other %d, want 1 and 4", oldHits.Load(), otherHits.Load())
	}

	close(release)
	if code := <-done; code != http.StatusOK {
		t.Errorf("request in flight ended with %d, want 200", code)
	}
	if got := listBackends(t, set)[0]; got.InFlight != 0 || !got.Draining {
		t.Errorf("state after the last request = %+v, want draining with none in flight", got)
	}
}

func TestDrainOutlastsHeartbeatsUntilUndrain(t *testing.T) {
	_, set, err := newMux(nil, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	const u = "http://127.0.0.1:2"
	register(t, set, `{"url":"`+u+`"}`)
	adminPost(set, "/drain", u)
	register(t, set, `{"url":"`+u+`"}`)
	if !listBackends(t, set)[0].Draining {
		t.Error("a heartbeat ended the drain")
	}
	if rec := adminPost(set, "/undrain", u); rec.Code != http.StatusOK {
		t.Errorf("undrain: status = %d, want 200", rec.Code)
	}
	if listBackends(t, set)[0].Draining {
		t.Error("still draining after /undrain")
	}
}

func TestDrainedBackendExpires(t *testing.T) {
	_, set, err := newMux(nil, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1000, 0)
	set.now = func() time.Time { return now }
	register(t, set, `{"url":"http://127.0.0.1:2"}`)
	adminPost(set, "/drain", "http://127.0.0.1:2")
	now = now.Add(10 * time.Second)
	set.expire(6 * time.Second)
	if got := listBackends(t, set); len(got) != 0 {
		t.Errorf("backends = %+v, want none after the drained one went silent", got)
	}
}

func TestDrainUnknownBackend(t *testing.T) {
	_, set, err := newMux(nil, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/drain", "/undrain"} {
		if rec := adminPost(set, path, "http://127.0.0.1:2"); rec.Code != http.StatusNotFound {
			t.Errorf("%s of an unknown backend: status = %d, want 404", path, rec.Code)
		}
		if rec := adminPost(set, path, "nonsense"); rec.Code != http.StatusBadRequest {
			t.Errorf("%s of a bad URL: status = %d, want 400", path, rec.Code)
		}
	}
}

func TestRestartedWorkerEndsDrain(t *testing.T) {
	_, set, err := newMux(nil, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	const u = "http://127.0.0.1:2"
	register(t, set, `{"url":"`+u+`","instance":"old"}`)
	adminPost(set, "/drain", u)
	register(t, set, `{"url":"`+u+`","instance":"old"}`)
	if !listBackends(t, set)[0].Draining {
		t.Error("a heartbeat from the draining process ended the drain")
	}
	register(t, set, `{"url":"`+u+`","instance":"new"}`)
	if listBackends(t, set)[0].Draining {
		t.Error("still draining after a new process registered at the URL")
	}
}
