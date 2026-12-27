package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"
)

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
