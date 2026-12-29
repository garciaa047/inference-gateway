package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeGateway is an admin port with a fixed set of backends. It writes down what
// happens to them.
type fakeGateway struct {
	mu       sync.Mutex
	backends []*backend
	canary   string // answer to GET /canary, empty for none
	events   []string
}

func (g *fakeGateway) find(url string) *backend {
	for _, b := range g.backends {
		if b.URL == url {
			return b
		}
	}
	return nil
}

func (g *fakeGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if r.URL.Path == "/backends" {
		json.NewEncoder(w).Encode(g.backends)
		for _, b := range g.backends {
			if b.Draining && b.InFlight > 0 {
				b.InFlight-- // one request finishes between polls
			}
		}
		return
	}
	if r.URL.Path == "/canary" && g.canary != "" {
		w.Write([]byte(g.canary))
		return
	}
	var req struct{ URL string }
	json.NewDecoder(r.Body).Decode(&req)
	b := g.find(req.URL)
	if b == nil {
		http.Error(w, "no such backend", http.StatusNotFound)
		return
	}
	b.Draining = r.URL.Path == "/drain"
	g.events = append(g.events, strings.TrimPrefix(r.URL.Path, "/")+" "+b.URL)
}

// newRollout returns a rollout of m to v2 on g, with workers that are replaced at once.
func newRollout(t *testing.T, g *fakeGateway) *rollout {
	t.Helper()
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	return &rollout{
		admin: u, client: srv.Client(), model: "m", version: "v2",
		timeout: 5 * time.Second, poll: time.Millisecond,
		replace: func(_ context.Context, target string) error {
			g.mu.Lock()
			defer g.mu.Unlock()
			b := g.find(target)
			if b.InFlight > 0 {
				t.Errorf("%s replaced with %d requests in flight", target, b.InFlight)
			}
			b.Version, b.Draining = "v2", false
			g.events = append(g.events, "replace "+target)
			return nil
		},
	}
}

func TestRolloutUpgradesOneAtATime(t *testing.T) {
	g := &fakeGateway{backends: []*backend{
		{URL: "a", Healthy: true, Model: "m", Version: "v1", InFlight: 3},
		{URL: "b", Healthy: true, Model: "m", Version: "v2"}, // done before
		{URL: "c", Healthy: true, Model: "other", Version: "v1"},
		{URL: "d", Healthy: true, Model: "m"},
	}}
	if err := newRollout(t, g).run(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"drain a", "replace a", "drain d", "replace d"}
	if !reflect.DeepEqual(g.events, want) {
		t.Errorf("events = %q, want %q", g.events, want)
	}
}

func TestRolloutStopsWhenReplacingFails(t *testing.T) {
	g := &fakeGateway{backends: []*backend{
		{URL: "a", Healthy: true, Model: "m", Version: "v1"},
		{URL: "b", Healthy: true, Model: "m", Version: "v1"},
	}}
	r := newRollout(t, g)
	failed := errors.New("image not found")
	r.replace = func(context.Context, string) error { return failed }
	if err := r.run(context.Background()); !errors.Is(err, failed) {
		t.Errorf("err = %v, want %v", err, failed)
	}
	// The old worker gets requests again and the next one is left alone.
	if want := []string{"drain a", "undrain a"}; !reflect.DeepEqual(g.events, want) {
		t.Errorf("events = %q, want %q", g.events, want)
	}
}

func TestRolloutStopsWhenNewWorkerIsNotReady(t *testing.T) {
	for name, state := range map[string]backend{
		"unhealthy":     {URL: "a", Model: "m", Version: "v2"},
		"wrong version": {URL: "a", Model: "m", Version: "v1", Healthy: true},
	} {
		t.Run(name, func(t *testing.T) {
			g := &fakeGateway{backends: []*backend{
				{URL: "a", Healthy: true, Model: "m", Version: "v0"},
				{URL: "b", Healthy: true, Model: "m", Version: "v0"},
			}}
			r := newRollout(t, g)
			r.timeout = 50 * time.Millisecond
			r.replace = func(context.Context, string) error {
				g.mu.Lock()
				defer g.mu.Unlock()
				*g.backends[0] = state
				return nil
			}
			if err := r.run(context.Background()); err == nil || !strings.Contains(err.Error(), "not ready") {
				t.Errorf("err = %v, want one saying the version is not ready", err)
			}
			if want := []string{"drain a"}; !reflect.DeepEqual(g.events, want) {
				t.Errorf("events = %q, want %q", g.events, want)
			}
		})
	}
}

func TestRolloutKeepsTheLastUsableBackend(t *testing.T) {
	g := &fakeGateway{backends: []*backend{
		{URL: "a", Healthy: true, Model: "m", Version: "v1"},
		{URL: "b", Model: "m", Version: "v2"},
		{URL: "c", Healthy: true, Draining: true, Model: "m", Version: "v2"},
	}}
	if err := newRollout(t, g).run(context.Background()); err == nil {
		t.Error("no error although no other backend could take the requests")
	}
	if len(g.events) != 0 {
		t.Errorf("events = %q, want none", g.events)
	}
}

func TestRolloutRefusesDuringCanary(t *testing.T) {
	g := &fakeGateway{canary: `{"model":"m","version":"v2","weight":0.1}`, backends: []*backend{
		{URL: "a", Healthy: true, Model: "m", Version: "v1"},
		{URL: "b", Healthy: true, Model: "m", Version: "v1"},
	}}
	if err := newRollout(t, g).run(context.Background()); err == nil || !strings.Contains(err.Error(), "canary") {
		t.Errorf("err = %v, want one about the canary", err)
	}
	if len(g.events) != 0 {
		t.Errorf("events = %q, want none", g.events)
	}
}

func TestRolloutUnknownModel(t *testing.T) {
	g := &fakeGateway{backends: []*backend{{URL: "a", Healthy: true}}}
	if err := newRollout(t, g).run(context.Background()); err == nil {
		t.Error("no error for a model no backend reports")
	}
}
