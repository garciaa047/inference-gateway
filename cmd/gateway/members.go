package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/garciaa047/inference-gateway/internal/balancer"
)

// members keeps track of the gateway's backends: the ones given with -backend
// and the ones that registered themselves over the admin port.
type members struct {
	pool   *balancer.Pool // all backends; each one is also in stable or canary
	stable *balancer.Pool
	canary *balancer.Pool // serving the version that split has as its canary
	split  *split
	build  func(u *url.URL) target
	drop   func(u *url.URL) // called after a backend is removed; may be nil
	health healthConfig
	now    func() time.Time

	mu    sync.Mutex
	byURL map[string]*member
}

// target is a backend and how to check that it is healthy.
type target struct {
	backend *balancer.Backend
	check   healthCheck
	close   func() // called when the backend is removed; may be nil
}

type member struct {
	target
	group    *balancer.Pool // members.stable or members.canary
	static   bool           // from -backend
	instance string         // process that sent the last heartbeat, empty if unknown
	model    string         // model and version it said it serves, empty if unknown
	version  string
	lastSeen time.Time // last registration or heartbeat
	stop     context.CancelFunc
}

// healthConfig says how to probe backends. A zero interval turns probing off.
type healthConfig struct {
	interval time.Duration
	timeout  time.Duration // for one probe
	path     string        // what to GET on HTTP backends; empty means /healthz
}

func newMembers(build func(*url.URL) target, health healthConfig) *members {
	return &members{
		pool:   balancer.NewPool(),
		stable: balancer.NewPool(),
		canary: balancer.NewPool(),
		split:  &split{},
		build:  build,
		health: health,
		now:    time.Now,
		byURL:  map[string]*member{},
	}
}

// add puts a backend in the pool, or for one already there, records that it
// was just heard from. It reports whether the backend is new. req.Instance tells the
// processes at one URL apart: a drain ends when a new one takes over, as after an
// upgrade, but not on a heartbeat from the one being drained.
func (m *members) add(u *url.URL, static bool, req backendRequest) bool {
	key := u.String()
	m.mu.Lock()
	defer m.mu.Unlock()
	if mb, ok := m.byURL[key]; ok {
		mb.lastSeen = m.now()
		mb.model, mb.version = req.Model, req.Version
		m.place(mb, m.split.current.Load())
		if req.Instance != "" && req.Instance != mb.instance {
			mb.instance = req.Instance
			if mb.backend.SetDraining(false) {
				slog.Info("drained backend restarted", "backend", u.Redacted())
			}
		}
		return false
	}
	ctx, stop := context.WithCancel(context.Background())
	mb := &member{target: m.build(u), static: static, instance: req.Instance, model: req.Model, version: req.Version, lastSeen: m.now(), stop: stop}
	m.byURL[key] = mb
	m.pool.Add(mb.backend)
	m.place(mb, m.split.current.Load())
	if m.health.interval > 0 {
		go checkHealth(ctx, mb.check, mb.backend, m.health.interval)
	}
	return true
}

// expire removes the registered backends not heard from for longer than ttl.
// Backends from -backend never expire.
func (m *members) expire(ttl time.Duration) {
	cutoff := m.now().Add(-ttl)
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, mb := range m.byURL {
		if mb.static || !mb.lastSeen.Before(cutoff) {
			continue
		}
		delete(m.byURL, key)
		m.pool.Remove(mb.backend)
		mb.group.Remove(mb.backend)
		mb.stop()
		if mb.close != nil {
			mb.close()
		}
		if m.drop != nil {
			m.drop(mb.backend.URL)
		}
		slog.Warn("backend expired, no heartbeat", "backend", mb.backend.URL.Redacted(), "last_seen", mb.lastSeen)
	}
}

// expireEvery runs expire until ctx ends, checking a few times per ttl so a
// silent backend is gone soon after its ttl runs out.
func (m *members) expireEvery(ctx context.Context, ttl time.Duration) {
	t := time.NewTicker(ttl / 4)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			m.expire(ttl)
		}
	}
}

// setDraining starts or ends the draining of the backend with the given URL. It
// returns nil when there is no such backend.
func (m *members) setDraining(u *url.URL, on bool) *balancer.Backend {
	m.mu.Lock()
	defer m.mu.Unlock()
	mb, ok := m.byURL[u.String()]
	if !ok {
		return nil
	}
	if mb.backend.SetDraining(on) {
		slog.Info("backend draining changed", "backend", u.Redacted(), "draining", on, "in_flight", mb.backend.InFlight())
	}
	return mb.backend
}

// backendRequest is the body of every POST on the admin port.
type backendRequest struct {
	URL string `json:"url"`

	// Only when registering.
	Instance string `json:"instance"`
	Model    string `json:"model"`
	Version  string `json:"version"`
}

// readBackend reads a request and the backend URL in it. If the body is no good it
// answers 400 and returns false.
func readBackend(w http.ResponseWriter, r *http.Request) (u *url.URL, req backendRequest, ok bool) {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return nil, req, false
	}
	u, err := parseBackend(req.URL)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return nil, req, false
	}
	return u, req, true
}

// handleRegister serves POST /register on the admin port. Workers call it when
// they start and then every few seconds as a heartbeat.
func (m *members) handleRegister(w http.ResponseWriter, r *http.Request) {
	u, req, ok := readBackend(w, r)
	if !ok {
		return
	}
	if m.add(u, false, req) {
		slog.Info("backend registered", "backend", u.Redacted())
	}
	w.WriteHeader(http.StatusNoContent)
}

// backendState is what the admin port tells about one backend.
type backendState struct {
	URL      string `json:"url"`
	Healthy  bool   `json:"healthy"` // passes its health checks and is not ejected
	Draining bool   `json:"draining"`
	InFlight int64  `json:"in_flight"`
	Model    string `json:"model,omitempty"` // as reported by a worker that registered
	Version  string `json:"version,omitempty"`
}

// state describes b, or returns false if it was removed in the meantime.
func (m *members) state(b *balancer.Backend) (backendState, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	mb, ok := m.byURL[b.URL.String()]
	if !ok {
		return backendState{}, false
	}
	return backendState{URL: b.URL.String(), Healthy: b.Healthy(), Draining: b.Draining(), InFlight: b.InFlight(), Model: mb.model, Version: mb.version}, true
}

// handleBackends serves GET /backends on the admin port.
func (m *members) handleBackends(w http.ResponseWriter, r *http.Request) {
	states := []backendState{} // not nil, so that no backends is [] in JSON
	for _, b := range m.pool.Backends() {
		if s, ok := m.state(b); ok {
			states = append(states, s)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(states)
}

// handleDrain serves POST /drain (on is true) and POST /undrain on the admin port.
// It answers at once with the backend's state; the backend can be stopped when
// GET /backends shows nothing in flight.
func (m *members) handleDrain(on bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		u, _, ok := readBackend(w, r)
		if !ok {
			return
		}
		var s backendState
		b := m.setDraining(u, on)
		if b != nil {
			s, ok = m.state(b)
		}
		if b == nil || !ok {
			http.Error(w, "no such backend", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(s)
	}
}

// adminMux serves the admin port, which is kept apart from the public one so
// clients can't add backends.
func (m *members) adminMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /register", m.handleRegister)
	mux.HandleFunc("GET /backends", m.handleBackends)
	mux.HandleFunc("POST /drain", m.handleDrain(true))
	mux.HandleFunc("POST /undrain", m.handleDrain(false))
	mux.HandleFunc("GET /canary", m.handleCanary)
	mux.HandleFunc("POST /canary", m.handleSetCanary)
	mux.HandleFunc("DELETE /canary", m.handleEndCanary)
	return mux
}
