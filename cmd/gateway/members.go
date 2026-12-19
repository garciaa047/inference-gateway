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
	pool   *balancer.Pool
	build  func(u *url.URL) *balancer.Backend
	health healthConfig
	now    func() time.Time

	mu    sync.Mutex
	byURL map[string]*member
}

type member struct {
	backend  *balancer.Backend
	static   bool      // from -backend
	lastSeen time.Time // last registration or heartbeat
	stop     context.CancelFunc
}

// healthConfig says how to probe backends. A zero interval turns probing off.
type healthConfig struct {
	interval time.Duration
	client   *http.Client
}

func newMembers(build func(*url.URL) *balancer.Backend, health healthConfig) *members {
	return &members{
		pool:   balancer.NewPool(),
		build:  build,
		health: health,
		now:    time.Now,
		byURL:  map[string]*member{},
	}
}

// add puts a backend in the pool, or for one already there, records that it
// was just heard from. It reports whether the backend is new.
func (m *members) add(u *url.URL, static bool) bool {
	key := u.String()
	m.mu.Lock()
	defer m.mu.Unlock()
	if mb, ok := m.byURL[key]; ok {
		mb.lastSeen = m.now()
		return false
	}
	ctx, stop := context.WithCancel(context.Background())
	mb := &member{backend: m.build(u), static: static, lastSeen: m.now(), stop: stop}
	m.byURL[key] = mb
	m.pool.Add(mb.backend)
	if m.health.interval > 0 {
		go checkHealth(ctx, m.health.client, mb.backend, m.health.interval)
	}
	return true
}

type registerRequest struct {
	URL string `json:"url"`
}

// handleRegister serves POST /register on the admin port. Workers call it when
// they start and then every few seconds as a heartbeat.
func (m *members) handleRegister(w http.ResponseWriter, r *http.Request) {
	var req registerRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	u, err := parseBackend(req.URL)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if m.add(u, false) {
		slog.Info("backend registered", "backend", u.Redacted())
	}
	w.WriteHeader(http.StatusNoContent)
}

// adminMux serves the admin port, which is kept apart from the public one so
// clients can't add backends.
func (m *members) adminMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /register", m.handleRegister)
	return mux
}
