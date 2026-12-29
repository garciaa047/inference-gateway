package main

import (
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync/atomic"

	"github.com/garciaa047/inference-gateway/internal/balancer"
)

// canary is a model version that gets a set share of the requests, to try it out
// before all workers are upgraded.
type canary struct {
	model   string
	version string
	weight  float64 // share of requests, above 0 and at most 1
	errors  *comparison
}

func (c *canary) matches(mb *member) bool {
	return c != nil && mb.model == c.model && mb.version == c.version
}

// split balances over two groups of backends: those serving the canary version and
// all others. Each group has its own balancer. Without a canary every backend is in
// the stable group.
type split struct {
	stable, canary balancer.Balancer
	current        atomic.Pointer[canary] // nil when there is none
}

// Pick sends the canary's share of new requests to its group. Requests that were
// tried before go to the stable group, so a failing canary costs a retry and not an
// error. Whichever group is chosen, the other one steps in when it has no backend.
// That goes for a canary that was rolled back too: failing some requests beats
// failing all of them.
func (s *split) Pick(key uint64, skip ...*balancer.Backend) *balancer.Backend {
	c := s.current.Load()
	if c == nil {
		return s.stable.Pick(key, skip...)
	}
	if len(skip) == 0 && !c.errors.isRolledBack() && rand.Float64() < c.weight {
		if b := s.canary.Pick(key); b != nil {
			return b
		}
	}
	if b := s.stable.Pick(key, skip...); b != nil {
		return b
	}
	return s.canary.Pick(key, skip...)
}

// place puts a backend in the group it belongs to while c is the canary. m.mu must
// be held.
func (m *members) place(mb *member, c *canary) {
	group := m.stable
	if c.matches(mb) {
		group = m.canary
	}
	if group == mb.group {
		return
	}
	group.Add(mb.backend) // before leaving the old group, so it is never in none
	if mb.group != nil {
		mb.group.Remove(mb.backend)
	}
	mb.group = group
}

var (
	errOtherCanary = errors.New("another version is the canary, end that one first")
	errRolledBack  = errors.New("the canary was rolled back and still has workers, stop or replace those first")
)

// setCanary starts a canary, or replaces the settings of the one there is. That also
// starts a canary again that was rolled back.
func (m *members) setCanary(c *canary) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if old := m.split.current.Load(); old != nil && (old.model != c.model || old.version != c.version) {
		return errOtherCanary
	}
	m.split.current.Store(c)
	for _, mb := range m.byURL {
		m.place(mb, c)
	}
	slog.Info("canary set", "model", c.model, "version", c.version, "weight", c.weight)
	return nil
}

// endCanary makes the canary's backends ordinary ones. It reports whether there
// was a canary. A version that was rolled back can't become ordinary that way.
func (m *members) endCanary() (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.split.current.Load()
	if c == nil {
		return false, nil
	}
	if c.errors.isRolledBack() && len(m.canary.Backends()) > 0 {
		return true, errRolledBack
	}
	// Move the backends first: the stable group may be empty without them.
	for _, mb := range m.byURL {
		m.place(mb, nil)
	}
	m.split.current.Store(nil)
	slog.Info("canary ended", "model", c.model, "version", c.version)
	return true, nil
}

// canaryState is what the admin port tells about the canary.
type canaryState struct {
	Model      string  `json:"model"`
	Version    string  `json:"version"`
	Weight     float64 `json:"weight"`
	MaxErrors  float64 `json:"max_errors"`
	RolledBack bool    `json:"rolled_back"` // gets no requests while others can take them
	Backends   int     `json:"backends"`    // serving the canary version

	// Requests of the last 30 seconds, counting each try of a retried one.
	Canary tally `json:"canary"`
	Stable tally `json:"stable"`
}

// handleSetCanary serves POST /canary on the admin port.
func (m *members) handleSetCanary(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Model, Version string
		Weight         float64
		MaxErrors      float64 `json:"max_errors"`
	}
	req.MaxErrors = 0.1
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	if req.Model == "" || req.Version == "" {
		http.Error(w, "model and version are required", http.StatusBadRequest)
		return
	}
	if req.Weight <= 0 || req.Weight > 1 {
		http.Error(w, "weight must be above 0 and at most 1", http.StatusBadRequest)
		return
	}
	if req.MaxErrors < 0 || req.MaxErrors > 1 {
		http.Error(w, "max_errors must be from 0 to 1", http.StatusBadRequest)
		return
	}
	if err := m.setCanary(&canary{model: req.Model, version: req.Version, weight: req.Weight, errors: &comparison{maxErrors: req.MaxErrors}}); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	m.handleCanary(w, r)
}

// handleCanary serves GET /canary on the admin port.
func (m *members) handleCanary(w http.ResponseWriter, r *http.Request) {
	c := m.split.current.Load()
	if c == nil {
		http.Error(w, "no canary", http.StatusNotFound)
		return
	}
	s := canaryState{Model: c.model, Version: c.version, Weight: c.weight, MaxErrors: c.errors.maxErrors, Backends: len(m.canary.Backends())}
	s.Canary, s.Stable, s.RolledBack = c.errors.state(m.now())
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s)
}

// handleEndCanary serves DELETE /canary on the admin port.
func (m *members) handleEndCanary(w http.ResponseWriter, r *http.Request) {
	found, err := m.endCanary()
	if !found {
		http.Error(w, "no canary", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
