package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/garciaa047/inference-gateway/internal/balancer"
)

// poolEntry is one pool as written in the -pools file. Settings left out are
// taken from the gateway's flags.
type poolEntry struct {
	Name        string   `json:"name"`
	Path        string   `json:"path"`
	Backends    []string `json:"backends"`
	Policy      string   `json:"policy"`
	PrefixBytes int      `json:"prefix_bytes"`
	LoadFactor  *float64 `json:"load_factor"` // a pointer because 0 is a setting
	Timeout     string   `json:"timeout"`
	Health      string   `json:"health_path"`   // default /healthz
	MaxInFlight int      `json:"max_in_flight"` // default no limit
}

// loadPools reads the pools in a JSON file. The default pool's backends are
// needed to check that no backend is in two pools, since backends are told
// apart by URL in the metrics.
func loadPools(file string, defaults config, defaultBackends []*url.URL) ([]poolConfig, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	pools, err := parsePools(f, defaults, defaultBackends)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	return pools, nil
}

func parsePools(r io.Reader, defaults config, defaultBackends []*url.URL) ([]poolConfig, error) {
	var entries []poolEntry
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields() // a misspelled setting should not be ignored
	if err := dec.Decode(&entries); err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, errors.New("no pools given")
	}
	names, paths, owner := map[string]bool{}, map[string]bool{}, map[string]string{}
	for _, u := range defaultBackends {
		owner[u.String()] = "-backend"
	}
	var pools []poolConfig
	for i, e := range entries {
		if e.Name == "" {
			return nil, fmt.Errorf("pool %d has no name", i+1)
		}
		p, err := e.config(defaults)
		if err != nil {
			return nil, fmt.Errorf("pool %s: %w", e.Name, err)
		}
		if names[p.name] {
			return nil, fmt.Errorf("two pools are named %s", p.name)
		}
		if paths[p.path] {
			return nil, fmt.Errorf("pool %s: path %s already has a pool", p.name, p.path)
		}
		names[p.name], paths[p.path] = true, true
		for _, u := range p.backends {
			if o, ok := owner[u.String()]; ok {
				return nil, fmt.Errorf("pool %s: backend %s is already in %s", p.name, u.Redacted(), o)
			}
			owner[u.String()] = p.name
		}
		pools = append(pools, p)
	}
	return pools, nil
}

// config checks the entry and fills in what it leaves out.
func (e poolEntry) config(defaults config) (poolConfig, error) {
	p := poolConfig{name: e.Name, path: e.Path, policy: defaults.policy, timeout: defaults.timeout, health: e.Health, prefixBytes: defaults.prefix, loadFactor: defaults.load, maxInFlight: e.MaxInFlight}
	// Spaces and braces have a meaning in ServeMux patterns.
	if !strings.HasPrefix(e.Path, "/") || strings.ContainsAny(e.Path, " \t{}") {
		return p, fmt.Errorf("invalid path %q: want one like /v1/completions, or /v1/ for everything below it", e.Path)
	}
	if e.Path == "/" {
		return p, errors.New("path / is the default pool, set it up with -backend")
	}
	if e.Health != "" && !strings.HasPrefix(e.Health, "/") {
		return p, fmt.Errorf("invalid health_path %q: want one like /health", e.Health)
	}
	if e.MaxInFlight < 0 {
		return p, errors.New("max_in_flight must be >= 0")
	}
	if e.PrefixBytes < 0 {
		return p, errors.New("prefix_bytes must be at least 1")
	}
	if e.PrefixBytes > 0 {
		p.prefixBytes = e.PrefixBytes
	}
	if e.LoadFactor != nil {
		p.loadFactor = *e.LoadFactor
	}
	if !validLoadFactor(p.loadFactor) {
		return p, errors.New("load_factor must be 0 or at least 1")
	}
	var err error
	if p.backends, err = parseBackends(strings.Join(e.Backends, ",")); err != nil {
		return p, err
	}
	if e.Policy != "" {
		p.policy = e.Policy
	}
	if _, err := balancer.New(p.policy, balancer.NewPool(), p.loadFactor); err != nil {
		return p, err
	}
	if e.Timeout != "" {
		if p.timeout, err = time.ParseDuration(e.Timeout); err != nil {
			return p, err
		}
		if p.timeout < 0 {
			return p, errors.New("timeout must be >= 0")
		}
	}
	return p, nil
}
