package main

import (
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/garciaa047/inference-gateway/internal/balancer"
)

const (
	// errorWindow is how far back the error rates of the canary and the stable
	// group are compared, in seconds.
	errorWindow = 30
	// minCanaryErrors is how many failed requests it takes to roll back, so one or
	// two at the start don't end a canary.
	minCanaryErrors = 5
)

// tally counts requests and how many of them failed.
type tally struct {
	Requests int `json:"requests"`
	Errors   int `json:"errors"`
}

func (t tally) rate() float64 {
	if t.Requests == 0 {
		return 0
	}
	return float64(t.Errors) / float64(t.Requests)
}

// window is a tally of the last errorWindow seconds, kept per second.
type window [errorWindow]struct {
	second int64
	tally
}

func (w *window) add(second int64, failed bool) {
	b := &w[second%errorWindow]
	if b.second != second {
		b.second, b.tally = second, tally{}
	}
	b.Requests++
	if failed {
		b.Errors++
	}
}

func (w *window) sum(second int64) tally {
	var t tally
	for _, b := range w {
		if b.second > second-errorWindow {
			t.Requests += b.Requests
			t.Errors += b.Errors
		}
	}
	return t
}

// comparison decides whether a canary fails more often than the stable group.
// Comparing the two leaves out trouble that hits both, such as an overload.
type comparison struct {
	maxErrors float64 // how much higher the canary's error rate may be

	mu             sync.Mutex
	canary, stable window
	rolledBack     bool
}

// record adds a finished request and reports whether the canary has to be rolled
// back because of it. It does so once.
func (c *comparison) record(now time.Time, onCanary, failed bool) bool {
	second := now.Unix()
	c.mu.Lock()
	defer c.mu.Unlock()
	if !onCanary {
		c.stable.add(second, failed)
		return false
	}
	c.canary.add(second, failed)
	if !failed || c.rolledBack {
		return false
	}
	t := c.canary.sum(second)
	if t.Errors < minCanaryErrors || t.rate() <= c.stable.sum(second).rate()+c.maxErrors {
		return false
	}
	c.rolledBack = true
	return true
}

// state returns both groups' tallies and whether the canary was rolled back.
func (c *comparison) state(now time.Time) (canary, stable tally, rolledBack bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.canary.sum(now.Unix()), c.stable.sum(now.Unix()), c.rolledBack
}

func (c *comparison) isRolledBack() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rolledBack
}

// watch returns next with every response it serves for b counted while there is a
// canary, and rolls the canary back when it fails too often.
func (m *members) watch(b *balancer.Backend, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		c := m.split.current.Load()
		if c == nil || rec.status == statusClientClosed || shedding(rec.status, rec.Header()) {
			return // the last two say nothing about the version
		}
		onCanary := slices.Contains(m.canary.Backends(), b)
		if c.errors.record(m.now(), onCanary, rec.status >= 500) {
			canary, stable, _ := c.errors.state(m.now())
			slog.Warn("canary rolled back", "model", c.model, "version", c.version,
				"errors", canary.Errors, "requests", canary.Requests, "stable_errors", stable.Errors, "stable_requests", stable.Requests)
		}
	})
}
