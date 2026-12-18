// Package balancer chooses which backend serves each request.
package balancer

import (
	"fmt"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"
)

// Backend is one upstream server. Requests served through it are counted while
// they are in flight, which the least-connections policy uses. A backend starts
// healthy; balancers skip it while it is marked down or ejected.
type Backend struct {
	URL     *url.URL
	Handler http.Handler

	inflight     atomic.Int64
	down         atomic.Bool
	ejectedUntil atomic.Int64 // unix nanoseconds, 0 if never ejected
}

// ServeHTTP forwards the request to the backend's handler and tracks it as in
// flight until the handler returns.
func (b *Backend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.inflight.Add(1)
	defer b.inflight.Add(-1)
	b.Handler.ServeHTTP(w, r)
}

// InFlight reports how many requests the backend is serving right now.
func (b *Backend) InFlight() int64 {
	return b.inflight.Load()
}

// Healthy reports whether the backend may receive requests: it is not marked
// down and not ejected.
func (b *Backend) Healthy() bool {
	if b.down.Load() {
		return false
	}
	until := b.ejectedUntil.Load()
	return until == 0 || time.Now().UnixNano() >= until
}

// EjectUntil keeps balancers off the backend until t. Being marked down by a
// health check is separate: a backend is picked again only when both allow it.
func (b *Backend) EjectUntil(t time.Time) {
	b.ejectedUntil.Store(t.UnixNano())
}

// SetHealthy marks the backend up or down and reports whether that changed it.
func (b *Backend) SetHealthy(ok bool) bool {
	return b.down.Swap(!ok) != !ok
}

// Balancer picks the backend for the next request, leaving out the backends in
// skip (used to retry on a different one). It returns nil when every backend is
// down or skipped. Implementations are safe for concurrent use.
type Balancer interface {
	Pick(skip ...*Backend) *Backend
}

// usable reports whether b is healthy and not in skip.
func usable(b *Backend, skip []*Backend) bool {
	for _, s := range skip {
		if s == b {
			return false
		}
	}
	return b.Healthy()
}

// New returns the balancer for the named policy.
func New(policy string, backends []*Backend) (Balancer, error) {
	if len(backends) == 0 {
		return nil, fmt.Errorf("no backends")
	}
	switch policy {
	case "round-robin":
		return &RoundRobin{backends: backends}, nil
	case "least-conn":
		return &LeastConn{backends: backends}, nil
	}
	return nil, fmt.Errorf("unknown policy %q: want round-robin or least-conn", policy)
}

// RoundRobin hands out backends in turn.
type RoundRobin struct {
	backends []*Backend
	next     atomic.Uint64
}

func (rr *RoundRobin) Pick(skip ...*Backend) *Backend {
	n := uint64(len(rr.backends))
	start := rr.next.Add(1) - 1
	for i := uint64(0); i < n; i++ {
		if b := rr.backends[(start+i)%n]; usable(b, skip) {
			return b
		}
	}
	return nil
}

// LeastConn picks the backend with the fewest requests in flight. The scan starts
// at a rotating offset so ties are spread evenly instead of always going to the
// first backend.
type LeastConn struct {
	backends []*Backend
	next     atomic.Uint64
}

func (lc *LeastConn) Pick(skip ...*Backend) *Backend {
	n := uint64(len(lc.backends))
	start := lc.next.Add(1) - 1
	var best *Backend
	for i := uint64(0); i < n; i++ {
		b := lc.backends[(start+i)%n]
		if usable(b, skip) && (best == nil || b.InFlight() < best.InFlight()) {
			best = b
		}
	}
	return best
}
