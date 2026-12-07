// Package balancer chooses which backend serves each request.
package balancer

import (
	"fmt"
	"net/http"
	"net/url"
	"sync/atomic"
)

// Backend is one upstream server. Requests served through it are counted while
// they are in flight, which the least-connections policy uses.
type Backend struct {
	URL     *url.URL
	Handler http.Handler

	inflight atomic.Int64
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

// Balancer picks the backend for the next request. Implementations are safe for
// concurrent use.
type Balancer interface {
	Pick() *Backend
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

func (rr *RoundRobin) Pick() *Backend {
	n := rr.next.Add(1) - 1
	return rr.backends[n%uint64(len(rr.backends))]
}

// LeastConn picks the backend with the fewest requests in flight. The scan starts
// at a rotating offset so ties are spread evenly instead of always going to the
// first backend.
type LeastConn struct {
	backends []*Backend
	next     atomic.Uint64
}

func (lc *LeastConn) Pick() *Backend {
	n := uint64(len(lc.backends))
	start := lc.next.Add(1) - 1
	best := lc.backends[start%n]
	for i := uint64(1); i < n; i++ {
		b := lc.backends[(start+i)%n]
		if b.InFlight() < best.InFlight() {
			best = b
		}
	}
	return best
}
