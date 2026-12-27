// Package balancer chooses which backend serves each request.
package balancer

import (
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

// Backend is one upstream server. Requests served through it are counted while
// they are in flight, which the least-connections policy uses. A backend starts
// healthy; balancers skip it while it is marked down, ejected or draining.
type Backend struct {
	URL     *url.URL
	Handler http.Handler

	inflight     atomic.Int64
	down         atomic.Bool
	ejectedUntil atomic.Int64 // unix nanoseconds, 0 if never ejected
	draining     atomic.Bool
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

// Ejected reports whether the backend is ejected right now.
func (b *Backend) Ejected() bool {
	until := b.ejectedUntil.Load()
	return until != 0 && time.Now().UnixNano() < until
}

// SetHealthy marks the backend up or down and reports whether that changed it.
func (b *Backend) SetHealthy(ok bool) bool {
	return b.down.Swap(!ok) != !ok
}

// SetDraining says whether the backend is being taken out of use, and reports
// whether that changed. A draining backend finishes the requests it has and gets no
// new ones. It stays that way until told otherwise, however healthy it is.
func (b *Backend) SetDraining(on bool) bool {
	return b.draining.Swap(on) != on
}

// Draining reports whether the backend is being taken out of use.
func (b *Backend) Draining() bool {
	return b.draining.Load()
}

// Balancer picks the backend for the next request, leaving out the backends in
// skip (used to retry on a different one). It returns nil when every backend is
// down, draining or skipped. Requests with the same key belong together, and a policy may
// send them to the same backend; 0 means the request has no key. Implementations
// are safe for concurrent use.
type Balancer interface {
	Pick(key uint64, skip ...*Backend) *Backend
}

// usable reports whether b may get a new request: it is healthy, not draining and
// not in skip.
func usable(b *Backend, skip []*Backend) bool {
	for _, s := range skip {
		if s == b {
			return false
		}
	}
	return b.Healthy() && !b.Draining()
}

// Pool is the set of backends a balancer picks from. Backends can be added and
// removed while picks run: each change stores a new slice, so a pick works on
// a snapshot and never takes a lock.
type Pool struct {
	mu   sync.Mutex // serializes changes
	list atomic.Pointer[[]*Backend]
}

// NewPool returns a pool holding the given backends.
func NewPool(backends ...*Backend) *Pool {
	p := &Pool{}
	list := append([]*Backend(nil), backends...)
	p.list.Store(&list)
	return p
}

// Backends returns the current backends. The slice must not be modified.
func (p *Pool) Backends() []*Backend {
	return *p.list.Load()
}

// Add appends a backend to the pool.
func (p *Pool) Add(b *Backend) {
	p.mu.Lock()
	defer p.mu.Unlock()
	old := *p.list.Load()
	list := make([]*Backend, len(old), len(old)+1)
	copy(list, old)
	list = append(list, b)
	p.list.Store(&list)
}

// Remove takes a backend out of the pool and reports whether it was there.
func (p *Pool) Remove(b *Backend) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	old := *p.list.Load()
	list := make([]*Backend, 0, len(old))
	for _, x := range old {
		if x != b {
			list = append(list, x)
		}
	}
	if len(list) == len(old) {
		return false
	}
	p.list.Store(&list)
	return true
}

// New returns the balancer for the named policy, picking from pool. The pool
// may start empty. loadFactor is for prefix-hash: how many times the average load
// one backend may take, or 0 for no bound.
func New(policy string, pool *Pool, loadFactor float64) (Balancer, error) {
	switch policy {
	case "round-robin":
		return &RoundRobin{pool: pool}, nil
	case "least-conn":
		return &LeastConn{pool: pool}, nil
	case "p2c":
		return &PowerOfTwo{pool: pool}, nil
	case "prefix-hash":
		return &ConsistentHash{pool: pool, loadFactor: loadFactor}, nil
	}
	return nil, fmt.Errorf("unknown policy %q: want round-robin, least-conn, p2c or prefix-hash", policy)
}

// RoundRobin hands out backends in turn.
type RoundRobin struct {
	pool *Pool
	next atomic.Uint64
}

func (rr *RoundRobin) Pick(_ uint64, skip ...*Backend) *Backend {
	backends := rr.pool.Backends()
	n := uint64(len(backends))
	start := rr.next.Add(1) - 1
	for i := uint64(0); i < n; i++ {
		if b := backends[(start+i)%n]; usable(b, skip) {
			return b
		}
	}
	return nil
}

// LeastConn picks the backend with the fewest requests in flight. The scan starts
// at a rotating offset so ties are spread evenly instead of always going to the
// first backend.
type LeastConn struct {
	pool *Pool
	next atomic.Uint64
}

func (lc *LeastConn) Pick(_ uint64, skip ...*Backend) *Backend {
	backends := lc.pool.Backends()
	n := uint64(len(backends))
	start := lc.next.Add(1) - 1
	var best *Backend
	for i := uint64(0); i < n; i++ {
		b := backends[(start+i)%n]
		if usable(b, skip) && (best == nil || b.InFlight() < best.InFlight()) {
			best = b
		}
	}
	return best
}

// PowerOfTwo draws two backends at random and picks the one with fewer requests
// in flight. That spreads load almost as evenly as LeastConn, but a pick looks at
// two backends instead of all of them, and requests arriving together don't all
// go to the one backend that is least busy at that moment.
type PowerOfTwo struct {
	pool *Pool
}

func (p *PowerOfTwo) Pick(_ uint64, skip ...*Backend) *Backend {
	backends := p.pool.Backends()
	a := draw(backends, skip, nil)
	if a == nil {
		return nil
	}
	if b := draw(backends, skip, a); b != nil && b.InFlight() < a.InFlight() {
		return b
	}
	return a
}

// drawTries is how many random draws are made before looking at every backend.
const drawTries = 4

// draw returns a random usable backend other than not, or nil when there is none.
// Each usable backend is equally likely.
func draw(backends, skip []*Backend, not *Backend) *Backend {
	if len(backends) == 0 {
		return nil
	}
	for i := 0; i < drawTries; i++ {
		if b := backends[rand.IntN(len(backends))]; b != not && usable(b, skip) {
			return b
		}
	}
	// Few backends are usable, or none. Go through them all and keep the nth one
	// found with chance 1/n.
	var picked *Backend
	n := 0
	for _, b := range backends {
		if b == not || !usable(b, skip) {
			continue
		}
		n++
		if rand.IntN(n) == 0 {
			picked = b
		}
	}
	return picked
}
