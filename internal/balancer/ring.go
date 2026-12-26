package balancer

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"sort"
	"strconv"
	"sync/atomic"
)

// ringPoints is how many places each backend gets on the ring. More of them make
// the shares of the ring more even; with 128 a share is typically within 10% of the average.
const ringPoints = 128

// ConsistentHash sends requests with the same key to the same backend. Backends
// have fixed places on a ring of hashes, and a key belongs to the first backend at
// or after it. When a backend is down or skipped its keys move to the backends that
// follow it, and all other keys stay where they are. Requests without a key are
// spread like PowerOfTwo does.
type ConsistentHash struct {
	pool    *Pool
	current atomic.Pointer[ring]
}

// ring is the hash ring for one snapshot of the pool.
type ring struct {
	list   *[]*Backend
	points []point // sorted by hash
}

type point struct {
	hash    uint64
	backend *Backend
}

func (c *ConsistentHash) Pick(key uint64, skip ...*Backend) *Backend {
	if key == 0 {
		return (&PowerOfTwo{pool: c.pool}).Pick(0, skip...)
	}
	points := c.ring().points
	start := sort.Search(len(points), func(i int) bool { return points[i].hash >= key })
	for i := range points {
		if b := points[(start+i)%len(points)].backend; usable(b, skip) {
			return b
		}
	}
	return nil
}

// ring returns the ring for the backends in the pool now, building it if the pool
// changed. Picks that run during a change may each build it; they all get the same.
func (c *ConsistentHash) ring() *ring {
	list := c.pool.list.Load()
	if r := c.current.Load(); r != nil && r.list == list {
		return r
	}
	r := newRing(list)
	c.current.Store(r)
	return r
}

func newRing(list *[]*Backend) *ring {
	r := &ring{list: list, points: make([]point, 0, len(*list)*ringPoints)}
	for _, b := range *list {
		name := b.URL.String() + "#"
		for i := 0; i < ringPoints; i++ {
			r.points = append(r.points, point{Hash([]byte(name + strconv.Itoa(i))), b})
		}
	}
	slices.SortFunc(r.points, func(a, b point) int { return cmp.Compare(a.hash, b.hash) })
	return r
}

// Hash returns a key for data. It is the same in every process, so gateways that
// share a set of backends agree on where a key goes, also after a restart.
func Hash(data []byte) uint64 {
	sum := sha256.Sum256(data)
	return binary.BigEndian.Uint64(sum[:8])
}
