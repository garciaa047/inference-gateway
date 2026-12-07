package balancer

import (
	"sync"
	"sync/atomic"
	"testing"
)

func newBackends(n int) []*Backend {
	bs := make([]*Backend, n)
	for i := range bs {
		bs[i] = &Backend{}
	}
	return bs
}

func TestNew(t *testing.T) {
	bs := newBackends(2)
	for _, policy := range []string{"round-robin", "least-conn"} {
		if _, err := New(policy, bs); err != nil {
			t.Errorf("New(%q): %v", policy, err)
		}
	}
	if _, err := New("random", bs); err == nil {
		t.Error("New with unknown policy: want error")
	}
	if _, err := New("round-robin", nil); err == nil {
		t.Error("New with no backends: want error")
	}
}

func TestRoundRobinOrder(t *testing.T) {
	bs := newBackends(3)
	rr := &RoundRobin{backends: bs}
	for i := 0; i < 6; i++ {
		if got := rr.Pick(); got != bs[i%3] {
			t.Fatalf("pick %d: got wrong backend", i)
		}
	}
}

func TestRoundRobinConcurrent(t *testing.T) {
	bs := newBackends(4)
	rr := &RoundRobin{backends: bs}
	counts := make([]atomic.Int64, len(bs))
	index := map[*Backend]int{}
	for i, b := range bs {
		index[b] = i
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				counts[index[rr.Pick()]].Add(1)
			}
		}()
	}
	wg.Wait()

	for i := range counts {
		if n := counts[i].Load(); n != 2000 {
			t.Errorf("backend %d picked %d times, want 2000", i, n)
		}
	}
}

func TestLeastConnPicksFewestInFlight(t *testing.T) {
	bs := newBackends(3)
	bs[0].inflight.Store(3)
	bs[1].inflight.Store(1)
	bs[2].inflight.Store(2)
	lc := &LeastConn{backends: bs}

	for i := 0; i < 5; i++ {
		if got := lc.Pick(); got != bs[1] {
			t.Fatalf("pick %d chose backend with %d in flight, want the one with 1", i, got.InFlight())
		}
	}
}

func TestLeastConnSpreadsTies(t *testing.T) {
	lc := &LeastConn{backends: newBackends(3)}
	seen := map[*Backend]bool{}
	for i := 0; i < 3; i++ {
		seen[lc.Pick()] = true
	}
	if len(seen) != 3 {
		t.Fatalf("idle backends: %d distinct picks out of 3, want 3", len(seen))
	}
}
