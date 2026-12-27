package balancer

import (
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newBackends(n int) []*Backend {
	bs := make([]*Backend, n)
	for i := range bs {
		bs[i] = &Backend{URL: &url.URL{Scheme: "http", Host: fmt.Sprintf("worker%d:9000", i)}}
	}
	return bs
}

func TestNew(t *testing.T) {
	bs := newBackends(2)
	for _, policy := range []string{"round-robin", "least-conn", "p2c", "prefix-hash"} {
		if _, err := New(policy, NewPool(bs...), 1.25); err != nil {
			t.Errorf("New(%q): %v", policy, err)
		}
	}
	if _, err := New("random", NewPool(bs...), 1.25); err == nil {
		t.Error("New with unknown policy: want error")
	}
	for _, policy := range []string{"round-robin", "least-conn", "p2c", "prefix-hash"} {
		bal, err := New(policy, NewPool(), 1.25)
		if err != nil {
			t.Fatalf("New(%q) with an empty pool: %v", policy, err)
		}
		if b := bal.Pick(0); b != nil {
			t.Errorf("%s: Pick on an empty pool = %v, want nil", policy, b.URL)
		}
	}
}

func TestRoundRobinOrder(t *testing.T) {
	bs := newBackends(3)
	rr := &RoundRobin{pool: NewPool(bs...)}
	for i := 0; i < 6; i++ {
		if got := rr.Pick(0); got != bs[i%3] {
			t.Fatalf("pick %d: got wrong backend", i)
		}
	}
}

func TestRoundRobinConcurrent(t *testing.T) {
	bs := newBackends(4)
	rr := &RoundRobin{pool: NewPool(bs...)}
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
				counts[index[rr.Pick(0)]].Add(1)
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
	lc := &LeastConn{pool: NewPool(bs...)}

	for i := 0; i < 5; i++ {
		if got := lc.Pick(0); got != bs[1] {
			t.Fatalf("pick %d chose backend with %d in flight, want the one with 1", i, got.InFlight())
		}
	}
}

func TestLeastConnSpreadsTies(t *testing.T) {
	lc := &LeastConn{pool: NewPool(newBackends(3)...)}
	seen := map[*Backend]bool{}
	for i := 0; i < 3; i++ {
		seen[lc.Pick(0)] = true
	}
	if len(seen) != 3 {
		t.Fatalf("idle backends: %d distinct picks out of 3, want 3", len(seen))
	}
}

func TestSetHealthyReportsChange(t *testing.T) {
	b := &Backend{}
	if !b.Healthy() {
		t.Fatal("new backend should be healthy")
	}
	if b.SetHealthy(true) {
		t.Error("marking a healthy backend up reported a change")
	}
	if !b.SetHealthy(false) || b.Healthy() {
		t.Error("marking down did not take")
	}
	if b.SetHealthy(false) {
		t.Error("marking a down backend down reported a change")
	}
	if !b.SetHealthy(true) || !b.Healthy() {
		t.Error("marking up did not take")
	}
}

func TestPoliciesSkipDownBackends(t *testing.T) {
	for _, policy := range []string{"round-robin", "least-conn", "p2c", "prefix-hash"} {
		bs := newBackends(3)
		bs[1].SetHealthy(false)
		bal, _ := New(policy, NewPool(bs...), 1.25)
		for i := 0; i < 6; i++ {
			if got := bal.Pick(0); got == bs[1] {
				t.Fatalf("%s picked a down backend", policy)
			}
		}
		bs[0].SetHealthy(false)
		bs[2].SetHealthy(false)
		if got := bal.Pick(0); got != nil {
			t.Errorf("%s with every backend down: got a backend, want nil", policy)
		}
		bs[1].SetHealthy(true)
		if got := bal.Pick(0); got != bs[1] {
			t.Errorf("%s did not pick the backend that came back", policy)
		}
	}
}

func TestLeastConnIgnoresIdleDownBackend(t *testing.T) {
	bs := newBackends(2)
	bs[0].SetHealthy(false) // idle, but down
	bs[1].inflight.Store(5)
	lc := &LeastConn{pool: NewPool(bs...)}
	for i := 0; i < 4; i++ {
		if got := lc.Pick(0); got != bs[1] {
			t.Fatal("picked the down backend")
		}
	}
}

func TestEjectUntil(t *testing.T) {
	b := &Backend{}
	if b.Ejected() {
		t.Fatal("new backend reports ejected")
	}
	b.EjectUntil(time.Now().Add(time.Hour))
	if b.Healthy() || !b.Ejected() {
		t.Fatal("ejected backend is healthy or not reported ejected")
	}
	b.EjectUntil(time.Now().Add(-time.Millisecond))
	if !b.Healthy() || b.Ejected() {
		t.Fatal("backend whose ejection ended is not healthy or still reported ejected")
	}
	b.SetHealthy(false)
	if b.Healthy() {
		t.Fatal("backend marked down is healthy after its ejection ended")
	}
}

func TestPoliciesSkipEjectedBackends(t *testing.T) {
	for _, policy := range []string{"round-robin", "least-conn", "p2c", "prefix-hash"} {
		bs := newBackends(2)
		bs[0].EjectUntil(time.Now().Add(time.Hour))
		bal, _ := New(policy, NewPool(bs...), 1.25)
		for i := 0; i < 4; i++ {
			if got := bal.Pick(0); got != bs[1] {
				t.Fatalf("%s picked an ejected backend", policy)
			}
		}
	}
}

func TestPoliciesSkipGivenBackends(t *testing.T) {
	for _, policy := range []string{"round-robin", "least-conn", "p2c", "prefix-hash"} {
		bs := newBackends(3)
		bs[1].inflight.Store(5) // least-conn would pick bs[0] or bs[2] first
		bal, _ := New(policy, NewPool(bs...), 1.25)
		for i := 0; i < 6; i++ {
			if got := bal.Pick(0, bs[0], bs[2]); got != bs[1] {
				t.Fatalf("%s: picked a skipped backend", policy)
			}
		}
		if got := bal.Pick(0, bs...); got != nil {
			t.Errorf("%s with every backend skipped: got a backend, want nil", policy)
		}
	}
}

func TestPoolAddRemove(t *testing.T) {
	bs := newBackends(3)
	p := NewPool(bs[0])
	p.Add(bs[1])
	p.Add(bs[2])
	if got := len(p.Backends()); got != 3 {
		t.Fatalf("%d backends after two adds, want 3", got)
	}
	if !p.Remove(bs[1]) {
		t.Fatal("Remove of a member returned false")
	}
	if p.Remove(bs[1]) {
		t.Error("second Remove of the same backend returned true")
	}
	got := p.Backends()
	if len(got) != 2 || got[0] != bs[0] || got[1] != bs[2] {
		t.Errorf("backends after remove = %v, want the first and third", got)
	}
}

func TestPoolChangesWhilePicking(t *testing.T) {
	bs := newBackends(4)
	pool := NewPool(bs[:2]...)
	for _, policy := range []string{"round-robin", "least-conn", "p2c", "prefix-hash"} {
		bal, _ := New(policy, pool, 1.25)
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 1000; i++ {
					if bal.Pick(0) == nil {
						t.Error("Pick returned nil while two backends were always in the pool")
						return
					}
				}
			}()
		}
		for i := 0; i < 200; i++ {
			b := bs[2+i%2]
			pool.Add(b)
			pool.Remove(b)
		}
		wg.Wait()
	}
}

func TestPoliciesSkipDrainingBackends(t *testing.T) {
	for _, policy := range []string{"round-robin", "least-conn", "p2c", "prefix-hash"} {
		bs := newBackends(3)
		bal, _ := New(policy, NewPool(bs...), 1.25)
		if !bs[1].SetDraining(true) || bs[1].SetDraining(true) {
			t.Fatal("SetDraining(true) twice: want a change, then none")
		}
		bs[1].SetHealthy(true) // a passing health check does not end it
		got := map[*Backend]bool{}
		for i := 0; i < 200; i++ {
			got[bal.Pick(uint64(i))] = true
		}
		if got[bs[1]] || !got[bs[0]] || !got[bs[2]] {
			t.Errorf("%s: picked draining %v and the others %v, %v; want only the others", policy, got[bs[1]], got[bs[0]], got[bs[2]])
		}

		bs[0].SetDraining(true)
		bs[2].SetDraining(true)
		if b := bal.Pick(1); b != nil {
			t.Errorf("%s: picked %v with every backend draining", policy, b.URL)
		}
		bs[1].SetDraining(false)
		if b := bal.Pick(1); b != bs[1] {
			t.Errorf("%s: the only backend not draining was not picked", policy)
		}
	}
}
