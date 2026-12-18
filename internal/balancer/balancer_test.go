package balancer

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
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
	for _, policy := range []string{"round-robin", "least-conn"} {
		bs := newBackends(3)
		bs[1].SetHealthy(false)
		bal, _ := New(policy, bs)
		for i := 0; i < 6; i++ {
			if got := bal.Pick(); got == bs[1] {
				t.Fatalf("%s picked a down backend", policy)
			}
		}
		bs[0].SetHealthy(false)
		bs[2].SetHealthy(false)
		if got := bal.Pick(); got != nil {
			t.Errorf("%s with every backend down: got a backend, want nil", policy)
		}
		bs[1].SetHealthy(true)
		if got := bal.Pick(); got != bs[1] {
			t.Errorf("%s did not pick the backend that came back", policy)
		}
	}
}

func TestLeastConnIgnoresIdleDownBackend(t *testing.T) {
	bs := newBackends(2)
	bs[0].SetHealthy(false) // idle, but down
	bs[1].inflight.Store(5)
	lc := &LeastConn{backends: bs}
	for i := 0; i < 4; i++ {
		if got := lc.Pick(); got != bs[1] {
			t.Fatal("picked the down backend")
		}
	}
}

func TestEjectUntil(t *testing.T) {
	b := &Backend{}
	b.EjectUntil(time.Now().Add(time.Hour))
	if b.Healthy() {
		t.Fatal("ejected backend is healthy")
	}
	b.EjectUntil(time.Now().Add(-time.Millisecond))
	if !b.Healthy() {
		t.Fatal("backend whose ejection ended is not healthy")
	}
	b.SetHealthy(false)
	if b.Healthy() {
		t.Fatal("backend marked down is healthy after its ejection ended")
	}
}

func TestPoliciesSkipEjectedBackends(t *testing.T) {
	for _, policy := range []string{"round-robin", "least-conn"} {
		bs := newBackends(2)
		bs[0].EjectUntil(time.Now().Add(time.Hour))
		bal, _ := New(policy, bs)
		for i := 0; i < 4; i++ {
			if got := bal.Pick(); got != bs[1] {
				t.Fatalf("%s picked an ejected backend", policy)
			}
		}
	}
}

func TestPoliciesSkipGivenBackends(t *testing.T) {
	for _, policy := range []string{"round-robin", "least-conn"} {
		bs := newBackends(3)
		bs[1].inflight.Store(5) // least-conn would pick bs[0] or bs[2] first
		bal, _ := New(policy, bs)
		for i := 0; i < 6; i++ {
			if got := bal.Pick(bs[0], bs[2]); got != bs[1] {
				t.Fatalf("%s: picked a skipped backend", policy)
			}
		}
		if got := bal.Pick(bs...); got != nil {
			t.Errorf("%s with every backend skipped: got a backend, want nil", policy)
		}
	}
}
