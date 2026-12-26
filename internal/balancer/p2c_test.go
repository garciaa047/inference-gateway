package balancer

import (
	"fmt"
	"testing"
	"time"
)

func TestPowerOfTwoPrefersFewerInFlight(t *testing.T) {
	bs := newBackends(2)
	bs[0].inflight.Store(5)
	p := &PowerOfTwo{pool: NewPool(bs...)}
	// With two backends both are always drawn, so the idle one wins every time.
	for i := 0; i < 100; i++ {
		if p.Pick(0) != bs[1] {
			t.Fatal("picked the busier of two backends")
		}
	}
}

func TestPowerOfTwoNeverPicksTheBusiest(t *testing.T) {
	bs := newBackends(5)
	bs[3].inflight.Store(10)
	p := &PowerOfTwo{pool: NewPool(bs...)}
	for i := 0; i < 1000; i++ {
		if p.Pick(0) == bs[3] {
			t.Fatal("picked the busiest backend, which loses against any other")
		}
	}
}

func TestPowerOfTwoSpreadsTies(t *testing.T) {
	bs := newBackends(4)
	p := &PowerOfTwo{pool: NewPool(bs...)}
	counts := map[*Backend]int{}
	for i := 0; i < 8000; i++ {
		counts[p.Pick(0)]++
	}
	for i, b := range bs {
		// 2000 expected, standard deviation about 39.
		if n := counts[b]; n < 1700 || n > 2300 {
			t.Errorf("backend %d picked %d times of 8000, want about 2000", i, n)
		}
	}
}

// Random draws rarely hit the only backends that are up, so this covers the
// pass over all of them, which has to be just as even.
func TestPowerOfTwoWithFewBackendsUp(t *testing.T) {
	bs := newBackends(50)
	for _, b := range bs[2:] {
		b.EjectUntil(time.Now().Add(time.Hour))
	}
	p := &PowerOfTwo{pool: NewPool(bs...)}
	counts := map[*Backend]int{}
	for i := 0; i < 4000; i++ {
		counts[p.Pick(0)]++
	}
	if a, b := counts[bs[0]], counts[bs[1]]; a+b != 4000 || a < 1700 || b < 1700 {
		t.Errorf("the two usable backends got %d and %d of 4000, want about half each", a, b)
	}
}

func BenchmarkPick(b *testing.B) {
	for _, n := range []int{3, 20, 200} {
		for _, policy := range []string{"round-robin", "least-conn", "p2c", "prefix-hash"} {
			bal, err := New(policy, NewPool(newBackends(n)...), 1.25)
			if err != nil {
				b.Fatal(err)
			}
			b.Run(fmt.Sprintf("%s/%d", policy, n), func(b *testing.B) {
				key := testKey(1)
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						bal.Pick(key)
					}
				})
			})
		}
	}
}
