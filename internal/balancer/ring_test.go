package balancer

import (
	"strconv"
	"testing"
)

func testKey(i int) uint64 { return Hash([]byte("prompt " + strconv.Itoa(i))) }

func TestConsistentHashSpreadsKeys(t *testing.T) {
	bs := newBackends(10)
	c := &ConsistentHash{pool: NewPool(bs...)}
	counts := map[*Backend]int{}
	for i := 0; i < 10000; i++ {
		b := c.Pick(testKey(i))
		if c.Pick(testKey(i)) != b {
			t.Fatal("the same key went to two backends")
		}
		counts[b]++
	}
	for i, b := range bs {
		if n := counts[b]; n < 600 || n > 1400 {
			t.Errorf("backend %d got %d of 10000 keys, want about 1000", i, n)
		}
	}
}

func TestConsistentHashMovesOnlyKeysOfTheMissingBackend(t *testing.T) {
	bs := newBackends(5)
	pool := NewPool(bs...)
	c := &ConsistentHash{pool: pool}
	const keys = 2000
	before := make([]*Backend, keys)
	for i := range before {
		before[i] = c.Pick(testKey(i))
	}
	check := func(when string, pick func(key uint64) *Backend) {
		t.Helper()
		moved := map[*Backend]int{}
		for i, was := range before {
			got := pick(testKey(i))
			switch {
			case was != bs[2] && got != was:
				t.Fatalf("%s: a key of another backend moved", when)
			case was == bs[2]:
				moved[got]++
			}
		}
		if moved[bs[2]] > 0 || len(moved) != 4 {
			t.Errorf("%s: keys went to %d backends, want them spread over the other 4", when, len(moved))
		}
	}

	check("skipped", func(key uint64) *Backend { return c.Pick(key, bs[2]) })
	bs[2].SetHealthy(false)
	check("down", func(key uint64) *Backend { return c.Pick(key) })
	bs[2].SetHealthy(true)
	pool.Remove(bs[2])
	check("removed", func(key uint64) *Backend { return c.Pick(key) })

	pool.Add(bs[2])
	for i, was := range before {
		if c.Pick(testKey(i)) != was {
			t.Fatal("a key did not return to its backend after it was added again")
		}
	}
}

func TestConsistentHashWithoutKeyPicksLessBusy(t *testing.T) {
	bs := newBackends(2)
	bs[0].inflight.Store(5)
	c := &ConsistentHash{pool: NewPool(bs...)}
	for i := 0; i < 50; i++ {
		if c.Pick(0) != bs[1] {
			t.Fatal("request without a key went to the busier backend")
		}
	}
}
