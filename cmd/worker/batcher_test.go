package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeModel returns, for each sequence, a vector holding its first token, and
// records the size of every batch. While gate is set, each run waits on it.
type fakeModel struct {
	mu      sync.Mutex
	batches []int
	gate    chan struct{}
}

func (f *fakeModel) run(seqs [][]int64) ([][]float32, error) {
	if f.gate != nil {
		<-f.gate
	}
	f.mu.Lock()
	f.batches = append(f.batches, len(seqs))
	f.mu.Unlock()
	out := make([][]float32, len(seqs))
	for i, s := range seqs {
		out[i] = []float32{float32(s[0])}
	}
	return out, nil
}

func (f *fakeModel) sizes() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int(nil), f.batches...)
}

// waitQueued waits until n jobs sit in the queue.
func waitQueued(t *testing.T, b *batcher, n int) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); len(b.jobs) < n; {
		if time.Now().After(deadline) {
			t.Fatalf("%d jobs queued, want %d", len(b.jobs), n)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestBatcherSingleRequest(t *testing.T) {
	f := &fakeModel{}
	b := newBatcher(8, 0, 64, f.run)
	go b.loop()
	defer close(b.jobs)

	vecs, err := b.embed(context.Background(), [][]int64{{7}, {8}})
	if err != nil {
		t.Fatal(err)
	}
	if len(vecs) != 2 || vecs[0][0] != 7 || vecs[1][0] != 8 {
		t.Fatalf("got %v", vecs)
	}
}

func TestBatcherCombinesQueuedRequests(t *testing.T) {
	f := &fakeModel{gate: make(chan struct{})}
	b := newBatcher(4, 0, 64, f.run)

	// Queue six one-input requests and a three-input one before the loop
	// starts, so the batches are fixed: 4, then 2 (the next one doesn't fit),
	// then 3.
	type res struct {
		id   int64
		vecs [][]float32
		err  error
	}
	results := make(chan res, 7)
	send := func(id int64, n int) {
		in := make([][]int64, n)
		for i := range in {
			in[i] = []int64{id*10 + int64(i)}
		}
		vecs, err := b.embed(context.Background(), in)
		results <- res{id, vecs, err}
	}
	for id := int64(1); id <= 6; id++ {
		go send(id, 1)
		waitQueued(t, b, int(id))
	}
	go send(7, 3)
	waitQueued(t, b, 7)

	go b.loop()
	defer close(b.jobs)
	for range 3 {
		f.gate <- struct{}{}
	}

	for range 7 {
		r := <-results
		if r.err != nil {
			t.Fatal(r.err)
		}
		n := 1
		if r.id == 7 {
			n = 3
		}
		if len(r.vecs) != n {
			t.Fatalf("request %d: %d vectors, want %d", r.id, len(r.vecs), n)
		}
		for i, v := range r.vecs {
			if want := float32(r.id*10 + int64(i)); v[0] != want {
				t.Errorf("request %d vector %d: got %v, want %v", r.id, i, v[0], want)
			}
		}
	}
	got := f.sizes()
	want := []int{4, 2, 3}
	if len(got) != len(want) {
		t.Fatalf("batch sizes %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("batch sizes %v, want %v", got, want)
		}
	}
}

func TestBatcherOversizedRequestRunsAlone(t *testing.T) {
	f := &fakeModel{}
	b := newBatcher(2, 0, 64, f.run)
	go b.loop()
	defer close(b.jobs)

	vecs, err := b.embed(context.Background(), [][]int64{{1}, {2}, {3}})
	if err != nil {
		t.Fatal(err)
	}
	if len(vecs) != 3 {
		t.Fatalf("%d vectors, want 3", len(vecs))
	}
	if got := f.sizes(); len(got) != 1 || got[0] != 3 {
		t.Fatalf("batch sizes %v, want [3]", got)
	}
}

func TestBatcherErrorReachesEveryRequest(t *testing.T) {
	boom := errors.New("boom")
	b := newBatcher(8, 0, 64, func([][]int64) ([][]float32, error) { return nil, boom })
	go b.loop()
	defer close(b.jobs)

	if _, err := b.embed(context.Background(), [][]int64{{1}}); !errors.Is(err, boom) {
		t.Fatalf("err %v, want boom", err)
	}

	short := newBatcher(8, 0, 64, func([][]int64) ([][]float32, error) { return [][]float32{{1}}, nil })
	go short.loop()
	defer close(short.jobs)
	if _, err := short.embed(context.Background(), [][]int64{{1}, {2}}); err == nil {
		t.Fatal("want an error when the model returns too few vectors")
	}
}

// fakeClock stands in for the batcher's timer. started receives each wait
// the batcher begins; the test fires a timer by sending on fire.
type fakeClock struct {
	started chan time.Duration
	fire    chan time.Time
	stops   chan struct{}
}

func newFakeClock() *fakeClock {
	return &fakeClock{
		started: make(chan time.Duration, 8),
		fire:    make(chan time.Time),
		stops:   make(chan struct{}, 8),
	}
}

func (c *fakeClock) after(d time.Duration) (<-chan time.Time, func()) {
	c.started <- d
	return c.fire, func() { c.stops <- struct{}{} }
}

func TestBatcherWaitsForMoreRequests(t *testing.T) {
	f := &fakeModel{}
	clock := newFakeClock()
	b := newBatcher(8, 5*time.Millisecond, 64, f.run)
	b.after = clock.after
	// Unbuffered, so a send returns only once the batcher has taken the job.
	b.jobs = make(chan *job)
	go b.loop()
	defer close(b.jobs)

	first := &job{ctx: context.Background(), inputs: [][]int64{{1}}, done: make(chan result, 1)}
	b.jobs <- first
	if d := <-clock.started; d != 5*time.Millisecond {
		t.Fatalf("waited %v, want 5ms", d)
	}
	// The batcher is now waiting with one job; a second one joins it.
	second := &job{ctx: context.Background(), inputs: [][]int64{{2}, {3}}, done: make(chan result, 1)}
	b.jobs <- second
	if got := f.sizes(); len(got) != 0 {
		t.Fatalf("batch ran before the wait ended: %v", got)
	}
	clock.fire <- time.Time{}

	for _, j := range []*job{first, second} {
		r := <-j.done
		if r.err != nil {
			t.Fatal(r.err)
		}
		if len(r.vecs) != len(j.inputs) {
			t.Fatalf("%d vectors, want %d", len(r.vecs), len(j.inputs))
		}
	}
	if got := f.sizes(); len(got) != 1 || got[0] != 3 {
		t.Fatalf("batch sizes %v, want [3]", got)
	}
	select {
	case <-clock.stops:
	case <-time.After(5 * time.Second):
		t.Fatal("timer was not stopped")
	}
}

func TestBatcherFullBatchDoesNotWait(t *testing.T) {
	f := &fakeModel{}
	clock := newFakeClock()
	b := newBatcher(2, time.Hour, 64, f.run)
	b.after = clock.after
	go b.loop()
	defer close(b.jobs)

	results := make(chan error, 2)
	go func() { _, err := b.embed(context.Background(), [][]int64{{1}}); results <- err }()
	<-clock.started
	go func() { _, err := b.embed(context.Background(), [][]int64{{2}}); results <- err }()

	// The second request fills the batch, so it runs without the timer firing.
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if got := f.sizes(); len(got) != 1 || got[0] != 2 {
		t.Fatalf("batch sizes %v, want [2]", got)
	}
}

func TestBatcherNoWaitWhenMaxWaitIsZero(t *testing.T) {
	f := &fakeModel{}
	b := newBatcher(8, 0, 64, f.run)
	b.after = func(time.Duration) (<-chan time.Time, func()) {
		t.Error("timer started with max wait 0")
		return nil, func() {}
	}
	go b.loop()
	defer close(b.jobs)

	if _, err := b.embed(context.Background(), [][]int64{{1}}); err != nil {
		t.Fatal(err)
	}
}

func TestBatcherDropsExpiredJobs(t *testing.T) {
	f := &fakeModel{}
	b := newBatcher(8, 0, 64, f.run)
	b.metrics = newMetrics()

	// Queue a job whose caller already gave up ahead of a live one, before the
	// loop starts, so both are waiting when the batcher looks.
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	expired := &job{ctx: gone, inputs: [][]int64{{1}}, done: make(chan result, 1)}
	live := &job{ctx: context.Background(), inputs: [][]int64{{2}}, done: make(chan result, 1)}
	b.jobs <- expired
	b.jobs <- live
	go b.loop()
	defer close(b.jobs)

	if r := <-expired.done; !errors.Is(r.err, context.Canceled) {
		t.Fatalf("expired job: err %v, want context.Canceled", r.err)
	}
	if r := <-live.done; r.err != nil || len(r.vecs) != 1 || r.vecs[0][0] != 2 {
		t.Fatalf("live job: got %v, %v", r.vecs, r.err)
	}
	if got := f.sizes(); len(got) != 1 || got[0] != 1 {
		t.Fatalf("batch sizes %v, want [1]", got)
	}
	rec := httptest.NewRecorder()
	b.metrics.handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if want := "worker_expired_requests_total 1\n"; !strings.Contains(rec.Body.String(), want) {
		t.Fatalf("metrics are missing %q", want)
	}
}

func TestEmbedReturnsWhenDeadlinePasses(t *testing.T) {
	f := &fakeModel{gate: make(chan struct{})}
	defer close(f.gate)
	b := newBatcher(8, 0, 64, f.run)
	go b.loop()
	defer close(b.jobs)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := b.embed(ctx, [][]int64{{1}}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err %v, want context.DeadlineExceeded", err)
	}
}

func TestBatcherShedsWhenQueueFull(t *testing.T) {
	f := &fakeModel{}
	b := newBatcher(8, 0, 1, f.run)
	b.metrics = newMetrics()

	// The loop is not running, so the first request fills the one-slot queue.
	first := make(chan error, 1)
	go func() { _, err := b.embed(context.Background(), [][]int64{{1}}); first <- err }()
	waitQueued(t, b, 1)
	if _, err := b.embed(context.Background(), [][]int64{{2}}); !errors.Is(err, errQueueFull) {
		t.Fatalf("err %v, want errQueueFull", err)
	}

	go b.loop()
	defer close(b.jobs)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	b.metrics.handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if want := "worker_shed_requests_total 1\n"; !strings.Contains(rec.Body.String(), want) {
		t.Fatalf("metrics are missing %q", want)
	}
}

// embedAsync calls embed with the given time left (0 for no deadline) and
// returns a channel with its error.
func embedAsync(t *testing.T, b *batcher, left time.Duration, inputs ...[]int64) chan error {
	t.Helper()
	ctx := context.Background()
	if left > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, left)
		t.Cleanup(cancel)
	}
	done := make(chan error, 1)
	go func() { _, err := b.embed(ctx, inputs); done <- err }()
	return done
}

func TestBatcherTurnsAwayRequestsThatWouldMissDeadline(t *testing.T) {
	b := newBatcher(4, 0, 64, (&fakeModel{}).run)
	b.metrics = newMetrics()
	b.perInput.Store(int64(5 * time.Second))

	// With the loop not running, a full batch waits in the queue. One more
	// input goes into a second batch, which ends after 8 inputs, or 40s.
	first := embedAsync(t, b, 0, []int64{1}, []int64{1}, []int64{1}, []int64{1})
	waitQueued(t, b, 1)
	if err := <-embedAsync(t, b, 30*time.Second, []int64{2}); !errors.Is(err, errWouldMiss) {
		t.Fatalf("30s left: err %v, want errWouldMiss", err)
	}
	second := embedAsync(t, b, 5*time.Minute, []int64{3})
	waitQueued(t, b, 2)

	go b.loop()
	defer close(b.jobs)
	for _, c := range []chan error{first, second} {
		if err := <-c; err != nil {
			t.Fatal(err)
		}
	}
	if n := b.pending.Load(); n != 0 {
		t.Errorf("%d inputs still pending after the queue drained", n)
	}
	rec := httptest.NewRecorder()
	b.metrics.handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if want := "worker_shed_requests_total 1\n"; !strings.Contains(rec.Body.String(), want) {
		t.Fatalf("metrics are missing %q", want)
	}
}

func TestBatcherRunsLoneRequestDespiteSlowAverage(t *testing.T) {
	b := newBatcher(4, 0, 64, (&fakeModel{}).run)
	b.perInput.Store(int64(time.Hour)) // one very slow batch in the past
	go b.loop()
	defer close(b.jobs)
	if err := <-embedAsync(t, b, 30*time.Second, []int64{1}); err != nil {
		t.Fatal(err)
	}
	if avg := time.Duration(b.perInput.Load()); avg >= time.Hour {
		t.Fatalf("average still %v after a fast batch", avg)
	}
}

func TestBatcherDropsQueuedRequestThatWouldMissDeadline(t *testing.T) {
	f := &fakeModel{}
	b := newBatcher(4, 0, 64, f.run)

	// Both are let in while no batch has been timed yet; then the model turns
	// out to need 20s per input.
	late := embedAsync(t, b, 30*time.Second, []int64{1})
	waitQueued(t, b, 1)
	patient := embedAsync(t, b, 0, []int64{2})
	waitQueued(t, b, 2)
	b.perInput.Store(int64(20 * time.Second))

	go b.loop()
	defer close(b.jobs)
	if err := <-late; !errors.Is(err, errWouldMiss) {
		t.Fatalf("late request: err %v, want errWouldMiss", err)
	}
	if err := <-patient; err != nil {
		t.Fatal(err)
	}
	if got := f.sizes(); len(got) != 1 || got[0] != 1 {
		t.Errorf("batch sizes %v, want one batch of 1", got)
	}
	if n := b.pending.Load(); n != 0 {
		t.Errorf("%d inputs still pending after the queue drained", n)
	}
}
