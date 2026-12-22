package main

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

// job is one request's token sequences waiting for the model.
type job struct {
	ctx    context.Context // done when the caller gave up or its deadline passed
	inputs [][]int64
	queued time.Time
	done   chan result // buffered, so the batcher never blocks on a gone caller
}

type result struct {
	vecs [][]float32
	err  error
}

// batcher runs queued requests through the model together. One goroutine
// owns the model: it takes the oldest waiting job, adds whatever other jobs
// are already queued while the batch stays within maxBatch sequences, and
// runs them as one batch. A job is never split, so a request larger than
// maxBatch runs on its own. A job whose context is already done when it is
// taken off the queue is dropped without running: its caller has given up, so
// the model's time is better spent on the requests behind it. So is a job whose
// batch is not expected to finish in time.
//
// With maxWait above zero, a batch that is not full waits up to maxWait,
// counted from when its first job was taken, for more jobs to arrive.
//
// The queue holds at most maxQueue jobs. When it is full, embed fails at once
// with errQueueFull instead of waiting: a request that would only time out in
// the queue is better answered now, so the client or gateway can go elsewhere.
// For the same reason, embed fails at once with errWouldMiss when the inputs
// ahead of a request would take longer to run than the time it has left.
type batcher struct {
	jobs     chan *job
	maxBatch int
	maxWait  time.Duration
	run      func([][]int64) ([][]float32, error)

	// after starts a timer; tests replace it to avoid the real clock.
	after func(time.Duration) (<-chan time.Time, func())
	// metrics, when set, records every batch.
	metrics *metrics

	// pending counts the inputs of all jobs not finished yet, queued or running.
	pending atomic.Int64
	// perInput is a moving average of the model time per input, in
	// nanoseconds; 0 until the first batch has run.
	perInput atomic.Int64
}

// errQueueFull is returned by embed when the queue has no room.
var errQueueFull = errors.New("queue full")

// errWouldMiss is returned by embed when the request is not expected to finish
// before its deadline.
var errWouldMiss = errors.New("queue too long for the deadline")

func newBatcher(maxBatch int, maxWait time.Duration, maxQueue int, run func([][]int64) ([][]float32, error)) *batcher {
	return &batcher{
		jobs:     make(chan *job, maxQueue),
		maxBatch: maxBatch,
		maxWait:  maxWait,
		run:      run,
		after:    startTimer,
	}
}

func startTimer(d time.Duration) (<-chan time.Time, func()) {
	t := time.NewTimer(d)
	return t.C, func() { t.Stop() }
}

// embed queues inputs and waits for their vectors, or until ctx is done. It
// fails with errQueueFull when the queue has no room, and with errWouldMiss
// when ctx's deadline is closer than the time the queue is expected to take.
func (b *batcher) embed(ctx context.Context, inputs [][]int64) ([][]float32, error) {
	n := int64(len(inputs))
	if b.wouldMiss(ctx, n, b.pending.Load()+n) {
		b.countShed()
		return nil, errWouldMiss
	}
	j := &job{ctx: ctx, inputs: inputs, queued: time.Now(), done: make(chan result, 1)}
	b.pending.Add(n)
	select {
	case b.jobs <- j:
	default:
		b.pending.Add(-n)
		b.countShed()
		return nil, errQueueFull
	}
	select {
	case r := <-j.done:
		return r.vecs, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// wouldMiss reports whether a request of n inputs would miss ctx's deadline if
// total inputs, its own included, have to run before it is answered. A request
// with nothing else in the worker never would: running it is the only way to
// correct an average that one slow batch pushed too high.
func (b *batcher) wouldMiss(ctx context.Context, n, total int64) bool {
	deadline, ok := ctx.Deadline()
	if !ok || total <= n {
		return false
	}
	// The answer comes when the whole batch is done, and with a queue this long
	// later requests will fill it up.
	if size := int64(b.maxBatch); total > size {
		total = (total + size - 1) / size * size
	}
	return time.Until(deadline) < time.Duration(total*b.perInput.Load())
}

func (b *batcher) countShed() {
	if b.metrics != nil {
		b.metrics.shed.Inc()
	}
}

// dropped is called for every job taken off the queue. It reports whether j
// can no longer be answered in time, and if so drops it: with the context's
// error when j's caller has given up, and with errWouldMiss when the batch j
// would join is expected to end after its deadline.
func (b *batcher) dropped(j *job) bool {
	n := int64(len(j.inputs))
	err := j.ctx.Err()
	expired := err != nil
	if !expired {
		// Nothing is running now, so pending is what is left for this batch
		// and the ones after it.
		batch := min(b.pending.Load(), max(int64(b.maxBatch), n))
		if !b.wouldMiss(j.ctx, n, batch) {
			return false
		}
		err = errWouldMiss
	}
	b.pending.Add(-n)
	j.done <- result{err: err}
	if !expired {
		b.countShed()
	} else if b.metrics != nil {
		b.metrics.expired.Inc()
	}
	return true
}

// loop serves batches until the jobs channel is closed.
func (b *batcher) loop() {
	var next *job // taken from the queue but did not fit in the last batch
	for {
		if next == nil {
			j, ok := <-b.jobs
			if !ok {
				return
			}
			if b.dropped(j) {
				continue
			}
			next = j
		}
		batch := []*job{next}
		size := len(next.inputs)
		next = nil
		var timeout <-chan time.Time
		stop := func() {}
	fill:
		for size < b.maxBatch {
			var j *job
			var ok bool
			select {
			case j, ok = <-b.jobs:
			default:
				if b.maxWait <= 0 {
					break fill
				}
				if timeout == nil {
					timeout, stop = b.after(b.maxWait)
				}
				select {
				case j, ok = <-b.jobs:
				case <-timeout:
					break fill
				}
			}
			if !ok {
				break fill
			}
			if b.dropped(j) {
				continue
			}
			if size+len(j.inputs) > b.maxBatch {
				next = j
				break fill
			}
			batch = append(batch, j)
			size += len(j.inputs)
		}
		stop()
		b.runBatch(batch, size)
	}
}

func (b *batcher) runBatch(batch []*job, size int) {
	seqs := make([][]int64, 0, size)
	for _, j := range batch {
		seqs = append(seqs, j.inputs...)
	}
	start := time.Now()
	vecs, err := b.run(seqs)
	took := time.Since(start)
	b.pending.Add(-int64(size))
	b.recordTime(took, size)
	if b.metrics != nil {
		b.metrics.observeBatch(start, size, took, batch)
	}
	if err == nil && len(vecs) != len(seqs) {
		err = fmt.Errorf("model returned %d vectors for %d inputs", len(vecs), len(seqs))
	}
	for _, j := range batch {
		if err != nil {
			j.done <- result{err: err}
			continue
		}
		n := len(j.inputs)
		j.done <- result{vecs: vecs[:n:n]}
		vecs = vecs[n:]
	}
}

// recordTime adds a batch to the moving average of model time per input, which
// covers roughly the last eight batches.
func (b *batcher) recordTime(took time.Duration, size int) {
	avg := int64(took) / int64(size)
	if old := b.perInput.Load(); old != 0 {
		avg = old + (avg-old)/8
	}
	b.perInput.Store(avg)
}
