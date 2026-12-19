package main

import (
	"context"
	"errors"
	"fmt"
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
// the model's time is better spent on the requests behind it.
//
// With maxWait above zero, a batch that is not full waits up to maxWait,
// counted from when its first job was taken, for more jobs to arrive.
//
// The queue holds at most maxQueue jobs. When it is full, embed fails at once
// with errQueueFull instead of waiting: a request that would only time out in
// the queue is better answered now, so the client or gateway can go elsewhere.
type batcher struct {
	jobs     chan *job
	maxBatch int
	maxWait  time.Duration
	run      func([][]int64) ([][]float32, error)

	// after starts a timer; tests replace it to avoid the real clock.
	after func(time.Duration) (<-chan time.Time, func())
	// metrics, when set, records every batch.
	metrics *metrics
}

// errQueueFull is returned by embed when the queue has no room.
var errQueueFull = errors.New("queue full")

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
// fails with errQueueFull when the queue has no room.
func (b *batcher) embed(ctx context.Context, inputs [][]int64) ([][]float32, error) {
	j := &job{ctx: ctx, inputs: inputs, queued: time.Now(), done: make(chan result, 1)}
	select {
	case b.jobs <- j:
	default:
		if b.metrics != nil {
			b.metrics.shed.Inc()
		}
		return nil, errQueueFull
	}
	select {
	case r := <-j.done:
		return r.vecs, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// expired reports whether j's caller has given up, and if so drops j.
func (b *batcher) expired(j *job) bool {
	err := j.ctx.Err()
	if err == nil {
		return false
	}
	j.done <- result{err: err}
	if b.metrics != nil {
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
			if b.expired(j) {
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
			if b.expired(j) {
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
	if b.metrics != nil {
		b.metrics.observeBatch(start, size, time.Since(start), batch)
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
