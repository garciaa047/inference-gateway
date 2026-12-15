package main

import "fmt"

// job is one request's token sequences waiting for the model.
type job struct {
	inputs [][]int64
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
// maxBatch runs on its own.
type batcher struct {
	jobs     chan *job
	maxBatch int
	run      func([][]int64) ([][]float32, error)
}

func newBatcher(maxBatch int, run func([][]int64) ([][]float32, error)) *batcher {
	return &batcher{jobs: make(chan *job, 1024), maxBatch: maxBatch, run: run}
}

// embed queues inputs and waits for their vectors.
func (b *batcher) embed(inputs [][]int64) ([][]float32, error) {
	j := &job{inputs: inputs, done: make(chan result, 1)}
	b.jobs <- j
	r := <-j.done
	return r.vecs, r.err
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
			next = j
		}
		batch := []*job{next}
		size := len(next.inputs)
		next = nil
	fill:
		for size < b.maxBatch {
			select {
			case j, ok := <-b.jobs:
				if !ok {
					break fill
				}
				if size+len(j.inputs) > b.maxBatch {
					next = j
					break fill
				}
				batch = append(batch, j)
				size += len(j.inputs)
			default:
				break fill
			}
		}
		b.runBatch(batch, size)
	}
}

func (b *batcher) runBatch(batch []*job, size int) {
	seqs := make([][]int64, 0, size)
	for _, j := range batch {
		seqs = append(seqs, j.inputs...)
	}
	vecs, err := b.run(seqs)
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
