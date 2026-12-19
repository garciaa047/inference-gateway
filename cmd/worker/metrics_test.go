package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsRecordBatches(t *testing.T) {
	f := &fakeModel{gate: make(chan struct{})}
	b := newBatcher(4, 0, 64, f.run)
	b.metrics = newMetrics()

	// Three queued requests (1, 2 and 3 inputs) make a batch of 3 and one of 3.
	errs := make(chan error, 3)
	for i, n := range []int{1, 2, 3} {
		in := make([][]int64, n)
		for k := range in {
			in[k] = []int64{1}
		}
		go func() { _, err := b.embed(context.Background(), in); errs <- err }()
		waitQueued(t, b, i+1)
	}
	go b.loop()
	defer close(b.jobs)
	for range 2 {
		f.gate <- struct{}{}
	}
	for range 3 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}

	rec := httptest.NewRecorder()
	b.metrics.handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, line := range []string{
		`worker_batch_size_bucket{le="2"} 0`,
		`worker_batch_size_bucket{le="4"} 2`,
		"worker_batch_size_sum 6",
		"worker_batch_size_count 2",
		"worker_batch_duration_seconds_count 2",
		"worker_queue_wait_seconds_count 3",
	} {
		if !strings.Contains(body, line+"\n") {
			t.Errorf("metrics are missing %q", line)
		}
	}
}
