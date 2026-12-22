package main

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// metrics holds the worker's Prometheus collectors, on their own registry.
type metrics struct {
	registry  *prometheus.Registry
	batchSize prometheus.Histogram
	batchTime prometheus.Histogram
	queueWait prometheus.Histogram
	expired   prometheus.Counter
	shed      prometheus.Counter
}

func newMetrics() *metrics {
	m := &metrics{
		registry: prometheus.NewRegistry(),
		batchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "worker_batch_size",
			Help: "Inputs run through the model in one batch.",
			// 1 to 64, the most inputs one request may carry.
			Buckets: prometheus.ExponentialBuckets(1, 2, 7),
		}),
		batchTime: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "worker_batch_duration_seconds",
			Help:    "Time the model took to run one batch.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 13),
		}),
		queueWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "worker_queue_wait_seconds",
			Help:    "Time a request waited in the queue before its batch started.",
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16),
		}),
		expired: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "worker_expired_requests_total",
			Help: "Requests dropped from the queue because their deadline passed or the client gave up.",
		}),
		shed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "worker_shed_requests_total",
			Help: "Requests turned away with 503 because the queue was full or too long for their deadline.",
		}),
	}
	m.registry.MustRegister(
		m.batchSize,
		m.batchTime,
		m.queueWait,
		m.expired,
		m.shed,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

func (m *metrics) handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// observeBatch records one batch: when it started, how many inputs it held,
// how long the model took, and when each of its jobs was queued.
func (m *metrics) observeBatch(start time.Time, size int, took time.Duration, batch []*job) {
	m.batchSize.Observe(float64(size))
	m.batchTime.Observe(took.Seconds())
	for _, j := range batch {
		m.queueWait.Observe(start.Sub(j.queued).Seconds())
	}
}
