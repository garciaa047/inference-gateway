package main

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// metrics holds the gateway's Prometheus collectors. It has its own registry, so
// tests can build several gateways in one process.
type metrics struct {
	registry *prometheus.Registry
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
	inflight *prometheus.GaugeVec
	retries  *prometheus.CounterVec
	limited  *prometheus.CounterVec
	hedges   *prometheus.CounterVec
	rejected *prometheus.CounterVec
}

func newMetrics() *metrics {
	m := &metrics{
		registry: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_requests_total",
			Help: "Requests forwarded to a backend, by response status code.",
		}, []string{"backend", "code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "gateway_request_duration_seconds",
			Help: "Time from picking a backend to the end of its response.",
			// 1ms to 16s, so requests that hit the default timeout still land in a bucket.
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 15),
		}, []string{"backend"}),
		inflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gateway_requests_in_flight",
			Help: "Requests a backend is serving right now.",
		}, []string{"backend"}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_retries_total",
			Help: "Retries of failed requests: sent to another backend, or denied by the retry budget.",
		}, []string{"result"}),
	}
	m.limited = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_rate_limit_total",
		Help: "Rate limit checks: allowed, limited (429), or error (Redis unavailable, request allowed).",
	}, []string{"result"})
	m.hedges = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_hedges_total",
		Help: "Hedged requests: sent to a second backend, won (the hedge answered first), or denied by the hedge budget.",
	}, []string{"result"})
	m.rejected = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_pool_rejected_total",
		Help: "Requests turned away because their pool had too many in flight.",
	}, []string{"pool"})
	m.retries.WithLabelValues("sent")
	m.retries.WithLabelValues("budget_exhausted")
	m.registry.MustRegister(
		m.requests,
		m.duration,
		m.inflight,
		m.retries,
		m.limited,
		m.hedges,
		m.rejected,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

// handler serves the metrics in the Prometheus text format.
func (m *metrics) handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// forget deletes the series of a backend that left the pool.
func (m *metrics) forget(backend string) {
	labels := prometheus.Labels{"backend": backend}
	m.requests.DeletePartialMatch(labels)
	m.duration.DeletePartialMatch(labels)
	m.inflight.DeletePartialMatch(labels)
}

// instrument records every request that next serves under the given backend label.
func (m *metrics) instrument(backend string, next http.Handler) http.Handler {
	duration := m.duration.WithLabelValues(backend)
	inflight := m.inflight.WithLabelValues(backend)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inflight.Inc()
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w}
		// Deferred because the proxy panics when a backend dies mid-response.
		defer func() {
			if rec.status == 0 {
				rec.status = http.StatusOK
			}
			inflight.Dec()
			duration.Observe(time.Since(start).Seconds())
			m.requests.WithLabelValues(backend, strconv.Itoa(rec.status)).Inc()
		}()
		next.ServeHTTP(rec, r)
	})
}
