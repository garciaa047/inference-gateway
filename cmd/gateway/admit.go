package main

import (
	"net/http"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

// admission caps how many requests a pool handles at once. What a pool holds
// (goroutines, buffered bodies, connections) comes out of the gateway that all
// pools share, so without a cap a flood on one pool slows the others down too.
type admission struct {
	limit    int64
	rejected prometheus.Counter

	inflight atomic.Int64
}

// wrap answers 503 with Retry-After while limit requests are being served and
// passes the rest to next.
func (a *admission) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Deferred so a panic in the proxy gives the slot back too.
		defer a.inflight.Add(-1)
		if a.inflight.Add(1) > a.limit {
			a.rejected.Inc()
			w.Header().Set("Retry-After", "1")
			http.Error(w, "too many requests in flight", http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}
