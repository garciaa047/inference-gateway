package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

// rateLimitTimeout is how long a request waits for Redis before it is let through
// without a check. A limiter that is down must not take the gateway with it.
const rateLimitTimeout = 50 * time.Millisecond

// rateLimiter allows each client a fixed number of requests per window. The counts
// live in Redis, so several gateways share one limit per client.
type rateLimiter struct {
	client *redis.Client
	limit  int64
	window time.Duration
	now    func() time.Time

	results *prometheus.CounterVec // set by newMux
	failing atomic.Bool            // the last Redis call failed; only changes are logged
}

func newRateLimiter(client *redis.Client, limit int, window time.Duration) *rateLimiter {
	return &rateLimiter{client: client, limit: int64(limit), window: window, now: time.Now}
}

// newRedisClient returns a client that gives up as soon as the request's context
// ends and does not retry, since a rate limit check only has rateLimitTimeout.
func newRedisClient(addr string) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:                  addr,
		MaxRetries:            -1,
		DialTimeout:           time.Second,
		ContextTimeoutEnabled: true,
	})
}

// clientKey names the client a request counts against: its X-Api-Key header, or
// else the address it connected from. Keys are hashed so they are not stored in Redis.
func clientKey(r *http.Request) string {
	if k := r.Header.Get("X-Api-Key"); k != "" {
		sum := sha256.Sum256([]byte(k))
		return "key:" + hex.EncodeToString(sum[:16])
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	return "ip:" + host
}

// allow counts one request for key in the current window. It reports whether the
// request is within the limit and, if not, how long until the window ends. When
// Redis can't be reached in time the request is allowed.
func (l *rateLimiter) allow(key string) (bool, time.Duration) {
	now := l.now()
	window := now.UnixNano() / int64(l.window)
	redisKey := fmt.Sprintf("rl:%s:%d", key, window)

	ctx, cancel := context.WithTimeout(context.Background(), rateLimitTimeout)
	defer cancel()
	pipe := l.client.TxPipeline()
	incr := pipe.Incr(ctx, redisKey)
	// The window is part of the key, so refreshing the expiry on every request
	// never makes a count outlive its window by more than one window.
	pipe.PExpire(ctx, redisKey, l.window)
	if _, err := pipe.Exec(ctx); err != nil {
		if !l.failing.Swap(true) {
			slog.Warn("rate limiter unavailable, letting requests through", "err", err)
		}
		l.count("error")
		return true, 0
	}
	if l.failing.Swap(false) {
		slog.Info("rate limiter available again")
	}
	if incr.Val() <= l.limit {
		l.count("allowed")
		return true, 0
	}
	l.count("limited")
	end := time.Unix(0, (window+1)*int64(l.window))
	return false, end.Sub(now)
}

func (l *rateLimiter) count(result string) {
	if l.results != nil {
		l.results.WithLabelValues(result).Inc()
	}
}

// wrap answers 429 to requests over the limit and passes the rest to next.
func (l *rateLimiter) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ok, wait := l.allow(clientKey(r))
		if !ok {
			secs := int(math.Ceil(wait.Seconds()))
			if secs < 1 {
				secs = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(secs))
			http.Error(w, http.StatusText(http.StatusTooManyRequests), http.StatusTooManyRequests)
			return
		}
		next.ServeHTTP(w, r)
	})
}
