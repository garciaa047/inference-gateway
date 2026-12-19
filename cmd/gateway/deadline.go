package main

import (
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// timeoutHeader carries the time a request has left, in milliseconds, to the
// backend. A relative time instead of a clock time means the two machines'
// clocks don't have to agree. Each attempt gets what is left at the moment it is
// sent, so a retry carries less than the first try.
const timeoutHeader = "X-Timeout-Ms"

// setTimeoutHeader writes the time left until r's deadline into the outgoing
// request, or removes the header when r has no deadline.
func setTimeoutHeader(r *http.Request) {
	deadline, ok := r.Context().Deadline()
	if !ok {
		r.Header.Del(timeoutHeader)
		return
	}
	// At least 1: a request sent with no time left will fail anyway, and 0 could
	// be read as "no deadline".
	ms := max(time.Until(deadline).Milliseconds(), 1)
	r.Header.Set(timeoutHeader, strconv.FormatInt(ms, 10))
}

// maxClientTimeout caps the timeout a client may ask for when the gateway has none.
const maxClientTimeout = time.Hour

// requestTimeout returns how long the gateway gives r: the client's own
// timeout header when it is shorter than limit (or limit is 0), else limit. A
// header that is not a positive number of milliseconds is an error.
func requestTimeout(r *http.Request, limit time.Duration) (time.Duration, error) {
	v := r.Header.Get(timeoutHeader)
	if v == "" {
		return limit, nil
	}
	ms, err := strconv.ParseInt(v, 10, 64)
	if err != nil || ms <= 0 {
		return 0, fmt.Errorf("%s must be a positive number of milliseconds", timeoutHeader)
	}
	ms = min(ms, maxClientTimeout.Milliseconds()) // keeps the Duration from overflowing
	if d := time.Duration(ms) * time.Millisecond; limit == 0 || d < limit {
		return d, nil
	}
	return limit, nil
}
