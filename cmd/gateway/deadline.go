package main

import (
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
