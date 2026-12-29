package main

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func TestComparison(t *testing.T) {
	now := time.Unix(1000, 0)
	// load is n requests, of which every nth fails (0 for none).
	type load struct{ n, every int }
	for _, tc := range []struct {
		name           string
		stable, canary load
		want           bool
	}{
		{"canary fails", load{100, 0}, load{5, 1}, true},
		{"too few errors to tell", load{100, 0}, load{4, 1}, false},
		{"canary fails now and then", load{1000, 0}, load{100, 20}, false},
		{"canary fails too often", load{1000, 0}, load{100, 5}, true},
		{"both fail alike", load{100, 2}, load{100, 2}, false},
		{"canary fails more", load{100, 4}, load{100, 2}, true},
		{"no stable requests", load{}, load{5, 1}, true},
	} {
		c := &comparison{maxErrors: 0.1}
		rolledBack := 0
		for i := 1; i <= tc.stable.n; i++ {
			c.record(now, false, tc.stable.every > 0 && i%tc.stable.every == 0)
		}
		for i := 1; i <= tc.canary.n; i++ {
			if c.record(now, true, i%max(tc.canary.every, 1) == 0) {
				rolledBack++
			}
		}
		if _, _, got := c.state(now); got != tc.want || (rolledBack == 1) != tc.want {
			t.Errorf("%s: rolled back = %t (reported %d times), want %t", tc.name, got, rolledBack, tc.want)
		}
	}
}

func TestComparisonForgetsOldErrors(t *testing.T) {
	c := &comparison{maxErrors: 0.1}
	now := time.Unix(1000, 0)
	for i := 0; i < 20; i++ { // one error every 10s is never 5 in 30s
		if c.record(now, true, true) {
			t.Fatalf("rolled back after %d errors 10s apart", i+1)
		}
		now = now.Add(10 * time.Second)
	}
	if got, _, _ := c.state(now); got.Errors != 2 {
		t.Errorf("%d errors in the window, want 2", got.Errors)
	}
}

func TestFailingCanaryIsRolledBack(t *testing.T) {
	fail := func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusInternalServerError) }
	mux, set, n1, n2 := canaryGateway(t, config{}, ok, fail)
	const start = `{"model":"m","version":"v2","weight":1}`
	canaryCall(set, "POST", start)
	for i := 0; i < 20; i++ {
		post(mux, "{}")
	}
	if n1.Load() != 15 || n2.Load() != minCanaryErrors {
		t.Errorf("stable got %d requests and the canary %d, want 15 and %d", n1.Load(), n2.Load(), minCanaryErrors)
	}
	var s canaryState
	json.Unmarshal(canaryCall(set, "GET", "").Body.Bytes(), &s)
	if !s.RolledBack || s.Canary != (tally{5, 5}) || s.Stable != (tally{15, 0}) {
		t.Errorf("state = %+v, want rolled back with 5 of 5 and 0 of 15 failed", s)
	}

	// Its workers must not end up among the ordinary ones.
	if rec := canaryCall(set, "DELETE", ""); rec.Code != http.StatusConflict {
		t.Errorf("DELETE with the bad version still running = %d, want 409", rec.Code)
	}
	// Setting it again gives it another chance.
	canaryCall(set, "POST", start)
	post(mux, "{}")
	if n2.Load() != minCanaryErrors+1 {
		t.Error("canary got no request after it was started again")
	}
}

func TestSheddingDoesNotRollBack(t *testing.T) {
	busy := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	mux, set, _, n2 := canaryGateway(t, config{}, ok, busy)
	canaryCall(set, "POST", `{"model":"m","version":"v2","weight":1}`)
	for i := 0; i < 10; i++ {
		post(mux, "{}")
	}
	if n2.Load() != 10 {
		t.Errorf("busy canary got %d of 10 requests, want all", n2.Load())
	}
}
