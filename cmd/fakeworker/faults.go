package main

import (
	"fmt"
	"math/rand"
)

// faults describes how often the worker misbehaves, so the gateway's failover
// can be tested against something other than a clean shutdown.
type faults struct {
	errorRate float64 // fraction of requests answered with 500
	hangRate  float64 // fraction of requests that never get an answer
}

type fault int

const (
	faultNone fault = iota
	faultError
	faultHang
)

func (f faults) validate() error {
	if f.errorRate < 0 || f.hangRate < 0 || f.errorRate+f.hangRate > 1 {
		return fmt.Errorf("error rate and hang rate must not be negative and must add up to at most 1")
	}
	return nil
}

// pick decides what happens to one request.
func (f faults) pick() fault {
	x := rand.Float64()
	switch {
	case x < f.errorRate:
		return faultError
	case x < f.errorRate+f.hangRate:
		return faultHang
	}
	return faultNone
}
