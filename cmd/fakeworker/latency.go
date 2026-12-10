package main

import (
	"fmt"
	"math"
	"math/rand"
	"time"
)

// latency describes how long the worker takes to answer a request.
type latency struct {
	dist  string // "constant" or "lognormal"
	base  time.Duration
	sigma float64 // spread of the lognormal distribution
}

func (l latency) validate() error {
	if l.dist != "constant" && l.dist != "lognormal" {
		return fmt.Errorf("unknown delay distribution %q: want constant or lognormal", l.dist)
	}
	if l.base < 0 || l.sigma < 0 {
		return fmt.Errorf("delay and sigma must not be negative")
	}
	return nil
}

// sample returns the delay for one request. For lognormal, base is the median.
func (l latency) sample() time.Duration {
	d := float64(l.base)
	if l.dist == "lognormal" {
		d *= math.Exp(l.sigma * rand.NormFloat64())
	}
	return time.Duration(d)
}
