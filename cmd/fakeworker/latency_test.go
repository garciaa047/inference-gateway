package main

import (
	"math"
	"sort"
	"testing"
	"time"
)

func samples(l latency, n int) []time.Duration {
	out := make([]time.Duration, n)
	for i := range out {
		out[i] = l.sample()
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func TestConstantLatency(t *testing.T) {
	l := latency{dist: "constant", base: 20 * time.Millisecond, sigma: 0.5}
	for i := 0; i < 100; i++ {
		if d := l.sample(); d != 20*time.Millisecond {
			t.Fatalf("sample = %v, want 20ms", d)
		}
	}
}

func TestLognormalLatency(t *testing.T) {
	l := latency{dist: "lognormal", base: 20 * time.Millisecond, sigma: 0.5}
	s := samples(l, 20000)

	// The median is the base and p99 is base * exp(2.326 * sigma).
	checks := []struct {
		name string
		q    float64
		want float64
	}{
		{"p50", 0.50, 20},
		{"p99", 0.99, 20 * math.Exp(2.326*0.5)},
	}
	for _, c := range checks {
		got := float64(s[int(c.q*float64(len(s)))]) / float64(time.Millisecond)
		if math.Abs(got-c.want) > 0.15*c.want {
			t.Errorf("%s = %.1fms, want about %.1fms", c.name, got, c.want)
		}
	}
}

func TestSlowRequests(t *testing.T) {
	for _, rate := range []float64{0, 0.1, 1} {
		l := latency{dist: "constant", base: 10 * time.Millisecond, slowRate: rate, slowFactor: 5}
		const n = 20000
		slow := 0
		for i := 0; i < n; i++ {
			switch d := l.sample(); d {
			case 10 * time.Millisecond:
			case 50 * time.Millisecond:
				slow++
			default:
				t.Fatalf("sample = %v, want 10ms or 50ms", d)
			}
		}
		if got := float64(slow) / n; math.Abs(got-rate) > 0.02 {
			t.Errorf("slow fraction = %.3f, want about %.2f", got, rate)
		}
	}
}

func TestLatencyValidate(t *testing.T) {
	tests := []struct {
		l       latency
		wantErr bool
	}{
		{latency{dist: "constant", base: time.Millisecond}, false},
		{latency{dist: "lognormal", base: time.Millisecond, sigma: 1}, false},
		{latency{dist: "uniform"}, true},
		{latency{dist: "constant", base: -1}, true},
		{latency{dist: "lognormal", sigma: -1}, true},
		{latency{dist: "constant", slowRate: 1, slowFactor: 10}, false},
		{latency{dist: "constant", slowRate: 1.5}, true},
		{latency{dist: "constant", slowRate: -0.1}, true},
		{latency{dist: "constant", slowFactor: -1}, true},
	}
	for _, tt := range tests {
		if err := tt.l.validate(); (err != nil) != tt.wantErr {
			t.Errorf("%+v: validate() = %v, want error %v", tt.l, err, tt.wantErr)
		}
	}
}
