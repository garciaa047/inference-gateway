package main

import (
	"encoding/json"
	"math"

	"github.com/garciaa047/inference-gateway/internal/balancer"
)

// prefixPolicy is the balancing policy that needs a key from the request body.
const prefixPolicy = "prefix-hash"

// validLoadFactor reports whether f can bound the load of a backend. Below 1 the
// backends together could not hold all requests; 0 turns the bound off.
func validLoadFactor(f float64) bool {
	return f == 0 || f >= 1 && !math.IsInf(f, 0)
}

// prefixKey returns the balancing key for a completion request: a hash of the
// first n bytes of its prompt, or of its messages for chat. LLM workers keep the
// work done for prompts they have seen, so requests that start with the same system
// prompt or conversation are faster on the worker that had them before. It returns
// 0, no key, when the body has neither.
//
// The prompt is taken as it is written in the JSON, quotes included, because it may
// also be a list of strings or tokens.
func prefixKey(body []byte, n int) uint64 {
	var req struct {
		Prompt   json.RawMessage `json:"prompt"`
		Messages json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return 0 // the worker will say what is wrong with it
	}
	text := req.Prompt
	if len(text) == 0 || string(text) == "null" {
		text = req.Messages
	}
	if len(text) == 0 || string(text) == "null" {
		return 0
	}
	return balancer.Hash(text[:min(n, len(text))])
}
