package main

import (
	"encoding/json"

	"github.com/garciaa047/inference-gateway/internal/balancer"
)

// prefixPolicy is the balancing policy that needs a key from the request body.
const prefixPolicy = "prefix-hash"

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
