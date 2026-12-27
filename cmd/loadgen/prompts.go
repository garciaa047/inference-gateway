package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"strings"
)

// promptConfig describes completion requests in which many prompts start the same,
// as they do when every user of an application gets its system prompt.
type promptConfig struct {
	prefixes  int     // number of different shared prefixes
	words     int     // length of each prefix
	skew      float64 // Zipf exponent of their popularity, 0 for all equal
	model     string
	maxTokens int
}

func (c promptConfig) validate() error {
	if c.prefixes < 1 || c.words < 1 || c.maxTokens < 1 {
		return errors.New("-prefixes, -prefix-words and -max-tokens must be at least 1")
	}
	if !(c.skew >= 0) || math.IsInf(c.skew, 0) {
		return errors.New("-prefix-skew must be >= 0")
	}
	return nil
}

// prompts makes request bodies for the OpenAI-style completions API.
type prompts struct {
	cfg      promptConfig
	rng      *rand.Rand
	prefixes []string
	upTo     []float64 // upTo[i] is the summed weight of prefixes 0 to i
	sent     int
}

func newPrompts(cfg promptConfig, rng *rand.Rand) *prompts {
	p := &prompts{cfg: cfg, rng: rng}
	sum := 0.0
	for i := 0; i < cfg.prefixes; i++ {
		// The number up front makes prefixes differ from their first few words on.
		p.prefixes = append(p.prefixes, fmt.Sprintf("Assistant %d: %s", i, p.text(cfg.words)))
		sum += math.Pow(float64(i+1), -cfg.skew)
		p.upTo = append(p.upTo, sum)
	}
	return p
}

// next returns the body of the next request: a shared prefix and then a question
// that no other request has.
func (p *prompts) next() string {
	x := p.rng.Float64() * p.upTo[len(p.upTo)-1]
	i := sort.Search(len(p.upTo)-1, func(i int) bool { return p.upTo[i] > x })
	p.sent++
	body, _ := json.Marshal(map[string]any{
		"model":      p.cfg.model,
		"prompt":     fmt.Sprintf("%s Question %d: %s", p.prefixes[i], p.sent, p.text(8)),
		"max_tokens": p.cfg.maxTokens,
		"stream":     true,
	})
	return string(body)
}

var vocabulary = strings.Fields(`the a one this that every some service request answer
	customer order account report system network server client message question value
	time day week result change problem reason price number list small large new old
	fast slow open closed first last send read write check find keep move start stop
	with from into about after before under over and or but when while because`)

// text returns n random words.
func (p *prompts) text(n int) string {
	words := make([]string, n)
	for i := range words {
		words[i] = vocabulary[p.rng.IntN(len(vocabulary))]
	}
	return strings.Join(words, " ")
}
