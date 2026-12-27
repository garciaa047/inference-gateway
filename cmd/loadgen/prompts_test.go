package main

import (
	"encoding/json"
	"math/rand/v2"
	"strings"
	"testing"
)

type completionBody struct {
	Model     string `json:"model"`
	Prompt    string `json:"prompt"`
	MaxTokens int    `json:"max_tokens"`
	Stream    bool   `json:"stream"`
}

func makePrompts(t *testing.T, cfg promptConfig, n int) []completionBody {
	t.Helper()
	p := newPrompts(cfg, rand.New(rand.NewPCG(1, 2)))
	bodies := make([]completionBody, n)
	for i := range bodies {
		if err := json.Unmarshal([]byte(p.next()), &bodies[i]); err != nil {
			t.Fatal(err)
		}
	}
	return bodies
}

func TestPromptsShareTheirPrefix(t *testing.T) {
	seen := map[string]bool{}
	prefixes := map[string]int{}
	for _, b := range makePrompts(t, promptConfig{prefixes: 4, words: 50, model: "sim", maxTokens: 16}, 1000) {
		if b.Model != "sim" || b.MaxTokens != 16 || !b.Stream {
			t.Fatalf("body = %+v, want model sim, 16 tokens, streamed", b)
		}
		if seen[b.Prompt] {
			t.Fatalf("prompt sent twice: %q", b.Prompt)
		}
		seen[b.Prompt] = true
		prefix, _, _ := strings.Cut(b.Prompt, " Question ")
		if n := len(strings.Fields(prefix)); n != 52 { // "Assistant N:" and 50 words
			t.Fatalf("prefix has %d words, want 52", n)
		}
		prefixes[prefix]++
	}
	if len(prefixes) != 4 {
		t.Fatalf("got %d prefixes, want 4", len(prefixes))
	}
	for prefix, n := range prefixes {
		if n < 200 || n > 300 {
			t.Errorf("%.12q used %d times of 1000, want about 250", prefix, n)
		}
	}
}

func TestPrefixSkew(t *testing.T) {
	counts := map[string]int{}
	for _, b := range makePrompts(t, promptConfig{prefixes: 3, words: 5, skew: 1, maxTokens: 1}, 11000) {
		name, _, _ := strings.Cut(b.Prompt, ":")
		counts[name]++
	}
	// Weights 1, 1/2 and 1/3 out of 11/6.
	for name, want := range map[string]int{"Assistant 0": 6000, "Assistant 1": 3000, "Assistant 2": 2000} {
		if got := counts[name]; got < want-250 || got > want+250 {
			t.Errorf("%s used %d times, want about %d", name, got, want)
		}
	}
}

func TestSameSeedSamePrompts(t *testing.T) {
	cfg := promptConfig{prefixes: 3, words: 5, skew: 1, maxTokens: 1}
	a, b := makePrompts(t, cfg, 50), makePrompts(t, cfg, 50)
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("prompt %d differs between runs with one seed", i)
		}
	}
}

func TestPromptConfigValidate(t *testing.T) {
	good := promptConfig{prefixes: 1, words: 1, maxTokens: 1}
	if err := good.validate(); err != nil {
		t.Errorf("validate(%+v) = %v", good, err)
	}
	for _, c := range []promptConfig{
		{prefixes: -1, words: 1, maxTokens: 1},
		{prefixes: 1, words: 0, maxTokens: 1},
		{prefixes: 1, words: 1, maxTokens: 0},
		{prefixes: 1, words: 1, maxTokens: 1, skew: -1},
	} {
		if c.validate() == nil {
			t.Errorf("validate(%+v) accepted", c)
		}
	}
}
