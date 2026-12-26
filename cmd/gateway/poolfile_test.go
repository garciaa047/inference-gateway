package main

import (
	"net/url"
	"strings"
	"testing"
	"time"
)

var poolDefaults = config{policy: "round-robin", prefix: 256, load: 1.25, timeout: 10 * time.Second}

func TestParsePools(t *testing.T) {
	pools, err := parsePools(strings.NewReader(`[
		{"name": "llm", "path": "/v1/", "backends": ["http://a:8000", "http://b:8000"], "policy": "prefix-hash", "prefix_bytes": 1024, "load_factor": 0, "timeout": "1m", "health_path": "/health", "max_in_flight": 64},
		{"name": "rerank", "path": "/rerank", "backends": ["http://c:9000"]}
	]`), poolDefaults, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(pools) != 2 {
		t.Fatalf("got %d pools, want 2", len(pools))
	}
	llm, rerank := pools[0], pools[1]
	if llm.name != "llm" || llm.path != "/v1/" || len(llm.backends) != 2 || llm.policy != "prefix-hash" || llm.prefixBytes != 1024 || llm.loadFactor != 0 || llm.timeout != time.Minute || llm.health != "/health" || llm.maxInFlight != 64 {
		t.Errorf("llm pool = %+v", llm)
	}
	if rerank.policy != "round-robin" || rerank.prefixBytes != 256 || rerank.loadFactor != 1.25 || rerank.timeout != 10*time.Second {
		t.Errorf("rerank pool should use the defaults, got %+v", rerank)
	}
}

func TestParsePoolsRejects(t *testing.T) {
	used, _ := url.Parse("http://used:1")
	for name, in := range map[string]string{
		"not json":         `pools`,
		"empty":            `[]`,
		"unknown setting":  `[{"name":"a","path":"/a","backends":["http://a:1"],"polcy":"least-conn"}]`,
		"no name":          `[{"path":"/a","backends":["http://a:1"]}]`,
		"no path":          `[{"name":"a","backends":["http://a:1"]}]`,
		"relative path":    `[{"name":"a","path":"a","backends":["http://a:1"]}]`,
		"wildcard path":    `[{"name":"a","path":"/{x}","backends":["http://a:1"]}]`,
		"default path":     `[{"name":"a","path":"/","backends":["http://a:1"]}]`,
		"no backends":      `[{"name":"a","path":"/a"}]`,
		"bad backend":      `[{"name":"a","path":"/a","backends":["a:1"]}]`,
		"bad policy":       `[{"name":"a","path":"/a","backends":["http://a:1"],"policy":"random"}]`,
		"bad timeout":      `[{"name":"a","path":"/a","backends":["http://a:1"],"timeout":"10"}]`,
		"negative timeout": `[{"name":"a","path":"/a","backends":["http://a:1"],"timeout":"-1s"}]`,
		"bad health path":  `[{"name":"a","path":"/a","backends":["http://a:1"],"health_path":"health"}]`,
		"negative prefix":  `[{"name":"a","path":"/a","backends":["http://a:1"],"prefix_bytes":-1}]`,
		"low load factor":  `[{"name":"a","path":"/a","backends":["http://a:1"],"load_factor":0.5}]`,
		"negative limit":   `[{"name":"a","path":"/a","backends":["http://a:1"],"max_in_flight":-1}]`,
		"same name":        `[{"name":"a","path":"/a","backends":["http://a:1"]},{"name":"a","path":"/b","backends":["http://b:1"]}]`,
		"same path":        `[{"name":"a","path":"/a","backends":["http://a:1"]},{"name":"b","path":"/a","backends":["http://b:1"]}]`,
		"shared backend":   `[{"name":"a","path":"/a","backends":["http://a:1"]},{"name":"b","path":"/b","backends":["http://a:1"]}]`,
		"default backend":  `[{"name":"a","path":"/a","backends":["http://used:1"]}]`,
	} {
		if _, err := parsePools(strings.NewReader(in), poolDefaults, []*url.URL{used}); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}
