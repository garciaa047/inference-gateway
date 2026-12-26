package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestPrefixKey(t *testing.T) {
	key := func(body string) uint64 { return prefixKey([]byte(body), 20) }
	base := key(`{"model":"m","prompt":"You are a helpful assistant. Hi"}`)
	if base == 0 {
		t.Fatal("no key for a prompt")
	}
	if key(`{"stream":true, "prompt": "You are a helpful assistant. Bye", "model":"m"}`) != base {
		t.Error("prompts with the same start should have the same key")
	}
	if key(`{"prompt":"Translate this to French: Hi"}`) == base {
		t.Error("prompts with different starts should have different keys")
	}
	for name, body := range map[string]string{
		"short prompt": `{"prompt":"Hi"}`,
		"token list":   `{"prompt":[1,2,3]}`,
		"chat":         `{"messages":[{"role":"user","content":"Hi"}]}`,
	} {
		if key(body) == 0 {
			t.Errorf("%s: want a key", name)
		}
	}
	for name, body := range map[string]string{
		"embedding request": `{"inputs":["Hi"]}`,
		"null prompt":       `{"prompt":null}`,
		"not json":          `prompt`,
		"empty":             ``,
	} {
		if key(body) != 0 {
			t.Errorf("%s: want no key", name)
		}
	}
}

func TestPrefixPolicyKeepsPromptsTogether(t *testing.T) {
	for _, retries := range []int{0, 1} { // the body is read either way
		served := make(chan string, 1)
		var urls []*url.URL
		for i := 0; i < 4; i++ {
			name := fmt.Sprint(i)
			u, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
				if body, err := io.ReadAll(r.Body); err != nil || !strings.Contains(string(body), "prompt") {
					t.Errorf("backend got body %q (err %v)", body, err)
				}
				served <- name
			})
			urls = append(urls, u)
		}
		mux, _, err := newMux(nil, config{
			policy: "round-robin",
			retry:  retryConfig{max: retries},
			pools:  []poolConfig{{name: "llm", path: "/v1/", backends: urls, policy: prefixPolicy, prefixBytes: 8}},
		})
		if err != nil {
			t.Fatal(err)
		}
		used := map[string]bool{}
		for g := 0; g < 20; g++ {
			first := ""
			for i := 0; i < 3; i++ {
				body := fmt.Sprintf(`{"prompt":"group%02d-question%d"}`, g, i)
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(body)))
				if rec.Code != http.StatusOK {
					t.Fatalf("status = %d, want 200", rec.Code)
				}
				got := <-served
				if first == "" {
					first = got
				}
				if got != first {
					t.Fatalf("group %d went to backends %s and %s", g, first, got)
				}
				used[got] = true
			}
		}
		if len(used) < 2 {
			t.Error("every group went to the same backend")
		}
	}
}
