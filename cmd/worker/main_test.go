package main

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/garciaa047/inference-gateway/internal/wordpiece"
)

func TestBadRequests(t *testing.T) {
	tok, err := wordpiece.Read(strings.NewReader("[PAD]\n[UNK]\n[CLS]\n[SEP]"))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer((&worker{tok: tok}).mux())
	defer srv.Close()

	tooMany, _ := json.Marshal(embedRequest{Inputs: make([]string, maxInputs+1)})
	tooLong, _ := json.Marshal(embedRequest{Inputs: []string{"a", strings.Repeat("a", maxTextBytes+1)}})
	tooBig, _ := json.Marshal(embedRequest{Inputs: []string{strings.Repeat("a", maxBodyBytes)}})
	cases := []struct {
		name, body string
		want       int
	}{
		{"not json", "not json", http.StatusBadRequest},
		{"empty inputs", `{"inputs": []}`, http.StatusBadRequest},
		{"no inputs", `{}`, http.StatusBadRequest},
		{"too many inputs", string(tooMany), http.StatusBadRequest},
		{"input too long", string(tooLong), http.StatusBadRequest},
		{"body too large", string(tooBig), http.StatusRequestEntityTooLarge},
	}
	for _, c := range cases {
		resp, err := http.Post(srv.URL+"/embed", "application/json", strings.NewReader(c.body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Errorf("%s: status %d, want %d", c.name, resp.StatusCode, c.want)
		}
	}

	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("healthz: status %d", resp.StatusCode)
	}
}

// TestEmbedMatchesReference needs the downloaded model and runtime library.
// The expected values come from Python onnxruntime and sentence-transformers'
// tokenizer for "hello world".
func TestEmbedMatchesReference(t *testing.T) {
	dir := filepath.Join("..", "..", "models")
	for _, f := range []string{"model.onnx", "vocab.txt", libName()} {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			t.Skipf("%s not found; run go run ./cmd/fetchmodel", f)
		}
	}
	tok, err := wordpiece.Load(filepath.Join(dir, "vocab.txt"))
	if err != nil {
		t.Fatal(err)
	}
	m, err := loadModel(filepath.Join(dir, libName()), filepath.Join(dir, "model.onnx"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	b := newBatcher(32, 0, 64, m.embed)
	go b.loop()
	defer close(b.jobs)
	srv := httptest.NewServer((&worker{tok: tok, batcher: b}).mux())
	defer srv.Close()

	embed := func(inputs ...string) [][]float32 {
		t.Helper()
		body, _ := json.Marshal(embedRequest{Inputs: inputs})
		resp, err := http.Post(srv.URL+"/embed", "application/json", strings.NewReader(string(body)))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status %d", resp.StatusCode)
		}
		var out embedResponse
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		return out.Embeddings
	}

	single := embed("hello world")[0]
	if len(single) != 384 {
		t.Fatalf("dim %d, want 384", len(single))
	}
	want := []float64{-0.03447728604078293, 0.03102320060133934, 0.006734977010637522, 0.026108967140316963}
	for k, w := range want {
		if d := math.Abs(float64(single[k]) - w); d > 1e-5 {
			t.Errorf("component %d: got %v, want %v", k, single[k], w)
		}
	}

	// Padding to a longer input in the same request must not change the result.
	batch := embed("hello world", "The quick brown fox jumps over the lazy dog.")
	for k := range single {
		if d := math.Abs(float64(batch[0][k] - single[k])); d > 1e-5 {
			t.Fatalf("component %d differs in a padded batch: %v vs %v", k, batch[0][k], single[k])
		}
	}
}

func TestTimeoutHeader(t *testing.T) {
	tok, err := wordpiece.Read(strings.NewReader("[PAD]\n[UNK]\n[CLS]\n[SEP]"))
	if err != nil {
		t.Fatal(err)
	}
	// The model never finishes while the test runs, so every request waits.
	f := &fakeModel{gate: make(chan struct{})}
	defer close(f.gate)
	b := newBatcher(8, 0, 64, f.run)
	go b.loop()
	defer close(b.jobs)
	srv := httptest.NewServer((&worker{tok: tok, batcher: b}).mux())
	defer srv.Close()

	cases := []struct {
		header string
		want   int
	}{
		{"50", http.StatusGatewayTimeout},
		{"0", http.StatusBadRequest},
		{"soon", http.StatusBadRequest},
	}
	for _, c := range cases {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/embed", strings.NewReader(`{"inputs": ["hi"]}`))
		req.Header.Set(timeoutHeader, c.header)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Errorf("header %q: status %d, want %d", c.header, resp.StatusCode, c.want)
		}
	}
}

func TestQueueFullGives503(t *testing.T) {
	tok, err := wordpiece.Read(strings.NewReader("[PAD]\n[UNK]\n[CLS]\n[SEP]"))
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeModel{}
	b := newBatcher(8, 0, 1, f.run)
	srv := httptest.NewServer((&worker{tok: tok, batcher: b}).mux())
	defer srv.Close()

	// With the loop not running yet, one queued request fills the queue.
	done := make(chan error, 1)
	go func() { _, err := b.embed(context.Background(), [][]int64{{1}}); done <- err }()
	waitQueued(t, b, 1)

	resp, err := http.Post(srv.URL+"/embed", "application/json", strings.NewReader(`{"inputs": ["hi"]}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status %d, want 503", resp.StatusCode)
	}
	if got := resp.Header.Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After %q, want \"1\"", got)
	}

	go b.loop()
	defer close(b.jobs)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
