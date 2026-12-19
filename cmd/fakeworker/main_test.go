package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestEmbed(t *testing.T) {
	wk := &worker{dim: 8}
	body := `{"inputs":["hello","world","hello"]}`
	rec := httptest.NewRecorder()
	wk.mux().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", strings.NewReader(body)))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body)
	}
	var resp embedResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Embeddings) != 3 {
		t.Fatalf("got %d embeddings, want 3", len(resp.Embeddings))
	}
	for i, e := range resp.Embeddings {
		if len(e) != 8 {
			t.Errorf("embedding %d has dim %d, want 8", i, len(e))
		}
	}
	if !reflect.DeepEqual(resp.Embeddings[0], resp.Embeddings[2]) {
		t.Error("same input gave different embeddings")
	}
	if reflect.DeepEqual(resp.Embeddings[0], resp.Embeddings[1]) {
		t.Error("different inputs gave the same embedding")
	}
}

func TestEmbedBadRequest(t *testing.T) {
	wk := &worker{dim: 8}
	for _, body := range []string{`not json`, `{"inputs":[]}`, `{}`} {
		rec := httptest.NewRecorder()
		wk.mux().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", strings.NewReader(body)))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("body %q: status = %d, want 400", body, rec.Code)
		}
	}
}

func TestEmbedInjectedError(t *testing.T) {
	wk := &worker{dim: 8, faults: faults{errorRate: 1}}
	rec := httptest.NewRecorder()
	wk.mux().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", strings.NewReader(`{"inputs":["a"]}`)))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
}

func TestEmbedHangsUntilClientGivesUp(t *testing.T) {
	wk := &worker{dim: 8, faults: faults{hangRate: 1}}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	req := httptest.NewRequest(http.MethodPost, "/embed", strings.NewReader(`{"inputs":["a"]}`)).WithContext(ctx)

	done := make(chan struct{})
	go func() {
		wk.mux().ServeHTTP(httptest.NewRecorder(), req)
		close(done)
	}()
	select {
	case <-done:
		if ctx.Err() == nil {
			t.Fatal("handler returned before the client gave up")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handler still running after the client gave up")
	}
}

func TestFaultsPick(t *testing.T) {
	f := faults{errorRate: 0.2, hangRate: 0.3}
	counts := map[fault]int{}
	const n = 20000
	for i := 0; i < n; i++ {
		counts[f.pick()]++
	}
	check := func(name string, got int, want float64) {
		if frac := float64(got) / n; frac < want-0.02 || frac > want+0.02 {
			t.Errorf("%s fraction = %.3f, want about %.2f", name, frac, want)
		}
	}
	check("error", counts[faultError], 0.2)
	check("hang", counts[faultHang], 0.3)
	check("none", counts[faultNone], 0.5)
}

func TestFaultsValidate(t *testing.T) {
	for _, f := range []faults{{errorRate: -0.1}, {hangRate: 1.1}, {errorRate: 0.6, hangRate: 0.6}} {
		if f.validate() == nil {
			t.Errorf("%+v: want an error", f)
		}
	}
	if err := (faults{errorRate: 0.5, hangRate: 0.5}).validate(); err != nil {
		t.Errorf("valid faults rejected: %v", err)
	}
}
