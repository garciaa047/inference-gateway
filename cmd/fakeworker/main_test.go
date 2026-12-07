package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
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
