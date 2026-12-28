package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/garciaa047/inference-gateway/internal/registry"
)

// memoryStore is a modelStore without a database.
type memoryStore struct {
	versions []registry.Version
	err      error // returned by every call when set
}

func (s *memoryStore) Add(_ context.Context, model, version, artifact string) (registry.Version, error) {
	if s.err != nil {
		return registry.Version{}, s.err
	}
	for _, v := range s.versions {
		if v.Model == model && v.Version == version {
			return registry.Version{}, registry.ErrExists
		}
	}
	v := registry.Version{Model: model, Version: version, Artifact: artifact, State: "registered"}
	s.versions = append(s.versions, v)
	return v, nil
}

func (s *memoryStore) List(context.Context) ([]registry.Version, error) { return s.versions, s.err }

func TestModelsOnAdminPort(t *testing.T) {
	store := &memoryStore{}
	mux := http.NewServeMux()
	handleModels(mux, store)
	call := func(method, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(method, "/models", strings.NewReader(body)))
		return rec
	}

	if rec := call("GET", ""); rec.Code != 200 || strings.TrimSpace(rec.Body.String()) != "[]" {
		t.Errorf("no versions: got %d %q, want 200 []", rec.Code, rec.Body)
	}
	v1 := `{"model":"minilm","version":"v1","artifact":"/models/v1"}`
	for _, tc := range []struct {
		name, body string
		want       int
	}{
		{"new version", v1, http.StatusCreated},
		{"same version again", v1, http.StatusConflict},
		{"no artifact", `{"model":"minilm","version":"v2"}`, http.StatusBadRequest},
		{"not JSON", `minilm`, http.StatusBadRequest},
	} {
		if rec := call("POST", tc.body); rec.Code != tc.want {
			t.Errorf("%s: status = %d, want %d", tc.name, rec.Code, tc.want)
		}
	}
	if rec := call("GET", ""); !strings.Contains(rec.Body.String(), `"version":"v1"`) {
		t.Errorf("list = %s, want version v1 in it", rec.Body)
	}

	store.err = errors.New("dial db.internal: refused")
	for _, rec := range []*httptest.ResponseRecorder{call("GET", ""), call("POST", v1)} {
		if rec.Code != http.StatusServiceUnavailable || strings.Contains(rec.Body.String(), "db.internal") {
			t.Errorf("database down: got %d %q, want 503 without the reason", rec.Code, rec.Body)
		}
	}
}

func TestMigrateRetriesUntilItWorks(t *testing.T) {
	calls := 0
	migrateRetry(context.Background(), func(context.Context) error {
		if calls++; calls < 3 {
			return errors.New("refused")
		}
		return nil
	}, time.Millisecond)
	if calls != 3 {
		t.Errorf("migrate ran %d times, want 3", calls)
	}
}
