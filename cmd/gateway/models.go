package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/garciaa047/inference-gateway/internal/registry"
)

// modelTimeout bounds one use of the model registry by the admin port.
const modelTimeout = 5 * time.Second

// modelStore is the part of the registry the admin port uses.
type modelStore interface {
	Add(ctx context.Context, model, version, artifact string) (registry.Version, error)
	List(ctx context.Context) ([]registry.Version, error)
}

// migrateRetry brings the registry's tables up to date, trying again every
// interval while Postgres can't be reached. Serving requests doesn't wait for it.
func migrateRetry(ctx context.Context, migrate func(context.Context) error, interval time.Duration) {
	for first := true; ; first = false {
		err := migrate(ctx)
		if err == nil {
			slog.Info("model registry ready")
			return
		}
		if first {
			slog.Warn("model registry not available, retrying", "interval", interval, "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

// handleModels adds the model registry to the admin port: POST /models stores a
// version and GET /models lists all of them.
func handleModels(mux *http.ServeMux, store modelStore) {
	mux.HandleFunc("POST /models", func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Model, Version, Artifact string }
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
			http.Error(w, "invalid JSON body", http.StatusBadRequest)
			return
		}
		if req.Model == "" || req.Version == "" || req.Artifact == "" {
			http.Error(w, "model, version and artifact are required", http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), modelTimeout)
		defer cancel()
		v, err := store.Add(ctx, req.Model, req.Version, req.Artifact)
		if errors.Is(err, registry.ErrExists) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		if err != nil {
			registryError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(v)
	})
	mux.HandleFunc("GET /models", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), modelTimeout)
		defer cancel()
		vs, err := store.List(ctx)
		if err != nil {
			registryError(w, err)
			return
		}
		if vs == nil {
			vs = []registry.Version{} // [] in JSON, not null
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(vs)
	})
}

// registryError answers 503. The reason goes to the log only, because database
// errors can name hosts and users.
func registryError(w http.ResponseWriter, err error) {
	slog.Error("model registry", "err", err)
	http.Error(w, "model registry not available", http.StatusServiceUnavailable)
}
