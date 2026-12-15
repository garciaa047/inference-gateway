package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/garciaa047/inference-gateway/internal/balancer"
)

// checkHealth probes the backend's /healthz now and then every interval until
// ctx ends. The backend is marked up after a 200 and down after anything else.
func checkHealth(ctx context.Context, client *http.Client, b *balancer.Backend, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		probe(ctx, client, b)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// probe runs one health check and logs when the backend's state changes.
func probe(ctx context.Context, client *http.Client, b *balancer.Backend) {
	err := healthy(ctx, client, b)
	if ctx.Err() != nil {
		return // shutting down; the probe says nothing about the backend
	}
	if !b.SetHealthy(err == nil) {
		return
	}
	if err != nil {
		slog.Warn("backend down", "backend", b.URL.Redacted(), "err", err)
	} else {
		slog.Info("backend up", "backend", b.URL.Redacted())
	}
}

type statusError int

func (e statusError) Error() string { return "health check returned " + http.StatusText(int(e)) }

func healthy(ctx context.Context, client *http.Client, b *balancer.Backend) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.URL.JoinPath("healthz").String(), nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return statusError(resp.StatusCode)
	}
	return nil
}
