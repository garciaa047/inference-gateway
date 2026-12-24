package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/garciaa047/inference-gateway/internal/balancer"
)

// healthCheck asks a backend once whether it can take requests. How it asks
// depends on the protocol the backend speaks.
type healthCheck func(ctx context.Context) error

// checkHealth probes the backend now and then every interval until ctx ends.
// The backend is marked up when check succeeds and down when it fails.
func checkHealth(ctx context.Context, check healthCheck, b *balancer.Backend, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		probe(ctx, check, b)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// probe runs one health check and logs when the backend's state changes.
func probe(ctx context.Context, check healthCheck, b *balancer.Backend) {
	err := check(ctx)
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

// httpCheck probes an HTTP backend: GET path has to answer 200.
func httpCheck(client *http.Client, u *url.URL, path string) healthCheck {
	endpoint := u.JoinPath(path).String()
	return func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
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
}
