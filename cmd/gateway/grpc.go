package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/garciaa047/inference-gateway/internal/workerpb"
)

// maxReconnectDelay caps the wait between attempts to reconnect to a worker.
// gRPC's default grows to two minutes, so a restarted worker would stay
// unreachable long after its health check could have passed.
const maxReconnectDelay = 2 * time.Second

// dialWorker returns a connection to the worker at u, a grpc:// URL. It
// connects on first use and reconnects by itself.
func dialWorker(u *url.URL) *grpc.ClientConn {
	bo := backoff.DefaultConfig
	bo.BaseDelay = 100 * time.Millisecond
	bo.MaxDelay = maxReconnectDelay
	// passthrough leaves name lookup to the dialer, so every new connection
	// looks the name up again, as HTTP backends do.
	addr := url.URL{Scheme: "passthrough", Path: "/" + u.Host}
	conn, err := grpc.NewClient(addr.String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableServiceConfig(),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: bo, MinConnectTimeout: 5 * time.Second}),
	)
	if err != nil {
		panic(err) // only for options that contradict each other, never for an address
	}
	return conn
}

type embedRequest struct {
	Inputs []string `json:"inputs"`
}

type embedResponse struct {
	Embeddings [][]float32 `json:"embeddings"`
}

// grpcBackend serves the workers' HTTP API by calling a worker over gRPC, so
// clients and the rest of the gateway see no difference between the two.
type grpcBackend struct {
	client workerpb.WorkerClient
	fail   func(http.ResponseWriter, *http.Request, error) // proxyError for this backend
}

func (g *grpcBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/embed" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}
	var req embedRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&req); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}

	// The deadline in r's context goes to the worker with the call.
	resp, err := g.client.Embed(r.Context(), &workerpb.EmbedRequest{Inputs: req.Inputs})
	if err != nil {
		g.writeError(w, r, err)
		return
	}
	out := embedResponse{Embeddings: make([][]float32, len(resp.Embeddings))}
	for i, e := range resp.Embeddings {
		out.Embeddings[i] = e.Values
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}

// writeError answers with the status the worker's HTTP API uses for the same
// failure, so retries and ejection treat both kinds of backend alike.
func (g *grpcBackend) writeError(w http.ResponseWriter, r *http.Request, err error) {
	st := status.Convert(err)
	switch st.Code() {
	case codes.InvalidArgument:
		http.Error(w, st.Message(), http.StatusBadRequest)
	case codes.ResourceExhausted:
		w.Header().Set("Retry-After", "1")
		http.Error(w, st.Message(), http.StatusServiceUnavailable)
	case codes.DeadlineExceeded:
		g.fail(w, r, context.DeadlineExceeded)
	case codes.Unavailable, codes.Canceled:
		// Canceled is the client leaving, which fail checks for, or this
		// connection being closed because the worker left the pool.
		g.fail(w, r, err)
	default:
		http.Error(w, st.Message(), http.StatusInternalServerError)
	}
}

// grpcCheck probes a worker with the standard gRPC health service.
func grpcCheck(conn *grpc.ClientConn, timeout time.Duration) healthCheck {
	client := healthpb.NewHealthClient(conn)
	return func(ctx context.Context) error {
		if timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
		resp, err := client.Check(ctx, &healthpb.HealthCheckRequest{})
		if err != nil {
			return err
		}
		if resp.Status != healthpb.HealthCheckResponse_SERVING {
			return fmt.Errorf("health check returned %s", resp.Status)
		}
		return nil
	}
}
