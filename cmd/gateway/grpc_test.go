package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/garciaa047/inference-gateway/internal/balancer"
	"github.com/garciaa047/inference-gateway/internal/workerpb"
)

// embedFunc is a gRPC worker made of one function.
type embedFunc func(context.Context, *workerpb.EmbedRequest) (*workerpb.EmbedResponse, error)

type stubWorker struct {
	workerpb.UnimplementedWorkerServer
	embed embedFunc
}

func (s stubWorker) Embed(ctx context.Context, req *workerpb.EmbedRequest) (*workerpb.EmbedResponse, error) {
	return s.embed(ctx, req)
}

// serveGRPC starts a worker on addr and returns its grpc:// URL, its health
// service and a function that stops it.
func serveGRPC(t *testing.T, addr string, f embedFunc) (*url.URL, *health.Server, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	hs := health.NewServer()
	workerpb.RegisterWorkerServer(srv, stubWorker{embed: f})
	healthpb.RegisterHealthServer(srv, hs)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)
	return &url.URL{Scheme: "grpc", Host: ln.Addr().String()}, hs, srv.Stop
}

// lengths answers with one single-value vector per input: its length.
func lengths(_ context.Context, req *workerpb.EmbedRequest) (*workerpb.EmbedResponse, error) {
	resp := &workerpb.EmbedResponse{}
	for _, s := range req.Inputs {
		resp.Embeddings = append(resp.Embeddings, &workerpb.Embedding{Values: []float32{float32(len(s))}})
	}
	return resp, nil
}

func TestGRPCBackendAnswersJSON(t *testing.T) {
	u, _, _ := serveGRPC(t, "127.0.0.1:0", lengths)
	rec := post(mustMux(t, []*url.URL{u}, "round-robin", time.Second), `{"inputs":["a","four"]}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body)
	}
	if got, want := strings.TrimSpace(rec.Body.String()), `{"embeddings":[[1],[4]]}`; got != want {
		t.Errorf("body = %s, want %s", got, want)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("content type = %q, want application/json", got)
	}
}

func TestGRPCBackendErrorStatus(t *testing.T) {
	cases := []struct {
		code       codes.Code
		want       int
		retryAfter string
	}{
		{codes.InvalidArgument, http.StatusBadRequest, ""},
		{codes.ResourceExhausted, http.StatusServiceUnavailable, "1"},
		{codes.Unavailable, http.StatusBadGateway, ""},
		{codes.DeadlineExceeded, http.StatusGatewayTimeout, ""},
		{codes.Internal, http.StatusInternalServerError, ""},
	}
	for _, c := range cases {
		t.Run(c.code.String(), func(t *testing.T) {
			u, _, _ := serveGRPC(t, "127.0.0.1:0", func(context.Context, *workerpb.EmbedRequest) (*workerpb.EmbedResponse, error) {
				return nil, status.Error(c.code, "no")
			})
			rec := post(mustMux(t, []*url.URL{u}, "round-robin", 5*time.Second), `{"inputs":["a"]}`)
			if rec.Code != c.want {
				t.Errorf("status = %d, want %d", rec.Code, c.want)
			}
			if got := rec.Header().Get("Retry-After"); got != c.retryAfter {
				t.Errorf("Retry-After = %q, want %q", got, c.retryAfter)
			}
		})
	}
}

func TestGRPCBackendRejectsOtherRequests(t *testing.T) {
	u, _, _ := serveGRPC(t, "127.0.0.1:0", lengths)
	mux := mustMux(t, []*url.URL{u}, "round-robin", time.Second)
	cases := []struct {
		method, path, body string
		want               int
	}{
		{http.MethodPost, "/other", "{}", http.StatusNotFound},
		{http.MethodGet, "/embed", "", http.StatusMethodNotAllowed},
		{http.MethodPost, "/embed", "not json", http.StatusBadRequest},
		{http.MethodPost, "/embed", `{"inputs":["` + strings.Repeat("a", maxBody) + `"]}`, http.StatusRequestEntityTooLarge},
	}
	for _, c := range cases {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, strings.NewReader(c.body)))
		if rec.Code != c.want {
			t.Errorf("%s %s: status = %d, want %d", c.method, c.path, rec.Code, c.want)
		}
	}
}

func TestGRPCBackendGetsDeadline(t *testing.T) {
	left := make(chan time.Duration, 1)
	u, _, _ := serveGRPC(t, "127.0.0.1:0", func(ctx context.Context, req *workerpb.EmbedRequest) (*workerpb.EmbedResponse, error) {
		d, ok := ctx.Deadline()
		if !ok {
			t.Error("worker got no deadline")
		}
		left <- time.Until(d)
		return lengths(ctx, req)
	})
	post(mustMux(t, []*url.URL{u}, "round-robin", 3*time.Second), `{"inputs":["a"]}`)
	if d := <-left; d <= 0 || d > 3*time.Second {
		t.Errorf("worker had %s left, want up to 3s", d)
	}
}

func TestRetryFromGRPCToHTTPBackend(t *testing.T) {
	dead := deadURL(t)
	dead.Scheme = "grpc"
	good, n := countingServer(t, func(w http.ResponseWriter, r *http.Request) {})
	mux := retryMux(t, []*url.URL{dead, good}, 1)
	for i := 0; i < 2; i++ { // round-robin, so one of them starts at the dead one
		if rec := post(mux, `{"inputs":["a"]}`); rec.Code != http.StatusOK {
			t.Errorf("status = %d, want 200", rec.Code)
		}
	}
	if n.Load() != 2 {
		t.Errorf("working backend got %d requests, want 2", n.Load())
	}
}

func TestGRPCCheckFollowsHealthService(t *testing.T) {
	u, hs, _ := serveGRPC(t, "127.0.0.1:0", lengths)
	conn := dialWorker(u)
	defer conn.Close()
	check := grpcCheck(conn, 5*time.Second)
	b := &balancer.Backend{URL: u}

	hs.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	probe(context.Background(), check, b)
	if b.Healthy() {
		t.Fatal("worker that is not serving is still healthy")
	}
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	probe(context.Background(), check, b)
	if !b.Healthy() {
		t.Fatal("serving worker is still down")
	}
}

func TestGRPCBackendReconnectsAfterRestart(t *testing.T) {
	u, _, stop := serveGRPC(t, "127.0.0.1:0", lengths)
	mux := mustMux(t, []*url.URL{u}, "round-robin", 5*time.Second)
	if rec := post(mux, `{"inputs":["a"]}`); rec.Code != http.StatusOK {
		t.Fatalf("before restart: status = %d, want 200", rec.Code)
	}
	stop()
	if rec := post(mux, `{"inputs":["a"]}`); rec.Code != http.StatusBadGateway {
		t.Fatalf("while stopped: status = %d, want 502", rec.Code)
	}
	serveGRPC(t, u.Host, lengths)
	deadline := time.Now().Add(15 * time.Second)
	for post(mux, `{"inputs":["a"]}`).Code != http.StatusOK {
		if time.Now().After(deadline) {
			t.Fatal("still failing long after the worker came back")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestExpiredGRPCBackendIsClosed(t *testing.T) {
	u, _, _ := serveGRPC(t, "127.0.0.1:0", lengths)
	_, set, err := newMux(nil, config{policy: "round-robin"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1000, 0)
	set.now = func() time.Time { return now }
	register(t, set, `{"url":"`+u.String()+`"}`)
	b := set.pool.Backends()[0]
	now = now.Add(time.Minute)
	set.expire(6 * time.Second)

	rec := httptest.NewRecorder()
	b.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", strings.NewReader(`{"inputs":["a"]}`)))
	if rec.Code != http.StatusBadGateway {
		t.Errorf("status = %d, want 502 from a closed connection", rec.Code)
	}
}
