package main

import (
	"context"
	"net"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/garciaa047/inference-gateway/internal/workerpb"
)

// dialWorker serves wk over gRPC on a local port and returns a connection to it.
func dialWorker(t *testing.T, wk *worker) *grpc.ClientConn {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := wk.grpcServer()
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestGRPCEmbed(t *testing.T) {
	wk := &worker{dim: 8}
	client := workerpb.NewWorkerClient(dialWorker(t, wk))

	resp, err := client.Embed(context.Background(), &workerpb.EmbedRequest{Inputs: []string{"hello", "world"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Embeddings) != 2 {
		t.Fatalf("got %d embeddings, want 2", len(resp.Embeddings))
	}
	for i, text := range []string{"hello", "world"} {
		if got, want := resp.Embeddings[i].Values, wk.embed(text); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %v, want the vector the HTTP API gives, %v", text, got, want)
		}
	}
}

func TestGRPCEmbedErrors(t *testing.T) {
	cases := []struct {
		name   string
		faults faults
		inputs []string
		want   codes.Code
	}{
		{"no inputs", faults{}, nil, codes.InvalidArgument},
		{"injected error", faults{errorRate: 1}, []string{"a"}, codes.Internal},
		{"hang", faults{hangRate: 1}, []string{"a"}, codes.DeadlineExceeded},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			client := workerpb.NewWorkerClient(dialWorker(t, &worker{dim: 8, faults: c.faults}))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if c.want == codes.DeadlineExceeded {
				ctx, cancel = context.WithTimeout(context.Background(), 100*time.Millisecond)
			}
			defer cancel()
			_, err := client.Embed(ctx, &workerpb.EmbedRequest{Inputs: c.inputs})
			if got := status.Code(err); got != c.want {
				t.Errorf("code = %s, want %s (%v)", got, c.want, err)
			}
		})
	}
}

func TestGRPCHealth(t *testing.T) {
	client := healthpb.NewHealthClient(dialWorker(t, &worker{dim: 8}))
	resp, err := client.Check(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Status != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("status = %s, want SERVING", resp.Status)
	}
}
