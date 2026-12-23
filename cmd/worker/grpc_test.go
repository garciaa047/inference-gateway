package main

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/garciaa047/inference-gateway/internal/wordpiece"
	"github.com/garciaa047/inference-gateway/internal/workerpb"
)

// grpcClient serves a worker with b as its batcher on a local port and returns
// a client for it.
func grpcClient(t *testing.T, b *batcher) workerpb.WorkerClient {
	t.Helper()
	tok, err := wordpiece.Read(strings.NewReader("[PAD]\n[UNK]\n[CLS]\n[SEP]"))
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := (&worker{tok: tok, batcher: b}).grpcServer()
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return workerpb.NewWorkerClient(conn)
}

func TestGRPCEmbed(t *testing.T) {
	b := newBatcher(8, 0, 8, func(seqs [][]int64) ([][]float32, error) {
		vecs := make([][]float32, len(seqs))
		for i, s := range seqs {
			vecs[i] = []float32{float32(i), float32(len(s))}
		}
		return vecs, nil
	})
	go b.loop()
	defer close(b.jobs)

	resp, err := grpcClient(t, b).Embed(context.Background(), &workerpb.EmbedRequest{Inputs: []string{"a", "b c"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Embeddings) != 2 {
		t.Fatalf("got %d embeddings, want 2", len(resp.Embeddings))
	}
	// Lengths include [CLS] and [SEP].
	for i, want := range []float32{3, 4} {
		if v := resp.Embeddings[i].Values; v[0] != float32(i) || v[1] != want {
			t.Errorf("embedding %d = %v, want [%d %v]", i, v, i, want)
		}
	}
}

func TestGRPCEmbedErrors(t *testing.T) {
	failing := newBatcher(1, 0, 1, func([][]int64) ([][]float32, error) { return nil, errors.New("boom") })
	go failing.loop()
	defer close(failing.jobs)
	idle := newBatcher(1, 0, 1, nil) // no loop, so its queue never moves
	full := newBatcher(1, 0, 1, nil)
	full.jobs <- &job{}

	cases := []struct {
		name    string
		b       *batcher
		inputs  []string
		timeout time.Duration
		want    codes.Code
	}{
		{"no inputs", idle, nil, 5 * time.Second, codes.InvalidArgument},
		{"too many inputs", idle, make([]string, maxInputs+1), 5 * time.Second, codes.InvalidArgument},
		{"model error", failing, []string{"a"}, 5 * time.Second, codes.Internal},
		{"queue full", full, []string{"a"}, 5 * time.Second, codes.ResourceExhausted},
		{"deadline", idle, []string{"a"}, 100 * time.Millisecond, codes.DeadlineExceeded},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
			defer cancel()
			_, err := grpcClient(t, c.b).Embed(ctx, &workerpb.EmbedRequest{Inputs: c.inputs})
			if got := status.Code(err); got != c.want {
				t.Errorf("code = %s, want %s (%v)", got, c.want, err)
			}
		})
	}
}
