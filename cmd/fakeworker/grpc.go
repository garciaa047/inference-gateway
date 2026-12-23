package main

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/garciaa047/inference-gateway/internal/workerpb"
)

// grpcWorker serves the same embeddings as POST /embed over gRPC, with the same
// delays and faults.
type grpcWorker struct {
	workerpb.UnimplementedWorkerServer
	wk *worker
}

func (g grpcWorker) Embed(ctx context.Context, req *workerpb.EmbedRequest) (*workerpb.EmbedResponse, error) {
	if len(req.Inputs) == 0 {
		return nil, status.Error(codes.InvalidArgument, "inputs must not be empty")
	}

	switch g.wk.faults.pick() {
	case faultError:
		return nil, status.Error(codes.Internal, "injected failure")
	case faultHang:
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}

	time.Sleep(g.wk.latency.sample())

	resp := &workerpb.EmbedResponse{Embeddings: make([]*workerpb.Embedding, len(req.Inputs))}
	for i, text := range req.Inputs {
		resp.Embeddings[i] = &workerpb.Embedding{Values: g.wk.embed(text)}
	}
	return resp, nil
}

// grpcServer returns a server with the worker service and the standard health
// service, which reports the worker as serving from the start.
func (wk *worker) grpcServer() *grpc.Server {
	srv := grpc.NewServer()
	workerpb.RegisterWorkerServer(srv, grpcWorker{wk: wk})
	healthpb.RegisterHealthServer(srv, health.NewServer())
	return srv
}
