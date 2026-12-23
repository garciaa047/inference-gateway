package main

import (
	"context"
	"errors"
	"log"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/garciaa047/inference-gateway/internal/workerpb"
)

// grpcWorker serves the same embeddings as POST /embed over gRPC. Requests from
// both share one queue. The caller's deadline arrives with the call.
type grpcWorker struct {
	workerpb.UnimplementedWorkerServer
	wk *worker
}

func (g grpcWorker) Embed(ctx context.Context, req *workerpb.EmbedRequest) (*workerpb.EmbedResponse, error) {
	if msg := validate(req.Inputs); msg != "" {
		return nil, status.Error(codes.InvalidArgument, msg)
	}
	vecs, err := g.wk.embed(ctx, req.Inputs)
	switch {
	case errors.Is(err, errQueueFull) || errors.Is(err, errWouldMiss):
		// Tells the gateway this worker is busy, not broken: try another one.
		return nil, status.Error(codes.ResourceExhausted, "worker busy: "+err.Error())
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled):
		return nil, status.FromContextError(err).Err()
	case err != nil:
		log.Printf("embed: %v", err)
		return nil, status.Error(codes.Internal, "model error")
	}
	resp := &workerpb.EmbedResponse{Embeddings: make([]*workerpb.Embedding, len(vecs))}
	for i, v := range vecs {
		resp.Embeddings[i] = &workerpb.Embedding{Values: v}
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
