// Package graceful runs a worker's servers and stops them without cutting off
// the requests they are working on.
package graceful

import (
	"context"
	"log"
	"net"
	"net/http"
	"time"

	"google.golang.org/grpc"
)

const (
	// settle is how long the servers keep accepting requests after the gateway was
	// told to stop sending them, for the ones already on their way.
	settle = 100 * time.Millisecond
	// limit is how long requests get to finish. It matches the gateway's default
	// timeout, after which nobody is waiting for the answer.
	limit = 10 * time.Second
)

// Serve answers requests on ln until ctx ends. Then it calls leave, which tells the
// gateway to send no more, and returns when the requests in flight on srv and on rpc
// are done. rpc is a gRPC server that is already running, or nil. The error is not
// nil when a server failed or requests had to be cut off.
func Serve(ctx context.Context, srv *http.Server, ln net.Listener, rpc *grpc.Server, leave func()) error {
	failed := make(chan error, 1)
	go func() { failed <- srv.Serve(ln) }()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}

	log.Print("shutting down, finishing requests in flight")
	leave()
	time.Sleep(settle)

	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	rpcDone := make(chan struct{})
	go func() {
		defer close(rpcDone)
		if rpc != nil {
			rpc.GracefulStop()
		}
	}()
	err := srv.Shutdown(ctx)
	select {
	case <-rpcDone:
	case <-ctx.Done():
		rpc.Stop()
		err = ctx.Err()
	}
	return err
}
