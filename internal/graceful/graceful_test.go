package graceful

import (
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/garciaa047/inference-gateway/internal/workerpb"
)

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

type slowWorker struct {
	workerpb.UnimplementedWorkerServer
	arrived, release chan struct{}
}

func (s slowWorker) Embed(context.Context, *workerpb.EmbedRequest) (*workerpb.EmbedResponse, error) {
	s.arrived <- struct{}{}
	<-s.release
	return &workerpb.EmbedResponse{}, nil
}

func TestServeFinishesRequestsInFlight(t *testing.T) {
	arrived, release := make(chan struct{}), make(chan struct{})
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-release
		io.WriteString(w, "done")
	})}
	rpc := grpc.NewServer()
	workerpb.RegisterWorkerServer(rpc, slowWorker{arrived: arrived, release: release})
	ln, rpcLn := listen(t), listen(t)
	go rpc.Serve(rpcLn)

	ctx, stop := context.WithCancel(context.Background())
	left := make(chan struct{})
	served := make(chan error, 1)
	go func() { served <- Serve(ctx, srv, ln, rpc, func() { close(left) }) }()

	answers := make(chan error, 2)
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String())
		if err == nil {
			_, err = io.ReadAll(resp.Body)
			resp.Body.Close()
		}
		answers <- err
	}()
	conn, err := grpc.NewClient(rpcLn.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	go func() {
		_, err := workerpb.NewWorkerClient(conn).Embed(context.Background(), &workerpb.EmbedRequest{})
		answers <- err
	}()
	<-arrived
	<-arrived

	stop()
	<-left
	select {
	case err := <-served:
		t.Fatalf("Serve returned %v with requests in flight", err)
	case <-time.After(2 * settle):
	}
	close(release)
	for i := 0; i < 2; i++ {
		if err := <-answers; err != nil {
			t.Errorf("request in flight failed: %v", err)
		}
	}
	if err := <-served; err != nil {
		t.Errorf("Serve = %v, want nil", err)
	}
	if _, err := net.Dial("tcp", ln.Addr().String()); err == nil {
		t.Error("still accepting connections after Serve returned")
	}
}

func TestServeReturnsServerErrors(t *testing.T) {
	ln := listen(t)
	ln.Close()
	err := Serve(context.Background(), &http.Server{}, ln, nil, func() { t.Error("leave called") })
	if err == nil {
		t.Error("Serve on a closed listener = nil, want an error")
	}
}
