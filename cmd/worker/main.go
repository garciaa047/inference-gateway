// Command worker serves sentence embeddings from an ONNX model (all-MiniLM-L6-v2)
// through ONNX Runtime. It has the same HTTP and gRPC APIs as the fake worker. One
// goroutine runs the model; requests that arrive while it is busy are queued
// and run together as one batch, up to -max-batch inputs. With -max-wait, a
// batch that is not full waits that long for more requests before it runs.
// When -max-queue requests are already waiting, new ones get 503 at once.
//
// Download the model and runtime library first with go run ./cmd/fetchmodel.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/garciaa047/inference-gateway/internal/graceful"
	"github.com/garciaa047/inference-gateway/internal/heartbeat"
	"github.com/garciaa047/inference-gateway/internal/wordpiece"
)

// maxTokens is the longest input the model sees, counting [CLS] and [SEP];
// longer texts are cut. 256 is the limit all-MiniLM-L6-v2 was trained with.
const maxTokens = 256

// Request limits. Texts longer than maxTokens are cut anyway, so maxTextBytes
// only stops clients from sending far more than the model will read.
const (
	maxInputs    = 64
	maxTextBytes = 8 << 10
	maxBodyBytes = 1 << 20
)

// timeoutHeader is how the gateway says how long a request has left, in
// milliseconds. The worker drops a request whose time ran out while it was
// queued instead of running the model for a caller that has given up.
const timeoutHeader = "X-Timeout-Ms"

// statusClientClosed is written when the caller went away before the answer was
// ready; nobody reads it, but it keeps such requests apart from successes.
const statusClientClosed = 499

type embedRequest struct {
	Inputs []string `json:"inputs"`
}

type embedResponse struct {
	Embeddings [][]float32 `json:"embeddings"`
}

type worker struct {
	tok     *wordpiece.Tokenizer
	batcher *batcher
}

func (wk *worker) handleEmbed(w http.ResponseWriter, r *http.Request) {
	var req embedRequest
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			http.Error(w, fmt.Sprintf("body larger than %d bytes", maxBodyBytes), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	if msg := validate(req.Inputs); msg != "" {
		http.Error(w, msg, http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	if v := r.Header.Get(timeoutHeader); v != "" {
		ms, err := strconv.ParseInt(v, 10, 64)
		if err != nil || ms <= 0 {
			http.Error(w, timeoutHeader+" must be a positive number of milliseconds", http.StatusBadRequest)
			return
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(min(ms, int64(time.Hour/time.Millisecond)))*time.Millisecond)
		defer cancel()
	}

	vecs, err := wk.embed(ctx, req.Inputs)
	if errors.Is(err, errQueueFull) || errors.Is(err, errWouldMiss) {
		// Tells the gateway this worker is busy, not broken: try another one.
		w.Header().Set("Retry-After", "1")
		http.Error(w, "worker busy: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	if errors.Is(err, context.DeadlineExceeded) {
		http.Error(w, "deadline exceeded before the request could run", http.StatusGatewayTimeout)
		return
	}
	if errors.Is(err, context.Canceled) {
		w.WriteHeader(statusClientClosed)
		return
	}
	if err != nil {
		log.Printf("embed: %v", err)
		http.Error(w, "model error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(embedResponse{Embeddings: vecs})
}

// embed turns texts into vectors through the batching queue.
func (wk *worker) embed(ctx context.Context, texts []string) ([][]float32, error) {
	batch := make([][]int64, len(texts))
	for i, text := range texts {
		batch[i] = wk.tok.Encode(text, maxTokens)
	}
	return wk.batcher.embed(ctx, batch)
}

// validate returns why inputs can't be served, or "" if they can.
func validate(inputs []string) string {
	if len(inputs) == 0 {
		return "inputs must not be empty"
	}
	if len(inputs) > maxInputs {
		return fmt.Sprintf("at most %d inputs per request, got %d", maxInputs, len(inputs))
	}
	for i, text := range inputs {
		if len(text) > maxTextBytes {
			return fmt.Sprintf("input %d is %d bytes, limit is %d", i, len(text), maxTextBytes)
		}
	}
	return ""
}

func (wk *worker) mux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("POST /embed", wk.handleEmbed)
	return mux
}

// libName is the file name of the ONNX Runtime library on this OS.
func libName() string {
	switch runtime.GOOS {
	case "windows":
		return "onnxruntime.dll"
	case "darwin":
		return "libonnxruntime.dylib"
	default:
		return "libonnxruntime.so"
	}
}

func main() {
	addr := flag.String("addr", ":9000", "listen address")
	grpcAddr := flag.String("grpc-addr", "", "listen address for the gRPC API (empty disables)")
	dir := flag.String("model-dir", "models", "folder with model.onnx and vocab.txt")
	lib := flag.String("ort-lib", "", "path to the ONNX Runtime library (default: "+libName()+" in -model-dir)")
	threads := flag.Int("threads", 0, "ONNX Runtime threads per run (0 lets it choose)")
	maxBatch := flag.Int("max-batch", 32, "most inputs run through the model at once (1 turns batching off)")
	maxWait := flag.Duration("max-wait", 0, "how long a batch that is not full waits for more requests (0 runs at once)")
	maxQueue := flag.Int("max-queue", 256, "requests that may wait for the model; more get 503")
	register := flag.String("register", "", "gateway admin URL to register with and send heartbeats to (empty disables)")
	advertise := flag.String("advertise", "", "URL the gateway should use to reach this worker (default: from -addr)")
	model := flag.String("model", "", "name of the model served, reported to the gateway when registering")
	version := flag.String("model-version", "", "version of that model, reported with -model")
	beat := flag.Duration("heartbeat", 2*time.Second, "time between heartbeats")
	flag.Parse()
	if *maxBatch < 1 {
		log.Fatal("-max-batch must be at least 1")
	}
	if *maxQueue < 1 {
		log.Fatal("-max-queue must be at least 1")
	}
	if *maxWait < 0 {
		log.Fatal("-max-wait must not be negative")
	}
	if *lib == "" {
		*lib = filepath.Join(*dir, libName())
	}

	tok, err := wordpiece.Load(filepath.Join(*dir, "vocab.txt"))
	if err != nil {
		log.Fatal(err)
	}
	m, err := loadModel(*lib, filepath.Join(*dir, "model.onnx"), *threads)
	if err != nil {
		log.Fatal(err)
	}
	defer m.close()

	b := newBatcher(*maxBatch, *maxWait, *maxQueue, m.embed)
	b.metrics = newMetrics()
	go b.loop()
	wk := &worker{tok: tok, batcher: b}
	mux := wk.mux()
	mux.Handle("GET /metrics", b.metrics.handler())
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	var rpc *grpc.Server
	if *grpcAddr != "" {
		ln, err := net.Listen("tcp", *grpcAddr)
		if err != nil {
			log.Fatal(err)
		}
		rpc = wk.grpcServer()
		go func() {
			log.Printf("gRPC listening on %s", *grpcAddr)
			if err := rpc.Serve(ln); err != nil {
				log.Fatal(err)
			}
		}()
	}
	// Registered only once the model is loaded, so the gateway never routes to a
	// worker that can't answer yet.
	leave, err := heartbeat.Start(*register, heartbeat.Worker{URL: *advertise, Model: *model, Version: *version}, *addr, *beat)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("worker listening on %s (model %s, threads=%d, max-batch=%d, max-wait=%s, max-queue=%d)", *addr, *dir, *threads, *maxBatch, *maxWait, *maxQueue)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // a second signal ends the process at once
	if err := graceful.Serve(ctx, srv, ln, rpc, leave); err != nil {
		log.Fatal(err)
	}
}
