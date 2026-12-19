// Command fakeworker is a stand-in for a model worker. It answers embedding
// requests with deterministic dummy vectors after a simulated delay, so the gateway
// can be built and tested without a real model.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"hash/fnv"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/garciaa047/inference-gateway/internal/heartbeat"
)

type embedRequest struct {
	Inputs []string `json:"inputs"`
}

type embedResponse struct {
	Embeddings [][]float32 `json:"embeddings"`
}

type worker struct {
	dim     int
	latency latency
	faults  faults
}

// embed returns a vector derived from a hash of the text, so the same input
// always gets the same output.
func (wk *worker) embed(text string) []float32 {
	h := fnv.New64a()
	h.Write([]byte(text))
	rng := rand.New(rand.NewSource(int64(h.Sum64())))
	v := make([]float32, wk.dim)
	for i := range v {
		v[i] = rng.Float32()*2 - 1
	}
	return v
}

func (wk *worker) handleEmbed(w http.ResponseWriter, r *http.Request) {
	var req embedRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	if len(req.Inputs) == 0 {
		http.Error(w, "inputs must not be empty", http.StatusBadRequest)
		return
	}

	switch wk.faults.pick() {
	case faultError:
		http.Error(w, "injected failure", http.StatusInternalServerError)
		return
	case faultHang:
		// Hold the request until the client gives up, like a stuck worker.
		<-r.Context().Done()
		return
	}

	time.Sleep(wk.latency.sample())

	resp := embedResponse{Embeddings: make([][]float32, len(req.Inputs))}
	for i, text := range req.Inputs {
		resp.Embeddings[i] = wk.embed(text)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (wk *worker) mux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("POST /embed", wk.handleEmbed)
	return mux
}

func main() {
	addr := flag.String("addr", ":9000", "listen address")
	dim := flag.Int("dim", 384, "embedding dimension")
	delay := flag.Duration("delay", 20*time.Millisecond, "delay before each response (the median for lognormal)")
	dist := flag.String("delay-dist", "constant", "delay distribution: constant or lognormal")
	sigma := flag.Float64("delay-sigma", 0.5, "spread of the lognormal delay")
	slowRate := flag.Float64("slow-rate", 0, "fraction of requests that are slow, 0 to 1 (1 makes the whole worker slow)")
	slowFactor := flag.Float64("slow-factor", 10, "how many times longer a slow request takes")
	errorRate := flag.Float64("error-rate", 0, "fraction of requests answered with 500")
	hangRate := flag.Float64("hang-rate", 0, "fraction of requests that never get an answer (held until the client gives up)")
	register := flag.String("register", "", "gateway admin URL to register with and send heartbeats to (empty disables)")
	advertise := flag.String("advertise", "", "URL the gateway should use to reach this worker (default: from -addr)")
	beat := flag.Duration("heartbeat", 2*time.Second, "time between heartbeats")
	crashAfter := flag.Duration("crash-after", 0, "exit with an error this long after starting, like a crashed worker (0 = never)")
	flag.Parse()

	lat := latency{
		dist:       *dist,
		base:       *delay,
		sigma:      *sigma,
		slowRate:   *slowRate,
		slowFactor: *slowFactor,
	}
	if err := lat.validate(); err != nil {
		log.Fatal(err)
	}

	flt := faults{errorRate: *errorRate, hangRate: *hangRate}
	if err := flt.validate(); err != nil {
		log.Fatal(err)
	}

	wk := &worker{dim: *dim, latency: lat, faults: flt}
	srv := &http.Server{
		Addr:              *addr,
		Handler:           wk.mux(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	if *register != "" {
		admin, err := url.Parse(*register)
		if err != nil || admin.Scheme == "" || admin.Host == "" {
			log.Fatalf("invalid -register %q: want a URL like http://localhost:8090", *register)
		}
		if *beat <= 0 {
			log.Fatal("-heartbeat must be > 0")
		}
		self := *advertise
		if self == "" {
			self = heartbeat.SelfURL(*addr)
		}
		client := &http.Client{Timeout: time.Second}
		go heartbeat.Run(context.Background(), client, admin, self, *beat)
	}

	if *crashAfter > 0 {
		time.AfterFunc(*crashAfter, func() {
			log.Printf("crashing after %s (-crash-after)", *crashAfter)
			os.Exit(1)
		})
	}

	log.Printf("fake worker listening on %s (dim=%d, delay=%s %s, slow-rate=%g, error-rate=%g, hang-rate=%g)",
		*addr, *dim, *dist, *delay, *slowRate, *errorRate, *hangRate)
	if err := srv.ListenAndServe(); err != nil {
		log.Fatal(err)
	}
}
