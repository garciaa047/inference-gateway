// Command fakeworker is a stand-in for a model worker. It answers embedding
// requests with deterministic dummy vectors after a simulated delay, so the gateway
// can be built and tested without a real model.
package main

import (
	"encoding/json"
	"flag"
	"hash/fnv"
	"log"
	"math/rand"
	"net/http"
	"time"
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

	wk := &worker{dim: *dim, latency: lat}
	srv := &http.Server{
		Addr:              *addr,
		Handler:           wk.mux(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("fake worker listening on %s (dim=%d, delay=%s %s, slow-rate=%g)", *addr, *dim, *dist, *delay, *slowRate)
	if err := srv.ListenAndServe(); err != nil {
		log.Fatal(err)
	}
}
