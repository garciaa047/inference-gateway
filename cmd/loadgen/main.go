// Command loadgen sends requests at a given rate and prints a summary.
package main

import (
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// result is the outcome of one request. Latency runs from the time the request was
// due, not when it was sent, so a late sender shows up in the numbers.
type result struct {
	due       time.Duration // when the request was due, from the start of the run
	status    int           // 0 if no complete response arrived
	firstByte time.Duration // until the body started, 0 if it never did
	latency   time.Duration // until the body ended
}

// curve is the offered load over a run: the rate goes linearly from start to end
// requests per second, so start == end is a constant rate.
type curve struct {
	start, end float64
	duration   time.Duration
}

// total is the number of requests expected over the whole run.
func (c curve) total() float64 {
	return (c.start + c.end) / 2 * c.duration.Seconds()
}

// timeOf returns when the n-th request is expected, from the start of the run. It
// solves n = start*t + k*t*t/2 for t, where k is the change in rate per second.
func (c curve) timeOf(n float64) time.Duration {
	if c.start == c.end {
		return time.Duration(n / c.start * float64(time.Second))
	}
	k := (c.end - c.start) / c.duration.Seconds()
	// This form of the quadratic formula stays accurate when k is small.
	t := 2 * n / (c.start + math.Sqrt(c.start*c.start+2*k*n))
	return time.Duration(t * float64(time.Second))
}

// fixedSchedule returns when each request is due, from the start of the run, with
// requests spaced evenly at the curve's current rate.
func fixedSchedule(c curve) []time.Duration {
	due := make([]time.Duration, int(c.total()))
	for i := range due {
		due[i] = c.timeOf(float64(i))
	}
	return due
}

// poissonSchedule returns arrival times of a Poisson process that follows the curve:
// the gaps are exponentially distributed, so requests sometimes bunch up the way
// independent clients do.
func poissonSchedule(c curve, rng *rand.Rand) []time.Duration {
	var due []time.Duration
	for n := 0.0; n < c.total(); n += rng.ExpFloat64() {
		due = append(due, c.timeOf(n))
	}
	return due
}

// run sends one request at each time in schedule and waits for all of them to finish.
// It never waits for a response before sending the next request, so a slow server
// doesn't lower the offered load. nextBody returns the body for each request in turn.
func run(client *http.Client, url string, nextBody func() string, schedule []time.Duration) []result {
	results := make([]result, len(schedule))
	start := time.Now()

	var wg sync.WaitGroup
	for i, offset := range schedule {
		due := start.Add(offset)
		body := nextBody()
		time.Sleep(time.Until(due))
		wg.Add(1)
		go func() {
			defer wg.Done()
			res := result{due: offset}
			var first time.Time
			res.status, first = send(client, url, body)
			res.latency = time.Since(due)
			if !first.IsZero() {
				res.firstByte = first.Sub(due)
			}
			results[i] = res
		}()
	}
	wg.Wait()
	return results
}

// send posts body and reads the whole response. It returns the status, 0 on any
// error, and when the first byte of the response body arrived. A server that streams
// tokens may send the headers long before the first one, so headers don't count.
func send(client *http.Client, url, body string) (status int, first time.Time) {
	resp, err := client.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		return 0, first
	}
	defer resp.Body.Close()
	var b [1]byte
	if _, err := io.ReadFull(resp.Body, b[:]); err == io.EOF {
		return resp.StatusCode, first // empty body
	} else if err != nil {
		return 0, first
	}
	first = time.Now()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return 0, first
	}
	return resp.StatusCode, first
}

// printSummary writes totals per status code, and the latency of 200 responses.
func printSummary(w io.Writer, results []result, elapsed time.Duration) {
	counts := map[int]int{}
	var sum time.Duration
	var latencies, firstBytes []time.Duration
	for _, r := range results {
		counts[r.status]++
		if r.status == http.StatusOK {
			sum += r.latency
			latencies = append(latencies, r.latency)
			if r.firstByte > 0 {
				firstBytes = append(firstBytes, r.firstByte)
			}
		}
	}
	slices.Sort(latencies)
	slices.Sort(firstBytes)

	ok := counts[http.StatusOK]
	fmt.Fprintf(w, "sent:        %d in %.1fs\n", len(results), elapsed.Seconds())
	fmt.Fprintf(w, "successful:  %d (%.1f/s)\n", ok, float64(ok)/elapsed.Seconds())
	if ok > 0 {
		fmt.Fprintf(w, "latency:     mean %.1fms, max %.1fms\n", ms(sum)/float64(ok), ms(latencies[ok-1]))
		printPercentiles(w, "percentiles:", latencies)
	}
	if len(firstBytes) > 0 {
		printPercentiles(w, "first byte:", firstBytes)
	}

	codes := make([]int, 0, len(counts))
	for code := range counts {
		codes = append(codes, code)
	}
	sort.Ints(codes)
	for _, code := range codes {
		name := fmt.Sprintf("status %d", code)
		if code == 0 {
			name = "no response"
		}
		fmt.Fprintf(w, "%-12s %d\n", name+":", counts[code])
	}
}

// printPercentiles writes one line about sorted, which must not be empty.
func printPercentiles(w io.Writer, name string, sorted []time.Duration) {
	fmt.Fprintf(w, "%-12s p50 %.1fms, p90 %.1fms, p99 %.1fms, p99.9 %.1fms\n", name,
		ms(percentile(sorted, 50)), ms(percentile(sorted, 90)),
		ms(percentile(sorted, 99)), ms(percentile(sorted, 99.9)))
}

// writeCSV writes one row per request, in the order they were due.
func writeCSV(w io.Writer, results []result) error {
	cw := csv.NewWriter(w)
	cw.Write([]string{"due_ms", "status", "latency_ms", "first_byte_ms"})
	for _, r := range results {
		cw.Write([]string{
			strconv.FormatFloat(ms(r.due), 'f', 3, 64),
			strconv.Itoa(r.status),
			strconv.FormatFloat(ms(r.latency), 'f', 3, 64),
			strconv.FormatFloat(ms(r.firstByte), 'f', 3, 64),
		})
	}
	cw.Flush()
	return cw.Error()
}

// saveCSV writes the results to a new file at path.
func saveCSV(path string, results []result) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := writeCSV(f, results); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// percentile returns the nearest-rank p-th percentile of sorted, which must not be
// empty. Every latency is kept, so the result is exact rather than a bucket estimate.
func percentile(sorted []time.Duration, p float64) time.Duration {
	// The small offset keeps float error from rounding an exact rank up, as in
	// 99.9 / 100 * 1000 = 999.0000000000001.
	rank := int(math.Ceil(p/100*float64(len(sorted)) - 1e-9))
	return sorted[max(rank, 1)-1]
}

func ms(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

// validate checks the flags that run can't work with.
func validate(c curve, arrival string) error {
	if arrival != "fixed" && arrival != "poisson" {
		return fmt.Errorf("-arrival must be fixed or poisson, not %q", arrival)
	}
	if !(c.start > 0) {
		return errors.New("-rate must be positive")
	}
	if !(c.end > 0) {
		return errors.New("-ramp-to must be positive")
	}
	if c.total() < 1 {
		return errors.New("-duration is too short to send a single request at this rate")
	}
	return nil
}

func main() {
	url := flag.String("url", "http://localhost:8080/embed", "URL to send requests to")
	rate := flag.Float64("rate", 100, "requests per second")
	arrival := flag.String("arrival", "fixed", "request spacing: fixed or poisson")
	rampTo := flag.Float64("ramp-to", 0, "if set, raise (or lower) the rate linearly from -rate to this over the run")
	duration := flag.Duration("duration", 10*time.Second, "how long to send requests")
	timeout := flag.Duration("timeout", 30*time.Second, "timeout per request")
	body := flag.String("body", `{"inputs": ["hello world"]}`, "JSON request body")
	prefixes := flag.Int("prefixes", 0, "send streamed completions instead of -body, with prompts that start with one of this many shared prefixes (0 disables)")
	prefixWords := flag.Int("prefix-words", 200, "words in each shared prefix")
	prefixSkew := flag.Float64("prefix-skew", 0, "how uneven the use of the prefixes is, as a Zipf exponent (0 = all equal)")
	model := flag.String("model", "sim", "model name in completion requests")
	maxTokens := flag.Int("max-tokens", 32, "tokens to ask for in completion requests")
	seed := flag.Uint64("seed", 0, "seed for the arrival times and prompts, to repeat a run exactly (0 picks a random one)")
	csvPath := flag.String("csv", "", "if set, write one row per request to this CSV file")
	flag.Parse()

	load := curve{start: *rate, end: *rate, duration: *duration}
	if *rampTo != 0 {
		load.end = *rampTo
	}
	if err := validate(load, *arrival); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	if *seed == 0 {
		*seed = rand.Uint64()
	}
	nextBody := func() string { return *body }
	if *prefixes != 0 {
		cfg := promptConfig{prefixes: *prefixes, words: *prefixWords, skew: *prefixSkew, model: *model, maxTokens: *maxTokens}
		if err := cfg.validate(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		nextBody = newPrompts(cfg, rand.New(rand.NewPCG(*seed, 1))).next
	}

	// The default transport keeps only two idle connections per host, which would make
	// most requests open a new one.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 0
	transport.MaxIdleConnsPerHost = 10000
	client := &http.Client{Transport: transport, Timeout: *timeout}

	schedule := fixedSchedule(load)
	if *arrival == "poisson" {
		schedule = poissonSchedule(load, rand.New(rand.NewPCG(*seed, 2)))
	}

	start := time.Now()
	results := run(client, *url, nextBody, schedule)
	printSummary(os.Stdout, results, time.Since(start))
	if *csvPath != "" {
		if err := saveCSV(*csvPath, results); err != nil {
			fmt.Fprintln(os.Stderr, "writing csv:", err)
			os.Exit(1)
		}
	}
}
