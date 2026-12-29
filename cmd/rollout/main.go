// Command rollout upgrades the workers behind a gateway to another version of
// their model, one at a time, while the others keep serving. It takes each worker
// out of use through the gateway's admin port, runs a command that replaces it, and
// goes on when the gateway sees the new version healthy at the same URL.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// backend is what the gateway's GET /backends tells about one worker.
type backend struct {
	URL      string `json:"url"`
	Healthy  bool   `json:"healthy"`
	Draining bool   `json:"draining"`
	InFlight int64  `json:"in_flight"`
	Model    string `json:"model"`
	Version  string `json:"version"`
}

type rollout struct {
	admin   *url.URL
	client  *http.Client
	model   string
	version string // to upgrade to
	replace func(ctx context.Context, backend string) error
	timeout time.Duration // for a worker to finish its requests, and for the new one to be ready
	poll    time.Duration
}

// run upgrades every worker of the model that is on another version. It stops at
// the first one that fails, so a bad version takes down one worker at most. Run again,
// it skips the workers that are done.
func (r *rollout) run(ctx context.Context) error {
	if err := r.noCanary(ctx); err != nil {
		return err
	}
	all, err := r.backends(ctx)
	if err != nil {
		return err
	}
	var todo []backend
	found := 0
	for _, b := range all {
		if b.Model != r.model {
			continue
		}
		found++
		if b.Version != r.version {
			todo = append(todo, b)
		}
	}
	if found == 0 {
		return fmt.Errorf("no backend reports model %q", r.model)
	}
	log.Printf("%d of %d workers to upgrade to %s %s", len(todo), found, r.model, r.version)
	for i, b := range todo {
		start := time.Now()
		if err := r.upgrade(ctx, b.URL); err != nil {
			return fmt.Errorf("%s: %w (%d of %d upgraded)", b.URL, err, i, len(todo))
		}
		log.Printf("%s upgraded from %q in %s", b.URL, b.Version, time.Since(start).Round(time.Millisecond))
	}
	return nil
}

// noCanary returns an error if the gateway has a canary. Upgraded workers would join
// it and share its few requests, while the shrinking rest gets all others.
func (r *rollout) noCanary(ctx context.Context) error {
	var c struct{ Model, Version string }
	err := r.call(ctx, http.MethodGet, "canary", nil, &c)
	if errors.Is(err, errNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%s %s is running as a canary, end that first", c.Model, c.Version)
}

// upgrade replaces the worker at one URL.
func (r *rollout) upgrade(ctx context.Context, target string) error {
	all, err := r.backends(ctx)
	if err != nil {
		return err
	}
	if !othersUsable(all, target) {
		return errors.New("no other backend can take its requests")
	}
	if err := r.post(ctx, "drain", target); err != nil {
		return err
	}
	if err = r.waitIdle(ctx, target); err == nil {
		err = r.replace(ctx, target)
	}
	if err != nil {
		// The old worker may well still run. If not, health checks keep requests off it.
		undo, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if undrainErr := r.post(undo, "undrain", target); undrainErr != nil {
			log.Printf("%s may still be draining: %v", target, undrainErr)
		}
		return err
	}
	return r.waitReady(ctx, target)
}

func othersUsable(all []backend, target string) bool {
	for _, b := range all {
		if b.URL != target && b.Healthy && !b.Draining {
			return true
		}
	}
	return false
}

// waitIdle waits until the backend has no requests in flight. It wants to see that
// twice in a row, because a request picked just before the drain is counted a
// moment later.
func (r *rollout) waitIdle(ctx context.Context, target string) error {
	idle := 0
	var inFlight int64
	err := r.wait(ctx, target, func(b backend) bool {
		inFlight = b.InFlight
		if inFlight > 0 {
			idle = 0
			return false
		}
		idle++
		return idle == 2
	})
	if errors.Is(err, errTimeout) {
		return fmt.Errorf("still %d requests in flight after %s", inFlight, r.timeout)
	}
	return err
}

// waitReady waits until the gateway sends requests to the new version.
func (r *rollout) waitReady(ctx context.Context, target string) error {
	last := "the backend is gone"
	err := r.wait(ctx, target, func(b backend) bool {
		last = fmt.Sprintf("version=%q healthy=%t draining=%t", b.Version, b.Healthy, b.Draining)
		return b.Model == r.model && b.Version == r.version && b.Healthy && !b.Draining
	})
	if errors.Is(err, errTimeout) {
		return fmt.Errorf("version %s not ready after %s, last seen: %s", r.version, r.timeout, last)
	}
	return err
}

var errTimeout = errors.New("timed out")

// wait polls the state of one backend until done returns true. While the gateway
// can't be reached or doesn't list the backend it keeps trying: a worker that was
// stopped drops off the list until the new one registers.
func (r *rollout) wait(ctx context.Context, target string, done func(backend) bool) error {
	deadline := time.Now().Add(r.timeout)
	for time.Now().Before(deadline) {
		all, err := r.backends(ctx)
		if err != nil && ctx.Err() == nil {
			log.Print(err)
		}
		for _, b := range all {
			if b.URL == target && done(b) {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.poll):
		}
	}
	return errTimeout
}

func (r *rollout) backends(ctx context.Context) ([]backend, error) {
	var all []backend
	err := r.call(ctx, http.MethodGet, "backends", nil, &all)
	return all, err
}

// post sends the backend's URL to a path of the admin port.
func (r *rollout) post(ctx context.Context, path, target string) error {
	body, _ := json.Marshal(map[string]string{"url": target})
	return r.call(ctx, http.MethodPost, path, body, nil)
}

var errNotFound = errors.New("not found")

// call sends a request to the admin port and decodes the answer into out, if not nil.
func (r *rollout) call(ctx context.Context, method, path string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, r.admin.JoinPath(path).String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		if resp.StatusCode == http.StatusNotFound {
			return fmt.Errorf("/%s: %w: %s", path, errNotFound, strings.TrimSpace(string(msg)))
		}
		return fmt.Errorf("gateway answered %s to /%s: %s", resp.Status, path, strings.TrimSpace(string(msg)))
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// command returns a replace function that runs args, with the worker to replace and
// the version to start in the environment.
func command(args []string, model, version string) func(context.Context, string) error {
	return func(ctx context.Context, target string) error {
		cmd := exec.CommandContext(ctx, args[0], args[1:]...)
		cmd.Env = append(os.Environ(), "BACKEND_URL="+target, "MODEL="+model, "MODEL_VERSION="+version)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("replacing the worker: %w", err)
		}
		return nil
	}
}

func main() {
	admin := flag.String("admin", "http://localhost:8090", "the gateway's admin URL")
	model := flag.String("model", "", "model whose workers to upgrade, as they report it with -model")
	to := flag.String("to", "", "version to upgrade to, as the new workers report it with -model-version")
	timeout := flag.Duration("timeout", time.Minute, "how long a worker may take to finish its requests, and the new one to be ready")
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "usage: rollout [flags] -model NAME -to VERSION -- command [args]\n\n"+
			"The command replaces the worker at $BACKEND_URL with one serving $MODEL $MODEL_VERSION\n"+
			"at the same URL, and returns.")
		flag.PrintDefaults()
	}
	flag.Parse()
	u, err := url.Parse(*admin)
	if err != nil || u.Scheme == "" || u.Host == "" {
		log.Fatalf("invalid -admin %q: want a URL like http://localhost:8090", *admin)
	}
	if *model == "" || *to == "" || flag.NArg() == 0 || *timeout <= 0 {
		flag.Usage()
		os.Exit(2)
	}

	r := &rollout{
		admin:   u,
		client:  &http.Client{Timeout: 5 * time.Second},
		model:   *model,
		version: *to,
		replace: command(flag.Args(), *model, *to),
		timeout: *timeout,
		poll:    200 * time.Millisecond,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := r.run(ctx); err != nil {
		log.Fatalf("rollout stopped: %v", err)
	}
	log.Print("rollout done")
}
