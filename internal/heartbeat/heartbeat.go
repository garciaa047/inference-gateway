// Package heartbeat registers a worker with the gateway and keeps it
// registered. The gateway drops a worker it has not heard from for a while, so
// a worker that dies leaves the pool without anyone telling the gateway.
package heartbeat

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Worker is what a worker tells the gateway about itself.
type Worker struct {
	URL     string `json:"url"`               // where the gateway reaches it
	Model   string `json:"model,omitempty"`   // name of the model it serves
	Version string `json:"version,omitempty"` // version of that model
}

// Run sends self to the gateway's admin URL now and then every interval until
// ctx ends. A failed heartbeat is logged and tried again at the next tick.
func Run(ctx context.Context, client *http.Client, admin *url.URL, self Worker, interval time.Duration) {
	endpoint := admin.JoinPath("register").String()
	// The ID lets the gateway see that a worker was restarted at the same URL.
	id := make([]byte, 8)
	rand.Read(id)
	body, _ := json.Marshal(struct {
		Worker
		Instance string `json:"instance"`
	}{self, hex.EncodeToString(id)})
	t := time.NewTicker(interval)
	defer t.Stop()
	up := false
	for first := true; ; first = false {
		err := send(ctx, client, endpoint, body)
		if ctx.Err() != nil {
			return
		}
		// Log changes only, so a gateway that is down doesn't fill the log.
		if err == nil && !up {
			log.Printf("registered with %s as %s", endpoint, self.URL)
		}
		if err != nil && (up || first) {
			log.Printf("heartbeat to %s failed, retrying every %s: %v", endpoint, interval, err)
		}
		up = err == nil
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func send(ctx context.Context, client *http.Client, endpoint string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("gateway answered %s: %s", resp.Status, strings.TrimSpace(string(msg)))
	}
	return nil
}

// Start checks the flags a worker was given and, when admin is set, starts
// sending heartbeats in the background. self.URL may be empty; it is then
// derived from the worker's listen address.
//
// The worker calls leave before it exits, to get no more requests. Heartbeats go on
// after that, so the gateway keeps the backend while it finishes the ones it has.
func Start(admin string, self Worker, listenAddr string, interval time.Duration) (leave func(), err error) {
	if admin == "" {
		return func() {}, nil
	}
	u, err := url.Parse(admin)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid gateway admin URL %q: want a URL like http://localhost:8090", admin)
	}
	if interval <= 0 {
		return nil, fmt.Errorf("heartbeat interval must be > 0")
	}
	if self.URL == "" {
		self.URL = SelfURL(listenAddr)
	}
	client := &http.Client{Timeout: time.Second}
	go Run(context.Background(), client, u, self, interval)
	return func() {
		body, _ := json.Marshal(map[string]string{"url": self.URL})
		if err := send(context.Background(), client, u.JoinPath("drain").String(), body); err != nil {
			log.Printf("could not tell the gateway to stop sending requests: %v", err)
		}
	}, nil
}

// SelfURL returns the URL the gateway should use to reach a worker listening on
// addr: addr itself when it names a host, otherwise localhost.
func SelfURL(addr string) string {
	if strings.HasPrefix(addr, ":") {
		return "http://localhost" + addr
	}
	return "http://" + addr
}
