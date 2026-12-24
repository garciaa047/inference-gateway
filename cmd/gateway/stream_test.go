package main

import (
	"bufio"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// A streamed completion has to reach the client token by token, also with
// retries on, which look at each response before passing it along.
func TestStreamedCompletionIsNotBuffered(t *testing.T) {
	next := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/completions" {
			t.Errorf("backend saw path %q", r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for i := 0; i < 3; i++ {
			fmt.Fprintf(w, "data: token%d\n\n", i)
			http.NewResponseController(w).Flush()
			select {
			case <-next: // the client has read this token
			case <-r.Context().Done():
				return
			}
		}
	}))
	defer backend.Close()

	u, _ := url.Parse(backend.URL)
	mux, _, err := newMux([]*url.URL{u}, config{
		policy:  "round-robin",
		timeout: 5 * time.Second,
		eject:   ejectConfig{threshold: 5, duration: time.Second},
		retry:   retryConfig{max: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	gw := httptest.NewServer(mux)
	defer gw.Close()

	resp, err := http.Post(gw.URL+"/v1/completions", "application/json", strings.NewReader(`{"prompt":"hi","stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Errorf("content type = %q, want text/event-stream", ct)
	}
	lines := bufio.NewScanner(resp.Body)
	for i := 0; i < 3; i++ {
		want := fmt.Sprintf("data: token%d", i)
		if !lines.Scan() || lines.Text() != want {
			t.Fatalf("line = %q (err %v), want %q", lines.Text(), lines.Err(), want)
		}
		lines.Scan() // blank line after each event
		next <- struct{}{}
	}
}
