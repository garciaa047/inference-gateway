package main

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mustMux(t *testing.T, urls []*url.URL, policy string, timeout time.Duration) *http.ServeMux {
	t.Helper()
	mux, _, err := newMux(urls, config{policy: policy, timeout: timeout})
	if err != nil {
		t.Fatal(err)
	}
	return mux
}

func TestHealthz(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()

	mustMux(t, []*url.URL{{Scheme: "http", Host: "127.0.0.1:1"}}, "round-robin", 0).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if got := rec.Body.String(); got != "ok\n" {
		t.Fatalf("body = %q, want %q", got, "ok\n")
	}
}

func TestProxyForwardsToBackend(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("X-Backend-Path", r.URL.Path)
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, "%s %s", r.Method, body)
	}))
	defer backend.Close()

	u, _ := url.Parse(backend.URL)
	gw := httptest.NewServer(mustMux(t, []*url.URL{u}, "round-robin", 0))
	defer gw.Close()

	resp, err := http.Post(gw.URL+"/v1/embed", "application/json", strings.NewReader(`{"x":1}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusCreated {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusCreated)
	}
	if got := resp.Header.Get("X-Backend-Path"); got != "/v1/embed" {
		t.Errorf("backend saw path %q, want %q", got, "/v1/embed")
	}
	if want := `POST {"x":1}`; string(body) != want {
		t.Errorf("body = %q, want %q", body, want)
	}
}

func TestHealthzNotForwarded(t *testing.T) {
	var hits int
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
	}))
	defer backend.Close()

	u, _ := url.Parse(backend.URL)
	rec := httptest.NewRecorder()
	mustMux(t, []*url.URL{u}, "round-robin", 0).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if rec.Code != http.StatusOK || hits != 0 {
		t.Fatalf("status = %d, backend hits = %d; want 200 and 0", rec.Code, hits)
	}
}

func TestProxyBackendDown(t *testing.T) {
	backend := httptest.NewServer(http.NotFoundHandler())
	u, _ := url.Parse(backend.URL)
	backend.Close()

	rec := httptest.NewRecorder()
	mustMux(t, []*url.URL{u}, "round-robin", 0).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/anything", nil))

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadGateway)
	}
}

func TestRoundRobinSpreadsRequests(t *testing.T) {
	var urls []*url.URL
	for i := 0; i < 3; i++ {
		name := fmt.Sprintf("b%d", i)
		b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, name)
		}))
		defer b.Close()
		u, _ := url.Parse(b.URL)
		urls = append(urls, u)
	}

	gw := httptest.NewServer(mustMux(t, urls, "round-robin", 0))
	defer gw.Close()

	var order []string
	counts := map[string]int{}
	for i := 0; i < 9; i++ {
		resp, err := http.Get(gw.URL + "/embed")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		order = append(order, string(body))
		counts[string(body)]++
	}

	for i := 0; i < 3; i++ {
		if n := counts[fmt.Sprintf("b%d", i)]; n != 3 {
			t.Errorf("backend b%d got %d requests, want 3 (order %v)", i, n, order)
		}
	}
	if got := strings.Join(order[:3], ","); got != "b0,b1,b2" {
		t.Errorf("first round = %s, want b0,b1,b2", got)
	}
}

func TestProxyReusesBackendConnections(t *testing.T) {
	// Each wave holds n requests at the backend at once, so the gateway needs n
	// connections. Later waves should reuse them instead of dialing again.
	const n, waves = 20, 3
	type wave struct {
		arrived sync.WaitGroup
		done    chan struct{}
	}
	var current atomic.Pointer[wave]
	var dials atomic.Int64
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wv := current.Load()
		wv.arrived.Done()
		<-wv.done
	}))
	backend.Config.ConnState = func(c net.Conn, s http.ConnState) {
		if s == http.StateNew {
			dials.Add(1)
		}
	}
	backend.Start()
	defer backend.Close()

	u, _ := url.Parse(backend.URL)
	gw := httptest.NewServer(mustMux(t, []*url.URL{u}, "round-robin", 0))
	defer gw.Close()

	for i := 0; i < waves; i++ {
		wv := &wave{done: make(chan struct{})}
		wv.arrived.Add(n)
		current.Store(wv)

		var wg sync.WaitGroup
		for j := 0; j < n; j++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp, err := http.Get(gw.URL + "/embed")
				if err != nil {
					t.Error(err)
					return
				}
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}()
		}
		wv.arrived.Wait()
		close(wv.done)
		wg.Wait()
		// Give the gateway a moment to put its connections back in the idle pool.
		time.Sleep(50 * time.Millisecond)
	}

	if got := dials.Load(); got != n {
		t.Errorf("gateway opened %d connections to the backend for %d waves of %d, want %d", got, waves, n, n)
	}
}

func TestParseBackends(t *testing.T) {
	tests := []struct {
		in      string
		want    []string
		wantErr bool
	}{
		{in: "http://a:1", want: []string{"http://a:1"}},
		{in: "http://a:1,http://b:2", want: []string{"http://a:1", "http://b:2"}},
		{in: " http://a:1 , http://b:2 ,", want: []string{"http://a:1", "http://b:2"}},
		{in: "", wantErr: true},
		{in: ",,", wantErr: true},
		{in: "localhost:9000", wantErr: true},
		{in: "http://a:1,not a url", wantErr: true},
		{in: "http://a:1,grpc://b:2", want: []string{"http://a:1", "grpc://b:2"}},
		{in: "grpc://a", wantErr: true},
		{in: "ftp://a:1", wantErr: true},
	}
	for _, tt := range tests {
		got, err := parseBackends(tt.in)
		if tt.wantErr {
			if err == nil {
				t.Errorf("parseBackends(%q) = %v, want error", tt.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseBackends(%q) error: %v", tt.in, err)
			continue
		}
		var gotStr []string
		for _, u := range got {
			gotStr = append(gotStr, u.String())
		}
		if strings.Join(gotStr, " ") != strings.Join(tt.want, " ") {
			t.Errorf("parseBackends(%q) = %v, want %v", tt.in, gotStr, tt.want)
		}
	}
}

func TestProxyUpstreamTimeout(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer backend.Close()

	u, _ := url.Parse(backend.URL)
	rec := httptest.NewRecorder()
	start := time.Now()
	mustMux(t, []*url.URL{u}, "round-robin", 50*time.Millisecond).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", nil))

	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusGatewayTimeout)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("request took %v, timeout was not applied", d)
	}
}

func TestProxyFastBackendWithinTimeout(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	}))
	defer backend.Close()

	u, _ := url.Parse(backend.URL)
	rec := httptest.NewRecorder()
	mustMux(t, []*url.URL{u}, "round-robin", time.Second).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/embed", nil))

	if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("got %d %q, want 200 \"ok\"", rec.Code, rec.Body.String())
	}
}

func TestLogRequests(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	h := logRequests(logger, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusTeapot)
	}))

	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/embed", nil))

	line := buf.String()
	for _, want := range []string{"msg=request", "method=POST", "path=/embed", "status=418", "duration_ms="} {
		if !strings.Contains(line, want) {
			t.Errorf("log line %q missing %q", line, want)
		}
	}
}

func TestLogRequestsDefaultStatus(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	h := logRequests(logger, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "hi")
	}))

	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))

	if !strings.Contains(buf.String(), "status=200") {
		t.Errorf("log line %q missing status=200", buf.String())
	}
}

func TestLeastConnAvoidsBusyBackend(t *testing.T) {
	arrived := make(chan struct{})
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-release
		io.WriteString(w, "slow")
	}))
	defer slow.Close()
	fast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "fast")
	}))
	defer fast.Close()

	su, _ := url.Parse(slow.URL)
	fu, _ := url.Parse(fast.URL)
	gw := httptest.NewServer(mustMux(t, []*url.URL{su, fu}, "least-conn", 0))
	defer gw.Close()

	// The first pick starts at backend 0, so this request parks on the slow one.
	done := make(chan error, 1)
	go func() {
		resp, err := http.Get(gw.URL + "/embed")
		if err == nil {
			resp.Body.Close()
		}
		done <- err
	}()
	<-arrived

	for i := 0; i < 4; i++ {
		resp, err := http.Get(gw.URL + "/embed")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if string(body) != "fast" {
			t.Errorf("request %d went to %q while the slow backend was busy", i, body)
		}
	}

	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestUnknownPolicy(t *testing.T) {
	if _, _, err := newMux([]*url.URL{{Scheme: "http", Host: "a:1"}}, config{policy: "random"}); err == nil {
		t.Fatal("newMux with unknown policy: want error")
	}
}
