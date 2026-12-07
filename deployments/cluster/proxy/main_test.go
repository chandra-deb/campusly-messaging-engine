package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse %q: %v", raw, err)
	}
	return u
}

func testConfig(t *testing.T, api, edge string) config {
	t.Helper()
	return config{
		listenAddr:      "127.0.0.1:0",
		adminAddr:       "127.0.0.1:0",
		apiUpstream:     mustURL(t, api),
		edgeUpstream:    mustURL(t, edge),
		logRequests:     false,
		shutdownTimeout: time.Second,
	}
}

func envLookup(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

func TestParseConfig(t *testing.T) {
	valid := map[string]string{
		"PROXY_LISTEN_ADDR": "127.0.0.10:8080",
		"PROXY_ADMIN_ADDR":  "127.0.0.1:8094",
		"API_UPSTREAM":      "127.0.0.10:8090",
		"EDGE_UPSTREAM":     "http://127.0.0.11:8092",
	}
	cfg, err := parseConfig(envLookup(valid))
	if err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	if cfg.listenAddr != "127.0.0.10:8080" || cfg.adminAddr != "127.0.0.1:8094" {
		t.Fatalf("unexpected addresses: %+v", cfg)
	}
	if cfg.apiUpstream.String() != "http://127.0.0.10:8090" {
		t.Fatalf("api upstream = %s", cfg.apiUpstream)
	}

	tests := []struct {
		name   string
		mutate func(map[string]string)
	}{
		{"missing listen", func(m map[string]string) { delete(m, "PROXY_LISTEN_ADDR") }},
		{"public listen", func(m map[string]string) { m["PROXY_LISTEN_ADDR"] = "8.8.8.8:8080" }},
		{"bad admin port", func(m map[string]string) { m["PROXY_ADMIN_ADDR"] = "127.0.0.1:70000" }},
		{"wildcard admin", func(m map[string]string) { m["PROXY_ADMIN_ADDR"] = "0.0.0.0:8094" }},
		{"public admin", func(m map[string]string) { m["PROXY_ADMIN_ADDR"] = "192.0.2.10:8094" }},
		{"hostname upstream", func(m map[string]string) { m["API_UPSTREAM"] = "api.internal:8090" }},
		{"upstream path", func(m map[string]string) { m["API_UPSTREAM"] = "http://127.0.0.10:8090/v1" }},
		{"upstream userinfo", func(m map[string]string) { m["API_UPSTREAM"] = "http://user:pass@127.0.0.10:8090" }},
		{"https upstream", func(m map[string]string) { m["EDGE_UPSTREAM"] = "https://127.0.0.11:8092" }},
		{"bad port", func(m map[string]string) { m["EDGE_UPSTREAM"] = "127.0.0.11:70000" }},
		{"bad bool", func(m map[string]string) { m["PROXY_LOG_REQUESTS"] = "sometimes" }},
		{"bad shutdown", func(m map[string]string) { m["PROXY_SHUTDOWN_TIMEOUT"] = "0s" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			values := make(map[string]string, len(valid))
			for k, v := range valid {
				values[k] = v
			}
			test.mutate(values)
			if _, err := parseConfig(envLookup(values)); err == nil {
				t.Fatal("invalid config accepted")
			}
		})
	}
}

func TestClassify(t *testing.T) {
	tests := []struct {
		name   string
		method string
		target string
		want   routeKind
		raw    string
	}{
		{"websocket route", http.MethodGet, "/v1/ws", routeEdge, ""},
		{"websocket query reaches edge", http.MethodGet, "/v1/ws?x=1", routeEdge, ""},
		{"websocket post reaches edge", http.MethodPost, "/v1/ws", routeEdge, ""},
		{"api root", http.MethodGet, "/v1/conversations", routeAPI, ""},
		{"api history", http.MethodGet, "/v1/conversations/abc/messages", routeAPI, ""},
		{"api post", http.MethodPost, "/v1/conversations/abc/messages", routeAPI, ""},
		{"healthz rejected", http.MethodGet, "/healthz", routeRejected, ""},
		{"readyz rejected", http.MethodGet, "/readyz", routeRejected, ""},
		{"metrics rejected", http.MethodGet, "/metrics", routeRejected, ""},
		{"root rejected", http.MethodGet, "/", routeRejected, ""},
		{"v1 slash rejected", http.MethodGet, "/v1/", routeRejected, ""},
		{"double slash rejected", http.MethodGet, "//v1/ws", routeRejected, ""},
		{"dot segment rejected", http.MethodGet, "/v1/../healthz", routeRejected, ""},
		{"nested dot segment rejected", http.MethodGet, "/v1/conversations/../healthz", routeRejected, ""},
		{"trailing slash rejected", http.MethodGet, "/v1/conversations/", routeRejected, ""},
		{"connect rejected", http.MethodConnect, "/v1/ws", routeRejected, ""},
		{"encoded path rejected", http.MethodGet, "/v1/ws", routeRejected, "/v1/%77s"},
		{"backslash rejected", http.MethodGet, `/v1\ws`, routeRejected, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(test.method, test.target, nil)
			if test.raw != "" {
				req.URL.RawPath = test.raw
			}
			if got := classify(req); got != test.want {
				t.Fatalf("classify(%s %s) = %s, want %s", test.method, test.target, got, test.want)
			}
		})
	}

	absolute := httptest.NewRequest(http.MethodGet, "http://example.test/v1/ws", nil)
	if got := classify(absolute); got != routeRejected {
		t.Fatalf("absolute target classified as %s", got)
	}
}

func TestAPIProxyPreservesQueryAndRejectsOps(t *testing.T) {
	var apiHits, edgeHits atomic.Int64
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"method": r.Method,
			"path":   r.URL.Path,
			"query":  r.URL.RawQuery,
			"xff":    r.Header.Get("X-Forwarded-For"),
			"xfp":    r.Header.Get("X-Forwarded-Proto"),
		})
	}))
	defer api.Close()
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		edgeHits.Add(1)
		t.Errorf("edge upstream received %s", r.URL.Path)
	}))
	defer edge.Close()

	front := httptest.NewServer(newProxy(testConfig(t, api.URL, edge.URL)))
	defer front.Close()

	resp, err := http.Get(front.URL + "/v1/conversations/abc/messages?after=7&limit=1")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var got map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got["path"] != "/v1/conversations/abc/messages" || got["query"] != "after=7&limit=1" || got["method"] != http.MethodGet {
		t.Fatalf("upstream saw %+v", got)
	}
	if got["xff"] == "" || got["xfp"] != "http" {
		t.Fatalf("forwarded headers missing: %+v", got)
	}

	hits := apiHits.Load()
	status, body := rawRequest(t, strings.TrimPrefix(front.URL, "http://"), http.MethodGet, "/healthz", nil)
	if status != http.StatusNotFound || !strings.Contains(body, "not_found") {
		t.Fatalf("ops path: status=%d body=%q", status, body)
	}
	if apiHits.Load() != hits || edgeHits.Load() != 0 {
		t.Fatalf("ops path reached an upstream: api=%d edge=%d", apiHits.Load(), edgeHits.Load())
	}

	for _, target := range []string{"/metrics", "/readyz", "/v1/../healthz", "//v1/ws", "/v1/%77s"} {
		status, _ = rawRequest(t, strings.TrimPrefix(front.URL, "http://"), http.MethodGet, target, nil)
		if status != http.StatusNotFound {
			t.Fatalf("%s status = %d, want 404", target, status)
		}
	}
	if apiHits.Load() != hits || edgeHits.Load() != 0 {
		t.Fatalf("rejected path reached an upstream: api=%d edge=%d", apiHits.Load(), edgeHits.Load())
	}
}

func TestEdgeRouteAndWebSocketTunnel(t *testing.T) {
	upstream, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer upstream.Close()
	upstreamErr := make(chan error, 1)
	go func() {
		conn, err := upstream.Accept()
		if err != nil {
			upstreamErr <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		br := bufio.NewReader(conn)
		tp := textproto.NewReader(br)
		line, err := tp.ReadLine()
		if err != nil {
			upstreamErr <- err
			return
		}
		if !strings.Contains(line, "GET /v1/ws") {
			upstreamErr <- fmt.Errorf("upstream request line = %q", line)
			return
		}
		for {
			header, err := tp.ReadLine()
			if err != nil {
				upstreamErr <- err
				return
			}
			if header == "" {
				break
			}
		}
		if _, err := io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"); err != nil {
			upstreamErr <- err
			return
		}
		payload := make([]byte, 4)
		if _, err := io.ReadFull(br, payload); err != nil {
			upstreamErr <- err
			return
		}
		if _, err := conn.Write(payload); err != nil {
			upstreamErr <- err
			return
		}
		upstreamErr <- nil
	}()

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("api upstream received %s", r.URL.Path)
	}))
	defer api.Close()
	front := httptest.NewServer(newProxy(testConfig(t, api.URL, "http://"+upstream.Addr().String())))
	defer front.Close()

	conn, err := net.Dial("tcp", strings.TrimPrefix(front.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	_, err = io.WriteString(conn, "GET /v1/ws HTTP/1.1\r\nHost: proxy.test\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	tp := textproto.NewReader(br)
	statusLine, err := tp.ReadLine()
	if err != nil {
		t.Fatal(err)
	}
	if statusLine != "HTTP/1.1 101 Switching Protocols" {
		t.Fatalf("status line = %q", statusLine)
	}
	for {
		header, err := tp.ReadLine()
		if err != nil {
			t.Fatal(err)
		}
		if header == "" {
			break
		}
	}
	if _, err := io.WriteString(conn, "ping"); err != nil {
		t.Fatal(err)
	}
	echo := make([]byte, 4)
	if _, err := io.ReadFull(br, echo); err != nil {
		t.Fatal(err)
	}
	if string(echo) != "ping" {
		t.Fatalf("echo = %q", echo)
	}
	if err := <-upstreamErr; err != nil {
		t.Fatal(err)
	}
}

func TestWebSocketTunnelOutlivesServerDeadlines(t *testing.T) {
	upstream, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer upstream.Close()
	upstreamErr := make(chan error, 1)
	go func() {
		conn, err := upstream.Accept()
		if err != nil {
			upstreamErr <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		br := bufio.NewReader(conn)
		tp := textproto.NewReader(br)
		if _, err := tp.ReadLine(); err != nil {
			upstreamErr <- err
			return
		}
		for {
			header, err := tp.ReadLine()
			if err != nil {
				upstreamErr <- err
				return
			}
			if header == "" {
				break
			}
		}
		if _, err := io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"); err != nil {
			upstreamErr <- err
			return
		}
		payload := make([]byte, 4)
		if _, err := io.ReadFull(br, payload); err != nil {
			upstreamErr <- err
			return
		}
		if _, err := conn.Write(payload); err != nil {
			upstreamErr <- err
			return
		}
		upstreamErr <- nil
	}()

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer api.Close()
	handler := newProxy(testConfig(t, api.URL, "http://"+upstream.Addr().String()))
	server := &http.Server{
		Handler:      handler,
		ReadTimeout:  100 * time.Millisecond,
		WriteTimeout: 100 * time.Millisecond,
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	defer server.Close()

	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	_, err = io.WriteString(conn, "GET /v1/ws HTTP/1.1\r\nHost: proxy.test\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	tp := textproto.NewReader(br)
	statusLine, err := tp.ReadLine()
	if err != nil {
		t.Fatal(err)
	}
	if statusLine != "HTTP/1.1 101 Switching Protocols" {
		t.Fatalf("status line = %q", statusLine)
	}
	for {
		header, err := tp.ReadLine()
		if err != nil {
			t.Fatal(err)
		}
		if header == "" {
			break
		}
	}
	// The public server has 100 ms deadlines. Clearing them for the exact
	// WebSocket route must keep the tunnel alive well past that bound.
	time.Sleep(300 * time.Millisecond)
	if _, err := io.WriteString(conn, "ping"); err != nil {
		t.Fatal(err)
	}
	echo := make([]byte, 4)
	if _, err := io.ReadFull(br, echo); err != nil {
		t.Fatal(err)
	}
	if string(echo) != "ping" {
		t.Fatalf("echo = %q", echo)
	}
	if err := <-upstreamErr; err != nil {
		t.Fatal(err)
	}
}

func TestAdminIsolationAndReadiness(t *testing.T) {
	p := newProxy(testConfig(t, "http://127.0.0.1:1", "http://127.0.0.1:2"))
	p.ready.Store(true)

	rec := httptest.NewRecorder()
	p.adminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("admin readyz = %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("public readyz = %d, want 404", rec.Code)
	}

	p.ready.Store(false)
	rec = httptest.NewRecorder()
	p.adminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("draining readyz = %d, want 503", rec.Code)
	}
}

func adminMetrics(t *testing.T, p *proxy) string {
	t.Helper()
	rec := httptest.NewRecorder()
	p.adminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "text/plain; version=0.0.4" {
		t.Fatalf("admin metrics: %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	return rec.Body.String()
}

func metricValue(t *testing.T, body, series string) string {
	t.Helper()
	for line := range strings.SplitSeq(body, "\n") {
		if rest, ok := strings.CutPrefix(line, series+" "); ok {
			return rest
		}
	}
	t.Fatalf("missing series %q in:\n%s", series, body)
	return ""
}

func waitForProxy(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestAdminMetricsAndPublicIsolation(t *testing.T) {
	p := newProxy(testConfig(t, "http://127.0.0.1:1", "http://127.0.0.1:2"))
	body := adminMetrics(t, p)
	for _, want := range []string{
		"# HELP messaging_proxy_requests_total ",
		"# TYPE messaging_proxy_requests_total counter",
		`messaging_proxy_requests_total{route="api",status="2xx"} 0`,
		`messaging_proxy_requests_total{route="api",status="1xx"} 0`,
		`messaging_proxy_requests_total{route="edge",status="1xx"} 0`,
		`messaging_proxy_requests_total{route="rejected",status="4xx"} 0`,
		`messaging_proxy_requests_total{route="rejected",status="5xx"} 0`,
		`messaging_proxy_upstream_errors_total{route="api"} 0`,
		`messaging_proxy_upstream_errors_total{route="edge"} 0`,
		"messaging_proxy_ws_upgrades_total 0",
		"messaging_proxy_ws_active 0",
		"# TYPE messaging_proxy_request_duration_seconds histogram",
		`messaging_proxy_request_duration_seconds_bucket{route="api",le="0.0005"} 0`,
		`messaging_proxy_request_duration_seconds_bucket{route="api",le="+Inf"} 0`,
		`messaging_proxy_request_duration_seconds_sum{route="api"} 0`,
		`messaging_proxy_request_duration_seconds_count{route="api"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("admin metrics missing %q:\n%s", want, body)
		}
	}

	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("public /metrics = %d, want 404", rec.Code)
	}
	body = adminMetrics(t, p)
	if got := metricValue(t, body, `messaging_proxy_requests_total{route="rejected",status="4xx"}`); got != "1" {
		t.Fatalf("rejected requests = %s, want 1", got)
	}
}

func TestProxyUpstreamErrorsAndAPILatency(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := dead.URL
	dead.Close()
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("edge upstream received %s", r.URL.Path)
	}))
	defer edge.Close()
	p := newProxy(testConfig(t, deadURL, edge.URL))
	front := httptest.NewServer(p)
	defer front.Close()

	resp, err := http.Get(front.URL + "/v1/conversations")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("dead upstream status = %d, want 502", resp.StatusCode)
	}
	body := adminMetrics(t, p)
	if got := metricValue(t, body, `messaging_proxy_upstream_errors_total{route="api"}`); got != "1" {
		t.Fatalf("api upstream errors = %s, want 1", got)
	}
	if got := metricValue(t, body, `messaging_proxy_upstream_errors_total{route="edge"}`); got != "0" {
		t.Fatalf("edge upstream errors = %s, want 0", got)
	}
	if got := metricValue(t, body, `messaging_proxy_requests_total{route="api",status="5xx"}`); got != "1" {
		t.Fatalf("api 5xx requests = %s, want 1", got)
	}
	if got := metricValue(t, body, `messaging_proxy_request_duration_seconds_count{route="api"}`); got != "1" {
		t.Fatalf("api duration count = %s, want 1", got)
	}
	if got := metricValue(t, body, "messaging_proxy_ws_active"); got != "0" {
		t.Fatalf("ws active = %s, want 0", got)
	}
}

func TestWebSocketActiveGaugeTracksClose(t *testing.T) {
	upstream, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer upstream.Close()
	upstreamErr := make(chan error, 1)
	go func() {
		conn, err := upstream.Accept()
		if err != nil {
			upstreamErr <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		tp := textproto.NewReader(bufio.NewReader(conn))
		if _, err := tp.ReadLine(); err != nil {
			upstreamErr <- err
			return
		}
		for {
			header, err := tp.ReadLine()
			if err != nil {
				upstreamErr <- err
				return
			}
			if header == "" {
				break
			}
		}
		if _, err := io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"); err != nil {
			upstreamErr <- err
			return
		}
		// Hold the tunnel open until the client disconnects.
		_, _ = io.Copy(io.Discard, conn)
		upstreamErr <- nil
	}()

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("api upstream received %s", r.URL.Path)
	}))
	defer api.Close()
	p := newProxy(testConfig(t, api.URL, "http://"+upstream.Addr().String()))
	front := httptest.NewServer(p)
	defer front.Close()

	conn, err := net.Dial("tcp", strings.TrimPrefix(front.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.WriteString(conn, "GET /v1/ws HTTP/1.1\r\nHost: proxy.test\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	tp := textproto.NewReader(bufio.NewReader(conn))
	statusLine, err := tp.ReadLine()
	if err != nil {
		t.Fatal(err)
	}
	if statusLine != "HTTP/1.1 101 Switching Protocols" {
		t.Fatalf("status line = %q", statusLine)
	}
	for {
		header, err := tp.ReadLine()
		if err != nil {
			t.Fatal(err)
		}
		if header == "" {
			break
		}
	}
	body := adminMetrics(t, p)
	if got := metricValue(t, body, "messaging_proxy_ws_active"); got != "1" {
		t.Fatalf("ws active during tunnel = %s, want 1", got)
	}
	if got := metricValue(t, body, "messaging_proxy_ws_upgrades_total"); got != "1" {
		t.Fatalf("ws upgrades = %s, want 1", got)
	}

	_ = conn.Close()
	waitForProxy(t, "ws active gauge to drain", func() bool {
		return metricValue(t, adminMetrics(t, p), "messaging_proxy_ws_active") == "0"
	})
	waitForProxy(t, "edge request accounting", func() bool {
		return metricValue(t, adminMetrics(t, p), `messaging_proxy_requests_total{route="edge",status="1xx"}`) == "1"
	})
	if err := <-upstreamErr; err != nil {
		t.Fatal(err)
	}
}

func TestMetricsDoNotLeakRequestData(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer api.Close()
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("edge upstream received %s", r.URL.Path)
	}))
	defer edge.Close()
	p := newProxy(testConfig(t, api.URL, edge.URL))
	front := httptest.NewServer(p)
	defer front.Close()

	const (
		secretID    = "aaaaaaaa-1111-2222-3333-444444444444"
		secretToken = "secret-bearer-token-value"
	)
	req, err := http.NewRequest(http.MethodGet, front.URL+"/v1/conversations/"+secretID+"/messages?cursor="+secretToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+secretToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("api status = %d", resp.StatusCode)
	}

	body := adminMetrics(t, p)
	for _, secret := range []string{secretID, secretToken, "/v1/", "Authorization", "Bearer"} {
		if strings.Contains(body, secret) {
			t.Fatalf("metrics leaked %q:\n%s", secret, body)
		}
	}
}

func rawRequest(t *testing.T, addr, method, target string, headers map[string]string) (int, string) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := fmt.Fprintf(conn, "%s %s HTTP/1.1\r\nHost: proxy.test\r\nConnection: close\r\n", method, target); err != nil {
		t.Fatal(err)
	}
	for key, value := range headers {
		if _, err := fmt.Fprintf(conn, "%s: %s\r\n", key, value); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := io.WriteString(conn, "\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}
