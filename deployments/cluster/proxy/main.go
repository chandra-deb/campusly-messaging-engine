// Command f32proxy is the F3.2 split-role ingress proxy.
//
// It exposes exactly two upstream routes:
//
//	GET /v1/ws (and other methods, so the edge can answer 405) -> WebSocket edge
//	/v1/*                                                     -> HTTP API
//
// Every other path is answered by the proxy itself and never reaches an
// upstream. Operational surfaces (/healthz, /readyz, /metrics) are therefore
// not reachable through the public/provider listener. The proxy's own
// readiness listener is a separate, explicitly configured address.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	defaultAdminAddr       = "127.0.0.1:8094"
	defaultShutdownTimeout = 10 * time.Second
	maxHeaderBytes         = 16 * 1024
	proxyBucketCount       = 13
)

// proxyLatencyBounds mirrors the engine-wide histogram bounds. This command is
// a standalone module, so the table is duplicated instead of imported.
var (
	proxyLatencyBounds = [proxyBucketCount]int64{
		500_000, 1_000_000, 2_000_000, 5_000_000, 10_000_000, 20_000_000,
		50_000_000, 100_000_000, 250_000_000, 500_000_000, 1_000_000_000,
		2_500_000_000, 5_000_000_000,
	}
	proxyLatencyLabels = [proxyBucketCount]string{
		"0.0005", "0.001", "0.002", "0.005", "0.01", "0.02", "0.05",
		"0.1", "0.25", "0.5", "1", "2.5", "5",
	}
	proxyStatusNames = [4]string{"1xx", "2xx", "4xx", "5xx"}
)

type proxyHistogram struct {
	buckets  [proxyBucketCount]atomic.Uint64
	count    atomic.Uint64
	sumNanos atomic.Uint64
}

func (h *proxyHistogram) observe(d time.Duration) {
	nanos := int64(d)
	if nanos < 0 {
		nanos = 0
	}
	h.count.Add(1)
	h.sumNanos.Add(uint64(nanos))
	for i := range proxyLatencyBounds {
		if nanos <= proxyLatencyBounds[i] {
			h.buckets[i].Add(1)
			return
		}
	}
}

// proxyStatusClass maps every response code onto the four closed classes.
// Redirects share the 2xx class because the proxy never emits them itself.
func proxyStatusClass(code int) int {
	switch {
	case code >= 100 && code < 200:
		return 0
	case code < 400:
		return 1
	case code < 500:
		return 2
	default:
		return 3
	}
}

type proxyMetrics struct {
	requests       [3][4]atomic.Uint64
	upstreamErrors [3]atomic.Uint64
	wsUpgrades     atomic.Uint64
	wsActive       atomic.Uint64
	apiLatency     proxyHistogram
}

type config struct {
	listenAddr      string
	adminAddr       string
	apiUpstream     *url.URL
	edgeUpstream    *url.URL
	logRequests     bool
	shutdownTimeout time.Duration
}

type routeKind int

const (
	routeRejected routeKind = iota
	routeAPI
	routeEdge
)

func (r routeKind) String() string {
	switch r {
	case routeAPI:
		return "api"
	case routeEdge:
		return "edge"
	default:
		return "rejected"
	}
}

func parseConfig(getenv func(string) string) (config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	cfg := config{
		logRequests:     true,
		shutdownTimeout: defaultShutdownTimeout,
	}

	cfg.listenAddr = strings.TrimSpace(getenv("PROXY_LISTEN_ADDR"))
	if err := validateBindAddr(cfg.listenAddr, true); err != nil {
		return config{}, errors.New("invalid PROXY_LISTEN_ADDR")
	}

	cfg.adminAddr = strings.TrimSpace(getenv("PROXY_ADMIN_ADDR"))
	if cfg.adminAddr == "" {
		cfg.adminAddr = defaultAdminAddr
	}
	if err := validateBindAddr(cfg.adminAddr, false); err != nil {
		return config{}, errors.New("invalid PROXY_ADMIN_ADDR")
	}

	api, err := parseUpstream(getenv("API_UPSTREAM"), "API_UPSTREAM")
	if err != nil {
		return config{}, err
	}
	cfg.apiUpstream = api

	edge, err := parseUpstream(getenv("EDGE_UPSTREAM"), "EDGE_UPSTREAM")
	if err != nil {
		return config{}, err
	}
	cfg.edgeUpstream = edge

	if raw := strings.TrimSpace(getenv("PROXY_LOG_REQUESTS")); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return config{}, errors.New("invalid PROXY_LOG_REQUESTS")
		}
		cfg.logRequests = v
	}
	if raw := strings.TrimSpace(getenv("PROXY_SHUTDOWN_TIMEOUT")); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < time.Second || d > 60*time.Second {
			return config{}, errors.New("invalid PROXY_SHUTDOWN_TIMEOUT")
		}
		cfg.shutdownTimeout = d
	}
	return cfg, nil
}

func validateBindAddr(addr string, allowWildcard bool) error {
	if addr == "" {
		return errors.New("empty address")
	}
	host, portText, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return errors.New("invalid port")
	}
	if host == "" {
		if allowWildcard {
			return nil
		}
		return errors.New("empty host")
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return errors.New("host must be an IP literal")
	}
	ip = ip.Unmap()
	if ip.IsUnspecified() {
		if allowWildcard {
			return nil
		}
		return errors.New("wildcard address is not allowed here")
	}
	if !isPrivateOrLoopback(ip) {
		return errors.New("address must be loopback or private")
	}
	return nil
}

func parseUpstream(raw, name string) (*url.URL, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, fmt.Errorf("invalid %s", name)
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid %s", name)
	}
	if u.Scheme != "http" || u.Host == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" {
		return nil, fmt.Errorf("invalid %s", name)
	}
	host, portText, err := net.SplitHostPort(u.Host)
	if err != nil {
		return nil, fmt.Errorf("invalid %s", name)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("invalid %s", name)
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return nil, fmt.Errorf("invalid %s", name)
	}
	ip = ip.Unmap()
	if !isPrivateOrLoopback(ip) {
		return nil, fmt.Errorf("invalid %s", name)
	}
	return &url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(ip.String(), strconv.Itoa(port)),
	}, nil
}

func isPrivateOrLoopback(ip netip.Addr) bool {
	ip = ip.Unmap()
	if ip.Is4() {
		for _, prefix := range []netip.Prefix{
			netip.MustParsePrefix("10.0.0.0/8"),
			netip.MustParsePrefix("100.64.0.0/10"),
			netip.MustParsePrefix("127.0.0.0/8"),
			netip.MustParsePrefix("172.16.0.0/12"),
			netip.MustParsePrefix("192.168.0.0/16"),
		} {
			if prefix.Contains(ip) {
				return true
			}
		}
		return false
	}
	for _, prefix := range []netip.Prefix{
		netip.MustParsePrefix("::1/128"),
		netip.MustParsePrefix("fc00::/7"),
		netip.MustParsePrefix("fe80::/10"),
	} {
		if prefix.Contains(ip) {
			return true
		}
	}
	return false
}

// classify is deliberately strict: only an exact /v1/ws or a clean /v1/
// prefix is routed. Encoded paths, dot segments, duplicate slashes, absolute
// request targets and CONNECT are rejected before any upstream sees them.
func classify(r *http.Request) routeKind {
	if r == nil || r.URL == nil || r.Method == http.MethodConnect {
		return routeRejected
	}
	if r.URL.IsAbs() || r.URL.Host != "" || r.URL.Opaque != "" || r.URL.RawPath != "" {
		return routeRejected
	}
	p := r.URL.Path
	if p == "" || p[0] != '/' || strings.ContainsAny(p, "\\\x00") {
		return routeRejected
	}
	if p == "/v1/ws" {
		return routeEdge
	}
	if !strings.HasPrefix(p, "/v1/") {
		return routeRejected
	}
	if path.Clean(p) != p {
		return routeRejected
	}
	return routeAPI
}

type proxy struct {
	cfg       config
	api       *httputil.ReverseProxy
	edge      *httputil.ReverseProxy
	transport *http.Transport
	ready     atomic.Bool
	metrics   proxyMetrics
}

func newProxy(cfg config) *proxy {
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     false,
		MaxIdleConns:          512,
		MaxIdleConnsPerHost:   512,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 20 * time.Second,
		ExpectContinueTimeout: time.Second,
		DisableCompression:    true,
	}
	p := &proxy{cfg: cfg, transport: transport}
	makeReverseProxy := func(kind routeKind, target *url.URL) *httputil.ReverseProxy {
		return &httputil.ReverseProxy{
			Rewrite: func(pr *httputil.ProxyRequest) {
				pr.SetURL(target)
				pr.SetXForwarded()
				pr.Out.Host = pr.In.Host
			},
			Transport: transport,
			ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
				p.metrics.upstreamErrors[int(kind)].Add(1)
				slog.Warn("proxy upstream failed", "route", kind.String(), "category", "upstream_error")
				writeJSON(w, http.StatusBadGateway, map[string]string{"error": "service_unavailable"})
			},
		}
	}
	p.api = makeReverseProxy(routeAPI, cfg.apiUpstream)
	p.edge = makeReverseProxy(routeEdge, cfg.edgeUpstream)
	return p
}

func (p *proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	sw := &statusWriter{ResponseWriter: w, proxy: p}
	start := time.Now()
	kind := classify(r)
	switch kind {
	case routeAPI:
		p.api.ServeHTTP(sw, r)
	case routeEdge:
		// The public server carries per-request read/write deadlines so a slow
		// HTTP client cannot pin a proxy slot. A WebSocket tunnel outlives those
		// deadlines, so clear them before the upgrade; the edge owns per-frame
		// and drain deadlines from here on.
		controller := http.NewResponseController(sw)
		_ = controller.SetReadDeadline(time.Time{})
		_ = controller.SetWriteDeadline(time.Time{})
		p.edge.ServeHTTP(sw, r)
	default:
		writeJSON(sw, http.StatusNotFound, map[string]string{"error": "not_found"})
	}
	status := sw.status
	if status == 0 {
		status = http.StatusOK
	}
	p.metrics.requests[int(kind)][proxyStatusClass(status)].Add(1)
	if kind == routeAPI {
		p.metrics.apiLatency.observe(time.Since(start))
	}
	if p.cfg.logRequests {
		// Never log the path, query or headers: they can carry resource IDs or
		// credentials. The route category and outcome are enough for operations.
		slog.Info("proxy request",
			"route", kind.String(),
			"method", r.Method,
			"status", status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	}
}

type statusWriter struct {
	http.ResponseWriter
	proxy  *proxy
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hijacker, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("hijacking not supported")
	}
	conn, rw, err := hijacker.Hijack()
	if err != nil {
		return nil, nil, err
	}
	if w.status == 0 {
		w.status = http.StatusSwitchingProtocols
	}
	w.proxy.metrics.wsUpgrades.Add(1)
	w.proxy.metrics.wsActive.Add(1)
	return &trackedConn{Conn: conn, onClose: func() { w.proxy.metrics.wsActive.Add(^uint64(0)) }}, rw, nil
}

// trackedConn reports the end of one hijacked WebSocket tunnel exactly once,
// including abrupt disconnects and reverse-proxy aborts.
type trackedConn struct {
	net.Conn
	once    sync.Once
	onClose func()
}

func (c *trackedConn) Close() error {
	c.once.Do(c.onClose)
	return c.Conn.Close()
}

func (w *statusWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// writeMetrics exposes only closed label sets: route categories, status
// classes and the shared histogram bounds. Paths, queries and headers never
// reach this output.
func (p *proxy) writeMetrics(out io.Writer) {
	fmt.Fprint(out, "# HELP messaging_proxy_requests_total Total public proxy requests by route and response class.\n"+
		"# TYPE messaging_proxy_requests_total counter\n")
	for kind := routeRejected; kind <= routeEdge; kind++ {
		for class := range proxyStatusNames {
			fmt.Fprintf(out, "messaging_proxy_requests_total{route=%q,status=%q} %d\n",
				kind.String(), proxyStatusNames[class], p.metrics.requests[int(kind)][class].Load())
		}
	}
	fmt.Fprint(out, "# HELP messaging_proxy_upstream_errors_total Upstream transport failures by route.\n"+
		"# TYPE messaging_proxy_upstream_errors_total counter\n")
	for _, route := range []struct {
		name  string
		index int
	}{{"api", int(routeAPI)}, {"edge", int(routeEdge)}} {
		fmt.Fprintf(out, "messaging_proxy_upstream_errors_total{route=%q} %d\n",
			route.name, p.metrics.upstreamErrors[route.index].Load())
	}
	fmt.Fprint(out, "# HELP messaging_proxy_ws_upgrades_total WebSocket tunnels upgraded by the proxy.\n"+
		"# TYPE messaging_proxy_ws_upgrades_total counter\n")
	fmt.Fprintf(out, "messaging_proxy_ws_upgrades_total %d\n", p.metrics.wsUpgrades.Load())
	fmt.Fprint(out, "# HELP messaging_proxy_ws_active Currently open hijacked WebSocket tunnels.\n"+
		"# TYPE messaging_proxy_ws_active gauge\n")
	fmt.Fprintf(out, "messaging_proxy_ws_active %d\n", p.metrics.wsActive.Load())

	fmt.Fprint(out, "# HELP messaging_proxy_request_duration_seconds Proxy API request durations in seconds.\n"+
		"# TYPE messaging_proxy_request_duration_seconds histogram\n")
	var cumulative uint64
	for i := range proxyLatencyLabels {
		cumulative += p.metrics.apiLatency.buckets[i].Load()
		fmt.Fprintf(out, "messaging_proxy_request_duration_seconds_bucket{route=\"api\",le=%q} %d\n",
			proxyLatencyLabels[i], cumulative)
	}
	count := p.metrics.apiLatency.count.Load()
	fmt.Fprintf(out, "messaging_proxy_request_duration_seconds_bucket{route=\"api\",le=\"+Inf\"} %d\n", count)
	fmt.Fprintf(out, "messaging_proxy_request_duration_seconds_sum{route=\"api\"} %s\n",
		strconv.FormatFloat(float64(p.metrics.apiLatency.sumNanos.Load())/1e9, 'f', -1, 64))
	fmt.Fprintf(out, "messaging_proxy_request_duration_seconds_count{route=\"api\"} %d\n", count)
}

func (p *proxy) adminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "alive"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !p.ready.Load() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "draining"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		w.Header().Set("Cache-Control", "no-store")
		p.writeMetrics(w)
	})
	return mux
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	cfg, err := parseConfig(os.Getenv)
	if err != nil {
		slog.Error("proxy stopped", "reason", err.Error(), "category", "config_error")
		os.Exit(2)
	}

	p := newProxy(cfg)
	publicListener, err := net.Listen("tcp", cfg.listenAddr)
	if err != nil {
		slog.Error("proxy stopped", "reason", "public listen failed", "category", "listen_error")
		os.Exit(1)
	}
	adminListener, err := net.Listen("tcp", cfg.adminAddr)
	if err != nil {
		_ = publicListener.Close()
		slog.Error("proxy stopped", "reason", "admin listen failed", "category", "listen_error")
		os.Exit(1)
	}
	p.ready.Store(true)

	publicServer := &http.Server{
		Handler:           p,
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       90 * time.Second,
		MaxHeaderBytes:    maxHeaderBytes,
	}
	adminServer := &http.Server{
		Handler:           p.adminHandler(),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		MaxHeaderBytes:    4096,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 2)
	go func() { errCh <- publicServer.Serve(publicListener) }()
	go func() { errCh <- adminServer.Serve(adminListener) }()
	slog.Info("proxy listening", "address", cfg.listenAddr, "admin_address", cfg.adminAddr)

	var runErr error
	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = err
		}
	}

	// Flip readiness first so an orchestrator stops routing new work, then
	// drain normal HTTP requests. Close after the drain because Shutdown does
	// not track hijacked WebSocket tunnels.
	p.ready.Store(false)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
	shutdownErr := publicServer.Shutdown(shutdownCtx)
	cancel()
	_ = publicServer.Close()

	adminCtx, adminCancel := context.WithTimeout(context.Background(), 2*time.Second)
	adminErr := adminServer.Shutdown(adminCtx)
	if adminErr != nil {
		_ = adminServer.Close()
	}
	adminCancel()
	p.transport.CloseIdleConnections()

	switch {
	case runErr != nil:
		slog.Error("proxy stopped", "reason", "server failed", "category", "server_error")
		os.Exit(1)
	case shutdownErr != nil:
		slog.Error("proxy stopped", "reason", "public shutdown failed", "category", "shutdown_error")
		os.Exit(1)
	case adminErr != nil:
		slog.Error("proxy stopped", "reason", "admin shutdown failed", "category", "shutdown_error")
		os.Exit(1)
	}
}
