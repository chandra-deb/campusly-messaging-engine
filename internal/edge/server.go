package edge

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"campusly.dev/messaging/internal/broker"
	"campusly.dev/messaging/internal/identity"
	"campusly.dev/messaging/internal/metrics"

	"github.com/gorilla/websocket"
)

type Verifier interface {
	VerifyAt(raw string, now time.Time) (*identity.Claims, error)
}

type MembershipStore interface {
	IsMember(ctx context.Context, app, conversationID, principal string) (bool, error)
}

type Subscription = broker.Subscription

type Subscriber interface {
	// The context bounds subscription establishment through the broker ACK.
	Subscribe(ctx context.Context, channel string) (Subscription, error)
	CheckSubscribe(ctx context.Context, app string) error
}

var _ Subscriber = (*broker.RedisClient)(nil)

const overCapacityLimit = 32

type Server struct {
	// DecodeHint can be set before serving to use the broker's Hint v1 decoder.
	DecodeHint func([]byte) (broker.Hint, error)
	// DBStats, when set before serving, exposes database pool gauges on /metrics.
	DBStats func() sql.DBStats

	cfg      Config
	origins  map[string]struct{}
	verifier Verifier
	store    MembershipStore
	broker   Subscriber
	readyDB  func(context.Context) error
	now      func() time.Time
	logger   *slog.Logger
	upgrader websocket.Upgrader

	mu           sync.Mutex
	sessions     map[*session]struct{}
	pending      int
	total        int
	overCapacity int
	sessionWG    sync.WaitGroup

	draining      atomic.Bool
	drainDeadline time.Time // Published by draining.Store under mu.
	drainDone     chan struct{}
	drainErr      error // Published by closing drainDone.

	readyMu     sync.Mutex
	readyCall   *readiness
	readyCtx    context.Context
	cancelReady context.CancelFunc

	connectionsActive, admissions, admissionFailures, hintsSent atomic.Uint64
	slowConsumerCloses, revocationCloses, revalidations         atomic.Uint64
	subscribeErrors, drainSeconds                               atomic.Uint64
	subscriptionsActive, subscriptionsOpened                    atomic.Uint64
	brokerFrames, hintsEnqueued, hintsDuplicates                atomic.Uint64
	revalidationErrors                                          atomic.Uint64
	revalidationDuration                                        [revalidationKindCount]metrics.Histogram
	hintWriteDuration                                           metrics.Histogram
}

type revalidationKind int

const (
	revalidationHint revalidationKind = iota
	revalidationIdle
	revalidationKindCount
)

var revalidationKindNames = [revalidationKindCount]string{"hint", "idle"}

func New(cfg Config, verifier Verifier, store MembershipStore, subscriber Subscriber, readyDB func(context.Context) error) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if verifier == nil || store == nil || subscriber == nil || readyDB == nil {
		return nil, errors.New("missing edge dependency")
	}
	origins := make(map[string]struct{}, len(cfg.AllowedOrigins))
	for _, entry := range cfg.AllowedOrigins {
		origin, _ := canonicalOrigin(entry)
		origins[origin] = struct{}{}
	}
	readyCtx, cancelReady := context.WithCancel(context.Background())
	return &Server{
		DecodeHint: broker.DecodeHint,
		cfg:        cfg, origins: origins, verifier: verifier, store: store, broker: subscriber,
		readyDB: readyDB, now: time.Now, logger: slog.Default(),
		sessions: make(map[*session]struct{}), drainDone: make(chan struct{}),
		readyCtx: readyCtx, cancelReady: cancelReady,
		upgrader: websocket.Upgrader{
			HandshakeTimeout:  time.Second,
			EnableCompression: false,
			CheckOrigin:       func(*http.Request) bool { return true },
			Error: func(w http.ResponseWriter, _ *http.Request, _ int, _ error) {
				status(w, http.StatusBadRequest, "error", "invalid_request")
			},
		},
	}, nil
}

func (s *Server) WSHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		switch {
		case r.URL.EscapedPath() != "/v1/ws":
			status(w, http.StatusNotFound, "error", "not_found")
		case r.Method != http.MethodGet:
			w.Header().Set("Allow", http.MethodGet)
			status(w, http.StatusMethodNotAllowed, "error", "method_not_allowed")
		case r.URL.RawQuery != "" || r.URL.ForceQuery ||
			len(r.Header.Values("Authorization")) != 0 || len(r.Header.Values("Sec-WebSocket-Protocol")) != 0:
			status(w, http.StatusBadRequest, "error", "invalid_request")
		case !s.originAllowed(r.Header.Values("Origin")):
			status(w, http.StatusForbidden, "error", "forbidden")
		case s.draining.Load():
			status(w, http.StatusServiceUnavailable, "error", "service_unavailable")
		case !websocket.IsWebSocketUpgrade(r):
			status(w, http.StatusBadRequest, "error", "invalid_request")
		default:
			s.upgrade(w, r)
		}
	})
}

func (s *Server) originAllowed(values []string) bool {
	switch len(values) {
	case 0:
		return true
	case 1:
		origin, err := canonicalOrigin(values[0])
		_, allowed := s.origins[origin]
		return err == nil && allowed
	default:
		return false
	}
}

func (s *Server) upgrade(w http.ResponseWriter, r *http.Request) {
	x := s.reserve()
	if x == nil {
		status(w, http.StatusServiceUnavailable, "error", "service_unavailable")
		return
	}
	defer s.release(x)

	conn, err := s.upgrader.Upgrade(upgradeResponse{w, x}, r, nil)
	if err != nil {
		if !x.overCapacity {
			s.admissionFailures.Add(1)
		}
		return
	}
	if x.overCapacity {
		defer conn.Close()
		reason := connectionLimit
		if s.draining.Load() {
			reason = serviceRestart
		}
		x.writeClose(conn, reason)
		return
	}
	x.serve(conn)
}

// Track the TCP connection at hijack time, including while the handshake
// response is being written. Drain can then interrupt every reserved socket.
type upgradeResponse struct {
	http.ResponseWriter
	session *session
}

func (w upgradeResponse) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil {
		w.session.attach(conn)
	}
	return conn, rw, err
}

// pendingConnections reports reserved admissions that have not activated yet.
// It reads the authoritative counter under the same lock that mutates it.
func (s *Server) pendingConnections() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pending
}

func (s *Server) reserve() *session {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining.Load() {
		return nil
	}
	excess := s.total >= s.cfg.MaxConnections || s.pending >= s.cfg.MaxPendingAdmissions
	if excess {
		s.admissionFailures.Add(1)
		if s.overCapacity >= overCapacityLimit {
			return nil
		}
		s.overCapacity++
	} else {
		s.total++
		s.pending++
	}
	x := newSession(s, excess)
	s.sessions[x] = struct{}{}
	s.sessionWG.Add(1)
	return x
}

// activate transitions a session from pending to active immediately after
// {"type":"ready"} has been written to the WebSocket.
func (s *Server) activate(x *session) {
	s.mu.Lock()
	x.active = true
	s.pending--
	s.admissions.Add(1)
	s.connectionsActive.Add(1)
	s.mu.Unlock()
}

func (s *Server) release(x *session) {
	x.cancel()
	s.mu.Lock()
	delete(s.sessions, x)
	switch {
	case x.overCapacity:
		s.overCapacity--
	case x.active:
		s.total--
		s.connectionsActive.Add(^uint64(0))
	default:
		s.total--
		s.pending--
	}
	s.mu.Unlock()
	s.sessionWG.Done()
}

// Drain seals admission, signals all reserved sockets, and joins them even
// when the caller's deadline forces an early disconnect.
func (s *Server) Drain(ctx context.Context) error {
	s.mu.Lock()
	if s.draining.Load() {
		s.mu.Unlock()
		select {
		case <-s.drainDone:
			return s.drainErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	start := s.now()
	s.drainDeadline = start.Add(s.cfg.DrainTimeout)
	s.draining.Store(true)
	s.cancelReady()
	sessions := make([]*session, 0, len(s.sessions))
	for x := range s.sessions {
		sessions = append(sessions, x)
	}
	s.mu.Unlock()

	for _, x := range sessions {
		x.stop(serviceRestart)
	}
	allDone := make(chan struct{})
	go func() {
		s.sessionWG.Wait()
		close(allDone)
	}()
	remaining := s.drainDeadline.Sub(s.now())
	if remaining < 0 {
		remaining = 0
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	var err error
	select {
	case <-allDone:
	case <-ctx.Done():
		err = ctx.Err()
	case <-timer.C:
		err = context.DeadlineExceeded
	}

	outcome := "complete"
	if err != nil {
		outcome = "forced"
		for _, x := range sessions {
			x.forceClose()
		}
		// Bound the post-force join so an uninterruptible driver call (e.g. a
		// stalled lib/pq connect without connect_timeout) cannot hold process
		// shutdown past its grace period while normal forced closes still join.
		joinGrace := time.NewTimer(time.Second)
		select {
		case <-allDone:
		case <-joinGrace.C:
		}
		joinGrace.Stop()
	}
	elapsed := s.now().Sub(start)
	s.drainSeconds.Store(math.Float64bits(elapsed.Seconds()))
	s.logger.Info("edge drain completed", "operation", "edge_drain", "outcome", outcome, "duration_ms", elapsed.Milliseconds())
	s.drainErr = err
	close(s.drainDone)
	return err
}

type readiness struct {
	ctx   context.Context
	done  chan struct{}
	ready bool
}

func (s *Server) ready(ctx context.Context) bool {
	if s.draining.Load() || ctx.Err() != nil {
		return false
	}
	s.readyMu.Lock()
	call := s.readyCall
	if call == nil {
		checkCtx, cancel := context.WithTimeout(s.readyCtx, s.cfg.ReadyTimeout)
		call = &readiness{ctx: checkCtx, done: make(chan struct{})}
		s.readyCall = call
		go func() {
			defer cancel()
			call.ready = checkCtx.Err() == nil && s.readyDB(checkCtx) == nil && checkCtx.Err() == nil &&
				s.broker.CheckSubscribe(checkCtx, s.cfg.App) == nil && checkCtx.Err() == nil
			s.readyMu.Lock()
			s.readyCall = nil
			close(call.done)
			s.readyMu.Unlock()
		}()
	}
	s.readyMu.Unlock()

	select {
	case <-ctx.Done():
		return false
	case <-call.ctx.Done():
		// The worker also cancels its timer after publishing a result.
		select {
		case <-call.done:
		default:
			return false
		}
	case <-call.done:
	}
	return call.ready && !s.draining.Load()
}

func status(w http.ResponseWriter, code int, key, value string) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{key: value})
}

func (s *Server) OpsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		status(w, http.StatusOK, "status", "alive")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if s.ready(r.Context()) {
			status(w, http.StatusOK, "status", "ready")
		} else {
			status(w, http.StatusServiceUnavailable, "error", "unready")
		}
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		s.writeMetrics(w)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

func (s *Server) writeMetrics(out io.Writer) {
	write := func(name, kind, help string, value any) {
		name = "messaging_ws_" + name
		fmt.Fprintf(out, "# HELP %s %s\n# TYPE %s %s\n%s %v\n", name, help, name, kind, name, value)
	}
	write("connections_active", "gauge", "Admitted WebSocket connections.", s.connectionsActive.Load())
	write("admissions_total", "counter", "Successful WebSocket admissions.", s.admissions.Load())
	write("admission_failures_total", "counter", "Failed WebSocket admissions.", s.admissionFailures.Load())
	write("hints_sent_total", "counter", "Hints written to WebSocket connections.", s.hintsSent.Load())
	write("slow_consumer_closes_total", "counter", "Connections closed due to slow consumption.", s.slowConsumerCloses.Load())
	write("revocation_closes_total", "counter", "Connections closed due to membership revocation.", s.revocationCloses.Load())
	write("revalidations_total", "counter", "Membership checks after admission.", s.revalidations.Load())
	write("subscribe_errors_total", "counter", "Subscription and broker hint failures.", s.subscribeErrors.Load())
	write("drain_seconds", "gauge", "Elapsed time of the last edge drain in seconds.", math.Float64frombits(s.drainSeconds.Load()))
	write("connections_pending", "gauge", "Reserved admissions that have not activated.", s.pendingConnections())
	write("subscriptions_active", "gauge", "Broker subscriptions currently open.", s.subscriptionsActive.Load())
	write("subscriptions_opened_total", "counter", "Successful broker subscriptions.", s.subscriptionsOpened.Load())
	write("broker_frames_received_total", "counter", "Data frames received from the broker.", s.brokerFrames.Load())
	write("hints_enqueued_total", "counter", "Hints accepted into a session outbound queue.", s.hintsEnqueued.Load())
	write("hints_duplicates_total", "counter", "Broker frames skipped by hint deduplication.", s.hintsDuplicates.Load())
	write("revalidation_errors_total", "counter", "Membership revalidations that failed with an error.", s.revalidationErrors.Load())
	metrics.WriteHistogram(out, "messaging_ws_revalidation_duration_seconds",
		"Membership revalidation durations in seconds.", "kind", []metrics.HistogramSeries{
			{Label: revalidationKindNames[revalidationHint], Hist: &s.revalidationDuration[revalidationHint]},
			{Label: revalidationKindNames[revalidationIdle], Hist: &s.revalidationDuration[revalidationIdle]},
		})
	metrics.WriteHistogram(out, "messaging_ws_hint_write_duration_seconds",
		"Hint write durations in seconds.", "", []metrics.HistogramSeries{{Hist: &s.hintWriteDuration}})
	if s.DBStats != nil {
		metrics.WriteDBPool(out, "edge", s.DBStats())
	}
}
