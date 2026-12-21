package outbox

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"campusly.dev/messaging/internal/broker"
)

const testApp = "private.app"

var sample = Event{
	ID: "12345678-ABCD-0000-1234-123456789abc", EventType: broker.EventTypeMessageCreated,
	App: testApp, Conversation: "b2345678-abcd-0000-1234-123456789abc", Sequence: 2,
	CreatedAt: time.Date(2026, 12, 4, 1, 2, 3, 0, time.UTC), AttemptCount: 2, LeaseToken: "private-lease-token",
}

type testStore struct {
	claim           func(context.Context, string, time.Duration) (Event, error)
	mark            func(context.Context, string, string, string) error
	release         func(context.Context, string, string, string, time.Duration) error
	stats           func(context.Context, string) (Stats, error)
	sweepEvents     func(context.Context, string, time.Duration, int) (int64, int64, error)
	sweepDeliveries func(context.Context, string, time.Duration, int) (int64, error)
}

func (s *testStore) ClaimOutboxEvent(ctx context.Context, app string, lease time.Duration) (Event, error) {
	return s.claim(ctx, app, lease)
}
func (s *testStore) MarkOutboxPublished(ctx context.Context, app, id, token string) error {
	return s.mark(ctx, app, id, token)
}
func (s *testStore) ReleaseOutboxForRetry(ctx context.Context, app, id, token string, delay time.Duration) error {
	return s.release(ctx, app, id, token, delay)
}
func (s *testStore) OutboxStats(ctx context.Context, app string) (Stats, error) {
	return s.stats(ctx, app)
}
func (s *testStore) SweepDurableEvents(ctx context.Context, app string, retention time.Duration, batchSize int) (int64, int64, error) {
	if s.sweepEvents != nil {
		return s.sweepEvents(ctx, app, retention, batchSize)
	}
	return 0, 0, nil
}
func (s *testStore) SweepTerminalDeliveries(ctx context.Context, app string, retention time.Duration, batchSize int) (int64, error) {
	if s.sweepDeliveries != nil {
		return s.sweepDeliveries(ctx, app, retention, batchSize)
	}
	return 0, nil
}

type testPublisher struct {
	publish func(context.Context, string, []byte) (int64, error)
	ping    func(context.Context) error
}

func (p *testPublisher) Publish(ctx context.Context, channel string, data []byte) (int64, error) {
	return p.publish(ctx, channel, data)
}
func (p *testPublisher) Ping(ctx context.Context) error { return p.ping(ctx) }
func (p *testPublisher) Close() error                   { return nil }

func newWorker(t *testing.T) (*Worker, *testStore, *testPublisher) {
	t.Helper()
	s := &testStore{stats: func(context.Context, string) (Stats, error) {
		return Stats{Backlog: 3, OldestUnpublishedAgeSeconds: 4.5, ActiveLeases: 1}, nil
	}}
	p := &testPublisher{ping: func(context.Context) error { return nil }}
	cfg := DefaultConfig(testApp)
	cfg.PollInterval = 10 * time.Millisecond
	w, err := New(cfg, s, p, func(context.Context) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	w.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	w.randFloat64 = func() float64 { return 0 }
	return w, s, p
}

func TestConfig(t *testing.T) {
	c := DefaultConfig(testApp)
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, err := New(c, nil, &testPublisher{}, func(context.Context) error { return nil }); err == nil {
		t.Error("nil store accepted")
	}
	if _, err := New(c, &testStore{}, nil, func(context.Context) error { return nil }); err == nil {
		t.Error("nil publisher accepted")
	}
	if _, err := New(c, &testStore{}, &testPublisher{}, nil); err == nil {
		t.Error("nil ready check accepted")
	}
	for _, change := range []func(*Config){
		func(c *Config) { c.App = "app:room" }, func(c *Config) { c.App = "" },
		func(c *Config) { c.PublishTimeout = c.LeaseDuration }, func(c *Config) { c.RetryBase = c.RetryMax + 1 },
		func(c *Config) { c.DrainTimeout = c.MarkTimeout + c.PublishTimeout - 1 }, func(c *Config) { c.BrokerCooldownMax = c.BrokerCooldownBase - 1 },
		func(c *Config) { c.LeaseDuration = 5*time.Minute + 1 }, func(c *Config) { c.ClaimTimeout = 99 * time.Millisecond },
		func(c *Config) { c.MarkTimeout = 31 * time.Second }, func(c *Config) { c.PollInterval = 9 * time.Millisecond },
		func(c *Config) { c.RetryMax = 11 * time.Minute }, func(c *Config) { c.StatsTimeout = 49 * time.Millisecond },
		func(c *Config) { c.BrokerCooldownBase = time.Millisecond }, func(c *Config) { c.DrainTimeout = 61 * time.Second },
	} {
		bad := c
		change(&bad)
		if bad.Validate() == nil {
			t.Error("invalid config accepted")
		}
	}
}

func TestRetryDelay(t *testing.T) {
	w, _, _ := newWorker(t)
	for _, tc := range []struct {
		attempt int64
		cap     time.Duration
	}{
		{1, 500 * time.Millisecond}, {2, time.Second}, {10, 30 * time.Second}, {100, 30 * time.Second}, {math.MaxInt64, 30 * time.Second},
	} {
		for _, r := range []float64{0, .25, .5, .99999, 1} {
			w.randFloat64 = func() float64 { return r }
			got := w.RetryDelay(tc.attempt)
			if got < tc.cap/2 || got > tc.cap || r == 0 && got != tc.cap/2 || r == 1 && got != tc.cap {
				t.Errorf("attempt %d jitter %v -> %s", tc.attempt, r, got)
			}
		}
	}
}

func checkLease(t *testing.T, ctx context.Context, app, id, token string) {
	t.Helper()
	if _, ok := ctx.Deadline(); !ok || ctx.Err() != nil || app != testApp || id != sample.ID || token != sample.LeaseToken {
		t.Error("incorrect scope, lease, or operation context")
	}
}

func withClaims(t *testing.T, w *Worker, s *testStore, events ...Event) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.claim = func(ctx context.Context, app string, lease time.Duration) (Event, error) {
		if app != testApp || lease != w.cfg.LeaseDuration {
			t.Error("incorrect claim scope or lease")
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Error("unbounded claim")
		}
		if len(events) == 0 {
			cancel()
			return Event{}, ErrNoEvent
		}
		ev := events[0]
		events = events[1:]
		return ev, nil
	}
	if err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(events) != 0 {
		t.Fatal("stopped claiming early")
	}
}

func request(h http.Handler, method, path string) *httptest.ResponseRecorder {
	rw := httptest.NewRecorder()
	h.ServeHTTP(rw, httptest.NewRequest(method, path, nil))
	return rw
}

func TestAcceptedHintAndLeaseRecovery(t *testing.T) {
	w, s, p := newWorker(t)
	var publishes, marks int
	p.publish = func(ctx context.Context, c string, data []byte) (int64, error) {
		want, body, _ := broker.EncodeHint(sample.ID, sample.EventType, sample.App, sample.Conversation, sample.Sequence, sample.CreatedAt)
		if c != want || !bytes.Equal(data, body) || ctx.Err() != nil {
			t.Error("incorrect hint")
		}
		publishes++
		return int64(publishes - 1), nil
	}
	s.mark = func(ctx context.Context, app, id, token string) error {
		checkLease(t, ctx, app, id, token)
		if publishes != marks+1 {
			t.Error("mark must follow publication")
		}
		marks++
		return nil
	}
	recovered := sample
	recovered.LeaseExpired = true
	withClaims(t, w, s, sample, recovered)
	if publishes != 2 || marks != 2 || w.claims.Load() != 2 || w.publishAttempts.Load() != 2 || w.publishSuccess.Load() != 2 ||
		w.zeroSubPublishes.Load() != 1 || w.published.Load() != 2 || w.leaseRecoveries.Load() != 1 {
		t.Fatal("incorrect accepted hint accounting")
	}
	if got := w.deliveredSubscribers.Load(); got != 1 {
		t.Fatalf("delivered subscribers = %d, want 1", got)
	}
	for phase, want := range map[outboxPhase]uint64{phaseClaim: 3, phasePublish: 2, phaseMark: 2} {
		if got := w.phaseDuration[phase].Count(); got != want {
			t.Fatalf("phase %s observations = %d, want %d", phaseNames[phase], got, want)
		}
	}
}

type pgFailure string

func (e pgFailure) Error() string    { return "private database error detail" }
func (e pgFailure) SQLState() string { return string(e) }

func TestMarkAfterSuccessfulPublish(t *testing.T) {
	for _, tc := range []struct {
		name                                string
		failures                            []error
		wantMarks                           int
		published, conflicts, failuresCount uint64
	}{
		{"lost", []error{ErrLeaseLost}, 1, 0, 1, 0},
		{"retry", []error{driver.ErrBadConn, pgFailure("40001")}, 3, 1, 0, 0},
		{"persistent", []error{pgFailure("55P03"), pgFailure("55P03"), pgFailure("55P03")}, 3, 0, 0, 1},
		{"permanent", []error{pgFailure("23514")}, 1, 0, 0, 1},
		{"unknown", []error{errors.New("unknown")}, 1, 0, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, s, p := newWorker(t)
			var publishes, marks int
			p.publish = func(context.Context, string, []byte) (int64, error) { publishes++; return 1, nil }
			s.mark = func(ctx context.Context, app, id, token string) error {
				checkLease(t, ctx, app, id, token)
				marks++
				if marks <= len(tc.failures) {
					return tc.failures[marks-1]
				}
				return nil
			}
			withClaims(t, w, s, sample)
			if publishes != 1 || marks != tc.wantMarks || w.published.Load() != tc.published || w.markConflicts.Load() != tc.conflicts ||
				w.markErrors.Load() != tc.failuresCount || w.storageErrors.Load() != tc.failuresCount {
				t.Fatalf("publishes %d marks %d", publishes, marks)
			}
		})
	}
}

func TestMarkPhaseExhausted(t *testing.T) {
	w, s, p := newWorker(t)
	w.cfg.MarkTimeout = 100 * time.Millisecond
	p.publish = func(context.Context, string, []byte) (int64, error) { return 1, nil }
	s.mark = func(ctx context.Context, _, _, _ string) error { <-ctx.Done(); return ctx.Err() }
	withClaims(t, w, s, sample)
	if w.markErrors.Load() != 1 || w.publishAttempts.Load() != 1 || w.storageErrors.Load() != 1 || w.published.Load() != 0 {
		t.Fatal("incorrect exhausted mark accounting")
	}
}

func TestBrokerFailureCooldownAndRecovery(t *testing.T) {
	w, s, p := newWorker(t)
	w.cfg.BrokerCooldownBase = 40 * time.Millisecond
	w.cfg.BrokerCooldownMax = 80 * time.Millisecond
	var releases, marks int
	var times []time.Time
	var jitterLimits []time.Duration
	p.publish = func(context.Context, string, []byte) (int64, error) {
		times = append(times, time.Now())
		switch len(times) {
		case 3, 5:
			return 0, nil
		default:
			return 0, broker.ErrBroker
		}
	}
	s.release = func(ctx context.Context, app, id, token string, delay time.Duration) error {
		checkLease(t, ctx, app, id, token)
		if delay != w.cfg.RetryBase {
			t.Errorf("retry delay for attempt two = %v", delay)
		}
		releases++
		return nil
	}
	s.mark = func(context.Context, string, string, string) error { marks++; return nil }
	withClaims(t, w, s, sample, sample, sample, sample, sample)
	for _, i := range []int{0, 1, 3} {
		jitterLimits = append(jitterLimits, times[i+1].Sub(times[i]))
	}
	for i, want := range []time.Duration{20 * time.Millisecond, 40 * time.Millisecond, 20 * time.Millisecond} {
		if jitterLimits[i] < want {
			t.Errorf("cooldown %d = %s, want at least %s", i, jitterLimits[i], want)
		}
	}
	if releases != 3 || marks != 2 || w.publishErrors.Load() != 3 || w.retriesScheduled.Load() != 3 || w.published.Load() != 2 {
		t.Fatal("incorrect retry accounting")
	}
}

func TestReleaseFailureAndLogPrivacy(t *testing.T) {
	for _, releaseErr := range []error{ErrLeaseLost, errors.New("database-DSN-secret")} {
		w, s, p := newWorker(t)
		var logs bytes.Buffer
		w.logger = slog.New(slog.NewJSONHandler(&logs, nil))
		ctx, cancel := context.WithCancel(t.Context())
		s.claim = func(context.Context, string, time.Duration) (Event, error) { return sample, nil }
		p.publish = func(context.Context, string, []byte) (int64, error) {
			return 0, fmt.Errorf("channel:%s message-secret password-secret: %w", sample.Conversation, broker.ErrPermission)
		}
		s.release = func(ctx context.Context, app, id, token string, _ time.Duration) error {
			checkLease(t, ctx, app, id, token)
			cancel()
			return releaseErr
		}
		if err := w.Run(ctx); err != nil {
			t.Fatal(err)
		}
		cancel()
		if errors.Is(releaseErr, ErrLeaseLost) {
			if w.markConflicts.Load() != 1 || w.storageErrors.Load() != 0 {
				t.Fatal("lease conflict miscount")
			}
		} else if w.retryErrors.Load() != 1 || w.storageErrors.Load() != 1 {
			t.Fatal("release failure miscount")
		}
		if w.retriesScheduled.Load() != 0 || w.publishErrors.Load() != 1 {
			t.Fatal("failed release counted as a scheduled retry")
		}
		for _, secret := range []string{testApp, "channel:", sample.Conversation, sample.ID, sample.LeaseToken, "message-secret", "password-secret", "database-DSN-secret"} {
			if strings.Contains(logs.String(), secret) {
				t.Fatal("sensitive data logged")
			}
		}
		var entry map[string]any
		if err := json.NewDecoder(&logs).Decode(&entry); err != nil || entry["operation"] != "outbox_publish" || entry["outcome"] != "error" || entry["category"] != "redis_permission_error" {
			t.Error("missing sanitized publish failure fields")
		}
	}
}

func TestClaimFailureAndEmptyQueue(t *testing.T) {
	w, s, _ := newWorker(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var claims []time.Time
	s.claim = func(context.Context, string, time.Duration) (Event, error) {
		claims = append(claims, time.Now())
		switch len(claims) {
		case 1:
			return Event{}, errors.New("db down")
		case 2:
			return Event{}, ErrNoEvent
		default:
			cancel()
			return Event{}, context.Canceled
		}
	}
	if err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(claims) != 3 || claims[1].Sub(claims[0]) < w.cfg.PollInterval || claims[2].Sub(claims[1]) < w.cfg.PollInterval ||
		w.claimErrors.Load() != 1 || w.storageErrors.Load() != 1 || w.claims.Load() != 0 {
		t.Fatal("incorrect polling on claim error or empty queue")
	}
}

func TestSkipPublishAndRelease(t *testing.T) {
	for _, tc := range []struct {
		name           string
		event          Event
		elapsed, delay time.Duration
		invalid        uint64
	}{
		{"expired", sample, 15 * time.Second, 0, 0}, {"invalid", func() Event { ev := sample; ev.Sequence = -1; return ev }(), 0, 5 * time.Minute, 1},
		{"cross_app", func() Event { ev := sample; ev.App = "other"; return ev }(), 0, 5 * time.Minute, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, s, _ := newWorker(t)
			at := time.Now()
			w.now = func() time.Time { v := at; at = at.Add(tc.elapsed); return v }
			var delays []time.Duration
			s.release = func(ctx context.Context, app, id, token string, d time.Duration) error {
				checkLease(t, ctx, app, id, token)
				delays = append(delays, d)
				return nil
			}
			withClaims(t, w, s, tc.event)
			if !reflect.DeepEqual(delays, []time.Duration{tc.delay}) || w.invalidEvents.Load() != tc.invalid || w.publishAttempts.Load() != 0 {
				t.Fatal("wrong skipped-event outcome")
			}
		})
	}
}

func TestCancelWithClaimInHand(t *testing.T) {
	w, s, _ := newWorker(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var claims, releases int
	s.claim = func(context.Context, string, time.Duration) (Event, error) { claims++; cancel(); return sample, nil }
	s.release = func(ctx context.Context, app, id, token string, d time.Duration) error {
		checkLease(t, ctx, app, id, token)
		if d != 0 {
			t.Error("release delayed")
		}
		releases++
		return nil
	}
	if err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if claims != 1 || releases != 1 || w.publishAttempts.Load() != 0 {
		t.Fatal("lost claimed event or started publish on shutdown")
	}
}

func TestDrainWhilePublishing(t *testing.T) {
	w, s, p := newWorker(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var claims, marks atomic.Int64
	s.claim = func(context.Context, string, time.Duration) (Event, error) { claims.Add(1); return sample, nil }
	s.mark = func(ctx context.Context, app, id, token string) error {
		checkLease(t, ctx, app, id, token)
		marks.Add(1)
		return nil
	}
	started := make(chan struct{})
	finish := make(chan struct{})
	p.publish = func(ctx context.Context, _ string, _ []byte) (int64, error) {
		close(started)
		select {
		case <-ctx.Done():
			t.Error("active publish canceled early")
			return 0, ctx.Err()
		case <-finish:
			return 1, nil
		}
	}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("publish did not start")
	}
	cancel()
	h := w.Handler()
	deadline := time.Now().Add(time.Second)
	for request(h, "GET", "/readyz").Code != 503 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !w.draining.Load() {
		t.Error("readiness remained healthy while draining")
	}
	if request(h, "GET", "/healthz").Code != 200 {
		t.Error("liveness failed during drain")
	}
	close(finish)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(w.cfg.DrainTimeout):
		t.Fatal("worker failed to drain")
	}
	if claims.Load() != 1 || marks.Load() != 1 || w.published.Load() != 1 {
		t.Fatal("drain did not complete exactly the owned lease")
	}
}

func TestHTTPAndMetrics(t *testing.T) {
	w, _, p := newWorker(t)
	h := w.Handler()
	for _, tc := range []struct {
		method, path string
		code         int
	}{
		{"GET", "/healthz", 200}, {"GET", "/readyz", 200}, {"GET", "/missing", 404}, {"POST", "/metrics", 405},
	} {
		r := request(h, tc.method, tc.path)
		if r.Code != tc.code || r.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("%s %s = %d", tc.method, tc.path, r.Code)
		}
	}
	p.ping = func(ctx context.Context) error {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("unbounded readiness ping")
		}
		return broker.ErrAuth
	}
	r := request(h, "GET", "/readyz")
	if r.Code != 503 || strings.TrimSpace(r.Body.String()) != `{"error":"unready"}` {
		t.Fatal("broker readiness failure")
	}
	p.ping = func(context.Context) error { return nil }
	w.readyDB = func(context.Context) error { return errors.New("db down") }
	if request(h, "GET", "/readyz").Code != 503 {
		t.Fatal("database readiness failure")
	}
	r = request(h, "GET", "/metrics")
	if r.Code != 200 || r.Header().Get("Content-Type") != "text/plain; version=0.0.4" {
		t.Fatal("metrics status or format")
	}
	body := r.Body.String()
	lines := strings.Split(strings.TrimSpace(body), "\n")
	names := strings.Fields("backlog oldest_unpublished_age_seconds active_leases claims_total publish_attempts_total publish_success_total publish_errors_total zero_subscriber_publishes_total published_total retries_scheduled_total lease_recoveries_total mark_conflicts_total claim_errors_total mark_errors_total retry_errors_total storage_errors_total invalid_events_total")
	if len(lines) < 3*len(names) {
		t.Fatal("missing metric lines")
	}
	for i, name := range names {
		name = "messaging_outbox_" + name
		kind := "counter"
		value := "0"
		if i < 3 {
			kind = "gauge"
			value = []string{"3", "4.5", "1"}[i]
		}
		if !strings.HasPrefix(lines[i*3], "# HELP "+name+" ") || lines[i*3+1] != "# TYPE "+name+" "+kind || lines[i*3+2] != name+" "+value {
			t.Errorf("invalid metric %s", name)
		}
	}
	for _, want := range []string{
		"# HELP messaging_outbox_delivered_subscribers_total ",
		"# TYPE messaging_outbox_delivered_subscribers_total counter",
		"messaging_outbox_delivered_subscribers_total 0",
		"# TYPE messaging_outbox_phase_duration_seconds histogram",
		`messaging_outbox_phase_duration_seconds_bucket{kind="claim",le="+Inf"} 0`,
		`messaging_outbox_phase_duration_seconds_count{kind="claim"} 0`,
		`messaging_outbox_phase_duration_seconds_count{kind="publish"} 0`,
		`messaging_outbox_phase_duration_seconds_count{kind="mark"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
	if strings.Contains(body, "messaging_db_pool_") {
		t.Fatalf("database pool metrics emitted without DBStats:\n%s", body)
	}

	w.DBStats = func() sql.DBStats {
		return sql.DBStats{MaxOpenConnections: 4, OpenConnections: 2, InUse: 1, Idle: 1, WaitCount: 3, WaitDuration: 20 * time.Millisecond}
	}
	body = request(h, "GET", "/metrics").Body.String()
	for _, want := range []string{
		"# TYPE messaging_db_pool_max_open_connections gauge",
		`messaging_db_pool_max_open_connections{role="worker"} 4`,
		`messaging_db_pool_open_connections{role="worker"} 2`,
		`messaging_db_pool_in_use_connections{role="worker"} 1`,
		`messaging_db_pool_idle_connections{role="worker"} 1`,
		`messaging_db_pool_wait_total{role="worker"} 3`,
		`messaging_db_pool_wait_seconds_total{role="worker"} 0.02`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
}

// Done is selected after joining the shared query. This barrier proves overlap
// independently of how quickly the handlers happen to run on a busy machine.
type observingContext struct {
	context.Context
	once   sync.Once
	joined chan struct{}
}

func (c *observingContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.joined) })
	return c.Context.Done()
}

func TestConcurrentMetricsAndCallerCancellation(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(strconv.FormatBool(fail), func(t *testing.T) {
			w, s, _ := newWorker(t)
			var calls atomic.Int64
			release := make(chan struct{})
			s.stats = func(ctx context.Context, app string) (Stats, error) {
				calls.Add(1)
				if app != testApp {
					t.Error("wrong stats scope")
				}
				select {
				case <-ctx.Done():
					return Stats{}, ctx.Err()
				case <-release:
				}
				if fail {
					return Stats{}, errors.New("secret database URL")
				}
				return Stats{Backlog: 3}, nil
			}
			h := w.Handler()
			start := func(ctx context.Context) <-chan *httptest.ResponseRecorder {
				c := &observingContext{Context: ctx, joined: make(chan struct{})}
				done := make(chan *httptest.ResponseRecorder, 1)
				go func() {
					r := httptest.NewRecorder()
					h.ServeHTTP(r, httptest.NewRequestWithContext(c, "GET", "/metrics", nil))
					done <- r
				}()
				select {
				case <-c.joined:
				case <-time.After(time.Second):
					t.Fatal("scrape did not join")
				}
				return done
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			first := start(ctx)
			var remaining []<-chan *httptest.ResponseRecorder
			for range 8 {
				remaining = append(remaining, start(t.Context()))
			}
			cancel()
			select {
			case <-first:
			case <-time.After(time.Second):
				t.Fatal("disconnected caller stuck")
			}
			close(release)
			for _, done := range remaining {
				r := <-done
				if fail {
					if r.Code != 503 || strings.TrimSpace(r.Body.String()) != `{"error":"storage_unavailable"}` {
						t.Error("misleading or private error response")
					}
				} else if r.Code != 200 || !strings.Contains(r.Body.String(), "messaging_outbox_backlog 3\n") {
					t.Error("missing stats")
				}
			}
			if calls.Load() != 1 || fail && w.storageErrors.Load() != 1 || !fail && w.storageErrors.Load() != 0 {
				t.Fatal("query or failure counted more than once")
			}
		})
	}
}

func TestStatsTimeout(t *testing.T) {
	w, s, _ := newWorker(t)
	w.cfg.StatsTimeout = 50 * time.Millisecond
	s.stats = func(ctx context.Context, _ string) (Stats, error) { <-ctx.Done(); return Stats{}, ctx.Err() }
	if request(w.Handler(), "GET", "/metrics").Code != 503 || w.storageErrors.Load() != 1 {
		t.Fatal("stats deadline ignored")
	}
}

func TestStatsCallerTimeoutWhenDriverHangs(t *testing.T) {
	w, s, _ := newWorker(t)
	w.cfg.StatsTimeout = 50 * time.Millisecond
	unblock := make(chan struct{})
	t.Cleanup(func() { close(unblock) })
	s.stats = func(context.Context, string) (Stats, error) {
		<-unblock
		return Stats{}, errors.New("hung driver")
	}
	start := time.Now()
	resp := request(w.Handler(), "GET", "/metrics")
	if resp.Code != 503 || time.Since(start) > time.Second {
		t.Fatalf("caller waited past stats timeout: code=%d elapsed=%s", resp.Code, time.Since(start))
	}
}

func TestPublishBudgetCappedByRemainingLease(t *testing.T) {
	w, s, p := newWorker(t)
	w.cfg.LeaseDuration = 2 * time.Second
	w.cfg.PublishTimeout = time.Second
	base := time.Now()
	var calls atomic.Int32
	w.now = func() time.Time {
		if calls.Add(1) == 1 {
			return base
		}
		return base.Add(1700 * time.Millisecond) // 300ms remaining < 1s PublishTimeout
	}
	var gotBudget time.Duration
	p.publish = func(ctx context.Context, _ string, _ []byte) (int64, error) {
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatal("missing publish deadline")
		}
		gotBudget = time.Until(deadline)
		return 1, nil
	}
	s.mark = func(context.Context, string, string, string) error { return nil }
	withClaims(t, w, s, sample)
	if gotBudget <= 0 || gotBudget > 400*time.Millisecond {
		t.Fatalf("publish budget = %s, want <= ~300ms remaining lease", gotBudget)
	}
}

func TestPublishesRedactedHint(t *testing.T) {
	w, s, p := newWorker(t)
	redacted := sample
	redacted.EventType = broker.EventTypeMessageRedacted
	var published []broker.Hint
	p.publish = func(_ context.Context, channel string, data []byte) (int64, error) {
		hint, err := broker.DecodeHint(data)
		if want, _ := broker.Channel(sample.App, sample.Conversation); err != nil || channel != want {
			t.Errorf("publish %q on %q: %v", data, channel, err)
		}
		published = append(published, hint)
		return 1, nil
	}
	var marks int
	s.mark = func(ctx context.Context, app, id, token string) error {
		checkLease(t, ctx, app, id, token)
		marks++
		return nil
	}
	withClaims(t, w, s, redacted)
	if len(published) != 1 || published[0].EventType != broker.EventTypeMessageRedacted || published[0].Sequence != redacted.Sequence ||
		marks != 1 || w.published.Load() != 1 || w.invalidEvents.Load() != 0 {
		t.Fatalf("published %+v, marks %d", published, marks)
	}
}

func TestRetentionConfig(t *testing.T) {
	def := DefaultRetentionConfig(testApp)
	if def.EventTTL != 168*time.Hour || def.DeliveryTTL != 168*time.Hour ||
		def.SweepInterval != 5*time.Minute || def.BatchSize != 1000 {
		t.Fatalf("unexpected retention defaults: %+v", def)
	}
	if !def.Enabled() {
		t.Fatal("default retention config disabled")
	}
	if err := def.Validate(); err != nil {
		t.Fatalf("default retention config invalid: %v", err)
	}
	disabled := def
	disabled.EventTTL, disabled.DeliveryTTL, disabled.SweepInterval = 0, 0, 0
	if disabled.Enabled() {
		t.Fatal("zero TTL retention config enabled")
	}
	if err := disabled.Validate(); err != nil {
		t.Fatalf("disabled retention config invalid: %v", err)
	}
	shortIntervalDisabled := disabled
	shortIntervalDisabled.SweepInterval = 100 * time.Millisecond
	if err := shortIntervalDisabled.Validate(); err != nil {
		t.Fatalf("disabled retention config rejected short interval: %v", err)
	}
	for _, change := range []func(*RetentionConfig){
		func(c *RetentionConfig) { c.App = "" },
		func(c *RetentionConfig) { c.App = "bad app" },
		func(c *RetentionConfig) { c.EventTTL = -time.Second },
		func(c *RetentionConfig) { c.DeliveryTTL = -time.Second },
		func(c *RetentionConfig) { c.EventTTL = 500 * time.Nanosecond },
		func(c *RetentionConfig) { c.DeliveryTTL = 500 * time.Nanosecond },
		func(c *RetentionConfig) { c.BatchSize = 0 },
		func(c *RetentionConfig) { c.BatchSize = MaxRetentionBatchSize + 1 },
		func(c *RetentionConfig) { c.SweepInterval = -time.Second },
		func(c *RetentionConfig) { c.SweepInterval = 999 * time.Millisecond },
	} {
		bad := def
		change(&bad)
		if bad.Validate() == nil {
			t.Fatalf("invalid retention config accepted: %+v", bad)
		}
	}
}

func TestRunRetentionSweepAndMetrics(t *testing.T) {
	w, s, _ := newWorker(t)
	var logs bytes.Buffer
	w.logger = slog.New(slog.NewJSONHandler(&logs, nil))
	cfg := DefaultRetentionConfig(testApp)
	cfg.SweepInterval = MinRetentionSweepInterval
	var eventsCalls, deliveriesCalls int
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.sweepEvents = func(ctx context.Context, app string, ttl time.Duration, batch int) (int64, int64, error) {
		eventsCalls++
		if app != testApp || ttl != cfg.EventTTL || batch != cfg.BatchSize {
			t.Errorf("unexpected event sweep args app=%q ttl=%v batch=%d", app, ttl, batch)
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Error("unbounded event sweep context")
		}
		return 7, 42, nil
	}
	s.sweepDeliveries = func(ctx context.Context, app string, ttl time.Duration, batch int) (int64, error) {
		deliveriesCalls++
		if app != testApp || ttl != cfg.DeliveryTTL || batch != cfg.BatchSize {
			t.Errorf("unexpected delivery sweep args app=%q ttl=%v batch=%d", app, ttl, batch)
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Error("unbounded delivery sweep context")
		}
		cancel()
		return 5, nil
	}
	if err := w.SetRetentionConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if err := w.RunRetention(ctx); err != nil {
		t.Fatal(err)
	}
	if eventsCalls != 1 || deliveriesCalls != 1 ||
		w.retentionEventsDeleted.Load() != 7 || w.retentionDeliveriesDeleted.Load() != 5 ||
		w.retentionSweepErrors.Load() != 0 {
		t.Fatalf("unexpected retention accounting calls=%d/%d deleted=%d/%d errors=%d",
			eventsCalls, deliveriesCalls, w.retentionEventsDeleted.Load(),
			w.retentionDeliveriesDeleted.Load(), w.retentionSweepErrors.Load())
	}
	var entry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(logs.Bytes()), &entry); err != nil {
		t.Fatalf("parse retention log %q: %v", logs.String(), err)
	}
	if entry["operation"] != "retention_sweep" || entry["outcome"] != "ok" ||
		entry["events_deleted"] != float64(7) || entry["deliveries_deleted"] != float64(5) ||
		entry["trim_seq"] != float64(42) {
		t.Fatalf("unexpected retention log entry: %+v", entry)
	}
	for _, forbidden := range []string{testApp, sample.ID, sample.Conversation, sample.LeaseToken} {
		if strings.Contains(logs.String(), forbidden) {
			t.Fatalf("retention log leaked %q: %s", forbidden, logs.String())
		}
	}
	body := request(w.Handler(), "GET", "/metrics").Body.String()
	for _, want := range []string{
		"# HELP messaging_retention_events_deleted_total ",
		"# TYPE messaging_retention_events_deleted_total counter",
		"messaging_retention_events_deleted_total 7",
		"# HELP messaging_retention_deliveries_deleted_total ",
		"# TYPE messaging_retention_deliveries_deleted_total counter",
		"messaging_retention_deliveries_deleted_total 5",
		"# HELP messaging_retention_sweep_errors_total ",
		"# TYPE messaging_retention_sweep_errors_total counter",
		"messaging_retention_sweep_errors_total 0",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "messaging_retention_") && strings.Contains(line, "{") {
			t.Fatalf("retention metric has labels: %s", line)
		}
	}
}

func TestRunRetentionDisabledAndFailureAccounting(t *testing.T) {
	t.Run("disabled", func(t *testing.T) {
		w, s, _ := newWorker(t)
		cfg := DefaultRetentionConfig(testApp)
		cfg.EventTTL, cfg.DeliveryTTL = 0, 0
		s.sweepEvents = func(context.Context, string, time.Duration, int) (int64, int64, error) {
			t.Error("event sweep called while disabled")
			return 0, 0, nil
		}
		s.sweepDeliveries = func(context.Context, string, time.Duration, int) (int64, error) {
			t.Error("delivery sweep called while disabled")
			return 0, nil
		}
		if err := w.SetRetentionConfig(cfg); err != nil {
			t.Fatal(err)
		}
		if err := w.RunRetention(t.Context()); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("failure_keeps_counts_and_sanitizes_logs", func(t *testing.T) {
		w, s, _ := newWorker(t)
		var logs bytes.Buffer
		w.logger = slog.New(slog.NewJSONHandler(&logs, nil))
		cfg := DefaultRetentionConfig(testApp)
		cfg.EventTTL = 0
		if err := w.SetRetentionConfig(cfg); err != nil {
			t.Fatal(err)
		}
		var deliveryCalls int
		s.sweepDeliveries = func(context.Context, string, time.Duration, int) (int64, error) {
			deliveryCalls++
			if deliveryCalls == 1 {
				return 0, pgFailure("55P03")
			}
			return 3, nil
		}
		w.sweepRetention(t.Context())
		w.sweepRetention(t.Context())
		if deliveryCalls != 2 || w.retentionSweepErrors.Load() != 1 ||
			w.retentionEventsDeleted.Load() != 0 || w.retentionDeliveriesDeleted.Load() != 3 {
			t.Fatalf("unexpected failure accounting calls=%d errors=%d", deliveryCalls, w.retentionSweepErrors.Load())
		}
		if strings.Contains(logs.String(), "private database error detail") {
			t.Fatalf("retention error log leaked raw error: %s", logs.String())
		}
		first := strings.Split(strings.TrimSpace(logs.String()), "\n")[0]
		var entry map[string]any
		if err := json.Unmarshal([]byte(first), &entry); err != nil {
			t.Fatalf("parse retention failure log %q: %v", first, err)
		}
		if entry["operation"] != "retention_sweep" || entry["outcome"] != "error" ||
			entry["stage"] != "deliveries" || entry["category"] != "sqlstate_55P03" {
			t.Fatalf("unexpected retention failure log entry: %+v", entry)
		}
	})
}
