// Package outbox dispatches leased events as best-effort hints. Publication and
// its database mark are separate operations, so consumers can see duplicates.
package outbox

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"campusly.dev/messaging/internal/broker"
	"campusly.dev/messaging/internal/metrics"
	"campusly.dev/messaging/internal/storage"
)

var (
	ErrNoEvent   = storage.ErrNoOutboxEvent
	ErrLeaseLost = storage.ErrLeaseLost
	appName      = regexp.MustCompile("^[A-Za-z0-9._-]{1,128}$")
	sqlStateCode = regexp.MustCompile("^[0-9A-Z]{5}$")
)

type Event = storage.OutboxEvent
type Stats = storage.OutboxStats

type Store interface {
	ClaimOutboxEvent(ctx context.Context, app string, leaseDuration time.Duration) (Event, error)
	MarkOutboxPublished(ctx context.Context, app, eventID, leaseToken string) error
	ReleaseOutboxForRetry(ctx context.Context, app, eventID, leaseToken string, delay time.Duration) error
	OutboxStats(ctx context.Context, app string) (Stats, error)
}

var _ Store = storage.Store{}

type Config struct {
	App                string
	LeaseDuration      time.Duration
	ClaimTimeout       time.Duration
	PublishTimeout     time.Duration
	MarkTimeout        time.Duration
	PollInterval       time.Duration
	RetryBase          time.Duration
	RetryMax           time.Duration
	BrokerCooldownBase time.Duration
	BrokerCooldownMax  time.Duration
	DrainTimeout       time.Duration
	StatsTimeout       time.Duration
}

func DefaultConfig(app string) Config {
	return Config{
		App: app, LeaseDuration: 15 * time.Second, ClaimTimeout: 2 * time.Second, PublishTimeout: 2 * time.Second,
		MarkTimeout: 2 * time.Second, PollInterval: 250 * time.Millisecond, RetryBase: 500 * time.Millisecond, RetryMax: 30 * time.Second,
		BrokerCooldownBase: 250 * time.Millisecond, BrokerCooldownMax: 2 * time.Second, DrainTimeout: 8 * time.Second,
		StatsTimeout: 500 * time.Millisecond,
	}
}

func (c Config) Validate() error {
	if !appName.MatchString(c.App) {
		return errors.New("invalid outbox app")
	}
	for _, bound := range []struct {
		name            string
		value, min, max time.Duration
	}{
		{"lease duration", c.LeaseDuration, 500 * time.Millisecond, 5 * time.Minute},
		{"claim timeout", c.ClaimTimeout, 100 * time.Millisecond, 30 * time.Second},
		{"publish timeout", c.PublishTimeout, 100 * time.Millisecond, 30 * time.Second},
		{"mark timeout", c.MarkTimeout, 100 * time.Millisecond, 30 * time.Second},
		{"poll interval", c.PollInterval, 10 * time.Millisecond, 30 * time.Second},
		{"retry base", c.RetryBase, 50 * time.Millisecond, time.Minute},
		{"retry max", c.RetryMax, 50 * time.Millisecond, 10 * time.Minute},
		{"broker cooldown base", c.BrokerCooldownBase, 10 * time.Millisecond, 10 * time.Second},
		{"broker cooldown max", c.BrokerCooldownMax, 10 * time.Millisecond, 30 * time.Second},
		{"drain timeout", c.DrainTimeout, time.Second, time.Minute},
		{"stats timeout", c.StatsTimeout, 50 * time.Millisecond, 5 * time.Second},
	} {
		if bound.value < bound.min || bound.value > bound.max {
			return fmt.Errorf("outbox %s out of range", bound.name)
		}
	}
	switch {
	case c.PublishTimeout >= c.LeaseDuration:
		return errors.New("publish timeout must be shorter than lease")
	case c.RetryBase > c.RetryMax:
		return errors.New("retry base exceeds maximum")
	case c.BrokerCooldownBase > c.BrokerCooldownMax:
		return errors.New("broker cooldown base exceeds maximum")
	case c.DrainTimeout < c.PublishTimeout+c.MarkTimeout:
		return errors.New("drain timeout too short for publish and mark")
	}
	return nil
}

type Worker struct {
	// DBStats, when set before serving, exposes database pool gauges on /metrics.
	DBStats func() sql.DBStats

	cfg         Config
	store       Store
	pub         broker.Publisher
	readyDB     func(context.Context) error
	now         func() time.Time
	randFloat64 func() float64
	logger      *slog.Logger
	draining    atomic.Bool

	claims, publishAttempts, publishSuccess, publishErrors, zeroSubPublishes atomic.Uint64
	published, retriesScheduled, leaseRecoveries, markConflicts              atomic.Uint64
	claimErrors, markErrors, retryErrors, storageErrors, invalidEvents       atomic.Uint64
	deliveredSubscribers                                                     atomic.Uint64
	phaseDuration                                                            [phaseCount]metrics.Histogram

	statsMu  sync.Mutex
	inflight *statsRead

	retention                  RetentionConfig
	retentionStore             RetentionStore
	retentionEventsDeleted     atomic.Uint64
	retentionDeliveriesDeleted atomic.Uint64
	retentionSweepErrors       atomic.Uint64
}

type outboxPhase int

const (
	phaseClaim outboxPhase = iota
	phasePublish
	phaseMark
	phaseCount
)

var phaseNames = [phaseCount]string{"claim", "publish", "mark"}

func New(cfg Config, store Store, pub broker.Publisher, readyDB func(context.Context) error) (*Worker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if store == nil || pub == nil || readyDB == nil {
		return nil, errors.New("missing outbox dependency")
	}
	return &Worker{
		cfg: cfg, store: store, pub: pub, readyDB: readyDB,
		now: time.Now, randFloat64: rand.Float64, logger: slog.Default(),
		retention: RetentionConfig{App: cfg.App, SweepInterval: DefaultRetentionSweepInterval, BatchSize: DefaultRetentionBatchSize},
	}, nil
}

func (w *Worker) jitter(limit time.Duration) time.Duration {
	half := limit / 2
	return half + time.Duration(w.randFloat64()*float64(limit-half))
}

func doubleLimit(value, max time.Duration) time.Duration {
	if value >= max-value {
		return max
	}
	return value * 2
}

func (w *Worker) RetryDelay(attempt int64) time.Duration {
	limit := w.cfg.RetryBase
	for attempt > 1 && limit < w.cfg.RetryMax {
		limit = doubleLimit(limit, w.cfg.RetryMax)
		attempt--
	}
	return w.jitter(limit)
}

func wait(ctx context.Context, delay time.Duration) bool {
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return ctx.Err() == nil
	}
}

// Run claims one event at a time. A successful claim transfers responsibility
// even when cancellation races the return of the database operation.
func (w *Worker) Run(ctx context.Context) error {
	stop := context.AfterFunc(ctx, func() { w.draining.Store(true) })
	defer func() { stop(); w.draining.Store(true) }()
	var cooldown time.Duration
	for ctx.Err() == nil {
		// The database can start the lease before the claim response reaches us.
		claimStart := w.now()
		claimBegan := time.Now()
		claimCtx, cancel := context.WithTimeout(ctx, w.cfg.ClaimTimeout)
		ev, err := w.store.ClaimOutboxEvent(claimCtx, w.cfg.App, w.cfg.LeaseDuration)
		cancel()
		w.phaseDuration[phaseClaim].Observe(time.Since(claimBegan))
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			if !errors.Is(err, ErrNoEvent) {
				w.claimErrors.Add(1)
				w.storageFailure("outbox_claim", err)
			}
			wait(ctx, w.cfg.PollInterval)
			continue
		}
		w.claims.Add(1)
		if ev.LeaseExpired {
			w.leaseRecoveries.Add(1)
		}
		switch w.dispatch(ctx, ev, claimStart) {
		case publishFailed:
			if cooldown == 0 {
				cooldown = w.cfg.BrokerCooldownBase
			} else {
				cooldown = doubleLimit(cooldown, w.cfg.BrokerCooldownMax)
			}
			wait(ctx, w.jitter(cooldown))
		case publishAccepted:
			cooldown = 0
		}
	}
	return nil
}

type publishOutcome int

const (
	publishSkipped publishOutcome = iota
	publishFailed
	publishAccepted
)

func (w *Worker) dispatch(parent context.Context, ev Event, claimStart time.Time) publishOutcome {
	// An active lease has a bounded lifetime independent of the claim loop.
	// Both remaining phases share this deadline, including sleeps between marks.
	opCtx, cancel := context.WithTimeout(context.WithoutCancel(parent), w.cfg.DrainTimeout)
	defer cancel()
	if parent.Err() != nil {
		w.release(opCtx, ev, 0)
		return publishSkipped
	}
	channel, payload, err := broker.EncodeHint(ev.ID, ev.EventType, ev.App, ev.Conversation, ev.Sequence, ev.CreatedAt)
	if err != nil || ev.App != w.cfg.App {
		w.invalidEvents.Add(1)
		w.logger.Warn("invalid outbox event", "operation", "outbox_encode", "outcome", "error", "category", "invalid_event")
		w.release(opCtx, ev, 5*time.Minute)
		return publishSkipped
	}
	remaining := w.cfg.LeaseDuration - w.now().Sub(claimStart)
	if remaining <= 0 || parent.Err() != nil {
		w.release(opCtx, ev, 0)
		return publishSkipped
	}
	pubBudget := w.cfg.PublishTimeout
	if remaining < pubBudget {
		pubBudget = remaining
	}
	pubCtx, pubCancel := context.WithTimeout(opCtx, pubBudget)
	w.publishAttempts.Add(1)
	publishBegan := time.Now()
	subs, err := w.pub.Publish(pubCtx, channel, payload)
	pubCancel()
	w.phaseDuration[phasePublish].Observe(time.Since(publishBegan))
	if err != nil {
		w.publishErrors.Add(1)
		w.logFailure("outbox_publish", broker.ErrorCategory(err))
		w.release(opCtx, ev, w.RetryDelay(ev.AttemptCount))
		return publishFailed
	}
	w.publishSuccess.Add(1)
	if subs > 0 {
		w.deliveredSubscribers.Add(uint64(subs))
	}
	if subs == 0 {
		w.zeroSubPublishes.Add(1)
	}
	w.mark(opCtx, ev)
	return publishAccepted
}

func (w *Worker) release(ctx context.Context, ev Event, delay time.Duration) {
	ctx, cancel := context.WithTimeout(ctx, w.cfg.MarkTimeout)
	defer cancel()
	err := w.store.ReleaseOutboxForRetry(ctx, w.cfg.App, ev.ID, ev.LeaseToken, delay)
	switch {
	case err == nil:
		if delay > 0 {
			w.retriesScheduled.Add(1)
		}
	case errors.Is(err, ErrLeaseLost):
		w.markConflicts.Add(1)
	default:
		w.retryErrors.Add(1)
		w.storageFailure("outbox_retry", err)
	}
}

func sqlState(err error) string {
	var pg interface{ SQLState() string }
	if errors.As(err, &pg) {
		if code := pg.SQLState(); sqlStateCode.MatchString(code) {
			return code
		}
	}
	return ""
}

func transient(err error) bool {
	code := sqlState(err)
	return errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) ||
		broker.ErrorCategory(err) == "network_error" || broker.ErrorCategory(err) == "timeout" ||
		strings.HasPrefix(code, "08") || strings.HasPrefix(code, "40") ||
		code == "55P03" || code == "57P01" || code == "57P02" || code == "57P03" || code == "53300"
}

func (w *Worker) mark(ctx context.Context, ev Event) {
	ctx, cancel := context.WithTimeout(ctx, w.cfg.MarkTimeout)
	defer cancel()
	delays := [...]time.Duration{50 * time.Millisecond, 150 * time.Millisecond}
	for attempt := 0; ; attempt++ {
		markBegan := time.Now()
		err := w.store.MarkOutboxPublished(ctx, w.cfg.App, ev.ID, ev.LeaseToken)
		w.phaseDuration[phaseMark].Observe(time.Since(markBegan))
		switch {
		case err == nil:
			w.published.Add(1)
			return
		case errors.Is(err, ErrLeaseLost):
			w.markConflicts.Add(1)
			return
		case ctx.Err() != nil || attempt == len(delays) || !transient(err):
			w.markErrors.Add(1)
			w.storageFailure("outbox_mark", err)
			return
		}
		if !wait(ctx, w.jitter(delays[attempt])) {
			w.markErrors.Add(1)
			w.storageFailure("outbox_mark", ctx.Err())
			return
		}
	}
}

func (w *Worker) logFailure(op, category string) {
	w.logger.Error("outbox operation failed", "operation", op, "outcome", "error", "category", category)
}

func (w *Worker) storageFailure(op string, err error) {
	w.storageErrors.Add(1)
	category := broker.ErrorCategory(err)
	if state := sqlState(err); state != "" {
		category = "sqlstate_" + state
	}
	w.logFailure(op, category)
}

type statsRead struct {
	done  chan struct{}
	stats Stats
	err   error
}

// One bounded query serves all overlapping scrapes. Disconnecting a waiter
// does not interrupt the shared query or keep the disconnected handler alive.
func (w *Worker) stats(ctx context.Context) (Stats, error) {
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	w.statsMu.Lock()
	call := w.inflight
	if call == nil {
		call = &statsRead{done: make(chan struct{})}
		w.inflight = call
		go func() {
			qctx, cancel := context.WithTimeout(context.Background(), w.cfg.StatsTimeout)
			defer cancel()
			call.stats, call.err = w.store.OutboxStats(qctx, w.cfg.App)
			if call.err != nil {
				w.storageFailure("outbox_stats", call.err)
			}
			w.statsMu.Lock()
			w.inflight = nil
			close(call.done)
			w.statsMu.Unlock()
		}()
	}
	w.statsMu.Unlock()
	// Give the shared query context a small scheduling margin over the caller timer
	// so normal query timeouts finish recording storageFailure before returning,
	// while a driver that ignores cancellation still yields 503 promptly.
	timer := time.NewTimer(w.cfg.StatsTimeout + 50*time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return Stats{}, ctx.Err()
	case <-timer.C:
		return Stats{}, context.DeadlineExceeded
	case <-call.done:
		return call.stats, call.err
	}
}

func status(rw http.ResponseWriter, code int, key, value string) {
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(code)
	json.NewEncoder(rw).Encode(map[string]string{key: value})
}

func (w *Worker) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(rw http.ResponseWriter, r *http.Request) { status(rw, 200, "status", "alive") })
	mux.HandleFunc("GET /readyz", func(rw http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if w.draining.Load() || w.readyDB(ctx) != nil || w.pub.Ping(ctx) != nil || ctx.Err() != nil || w.draining.Load() {
			status(rw, 503, "error", "unready")
			return
		}
		status(rw, 200, "status", "ready")
	})
	mux.HandleFunc("GET /metrics", func(rw http.ResponseWriter, r *http.Request) {
		stats, err := w.stats(r.Context())
		if err != nil {
			status(rw, 503, "error", "storage_unavailable")
			return
		}
		rw.Header().Set("Content-Type", "text/plain; version=0.0.4")
		w.writeMetrics(rw, stats)
	})
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(rw, r)
	})
}

func (w *Worker) writeMetrics(out io.Writer, s Stats) {
	write := func(name, kind, help string, value any) {
		name = "messaging_outbox_" + name
		fmt.Fprintf(out, "# HELP %s %s\n# TYPE %s %s\n%s %v\n", name, help, name, kind, name, value)
	}
	write("backlog", "gauge", "Unpublished outbox events.", s.Backlog)
	write("oldest_unpublished_age_seconds", "gauge", "Age of the oldest unpublished event in seconds.", s.OldestUnpublishedAgeSeconds)
	write("active_leases", "gauge", "Unpublished events with active leases.", s.ActiveLeases)
	write("claims_total", "counter", "Events claimed.", w.claims.Load())
	write("publish_attempts_total", "counter", "Calls to publish a hint.", w.publishAttempts.Load())
	write("publish_success_total", "counter", "Hints accepted by the broker.", w.publishSuccess.Load())
	write("publish_errors_total", "counter", "Failed hint publications.", w.publishErrors.Load())
	write("zero_subscriber_publishes_total", "counter", "Hints accepted with zero subscribers.", w.zeroSubPublishes.Load())
	write("published_total", "counter", "Events marked published.", w.published.Load())
	write("retries_scheduled_total", "counter", "Events released with a retry delay.", w.retriesScheduled.Load())
	write("lease_recoveries_total", "counter", "Claims recovering expired leases.", w.leaseRecoveries.Load())
	write("mark_conflicts_total", "counter", "Marks or releases rejected after lease loss.", w.markConflicts.Load())
	write("claim_errors_total", "counter", "Failed claim operations.", w.claimErrors.Load())
	write("mark_errors_total", "counter", "Failed marks after bounded attempts.", w.markErrors.Load())
	write("retry_errors_total", "counter", "Failed retry releases.", w.retryErrors.Load())
	write("storage_errors_total", "counter", "Failed outbox storage operations.", w.storageErrors.Load())
	write("invalid_events_total", "counter", "Claimed events with invalid hint metadata.", w.invalidEvents.Load())
	write("delivered_subscribers_total", "counter", "Total subscriber deliveries reported by broker PUBLISH replies.", w.deliveredSubscribers.Load())
	metrics.WriteHistogram(out, "messaging_outbox_phase_duration_seconds",
		"Outbox phase durations in seconds.", "kind", []metrics.HistogramSeries{
			{Label: phaseNames[phaseClaim], Hist: &w.phaseDuration[phaseClaim]},
			{Label: phaseNames[phasePublish], Hist: &w.phaseDuration[phasePublish]},
			{Label: phaseNames[phaseMark], Hist: &w.phaseDuration[phaseMark]},
		})
	if w.DBStats != nil {
		metrics.WriteDBPool(out, "worker", w.DBStats())
	}
	w.writeRetentionMetrics(out)
}
