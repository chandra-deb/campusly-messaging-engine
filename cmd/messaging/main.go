package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"campusly.dev/messaging/internal/broker"
	"campusly.dev/messaging/internal/edge"
	"campusly.dev/messaging/internal/httpapi"
	"campusly.dev/messaging/internal/identity"
	"campusly.dev/messaging/internal/origin"
	"campusly.dev/messaging/internal/outbox"
	"campusly.dev/messaging/internal/storage"
	"campusly.dev/messaging/migrations"
	"github.com/lib/pq"
)

const (
	defaultMaxOpenConns       = 16
	maxAllowedOpenConns       = 256
	defaultMaxIdleConns       = 4
	defaultConnMaxLifetime    = 30 * time.Minute
	defaultConnMaxIdleTime    = 5 * time.Minute
	defaultWorkerMaxOpenConns = 4
	defaultWorkerMaxIdleConns = 2
	defaultWorkerListenAddr   = "127.0.0.1:8091"
	defaultEdgeMaxOpenConns   = 12
	defaultEdgeMaxIdleConns   = 4
	defaultEdgeWSListenAddr   = "127.0.0.1:8092"
	defaultEdgeOpsListenAddr  = "127.0.0.1:8093"
	defaultSweepMaxBatches    = 100
	maxSweepMaxBatches        = 10000
)

var appIDPattern = regexp.MustCompile("^[A-Za-z0-9._-]{1,128}$")

type configErr string

func (e configErr) Error() string { return string(e) }

type opError struct {
	reason string
	err    error
}

func (e *opError) Error() string { return e.reason }
func (e *opError) Unwrap() error { return e.err }

type poolConfig struct {
	maxOpenConns    int
	maxIdleConns    int
	connMaxLifetime time.Duration
	connMaxIdleTime time.Duration
}

type workerConfig struct {
	listenAddr string
	redis      broker.RedisConfig
	outbox     outbox.Config
	retention  outbox.RetentionConfig
}

type sweepConfig struct {
	app         string
	eventTTL    time.Duration
	deliveryTTL time.Duration
	batchSize   int
	maxBatches  int
}

type sweepSummary struct {
	EventsDeleted     int64 `json:"events_deleted"`
	DeliveriesDeleted int64 `json:"deliveries_deleted"`
	TrimSeq           int64 `json:"trim_seq"`
}

type sweepStore interface {
	SweepDurableEvents(ctx context.Context, app string, retention time.Duration, batchSize int) (int64, int64, error)
	SweepTerminalDeliveries(ctx context.Context, app string, retention time.Duration, batchSize int) (int64, error)
}

type edgeConfig struct {
	wsListenAddr       string
	opsListenAddr      string
	redis              broker.RedisConfig
	edge               edge.Config
	issuer             string
	publicKeysFile     string
	brokerPingInterval time.Duration
	brokerPongTimeout  time.Duration
}

func validateDSN(dsn string) error {
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Hostname() == "" || len(u.Path) <= 1 || strings.Trim(u.Path, "/") == "" {
		return configErr("invalid messaging database URL")
	}
	return nil
}

func parsePoolConfig(getenv func(string) string) (poolConfig, error) {
	return parsePoolConfigWithDefaults(getenv, defaultMaxOpenConns, defaultMaxIdleConns)
}

func parsePoolConfigWithDefaults(getenv func(string) string, defaultOpen, defaultIdle int) (poolConfig, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	cfg := poolConfig{
		maxOpenConns:    defaultOpen,
		maxIdleConns:    defaultIdle,
		connMaxLifetime: defaultConnMaxLifetime,
		connMaxIdleTime: defaultConnMaxIdleTime,
	}
	if raw := getenv("DB_MAX_OPEN_CONNS"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > maxAllowedOpenConns {
			return poolConfig{}, configErr("invalid DB_MAX_OPEN_CONNS")
		}
		cfg.maxOpenConns = v
	}
	if raw := getenv("DB_MAX_IDLE_CONNS"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 0 || v > cfg.maxOpenConns {
			return poolConfig{}, configErr("invalid DB_MAX_IDLE_CONNS")
		}
		cfg.maxIdleConns = v
	} else if cfg.maxIdleConns > cfg.maxOpenConns {
		cfg.maxIdleConns = cfg.maxOpenConns
	}
	if raw := getenv("DB_CONN_MAX_LIFETIME"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return poolConfig{}, configErr("invalid DB_CONN_MAX_LIFETIME")
		}
		cfg.connMaxLifetime = d
	}
	if raw := getenv("DB_CONN_MAX_IDLE_TIME"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return poolConfig{}, configErr("invalid DB_CONN_MAX_IDLE_TIME")
		}
		cfg.connMaxIdleTime = d
	}
	return cfg, nil
}

func parseWorkerConfig(getenv func(string) string) (workerConfig, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	listenAddr := getenv("LISTEN_ADDR")
	if listenAddr == "" {
		listenAddr = defaultWorkerListenAddr
	}
	if err := validateListenAddr(listenAddr); err != nil {
		return workerConfig{}, err
	}

	redisCfg, err := broker.ParseRedisURL(getenv("REDIS_URL"))
	if err != nil {
		return workerConfig{}, configErr("invalid messaging redis URL")
	}

	app := getenv("APP_ID")
	if !appIDPattern.MatchString(app) {
		return workerConfig{}, configErr("invalid messaging app ID")
	}
	outboxCfg := outbox.DefaultConfig(app)
	for _, override := range []struct {
		env    string
		target *time.Duration
	}{
		{"OUTBOX_LEASE_DURATION", &outboxCfg.LeaseDuration},
		{"OUTBOX_CLAIM_TIMEOUT", &outboxCfg.ClaimTimeout},
		{"OUTBOX_PUBLISH_TIMEOUT", &outboxCfg.PublishTimeout},
		{"OUTBOX_MARK_TIMEOUT", &outboxCfg.MarkTimeout},
		{"OUTBOX_POLL_INTERVAL", &outboxCfg.PollInterval},
		{"OUTBOX_RETRY_BASE", &outboxCfg.RetryBase},
		{"OUTBOX_RETRY_MAX", &outboxCfg.RetryMax},
		{"OUTBOX_BROKER_COOLDOWN_BASE", &outboxCfg.BrokerCooldownBase},
		{"OUTBOX_BROKER_COOLDOWN_MAX", &outboxCfg.BrokerCooldownMax},
		{"OUTBOX_DRAIN_TIMEOUT", &outboxCfg.DrainTimeout},
		{"OUTBOX_STATS_TIMEOUT", &outboxCfg.StatsTimeout},
	} {
		raw := getenv(override.env)
		if raw == "" {
			continue
		}
		d, err := time.ParseDuration(raw)
		if err != nil {
			return workerConfig{}, configErr("invalid " + override.env)
		}
		*override.target = d
	}
	if err := outboxCfg.Validate(); err != nil {
		return workerConfig{}, configErr("invalid outbox worker configuration")
	}
	retentionCfg, err := parseRetentionConfig(getenv, app)
	if err != nil {
		return workerConfig{}, err
	}
	return workerConfig{listenAddr: listenAddr, redis: redisCfg, outbox: outboxCfg, retention: retentionCfg}, nil
}

func parseRetentionDuration(raw, envName string) (time.Duration, error) {
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 || (d > 0 && d.Microseconds() <= 0) {
		return 0, configErr("invalid " + envName)
	}
	return d, nil
}

func parseRetentionBatchSize(raw string) (int, error) {
	v, err := strconv.Atoi(raw)
	if err != nil || v < 1 || v > outbox.MaxRetentionBatchSize {
		return 0, configErr("invalid EVENT_RETENTION_BATCH_SIZE")
	}
	return v, nil
}

func parseRetentionConfig(getenv func(string) string, app string) (outbox.RetentionConfig, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	cfg := outbox.DefaultRetentionConfig(app)
	if raw := getenv("EVENT_RETENTION_TTL"); raw != "" {
		d, err := parseRetentionDuration(raw, "EVENT_RETENTION_TTL")
		if err != nil {
			return outbox.RetentionConfig{}, err
		}
		cfg.EventTTL = d
	}
	if raw := getenv("DELIVERY_RETENTION_TTL"); raw != "" {
		d, err := parseRetentionDuration(raw, "DELIVERY_RETENTION_TTL")
		if err != nil {
			return outbox.RetentionConfig{}, err
		}
		cfg.DeliveryTTL = d
	}
	if raw := getenv("EVENT_RETENTION_SWEEP_INTERVAL"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			return outbox.RetentionConfig{}, configErr("invalid EVENT_RETENTION_SWEEP_INTERVAL")
		}
		cfg.SweepInterval = d
	}
	if raw := getenv("EVENT_RETENTION_BATCH_SIZE"); raw != "" {
		v, err := parseRetentionBatchSize(raw)
		if err != nil {
			return outbox.RetentionConfig{}, err
		}
		cfg.BatchSize = v
	}
	if err := cfg.Validate(); err != nil {
		if cfg.Enabled() && cfg.SweepInterval < outbox.MinRetentionSweepInterval {
			return outbox.RetentionConfig{}, configErr("invalid EVENT_RETENTION_SWEEP_INTERVAL")
		}
		return outbox.RetentionConfig{}, configErr("invalid retention configuration")
	}
	return cfg, nil
}

func parseSweepConfig(getenv func(string) string, args []string) (sweepConfig, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	app := getenv("APP_ID")
	if !appIDPattern.MatchString(app) {
		return sweepConfig{}, configErr("invalid messaging app ID")
	}
	cfg := sweepConfig{
		app:         app,
		eventTTL:    outbox.DefaultEventRetentionTTL,
		deliveryTTL: outbox.DefaultDeliveryRetentionTTL,
		batchSize:   outbox.DefaultRetentionBatchSize,
		maxBatches:  defaultSweepMaxBatches,
	}
	if raw := getenv("EVENT_RETENTION_TTL"); raw != "" {
		d, err := parseRetentionDuration(raw, "EVENT_RETENTION_TTL")
		if err != nil {
			return sweepConfig{}, err
		}
		cfg.eventTTL = d
	}
	if raw := getenv("DELIVERY_RETENTION_TTL"); raw != "" {
		d, err := parseRetentionDuration(raw, "DELIVERY_RETENTION_TTL")
		if err != nil {
			return sweepConfig{}, err
		}
		cfg.deliveryTTL = d
	}
	if raw := getenv("EVENT_RETENTION_BATCH_SIZE"); raw != "" {
		v, err := parseRetentionBatchSize(raw)
		if err != nil {
			return sweepConfig{}, err
		}
		cfg.batchSize = v
	}
	if raw := getenv("EVENT_RETENTION_MAX_BATCHES"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > maxSweepMaxBatches {
			return sweepConfig{}, configErr("invalid EVENT_RETENTION_MAX_BATCHES")
		}
		cfg.maxBatches = v
	}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		var raw string
		switch {
		case arg == "-max-batches" || arg == "--max-batches":
			if i+1 >= len(args) {
				return sweepConfig{}, configErr("invalid EVENT_RETENTION_MAX_BATCHES")
			}
			i++
			raw = args[i]
		case strings.HasPrefix(arg, "-max-batches="):
			raw = strings.TrimPrefix(arg, "-max-batches=")
		case strings.HasPrefix(arg, "--max-batches="):
			raw = strings.TrimPrefix(arg, "--max-batches=")
		default:
			return sweepConfig{}, configErr("unknown command")
		}
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > maxSweepMaxBatches {
			return sweepConfig{}, configErr("invalid EVENT_RETENTION_MAX_BATCHES")
		}
		cfg.maxBatches = v
	}
	return cfg, nil
}

// canonicalListenHost lowercases the host and canonicalizes IP literals so
// equal bind addresses compare equal. An empty, 0.0.0.0 or :: host means every
// interface. Resolution-dependent DNS aliases are deliberately not compared.
func canonicalListenHost(host string) (string, bool) {
	host = strings.ToLower(host)
	if host == "" {
		return "", true
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		ip = ip.Unmap()
		if ip.IsUnspecified() {
			return "", true
		}
		return ip.String(), false
	}
	return strings.TrimSuffix(host, "."), false
}

func listenAddrsConflict(first, second string) bool {
	firstHost, firstPort, firstErr := net.SplitHostPort(first)
	secondHost, secondPort, secondErr := net.SplitHostPort(second)
	if firstErr != nil || secondErr != nil || firstPort != secondPort {
		return false
	}
	firstKey, firstWildcard := canonicalListenHost(firstHost)
	secondKey, secondWildcard := canonicalListenHost(secondHost)
	return firstWildcard || secondWildcard || firstKey == secondKey
}

func parseEdgeConfig(getenv func(string) string) (edgeConfig, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	wsListenAddr := getenv("WS_LISTEN_ADDR")
	if wsListenAddr == "" {
		wsListenAddr = defaultEdgeWSListenAddr
	}
	if err := validateListenAddr(wsListenAddr); err != nil {
		return edgeConfig{}, err
	}
	opsListenAddr := getenv("OPS_LISTEN_ADDR")
	if opsListenAddr == "" {
		opsListenAddr = defaultEdgeOpsListenAddr
	}
	if err := validateListenAddr(opsListenAddr); err != nil {
		return edgeConfig{}, err
	}
	if listenAddrsConflict(wsListenAddr, opsListenAddr) {
		return edgeConfig{}, configErr("invalid edge listen addresses")
	}

	redisCfg, err := broker.ParseRedisURL(getenv("REDIS_URL"))
	if err != nil {
		return edgeConfig{}, configErr("invalid messaging redis URL")
	}

	app := getenv("APP_ID")
	if !appIDPattern.MatchString(app) {
		return edgeConfig{}, configErr("invalid messaging app ID")
	}
	edgeCfg := edge.DefaultConfig(app)
	origins, err := edge.ParseAllowedOrigins(getenv("WS_ALLOWED_ORIGINS"))
	if err != nil {
		return edgeConfig{}, configErr("invalid WS_ALLOWED_ORIGINS")
	}
	edgeCfg.AllowedOrigins = origins
	for _, override := range []struct {
		env    string
		target *int
	}{
		{"WS_MAX_CONNECTIONS", &edgeCfg.MaxConnections},
		{"WS_MAX_PENDING_ADMISSIONS", &edgeCfg.MaxPendingAdmissions},
		{"WS_MAX_QUEUE_HINTS", &edgeCfg.MaxQueueHints},
		{"WS_MAX_QUEUE_BYTES", &edgeCfg.MaxQueueBytes},
	} {
		raw := getenv(override.env)
		if raw == "" {
			continue
		}
		v, err := strconv.Atoi(raw)
		if err != nil {
			return edgeConfig{}, configErr("invalid " + override.env)
		}
		*override.target = v
	}
	for _, override := range []struct {
		env    string
		target *time.Duration
	}{
		{"WS_ADMISSION_TIMEOUT", &edgeCfg.AdmissionTimeout},
		{"WS_REVALIDATION_INTERVAL", &edgeCfg.RevalidationInterval},
		{"WS_REVALIDATION_TIMEOUT", &edgeCfg.RevalidationTimeout},
		{"WS_SUBSCRIBE_TIMEOUT", &edgeCfg.SubscribeTimeout},
		{"WS_WRITE_TIMEOUT", &edgeCfg.WriteTimeout},
		{"WS_PING_INTERVAL", &edgeCfg.PingInterval},
		{"WS_PONG_TIMEOUT", &edgeCfg.PongTimeout},
		{"WS_DRAIN_TIMEOUT", &edgeCfg.DrainTimeout},
		{"WS_READY_TIMEOUT", &edgeCfg.ReadyTimeout},
	} {
		raw := getenv(override.env)
		if raw == "" {
			continue
		}
		d, err := time.ParseDuration(raw)
		if err != nil {
			return edgeConfig{}, configErr("invalid " + override.env)
		}
		*override.target = d
	}
	if err := edgeCfg.Validate(); err != nil {
		return edgeConfig{}, configErr("invalid edge configuration")
	}

	brokerPingInterval := 15 * time.Second
	if raw := getenv("WS_BROKER_PING_INTERVAL"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 100*time.Millisecond || d > 5*time.Minute {
			return edgeConfig{}, configErr("invalid WS_BROKER_PING_INTERVAL")
		}
		brokerPingInterval = d
	}
	brokerPongTimeout := 5 * time.Second
	if raw := getenv("WS_BROKER_PONG_TIMEOUT"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 100*time.Millisecond || d > 60*time.Second {
			return edgeConfig{}, configErr("invalid WS_BROKER_PONG_TIMEOUT")
		}
		brokerPongTimeout = d
	}

	return edgeConfig{
		wsListenAddr:       wsListenAddr,
		opsListenAddr:      opsListenAddr,
		redis:              redisCfg,
		edge:               edgeCfg,
		issuer:             getenv("TOKEN_ISSUER"),
		publicKeysFile:     getenv("PUBLIC_KEYS_FILE"),
		brokerPingInterval: brokerPingInterval,
		brokerPongTimeout:  brokerPongTimeout,
	}, nil
}

func validateListenAddr(addr string) error {
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return configErr("invalid listen address")
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return configErr("invalid listen address")
	}
	return nil
}

func parseAPIAllowedOrigins(getenv func(string) string) ([]string, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	origins, err := origin.ParseAllowedOrigins(getenv("CORS_ALLOWED_ORIGINS"))
	if err != nil {
		return nil, configErr("invalid CORS_ALLOWED_ORIGINS")
	}
	return origins, nil
}

func errorCategory(err error) string {
	if err == nil {
		return ""
	}
	var cfgErr configErr
	if errors.As(err, &cfgErr) {
		return "config_error"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if errors.Is(err, migrations.ErrUnsupportedSchema) {
		return "unsupported_schema"
	}
	if errors.Is(err, migrations.ErrChecksumMismatch) {
		return "checksum_mismatch"
	}
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && pqErr.Code != "" {
		return "sqlstate_" + string(pqErr.Code)
	}
	if cat := broker.ErrorCategory(err); cat != "" && cat != "internal_error" {
		return cat
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return "timeout"
		}
		return "network_error"
	}
	var dnsErr *net.DNSError
	var opErr *net.OpError
	if errors.As(err, &dnsErr) || errors.As(err, &opErr) {
		return "network_error"
	}
	return "internal_error"
}

func errorLogAttrs(err error) []any {
	if err == nil {
		return nil
	}
	attrs := []any{
		"reason", err.Error(),
		"category", errorCategory(err),
	}
	var schemaErr *migrations.SchemaVersionError
	if errors.As(err, &schemaErr) {
		attrs = append(attrs, "migration_version", schemaErr.Version)
	}
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		if pqErr.Code != "" {
			attrs = append(attrs, "sqlstate", string(pqErr.Code))
		}
		if pqErr.Table != "" {
			attrs = append(attrs, "table", pqErr.Table)
		}
		if pqErr.Constraint != "" {
			attrs = append(attrs, "constraint", pqErr.Constraint)
		}
	}
	return attrs
}

func waitWorker(done <-chan error, limit time.Duration) (bool, error) {
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case err := <-done:
		return true, err
	case <-timer.C:
		return false, nil
	}
}

func runWorker(ctx context.Context, db *sql.DB, getenv func(string) string) error {
	wcfg, err := parseWorkerConfig(getenv)
	if err != nil {
		return err
	}

	startupCtx, startupCancel := context.WithTimeout(ctx, 10*time.Second)
	err = migrations.CheckCompatibility(startupCtx, db)
	startupCancel()
	if err != nil {
		return &opError{reason: "database compatibility check failed", err: err}
	}

	pub, err := broker.NewRedisClient(wcfg.redis)
	if err != nil {
		return &opError{reason: "redis client initialization failed", err: err}
	}
	defer pub.Close()

	worker, err := outbox.New(wcfg.outbox, storage.Store{DB: db}, pub, func(ctx context.Context) error {
		return migrations.CheckCompatibility(ctx, db)
	})
	if err != nil {
		return &opError{reason: "outbox worker initialization failed", err: err}
	}
	worker.DBStats = db.Stats
	if err := worker.SetRetentionConfig(wcfg.retention); err != nil {
		return &opError{reason: "retention worker initialization failed", err: err}
	}

	srv := &http.Server{
		Addr:              wcfg.listenAddr,
		Handler:           worker.Handler(),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       8 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       45 * time.Second,
		MaxHeaderBytes:    16384,
	}
	listener, err := net.Listen("tcp", wcfg.listenAddr)
	if err != nil {
		return &opError{reason: "worker listen failed", err: err}
	}

	workerCtx, workerCancel := context.WithCancel(ctx)
	defer workerCancel()
	workerDone := make(chan error, 1)
	go func() { workerDone <- worker.Run(workerCtx) }()
	retentionDone := make(chan error, 1)
	go func() { retentionDone <- worker.RunRetention(workerCtx) }()
	srvDone := make(chan error, 1)
	go func() { srvDone <- srv.Serve(listener) }()
	slog.Info("messaging worker listening", "address", wcfg.listenAddr)

	waitLoops := func() error {
		budget := wcfg.outbox.DrainTimeout + time.Second
		if budget < 2*time.Second {
			budget = 2 * time.Second
		}
		timer := time.NewTimer(budget)
		defer timer.Stop()
		var workerErr, retentionErr error
		var workerFinished, retentionFinished bool
		for !workerFinished || !retentionFinished {
			select {
			case err := <-workerDone:
				workerErr = err
				workerFinished = true
			case err := <-retentionDone:
				retentionErr = err
				retentionFinished = true
			case <-timer.C:
				if !workerFinished {
					return &opError{reason: "worker drain timed out", err: context.DeadlineExceeded}
				}
				return &opError{reason: "retention drain timed out", err: context.DeadlineExceeded}
			}
		}
		if workerErr != nil {
			return &opError{reason: "worker loop failed", err: workerErr}
		}
		if retentionErr != nil {
			return &opError{reason: "retention loop failed", err: retentionErr}
		}
		return nil
	}

	select {
	case <-ctx.Done():
		workerCancel()
		drain, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		shutErr := srv.Shutdown(drain)
		if shutErr != nil {
			_ = srv.Close()
		}
		loopErr := waitLoops()
		if shutErr != nil {
			return &opError{reason: "worker shutdown failed", err: shutErr}
		}
		return loopErr
	case err = <-srvDone:
		workerCancel()
		loopErr := waitLoops()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return &opError{reason: "worker server failed", err: err}
		}
		return loopErr
	}
}

type edgeSubscriber struct {
	client       *broker.RedisClient
	pingInterval time.Duration
	pongTimeout  time.Duration
}

var _ edge.Subscriber = edgeSubscriber{}

func (s edgeSubscriber) Subscribe(ctx context.Context, channel string) (broker.Subscription, error) {
	return s.client.SubscribeWithKeepalive(ctx, channel, s.pingInterval, s.pongTimeout)
}

func (s edgeSubscriber) CheckSubscribe(ctx context.Context, app string) error {
	return s.client.CheckSubscribe(ctx, app)
}

func runEdge(ctx context.Context, db *sql.DB, getenv func(string) string) error {
	ecfg, err := parseEdgeConfig(getenv)
	if err != nil {
		return err
	}

	auth, err := identity.Load(ecfg.issuer, ecfg.edge.App, ecfg.publicKeysFile)
	if err != nil {
		return configErr("invalid verification configuration")
	}

	startupCtx, startupCancel := context.WithTimeout(ctx, 10*time.Second)
	err = migrations.CheckCompatibility(startupCtx, db)
	startupCancel()
	if err != nil {
		return &opError{reason: "database compatibility check failed", err: err}
	}

	redisClient, err := broker.NewRedisClient(ecfg.redis)
	if err != nil {
		return &opError{reason: "redis client initialization failed", err: err}
	}
	defer redisClient.Close()

	srvEngine, err := edge.New(ecfg.edge, auth, storage.Store{DB: db}, edgeSubscriber{
		client:       redisClient,
		pingInterval: ecfg.brokerPingInterval,
		pongTimeout:  ecfg.brokerPongTimeout,
	}, func(ctx context.Context) error {
		return migrations.CheckCompatibility(ctx, db)
	})
	if err != nil {
		return &opError{reason: "edge initialization failed", err: err}
	}
	srvEngine.DBStats = db.Stats

	// Long-lived hijacked WebSockets manage their own per-frame deadlines, so
	// the WS server has no overall read or write timeout; ReadHeaderTimeout
	// still bounds slowloris handshakes.
	wsSrv := &http.Server{
		Addr:              ecfg.wsListenAddr,
		Handler:           srvEngine.WSHandler(),
		ReadHeaderTimeout: 3 * time.Second,
		MaxHeaderBytes:    16384,
		IdleTimeout:       45 * time.Second,
	}
	opsSrv := &http.Server{
		Addr:              ecfg.opsListenAddr,
		Handler:           srvEngine.OpsHandler(),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       8 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       45 * time.Second,
		MaxHeaderBytes:    16384,
	}

	wsListener, err := net.Listen("tcp", ecfg.wsListenAddr)
	if err != nil {
		return &opError{reason: "edge websocket listen failed", err: err}
	}
	opsListener, err := net.Listen("tcp", ecfg.opsListenAddr)
	if err != nil {
		_ = wsListener.Close()
		return &opError{reason: "edge operations listen failed", err: err}
	}

	wsDone := make(chan error, 1)
	opsDone := make(chan error, 1)
	go func() { wsDone <- wsSrv.Serve(wsListener) }()
	go func() { opsDone <- opsSrv.Serve(opsListener) }()
	slog.Info("messaging edge listening", "ws_address", ecfg.wsListenAddr, "ops_address", ecfg.opsListenAddr)

	var wsErr, opsErr error
	select {
	case <-ctx.Done():
	case wsErr = <-wsDone:
	case opsErr = <-opsDone:
	}

	// Stop accepting new WS upgrades concurrently with Drain so /readyz flips
	// to 503 immediately on signal even if a non-upgraded HTTP request stalls.
	wsShutDone := make(chan error, 1)
	go func() {
		wsShutCtx, wsShutCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer wsShutCancel()
		err := wsSrv.Shutdown(wsShutCtx)
		if err != nil {
			_ = wsSrv.Close()
		}
		wsShutDone <- err
	}()

	drainCtx, drainCancel := context.WithTimeout(context.Background(), ecfg.edge.DrainTimeout+time.Second)
	drainErr := srvEngine.Drain(drainCtx)
	drainCancel()
	wsShutErr := <-wsShutDone

	// Close operations last so /readyz and /metrics stay observable through
	// the drain, including the recorded messaging_ws_drain_seconds gauge.
	opsShutCtx, opsShutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	opsShutdownErr := opsSrv.Shutdown(opsShutCtx)
	if opsShutdownErr != nil {
		_ = opsSrv.Close()
	}
	opsShutCancel()

	switch {
	case wsErr != nil && !errors.Is(wsErr, http.ErrServerClosed):
		return &opError{reason: "edge websocket server failed", err: wsErr}
	case opsErr != nil && !errors.Is(opsErr, http.ErrServerClosed):
		return &opError{reason: "edge operations server failed", err: opsErr}
	case drainErr != nil:
		return &opError{reason: "edge drain failed", err: drainErr}
	case wsShutErr != nil:
		return &opError{reason: "edge websocket shutdown failed", err: wsShutErr}
	case opsShutdownErr != nil:
		return &opError{reason: "edge operations shutdown failed", err: opsShutdownErr}
	}
	return nil
}

func runSweepBatches(ctx context.Context, cfg sweepConfig, store sweepStore, out io.Writer) error {
	summary := sweepSummary{}
	const batchTimeout = 30 * time.Second
	if cfg.eventTTL > 0 {
		for batch := 0; batch < cfg.maxBatches; batch++ {
			bctx, cancel := context.WithTimeout(ctx, batchTimeout)
			deleted, trimSeq, err := store.SweepDurableEvents(bctx, cfg.app, cfg.eventTTL, cfg.batchSize)
			cancel()
			if err != nil {
				return &opError{reason: "event retention sweep failed", err: err}
			}
			summary.EventsDeleted += deleted
			summary.TrimSeq = trimSeq
			if deleted < int64(cfg.batchSize) {
				break
			}
		}
	}
	if cfg.deliveryTTL > 0 {
		for batch := 0; batch < cfg.maxBatches; batch++ {
			bctx, cancel := context.WithTimeout(ctx, batchTimeout)
			deleted, err := store.SweepTerminalDeliveries(bctx, cfg.app, cfg.deliveryTTL, cfg.batchSize)
			cancel()
			if err != nil {
				return &opError{reason: "delivery retention sweep failed", err: err}
			}
			summary.DeliveriesDeleted += deleted
			if deleted < int64(cfg.batchSize) {
				break
			}
		}
	}
	return json.NewEncoder(out).Encode(summary)
}

func runSweep(ctx context.Context, db *sql.DB, getenv func(string) string, args []string, out io.Writer) error {
	cfg, err := parseSweepConfig(getenv, args)
	if err != nil {
		return err
	}
	startupCtx, startupCancel := context.WithTimeout(ctx, 10*time.Second)
	err = migrations.CheckCompatibility(startupCtx, db)
	startupCancel()
	if err != nil {
		return &opError{reason: "database compatibility check failed", err: err}
	}
	return runSweepBatches(ctx, cfg, storage.Store{DB: db}, out)
}

func run() error {
	dsn := os.Getenv("DATABASE_URL")
	if err := validateDSN(dsn); err != nil {
		return err
	}
	workerMode := len(os.Args) == 2 && os.Args[1] == "worker"
	edgeMode := len(os.Args) == 2 && os.Args[1] == "edge"
	sweepMode := len(os.Args) >= 2 && os.Args[1] == "sweep"
	defaultOpen, defaultIdle := defaultMaxOpenConns, defaultMaxIdleConns
	switch {
	case workerMode:
		defaultOpen, defaultIdle = defaultWorkerMaxOpenConns, defaultWorkerMaxIdleConns
	case edgeMode:
		defaultOpen, defaultIdle = defaultEdgeMaxOpenConns, defaultEdgeMaxIdleConns
	case sweepMode:
		defaultOpen, defaultIdle = defaultWorkerMaxOpenConns, defaultWorkerMaxIdleConns
	}
	poolCfg, err := parsePoolConfigWithDefaults(os.Getenv, defaultOpen, defaultIdle)
	if err != nil {
		return err
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return configErr("database configuration failed")
	}
	defer db.Close()
	db.SetMaxOpenConns(poolCfg.maxOpenConns)
	db.SetMaxIdleConns(poolCfg.maxIdleConns)
	db.SetConnMaxLifetime(poolCfg.connMaxLifetime)
	db.SetConnMaxIdleTime(poolCfg.connMaxIdleTime)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if workerMode {
		return runWorker(ctx, db, os.Getenv)
	}
	if edgeMode {
		return runEdge(ctx, db, os.Getenv)
	}
	if sweepMode {
		return runSweep(ctx, db, os.Getenv, os.Args[2:], os.Stdout)
	}
	if len(os.Args) == 2 && os.Args[1] == "migrate" {
		t, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if err = migrations.Apply(t, db); err != nil {
			return &opError{reason: "messaging migration failed", err: err}
		}
		return nil
	}
	if len(os.Args) != 1 {
		return configErr("unknown command")
	}

	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8090"
	}
	if err := validateListenAddr(addr); err != nil {
		return err
	}

	allowedOrigins, err := parseAPIAllowedOrigins(os.Getenv)
	if err != nil {
		return err
	}

	auth, err := identity.Load(os.Getenv("TOKEN_ISSUER"), os.Getenv("APP_ID"), os.Getenv("PUBLIC_KEYS_FILE"))
	if err != nil {
		return configErr("invalid verification configuration")
	}

	startupCtx, startupCancel := context.WithTimeout(ctx, 10*time.Second)
	err = migrations.CheckCompatibility(startupCtx, db)
	startupCancel()
	if err != nil {
		return &opError{reason: "database compatibility check failed", err: err}
	}

	store := storage.Store{DB: db}
	app := os.Getenv("APP_ID")
	api := httpapi.API{
		Store: store,
		ReadyCheck: func(ctx context.Context) error {
			return migrations.CheckCompatibility(ctx, db)
		},
		Auth:           auth,
		AllowedOrigins: allowedOrigins,
		DBStats:        db.Stats,
		ConsumerStatsFunc: func(ctx context.Context) (storage.ConsumerStats, error) {
			return store.ConsumerStats(ctx, app)
		},
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       8 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       45 * time.Second,
		MaxHeaderBytes:    16384,
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return &opError{reason: "listen failed", err: err}
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	slog.Info("messaging listening", "address", addr)
	select {
	case err = <-done:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return &opError{reason: "server failed", err: err}
		}
		return nil
	case <-ctx.Done():
	}
	drain, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := srv.Shutdown(drain); err != nil {
		return &opError{reason: "shutdown failed", err: err}
	}
	return nil
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	if err := run(); err != nil {
		slog.Error("messaging stopped", errorLogAttrs(err)...)
		os.Exit(1)
	}
}
