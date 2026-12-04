package main

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"campusly.dev/messaging/internal/httpapi"
	"campusly.dev/messaging/internal/identity"
	"campusly.dev/messaging/internal/storage"
	"campusly.dev/messaging/migrations"
	"github.com/lib/pq"
)

const (
	defaultMaxOpenConns    = 16
	maxAllowedOpenConns    = 256
	defaultMaxIdleConns    = 4
	defaultConnMaxLifetime = 30 * time.Minute
	defaultConnMaxIdleTime = 5 * time.Minute
)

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

func validateDSN(dsn string) error {
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Hostname() == "" || len(u.Path) <= 1 || strings.Trim(u.Path, "/") == "" {
		return configErr("invalid messaging database URL")
	}
	return nil
}

func parsePoolConfig(getenv func(string) string) (poolConfig, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	cfg := poolConfig{
		maxOpenConns:    defaultMaxOpenConns,
		maxIdleConns:    defaultMaxIdleConns,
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

func run() error {
	dsn := os.Getenv("DATABASE_URL")
	if err := validateDSN(dsn); err != nil {
		return err
	}
	poolCfg, err := parsePoolConfig(os.Getenv)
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

	api := httpapi.API{
		Store: storage.Store{DB: db},
		ReadyCheck: func(ctx context.Context) error {
			return migrations.CheckCompatibility(ctx, db)
		},
		Auth: auth,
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
