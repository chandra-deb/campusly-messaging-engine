package main

import (
	"campusly.dev/messaging/internal/httpapi"
	"campusly.dev/messaging/internal/identity"
	"campusly.dev/messaging/internal/storage"
	"campusly.dev/messaging/migrations"
	"context"
	"database/sql"
	"errors"
	"fmt"
	_ "github.com/lib/pq"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

func run() error {
	dsn := os.Getenv("DATABASE_URL")
	u, err := url.Parse(dsn)
	if err != nil || u.Scheme != "postgres" || u.Hostname() == "" || len(u.Path) <= 1 {
		return errors.New("invalid messaging database URL")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return errors.New("database configuration failed")
	}
	defer db.Close()
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) == 2 && os.Args[1] == "migrate" {
		t, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if err = migrations.Apply(t, db); err != nil {
			return errors.New("messaging migration failed")
		}
		return nil
	}
	if len(os.Args) != 1 {
		return errors.New("unknown command")
	}
	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8090"
	}
	_, p, err := net.SplitHostPort(addr)
	port, e := strconv.Atoi(p)
	if err != nil || e != nil || port < 1 || port > 65535 {
		return errors.New("invalid listen address")
	}
	auth, err := identity.Load(os.Getenv("TOKEN_ISSUER"), os.Getenv("APP_ID"), os.Getenv("PUBLIC_KEYS_FILE"))
	if err != nil {
		return errors.New("invalid verification configuration")
	}
	api := httpapi.API{Store: storage.Store{DB: db}, Auth: auth}
	srv := &http.Server{Addr: addr, Handler: api.Handler(), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 8 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 45 * time.Second, MaxHeaderBytes: 16384}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	slog.Info("messaging listening", "address", addr)
	select {
	case err = <-done:
		return err
	case <-ctx.Done():
	}
	drain, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	return srv.Shutdown(drain)
}
func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	if err := run(); err != nil {
		slog.Error("messaging stopped", "reason", err.Error())
		os.Exit(1)
	}
}
