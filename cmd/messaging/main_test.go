package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"campusly.dev/messaging/internal/broker"
	"campusly.dev/messaging/internal/edge"
	"campusly.dev/messaging/internal/outbox"
	"campusly.dev/messaging/migrations"
	"github.com/lib/pq"
)

func TestValidateDSN(t *testing.T) {
	tests := []struct {
		name    string
		dsn     string
		wantErr bool
	}{
		{name: "postgres_scheme", dsn: "postgres://user:secretpass@localhost:5432/messaging?sslmode=disable", wantErr: false},
		{name: "postgresql_scheme", dsn: "postgresql://user:secretpass@db.internal:5432/messaging", wantErr: false},
		{name: "ipv6_host", dsn: "postgres://user:pass@[::1]:5432/messaging", wantErr: false},
		{name: "empty", dsn: "", wantErr: true},
		{name: "invalid_scheme", dsn: "http://user:secretpass@localhost:5432/messaging", wantErr: true},
		{name: "mysql_scheme", dsn: "mysql://user:secretpass@localhost:3306/messaging", wantErr: true},
		{name: "missing_host", dsn: "postgres:///messaging", wantErr: true},
		{name: "missing_host_with_port", dsn: "postgres://:5432/messaging", wantErr: true},
		{name: "missing_db_no_slash", dsn: "postgres://user:secretpass@localhost:5432", wantErr: true},
		{name: "missing_db_root_slash", dsn: "postgres://user:secretpass@localhost:5432/", wantErr: true},
		{name: "missing_db_double_slash", dsn: "postgres://user:secretpass@localhost:5432//", wantErr: true},
		{name: "malformed_url", dsn: "postgres://user:secretpass@[::1/messaging", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateDSN(tc.dsn)
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateDSN(%q) err = %v, wantErr = %v", tc.dsn, err, tc.wantErr)
			}
			if err != nil {
				if strings.Contains(err.Error(), "secretpass") || strings.Contains(err.Error(), "localhost") {
					t.Fatalf("validateDSN error leaked DSN details: %q", err.Error())
				}
				if got := errorCategory(err); got != "config_error" {
					t.Fatalf("errorCategory(err) = %q, want config_error", got)
				}
			}
		})
	}
}

func TestParsePoolConfig(t *testing.T) {
	mapEnv := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}

	t.Run("defaults", func(t *testing.T) {
		cfg, err := parsePoolConfig(mapEnv(nil))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.maxOpenConns != 16 || cfg.maxIdleConns != 4 || cfg.connMaxLifetime != 30*time.Minute || cfg.connMaxIdleTime != 5*time.Minute {
			t.Fatalf("unexpected defaults: %+v", cfg)
		}
	})

	t.Run("valid_overrides", func(t *testing.T) {
		cfg, err := parsePoolConfig(mapEnv(map[string]string{
			"DB_MAX_OPEN_CONNS":     "64",
			"DB_MAX_IDLE_CONNS":     "12",
			"DB_CONN_MAX_LIFETIME":  "45m",
			"DB_CONN_MAX_IDLE_TIME": "2m30s",
		}))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.maxOpenConns != 64 || cfg.maxIdleConns != 12 || cfg.connMaxLifetime != 45*time.Minute || cfg.connMaxIdleTime != 150*time.Second {
			t.Fatalf("unexpected overrides: %+v", cfg)
		}
	})

	t.Run("boundary_values", func(t *testing.T) {
		cfg, err := parsePoolConfig(mapEnv(map[string]string{
			"DB_MAX_OPEN_CONNS":     "1",
			"DB_MAX_IDLE_CONNS":     "0",
			"DB_CONN_MAX_LIFETIME":  "1s",
			"DB_CONN_MAX_IDLE_TIME": "1ms",
		}))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.maxOpenConns != 1 || cfg.maxIdleConns != 0 || cfg.connMaxLifetime != time.Second || cfg.connMaxIdleTime != time.Millisecond {
			t.Fatalf("unexpected boundary values: %+v", cfg)
		}

		cfgMax, err := parsePoolConfig(mapEnv(map[string]string{
			"DB_MAX_OPEN_CONNS": "256",
			"DB_MAX_IDLE_CONNS": "256",
		}))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfgMax.maxOpenConns != 256 || cfgMax.maxIdleConns != 256 {
			t.Fatalf("unexpected max values: %+v", cfgMax)
		}
	})

	t.Run("default_idle_clamps_to_max_open", func(t *testing.T) {
		cfg, err := parsePoolConfig(mapEnv(map[string]string{
			"DB_MAX_OPEN_CONNS": "2",
		}))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.maxOpenConns != 2 || cfg.maxIdleConns != 2 {
			t.Fatalf("expected idle to clamp to maxOpen=2, got %+v", cfg)
		}
	})

	invalidCases := []struct {
		name string
		env  map[string]string
	}{
		{"max_open_zero", map[string]string{"DB_MAX_OPEN_CONNS": "0"}},
		{"max_open_negative", map[string]string{"DB_MAX_OPEN_CONNS": "-5"}},
		{"max_open_too_high", map[string]string{"DB_MAX_OPEN_CONNS": "257"}},
		{"max_open_non_int", map[string]string{"DB_MAX_OPEN_CONNS": "secret-not-int"}},
		{"max_idle_negative", map[string]string{"DB_MAX_IDLE_CONNS": "-1"}},
		{"max_idle_exceeds_default_open", map[string]string{"DB_MAX_IDLE_CONNS": "17"}},
		{"max_idle_exceeds_custom_open", map[string]string{"DB_MAX_OPEN_CONNS": "4", "DB_MAX_IDLE_CONNS": "5"}},
		{"max_idle_non_int", map[string]string{"DB_MAX_IDLE_CONNS": "secret-val"}},
		{"lifetime_zero", map[string]string{"DB_CONN_MAX_LIFETIME": "0s"}},
		{"lifetime_negative", map[string]string{"DB_CONN_MAX_LIFETIME": "-10m"}},
		{"lifetime_invalid", map[string]string{"DB_CONN_MAX_LIFETIME": "secret-dur"}},
		{"idle_time_zero", map[string]string{"DB_CONN_MAX_IDLE_TIME": "0s"}},
		{"idle_time_negative", map[string]string{"DB_CONN_MAX_IDLE_TIME": "-1s"}},
		{"idle_time_invalid", map[string]string{"DB_CONN_MAX_IDLE_TIME": "secret-idle"}},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parsePoolConfig(mapEnv(tc.env))
			if err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if strings.Contains(err.Error(), "secret-") {
				t.Fatalf("parsePoolConfig error leaked env value: %q", err.Error())
			}
			if got := errorCategory(err); got != "config_error" {
				t.Fatalf("errorCategory(err) = %q, want config_error", got)
			}
		})
	}
}

func TestValidateListenAddr(t *testing.T) {
	tests := []struct {
		addr    string
		wantErr bool
	}{
		{"127.0.0.1:8090", false},
		{"0.0.0.0:1", false},
		{"[::1]:65535", false},
		{":8090", false},
		{"", true},
		{"127.0.0.1", true},
		{"127.0.0.1:0", true},
		{"127.0.0.1:-1", true},
		{"127.0.0.1:65536", true},
		{"127.0.0.1:http", true},
		{"bad::addr", true},
	}

	for _, tc := range tests {
		t.Run(tc.addr, func(t *testing.T) {
			err := validateListenAddr(tc.addr)
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateListenAddr(%q) err = %v, wantErr = %v", tc.addr, err, tc.wantErr)
			}
			if err != nil && errorCategory(err) != "config_error" {
				t.Fatalf("errorCategory(err) = %q, want config_error", errorCategory(err))
			}
		})
	}
}

func TestErrorCategoryAndSanitization(t *testing.T) {
	secretDSN := "postgres://admin:supersecretpw@prod-db.internal:5432/messaging"
	secretToken := "eyJhbGciOiJFZERTQSJ9.supersecrettoken.sig"

	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "nil", err: nil, want: ""},
		{name: "config", err: configErr("invalid listen address"), want: "config_error"},
		{name: "timeout", err: &opError{reason: "database compatibility check failed", err: context.DeadlineExceeded}, want: "timeout"},
		{name: "canceled", err: &opError{reason: "messaging migration failed", err: context.Canceled}, want: "canceled"},
		{name: "unsupported_schema", err: &opError{reason: "database compatibility check failed", err: &migrations.SchemaVersionError{Err: migrations.ErrUnsupportedSchema, Version: 99}}, want: "unsupported_schema"},
		{name: "checksum_mismatch", err: &opError{reason: "messaging migration failed", err: &migrations.SchemaVersionError{Err: migrations.ErrChecksumMismatch, Version: 1}}, want: "checksum_mismatch"},
		{
			name: "pq_error_auth_does_not_leak_secret",
			err: &opError{
				reason: "database compatibility check failed",
				err: &pq.Error{
					Code:    "28P01",
					Message: "password authentication failed for " + secretDSN,
					Detail:  secretToken,
				},
			},
			want: "sqlstate_28P01",
		},
		{
			name: "pq_error_undefined_table",
			err:  &pq.Error{Code: "42P01", Message: "relation schema_versions does not exist"},
			want: "sqlstate_42P01",
		},
		{
			name: "network_op_error",
			err:  &opError{reason: "database compatibility check failed", err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused " + secretDSN)}},
			want: "network_error",
		},
		{
			name: "network_timeout",
			err:  &net.DNSError{Err: "i/o timeout", Name: "secret-db.internal", IsTimeout: true},
			want: "timeout",
		},
		{
			name: "fallback_internal_sanitized",
			err:  &opError{reason: "messaging migration failed", err: errors.New("failed with " + secretDSN + " token=" + secretToken)},
			want: "internal_error",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := errorCategory(tc.err)
			if got != tc.want {
				t.Fatalf("errorCategory() = %q, want %q", got, tc.want)
			}
			for _, forbidden := range []string{secretDSN, "supersecretpw", secretToken, "supersecrettoken", "secret-db.internal"} {
				if strings.Contains(got, forbidden) {
					t.Fatalf("errorCategory leaked secret %q in %q", forbidden, got)
				}
				if tc.err != nil {
					if _, ok := tc.err.(*opError); ok && strings.Contains(tc.err.Error(), forbidden) {
						t.Fatalf("opError.Error() leaked secret %q in %q", forbidden, tc.err.Error())
					}
				}
			}
		})
	}
}

func TestErrorLogAttrsStructuredAndSanitized(t *testing.T) {
	secretDSN := "postgres://admin:supersecretpw@prod-db.internal:5432/messaging"
	secretToken := "eyJhbGciOiJFZERTQSJ9.supersecrettoken.sig"
	secretBody := "top-secret-message-body-999"
	secretRoomID := "11111111-2222-3333-4444-555555555555"
	pqMsg := "duplicate key value violates unique constraint containing " + secretDSN
	pqDetail := "Key (conversation, body)=(" + secretRoomID + ", " + secretBody + ") token=" + secretToken

	tests := []struct {
		name            string
		err             error
		wantReason      string
		wantCategory    string
		wantVersion     *int
		wantSQLState    string
		wantTable       string
		wantConstraint  string
		absentLogFields []string
	}{
		{
			name:            "unsupported_schema_version_999",
			err:             &opError{reason: "database compatibility check failed", err: &migrations.SchemaVersionError{Err: migrations.ErrUnsupportedSchema, Version: 999}},
			wantReason:      "database compatibility check failed",
			wantCategory:    "unsupported_schema",
			wantVersion:     intPtr(999),
			absentLogFields: []string{"sqlstate", "table", "constraint"},
		},
		{
			name:            "unsupported_schema_version_0",
			err:             &opError{reason: "database compatibility check failed", err: &migrations.SchemaVersionError{Err: migrations.ErrUnsupportedSchema, Version: 0}},
			wantReason:      "database compatibility check failed",
			wantCategory:    "unsupported_schema",
			wantVersion:     intPtr(0),
			absentLogFields: []string{"sqlstate", "table", "constraint"},
		},
		{
			name:            "checksum_mismatch_version_1",
			err:             &opError{reason: "messaging migration failed", err: &migrations.SchemaVersionError{Err: migrations.ErrChecksumMismatch, Version: 1}},
			wantReason:      "messaging migration failed",
			wantCategory:    "checksum_mismatch",
			wantVersion:     intPtr(1),
			absentLogFields: []string{"sqlstate", "table", "constraint"},
		},
		{
			name: "pq_error_all_safe_fields_and_no_message_or_detail",
			err: &opError{
				reason: "messaging migration failed",
				err: &pq.Error{
					Code:       "23514",
					Table:      "outbox",
					Constraint: "test_reject",
					Message:    pqMsg,
					Detail:     pqDetail,
				},
			},
			wantReason:      "messaging migration failed",
			wantCategory:    "sqlstate_23514",
			wantSQLState:    "23514",
			wantTable:       "outbox",
			wantConstraint:  "test_reject",
			absentLogFields: []string{"migration_version"},
		},
		{
			name: "pq_error_code_only_omits_empty_table_and_constraint",
			err: &opError{
				reason: "database compatibility check failed",
				err: &pq.Error{
					Code:    "28P01",
					Message: pqMsg,
					Detail:  pqDetail,
				},
			},
			wantReason:      "database compatibility check failed",
			wantCategory:    "sqlstate_28P01",
			wantSQLState:    "28P01",
			absentLogFields: []string{"migration_version", "table", "constraint"},
		},
		{
			name: "network_error_omits_sql_and_migration_fields_and_secrets",
			err: &opError{
				reason: "database compatibility check failed",
				err:    &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connect failed " + secretDSN + " " + secretToken)},
			},
			wantReason:      "database compatibility check failed",
			wantCategory:    "network_error",
			absentLogFields: []string{"migration_version", "sqlstate", "table", "constraint"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, nil))
			logger.Error("messaging stopped", errorLogAttrs(tc.err)...)

			raw := strings.TrimSpace(buf.String())
			var entry map[string]any
			if err := json.Unmarshal([]byte(raw), &entry); err != nil {
				t.Fatalf("parse log JSON %q: %v", raw, err)
			}
			if entry["reason"] != tc.wantReason {
				t.Fatalf("reason = %v, want %q", entry["reason"], tc.wantReason)
			}
			if entry["category"] != tc.wantCategory {
				t.Fatalf("category = %v, want %q", entry["category"], tc.wantCategory)
			}
			if tc.wantVersion != nil {
				got, ok := entry["migration_version"].(float64)
				if !ok || int(got) != *tc.wantVersion {
					t.Fatalf("migration_version = %v, want %d", entry["migration_version"], *tc.wantVersion)
				}
			}
			if tc.wantSQLState != "" && entry["sqlstate"] != tc.wantSQLState {
				t.Fatalf("sqlstate = %v, want %q", entry["sqlstate"], tc.wantSQLState)
			}
			if tc.wantTable != "" && entry["table"] != tc.wantTable {
				t.Fatalf("table = %v, want %q", entry["table"], tc.wantTable)
			}
			if tc.wantConstraint != "" && entry["constraint"] != tc.wantConstraint {
				t.Fatalf("constraint = %v, want %q", entry["constraint"], tc.wantConstraint)
			}
			for _, field := range tc.absentLogFields {
				if _, exists := entry[field]; exists {
					t.Fatalf("unexpected field %q in log entry: %+v", field, entry)
				}
			}
			for _, forbidden := range []string{secretDSN, "supersecretpw", secretToken, "supersecrettoken", secretBody, secretRoomID, pqMsg, pqDetail} {
				if strings.Contains(raw, forbidden) {
					t.Fatalf("log leaked forbidden value %q: %s", forbidden, raw)
				}
			}
		})
	}
}

func intPtr(v int) *int { return &v }

func envFrom(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestParsePoolConfigWithDefaults(t *testing.T) {
	t.Run("worker_defaults", func(t *testing.T) {
		cfg, err := parsePoolConfigWithDefaults(envFrom(nil), defaultWorkerMaxOpenConns, defaultWorkerMaxIdleConns)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.maxOpenConns != 4 || cfg.maxIdleConns != 2 {
			t.Fatalf("unexpected worker defaults: %+v", cfg)
		}
		if cfg.connMaxLifetime != defaultConnMaxLifetime || cfg.connMaxIdleTime != defaultConnMaxIdleTime {
			t.Fatalf("unexpected duration defaults: %+v", cfg)
		}
	})

	t.Run("worker_overrides", func(t *testing.T) {
		cfg, err := parsePoolConfigWithDefaults(envFrom(map[string]string{
			"DB_MAX_OPEN_CONNS":     "8",
			"DB_MAX_IDLE_CONNS":     "3",
			"DB_CONN_MAX_LIFETIME":  "10m",
			"DB_CONN_MAX_IDLE_TIME": "30s",
		}), defaultWorkerMaxOpenConns, defaultWorkerMaxIdleConns)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.maxOpenConns != 8 || cfg.maxIdleConns != 3 || cfg.connMaxLifetime != 10*time.Minute || cfg.connMaxIdleTime != 30*time.Second {
			t.Fatalf("unexpected worker overrides: %+v", cfg)
		}
	})

	t.Run("default_idle_clamps_to_lowered_max_open", func(t *testing.T) {
		cfg, err := parsePoolConfigWithDefaults(envFrom(map[string]string{
			"DB_MAX_OPEN_CONNS": "1",
		}), defaultWorkerMaxOpenConns, defaultWorkerMaxIdleConns)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.maxOpenConns != 1 || cfg.maxIdleConns != 1 {
			t.Fatalf("expected idle to clamp to maxOpen=1, got %+v", cfg)
		}

		cfg, err = parsePoolConfigWithDefaults(envFrom(nil), defaultWorkerMaxOpenConns, defaultWorkerMaxIdleConns)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.maxOpenConns != 4 || cfg.maxIdleConns != 2 {
			t.Fatalf("expected idle to remain at default 2, got %+v", cfg)
		}
	})

	t.Run("explicit_idle_above_max_open_rejected", func(t *testing.T) {
		_, err := parsePoolConfigWithDefaults(envFrom(map[string]string{
			"DB_MAX_OPEN_CONNS": "2",
			"DB_MAX_IDLE_CONNS": "3",
		}), defaultWorkerMaxOpenConns, defaultWorkerMaxIdleConns)
		if err == nil {
			t.Fatal("expected error")
		}
		if got := errorCategory(err); got != "config_error" {
			t.Fatalf("errorCategory(err) = %q, want config_error", got)
		}
	})

	t.Run("api_helper_defaults_unchanged", func(t *testing.T) {
		cfg, err := parsePoolConfig(envFrom(nil))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.maxOpenConns != 16 || cfg.maxIdleConns != 4 {
			t.Fatalf("unexpected API defaults: %+v", cfg)
		}
	})
}

func validWorkerEnv() map[string]string {
	return map[string]string{
		"APP_ID":    "demo",
		"REDIS_URL": "redis://worker:local-redis-password@redis:6379/0",
	}
}

func TestParseWorkerConfig(t *testing.T) {
	t.Run("valid_defaults", func(t *testing.T) {
		env := validWorkerEnv()
		env["OUTBOX_LEASE_DURATION"] = ""
		cfg, err := parseWorkerConfig(envFrom(env))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.listenAddr != "127.0.0.1:8091" {
			t.Fatalf("listenAddr = %q, want 127.0.0.1:8091", cfg.listenAddr)
		}
		if cfg.redis.Scheme != "redis" || cfg.redis.Host != "redis" || cfg.redis.Port != 6379 ||
			cfg.redis.Username != "worker" || cfg.redis.Password != "local-redis-password" {
			t.Fatalf("unexpected redis config: %+v", cfg.redis)
		}
		if cfg.outbox != outbox.DefaultConfig("demo") {
			t.Fatalf("unexpected outbox defaults: %+v", cfg.outbox)
		}
	})

	t.Run("valid_full_overrides", func(t *testing.T) {
		env := validWorkerEnv()
		for k, v := range map[string]string{
			"APP_ID":                      "campusly.demo",
			"LISTEN_ADDR":                 "0.0.0.0:8091",
			"OUTBOX_LEASE_DURATION":       "30s",
			"OUTBOX_CLAIM_TIMEOUT":        "3s",
			"OUTBOX_PUBLISH_TIMEOUT":      "2s",
			"OUTBOX_MARK_TIMEOUT":         "1s",
			"OUTBOX_POLL_INTERVAL":        "100ms",
			"OUTBOX_RETRY_BASE":           "1s",
			"OUTBOX_RETRY_MAX":            "10s",
			"OUTBOX_BROKER_COOLDOWN_BASE": "100ms",
			"OUTBOX_BROKER_COOLDOWN_MAX":  "1s",
			"OUTBOX_DRAIN_TIMEOUT":        "10s",
			"OUTBOX_STATS_TIMEOUT":        "750ms",
		} {
			env[k] = v
		}
		cfg, err := parseWorkerConfig(envFrom(env))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.listenAddr != "0.0.0.0:8091" {
			t.Fatalf("listenAddr = %q", cfg.listenAddr)
		}
		want := outbox.Config{
			App:                "campusly.demo",
			LeaseDuration:      30 * time.Second,
			ClaimTimeout:       3 * time.Second,
			PublishTimeout:     2 * time.Second,
			MarkTimeout:        time.Second,
			PollInterval:       100 * time.Millisecond,
			RetryBase:          time.Second,
			RetryMax:           10 * time.Second,
			BrokerCooldownBase: 100 * time.Millisecond,
			BrokerCooldownMax:  time.Second,
			DrainTimeout:       10 * time.Second,
			StatsTimeout:       750 * time.Millisecond,
		}
		if cfg.outbox != want {
			t.Fatalf("outbox config = %+v, want %+v", cfg.outbox, want)
		}
	})

	t.Run("invalid_app_id", func(t *testing.T) {
		cases := []string{"", "bad app", "demo/room", "démo", strings.Repeat("a", 129)}
		for _, app := range cases {
			env := validWorkerEnv()
			env["APP_ID"] = app
			_, err := parseWorkerConfig(envFrom(env))
			if err == nil {
				t.Fatalf("APP_ID %q: expected error", app)
			}
			if err.Error() != "invalid messaging app ID" {
				t.Fatalf("APP_ID %q: error = %q, want invalid messaging app ID", app, err.Error())
			}
			if got := errorCategory(err); got != "config_error" {
				t.Fatalf("APP_ID %q: errorCategory = %q", app, got)
			}
			if strings.Contains(err.Error(), "local-redis-password") {
				t.Fatalf("APP_ID error leaked redis password: %q", err.Error())
			}
		}
	})

	t.Run("invalid_listen_addr", func(t *testing.T) {
		for _, addr := range []string{"127.0.0.1", "127.0.0.1:0", "127.0.0.1:70000", "bad::addr"} {
			env := validWorkerEnv()
			env["LISTEN_ADDR"] = addr
			_, err := parseWorkerConfig(envFrom(env))
			if err == nil {
				t.Fatalf("LISTEN_ADDR %q: expected error", addr)
			}
			if err.Error() != "invalid listen address" {
				t.Fatalf("LISTEN_ADDR %q: error = %q", addr, err.Error())
			}
			if got := errorCategory(err); got != "config_error" {
				t.Fatalf("LISTEN_ADDR %q: errorCategory = %q", addr, got)
			}
		}
	})

	t.Run("invalid_redis_url_does_not_leak", func(t *testing.T) {
		const secret = "redis-super-secret-pw-42"
		const host = "prod-redis.internal"
		cases := map[string]string{
			"missing":         "",
			"malformed":       "redis://worker:" + secret + "@[::1",
			"passwordless":    "redis://worker@" + host + ":6379/0",
			"empty_password":  "redis://worker:@" + host + ":6379/0",
			"db_one":          "redis://worker:" + secret + "@" + host + ":6379/1",
			"query":           "redis://worker:" + secret + "@" + host + ":6379/0?x=1",
			"fragment":        "redis://worker:" + secret + "@" + host + ":6379/0#frag",
			"wrong_scheme":    "http://worker:" + secret + "@" + host + ":6379/0",
			"missing_user":    "redis://" + host + ":6379/0",
			"unexpected_path": "redis://worker:" + secret + "@" + host + ":6379/other",
		}
		for name, raw := range cases {
			env := validWorkerEnv()
			env["REDIS_URL"] = raw
			_, err := parseWorkerConfig(envFrom(env))
			if err == nil {
				t.Fatalf("%s: expected error", name)
			}
			if err.Error() != "invalid messaging redis URL" {
				t.Fatalf("%s: error = %q, want invalid messaging redis URL", name, err.Error())
			}
			if got := errorCategory(err); got != "config_error" {
				t.Fatalf("%s: errorCategory = %q", name, got)
			}
			for _, forbidden := range []string{secret, host, "worker"} {
				if strings.Contains(err.Error(), forbidden) {
					t.Fatalf("%s: error leaked %q: %q", name, forbidden, err.Error())
				}
			}
		}
	})

	t.Run("invalid_duration_env_does_not_leak", func(t *testing.T) {
		envNames := []string{
			"OUTBOX_LEASE_DURATION",
			"OUTBOX_CLAIM_TIMEOUT",
			"OUTBOX_PUBLISH_TIMEOUT",
			"OUTBOX_MARK_TIMEOUT",
			"OUTBOX_POLL_INTERVAL",
			"OUTBOX_RETRY_BASE",
			"OUTBOX_RETRY_MAX",
			"OUTBOX_BROKER_COOLDOWN_BASE",
			"OUTBOX_BROKER_COOLDOWN_MAX",
			"OUTBOX_DRAIN_TIMEOUT",
			"OUTBOX_STATS_TIMEOUT",
		}
		for _, name := range envNames {
			env := validWorkerEnv()
			env[name] = "secret-duration-value"
			_, err := parseWorkerConfig(envFrom(env))
			if err == nil {
				t.Fatalf("%s: expected error", name)
			}
			if want := "invalid " + name; err.Error() != want {
				t.Fatalf("%s: error = %q, want %q", name, err.Error(), want)
			}
			if got := errorCategory(err); got != "config_error" {
				t.Fatalf("%s: errorCategory = %q", name, got)
			}
			if strings.Contains(err.Error(), "secret-duration-value") {
				t.Fatalf("%s: error leaked env value: %q", name, err.Error())
			}
		}
	})

	t.Run("invalid_cross_field_combinations", func(t *testing.T) {
		cases := []struct {
			name string
			env  map[string]string
		}{
			{
				name: "publish_not_shorter_than_lease",
				env: map[string]string{
					"OUTBOX_LEASE_DURATION":  "1s",
					"OUTBOX_PUBLISH_TIMEOUT": "1s",
					"OUTBOX_MARK_TIMEOUT":    "100ms",
					"OUTBOX_DRAIN_TIMEOUT":   "2s",
				},
			},
			{
				name: "retry_base_above_retry_max",
				env: map[string]string{
					"OUTBOX_RETRY_BASE": "2s",
					"OUTBOX_RETRY_MAX":  "1s",
				},
			},
			{
				name: "drain_shorter_than_publish_plus_mark",
				env: map[string]string{
					"OUTBOX_PUBLISH_TIMEOUT": "2s",
					"OUTBOX_MARK_TIMEOUT":    "2s",
					"OUTBOX_DRAIN_TIMEOUT":   "3s",
				},
			},
			{
				name: "broker_cooldown_base_above_max",
				env: map[string]string{
					"OUTBOX_BROKER_COOLDOWN_BASE": "2s",
					"OUTBOX_BROKER_COOLDOWN_MAX":  "1s",
				},
			},
			{
				name: "lease_out_of_range",
				env:  map[string]string{"OUTBOX_LEASE_DURATION": "100ms"},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				env := validWorkerEnv()
				for k, v := range tc.env {
					env[k] = v
				}
				_, err := parseWorkerConfig(envFrom(env))
				if err == nil {
					t.Fatal("expected error")
				}
				if err.Error() != "invalid outbox worker configuration" {
					t.Fatalf("error = %q, want invalid outbox worker configuration", err.Error())
				}
				if got := errorCategory(err); got != "config_error" {
					t.Fatalf("errorCategory = %q", got)
				}
				if strings.Contains(err.Error(), "local-redis-password") {
					t.Fatalf("error leaked redis password: %q", err.Error())
				}
			})
		}
	})

	t.Run("valid_rediss_url", func(t *testing.T) {
		env := validWorkerEnv()
		env["REDIS_URL"] = "rediss://worker:tls-secret@redis.internal:6380/0"
		cfg, err := parseWorkerConfig(envFrom(env))
		if err != nil {
			t.Fatalf("parseWorkerConfig rediss: %v", err)
		}
		if cfg.redis.Scheme != "rediss" || cfg.redis.Host != "redis.internal" || cfg.redis.Port != 6380 {
			t.Fatalf("unexpected rediss config: %+v", cfg.redis)
		}
	})
}

func TestWaitWorker(t *testing.T) {
	t.Run("completes_before_limit", func(t *testing.T) {
		done := make(chan error, 1)
		boom := errors.New("loop err")
		done <- boom
		drained, err := waitWorker(done, time.Second)
		if !drained || !errors.Is(err, boom) {
			t.Fatalf("waitWorker = (%v, %v), want (true, boom)", drained, err)
		}
	})

	t.Run("times_out_when_blocked", func(t *testing.T) {
		done := make(chan error)
		drained, err := waitWorker(done, 15*time.Millisecond)
		if drained || err != nil {
			t.Fatalf("waitWorker = (%v, %v), want (false, nil)", drained, err)
		}
	})
}

func TestErrorCategoryBrokerErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "invalid_config", err: broker.ErrInvalidConfig, want: "config_error"},
		{name: "invalid_config_wrapped", err: &opError{reason: "redis client initialization failed", err: broker.ErrInvalidConfig}, want: "config_error"},
		{name: "invalid_hint", err: broker.ErrInvalidHint, want: "invalid_hint"},
		{name: "invalid_hint_wrapped", err: &opError{reason: "outbox publication failed", err: fmt.Errorf("publish: %w", broker.ErrInvalidHint)}, want: "invalid_hint"},
		{name: "auth", err: broker.ErrAuth, want: "redis_auth_error"},
		{name: "auth_wrapped", err: &opError{reason: "outbox publication failed", err: fmt.Errorf("publish: %w", broker.ErrAuth)}, want: "redis_auth_error"},
		{name: "permission", err: broker.ErrPermission, want: "redis_permission_error"},
		{name: "broker", err: broker.ErrBroker, want: "redis_error"},
		{name: "closed", err: broker.ErrClosed, want: "redis_error"},
		{name: "canceled_precedence", err: fmt.Errorf("%w: %w", broker.ErrAuth, context.Canceled), want: "canceled"},
		{name: "deadline_precedence", err: &opError{reason: "outbox publication failed", err: context.DeadlineExceeded}, want: "timeout"},
		{name: "network_wrapped", err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}, want: "network_error"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := errorCategory(tc.err); got != tc.want {
				t.Fatalf("errorCategory() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestErrorLogAttrsBrokerSanitized(t *testing.T) {
	const secretURL = "redis://worker:supersecretredis@prod-redis.internal:6379/1"
	tests := []struct {
		name         string
		err          error
		wantReason   string
		wantCategory string
	}{
		{
			name:         "auth",
			err:          &opError{reason: "outbox publication failed", err: fmt.Errorf("%w: %s", broker.ErrAuth, secretURL)},
			wantReason:   "outbox publication failed",
			wantCategory: "redis_auth_error",
		},
		{
			name:         "permission",
			err:          &opError{reason: "outbox publication failed", err: fmt.Errorf("%w: %s", broker.ErrPermission, secretURL)},
			wantReason:   "outbox publication failed",
			wantCategory: "redis_permission_error",
		},
		{
			name:         "broker",
			err:          &opError{reason: "outbox publication failed", err: fmt.Errorf("%w: %s", broker.ErrBroker, secretURL)},
			wantReason:   "outbox publication failed",
			wantCategory: "redis_error",
		},
		{
			name:         "invalid_hint",
			err:          &opError{reason: "outbox publication failed", err: fmt.Errorf("%w: %s", broker.ErrInvalidHint, secretURL)},
			wantReason:   "outbox publication failed",
			wantCategory: "invalid_hint",
		},
		{
			name:         "direct_auth_sentinel",
			err:          broker.ErrAuth,
			wantReason:   broker.ErrAuth.Error(),
			wantCategory: "redis_auth_error",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&buf, nil))
			logger.Error("messaging stopped", errorLogAttrs(tc.err)...)

			raw := strings.TrimSpace(buf.String())
			var entry map[string]any
			if err := json.Unmarshal([]byte(raw), &entry); err != nil {
				t.Fatalf("parse log JSON %q: %v", raw, err)
			}
			if entry["reason"] != tc.wantReason {
				t.Fatalf("reason = %v, want %q", entry["reason"], tc.wantReason)
			}
			if entry["category"] != tc.wantCategory {
				t.Fatalf("category = %v, want %q", entry["category"], tc.wantCategory)
			}
			for _, field := range []string{"migration_version", "sqlstate", "table", "constraint"} {
				if _, exists := entry[field]; exists {
					t.Fatalf("unexpected field %q in log entry: %+v", field, entry)
				}
			}
			for _, forbidden := range []string{secretURL, "supersecretredis", "prod-redis.internal", "6379"} {
				if strings.Contains(raw, forbidden) {
					t.Fatalf("log leaked forbidden value %q: %s", forbidden, raw)
				}
			}
		})
	}
}

func validEdgeEnv() map[string]string {
	return map[string]string{
		"APP_ID":           "demo",
		"REDIS_URL":        "redis://edge:local-edge-password@redis:6379/0",
		"TOKEN_ISSUER":     "local-dev",
		"PUBLIC_KEYS_FILE": "/public.json",
	}
}

func assertEdgeConfigError(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error %q, got nil", want)
	}
	if err.Error() != want {
		t.Fatalf("error = %q, want %q", err.Error(), want)
	}
	if got := errorCategory(err); got != "config_error" {
		t.Fatalf("errorCategory(err) = %q, want config_error", got)
	}
	if strings.Contains(err.Error(), "local-edge-password") {
		t.Fatalf("error leaked redis password: %q", err.Error())
	}
}

func TestParseEdgeConfigDefaults(t *testing.T) {
	cfg, err := parseEdgeConfig(envFrom(validEdgeEnv()))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.wsListenAddr != "127.0.0.1:8092" || cfg.opsListenAddr != "127.0.0.1:8093" {
		t.Fatalf("unexpected default listeners: %q / %q", cfg.wsListenAddr, cfg.opsListenAddr)
	}
	if !reflect.DeepEqual(cfg.edge, edge.DefaultConfig("demo")) {
		t.Fatalf("edge config = %+v, want defaults %+v", cfg.edge, edge.DefaultConfig("demo"))
	}
	if cfg.brokerPingInterval != 15*time.Second || cfg.brokerPongTimeout != 5*time.Second {
		t.Fatalf("unexpected broker keepalive defaults: %v / %v", cfg.brokerPingInterval, cfg.brokerPongTimeout)
	}
	if cfg.issuer != "local-dev" || cfg.publicKeysFile != "/public.json" {
		t.Fatalf("unexpected verification config: issuer=%q file=%q", cfg.issuer, cfg.publicKeysFile)
	}
	if cfg.redis.Scheme != "redis" || cfg.redis.Host != "redis" || cfg.redis.Port != 6379 ||
		cfg.redis.Username != "edge" || cfg.redis.Password != "local-edge-password" {
		t.Fatalf("unexpected redis config: %+v", cfg.redis)
	}
}

func TestParseEdgeConfigOverrides(t *testing.T) {
	env := validEdgeEnv()
	for k, v := range map[string]string{
		"WS_LISTEN_ADDR":            "0.0.0.0:18092",
		"OPS_LISTEN_ADDR":           "0.0.0.0:18093",
		"WS_ALLOWED_ORIGINS":        "https://Example.COM:443, http://localhost:3000, https://example.com:443",
		"WS_MAX_CONNECTIONS":        "250",
		"WS_MAX_PENDING_ADMISSIONS": "64",
		"WS_MAX_QUEUE_HINTS":        "128",
		"WS_MAX_QUEUE_BYTES":        "32768",
		"WS_ADMISSION_TIMEOUT":      "3s",
		"WS_REVALIDATION_INTERVAL":  "20s",
		"WS_REVALIDATION_TIMEOUT":   "1500ms",
		"WS_SUBSCRIBE_TIMEOUT":      "1s",
		"WS_WRITE_TIMEOUT":          "5s",
		"WS_PING_INTERVAL":          "20s",
		"WS_PONG_TIMEOUT":           "8s",
		"WS_DRAIN_TIMEOUT":          "12s",
		"WS_READY_TIMEOUT":          "2s",
		"WS_BROKER_PING_INTERVAL":   "10s",
		"WS_BROKER_PONG_TIMEOUT":    "3s",
		"TOKEN_ISSUER":              "staging-issuer",
		"PUBLIC_KEYS_FILE":          "/keys/public.json",
	} {
		env[k] = v
	}
	cfg, err := parseEdgeConfig(envFrom(env))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.wsListenAddr != "0.0.0.0:18092" || cfg.opsListenAddr != "0.0.0.0:18093" {
		t.Fatalf("unexpected listeners: %q / %q", cfg.wsListenAddr, cfg.opsListenAddr)
	}
	want := edge.Config{
		App:                  "demo",
		AllowedOrigins:       []string{"https://example.com:443", "http://localhost:3000"},
		MaxConnections:       250,
		MaxPendingAdmissions: 64,
		AdmissionTimeout:     3 * time.Second,
		RevalidationInterval: 20 * time.Second,
		RevalidationTimeout:  1500 * time.Millisecond,
		SubscribeTimeout:     time.Second,
		MaxQueueHints:        128,
		MaxQueueBytes:        32768,
		WriteTimeout:         5 * time.Second,
		PingInterval:         20 * time.Second,
		PongTimeout:          8 * time.Second,
		DrainTimeout:         12 * time.Second,
		ReadyTimeout:         2 * time.Second,
	}
	if !reflect.DeepEqual(cfg.edge, want) {
		t.Fatalf("edge config = %+v, want %+v", cfg.edge, want)
	}
	if cfg.brokerPingInterval != 10*time.Second || cfg.brokerPongTimeout != 3*time.Second {
		t.Fatalf("unexpected broker keepalive: %v / %v", cfg.brokerPingInterval, cfg.brokerPongTimeout)
	}
	if cfg.issuer != "staging-issuer" || cfg.publicKeysFile != "/keys/public.json" {
		t.Fatalf("unexpected verification config: issuer=%q file=%q", cfg.issuer, cfg.publicKeysFile)
	}
}

func TestParseEdgeConfigBoundaryValues(t *testing.T) {
	env := validEdgeEnv()
	for k, v := range map[string]string{
		"WS_MAX_CONNECTIONS":        "1",
		"WS_MAX_PENDING_ADMISSIONS": "1",
		"WS_MAX_QUEUE_HINTS":        "1",
		"WS_MAX_QUEUE_BYTES":        "512",
		"WS_ADMISSION_TIMEOUT":      "100ms",
		"WS_REVALIDATION_INTERVAL":  "100ms",
		"WS_REVALIDATION_TIMEOUT":   "100ms",
		"WS_SUBSCRIBE_TIMEOUT":      "100ms",
		"WS_WRITE_TIMEOUT":          "100ms",
		"WS_PING_INTERVAL":          "100ms",
		"WS_PONG_TIMEOUT":           "100ms",
		"WS_DRAIN_TIMEOUT":          "500ms",
		"WS_READY_TIMEOUT":          "100ms",
		"WS_BROKER_PING_INTERVAL":   "100ms",
		"WS_BROKER_PONG_TIMEOUT":    "100ms",
	} {
		env[k] = v
	}
	if _, err := parseEdgeConfig(envFrom(env)); err != nil {
		t.Fatalf("minimum boundary values rejected: %v", err)
	}

	env = validEdgeEnv()
	for k, v := range map[string]string{
		"WS_MAX_CONNECTIONS":        "100000",
		"WS_MAX_PENDING_ADMISSIONS": "100000",
		"WS_MAX_QUEUE_HINTS":        "4096",
		"WS_MAX_QUEUE_BYTES":        "4194304",
		"WS_ADMISSION_TIMEOUT":      "30s",
		"WS_REVALIDATION_INTERVAL":  "5m",
		"WS_REVALIDATION_TIMEOUT":   "30s",
		"WS_SUBSCRIBE_TIMEOUT":      "30s",
		"WS_WRITE_TIMEOUT":          "60s",
		"WS_PING_INTERVAL":          "5m",
		"WS_PONG_TIMEOUT":           "60s",
		"WS_DRAIN_TIMEOUT":          "60s",
		"WS_READY_TIMEOUT":          "10s",
		"WS_BROKER_PING_INTERVAL":   "5m",
		"WS_BROKER_PONG_TIMEOUT":    "60s",
	} {
		env[k] = v
	}
	if _, err := parseEdgeConfig(envFrom(env)); err != nil {
		t.Fatalf("maximum boundary values rejected: %v", err)
	}
}

func TestParseEdgeConfigInvalidRedisURL(t *testing.T) {
	const secret = "edge-super-secret-pw-42"
	const host = "prod-edge-redis.internal"
	cases := map[string]string{
		"missing":         "",
		"malformed":       "redis://edge:" + secret + "@[::1",
		"passwordless":    "redis://edge@" + host + ":6379/0",
		"empty_password":  "redis://edge:@" + host + ":6379/0",
		"db_one":          "redis://edge:" + secret + "@" + host + ":6379/1",
		"query":           "redis://edge:" + secret + "@" + host + ":6379/0?x=1",
		"fragment":        "redis://edge:" + secret + "@" + host + ":6379/0#frag",
		"wrong_scheme":    "http://edge:" + secret + "@" + host + ":6379/0",
		"unexpected_path": "redis://edge:" + secret + "@" + host + ":6379/other",
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			env := validEdgeEnv()
			env["REDIS_URL"] = raw
			_, err := parseEdgeConfig(envFrom(env))
			assertEdgeConfigError(t, err, "invalid messaging redis URL")
			for _, forbidden := range []string{secret, host} {
				if strings.Contains(err.Error(), forbidden) {
					t.Fatalf("error leaked %q: %q", forbidden, err.Error())
				}
			}
		})
	}
}

func TestParseEdgeConfigInvalidAppID(t *testing.T) {
	for _, app := range []string{"", "bad app", "demo/room", "démo", strings.Repeat("a", 129)} {
		env := validEdgeEnv()
		env["APP_ID"] = app
		_, err := parseEdgeConfig(envFrom(env))
		assertEdgeConfigError(t, err, "invalid messaging app ID")
	}
}

func TestParseEdgeConfigInvalidListenAddrs(t *testing.T) {
	for _, name := range []string{"WS_LISTEN_ADDR", "OPS_LISTEN_ADDR"} {
		for _, addr := range []string{"127.0.0.1", "127.0.0.1:0", "127.0.0.1:70000", "bad::addr"} {
			env := validEdgeEnv()
			env[name] = addr
			_, err := parseEdgeConfig(envFrom(env))
			assertEdgeConfigError(t, err, "invalid listen address")
		}
	}
}

func TestParseEdgeConfigConflictingListenAddrs(t *testing.T) {
	cases := []struct {
		name string
		ws   string
		ops  string
	}{
		{"identical_default", "", "127.0.0.1:8092"},
		{"identical_explicit", "127.0.0.1:18092", "127.0.0.1:18092"},
		{"wildcard_ipv4_overlap", "0.0.0.0:18092", "127.0.0.1:18092"},
		{"wildcard_ipv6_overlap", "[::]:18092", "127.0.0.1:18092"},
		{"empty_host_overlap", ":18092", "10.0.0.7:18092"},
		{"case_insensitive_host", "LOCALHOST:18092", "localhost:18092"},
		{"ipv6_canonical", "[::1]:18092", "[0:0:0:0:0:0:0:1]:18092"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := validEdgeEnv()
			if tc.ws != "" {
				env["WS_LISTEN_ADDR"] = tc.ws
			}
			env["OPS_LISTEN_ADDR"] = tc.ops
			_, err := parseEdgeConfig(envFrom(env))
			assertEdgeConfigError(t, err, "invalid edge listen addresses")
		})
	}

	allowed := []struct {
		name string
		ws   string
		ops  string
	}{
		{"distinct_ports", "127.0.0.1:18092", "127.0.0.1:18093"},
		{"distinct_hosts_same_port", "127.0.0.1:18092", "127.0.0.2:18092"},
	}
	for _, tc := range allowed {
		t.Run(tc.name, func(t *testing.T) {
			env := validEdgeEnv()
			env["WS_LISTEN_ADDR"] = tc.ws
			env["OPS_LISTEN_ADDR"] = tc.ops
			if _, err := parseEdgeConfig(envFrom(env)); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestParseEdgeConfigInvalidAllowedOrigins(t *testing.T) {
	cases := map[string]string{
		"not_an_origin": "not-a-url",
		"wrong_scheme":  "ftp://example.com",
		"path":          "https://example.com/path",
		"port_zero":     "https://example.com:0",
		"query":         "https://example.com?x=1",
		"fragment":      "https://example.com#frag",
		"null":          "null",
		"userinfo":      "https://user@example.com",
		"non_numeric":   "http://example.com:http",
		"wildcard":      "*",
	}
	for name, origins := range cases {
		t.Run(name, func(t *testing.T) {
			env := validEdgeEnv()
			env["WS_ALLOWED_ORIGINS"] = origins
			_, err := parseEdgeConfig(envFrom(env))
			assertEdgeConfigError(t, err, "invalid WS_ALLOWED_ORIGINS")
		})
	}
}

func TestParseEdgeConfigInvalidIntegerEnv(t *testing.T) {
	cases := []struct {
		name string
		env  string
		val  string
		want string
	}{
		{"max_connections_non_int", "WS_MAX_CONNECTIONS", "many", "invalid WS_MAX_CONNECTIONS"},
		{"max_connections_zero", "WS_MAX_CONNECTIONS", "0", "invalid edge configuration"},
		{"max_connections_high", "WS_MAX_CONNECTIONS", "100001", "invalid edge configuration"},
		{"pending_zero", "WS_MAX_PENDING_ADMISSIONS", "0", "invalid edge configuration"},
		{"pending_above_connections", "WS_MAX_PENDING_ADMISSIONS", "1001", "invalid edge configuration"},
		{"pending_non_int", "WS_MAX_PENDING_ADMISSIONS", "-", "invalid WS_MAX_PENDING_ADMISSIONS"},
		{"queue_hints_zero", "WS_MAX_QUEUE_HINTS", "0", "invalid edge configuration"},
		{"queue_hints_high", "WS_MAX_QUEUE_HINTS", "4097", "invalid edge configuration"},
		{"queue_hints_non_int", "WS_MAX_QUEUE_HINTS", "256x", "invalid WS_MAX_QUEUE_HINTS"},
		{"queue_bytes_low", "WS_MAX_QUEUE_BYTES", "511", "invalid edge configuration"},
		{"queue_bytes_high", "WS_MAX_QUEUE_BYTES", "4194305", "invalid edge configuration"},
		{"queue_bytes_non_int", "WS_MAX_QUEUE_BYTES", "1.5", "invalid WS_MAX_QUEUE_BYTES"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := validEdgeEnv()
			env[tc.env] = tc.val
			_, err := parseEdgeConfig(envFrom(env))
			assertEdgeConfigError(t, err, tc.want)
		})
	}
}

func TestParseEdgeConfigInvalidDurationEnv(t *testing.T) {
	envNames := []string{
		"WS_ADMISSION_TIMEOUT",
		"WS_REVALIDATION_INTERVAL",
		"WS_REVALIDATION_TIMEOUT",
		"WS_SUBSCRIBE_TIMEOUT",
		"WS_WRITE_TIMEOUT",
		"WS_PING_INTERVAL",
		"WS_PONG_TIMEOUT",
		"WS_DRAIN_TIMEOUT",
		"WS_READY_TIMEOUT",
	}
	for _, name := range envNames {
		t.Run("parse_"+name, func(t *testing.T) {
			env := validEdgeEnv()
			env[name] = "secret-duration-value"
			_, err := parseEdgeConfig(envFrom(env))
			assertEdgeConfigError(t, err, "invalid "+name)
			if strings.Contains(err.Error(), "secret-duration-value") {
				t.Fatalf("error leaked env value: %q", err.Error())
			}
		})
	}

	outOfRange := []struct {
		name string
		env  string
		val  string
	}{
		{"admission_low", "WS_ADMISSION_TIMEOUT", "99ms"},
		{"revalidation_interval_high", "WS_REVALIDATION_INTERVAL", "5m1s"},
		{"revalidation_timeout_high", "WS_REVALIDATION_TIMEOUT", "31s"},
		{"subscribe_low", "WS_SUBSCRIBE_TIMEOUT", "99ms"},
		{"write_high", "WS_WRITE_TIMEOUT", "61s"},
		{"ping_low", "WS_PING_INTERVAL", "99ms"},
		{"pong_high", "WS_PONG_TIMEOUT", "61s"},
		{"drain_low", "WS_DRAIN_TIMEOUT", "499ms"},
		{"ready_high", "WS_READY_TIMEOUT", "11s"},
	}
	for _, tc := range outOfRange {
		t.Run(tc.name, func(t *testing.T) {
			env := validEdgeEnv()
			env[tc.env] = tc.val
			_, err := parseEdgeConfig(envFrom(env))
			assertEdgeConfigError(t, err, "invalid edge configuration")
		})
	}
}

func TestParseEdgeConfigInvalidBrokerKeepalive(t *testing.T) {
	cases := []struct {
		name string
		env  string
		val  string
	}{
		{"ping_low", "WS_BROKER_PING_INTERVAL", "99ms"},
		{"ping_high", "WS_BROKER_PING_INTERVAL", "5m1s"},
		{"ping_non_duration", "WS_BROKER_PING_INTERVAL", "secret-duration-value"},
		{"pong_low", "WS_BROKER_PONG_TIMEOUT", "99ms"},
		{"pong_high", "WS_BROKER_PONG_TIMEOUT", "61s"},
		{"pong_non_duration", "WS_BROKER_PONG_TIMEOUT", "secret-duration-value"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := validEdgeEnv()
			env[tc.env] = tc.val
			_, err := parseEdgeConfig(envFrom(env))
			assertEdgeConfigError(t, err, "invalid "+tc.env)
			if strings.Contains(err.Error(), "secret-duration-value") {
				t.Fatalf("error leaked env value: %q", err.Error())
			}
		})
	}
}

func TestParseAPIAllowedOrigins(t *testing.T) {
	origins, err := parseAPIAllowedOrigins(envFrom(map[string]string{}))
	if err != nil || origins != nil {
		t.Fatalf("unset CORS_ALLOWED_ORIGINS = %v, %v; want nil, nil", origins, err)
	}

	origins, err = parseAPIAllowedOrigins(envFrom(map[string]string{
		"CORS_ALLOWED_ORIGINS": " HTTP://EXAMPLE.COM:8080, http://example.com:8080, https://[2001:DB8::1], https://localhost ",
	}))
	want := []string{"http://example.com:8080", "https://[2001:db8::1]", "https://localhost"}
	if err != nil || !reflect.DeepEqual(origins, want) {
		t.Fatalf("parseAPIAllowedOrigins = %v, %v; want %v, nil", origins, err, want)
	}

	for _, raw := range []string{
		" ", "null", "http://", "http://x/", "http://x?", "http://x#", "http://x/a",
		"http://x:65536", "http://x:", "http://x:+80", "http://x:abc", "ftp://x",
		"http://*.example.com", "http://user@x", "http://x%2e", "http://é.com",
		"http://[::1%25eth0]", "http://[::1]x", "http://::1", "https://x,,https://y", "https://x,",
	} {
		t.Run(raw, func(t *testing.T) {
			_, err := parseAPIAllowedOrigins(envFrom(map[string]string{"CORS_ALLOWED_ORIGINS": raw}))
			assertEdgeConfigError(t, err, "invalid CORS_ALLOWED_ORIGINS")
			if strings.Contains(err.Error(), raw) && raw != " " && raw != "," {
				t.Fatalf("error leaked raw origin %q: %q", raw, err.Error())
			}
		})
	}
}

func TestEdgePoolDefaults(t *testing.T) {
	if defaultEdgeMaxOpenConns != 12 || defaultEdgeMaxIdleConns != 4 {
		t.Fatalf("edge pool defaults = %d/%d, want 12/4", defaultEdgeMaxOpenConns, defaultEdgeMaxIdleConns)
	}
	cfg, err := parsePoolConfigWithDefaults(envFrom(nil), defaultEdgeMaxOpenConns, defaultEdgeMaxIdleConns)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.maxOpenConns != 12 || cfg.maxIdleConns != 4 {
		t.Fatalf("unexpected edge pool defaults: %+v", cfg)
	}
	cfg, err = parsePoolConfigWithDefaults(envFrom(map[string]string{
		"DB_MAX_OPEN_CONNS": "20",
		"DB_MAX_IDLE_CONNS": "6",
	}), defaultEdgeMaxOpenConns, defaultEdgeMaxIdleConns)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.maxOpenConns != 20 || cfg.maxIdleConns != 6 {
		t.Fatalf("unexpected edge pool overrides: %+v", cfg)
	}
	cfg, err = parsePoolConfigWithDefaults(envFrom(map[string]string{
		"DB_MAX_OPEN_CONNS": "2",
	}), defaultEdgeMaxOpenConns, defaultEdgeMaxIdleConns)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.maxOpenConns != 2 || cfg.maxIdleConns != 2 {
		t.Fatalf("expected idle to clamp to maxOpen=2, got %+v", cfg)
	}
}

func TestEdgeSubcommandDispatch(t *testing.T) {
	const secret = "dispatch-super-secret-password"
	const dsn = "postgres://messaging:" + secret + "@db:5432/messaging?sslmode=disable"

	t.Run("rejects_extra_args_without_leaking", func(t *testing.T) {
		t.Setenv("DATABASE_URL", dsn)
		for _, key := range []string{"DB_MAX_OPEN_CONNS", "DB_MAX_IDLE_CONNS", "DB_CONN_MAX_LIFETIME", "DB_CONN_MAX_IDLE_TIME"} {
			t.Setenv(key, "")
		}
		oldArgs := os.Args
		t.Cleanup(func() { os.Args = oldArgs })
		os.Args = []string{"messaging", "edge", "extra"}
		err := run()
		if err == nil {
			t.Fatal("expected error for extra edge arguments")
		}
		if err.Error() != "unknown command" {
			t.Fatalf("error = %q, want unknown command", err.Error())
		}
		if got := errorCategory(err); got != "config_error" {
			t.Fatalf("errorCategory(err) = %q, want config_error", got)
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("dispatch error leaked database password: %q", err.Error())
		}
	})

	t.Run("parses_edge_config_before_connecting", func(t *testing.T) {
		t.Setenv("DATABASE_URL", dsn)
		t.Setenv("REDIS_URL", "")
		for _, key := range []string{"DB_MAX_OPEN_CONNS", "DB_MAX_IDLE_CONNS", "DB_CONN_MAX_LIFETIME", "DB_CONN_MAX_IDLE_TIME"} {
			t.Setenv(key, "")
		}
		oldArgs := os.Args
		t.Cleanup(func() { os.Args = oldArgs })
		os.Args = []string{"messaging", "edge"}
		err := run()
		if err == nil {
			t.Fatal("expected error for missing redis URL")
		}
		if err.Error() != "invalid messaging redis URL" {
			t.Fatalf("error = %q, want invalid messaging redis URL", err.Error())
		}
		if got := errorCategory(err); got != "config_error" {
			t.Fatalf("errorCategory(err) = %q, want config_error", got)
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("dispatch error leaked database password: %q", err.Error())
		}
	})
}

func TestParseWorkerConfigRetention(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		cfg, err := parseWorkerConfig(envFrom(validWorkerEnv()))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.retention != outbox.DefaultRetentionConfig("demo") {
			t.Fatalf("retention defaults = %+v", cfg.retention)
		}
	})

	t.Run("overrides", func(t *testing.T) {
		env := validWorkerEnv()
		env["EVENT_RETENTION_TTL"] = "24h"
		env["DELIVERY_RETENTION_TTL"] = "48h"
		env["EVENT_RETENTION_SWEEP_INTERVAL"] = "1m"
		env["EVENT_RETENTION_BATCH_SIZE"] = "250"
		cfg, err := parseWorkerConfig(envFrom(env))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := outbox.RetentionConfig{
			App: "demo", EventTTL: 24 * time.Hour, DeliveryTTL: 48 * time.Hour,
			SweepInterval: time.Minute, BatchSize: 250,
		}
		if cfg.retention != want {
			t.Fatalf("retention = %+v, want %+v", cfg.retention, want)
		}
	})

	t.Run("disabled_short_interval_allowed", func(t *testing.T) {
		env := validWorkerEnv()
		env["EVENT_RETENTION_TTL"] = "0s"
		env["DELIVERY_RETENTION_TTL"] = "0s"
		env["EVENT_RETENTION_SWEEP_INTERVAL"] = "500ms"
		cfg, err := parseWorkerConfig(envFrom(env))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.retention.Enabled() || cfg.retention.SweepInterval != 500*time.Millisecond {
			t.Fatalf("retention = %+v", cfg.retention)
		}
	})

	invalid := []struct {
		name    string
		env     map[string]string
		wantErr string
	}{
		{"event_ttl_negative", map[string]string{"EVENT_RETENTION_TTL": "-1s"}, "invalid EVENT_RETENTION_TTL"},
		{"event_ttl_too_small", map[string]string{"EVENT_RETENTION_TTL": "123ns"}, "invalid EVENT_RETENTION_TTL"},
		{"event_ttl_invalid", map[string]string{"EVENT_RETENTION_TTL": "secret-duration"}, "invalid EVENT_RETENTION_TTL"},
		{"delivery_ttl_negative", map[string]string{"DELIVERY_RETENTION_TTL": "-1h"}, "invalid DELIVERY_RETENTION_TTL"},
		{"delivery_ttl_invalid", map[string]string{"DELIVERY_RETENTION_TTL": "secret-duration"}, "invalid DELIVERY_RETENTION_TTL"},
		{"interval_too_short", map[string]string{"EVENT_RETENTION_SWEEP_INTERVAL": "500ms"}, "invalid EVENT_RETENTION_SWEEP_INTERVAL"},
		{"interval_negative", map[string]string{"EVENT_RETENTION_SWEEP_INTERVAL": "-1s"}, "invalid EVENT_RETENTION_SWEEP_INTERVAL"},
		{"interval_invalid", map[string]string{"EVENT_RETENTION_SWEEP_INTERVAL": "secret-duration"}, "invalid EVENT_RETENTION_SWEEP_INTERVAL"},
		{"batch_zero", map[string]string{"EVENT_RETENTION_BATCH_SIZE": "0"}, "invalid EVENT_RETENTION_BATCH_SIZE"},
		{"batch_too_high", map[string]string{"EVENT_RETENTION_BATCH_SIZE": "10001"}, "invalid EVENT_RETENTION_BATCH_SIZE"},
		{"batch_invalid", map[string]string{"EVENT_RETENTION_BATCH_SIZE": "secret-batch"}, "invalid EVENT_RETENTION_BATCH_SIZE"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			env := validWorkerEnv()
			for k, v := range tc.env {
				env[k] = v
			}
			_, err := parseWorkerConfig(envFrom(env))
			if err == nil || err.Error() != tc.wantErr {
				t.Fatalf("error = %v, want %q", err, tc.wantErr)
			}
			if got := errorCategory(err); got != "config_error" {
				t.Fatalf("errorCategory = %q, want config_error", got)
			}
			if strings.Contains(err.Error(), "secret-") {
				t.Fatalf("error leaked env value: %q", err.Error())
			}
		})
	}
}

func TestParseSweepConfig(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		cfg, err := parseSweepConfig(envFrom(map[string]string{"APP_ID": "demo"}), nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.app != "demo" || cfg.eventTTL != 168*time.Hour || cfg.deliveryTTL != 168*time.Hour ||
			cfg.batchSize != 1000 || cfg.maxBatches != 100 {
			t.Fatalf("unexpected sweep defaults: %+v", cfg)
		}
	})

	t.Run("env_overrides", func(t *testing.T) {
		cfg, err := parseSweepConfig(envFrom(map[string]string{
			"APP_ID":                      "campusly.demo",
			"EVENT_RETENTION_TTL":         "12h",
			"DELIVERY_RETENTION_TTL":      "0s",
			"EVENT_RETENTION_BATCH_SIZE":  "250",
			"EVENT_RETENTION_MAX_BATCHES": "7",
		}), nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.app != "campusly.demo" || cfg.eventTTL != 12*time.Hour || cfg.deliveryTTL != 0 ||
			cfg.batchSize != 250 || cfg.maxBatches != 7 {
			t.Fatalf("unexpected sweep config: %+v", cfg)
		}
	})

	t.Run("flag_overrides_env", func(t *testing.T) {
		env := map[string]string{"APP_ID": "demo", "EVENT_RETENTION_MAX_BATCHES": "7"}
		cfg, err := parseSweepConfig(envFrom(env), []string{"-max-batches", "3"})
		if err != nil || cfg.maxBatches != 3 {
			t.Fatalf("parseSweepConfig -max-batches = %+v, %v", cfg, err)
		}
		cfg, err = parseSweepConfig(envFrom(env), []string{"--max-batches=4"})
		if err != nil || cfg.maxBatches != 4 {
			t.Fatalf("parseSweepConfig --max-batches= = %+v, %v", cfg, err)
		}
		cfg, err = parseSweepConfig(envFrom(env), []string{"-max-batches=5"})
		if err != nil || cfg.maxBatches != 5 {
			t.Fatalf("parseSweepConfig -max-batches= = %+v, %v", cfg, err)
		}
	})

	invalid := []struct {
		name    string
		env     map[string]string
		args    []string
		wantErr string
	}{
		{"bad_app", map[string]string{"APP_ID": ""}, nil, "invalid messaging app ID"},
		{"event_ttl_negative", map[string]string{"APP_ID": "demo", "EVENT_RETENTION_TTL": "-1s"}, nil, "invalid EVENT_RETENTION_TTL"},
		{"delivery_ttl_invalid", map[string]string{"APP_ID": "demo", "DELIVERY_RETENTION_TTL": "secret"}, nil, "invalid DELIVERY_RETENTION_TTL"},
		{"batch_zero", map[string]string{"APP_ID": "demo", "EVENT_RETENTION_BATCH_SIZE": "0"}, nil, "invalid EVENT_RETENTION_BATCH_SIZE"},
		{"batch_too_high", map[string]string{"APP_ID": "demo", "EVENT_RETENTION_BATCH_SIZE": "10001"}, nil, "invalid EVENT_RETENTION_BATCH_SIZE"},
		{"max_batches_zero", map[string]string{"APP_ID": "demo", "EVENT_RETENTION_MAX_BATCHES": "0"}, nil, "invalid EVENT_RETENTION_MAX_BATCHES"},
		{"max_batches_negative", map[string]string{"APP_ID": "demo", "EVENT_RETENTION_MAX_BATCHES": "-1"}, nil, "invalid EVENT_RETENTION_MAX_BATCHES"},
		{"max_batches_too_high", map[string]string{"APP_ID": "demo", "EVENT_RETENTION_MAX_BATCHES": "10001"}, nil, "invalid EVENT_RETENTION_MAX_BATCHES"},
		{"max_batches_invalid", map[string]string{"APP_ID": "demo", "EVENT_RETENTION_MAX_BATCHES": "secret"}, nil, "invalid EVENT_RETENTION_MAX_BATCHES"},
		{"unknown_arg", map[string]string{"APP_ID": "demo"}, []string{"extra"}, "unknown command"},
		{"flag_missing_value", map[string]string{"APP_ID": "demo"}, []string{"-max-batches"}, "invalid EVENT_RETENTION_MAX_BATCHES"},
		{"flag_invalid_value", map[string]string{"APP_ID": "demo"}, []string{"-max-batches", "secret"}, "invalid EVENT_RETENTION_MAX_BATCHES"},
		{"flag_zero_value", map[string]string{"APP_ID": "demo"}, []string{"-max-batches=0"}, "invalid EVENT_RETENTION_MAX_BATCHES"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseSweepConfig(envFrom(tc.env), tc.args)
			if err == nil || err.Error() != tc.wantErr {
				t.Fatalf("error = %v, want %q", err, tc.wantErr)
			}
			if got := errorCategory(err); got != "config_error" {
				t.Fatalf("errorCategory = %q, want config_error", got)
			}
			if strings.Contains(err.Error(), "secret") {
				t.Fatalf("error leaked env value: %q", err.Error())
			}
		})
	}
}

type fakeSweepStore struct {
	eventFn    func(app string, ttl time.Duration, batch int) (int64, int64, error)
	deliveryFn func(app string, ttl time.Duration, batch int) (int64, error)
	eventCalls []string
	delCalls   []string
}

func (f *fakeSweepStore) SweepDurableEvents(_ context.Context, app string, retention time.Duration, batchSize int) (int64, int64, error) {
	f.eventCalls = append(f.eventCalls, fmt.Sprintf("%s/%v/%d", app, retention, batchSize))
	return f.eventFn(app, retention, batchSize)
}

func (f *fakeSweepStore) SweepTerminalDeliveries(_ context.Context, app string, retention time.Duration, batchSize int) (int64, error) {
	f.delCalls = append(f.delCalls, fmt.Sprintf("%s/%v/%d", app, retention, batchSize))
	return f.deliveryFn(app, retention, batchSize)
}

func TestRunSweepBatches(t *testing.T) {
	t.Run("drains_until_partial_batch_and_prints_summary", func(t *testing.T) {
		var eventStep, deliveryStep int
		trimSeqs := []int64{30, 60, 90}
		eventDeletes := []int64{3, 3, 1}
		deliveryDeletes := []int64{3, 1}
		store := &fakeSweepStore{
			eventFn: func(app string, ttl time.Duration, batch int) (int64, int64, error) {
				i := eventStep
				eventStep++
				return eventDeletes[i], trimSeqs[i], nil
			},
			deliveryFn: func(app string, ttl time.Duration, batch int) (int64, error) {
				i := deliveryStep
				deliveryStep++
				return deliveryDeletes[i], nil
			},
		}
		cfg := sweepConfig{app: "demo", eventTTL: 24 * time.Hour, deliveryTTL: 48 * time.Hour, batchSize: 3, maxBatches: 100}
		var out bytes.Buffer
		if err := runSweepBatches(t.Context(), cfg, store, &out); err != nil {
			t.Fatal(err)
		}
		if eventStep != 3 || deliveryStep != 2 {
			t.Fatalf("calls events=%d deliveries=%d, want 3/2", eventStep, deliveryStep)
		}
		if len(store.eventCalls) != 3 || store.eventCalls[0] != "demo/24h0m0s/3" || len(store.delCalls) != 2 || store.delCalls[0] != "demo/48h0m0s/3" {
			t.Fatalf("unexpected store calls: %v %v", store.eventCalls, store.delCalls)
		}
		if got := strings.TrimSpace(out.String()); got != `{"events_deleted":7,"deliveries_deleted":4,"trim_seq":90}` {
			t.Fatalf("summary = %q", got)
		}
	})

	t.Run("caps_at_max_batches", func(t *testing.T) {
		store := &fakeSweepStore{
			eventFn:    func(string, time.Duration, int) (int64, int64, error) { return 3, 12, nil },
			deliveryFn: func(string, time.Duration, int) (int64, error) { return 3, nil },
		}
		cfg := sweepConfig{app: "demo", eventTTL: time.Hour, deliveryTTL: time.Hour, batchSize: 3, maxBatches: 2}
		var out bytes.Buffer
		if err := runSweepBatches(t.Context(), cfg, store, &out); err != nil {
			t.Fatal(err)
		}
		if len(store.eventCalls) != 2 || len(store.delCalls) != 2 {
			t.Fatalf("calls events=%d deliveries=%d, want 2/2", len(store.eventCalls), len(store.delCalls))
		}
		if got := strings.TrimSpace(out.String()); got != `{"events_deleted":6,"deliveries_deleted":6,"trim_seq":12}` {
			t.Fatalf("summary = %q", got)
		}
	})

	t.Run("disabled_sweeps_do_not_call_store", func(t *testing.T) {
		store := &fakeSweepStore{
			eventFn: func(string, time.Duration, int) (int64, int64, error) {
				t.Error("event sweep called")
				return 0, 0, nil
			},
			deliveryFn: func(string, time.Duration, int) (int64, error) { t.Error("delivery sweep called"); return 0, nil },
		}
		cfg := sweepConfig{app: "demo", batchSize: 1000, maxBatches: 100}
		var out bytes.Buffer
		if err := runSweepBatches(t.Context(), cfg, store, &out); err != nil {
			t.Fatal(err)
		}
		if got := strings.TrimSpace(out.String()); got != `{"events_deleted":0,"deliveries_deleted":0,"trim_seq":0}` {
			t.Fatalf("summary = %q", got)
		}
	})

	t.Run("delivery_only_sweep", func(t *testing.T) {
		store := &fakeSweepStore{
			eventFn: func(string, time.Duration, int) (int64, int64, error) {
				t.Error("event sweep called")
				return 0, 0, nil
			},
			deliveryFn: func(string, time.Duration, int) (int64, error) { return 2, nil },
		}
		cfg := sweepConfig{app: "demo", deliveryTTL: time.Hour, batchSize: 100, maxBatches: 2}
		var out bytes.Buffer
		if err := runSweepBatches(t.Context(), cfg, store, &out); err != nil {
			t.Fatal(err)
		}
		if len(store.eventCalls) != 0 || len(store.delCalls) != 1 {
			t.Fatalf("unexpected calls: events=%d deliveries=%d", len(store.eventCalls), len(store.delCalls))
		}
		if got := strings.TrimSpace(out.String()); got != `{"events_deleted":0,"deliveries_deleted":2,"trim_seq":0}` {
			t.Fatalf("summary = %q", got)
		}
	})

	t.Run("errors_surface_sanitized_reason", func(t *testing.T) {
		boom := errors.New("secret raw database detail")
		store := &fakeSweepStore{
			eventFn: func(string, time.Duration, int) (int64, int64, error) { return 0, 0, boom },
			deliveryFn: func(string, time.Duration, int) (int64, error) {
				t.Error("delivery called after event error")
				return 0, nil
			},
		}
		cfg := sweepConfig{app: "demo", eventTTL: time.Hour, deliveryTTL: time.Hour, batchSize: 100, maxBatches: 1}
		var out bytes.Buffer
		err := runSweepBatches(t.Context(), cfg, store, &out)
		if err == nil || err.Error() != "event retention sweep failed" || !errors.Is(err, boom) {
			t.Fatalf("error = %v", err)
		}
		if out.Len() != 0 || len(store.delCalls) != 0 {
			t.Fatalf("unexpected output/calls after error: out=%q calls=%v", out.String(), store.delCalls)
		}

		boom = errors.New("secret delivery detail")
		store = &fakeSweepStore{
			eventFn:    func(string, time.Duration, int) (int64, int64, error) { return 1, 5, nil },
			deliveryFn: func(string, time.Duration, int) (int64, error) { return 0, boom },
		}
		cfg = sweepConfig{app: "demo", eventTTL: 0, deliveryTTL: time.Hour, batchSize: 100, maxBatches: 1}
		err = runSweepBatches(t.Context(), cfg, store, &out)
		if err == nil || err.Error() != "delivery retention sweep failed" || !errors.Is(err, boom) {
			t.Fatalf("delivery error = %v", err)
		}
	})
}

func TestSweepSubcommandDispatch(t *testing.T) {
	const secret = "sweep-dispatch-super-secret-password"
	const dsn = "postgres://messaging:" + secret + "@db:5432/messaging?sslmode=disable"
	clearEnv := func(t *testing.T) {
		t.Setenv("DATABASE_URL", dsn)
		for _, key := range []string{
			"DB_MAX_OPEN_CONNS", "DB_MAX_IDLE_CONNS", "DB_CONN_MAX_LIFETIME", "DB_CONN_MAX_IDLE_TIME",
			"EVENT_RETENTION_TTL", "DELIVERY_RETENTION_TTL", "EVENT_RETENTION_BATCH_SIZE",
			"EVENT_RETENTION_MAX_BATCHES",
		} {
			t.Setenv(key, "")
		}
	}
	cases := []struct {
		name    string
		args    []string
		appID   string
		env     map[string]string
		wantErr string
	}{
		{"unknown_extra_arg", []string{"messaging", "sweep", "extra"}, "demo", nil, "unknown command"},
		{"bad_app_id", []string{"messaging", "sweep"}, "bad app", nil, "invalid messaging app ID"},
		{"bad_event_ttl", []string{"messaging", "sweep"}, "demo", map[string]string{"EVENT_RETENTION_TTL": "-1s"}, "invalid EVENT_RETENTION_TTL"},
		{"bad_max_batches_flag", []string{"messaging", "sweep", "-max-batches", "secret"}, "demo", nil, "invalid EVENT_RETENTION_MAX_BATCHES"},
		{"bad_max_batches_env", []string{"messaging", "sweep"}, "demo", map[string]string{"EVENT_RETENTION_MAX_BATCHES": "0"}, "invalid EVENT_RETENTION_MAX_BATCHES"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			t.Setenv("APP_ID", tc.appID)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			oldArgs := os.Args
			t.Cleanup(func() { os.Args = oldArgs })
			os.Args = tc.args
			err := run()
			if err == nil || err.Error() != tc.wantErr {
				t.Fatalf("error = %v, want %q", err, tc.wantErr)
			}
			if got := errorCategory(err); got != "config_error" {
				t.Fatalf("errorCategory(err) = %q, want config_error", got)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("dispatch error leaked database password: %q", err.Error())
			}
		})
	}
}
