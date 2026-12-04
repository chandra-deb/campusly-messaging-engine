package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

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
		{name: "unsupported_schema", err: &opError{reason: "database compatibility check failed", err: fmt.Errorf("%w: 99", migrations.ErrUnsupportedSchema)}, want: "unsupported_schema"},
		{name: "checksum_mismatch", err: &opError{reason: "messaging migration failed", err: fmt.Errorf("%w: version 1", migrations.ErrChecksumMismatch)}, want: "checksum_mismatch"},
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
