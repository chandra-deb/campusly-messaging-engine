package main

import (
	"bytes"
	"campusly.dev/messaging/internal/identity"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func mustInit(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "keys")
	if err := run([]string{"init", dir}, io.Discard); err != nil {
		t.Fatalf("init: %v", err)
	}
	return dir
}

func TestInit(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "keys")
	if err := run([]string{"init", dir}, io.Discard); err != nil {
		t.Fatalf("init: %v", err)
	}
	info, err := os.Stat(filepath.Join(dir, "signing.key"))
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0600 {
		t.Fatalf("signing.key permissions = %o, want 600", perm)
	}
	data, err := os.ReadFile(filepath.Join(dir, "public.json"))
	if err != nil {
		t.Fatal(err)
	}
	var keys map[string]string
	if err := json.Unmarshal(data, &keys); err != nil {
		t.Fatal(err)
	}
	encoded, ok := keys["dev-1"]
	if !ok {
		t.Fatalf("public.json missing dev-1 key: %v", keys)
	}
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(raw) != ed25519.PublicKeySize {
		t.Fatalf("dev-1 is not a valid Ed25519 public key: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "public.json")); err != nil {
		t.Fatal(err)
	}
	t.Run("existing directory", func(t *testing.T) {
		if err := run([]string{"init", dir}, io.Discard); err == nil {
			t.Fatal("expected init to fail when DIR already exists")
		}
	})
	t.Run("existing empty directory", func(t *testing.T) {
		if err := run([]string{"init", t.TempDir()}, io.Discard); err == nil {
			t.Fatal("expected init to fail when DIR already exists")
		}
	})
}

func TestTokenDefault(t *testing.T) {
	dir := mustInit(t)
	var out bytes.Buffer
	if err := run([]string{"token", dir, "human", "alice", "send history"}, &out); err != nil {
		t.Fatalf("token: %v", err)
	}
	raw := strings.TrimSpace(out.String())
	if raw == "" {
		t.Fatal("token produced no output")
	}
	v, err := identity.Load("local-dev", "demo", filepath.Join(dir, "public.json"))
	if err != nil {
		t.Fatal(err)
	}
	claims, err := v.Verify(raw)
	if err != nil {
		t.Fatalf("Verify() error = %v", err)
	}
	if claims.Issuer != "local-dev" || claims.App != "demo" || claims.Kind != "human" || claims.Subject != "alice" {
		t.Fatalf("unexpected claims: issuer=%q app=%q kind=%q subject=%q", claims.Issuer, claims.App, claims.Kind, claims.Subject)
	}
	if claims.Scope != "send history" {
		t.Fatalf("scope = %q, want %q", claims.Scope, "send history")
	}
	if got := claims.ExpiresAt.Sub(claims.IssuedAt.Time); got != 5*time.Minute {
		t.Fatalf("lifetime = %v, want %v", got, 5*time.Minute)
	}
}

func TestTokenFlags(t *testing.T) {
	dir := mustInit(t)
	public := filepath.Join(dir, "public.json")

	var out bytes.Buffer
	if err := run([]string{"token", "-issuer", "partner", "-app", "demo-app", "-kid", "dev-1", "-ttl", "2m", dir, "agent", "bob", "join"}, &out); err != nil {
		t.Fatalf("token with flags: %v", err)
	}
	raw := strings.TrimSpace(out.String())

	v, err := identity.Load("partner", "demo-app", public)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := v.Verify(raw)
	if err != nil {
		t.Fatalf("Verify() error = %v", err)
	}
	if claims.Issuer != "partner" || claims.App != "demo-app" || claims.Kind != "agent" || claims.Subject != "bob" {
		t.Fatalf("unexpected claims: issuer=%q app=%q kind=%q subject=%q", claims.Issuer, claims.App, claims.Kind, claims.Subject)
	}
	if got := claims.ExpiresAt.Sub(claims.IssuedAt.Time); got != 2*time.Minute {
		t.Fatalf("lifetime = %v, want %v", got, 2*time.Minute)
	}

	parsed, _, err := jwt.NewParser().ParseUnverified(raw, &identity.Claims{})
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Header["kid"] != "dev-1" {
		t.Fatalf("kid header = %v, want dev-1", parsed.Header["kid"])
	}
	if parsed.Header["typ"] != "messaging+jwt" {
		t.Fatalf("typ header = %v, want messaging+jwt", parsed.Header["typ"])
	}

	out.Reset()
	if err := run([]string{"token", "-kid", "dev-9", dir, "human", "carol", "send"}, &out); err != nil {
		t.Fatalf("token with custom kid: %v", err)
	}
	parsed, _, err = jwt.NewParser().ParseUnverified(strings.TrimSpace(out.String()), &identity.Claims{})
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Header["kid"] != "dev-9" {
		t.Fatalf("kid header = %v, want dev-9", parsed.Header["kid"])
	}
}

func TestRunErrors(t *testing.T) {
	dir := mustInit(t)
	missing := t.TempDir()

	cases := []struct {
		name string
		args []string
	}{
		{"no arguments", nil},
		{"unknown command", []string{"bogus"}},
		{"init without dir", []string{"init"}},
		{"init with extra args", []string{"init", dir, "extra"}},
		{"token without args", []string{"token"}},
		{"token with too few positionals", []string{"token", dir, "human", "alice"}},
		{"token with too many positionals", []string{"token", dir, "human", "alice", "send", "extra"}},
		{"invalid principal kind", []string{"token", dir, "administrator", "alice", "send"}},
		{"invalid principal subject", []string{"token", dir, "human", "x|y", "send"}},
		{"missing key", []string{"token", missing, "human", "alice", "send"}},
		{"zero ttl", []string{"token", "-ttl", "0", dir, "human", "alice", "send"}},
		{"negative ttl", []string{"token", "-ttl", "-1s", dir, "human", "alice", "send"}},
		{"invalid ttl", []string{"token", "-ttl", "soon", dir, "human", "alice", "send"}},
		{"unknown flag", []string{"token", "-bogus", dir, "human", "alice", "send"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if err := run(tc.args, &out); err == nil {
				t.Fatalf("expected an error for args %v", tc.args)
			}
		})
	}
}
