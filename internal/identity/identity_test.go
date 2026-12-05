package identity

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"github.com/golang-jwt/jwt/v5"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestTrustBoundary(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	_, other, _ := ed25519.GenerateKey(rand.Reader)
	v := Verifier{"issuer", "demo", map[string]ed25519.PublicKey{"key": pub}}
	now := time.Now().Truncate(time.Second)
	base := Claims{RegisteredClaims: jwt.RegisteredClaims{Issuer: "issuer", Audience: jwt.ClaimStrings{Audience}, Subject: "123", IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(time.Minute))}, App: "demo", Kind: "human", Scope: "send"}
	for _, name := range []string{"valid", "issuer", "audience", "app", "expired", "lifetime", "missing expiry", "missing issued", "future", "kind", "subject", "kid", "type", "signature", "algorithm"} {
		t.Run(name, func(t *testing.T) {
			c := base
			signer := jwt.SigningMethod(jwt.SigningMethodEdDSA)
			var key any = priv
			kid := "key"
			typ := "messaging+jwt"
			switch name {
			case "issuer":
				c.Issuer = "other"
			case "audience":
				c.Audience = jwt.ClaimStrings{"other"}
			case "app":
				c.App = "other"
			case "expired":
				c.ExpiresAt = jwt.NewNumericDate(now.Add(-time.Minute))
			case "lifetime":
				c.ExpiresAt = jwt.NewNumericDate(now.Add(time.Hour))
			case "missing expiry":
				c.ExpiresAt = nil
			case "missing issued":
				c.IssuedAt = nil
			case "future":
				c.IssuedAt = jwt.NewNumericDate(now.Add(time.Second * 30))
			case "kind":
				c.Kind = "administrator"
			case "subject":
				c.Subject = "x|y"
			case "kid":
				kid = "retired"
			case "type":
				typ = "JWT"
			case "signature":
				key = other
			case "algorithm":
				signer = jwt.SigningMethodHS256
				key = []byte(pub)
			}
			tok := jwt.NewWithClaims(signer, c)
			tok.Header["kid"] = kid
			tok.Header["typ"] = typ
			raw, err := tok.SignedString(key)
			if err != nil {
				t.Fatal(err)
			}
			_, err = v.Verify(raw)
			if (err == nil) != (name == "valid") {
				t.Fatalf("unexpected verification result: %v", err)
			}
		})
	}
}

func signCredential(t *testing.T, key ed25519.PrivateKey, kid string, c Claims) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, c)
	tok.Header["kid"] = kid
	tok.Header["typ"] = "messaging+jwt"
	raw, err := tok.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestStrictSingleAudience(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	v := Verifier{"issuer", "demo", map[string]ed25519.PublicKey{"key": pub}}
	now := time.Now().Truncate(time.Second)
	cases := []struct {
		name string
		aud  jwt.ClaimStrings
		want bool
	}{
		{"single exact audience", jwt.ClaimStrings{Audience}, true},
		{"multi audience leading other", jwt.ClaimStrings{"other", Audience}, false},
		{"multi audience trailing other", jwt.ClaimStrings{Audience, "other"}, false},
		{"duplicate audience", jwt.ClaimStrings{Audience, Audience}, false},
		{"empty audience", jwt.ClaimStrings{}, false},
		{"wrong single audience", jwt.ClaimStrings{"other"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := signCredential(t, priv, "key", Claims{
				RegisteredClaims: jwt.RegisteredClaims{
					Issuer:    "issuer",
					Audience:  tc.aud,
					Subject:   "123",
					IssuedAt:  jwt.NewNumericDate(now),
					ExpiresAt: jwt.NewNumericDate(now.Add(time.Minute)),
				},
				App:   "demo",
				Kind:  "human",
				Scope: "send",
			})
			_, err := v.Verify(raw)
			if (err == nil) != tc.want {
				t.Fatalf("Verify(aud=%v) error = %v, want accepted %v", tc.aud, err, tc.want)
			}
		})
	}
}

func TestClockLeeway(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	v := Verifier{"issuer", "demo", map[string]ed25519.PublicKey{"key": pub}}
	now := time.Now().Truncate(time.Second)
	sign := func(iat, exp time.Time) string {
		return signCredential(t, priv, "key", Claims{
			RegisteredClaims: jwt.RegisteredClaims{
				Issuer:    "issuer",
				Audience:  jwt.ClaimStrings{Audience},
				Subject:   "123",
				IssuedAt:  jwt.NewNumericDate(iat),
				ExpiresAt: jwt.NewNumericDate(exp),
			},
			App:   "demo",
			Kind:  "human",
			Scope: "send",
		})
	}
	cases := []struct {
		name string
		iat  time.Time
		exp  time.Time
		want bool
	}{
		{"issued within leeway", now.Add(4 * time.Second), now.Add(64 * time.Second), true},
		{"issued beyond leeway", now.Add(6 * time.Second), now.Add(66 * time.Second), false},
		{"expired within leeway", now.Add(-60 * time.Second), now.Add(-4 * time.Second), true},
		{"expired beyond leeway", now.Add(-60 * time.Second), now.Add(-6 * time.Second), false},
		{"maximum lifetime", now, now.Add(MaxLifetime), true},
		{"lifetime beyond maximum", now, now.Add(MaxLifetime + time.Second), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := v.Verify(sign(tc.iat, tc.exp))
			if (err == nil) != tc.want {
				t.Fatalf("Verify() error = %v, want accepted %v", err, tc.want)
			}
		})
	}
}

func TestClaimsAllows(t *testing.T) {
	cases := []struct {
		name   string
		scope  string
		target string
		want   bool
	}{
		{"single", "send", "send", true},
		{"multiple", "provision join send history", "join", true},
		{"extra spaces", "  send   join ", "send", true},
		{"extra spaces other", "  send   join ", "join", true},
		{"empty target", "send join", "", false},
		{"empty target empty scope", "", "", false},
		{"tab separator", "send\tjoin", "join", false},
		{"newline separator", "send\njoin", "join", false},
		{"carriage return separator", "send\rjoin", "join", false},
		{"nbsp separator", "send\u00a0join", "join", false},
		{"substring longer", "send", "sender", false},
		{"substring shorter", "sender", "send", false},
		{"underscore suffix", "send_all", "send", false},
		{"absent", "send join", "provision", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := Claims{Scope: tc.scope}
			if got := c.Allows(tc.target); got != tc.want {
				t.Fatalf("Allows(%q) with scope %q = %v, want %v", tc.target, tc.scope, got, tc.want)
			}
		})
	}
}

func TestLoad(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	otherPub, otherPriv, _ := ed25519.GenerateKey(rand.Reader)
	encode := func(key ed25519.PublicKey) string {
		return base64.StdEncoding.EncodeToString(key)
	}
	write := func(t *testing.T, content string) string {
		t.Helper()
		file := filepath.Join(t.TempDir(), "public.json")
		if err := os.WriteFile(file, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
		return file
	}
	now := time.Now().Truncate(time.Second)
	claims := func() Claims {
		return Claims{
			RegisteredClaims: jwt.RegisteredClaims{
				Issuer:    "local-dev",
				Audience:  jwt.ClaimStrings{Audience},
				Subject:   "123",
				IssuedAt:  jwt.NewNumericDate(now),
				ExpiresAt: jwt.NewNumericDate(now.Add(time.Minute)),
			},
			App:   "demo",
			Kind:  "human",
			Scope: "send",
		}
	}

	t.Run("missing file", func(t *testing.T) {
		if _, err := Load("local-dev", "demo", filepath.Join(t.TempDir(), "missing.json")); err == nil {
			t.Fatal("expected an error for a missing keyring file")
		}
	})
	t.Run("invalid json", func(t *testing.T) {
		if _, err := Load("local-dev", "demo", write(t, "{")); err == nil {
			t.Fatal("expected an error for invalid JSON")
		}
	})
	t.Run("empty keyring", func(t *testing.T) {
		if _, err := Load("local-dev", "demo", write(t, "{}")); err == nil {
			t.Fatal("expected an error for an empty keyring")
		}
	})
	t.Run("invalid base64", func(t *testing.T) {
		if _, err := Load("local-dev", "demo", write(t, `{"dev-1":"!!!not-base64!!!"}`)); err == nil {
			t.Fatal("expected an error for an invalid base64 key")
		}
	})
	t.Run("wrong key length", func(t *testing.T) {
		short := base64.StdEncoding.EncodeToString(make([]byte, 16))
		if _, err := Load("local-dev", "demo", write(t, `{"dev-1":"`+short+`"}`)); err == nil {
			t.Fatal("expected an error for a key with the wrong length")
		}
	})
	t.Run("invalid kid space", func(t *testing.T) {
		if _, err := Load("local-dev", "demo", write(t, `{"bad kid":"`+encode(pub)+`"}`)); err == nil {
			t.Fatal("expected an error for a kid containing a space")
		}
	})
	t.Run("invalid kid slash", func(t *testing.T) {
		if _, err := Load("local-dev", "demo", write(t, `{"bad/kid":"`+encode(pub)+`"}`)); err == nil {
			t.Fatal("expected an error for a kid containing a slash")
		}
	})
	t.Run("empty issuer", func(t *testing.T) {
		if _, err := Load("", "demo", write(t, `{"dev-1":"`+encode(pub)+`"}`)); err == nil {
			t.Fatal("expected an error for an empty issuer")
		}
	})
	t.Run("invalid app", func(t *testing.T) {
		if _, err := Load("local-dev", "bad app", write(t, `{"dev-1":"`+encode(pub)+`"}`)); err == nil {
			t.Fatal("expected an error for an invalid app")
		}
	})
	t.Run("single key", func(t *testing.T) {
		v, err := Load("local-dev", "demo", write(t, `{"dev-1":"`+encode(pub)+`"}`))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := v.Verify(signCredential(t, priv, "dev-1", claims())); err != nil {
			t.Fatalf("Verify() error = %v", err)
		}
	})
	t.Run("multiple keys", func(t *testing.T) {
		keys, err := json.Marshal(map[string]string{"dev-1": encode(pub), "dev-2": encode(otherPub)})
		if err != nil {
			t.Fatal(err)
		}
		v, err := Load("local-dev", "demo", write(t, string(keys)))
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			kid string
			key ed25519.PrivateKey
		}{{"dev-1", priv}, {"dev-2", otherPriv}} {
			if _, err := v.Verify(signCredential(t, tc.key, tc.kid, claims())); err != nil {
				t.Fatalf("Verify() with kid %q error = %v", tc.kid, err)
			}
		}
	})
}

func TestVerifyAtBoundaries(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	v := Verifier{"issuer", "demo", map[string]ed25519.PublicKey{"key": pub}}
	iat := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	exp := iat.Add(MaxLifetime)
	raw := signCredential(t, priv, "key", Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer: "issuer", Audience: jwt.ClaimStrings{Audience}, Subject: "123",
			IssuedAt: jwt.NewNumericDate(iat), ExpiresAt: jwt.NewNumericDate(exp),
		},
		App: "demo", Kind: "human",
	})
	for _, tc := range []struct {
		name  string
		now   time.Time
		valid bool
	}{
		{"before iat leeway", iat.Add(-ClockLeeway - time.Nanosecond), false},
		{"at iat leeway", iat.Add(-ClockLeeway), true},
		{"before expiry", exp.Add(-time.Nanosecond), true},
		{"at expiry", exp, true},
		{"before expiry cutoff", exp.Add(ClockLeeway - time.Nanosecond), true},
		{"at expiry cutoff", exp.Add(ClockLeeway), false},
		{"after expiry cutoff", exp.Add(ClockLeeway + time.Nanosecond), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claims, err := v.VerifyAt(raw, tc.now)
			if (err == nil) != tc.valid || (claims != nil) != tc.valid {
				t.Fatalf("VerifyAt(%s) error = %v, want valid %v", tc.now, err, tc.valid)
			}
		})
	}
	t.Run("concurrent", func(t *testing.T) {
		errs := make(chan error, 16)
		for i := range 16 {
			wantValid := i%2 == 0
			now := exp.Add(ClockLeeway - time.Millisecond)
			if !wantValid {
				now = exp.Add(ClockLeeway)
			}
			go func(check time.Time, valid bool) {
				claims, err := v.VerifyAt(raw, check)
				if (err == nil) != valid || (claims != nil) != valid {
					errs <- errors.New("unexpected VerifyAt concurrency result")
					return
				}
				errs <- nil
			}(now, wantValid)
		}
		for range 16 {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
	})
}
