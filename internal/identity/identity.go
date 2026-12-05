// Package identity verifies messaging credentials without a network dependency.
package identity

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const Audience = "campusly-messaging-v1"
const MaxLifetime = 10 * time.Minute

// ClockLeeway tolerates small clock differences between an issuer and a verifier.
const ClockLeeway = 5 * time.Second

var name = regexp.MustCompile("^[A-Za-z0-9._-]{1,128}$")

type Principal struct {
	Kind    string `json:"kind"`
	Subject string `json:"sub"`
}

func (p Principal) Valid() bool {
	return (p.Kind == "human" || p.Kind == "agent" || p.Kind == "service") && name.MatchString(p.Subject)
}
func (p Principal) ID() string { return p.Kind + ":" + p.Subject }

type Claims struct {
	jwt.RegisteredClaims
	App   string `json:"app"`
	Kind  string `json:"kind"`
	Scope string `json:"scope"`
}

func (c Claims) Principal() Principal { return Principal{c.Kind, c.Subject} }
func (c Claims) Allows(scope string) bool {
	if scope == "" {
		return false
	}
	for _, s := range strings.Split(c.Scope, " ") {
		if s == scope {
			return true
		}
	}
	return false
}

type Verifier struct {
	issuer, app string
	keys        map[string]ed25519.PublicKey
}

func Load(issuer, app, file string) (*Verifier, error) {
	if issuer == "" || !name.MatchString(app) {
		return nil, errors.New("invalid issuer or app")
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var encoded map[string]string
	if json.Unmarshal(data, &encoded) != nil || len(encoded) == 0 {
		return nil, errors.New("empty or invalid keyring")
	}
	v := &Verifier{issuer, app, map[string]ed25519.PublicKey{}}
	for kid, key := range encoded {
		raw, err := base64.StdEncoding.DecodeString(key)
		if err != nil || len(raw) != ed25519.PublicKeySize || !name.MatchString(kid) {
			return nil, errors.New("invalid public key entry")
		}
		v.keys[kid] = ed25519.PublicKey(raw)
	}
	return v, nil
}
func (v *Verifier) Verify(raw string) (*Claims, error) {
	return v.VerifyAt(raw, time.Now())
}

// VerifyAt applies the credential policy at a single caller-supplied instant.
func (v *Verifier) VerifyAt(raw string, now time.Time) (*Claims, error) {
	c := new(Claims)
	_, err := jwt.ParseWithClaims(raw, c, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		key, ok := v.keys[kid]
		if !ok || t.Header["typ"] != "messaging+jwt" {
			return nil, errors.New("untrusted credential")
		}
		return key, nil
	}, jwt.WithValidMethods([]string{"EdDSA"}), jwt.WithLeeway(ClockLeeway), jwt.WithExpirationRequired(), jwt.WithIssuer(v.issuer), jwt.WithAudience(Audience), jwt.WithIssuedAt(),
		jwt.WithTimeFunc(func() time.Time { return now }))
	if err != nil || len(c.Audience) != 1 || c.Audience[0] != Audience || c.App != v.app || !c.Principal().Valid() || c.IssuedAt == nil || c.ExpiresAt == nil ||
		!c.ExpiresAt.After(c.IssuedAt.Time) || c.ExpiresAt.Sub(c.IssuedAt.Time) > MaxLifetime {
		return nil, errors.New("invalid messaging credential")
	}
	return c, nil
}
