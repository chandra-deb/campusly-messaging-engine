package identity

import (
	"crypto/ed25519"
	"crypto/rand"
	"github.com/golang-jwt/jwt/v5"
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
