// Local development helper. Its private key is never loaded by the server.
package main

import (
	"campusly.dev/messaging/internal/identity"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/golang-jwt/jwt/v5"
	"log"
	"os"
	"path/filepath"
	"time"
)

func main() {
	args := os.Args[1:]
	if len(args) == 2 && args[0] == "init" {
		// Exclusive directory creation prevents accidentally replacing an active key.
		dir := args[1]
		if err := os.Mkdir(dir, 0700); err != nil {
			log.Fatal(err)
		}
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			log.Fatal(err)
		}
		keys, _ := json.Marshal(map[string]string{"dev-1": base64.StdEncoding.EncodeToString(pub)})
		if err = os.WriteFile(filepath.Join(dir, "signing.key"), priv, 0600); err != nil {
			log.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "public.json"), keys, 0644); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(args) != 5 || args[0] != "token" {
		log.Fatal("usage: devissuer init DIR | token DIR KIND SUBJECT 'scopes'")
	}
	p := identity.Principal{Kind: args[2], Subject: args[3]}
	if !p.Valid() {
		log.Fatal("invalid principal")
	}
	priv, err := os.ReadFile(filepath.Join(args[1], "signing.key"))
	if err != nil || len(priv) != ed25519.PrivateKeySize {
		log.Fatal("invalid development key")
	}
	now := time.Now()
	c := identity.Claims{RegisteredClaims: jwt.RegisteredClaims{Issuer: "local-dev", Subject: p.Subject, Audience: jwt.ClaimStrings{identity.Audience}, IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(5 * time.Minute))}, App: "demo", Kind: p.Kind, Scope: args[4]}
	t := jwt.NewWithClaims(jwt.SigningMethodEdDSA, c)
	t.Header["kid"] = "dev-1"
	t.Header["typ"] = "messaging+jwt"
	raw, err := t.SignedString(ed25519.PrivateKey(priv))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(raw)
}
