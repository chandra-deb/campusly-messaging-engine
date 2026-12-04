// Local development helper. Its private key is never loaded by the server.
package main

import (
	"campusly.dev/messaging/internal/identity"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/golang-jwt/jwt/v5"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"
)

var errUsage = errors.New("usage: devissuer init DIR | token [-issuer ISSUER] [-app APP] [-kid KID] [-ttl TTL] DIR KIND SUBJECT 'scopes'")

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		log.Fatal(err)
	}
}

func run(args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return errUsage
	}
	switch args[0] {
	case "init":
		if len(args) != 2 {
			return errUsage
		}
		return initKeyring(args[1])
	case "token":
		return issueToken(args[1:], stdout)
	default:
		return errUsage
	}
}

func initKeyring(dir string) error {
	// Exclusive directory creation prevents accidentally replacing an active key.
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	keys, err := json.Marshal(map[string]string{"dev-1": base64.StdEncoding.EncodeToString(pub)})
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, "signing.key"), priv, 0600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "public.json"), keys, 0644)
}

func issueToken(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("token", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	issuer := fs.String("issuer", "local-dev", "token issuer")
	app := fs.String("app", "demo", "application name")
	kid := fs.String("kid", "dev-1", "key identifier")
	ttl := fs.Duration("ttl", 5*time.Minute, "credential lifetime")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 4 {
		return errUsage
	}
	if *ttl <= 0 {
		return errors.New("ttl must be positive")
	}
	p := identity.Principal{Kind: fs.Arg(1), Subject: fs.Arg(2)}
	if !p.Valid() {
		return errors.New("invalid principal")
	}
	priv, err := os.ReadFile(filepath.Join(fs.Arg(0), "signing.key"))
	if err != nil || len(priv) != ed25519.PrivateKeySize {
		return errors.New("invalid development key")
	}
	now := time.Now()
	c := identity.Claims{RegisteredClaims: jwt.RegisteredClaims{Issuer: *issuer, Subject: p.Subject, Audience: jwt.ClaimStrings{identity.Audience}, IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(*ttl))}, App: *app, Kind: p.Kind, Scope: fs.Arg(3)}
	t := jwt.NewWithClaims(jwt.SigningMethodEdDSA, c)
	t.Header["kid"] = *kid
	t.Header["typ"] = "messaging+jwt"
	raw, err := t.SignedString(ed25519.PrivateKey(priv))
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, raw)
	return err
}
