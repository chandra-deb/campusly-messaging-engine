// Package edge serves authorized, metadata-only live messaging hints.
package edge

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"campusly.dev/messaging/internal/origin"
)

var (
	appName = regexp.MustCompile("^[A-Za-z0-9._-]{1,128}$")
	uuid    = regexp.MustCompile("^[0-9A-Fa-f]{8}(-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}$")
)

type Config struct {
	App                  string
	AllowedOrigins       []string
	MaxConnections       int
	MaxPendingAdmissions int
	AdmissionTimeout     time.Duration
	RevalidationInterval time.Duration
	RevalidationTimeout  time.Duration
	SubscribeTimeout     time.Duration
	MaxQueueHints        int
	MaxQueueBytes        int
	WriteTimeout         time.Duration
	PingInterval         time.Duration
	PongTimeout          time.Duration
	DrainTimeout         time.Duration
	ReadyTimeout         time.Duration
}

func DefaultConfig(app string) Config {
	return Config{
		App:                  app,
		MaxConnections:       1000,
		MaxPendingAdmissions: 128,
		AdmissionTimeout:     5 * time.Second,
		RevalidationInterval: 15 * time.Second,
		RevalidationTimeout:  2 * time.Second,
		SubscribeTimeout:     2 * time.Second,
		MaxQueueHints:        256,
		MaxQueueBytes:        65536,
		WriteTimeout:         10 * time.Second,
		PingInterval:         30 * time.Second,
		PongTimeout:          10 * time.Second,
		DrainTimeout:         10 * time.Second,
		ReadyTimeout:         time.Second,
	}
}

func (c Config) Validate() error {
	if !appName.MatchString(c.App) {
		return errors.New("invalid edge app")
	}
	for _, bound := range []struct {
		name            string
		value, min, max int
	}{
		{"max connections", c.MaxConnections, 1, 100000},
		{"max pending admissions", c.MaxPendingAdmissions, 1, c.MaxConnections},
		{"max queue hints", c.MaxQueueHints, 1, 4096},
		{"max queue bytes", c.MaxQueueBytes, 512, 4194304},
	} {
		if bound.value < bound.min || bound.value > bound.max {
			return fmt.Errorf("edge %s out of range", bound.name)
		}
	}
	for _, bound := range []struct {
		name            string
		value, min, max time.Duration
	}{
		{"admission timeout", c.AdmissionTimeout, 100 * time.Millisecond, 30 * time.Second},
		{"revalidation interval", c.RevalidationInterval, 100 * time.Millisecond, 5 * time.Minute},
		{"revalidation timeout", c.RevalidationTimeout, 100 * time.Millisecond, 30 * time.Second},
		{"subscribe timeout", c.SubscribeTimeout, 100 * time.Millisecond, 30 * time.Second},
		{"write timeout", c.WriteTimeout, 100 * time.Millisecond, 60 * time.Second},
		{"ping interval", c.PingInterval, 100 * time.Millisecond, 5 * time.Minute},
		{"pong timeout", c.PongTimeout, 100 * time.Millisecond, 60 * time.Second},
		{"drain timeout", c.DrainTimeout, 500 * time.Millisecond, 60 * time.Second},
		{"ready timeout", c.ReadyTimeout, 100 * time.Millisecond, 10 * time.Second},
	} {
		if bound.value < bound.min || bound.value > bound.max {
			return fmt.Errorf("edge %s out of range", bound.name)
		}
	}
	for _, allowed := range c.AllowedOrigins {
		if _, err := origin.CanonicalOrigin(allowed); err != nil {
			return err
		}
	}
	return nil
}

// ParseAllowedOrigins delegates to the shared origin parser so messaging edge
// and the HTTP API enforce identical allowlist semantics.
func ParseAllowedOrigins(raw string) ([]string, error) {
	return origin.ParseAllowedOrigins(raw)
}

// canonicalOrigin remains as a thin wrapper for edge server and test callers.
func canonicalOrigin(raw string) (string, error) {
	return origin.CanonicalOrigin(raw)
}
