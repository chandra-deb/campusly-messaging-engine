package broker

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const eventID = "A1234567-0000-1234-ABCD-123456789ABC"
const roomID = "B1234567-0000-1234-ABCD-123456789ABC"
const testChannel = "messaging:v1:app:aPp-1.2_3:conv:b1234567-0000-1234-abcd-123456789abc"

func TestHint(t *testing.T) {
	ts := time.Date(2026, 12, 4, 8, 2, 3, 123456789, time.FixedZone("test", 8*60*60))
	c, p, err := EncodeHint(eventID, EventTypeMessageCreated, "aPp-1.2_3", roomID, 3, ts)
	if err != nil || c != testChannel {
		t.Fatalf("channel %q, error %v", c, err)
	}
	var fields map[string]any
	if err := json.Unmarshal(p, &fields); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"schema_version": float64(1), "event_type": "message.created.v1", "seq": float64(3), "app": "aPp-1.2_3",
		"event_id": strings.ToLower(eventID), "conversation_id": strings.ToLower(roomID), "created_at": "2026-12-04T00:02:03.123456Z"}
	if !reflect.DeepEqual(fields, want) {
		t.Fatalf("hint = %v", fields)
	}
	if compact := new(bytes.Buffer); json.Compact(compact, p) != nil || !bytes.Equal(compact.Bytes(), p) {
		t.Fatal("non-compact hint")
	}
	for _, bad := range []struct {
		id, kind, app, room string
		seq                 int64
		at                  time.Time
	}{
		{"bad", EventTypeMessageCreated, "app", roomID, 1, ts}, {eventID, "other", "app", roomID, 1, ts},
		{eventID, EventTypeMessageCreated, "app", "bad", 1, ts}, {eventID, EventTypeMessageCreated, "app", roomID, 0, ts},
		{eventID, EventTypeMessageCreated, "app", roomID, -1, ts}, {eventID, EventTypeMessageCreated, "app", roomID, 1, time.Time{}},
		{eventID, EventTypeMessageCreated, "app", roomID, 1, time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)},
		{eventID, EventTypeMessageCreated, "app", roomID, 1, time.Date(-1, 1, 1, 0, 0, 0, 0, time.UTC)},
		{eventID, EventTypeMessageCreated, "bad:app", roomID, 1, ts},
	} {
		if c, p, err := EncodeHint(bad.id, bad.kind, bad.app, bad.room, bad.seq, bad.at); err == nil || c != "" || p != nil {
			t.Fatal("invalid hint accepted")
		}
	}
	for _, app := range []string{"", strings.Repeat("a", 129), "a:conv:b", "app\n", "a/1", "é", "a*"} {
		if _, err := Channel(app, roomID); err == nil {
			t.Errorf("accepted app %q", app)
		}
	}
	if _, err := Channel(strings.Repeat("a", 128), roomID); err != nil {
		t.Fatal(err)
	}
}

func TestParseRedisURL(t *testing.T) {
	for _, tc := range []struct {
		raw, scheme, host, user, pw string
		port                        int
	}{
		{"redis://:secret@cache", "redis", "cache", "", "secret", 6379},
		{"rediss://acl:%40%2F%23@cache:6380/0", "rediss", "cache", "acl", "@/#", 6380},
		{"redis://user:pw@[::1]:65535/", "redis", "::1", "user", "pw", 65535},
		{"redis://:pw@127.0.0.1:1", "redis", "127.0.0.1", "", "pw", 1},
	} {
		c, err := ParseRedisURL(tc.raw)
		if err != nil || c.Scheme != tc.scheme || c.Host != tc.host || c.Username != tc.user || c.Password != tc.pw || c.Port != tc.port {
			t.Fatal("valid config mismatch")
		}
	}
	for _, raw := range []string{"", "redis://", "rediss://", "http://:secret@cache", "redis:opaque", "redis://cache", "redis://user@cache",
		"redis://user:@cache", "redis://:secret@", "redis://:secret@cache:", "redis://:secret@cache:0", "redis://:secret@cache:65536",
		"redis://:secret@cache:-1", "redis://:secret@cache:nan", "redis://:%ZZ@cache", "redis://:secret@cache/1", "redis://:secret@cache//",
		"redis://:secret@cache?", "redis://:secret@cache?a=1", "redis://:secret@cache#fragment", "redis://:secret@cache#",
		"redis://:se%0D%0Acret@cache", "redis://u%00:secret@cache", "redis://:secret@cache%0A", "redis://:secret@[cache]",
		"redis://:secret@[::1", "redis://:secret@::1", "redis://:secret@a:b:123"} {
		if _, err := NewRedisClientFromURL(raw); err != ErrInvalidConfig || err.Error() != "invalid redis configuration" {
			t.Errorf("invalid URL produced %v", err)
		}
	}
	for _, cfg := range []RedisConfig{
		{Scheme: "redis", Host: "host", Password: "pw\x00"}, {Scheme: "redis", Host: "host\r", Password: "pw"},
		{Scheme: "redis", Host: "host", Password: "pw", MaxIdle: -1}, {Scheme: "redis", Host: "host", Password: "pw", MaxIdleAge: -1},
		{Scheme: "redis", Host: "host", Password: "pw", Port: -1}, {Scheme: "rediss", Host: "host", Password: "pw", TLSConfig: &tls.Config{MaxVersion: tls.VersionTLS11}},
	} {
		if _, err := NewRedisClient(cfg); err != ErrInvalidConfig {
			t.Fatalf("config error %v", err)
		}
	}
}

func TestCategories(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{nil, ""}, {ErrInvalidConfig, "config_error"}, {ErrInvalidHint, "invalid_hint"}, {ErrAuth, "redis_auth_error"}, {ErrPermission, "redis_permission_error"},
		{ErrBroker, "redis_error"}, {ErrClosed, "redis_error"}, {context.Canceled, "canceled"}, {context.DeadlineExceeded, "timeout"},
		{&net.DNSError{IsTimeout: true}, "timeout"}, {&net.OpError{Op: "dial", Err: io.EOF}, "network_error"},
		{&net.DNSError{}, "network_error"}, {errors.New("unknown"), "internal_error"},
	} {
		err := tc.err
		if err != nil {
			err = fmt.Errorf("wrapped: %w", err)
		}
		if got := ErrorCategory(err); got != tc.want {
			t.Errorf("category %q, want %q", got, tc.want)
		}
	}
}

func TestReplyBoundsAndFraming(t *testing.T) {
	body := strings.Repeat("z", maxBulk)
	for _, wire := range []string{"+OK\n", "+O\rK\r\n", ":\r\n", ":1.0\r\n", ":9223372036854775808\r\n", "*1\r\n", "$65537\r\n", "$-2\r\n", "$3\r\nabc\n\n", "+" + strings.Repeat("x", maxLine) + "\r\n"} {
		if _, err := readReply(bufio.NewReaderSize(strings.NewReader(wire), maxLine+2)); !errors.Is(err, ErrBroker) {
			t.Fatalf("invalid reply accepted (%v)", err)
		}
	}
	for _, wire := range []string{"+PASS\r\n", ":9223372036854775807\r\n", "+" + strings.Repeat("x", maxLine-1) + "\r\n", "$65536\r\n" + body + "\r\n"} {
		if _, err := readReply(bufio.NewReaderSize(strings.NewReader(wire), maxLine+2)); err != nil {
			t.Fatal(err)
		}
	}
}

// This fixture independently decodes outbound arrays, including binary arguments.
// Every command runs over a TCP (optionally TLS) connection.
type redisFixture struct {
	cfg         RedisConfig
	connections atomic.Int64
}

func serve(t *testing.T, serverTLS *tls.Config, handle func(conn net.Conn, number int64, args []string) bool) *redisFixture {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	f := &redisFixture{cfg: RedisConfig{Scheme: "redis", Host: "127.0.0.1", Port: port, Password: "secret"}}
	if serverTLS != nil {
		listener = tls.NewListener(listener, serverTLS)
		f.cfg.Scheme = "rediss"
	}
	var wg sync.WaitGroup
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			number := f.connections.Add(1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer conn.Close()
				r := bufio.NewReader(conn)
				for {
					args, err := readCommand(r)
					if err != nil {
						return
					}
					if !handle(conn, number, args) {
						return
					}
				}
			}()
		}
	}()
	t.Cleanup(func() { listener.Close(); <-done; wg.Wait() })
	return f
}

func readCommand(r *bufio.Reader) ([]string, error) {
	number := func(prefix byte, max int) (int, error) {
		line, err := r.ReadString('\n')
		if err != nil {
			return 0, err
		}
		if len(line) < 4 || line[0] != prefix || !strings.HasSuffix(line, "\r\n") {
			return 0, errors.New("bad command header")
		}
		n, err := strconv.Atoi(line[1 : len(line)-2])
		if err != nil || n < 0 || n > max {
			return 0, errors.New("bad command length")
		}
		return n, nil
	}
	n, err := number('*', 3)
	if err != nil || n == 0 {
		return nil, errors.New("missing command")
	}
	args := make([]string, n)
	for i := range args {
		size, err := number('$', 1<<20)
		if err != nil {
			return nil, err
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		if string(buf[size:]) != "\r\n" {
			return nil, errors.New("missing terminator")
		}
		args[i] = string(buf[:size])
	}
	return args, nil
}

func openClient(t *testing.T, cfg RedisConfig) *RedisClient {
	t.Helper()
	c, err := NewRedisClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestPublishAndPool(t *testing.T) {
	for _, username := range []string{"", "acl"} {
		t.Run("user_"+username, func(t *testing.T) {
			payload := []byte{0, 255, '\r', '\n', '$', '*'}
			var publishes atomic.Int64
			f := serve(t, nil, func(c net.Conn, _ int64, args []string) bool {
				switch args[0] {
				case "AUTH":
					want := []string{"AUTH", "secret"}
					if username != "" {
						want = []string{"AUTH", username, "secret"}
					}
					if !reflect.DeepEqual(args, want) {
						t.Error("wrong AUTH arguments")
					}
					io.WriteString(c, "+OK\r\n")
				case "PING":
					io.WriteString(c, "+PONG\r\n")
				case "PUBLISH":
					if !reflect.DeepEqual(args, []string{"PUBLISH", testChannel, string(payload)}) {
						t.Error("wrong PUBLISH arguments")
					}
					fmt.Fprintf(c, ":%d\r\n", publishes.Add(1)-1)
				default:
					t.Error("unexpected command")
				}
				return true
			})
			f.cfg.Username = username
			c := openClient(t, f.cfg)
			for _, bad := range []string{"", "wrong", "\r\n", testChannel + " *"} {
				if _, err := c.Publish(t.Context(), bad, payload); err == nil {
					t.Fatal("accepted invalid channel")
				}
			}
			if err := c.Ping(t.Context()); err != nil {
				t.Fatal(err)
			}
			for i := int64(0); i < 2; i++ {
				if n, err := c.Publish(t.Context(), testChannel, payload); err != nil || n != i {
					t.Fatalf("publish = %d,%v", n, err)
				}
			}
			if f.connections.Load() != 1 {
				t.Fatal("failed to reuse idle connection")
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if err := c.Ping(t.Context()); err != ErrClosed {
				t.Fatal(err)
			}
		})
	}
}

func TestRedisErrorsDiscardConnection(t *testing.T) {
	for _, tc := range []struct {
		name, at, response string
		want               error
	}{
		{"wrongpass", "AUTH", "-WRONGPASS secret host\r\n", ErrAuth},
		{"noauth", "PUBLISH", "-NOAUTH secret\r\n", ErrAuth},
		{"noperm", "PUBLISH", "-NOPERM secret channel\r\n", ErrPermission},
		{"acl", "AUTH", "-NOPERM secret\r\n", ErrPermission},
		{"broker", "PUBLISH", "-ERR secret host\r\n", ErrBroker},
		{"bulk", "PUBLISH", "$1\r\n0\r\n", ErrBroker},
		{"negative", "PUBLISH", ":-1\r\n", ErrBroker},
		{"status", "PING", "+OK\r\n", ErrBroker},
		{"oversize", "PING", "+" + strings.Repeat("s", 5000) + "\r\n", ErrBroker},
		{"bad_auth", "AUTH", "+PONG\r\n", ErrBroker},
		{"trailing_auth", "AUTH", "+OK\r\n+EXTRA\r\n", ErrBroker},
		{"trailing_publish", "PUBLISH", ":1\r\n+EXTRA\r\n", ErrBroker},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := serve(t, nil, func(c net.Conn, conn int64, args []string) bool {
				switch {
				case conn == 1 && args[0] == tc.at:
					io.WriteString(c, tc.response)
				case args[0] == "AUTH":
					io.WriteString(c, "+OK\r\n")
				case args[0] == "PING":
					io.WriteString(c, "+PONG\r\n")
				default:
					io.WriteString(c, ":1\r\n")
				}
				return true
			})
			c := openClient(t, f.cfg)
			if tc.at != "AUTH" {
				// For PING error scenarios, prime the pool with a PUBLISH.
				if tc.at == "PING" {
					if _, err := c.Publish(t.Context(), testChannel, nil); err != nil {
						t.Fatal(err)
					}
				} else if err := c.Ping(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			var err error
			if tc.at == "PUBLISH" {
				_, err = c.Publish(t.Context(), testChannel, nil)
			} else {
				err = c.Ping(t.Context())
			}
			if err != tc.want {
				t.Errorf("error = %v, want sanitized sentinel %v", err, tc.want)
			}
			if err := c.Ping(t.Context()); err != nil || f.connections.Load() != 2 {
				t.Fatalf("after discard %v, connections %d", err, f.connections.Load())
			}
		})
	}
}

func TestStaleSocketRetriesOnlyOnce(t *testing.T) {
	for _, succeed := range []bool{true, false} {
		t.Run(strconv.FormatBool(succeed), func(t *testing.T) {
			var auths, transmissions atomic.Int64
			f := serve(t, nil, func(c net.Conn, conn int64, args []string) bool {
				switch args[0] {
				case "AUTH":
					auths.Add(1)
					io.WriteString(c, "+OK\r\n")
				case "PING":
					io.WriteString(c, "+PONG\r\n")
				case "PUBLISH":
					transmissions.Add(1)
					if conn == 1 || !succeed {
						return false
					}
					io.WriteString(c, ":2\r\n")
				}
				return true
			})
			c := openClient(t, f.cfg)
			if err := c.Ping(t.Context()); err != nil {
				t.Fatal(err)
			}
			n, err := c.Publish(t.Context(), testChannel, nil)
			if succeed && (err != nil || n != 2) || !succeed && ErrorCategory(err) != "network_error" {
				t.Fatalf("result %d,%v", n, err)
			}
			if auths.Load() != 2 || transmissions.Load() != 2 {
				t.Fatalf("AUTH %d PUBLISH %d", auths.Load(), transmissions.Load())
			}
		})
	}
}

func TestInterruptedReadDiscardsConnection(t *testing.T) {
	for _, timeout := range []bool{true, false} {
		t.Run(strconv.FormatBool(timeout), func(t *testing.T) {
			reading := make(chan struct{})
			f := serve(t, nil, func(c net.Conn, conn int64, args []string) bool {
				switch {
				case args[0] == "AUTH":
					io.WriteString(c, "+OK\r\n")
				case args[0] == "PUBLISH" && conn == 1:
					close(reading) // deliberately withhold the reply
				default:
					io.WriteString(c, "+PONG\r\n")
				}
				return true
			})
			c := openClient(t, f.cfg)
			if err := c.Ping(t.Context()); err != nil {
				t.Fatal(err)
			}
			var ctx context.Context
			var cancel context.CancelFunc
			want := context.Canceled
			if timeout {
				ctx, cancel = context.WithTimeout(t.Context(), 150*time.Millisecond)
				want = context.DeadlineExceeded
			} else {
				ctx, cancel = context.WithCancel(t.Context())
			}
			defer cancel()
			done := make(chan error, 1)
			go func() { _, err := c.Publish(ctx, testChannel, nil); done <- err }()
			select {
			case <-reading:
			case <-time.After(time.Second):
				t.Fatal("publish did not reach server")
			}
			if !timeout {
				cancel()
			}
			select {
			case err := <-done:
				if !errors.Is(err, want) {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("stalled read")
			}
			if f.connections.Load() != 1 {
				t.Fatal("unexpected retry")
			}
			if err := c.Ping(t.Context()); err != nil || f.connections.Load() != 2 {
				t.Fatalf("discard failed: %v", err)
			}
		})
	}
}

func TestTLSAndConcurrentCalls(t *testing.T) {
	certServer := httptest.NewTLSServer(nil)
	defer certServer.Close()
	roots := x509.NewCertPool()
	roots.AddCert(certServer.Certificate())
	f := serve(t, &tls.Config{Certificates: certServer.TLS.Certificates, MinVersion: tls.VersionTLS12}, func(c net.Conn, _ int64, args []string) bool {
		switch args[0] {
		case "AUTH":
			io.WriteString(c, "+OK\r\n")
		case "PING":
			io.WriteString(c, "+PONG\r\n")
		case "PUBLISH":
			io.WriteString(c, ":7\r\n")
		}
		return true
	})
	f.cfg.TLSConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS10}
	c := openClient(t, f.cfg)
	if c.cfg.TLSConfig == f.cfg.TLSConfig || c.cfg.TLSConfig.ServerName != "127.0.0.1" || c.cfg.TLSConfig.MinVersion != tls.VersionTLS12 {
		t.Fatal("TLS override not cloned and normalized")
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 3 {
				if err := c.Ping(t.Context()); err != nil {
					t.Error(err)
					return
				}
				if n, err := c.Publish(t.Context(), testChannel, nil); err != nil || n != 7 {
					t.Errorf("publish %d,%v", n, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if len(c.idle) > 2 {
		t.Fatalf("idle pool exceeded maximum: %d", len(c.idle))
	}
	// Force expiry without a timing-sensitive sleep.
	for _, s := range c.idle {
		s.idleSince = time.Now().Add(-2 * time.Minute)
	}
	previous := f.connections.Load()
	if err := c.Ping(t.Context()); err != nil || f.connections.Load() != previous+1 {
		t.Fatalf("expired idle socket reused: %v", err)
	}
}

func TestRedactedHintRoundTrip(t *testing.T) {
	createdAt := time.Date(2026, 12, 4, 0, 2, 3, 123456000, time.UTC)
	channel, payload, err := EncodeHint(eventID, EventTypeMessageRedacted, "aPp-1.2_3", roomID, 3, createdAt)
	if err != nil || channel != testChannel {
		t.Fatalf("channel %q, error %v", channel, err)
	}
	want := `{"schema_version":1,"event_id":"` + strings.ToLower(eventID) + `","event_type":"message.redacted.v1","app":"aPp-1.2_3",` +
		`"conversation_id":"` + strings.ToLower(roomID) + `","seq":3,"created_at":"2026-12-04T00:02:03.123456Z"}`
	if string(payload) != want {
		t.Fatalf("payload = %s, want %s", payload, want)
	}
	hint, err := DecodeHint(payload)
	if err != nil || hint.EventType != EventTypeMessageRedacted || hint.Sequence != 3 || hint.EventID != strings.ToLower(eventID) {
		t.Fatalf("DecodeHint = %+v, %v", hint, err)
	}
}
