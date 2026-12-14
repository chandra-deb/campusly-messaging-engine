package edge

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"campusly.dev/messaging/internal/broker"
	"campusly.dev/messaging/internal/identity"

	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"
)

const (
	testApp      = "edge-test"
	testRoom     = "12345678-1234-1234-1234-123456789abc"
	otherRoom    = "12345678-1234-1234-1234-123456789abd"
	testDeadline = 3 * time.Second
)

type verifyFunc func(string, time.Time) (*identity.Claims, error)

func (f verifyFunc) VerifyAt(raw string, now time.Time) (*identity.Claims, error) {
	return f(raw, now)
}

type memberFunc func(context.Context, string, string, string) (bool, error)

func (f memberFunc) IsMember(ctx context.Context, app, room, principal string) (bool, error) {
	return f(ctx, app, room, principal)
}

type fakeSubscription struct {
	hints  chan []byte
	fail   chan error
	closed chan struct{}
	calls  atomic.Int32
	reads  atomic.Int32
	closes atomic.Int32
}

func newFakeSubscription() *fakeSubscription {
	return &fakeSubscription{hints: make(chan []byte, 1024), fail: make(chan error, 1), closed: make(chan struct{})}
}

func (sub *fakeSubscription) Receive(ctx context.Context) ([]byte, error) {
	sub.calls.Add(1)
	sub.reads.Add(1)
	defer sub.reads.Add(-1)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-sub.closed:
		return nil, io.EOF
	case err := <-sub.fail:
		return nil, err
	case raw := <-sub.hints:
		return raw, nil
	}
}

func (sub *fakeSubscription) Close() error {
	if sub.closes.Add(1) == 1 {
		close(sub.closed)
	}
	return nil
}

type fakeBroker struct {
	subscribe func(context.Context, string) (Subscription, error)
	check     func(context.Context, string) error
	calls     atomic.Int32
	checks    atomic.Int32
}

func (b *fakeBroker) Subscribe(ctx context.Context, channel string) (Subscription, error) {
	b.calls.Add(1)
	return b.subscribe(ctx, channel)
}

func (b *fakeBroker) CheckSubscribe(ctx context.Context, app string) error {
	b.checks.Add(1)
	return b.check(ctx, app)
}

type edgeFixture struct {
	server *Server
	sub    *fakeSubscription
	broker *fakeBroker
	http   *httptest.Server
}

func fixture(t *testing.T, cfg Config) *edgeFixture {
	t.Helper()
	sub := newFakeSubscription()
	b := &fakeBroker{
		subscribe: func(ctx context.Context, channel string) (Subscription, error) {
			if channel != "messaging:v1:app:"+testApp+":conv:"+testRoom {
				t.Errorf("unexpected channel %q", channel)
			}
			return sub, nil
		},
		check: func(ctx context.Context, app string) error {
			if app != testApp {
				t.Errorf("unexpected readiness app %q", app)
			}
			return nil
		},
	}
	v := verifyFunc(func(raw string, now time.Time) (*identity.Claims, error) {
		if raw != "test-token" {
			return nil, errors.New("test invalid credential")
		}
		return claims("history", now.Add(time.Hour)), nil
	})
	members := memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
		if app != testApp || room != testRoom || principal != "human:test-user" {
			t.Errorf("unexpected membership lookup %q %q %q", app, room, principal)
		}
		return true, nil
	})
	s, err := New(cfg, v, members, b, func(context.Context) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	return &edgeFixture{server: s, sub: sub, broker: b}
}

func claims(scope string, exp time.Time) *identity.Claims {
	return &identity.Claims{
		RegisteredClaims: jwt.RegisteredClaims{Subject: "test-user", ExpiresAt: &jwt.NumericDate{Time: exp}},
		App:              testApp,
		Kind:             "human",
		Scope:            scope,
	}
}

func (f *edgeFixture) start(t *testing.T, wrap func(net.Conn) net.Conn) {
	t.Helper()
	f.http = httptest.NewUnstartedServer(f.server.WSHandler())
	if wrap != nil {
		f.http.Listener = wrappingListener{f.http.Listener, wrap}
	}
	f.http.Start()
	t.Cleanup(func() {
		f.http.Close()
		ctx, cancel := context.WithTimeout(context.Background(), testDeadline)
		defer cancel()
		if err := f.server.Drain(ctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("cleanup drain: %v", err)
		}
		if got := f.sub.reads.Load(); got != 0 {
			t.Errorf("subscription readers left: %d", got)
		}
	})
}

type wrappingListener struct {
	net.Listener
	wrap func(net.Conn) net.Conn
}

func (l wrappingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return l.wrap(c), nil
}

func (f *edgeFixture) dial(t *testing.T, headers http.Header) *websocket.Conn {
	t.Helper()
	c, response, err := websocket.DefaultDialer.Dial(f.wsURL("/v1/ws"), headers)
	if err != nil {
		if response != nil {
			_ = response.Body.Close()
		}
		t.Fatalf("dial error: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func (f *edgeFixture) wsURL(path string) string {
	return "ws" + strings.TrimPrefix(f.http.URL, "http") + path
}

func authFrame(token, conversation string) string {
	return fmt.Sprintf(`{"type":"auth","credential":%q,"conversation_id":%q}`, token, conversation)
}

func sendFrame(t *testing.T, c *websocket.Conn, messageType int, raw string) {
	t.Helper()
	_ = c.SetWriteDeadline(time.Now().Add(testDeadline))
	if err := c.WriteMessage(messageType, []byte(raw)); err != nil {
		t.Fatal(err)
	}
}

func authenticate(t *testing.T, c *websocket.Conn) {
	t.Helper()
	sendFrame(t, c, websocket.TextMessage, authFrame("test-token", testRoom))
}

func readFrame(t *testing.T, c *websocket.Conn) []byte {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(testDeadline))
	kind, raw, err := c.ReadMessage()
	if err != nil || kind != websocket.TextMessage {
		t.Fatalf("expected text frame, got kind %d, %q, %v", kind, raw, err)
	}
	return raw
}

func wantReady(t *testing.T, c *websocket.Conn) {
	t.Helper()
	if got := string(readFrame(t, c)); got != `{"type":"ready"}` {
		t.Fatalf("expected ready, got %s", got)
	}
}

func wantHint(t *testing.T, c *websocket.Conn, seq int64) {
	t.Helper()
	raw := readFrame(t, c)
	var frame struct {
		Type string      `json:"type"`
		Hint broker.Hint `json:"hint"`
	}
	if err := json.Unmarshal(raw, &frame); err != nil || frame.Type != "hint" || frame.Hint.Sequence != seq {
		t.Fatalf("expected hint with seq %d, got %s (%v)", seq, raw, err)
	}
}

func wantClose(t *testing.T, c *websocket.Conn, reason closeStatus) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(testDeadline))
	_, raw, err := c.ReadMessage()
	var closing *websocket.CloseError
	if !errors.As(err, &closing) || closing.Code != reason.code || closing.Text != reason.reason {
		t.Fatalf("expected close %d %q, got %q (%v)", reason.code, reason.reason, raw, err)
	}
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(testDeadline)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition did not become true")
		}
		time.Sleep(time.Millisecond)
	}
}

func waitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testDeadline):
		t.Fatal("timed out waiting for test signal")
	}
}

func hintFor(t *testing.T, app, room string, seq int64) []byte {
	t.Helper()
	id := fmt.Sprintf("12345678-1234-1234-1234-%012x", seq)
	_, hint, err := broker.EncodeHint(id, broker.EventTypeMessageCreated, app, room, seq, time.Date(2026, 12, 5, 0, 0, 0, 123456000, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	return hint
}

func hint(t *testing.T, seq int64) []byte {
	t.Helper()
	return hintFor(t, testApp, testRoom, seq)
}

func TestConfigAndOriginParsing(t *testing.T) {
	want := Config{
		App: testApp, MaxConnections: 1000, MaxPendingAdmissions: 128,
		AdmissionTimeout: 5 * time.Second, RevalidationInterval: 15 * time.Second,
		RevalidationTimeout: 2 * time.Second, SubscribeTimeout: 2 * time.Second,
		MaxQueueHints: 256, MaxQueueBytes: 65536, WriteTimeout: 10 * time.Second, PingInterval: 30 * time.Second,
		PongTimeout: 10 * time.Second, DrainTimeout: 10 * time.Second, ReadyTimeout: time.Second,
	}
	cfg := DefaultConfig(testApp)
	if !reflect.DeepEqual(cfg, want) || cfg.Validate() != nil {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	origins, err := ParseAllowedOrigins(" HTTP://EXAMPLE.COM:8080, http://example.com:8080, https://[2001:DB8::1], https://localhost ")
	if err != nil || strings.Join(origins, ",") != "http://example.com:8080,https://[2001:db8::1],https://localhost" {
		t.Fatalf("parse origins: %v, %v", origins, err)
	}
	for _, raw := range []string{
		" ", "null", "http://", "http://x/", "http://x?", "http://x#", "http://x/a",
		"http://x:65536", "http://x:", "http://x:+80", "http://x:abc", "ftp://x",
		"http://*.example.com", "http://user@x", "http://x%2e", "http://é.com",
		"http://[::1%25eth0]", "http://[::1]x", "http://::1", "https://x,,https://y", "https://x,",
	} {
		if _, err := ParseAllowedOrigins(raw); err == nil {
			t.Errorf("accepted origin list %q", raw)
		}
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Config)
	}{
		{"app", func(c *Config) { c.App = "a:b" }},
		{"origin", func(c *Config) { c.AllowedOrigins = []string{"http://x/"} }},
		{"connections", func(c *Config) { c.MaxConnections = 100001 }},
		{"pending", func(c *Config) { c.MaxPendingAdmissions = 1001 }},
		{"admission", func(c *Config) { c.AdmissionTimeout = 99 * time.Millisecond }},
		{"interval", func(c *Config) { c.RevalidationInterval = 5*time.Minute + 1 }},
		{"revalidation", func(c *Config) { c.RevalidationTimeout = 30*time.Second + 1 }},
		{"subscribe", func(c *Config) { c.SubscribeTimeout = 0 }},
		{"queue count", func(c *Config) { c.MaxQueueHints = 4097 }},
		{"queue bytes", func(c *Config) { c.MaxQueueBytes = 511 }},
		{"write", func(c *Config) { c.WriteTimeout = 60*time.Second + 1 }},
		{"ping", func(c *Config) { c.PingInterval = 99 * time.Millisecond }},
		{"pong", func(c *Config) { c.PongTimeout = 60*time.Second + 1 }},
		{"drain", func(c *Config) { c.DrainTimeout = 499 * time.Millisecond }},
		{"ready", func(c *Config) { c.ReadyTimeout = 10*time.Second + 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig(testApp)
			tc.mutate(&cfg)
			if cfg.Validate() == nil {
				t.Fatal("accepted invalid config")
			}
		})
	}
}

func TestUpgradeValidation(t *testing.T) {
	t.Run("HTTP", func(t *testing.T) {
		f := fixture(t, DefaultConfig(testApp))
		f.start(t, nil)
		for _, tc := range []struct {
			path, method string
			headers      http.Header
			code         int
			problem      string
		}{
			{"/wrong", "GET", nil, 404, "not_found"},
			{"/v1/%77s", "GET", nil, 404, "not_found"},
			{"/v1/ws", "POST", nil, 405, "method_not_allowed"},
			{"/v1/ws?a=1", "GET", nil, 400, "invalid_request"},
			{"/v1/ws?", "GET", nil, 400, "invalid_request"},
			{"/v1/ws", "GET", http.Header{"Authorization": {""}}, 400, "invalid_request"},
			{"/v1/ws", "GET", http.Header{"Sec-Websocket-Protocol": {"anything"}}, 400, "invalid_request"},
			{"/v1/ws", "GET", http.Header{"Origin": {"https://example.com"}}, 403, "forbidden"},
			{"/v1/ws", "GET", http.Header{"Origin": {""}}, 403, "forbidden"},
			{"/v1/ws", "GET", nil, 400, "invalid_request"},
			{"/v1/ws", "GET", http.Header{"Connection": {"Upgrade"}, "Upgrade": {"websocket"}}, 400, "invalid_request"},
		} {
			req, err := http.NewRequest(tc.method, f.http.URL+tc.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header = tc.headers
			res, err := f.http.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := io.ReadAll(res.Body)
			_ = res.Body.Close()
			if err != nil || string(raw) != fmt.Sprintf("{\"error\":%q}\n", tc.problem) ||
				res.StatusCode != tc.code || res.Header.Get("Cache-Control") != "no-store" ||
				(tc.code == 405 && res.Header.Get("Allow") != "GET") {
				t.Fatalf("%s %s: got %d %s %s (%v)", tc.method, tc.path, res.StatusCode, res.Header, raw, err)
			}
		}
	})
	t.Run("Origins and cookies", func(t *testing.T) {
		cfg := DefaultConfig(testApp)
		cfg.AllowedOrigins = []string{"HTTPS://EXAMPLE.COM:8443"}
		f := fixture(t, cfg)
		f.start(t, nil)
		for _, origins := range [][]string{
			{"https://example.com"}, {"http://example.com:8443"}, {"https://example.com:8443/"},
			{"null"}, {""}, {"https://example.com:8443", "https://example.com:8443"},
		} {
			_, res, err := websocket.DefaultDialer.Dial(f.wsURL("/v1/ws"), http.Header{"Origin": origins})
			if err == nil || res == nil || res.StatusCode != 403 || res.Header.Get("Cache-Control") != "no-store" {
				t.Fatalf("unexpected result for origins %q: %v %v", origins, res, err)
			}
			_ = res.Body.Close()
		}
		c := f.dial(t, http.Header{"Cookie": {"unrelated=ignored"}, "Origin": {"https://EXAMPLE.COM:8443"}})
		d := f.dial(t, nil)
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		authenticate(t, c)
		wantReady(t, c)
	})
	t.Run("no compression", func(t *testing.T) {
		f := fixture(t, DefaultConfig(testApp))
		f.start(t, nil)
		dialer := websocket.Dialer{EnableCompression: true, HandshakeTimeout: testDeadline}
		conn, res, err := dialer.Dial(f.wsURL("/v1/ws"), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if res.Header.Get("Sec-WebSocket-Extensions") != "" {
			t.Fatal("server negotiated compression")
		}
	})
}

func TestAuthFrames(t *testing.T) {
	valid := authFrame("test-token", testRoom)
	for _, tc := range []struct {
		name string
		kind int
		raw  string
		want closeStatus
	}{
		{"timeout", 0, "", admissionTimeout},
		{"oversized", websocket.TextMessage, valid + strings.Repeat(" ", maxAuthBytes+1-len(valid)), invalidFrame},
		{"binary", websocket.BinaryMessage, valid, invalidFrame},
		{"invalid UTF-8", websocket.TextMessage, strings.Replace(valid, "test-token", "\xff", 1), invalidFrame},
		{"malformed", websocket.TextMessage, valid[:len(valid)-1], invalidFrame},
		{"extra", websocket.TextMessage, strings.TrimSuffix(valid, "}") + `,"extra":"x"}`, invalidFrame},
		{"duplicate", websocket.TextMessage, strings.TrimSuffix(valid, "}") + `,"credential":"same"}`, invalidFrame},
		{"missing", websocket.TextMessage, `{"type":"auth","conversation_id":"` + testRoom + `"}`, invalidFrame},
		{"case", websocket.TextMessage, strings.Replace(valid, "credential", "Credential", 1), invalidFrame},
		{"wrong value", websocket.TextMessage, strings.Replace(valid, "auth", "ready", 1), invalidFrame},
		{"trailing", websocket.TextMessage, valid + "{}", invalidFrame},
		{"UUID", websocket.TextMessage, authFrame("test-token", "bad"), invalidFrame},
		{"empty token", websocket.TextMessage, authFrame("", testRoom), authFailed},
		{"bad token", websocket.TextMessage, authFrame("bad", testRoom), authFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig(testApp)
			cfg.AdmissionTimeout = 100 * time.Millisecond
			f := fixture(t, cfg)
			f.start(t, nil)
			conn := f.dial(t, nil)
			if tc.kind != 0 {
				sendFrame(t, conn, tc.kind, tc.raw)
			}
			wantClose(t, conn, tc.want)
			if f.broker.calls.Load() != 0 || f.server.admissions.Load() != 0 || f.server.admissionFailures.Load() != 1 {
				t.Fatal("invalid first frame changed admission state")
			}
		})
	}
	t.Run("wrong JSON types", func(t *testing.T) {
		f := fixture(t, DefaultConfig(testApp))
		f.start(t, nil)
		for _, value := range []string{"null", "1", "true", "{}", "[]"} {
			c := f.dial(t, nil)
			sendFrame(t, c, websocket.TextMessage, strings.Replace(valid, `"test-token"`, value, 1))
			wantClose(t, c, invalidFrame)
		}
	})
	t.Run("exact byte limit and canonical UUID", func(t *testing.T) {
		f := fixture(t, DefaultConfig(testApp))
		f.start(t, nil)
		c := f.dial(t, nil)
		sendFrame(t, c, websocket.TextMessage, authFrame("test-token", strings.ToUpper(testRoom))+strings.Repeat(" ", maxAuthBytes-len(valid)))
		wantReady(t, c)
	})
}

func TestAdmissionChecks(t *testing.T) {
	for _, tc := range []struct {
		name          string
		claims        func(time.Time) *identity.Claims
		member        func(int32) (bool, error)
		subscribeFail bool
		want          closeStatus
		wantSubscribe int32
		wantChecks    int32
	}{
		{"expired", func(now time.Time) *identity.Claims { return claims("history", now.Add(-identity.ClockLeeway)) }, nil, false, authFailed, 0, 0},
		{"scope", func(now time.Time) *identity.Claims { return claims("send", now.Add(time.Hour)) }, nil, false, notAuthorized, 0, 0},
		{"nonmember", nil, func(int32) (bool, error) { return false, nil }, false, notAuthorized, 0, 1},
		{"first DB failure", nil, func(int32) (bool, error) { return false, errors.New("unavailable") }, false, unavailable, 0, 1},
		{"subscribe failure", nil, nil, true, unavailable, 1, 1},
		{"removed during subscribe", nil, func(n int32) (bool, error) { return n == 1, nil }, false, notAuthorized, 1, 2},
		{"second DB failure", nil, func(n int32) (bool, error) {
			if n == 2 {
				return false, errors.New("unavailable")
			}
			return true, nil
		}, false, unavailable, 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := fixture(t, DefaultConfig(testApp))
			if tc.claims != nil {
				f.server.verifier = verifyFunc(func(_ string, now time.Time) (*identity.Claims, error) { return tc.claims(now), nil })
			}
			var calls atomic.Int32
			f.server.store = memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
				n := calls.Add(1)
				if tc.member != nil {
					return tc.member(n)
				}
				return true, nil
			})
			if tc.subscribeFail {
				f.broker.subscribe = func(context.Context, string) (Subscription, error) { return nil, io.EOF }
			}
			f.start(t, nil)
			c := f.dial(t, nil)
			authenticate(t, c)
			wantClose(t, c, tc.want)
			s := f.server
			if got := f.broker.calls.Load(); got != tc.wantSubscribe || calls.Load() != tc.wantChecks {
				t.Fatalf("checks %d and subscriptions %d", calls.Load(), got)
			}
			if s.admissions.Load() != 0 || s.connectionsActive.Load() != 0 || s.admissionFailures.Load() != 1 || s.revocationCloses.Load() != 0 {
				t.Fatal("admission failure metrics inconsistent")
			}
			if (s.subscribeErrors.Load() == 1) != tc.subscribeFail {
				t.Fatalf("unexpected subscribe errors: %d", s.subscribeErrors.Load())
			}
			if tc.wantChecks == 2 && f.sub.closes.Load() != 1 {
				t.Fatal("second check did not close subscription")
			}
		})
	}
}

func TestAdmissionDependenciesHaveTimeouts(t *testing.T) {
	for _, mode := range []string{"membership", "subscribe"} {
		t.Run(mode, func(t *testing.T) {
			cfg := DefaultConfig(testApp)
			cfg.RevalidationTimeout, cfg.SubscribeTimeout = 100*time.Millisecond, 100*time.Millisecond
			f := fixture(t, cfg)
			if mode == "membership" {
				f.server.store = memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
					<-ctx.Done()
					return true, nil
				})
			} else {
				f.broker.subscribe = func(ctx context.Context, channel string) (Subscription, error) {
					<-ctx.Done()
					return f.sub, nil
				}
			}
			f.start(t, nil)
			c := f.dial(t, nil)
			authenticate(t, c)
			wantClose(t, c, unavailable)
			if mode == "subscribe" && (f.server.subscribeErrors.Load() != 1 || f.sub.closes.Load() != 1) {
				t.Fatal("timed-out subscribe was not cleaned up")
			}
		})
	}
}

func TestHintsBufferedBeforeReady(t *testing.T) {
	f := fixture(t, DefaultConfig(testApp))
	payload := hint(t, 1)
	f.broker.subscribe = func(ctx context.Context, channel string) (Subscription, error) {
		f.sub.hints <- payload
		return f.sub, nil
	}
	second := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	f.server.store = memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
		if calls.Add(1) == 2 {
			close(second)
			select {
			case <-release:
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}
		return true, nil
	})
	f.start(t, nil)
	c := f.dial(t, nil)
	authenticate(t, c)
	waitSignal(t, second)
	// Returning to Receive proves that the hint entered the queue before ready.
	waitFor(t, func() bool { return f.sub.calls.Load() == 2 })
	if f.server.admissions.Load() != 0 || f.server.hintsSent.Load() != 0 {
		t.Fatal("hint was eligible for dispatch before both membership checks")
	}
	close(release)
	wantReady(t, c)
	wantHint(t, c, 1)
	if calls.Load() != 3 {
		t.Fatalf("expected two admission checks and one dispatch check, got %d", calls.Load())
	}
}

func TestUnexpectedClientFrames(t *testing.T) {
	for _, pipelined := range []bool{true, false} {
		t.Run(fmt.Sprintf("pipelined_%v", pipelined), func(t *testing.T) {
			f := fixture(t, DefaultConfig(testApp))
			release := make(chan struct{})
			var calls atomic.Int32
			f.server.store = memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
				if pipelined && calls.Add(1) == 2 {
					select {
					case <-release:
					case <-ctx.Done():
						return false, ctx.Err()
					}
				}
				return true, nil
			})
			f.start(t, nil)
			c := f.dial(t, nil)
			authenticate(t, c)
			if pipelined {
				authenticate(t, c)
				close(release)
				wantReady(t, c)
			} else {
				wantReady(t, c)
				sendFrame(t, c, websocket.BinaryMessage, "anything")
			}
			wantClose(t, c, invalidFrame)
		})
	}
}

func TestLiveCredentialExpiry(t *testing.T) {
	f := fixture(t, DefaultConfig(testApp))
	expires := time.Now().Add(400 * time.Millisecond)
	f.server.verifier = verifyFunc(func(_ string, now time.Time) (*identity.Claims, error) {
		exp := expires.Add(-identity.ClockLeeway)
		if !now.After(exp) || !now.Before(expires) {
			t.Errorf("credential is outside the test leeway at admission")
		}
		return claims("history", exp), nil
	})
	f.start(t, nil)
	c := f.dial(t, nil)
	authenticate(t, c)
	wantReady(t, c)
	wantClose(t, c, authFailed)
	if elapsed := time.Since(expires); elapsed < 0 || elapsed > 500*time.Millisecond {
		t.Fatalf("close differed from expiry plus leeway by %v", elapsed)
	}
	if f.server.revocationCloses.Load() != 0 {
		t.Fatal("expiry counted as revocation")
	}
}

func TestTerminalEventsCancelDispatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		want closeStatus
	}{
		{"expiry", authFailed},
		{"unexpected frame", invalidFrame},
		{"drain", serviceRestart},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := fixture(t, DefaultConfig(testApp))
			entered, cancelled := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			f.server.store = memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
				if calls.Add(1) == 3 {
					close(entered)
					<-ctx.Done()
					close(cancelled)
				}
				return true, nil
			})
			if tc.want == authFailed {
				f.server.verifier = verifyFunc(func(_ string, now time.Time) (*identity.Claims, error) {
					return claims("history", now.Add(500*time.Millisecond-identity.ClockLeeway)), nil
				})
			}
			f.start(t, nil)
			c := f.dial(t, nil)
			authenticate(t, c)
			wantReady(t, c)
			f.sub.hints <- hint(t, 1)
			waitSignal(t, entered)
			switch tc.want {
			case invalidFrame:
				sendFrame(t, c, websocket.TextMessage, "unexpected")
			case serviceRestart:
				if err := f.server.Drain(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			wantClose(t, c, tc.want)
			waitSignal(t, cancelled)
			if f.server.hintsSent.Load() != 0 || f.server.revocationCloses.Load() != 0 {
				t.Fatal("cancelled dispatch sent a hint or counted a membership revocation")
			}
		})
	}
}

func TestCredentialExpiresDuringAdmission(t *testing.T) {
	f := fixture(t, DefaultConfig(testApp))
	var offset atomic.Int64
	f.server.now = func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	f.server.verifier = verifyFunc(func(_ string, now time.Time) (*identity.Claims, error) {
		return claims("history", now.Add(time.Second-identity.ClockLeeway)), nil
	})
	var calls atomic.Int32
	f.server.store = memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
		if calls.Add(1) == 2 {
			offset.Store(int64(time.Second))
		}
		return true, nil
	})
	f.start(t, nil)
	c := f.dial(t, nil)
	authenticate(t, c)
	wantClose(t, c, authFailed)
	if f.server.admissions.Load() != 0 || f.server.admissionFailures.Load() != 1 || f.sub.closes.Load() != 1 {
		t.Fatal("credential expiry in second membership check did not fail admission")
	}
}

func TestMembershipRevocationAndDispatchFailure(t *testing.T) {
	for _, tc := range []struct {
		name, change string
		want         closeStatus
		revocations  uint64
	}{
		{"removal", "remove", notAuthorized, 1},
		{"DB failure", "fail", unavailable, 0},
		{"role change retains membership", "role", normalClose, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := fixture(t, DefaultConfig(testApp))
			var calls atomic.Int32
			f.server.store = memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
				if calls.Add(1) <= 2 {
					return true, nil
				}
				switch tc.change {
				case "remove":
					return false, nil
				case "fail":
					return false, io.EOF
				default:
					return true, nil
				}
			})
			f.start(t, nil)
			c := f.dial(t, nil)
			authenticate(t, c)
			wantReady(t, c)
			f.sub.hints <- hint(t, 1)
			if tc.change == "role" {
				wantHint(t, c, 1)
				_ = c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(1000, "test peer"), time.Now().Add(testDeadline))
			}
			wantClose(t, c, tc.want)
			expected := uint64(0)
			if tc.change == "role" {
				expected = 1
			}
			if f.server.revocationCloses.Load() != tc.revocations || f.server.hintsSent.Load() != expected || f.server.revalidations.Load() != 1 {
				t.Fatal("unexpected dispatch counters")
			}
		})
	}
}

func TestIdleSweepAnchoredToAdmissionCheckStart(t *testing.T) {
	f := fixture(t, DefaultConfig(testApp))
	var offset atomic.Int64
	f.server.now = func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	var calls atomic.Int32
	f.server.store = memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
		switch calls.Add(1) {
		case 1:
			return true, nil
		case 2:
			offset.Store(int64(f.server.cfg.RevalidationInterval + time.Millisecond))
			return true, nil
		default:
			return false, nil
		}
	})
	f.start(t, nil)
	c := f.dial(t, nil)
	authenticate(t, c)
	wantReady(t, c)
	wantClose(t, c, notAuthorized)
	if f.server.revalidations.Load() != 1 || f.server.revocationCloses.Load() != 1 {
		t.Fatal("idle sweep failed to close an idle revoked connection")
	}
}

func TestDeduplicationWindow(t *testing.T) {
	f := fixture(t, DefaultConfig(testApp))
	f.start(t, nil)
	c := f.dial(t, nil)
	authenticate(t, c)
	wantReady(t, c)
	for seq := int64(1); seq <= dedupSize; seq++ {
		f.sub.hints <- hint(t, seq)
		wantHint(t, c, seq)
	}
	f.sub.hints <- hint(t, 1)
	f.sub.hints <- hint(t, dedupSize+1)
	wantHint(t, c, dedupSize+1)
	f.sub.hints <- hint(t, 1)
	wantHint(t, c, 1)
	waitFor(t, func() bool { return f.server.hintsSent.Load() == dedupSize+2 })
}

func TestHintValidation(t *testing.T) {
	valid := string(hint(t, 1))
	for _, raw := range []string{
		"[]", valid + "{}", strings.Replace(valid, "schema_version", "Schema_version", 1),
		strings.Replace(valid, `"schema_version":1`, `"schema_version":2`, 1),
		strings.Replace(valid, `"seq":1`, `"seq":0`, 1),
		strings.Replace(valid, `"seq":1`, `"seq":1.0`, 1),
		strings.Replace(valid, `"seq":1`, `"seq":9223372036854775808`, 1),
		strings.Replace(valid, testRoom, strings.ToUpper(testRoom), 1),
		strings.Replace(valid, "message.created.v1", "other", 1),
		strings.Replace(valid, ".123456Z", ",123456Z", 1),
		strings.Replace(valid, ".123456Z", ".123Z", 1),
		strings.TrimSuffix(valid, "}") + `,"seq":1}`,
		strings.TrimSuffix(valid, "}") + `,"body":"forbidden"}`,
		strings.Replace(valid, `"event_id":"12345678-1234-1234-1234-000000000001",`, "", 1),
	} {
		if _, err := broker.DecodeHint([]byte(raw)); !errors.Is(err, broker.ErrInvalidHint) {
			t.Errorf("invalid hint accepted %q (%v)", raw, err)
		}
	}

	for _, mode := range []string{"malformed", "other room", "other app", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			f := fixture(t, DefaultConfig(testApp))
			var decoded atomic.Int32
			f.server.DecodeHint = func(raw []byte) (broker.Hint, error) {
				decoded.Add(1)
				return broker.DecodeHint(raw)
			}
			f.start(t, nil)
			c := f.dial(t, nil)
			authenticate(t, c)
			wantReady(t, c)
			switch mode {
			case "malformed":
				f.sub.hints <- []byte("{}")
			case "other room":
				f.sub.hints <- hintFor(t, testApp, otherRoom, 1)
			case "other app":
				f.sub.hints <- hintFor(t, "other-app", testRoom, 1)
			case "disconnect":
				f.sub.fail <- io.EOF
			}
			wantClose(t, c, unavailable)
			if f.server.subscribeErrors.Load() != 1 || f.server.hintsSent.Load() != 0 ||
				(decoded.Load() == 0) != (mode == "disconnect") {
				t.Fatal("broker failure did not fail closed")
			}
		})
	}
}

func TestQueueOverflowCancelsMembershipCheck(t *testing.T) {
	for _, tc := range []struct {
		name       string
		preReady   bool
		queueHints int
		queueBytes int
	}{
		{"pre-ready count", true, 1, 65536},
		{"active count", false, 1, 65536},
		{"active bytes", false, 256, 512},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig(testApp)
			cfg.MaxQueueHints, cfg.MaxQueueBytes = tc.queueHints, tc.queueBytes
			f := fixture(t, cfg)
			entered := make(chan struct{})
			cancelled := make(chan struct{})
			blockedCall := int32(3)
			if tc.preReady {
				blockedCall = 2
			}
			var calls atomic.Int32
			f.server.store = memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
				if calls.Add(1) == blockedCall {
					close(entered)
					<-ctx.Done()
					close(cancelled)
					return false, ctx.Err()
				}
				return true, nil
			})
			f.start(t, nil)
			c := f.dial(t, nil)
			authenticate(t, c)
			if !tc.preReady {
				wantReady(t, c)
				f.sub.hints <- hint(t, 1)
			}
			waitSignal(t, entered)
			for seq := int64(2); seq <= 4; seq++ {
				f.sub.hints <- hint(t, seq)
			}
			waitSignal(t, cancelled)
			wantClose(t, c, slowConsumer)
			s := f.server
			if s.slowConsumerCloses.Load() != 1 || s.hintsSent.Load() != 0 || f.sub.closes.Load() != 1 {
				t.Fatal("expected one slow consumer close, no hints, and no open subscription")
			}
			if tc.preReady && (s.admissions.Load() != 0 || s.admissionFailures.Load() != 1) {
				t.Fatal("pre-ready overflow counted as a successful admission")
			}
		})
	}
}

// blockWriteConn stalls selected frames beneath Gorilla, while preserving the
// real TCP handshake, ready frame, and client reader.
type blockWriteConn struct {
	net.Conn
	block     func([]byte) bool
	blocked   chan<- struct{}
	release   <-chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
	deadline  time.Time
}

func (c *blockWriteConn) SetWriteDeadline(deadline time.Time) error {
	c.deadline = deadline
	return c.Conn.SetWriteDeadline(deadline)
}

func (c *blockWriteConn) Write(p []byte) (int, error) {
	if c.block(p) {
		timer := time.NewTimer(time.Until(c.deadline))
		defer timer.Stop()
		c.blocked <- struct{}{}
		select {
		case <-c.release:
		case <-c.closed:
			return 0, net.ErrClosed
		case <-timer.C:
			return 0, context.DeadlineExceeded
		}
	}
	return c.Conn.Write(p)
}

func (c *blockWriteConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func stallWrites(opcode byte, blocked chan<- struct{}, release <-chan struct{}) func(net.Conn) net.Conn {
	return func(c net.Conn) net.Conn {
		return &blockWriteConn{Conn: c, blocked: blocked, release: release, closed: make(chan struct{}), block: func(p []byte) bool {
			if len(p) == 0 || p[0] != 0x80|opcode {
				return false
			}
			return opcode != websocket.TextMessage || strings.Contains(string(p), `"type":"hint"`)
		}}
	}
}

func TestHintWriteTimeout(t *testing.T) {
	cfg := DefaultConfig(testApp)
	cfg.WriteTimeout = 100 * time.Millisecond
	f := fixture(t, cfg)
	blocked := make(chan struct{}, 1)
	f.start(t, stallWrites(websocket.TextMessage, blocked, nil))
	c := f.dial(t, nil)
	authenticate(t, c)
	wantReady(t, c)
	f.sub.hints <- hint(t, 1)
	waitSignal(t, blocked)
	wantClose(t, c, closeStatus{websocket.CloseAbnormalClosure, "unexpected EOF"})
	if f.server.slowConsumerCloses.Load() != 1 || f.server.hintsSent.Load() != 0 || f.sub.closes.Load() != 1 {
		t.Fatal("write timeout did not account for and clean up the slow connection")
	}
}

func TestSweepAfterStalledWrite(t *testing.T) {
	f := fixture(t, DefaultConfig(testApp))
	var offset atomic.Int64
	f.server.now = func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	var calls atomic.Int32
	f.server.store = memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
		return calls.Add(1) <= 3, nil
	})
	blocked, release := make(chan struct{}, 1), make(chan struct{})
	f.start(t, stallWrites(websocket.TextMessage, blocked, release))
	c := f.dial(t, nil)
	authenticate(t, c)
	wantReady(t, c)
	f.sub.hints <- hint(t, 1)
	waitSignal(t, blocked)
	offset.Store(int64(f.server.cfg.RevalidationInterval + time.Millisecond))
	close(release)
	wantHint(t, c, 1)
	wantClose(t, c, notAuthorized)
}

func TestConnectionAndPendingAdmissionCaps(t *testing.T) {
	t.Run("connections", func(t *testing.T) {
		cfg := DefaultConfig(testApp)
		cfg.MaxConnections, cfg.MaxPendingAdmissions = 1, 1
		f := fixture(t, cfg)
		f.start(t, nil)
		c := f.dial(t, nil)
		authenticate(t, c)
		wantReady(t, c)
		waitFor(t, func() bool { return f.server.connectionsActive.Load() == 1 })
		wantClose(t, f.dial(t, nil), connectionLimit)
		if f.server.admissionFailures.Load() != 1 || f.server.connectionsActive.Load() != 1 {
			t.Fatal("connection cap metrics inconsistent")
		}
	})
	t.Run("pending and excess close slots", func(t *testing.T) {
		cfg := DefaultConfig(testApp)
		cfg.MaxConnections, cfg.MaxPendingAdmissions = 2, 1
		f := fixture(t, cfg)
		blocked := make(chan struct{}, overCapacityLimit+1)
		release := make(chan struct{})
		f.start(t, stallWrites(websocket.CloseMessage, blocked, release))
		pending := f.dial(t, nil)
		excess := make([]*websocket.Conn, 0, overCapacityLimit)
		for range overCapacityLimit {
			excess = append(excess, f.dial(t, nil))
			waitSignal(t, blocked)
		}
		_, res, err := websocket.DefaultDialer.Dial(f.wsURL("/v1/ws"), nil)
		if err == nil || res == nil || res.StatusCode != 503 || res.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("expected bounded pre-upgrade rejection, got %v %v", res, err)
		}
		_ = res.Body.Close()
		close(release)
		for _, c := range excess {
			wantClose(t, c, connectionLimit)
		}
		authenticate(t, pending)
		wantReady(t, pending)
		waitFor(t, func() bool { return f.server.connectionsActive.Load() == 1 })
		next := f.dial(t, nil)
		if f.server.admissionFailures.Load() != overCapacityLimit+1 || f.server.connectionsActive.Load() != 1 {
			t.Fatal("pending cap or slot release metrics inconsistent")
		}
		_ = next.Close()
	})
}

func TestHeartbeat(t *testing.T) {
	for _, mode := range []string{"matching", "wrong", "missing"} {
		t.Run(mode, func(t *testing.T) {
			cfg := DefaultConfig(testApp)
			cfg.PingInterval, cfg.PongTimeout = 100*time.Millisecond, 150*time.Millisecond
			f := fixture(t, cfg)
			f.start(t, nil)
			c := f.dial(t, nil)
			authenticate(t, c)
			wantReady(t, c)
			pings, pongs := make(chan string, 5), make(chan string, 1)
			c.SetPingHandler(func(nonce string) error {
				select {
				case pings <- nonce:
				default:
				}
				if mode == "missing" {
					return nil
				}
				if mode == "wrong" {
					nonce += "wrong"
				}
				return c.WriteControl(websocket.PongMessage, []byte(nonce), time.Now().Add(testDeadline))
			})
			c.SetPongHandler(func(payload string) error { pongs <- payload; return nil })
			_ = c.SetReadDeadline(time.Now().Add(testDeadline))
			readErr := make(chan error, 1)
			go func() {
				_, _, err := c.ReadMessage()
				readErr <- err
			}()
			var first string
			select {
			case first = <-pings:
			case err := <-readErr:
				t.Fatalf("connection closed before heartbeat: %v", err)
			case <-time.After(testDeadline):
				t.Fatal("first heartbeat did not arrive")
			}
			if mode == "matching" {
				if err := c.WriteControl(websocket.PingMessage, []byte("peer-ping"), time.Now().Add(testDeadline)); err != nil {
					t.Fatal(err)
				}
				select {
				case pong := <-pongs:
					if pong != "peer-ping" {
						t.Fatalf("unexpected peer pong %q", pong)
					}
				case <-time.After(testDeadline):
					t.Fatal("peer ping was unanswered")
				}
				select {
				case second := <-pings:
					if first == "" || second == first {
						t.Fatal("heartbeat repeated nonce")
					}
				case err := <-readErr:
					t.Fatalf("matching pong failed: %v", err)
				case <-time.After(testDeadline):
					t.Fatal("second heartbeat did not arrive")
				}
				if err := f.server.Drain(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case err := <-readErr:
				want := websocket.CloseAbnormalClosure
				if mode == "matching" {
					want = CloseServiceRestart
				}
				if !websocket.IsCloseError(err, want) {
					t.Fatalf("expected close code %d, got %v", want, err)
				}
			case <-time.After(testDeadline):
				t.Fatal("connection did not close")
			}
		})
	}
}

func TestDrain(t *testing.T) {
	f := fixture(t, DefaultConfig(testApp))
	f.start(t, nil)
	active, pending := f.dial(t, nil), f.dial(t, nil)
	authenticate(t, active)
	wantReady(t, active)
	if err := f.server.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	wantClose(t, active, serviceRestart)
	wantClose(t, pending, serviceRestart)
	statusCode, _, _ := ops(f.server, "/readyz")
	if statusCode != 503 || f.server.connectionsActive.Load() != 0 ||
		math.Float64frombits(f.server.drainSeconds.Load()) <= 0 || f.sub.closes.Load() != 1 || f.sub.reads.Load() != 0 {
		t.Fatal("drain failed to stop or account for sessions")
	}
	_, res, err := websocket.DefaultDialer.Dial(f.wsURL("/v1/ws"), nil)
	if err == nil || res == nil || res.StatusCode != 503 {
		t.Fatalf("draining server accepted an upgrade: %v %v", res, err)
	}
	_ = res.Body.Close()
}

func TestDrainForceClosesInFlightWrite(t *testing.T) {
	cfg := DefaultConfig(testApp)
	cfg.DrainTimeout = 500 * time.Millisecond
	f := fixture(t, cfg)
	blocked := make(chan struct{}, 1)
	f.start(t, stallWrites(websocket.TextMessage, blocked, nil))
	c := f.dial(t, nil)
	authenticate(t, c)
	wantReady(t, c)
	f.sub.hints <- hint(t, 1)
	waitSignal(t, blocked)
	if err := f.server.Drain(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("force drain returned %v", err)
	}
	wantClose(t, c, closeStatus{websocket.CloseAbnormalClosure, "unexpected EOF"})
	if f.server.connectionsActive.Load() != 0 || f.sub.reads.Load() != 0 || f.sub.closes.Load() != 1 {
		t.Fatal("forced drain did not join session")
	}
}

func TestDrainBoundedWhenStoreIgnoresCancel(t *testing.T) {
	cfg := DefaultConfig(testApp)
	cfg.DrainTimeout = 500 * time.Millisecond
	f := fixture(t, cfg)
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	f.server.store = memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
		if calls.Add(1) == 3 {
			close(entered)
			<-release
			return false, context.Canceled
		}
		return true, nil
	})
	defer close(release)
	f.start(t, nil)
	c := f.dial(t, nil)
	authenticate(t, c)
	wantReady(t, c)
	f.sub.hints <- hint(t, 1)
	waitSignal(t, entered)
	started := time.Now()
	if err := f.server.Drain(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stalled-store drain returned %v, want DeadlineExceeded", err)
	}
	if elapsed := time.Since(started); elapsed > 2500*time.Millisecond {
		t.Fatalf("stalled-store drain hung for %v", elapsed)
	}
}

func ops(s *Server, path string) (int, http.Header, string) {
	rec := httptest.NewRecorder()
	s.OpsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec.Code, rec.Header(), rec.Body.String()
}

type observedWait struct {
	context.Context
	entered chan<- struct{}
}

func (ctx observedWait) Done() <-chan struct{} {
	ctx.entered <- struct{}{}
	return ctx.Context.Done()
}

func TestOpsReadinessAndMetrics(t *testing.T) {
	f := fixture(t, DefaultConfig(testApp))
	s := f.server
	var dbError, brokerError atomic.Bool
	f.broker.check = func(context.Context, string) error {
		if brokerError.Load() {
			return errors.New("broker failure")
		}
		return nil
	}
	entered := make(chan struct{}, 10)
	release := make(chan struct{})
	var calls atomic.Int32
	s.readyDB = func(ctx context.Context) error {
		if calls.Add(1) == 1 {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if dbError.Load() {
			return errors.New("DB failure")
		}
		return nil
	}
	responses := make(chan *httptest.ResponseRecorder, cap(entered))
	for range cap(entered) {
		go func() {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest("GET", "/readyz", nil).WithContext(observedWait{context.Background(), entered})
			s.OpsHandler().ServeHTTP(rec, req)
			responses <- rec
		}()
	}
	for range cap(entered) {
		waitSignal(t, entered)
	}
	close(release)
	for range cap(entered) {
		rec := <-responses
		if rec.Code != 200 || rec.Header().Get("Cache-Control") != "no-store" || rec.Body.String() != "{\"status\":\"ready\"}\n" {
			t.Fatalf("readiness response: %d %s", rec.Code, rec.Body.String())
		}
	}
	if calls.Load() != 1 || f.broker.checks.Load() != 1 {
		t.Fatalf("concurrent readiness used %d DB and %d broker calls", calls.Load(), f.broker.checks.Load())
	}

	dbError.Store(true)
	if code, headers, body := ops(s, "/readyz"); code != 503 || headers.Get("Cache-Control") != "no-store" || body != "{\"error\":\"unready\"}\n" || f.broker.checks.Load() != 1 {
		t.Fatalf("unexpected failure response: %d %q", code, body)
	}
	dbError.Store(false)
	brokerError.Store(true)
	if code, _, _ := ops(s, "/readyz"); code != 503 {
		t.Fatalf("broker failure readiness status: %d", code)
	}
	if code, headers, body := ops(s, "/healthz"); code != 200 || headers.Get("Cache-Control") != "no-store" || body != "{\"status\":\"alive\"}\n" {
		t.Fatalf("unexpected liveness response: %d %q", code, body)
	}

	code, headers, body := ops(s, "/metrics")
	if code != 200 || headers.Get("Cache-Control") != "no-store" ||
		headers.Get("Content-Type") != "text/plain; version=0.0.4" {
		t.Fatalf("unexpected metrics response: %d %v %s", code, headers, body)
	}
	lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
	expected := []string{
		"connections_active gauge", "admissions_total counter", "admission_failures_total counter",
		"hints_sent_total counter", "slow_consumer_closes_total counter", "revocation_closes_total counter",
		"revalidations_total counter", "subscribe_errors_total counter", "drain_seconds gauge",
	}
	if len(lines) < 3*len(expected) {
		t.Fatalf("expected at least 9 legacy metrics with metadata, got %s", body)
	}
	for i, metric := range expected {
		name, kind, _ := strings.Cut(metric, " ")
		name = "messaging_ws_" + name
		if !strings.HasPrefix(lines[3*i], "# HELP "+name+" ") || lines[3*i+1] != "# TYPE "+name+" "+kind || lines[3*i+2] != name+" 0" {
			t.Errorf("unexpected metric block %q", lines[3*i:3*i+3])
		}
	}
	for _, want := range []string{
		"# HELP messaging_ws_connections_pending ",
		"# TYPE messaging_ws_connections_pending gauge",
		"messaging_ws_connections_pending 0",
		"# TYPE messaging_ws_subscriptions_active gauge",
		"messaging_ws_subscriptions_active 0",
		"messaging_ws_subscriptions_opened_total 0",
		"messaging_ws_broker_frames_received_total 0",
		"messaging_ws_hints_enqueued_total 0",
		"messaging_ws_hints_duplicates_total 0",
		"messaging_ws_revalidation_errors_total 0",
		"# TYPE messaging_ws_revalidation_duration_seconds histogram",
		`messaging_ws_revalidation_duration_seconds_count{kind="hint"} 0`,
		`messaging_ws_revalidation_duration_seconds_count{kind="idle"} 0`,
		"# TYPE messaging_ws_hint_write_duration_seconds histogram",
		"messaging_ws_hint_write_duration_seconds_count 0",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics missing %q", want)
		}
	}
}

func metricsBody(t *testing.T, s *Server) string {
	t.Helper()
	rec := httptest.NewRecorder()
	s.OpsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "text/plain; version=0.0.4" {
		t.Fatalf("metrics response: %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	return rec.Body.String()
}

func metricValue(t *testing.T, body, series string) string {
	t.Helper()
	for line := range strings.SplitSeq(body, "\n") {
		if rest, ok := strings.CutPrefix(line, series+" "); ok {
			return rest
		}
	}
	t.Fatalf("missing series %q in:\n%s", series, body)
	return ""
}

func TestSubscriptionMetricsFollowLifecycle(t *testing.T) {
	t.Run("successful subscribe activates and close releases", func(t *testing.T) {
		f := fixture(t, DefaultConfig(testApp))
		f.start(t, nil)
		c := f.dial(t, nil)
		authenticate(t, c)
		wantReady(t, c)
		waitFor(t, func() bool { return f.server.subscriptionsActive.Load() == 1 })
		body := metricsBody(t, f.server)
		if got := metricValue(t, body, "messaging_ws_subscriptions_active"); got != "1" {
			t.Fatalf("subscriptions_active = %s, want 1", got)
		}
		if got := metricValue(t, body, "messaging_ws_subscriptions_opened_total"); got != "1" {
			t.Fatalf("subscriptions_opened_total = %s, want 1", got)
		}
		_ = c.Close()
		waitFor(t, func() bool { return f.server.subscriptionsActive.Load() == 0 })
		body = metricsBody(t, f.server)
		if got := metricValue(t, body, "messaging_ws_subscriptions_active"); got != "0" {
			t.Fatalf("subscriptions_active after close = %s, want 0", got)
		}
		if got := metricValue(t, body, "messaging_ws_subscriptions_opened_total"); got != "1" {
			t.Fatalf("subscriptions_opened_total after close = %s, want 1", got)
		}
	})

	t.Run("failed subscribe never counts active", func(t *testing.T) {
		f := fixture(t, DefaultConfig(testApp))
		f.broker.subscribe = func(context.Context, string) (Subscription, error) {
			return nil, errors.New("broker unavailable")
		}
		f.start(t, nil)
		c := f.dial(t, nil)
		authenticate(t, c)
		wantClose(t, c, unavailable)
		if f.server.subscriptionsActive.Load() != 0 || f.server.subscriptionsOpened.Load() != 0 {
			t.Fatalf("failed subscribe counted: active=%d opened=%d",
				f.server.subscriptionsActive.Load(), f.server.subscriptionsOpened.Load())
		}
		body := metricsBody(t, f.server)
		if got := metricValue(t, body, "messaging_ws_subscriptions_active"); got != "0" {
			t.Fatalf("subscriptions_active = %s, want 0", got)
		}
	})
}

func TestHintDeliveryCounters(t *testing.T) {
	f := fixture(t, DefaultConfig(testApp))
	f.start(t, nil)
	c := f.dial(t, nil)
	authenticate(t, c)
	wantReady(t, c)
	f.sub.hints <- hint(t, 1)
	f.sub.hints <- hint(t, 1) // duplicate event id, decodable but deduplicated
	f.sub.hints <- hint(t, 2)
	wantHint(t, c, 1)
	wantHint(t, c, 2)
	waitFor(t, func() bool { return f.server.hintsSent.Load() == 2 })
	if got := f.server.brokerFrames.Load(); got != 3 {
		t.Fatalf("broker frames = %d, want 3 (duplicates count as received)", got)
	}
	if got := f.server.hintsDuplicates.Load(); got != 1 {
		t.Fatalf("hint duplicates = %d, want 1", got)
	}
	if got := f.server.hintsEnqueued.Load(); got != 2 {
		t.Fatalf("hints enqueued = %d, want 2", got)
	}
	body := metricsBody(t, f.server)
	for series, want := range map[string]string{
		"messaging_ws_broker_frames_received_total":      "3",
		"messaging_ws_hints_duplicates_total":            "1",
		"messaging_ws_hints_enqueued_total":              "2",
		"messaging_ws_hints_sent_total":                  "2",
		"messaging_ws_hint_write_duration_seconds_count": "2",
	} {
		if got := metricValue(t, body, series); got != want {
			t.Fatalf("%s = %s, want %s", series, got, want)
		}
	}
}

func TestRevalidationDurationKinds(t *testing.T) {
	t.Run("hint dispatch", func(t *testing.T) {
		cfg := DefaultConfig(testApp)
		cfg.RevalidationInterval = 5 * time.Minute
		cfg.PingInterval = 5 * time.Minute
		f := fixture(t, cfg)
		f.start(t, nil)
		c := f.dial(t, nil)
		authenticate(t, c)
		wantReady(t, c)
		f.sub.hints <- hint(t, 1)
		wantHint(t, c, 1)
		waitFor(t, func() bool { return f.server.revalidationDuration[revalidationHint].Count() == 1 })
		body := metricsBody(t, f.server)
		if got := metricValue(t, body, `messaging_ws_revalidation_duration_seconds_count{kind="hint"}`); got != "1" {
			t.Fatalf("hint revalidations = %s, want 1", got)
		}
		if got := metricValue(t, body, `messaging_ws_revalidation_duration_seconds_count{kind="idle"}`); got != "0" {
			t.Fatalf("idle revalidations = %s, want 0", got)
		}
	})

	t.Run("idle sweep", func(t *testing.T) {
		cfg := DefaultConfig(testApp)
		cfg.RevalidationInterval = 100 * time.Millisecond
		cfg.PingInterval = 5 * time.Minute
		f := fixture(t, cfg)
		f.start(t, nil)
		c := f.dial(t, nil)
		authenticate(t, c)
		wantReady(t, c)
		waitFor(t, func() bool { return f.server.revalidationDuration[revalidationIdle].Count() >= 1 })
		body := metricsBody(t, f.server)
		if got := metricValue(t, body, `messaging_ws_revalidation_duration_seconds_count{kind="hint"}`); got != "0" {
			t.Fatalf("hint revalidations = %s, want 0", got)
		}
		if got := metricValue(t, body, `messaging_ws_revalidation_duration_seconds_count{kind="idle"}`); got == "0" {
			t.Fatal("idle revalidation histogram did not advance")
		}
	})
}

func TestReadinessDoesNotTouchSessionCounters(t *testing.T) {
	f := fixture(t, DefaultConfig(testApp))
	f.start(t, nil)
	for range 3 {
		if code, _, _ := ops(f.server, "/readyz"); code != http.StatusOK {
			t.Fatalf("readyz = %d", code)
		}
	}
	if got := f.broker.checks.Load(); got != 3 {
		t.Fatalf("readiness subscribe checks = %d, want 3", got)
	}
	if f.server.subscriptionsActive.Load() != 0 || f.server.brokerFrames.Load() != 0 {
		t.Fatalf("readiness touched session counters: active=%d frames=%d",
			f.server.subscriptionsActive.Load(), f.server.brokerFrames.Load())
	}
	body := metricsBody(t, f.server)
	if got := metricValue(t, body, "messaging_ws_subscriptions_active"); got != "0" {
		t.Fatalf("subscriptions_active = %s, want 0", got)
	}
	if got := metricValue(t, body, "messaging_ws_broker_frames_received_total"); got != "0" {
		t.Fatalf("broker frames = %s, want 0", got)
	}
}

func TestOpsMetricsExposeDBPoolWhenConfigured(t *testing.T) {
	f := fixture(t, DefaultConfig(testApp))
	if body := metricsBody(t, f.server); strings.Contains(body, "messaging_db_pool_") {
		t.Fatalf("database pool metrics emitted without DBStats:\n%s", body)
	}
	f.server.DBStats = func() sql.DBStats {
		return sql.DBStats{MaxOpenConnections: 12, OpenConnections: 3, InUse: 2, Idle: 1, WaitCount: 4, WaitDuration: 30 * time.Millisecond}
	}
	body := metricsBody(t, f.server)
	for _, want := range []string{
		`messaging_db_pool_max_open_connections{role="edge"} 12`,
		`messaging_db_pool_open_connections{role="edge"} 3`,
		`messaging_db_pool_in_use_connections{role="edge"} 2`,
		`messaging_db_pool_idle_connections{role="edge"} 1`,
		`messaging_db_pool_wait_total{role="edge"} 4`,
		`messaging_db_pool_wait_seconds_total{role="edge"} 0.03`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
}

func TestReadinessTimeoutBoundsWaiters(t *testing.T) {
	cfg := DefaultConfig(testApp)
	cfg.ReadyTimeout = 100 * time.Millisecond
	f := fixture(t, cfg)
	release, exited := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	f.server.readyDB = func(context.Context) error {
		calls.Add(1)
		<-release
		close(exited)
		return nil
	}
	defer func() {
		close(release)
		waitSignal(t, exited)
	}()
	for range 2 {
		start := time.Now()
		code, _, _ := ops(f.server, "/readyz")
		if code != 503 || time.Since(start) > testDeadline || calls.Load() != 1 || f.broker.checks.Load() != 0 {
			t.Fatal("readiness wait was unbounded or restarted the blocked check")
		}
	}
}

func TestReadyWriteFailureIsAdmissionFailure(t *testing.T) {
	cfg := DefaultConfig(testApp)
	cfg.WriteTimeout = 100 * time.Millisecond
	cfg.MaxConnections, cfg.MaxPendingAdmissions = 2, 1
	f := fixture(t, cfg)
	blocked := make(chan struct{}, 1)
	f.start(t, func(c net.Conn) net.Conn {
		return &blockWriteConn{Conn: c, blocked: blocked, closed: make(chan struct{}), block: func(p []byte) bool {
			return len(p) > 0 && p[0] == 0x80|websocket.TextMessage && strings.Contains(string(p), `"type":"ready"`)
		}}
	})
	c := f.dial(t, nil)
	authenticate(t, c)
	waitSignal(t, blocked)
	// While ready write is stalled, the pending slot must still be held so a second
	// connection hits the pending cap with 4429 rather than admitting prematurely.
	wantClose(t, f.dial(t, nil), connectionLimit)
	wantClose(t, c, closeStatus{websocket.CloseAbnormalClosure, "unexpected EOF"})
	deadline := time.Now().Add(testDeadline)
	for time.Now().Before(deadline) {
		if f.server.admissionFailures.Load() >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if f.server.admissions.Load() != 0 || f.server.connectionsActive.Load() != 0 || f.server.admissionFailures.Load() != 2 {
		t.Fatalf("ready write failure metrics: admissions=%d active=%d failures=%d",
			f.server.admissions.Load(), f.server.connectionsActive.Load(), f.server.admissionFailures.Load())
	}
}

func TestInFlightHintCountsAgainstQueueBounds(t *testing.T) {
	for _, tc := range []struct {
		name       string
		queueHints int
		queueBytes int
	}{
		{"single hint in flight", 1, 65536},
		{"tight byte budget with in flight", 256, 512},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig(testApp)
			cfg.MaxQueueHints, cfg.MaxQueueBytes = tc.queueHints, tc.queueBytes
			f := fixture(t, cfg)
			entered := make(chan struct{})
			cancelled := make(chan struct{})
			var calls atomic.Int32
			f.server.store = memberFunc(func(ctx context.Context, app, room, principal string) (bool, error) {
				if calls.Add(1) == 3 {
					close(entered)
					<-ctx.Done()
					close(cancelled)
					return false, ctx.Err()
				}
				return true, nil
			})
			f.start(t, nil)
			c := f.dial(t, nil)
			authenticate(t, c)
			wantReady(t, c)
			f.sub.hints <- hint(t, 1)
			waitSignal(t, entered)
			// With MaxQueueHints=1 and hint 1 in flight, a single additional hint overflows.
			// With MaxQueueBytes=512 (~220B/frame), hint 1 in flight + hints 2 & 3 exceed 512B.
			f.sub.hints <- hint(t, 2)
			if tc.queueHints > 1 {
				f.sub.hints <- hint(t, 3)
			}
			waitSignal(t, cancelled)
			wantClose(t, c, slowConsumer)
			if f.server.slowConsumerCloses.Load() != 1 || f.server.hintsSent.Load() != 0 {
				t.Fatalf("unexpected metrics: slow=%d sent=%d", f.server.slowConsumerCloses.Load(), f.server.hintsSent.Load())
			}
		})
	}
}

func TestExpiryClampedWriteDoesNotCountSlowConsumer(t *testing.T) {
	cfg := DefaultConfig(testApp)
	cfg.WriteTimeout = 5 * time.Second
	f := fixture(t, cfg)
	f.server.verifier = verifyFunc(func(raw string, now time.Time) (*identity.Claims, error) {
		return claims("history", now.Add(-identity.ClockLeeway+150*time.Millisecond)), nil
	})
	blocked := make(chan struct{}, 1)
	f.start(t, stallWrites(websocket.TextMessage, blocked, nil))
	c := f.dial(t, nil)
	authenticate(t, c)
	wantReady(t, c)
	f.sub.hints <- hint(t, 1)
	waitSignal(t, blocked)
	wantClose(t, c, closeStatus{websocket.CloseAbnormalClosure, "unexpected EOF"})
	if f.server.slowConsumerCloses.Load() != 0 || f.server.hintsSent.Load() != 0 {
		t.Fatalf("expiry-clamped write miscounted slow consumer: slow=%d sent=%d",
			f.server.slowConsumerCloses.Load(), f.server.hintsSent.Load())
	}
}

func TestCanonicalOriginPortStrictnessAndClaimDefenseInDepth(t *testing.T) {
	for _, bad := range []string{"https://example.com:0", "https://example.com:0080", "http://[::1]:0", "http://[::1]:080"} {
		if _, err := ParseAllowedOrigins(bad); err == nil {
			t.Errorf("ParseAllowedOrigins accepted invalid port %q", bad)
		}
	}
	f := fixture(t, DefaultConfig(testApp))
	f.server.verifier = verifyFunc(func(raw string, now time.Time) (*identity.Claims, error) {
		c := claims("history", now.Add(time.Hour))
		c.App = "other-app"
		return c, nil
	})
	f.start(t, nil)
	c := f.dial(t, nil)
	authenticate(t, c)
	wantClose(t, c, authFailed)
	if f.broker.calls.Load() != 0 || f.server.admissionFailures.Load() != 1 {
		t.Fatal("wrong-app verifier claim was not rejected before subscribe")
	}
}

// A redaction arrives for a sequence the client already has. It is a different
// event, so deduplication must not drop it.
func TestForwardsRedactedHintForDeliveredSequence(t *testing.T) {
	f := fixture(t, DefaultConfig(testApp))
	f.start(t, nil)
	c := f.dial(t, nil)
	authenticate(t, c)
	wantReady(t, c)

	f.sub.hints <- hint(t, 1)
	wantHint(t, c, 1)

	eventID := "87654321-1234-1234-1234-000000000001"
	_, redacted, err := broker.EncodeHint(eventID, broker.EventTypeMessageRedacted, testApp, testRoom, 1,
		time.Date(2026, 12, 5, 0, 0, 10, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	f.sub.hints <- redacted
	want := `{"type":"hint","hint":{"schema_version":1,"event_id":"` + eventID + `","event_type":"message.redacted.v1",` +
		`"app":"` + testApp + `","conversation_id":"` + testRoom + `","seq":1,"created_at":"2026-12-05T00:00:10.000000Z"}}`
	if got := string(readFrame(t, c)); got != want {
		t.Fatalf("frame = %s, want %s", got, want)
	}
	waitFor(t, func() bool { return f.server.hintsSent.Load() == 2 })
	if f.server.hintsDuplicates.Load() != 0 {
		t.Fatal("redaction was deduplicated against its message")
	}
}
