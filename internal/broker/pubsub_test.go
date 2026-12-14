package broker

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestDecodeHint(t *testing.T) {
	_, payload, err := EncodeHint(eventID, EventTypeMessageCreated, "aPp-1.2_3", roomID, math.MaxInt64,
		time.Date(2026, 12, 5, 12, 0, 0, 123456789, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	wire := string(payload)
	want := Hint{1, strings.ToLower(eventID), EventTypeMessageCreated, "aPp-1.2_3", strings.ToLower(roomID), math.MaxInt64, "2026-12-05T12:00:00.123456Z"}
	for _, ts := range []string{want.CreatedAt, "0000-02-29T00:00:00.000000Z", "9999-12-31T23:59:59.999999Z"} {
		raw := strings.Replace(wire, want.CreatedAt, ts, 1)
		raw += strings.Repeat(" ", maxBulk-len(raw))
		got, err := DecodeHint([]byte(raw))
		expected := want
		expected.CreatedAt = ts
		if err != nil || got != expected {
			t.Fatalf("DecodeHint = %+v, %v", got, err)
		}
	}

	reject := func(raw string) {
		t.Helper()
		if h, err := DecodeHint([]byte(raw)); err != ErrInvalidHint || h != (Hint{}) {
			t.Errorf("DecodeHint accepted invalid input (length %d)", len(raw))
		}
	}
	for _, raw := range []string{"", "null", "[]", "{}", "{", wire + "{}", wire + "!", wire + "null",
		wire + strings.Repeat(" ", maxBulk+1-len(wire)), strings.Replace(wire, "aPp", "\xff", 1)} {
		reject(raw)
	}
	for _, key := range []string{"schema_version", "app", "seq", "event_id", "event_type", "conversation_id", "created_at"} {
		t.Run(key, func(t *testing.T) {
			quoted := strconv.Quote(key)
			for _, name := range []string{strings.ToUpper(key), "unknown"} {
				reject(strings.Replace(wire, quoted, strconv.Quote(name), 1))
			}
			reject(strings.Replace(wire, quoted+":", quoted+":1,"+quoted+":", 1))
			pre, tail, _ := strings.Cut(wire, quoted+":")
			end := strings.IndexAny(tail, ",}")
			for _, value := range []string{"null", "false", "{}", "[]"} {
				reject(pre + quoted + ":" + value + tail[end:])
			}
			if tail[end] == ',' {
				reject(pre + tail[end+1:])
			} else {
				reject(strings.TrimSuffix(pre, ",") + "}")
			}
		})
	}
	for _, pair := range [][2]string{
		{want.EventID, eventID}, {want.ConversationID, roomID}, {want.App, "bad:app"}, {want.EventType, "message.created"},
		{want.CreatedAt, "2026-02-30T12:00:00.123456Z"}, {want.CreatedAt, "2026-12-05T12:00:00,123456Z"},
		{want.CreatedAt, "2026-12-05T12:00:00.123Z"}, {want.CreatedAt, "2026-12-05T12:00:00.123456+00:00"},
	} {
		reject(strings.Replace(wire, pair[0], pair[1], 1))
	}
	for _, n := range []string{"0", "-1", "1.0", "1e0", `"1"`, "9223372036854775808"} {
		reject(strings.Replace(wire, strconv.FormatInt(math.MaxInt64, 10), n, 1))
		reject(strings.Replace(wire, `"schema_version":1`, `"schema_version":`+n, 1))
	}
}

func bulkString(s string) string { return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s) }

func ackFrame(tag, channel string, count int) string {
	return "*3\r\n" + bulkString(tag) + bulkString(channel) + fmt.Sprintf(":%d\r\n", count)
}

func messageFrame(channel, payload string) string {
	return "*3\r\n" + bulkString("message") + bulkString(channel) + bulkString(payload)
}

func TestSubscribeDedicatedConnection(t *testing.T) {
	const payload = "\xff\r\n\x00*"
	for _, username := range []string{"", "reader"} {
		t.Run("username_"+username, func(t *testing.T) {
			f := serve(t, nil, func(c net.Conn, number int64, args []string) bool {
				switch args[0] {
				case "AUTH":
					want := []string{"AUTH", "secret"}
					if username != "" {
						want = []string{"AUTH", username, "secret"}
					}
					if !reflect.DeepEqual(args, want) {
						t.Error("incorrect AUTH")
					}
					io.WriteString(c, "+OK\r\n")
				case "PING":
					if number != 1 {
						t.Error("PING used subscribed connection")
					}
					io.WriteString(c, "+PONG\r\n")
				case "SUBSCRIBE":
					if number != 2 || !reflect.DeepEqual(args, []string{"SUBSCRIBE", testChannel}) {
						t.Error("incorrect SUBSCRIBE")
					}
					io.WriteString(c, ackFrame("subscribe", testChannel, 1)+messageFrame(testChannel, payload))
				default:
					t.Error("unexpected command")
				}
				return true
			})
			f.cfg.Username = username
			c := openClient(t, f.cfg)
			for _, bad := range []string{"", testChannel + "\n", strings.Replace(testChannel, strings.ToLower(roomID), roomID, 1), "wrong:" + testChannel} {
				if sub, err := c.Subscribe(t.Context(), bad); sub != nil || err != ErrInvalidHint {
					t.Fatalf("invalid channel: %v", err)
				}
			}
			if err := c.Ping(t.Context()); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			sub, err := c.Subscribe(ctx, testChannel)
			cancel() // admission context ends before first Receive
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			data, err := sub.Receive(t.Context())
			if string(data) != payload || err != nil {
				t.Fatalf("Receive = %x, %v", data, err)
			}
			if err := sub.Close(); err != nil {
				t.Fatal(err)
			}
			if err := c.Ping(t.Context()); err != nil || f.connections.Load() != 2 || len(c.idle) != 1 {
				t.Fatalf("pool after close: %v", err)
			}
		})
	}
}

func TestPubsubErrors(t *testing.T) {
	for _, tc := range []struct {
		name, at, response string
		want               error
	}{
		{"auth", "AUTH", "-WRONGPASS secret\r\n", ErrAuth},
		{"auth type", "AUTH", "$2\r\nOK\r\n", ErrBroker},
		{"auth extra", "AUTH", "+OK\r\n+EXTRA\r\n", ErrBroker},
		{"subscribe denied", "SUBSCRIBE", "-NOPERM private channel\r\n", ErrPermission},
		{"no auth", "SUBSCRIBE", "-NOAUTH secret\r\n", ErrAuth},
		{"server error", "SUBSCRIBE", "-ERR raw server text\r\n", ErrBroker},
		{"ack count", "SUBSCRIBE", ackFrame("subscribe", testChannel, 2), ErrBroker},
		{"ack tag", "SUBSCRIBE", ackFrame("unsubscribe", testChannel, 1), ErrBroker},
		{"ack channel", "SUBSCRIBE", ackFrame("subscribe", "other", 1), ErrBroker},
		{"ack channel type", "SUBSCRIBE", "*3\r\n+subscribe\r\n+" + testChannel + "\r\n:1\r\n", ErrBroker},
		{"unexpected channel", "push", messageFrame("other", "payload"), ErrBroker},
		{"unexpected pong", "push", "*2\r\n" + bulkString("pong") + bulkString("unexpected"), ErrBroker},
		{"message arity", "push", "*2\r\n+message\r\n" + bulkString(testChannel), ErrBroker},
		{"payload type", "push", "*3\r\n+message\r\n" + bulkString(testChannel) + ":0\r\n", ErrBroker},
		{"push error", "push", "-NOPERM private\r\n", ErrPermission},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := serve(t, nil, func(c net.Conn, _ int64, args []string) bool {
				switch {
				case args[0] == tc.at:
					io.WriteString(c, tc.response)
				case args[0] == "AUTH":
					io.WriteString(c, "+OK\r\n")
				default:
					io.WriteString(c, ackFrame("subscribe", testChannel, 1)+tc.response)
				}
				return true
			})
			c := openClient(t, f.cfg)
			sub, err := c.Subscribe(t.Context(), testChannel)
			if err == nil {
				defer sub.Close()
				if tc.at != "push" {
					t.Fatal("invalid handshake accepted")
				}
				_, err = sub.Receive(t.Context())
			}
			if err != tc.want {
				t.Fatalf("error %v, want %v", err, tc.want)
			}
		})
	}
}

func TestPubsubArrayLimits(t *testing.T) {
	for _, wire := range []string{"*-1\r\n", "*5\r\n", "*11\r\n", "*1\nx", "*1\r\n*1\r\n", "*1\r\n$-1\r\n", "*1\r\n$65537\r\n",
		"*1\r\n+" + strings.Repeat("x", maxLine) + "\r\n", "*1\r\n$2\r\nxy\n\n"} {
		if _, err := readPubsubFrame(bufio.NewReaderSize(strings.NewReader(wire), maxLine+2)); err != ErrBroker {
			t.Fatalf("frame error %v", err)
		}
	}
	f, err := readPubsubFrame(bufio.NewReader(strings.NewReader("*3\r\n+message\r\n" + bulkString(testChannel) + bulkString(strings.Repeat("x", maxBulk)))))
	if err != nil || !f.message(testChannel) || len(f[2].text) != maxBulk {
		t.Fatal("maximum payload rejected")
	}
}

func TestSubscribedKeepalive(t *testing.T) {
	const payload = "first-before-pong"
	wire := messageFrame(testChannel, payload)
	for _, scenario := range []string{"matching", "mismatched", "missing", "simple pong"} {
		t.Run(scenario, func(t *testing.T) {
			f := serve(t, nil, func(c net.Conn, _ int64, args []string) bool {
				switch args[0] {
				case "AUTH":
					io.WriteString(c, "+OK\r\n")
				case "SUBSCRIBE":
					// Start a message and hold its final CRLF until a ping arrives.
					io.WriteString(c, ackFrame("subscribe", testChannel, 1)+wire[:len(wire)-2])
				case "PING":
					if len(args) != 2 || args[1] == "" {
						t.Error("missing nonce")
						return false
					}
					response := wire[len(wire)-2:]
					switch scenario {
					case "matching":
						response += "*2\r\n" + bulkString("pong") + bulkString(args[1]) + messageFrame(testChannel, "next")
					case "mismatched":
						response += "*2\r\n" + bulkString("pong") + bulkString("wrong")
					case "simple pong":
						response += "+PONG\r\n"
					}
					io.WriteString(c, response)
				}
				return true
			})
			c := openClient(t, f.cfg)
			sub, err := c.SubscribeWithKeepalive(t.Context(), testChannel, 15*time.Millisecond, 400*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			data, err := sub.Receive(ctx)
			if string(data) != payload || err != nil {
				t.Fatalf("first message %q, %v", data, err)
			}
			data, err = sub.Receive(ctx)
			switch scenario {
			case "matching":
				if string(data) != "next" || err != nil {
					t.Fatalf("second message %q, %v", data, err)
				}
			case "missing":
				if err != context.DeadlineExceeded || ctx.Err() != nil {
					t.Fatalf("missing pong %v, ctx %v", err, ctx.Err())
				}
			default:
				if err != ErrBroker {
					t.Fatalf("invalid pong error %v", err)
				}
			}
		})
	}
}

func TestSubscriptionInterrupted(t *testing.T) {
	for _, at := range []string{"AUTH", "SUBSCRIBE", "receive", "close", "UNSUBSCRIBE"} {
		t.Run(at, func(t *testing.T) {
			reached := make(chan struct{})
			f := serve(t, nil, func(c net.Conn, _ int64, args []string) bool {
				if args[0] == at {
					close(reached)
					return true
				}
				switch args[0] {
				case "AUTH":
					io.WriteString(c, "+OK\r\n")
				case "SUBSCRIBE":
					io.WriteString(c, ackFrame("subscribe", args[1], 1))
				}
				return true
			})
			c := openClient(t, f.cfg)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			var sub Subscription
			switch at {
			case "receive", "close":
				var err error
				sub, err = c.SubscribeWithKeepalive(ctx, testChannel, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer sub.Close()
				go func() { close(reached); _, err := sub.Receive(ctx); done <- err }()
			case "UNSUBSCRIBE":
				go func() { done <- c.CheckSubscribe(ctx, "demo") }()
			default:
				go func() {
					sub, err := c.Subscribe(ctx, testChannel)
					if sub != nil {
						sub.Close()
					}
					done <- err
				}()
			}
			select {
			case <-reached:
			case <-time.After(time.Second):
				t.Fatal("never reached expected stage")
			}
			if at == "close" {
				sub.Close()
				sub.Close()
			} else {
				cancel()
			}
			select {
			case err := <-done:
				if at == "close" {
					if err != ErrClosed {
						t.Fatalf("close error = %v, want %v", err, ErrClosed)
					}
				} else if err != context.Canceled {
					t.Fatalf("cancel error %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("blocked after interruption")
			}
			if sub != nil {
				_, err := sub.Receive(t.Context())
				if at == "close" {
					if err != ErrClosed {
						t.Fatalf("post-close Receive = %v, want %v", err, ErrClosed)
					}
				} else if err == nil {
					t.Fatal("subscription survived interruption")
				}
			}
		})
	}
}

func TestCheckSubscribe(t *testing.T) {
	canary, _ := Channel("demo", "00000000-0000-0000-0000-000000000000")
	for _, tc := range []struct {
		name, response string
		want           error
	}{
		{"quiet", ackFrame("unsubscribe", canary, 0), nil},
		{"eight messages", strings.Repeat(messageFrame(canary, "ignored"), 8) + ackFrame("unsubscribe", canary, 0), nil},
		{"too many messages", strings.Repeat(messageFrame(canary, "ignored"), 9) + ackFrame("unsubscribe", canary, 0), ErrBroker},
		{"other message", messageFrame("other", "ignored") + ackFrame("unsubscribe", canary, 0), ErrBroker},
		{"other channel", ackFrame("unsubscribe", "other", 0), ErrBroker},
		{"wrong count", ackFrame("unsubscribe", canary, 1), ErrBroker},
		{"acl denied", "-NOPERM private\r\n", ErrPermission},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := serve(t, nil, func(c net.Conn, _ int64, args []string) bool {
				switch args[0] {
				case "AUTH":
					io.WriteString(c, "+OK\r\n")
				case "SUBSCRIBE", "UNSUBSCRIBE":
					if len(args) != 2 || args[1] != canary {
						t.Error("wrong canary")
						return false
					}
					if args[0] == "SUBSCRIBE" {
						io.WriteString(c, ackFrame("subscribe", canary, 1))
					} else {
						io.WriteString(c, tc.response)
					}
				}
				return true
			})
			c := openClient(t, f.cfg)
			if err := c.CheckSubscribe(t.Context(), "bad app"); err != ErrInvalidHint {
				t.Fatalf("invalid app error %v", err)
			}
			if err := c.CheckSubscribe(t.Context(), "demo"); !errors.Is(err, tc.want) {
				t.Fatalf("probe error %v", err)
			}
			if f.connections.Load() != 1 || len(c.idle) != 0 {
				t.Fatal("probe connection pooled or retried")
			}
		})
	}
}

func TestKeepaliveBlockedWrite(t *testing.T) {
	for _, cancelWrite := range []bool{false, true} {
		t.Run(strconv.FormatBool(cancelWrite), func(t *testing.T) {
			conn, peer := net.Pipe()
			defer peer.Close()
			sub := &redisSubscription{
				sock:    &socket{Conn: conn, r: bufio.NewReader(conn)},
				channel: testChannel, pingInterval: time.Millisecond, pongTimeout: 150 * time.Millisecond,
				closed: make(chan struct{}), failed: make(chan struct{}),
			}
			defer sub.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { _, err := sub.Receive(ctx); done <- err }()
			// Consume one byte. A net.Pipe write cannot finish until the
			// peer reads every byte, so the ping writer stays blocked.
			peer.SetReadDeadline(time.Now().Add(time.Second))
			var prefix [1]byte
			if _, err := io.ReadFull(peer, prefix[:]); err != nil || prefix[0] != '*' {
				t.Fatalf("ping did not start: %v", err)
			}
			want := context.DeadlineExceeded
			if cancelWrite {
				want = context.Canceled
				cancel()
			}
			select {
			case err := <-done:
				if err != want {
					t.Fatalf("Receive = %v, want %v", err, want)
				}
			case <-time.After(time.Second):
				t.Fatal("ping writer remained blocked")
			}
		})
	}
}

func TestDecodeHintEventTypes(t *testing.T) {
	at := time.Date(2026, 12, 5, 12, 0, 0, 123456000, time.UTC)
	for _, eventType := range []string{EventTypeMessageCreated, EventTypeMessageRedacted} {
		_, payload, err := EncodeHint(eventID, eventType, "app", roomID, 1, at)
		if err != nil {
			t.Fatalf("EncodeHint(%q): %v", eventType, err)
		}
		got, err := DecodeHint(payload)
		want := Hint{1, strings.ToLower(eventID), eventType, "app", strings.ToLower(roomID), 1, "2026-12-05T12:00:00.123456Z"}
		if err != nil || got != want {
			t.Fatalf("DecodeHint = %+v, %v, want %+v", got, err, want)
		}
		for _, other := range []string{"", "message.redacted.v2", "message.deleted.v1", "Message.Redacted.v1", "message.redacted.v1 "} {
			raw := strings.Replace(string(payload), eventType, other, 1)
			if h, err := DecodeHint([]byte(raw)); err != ErrInvalidHint || h != (Hint{}) {
				t.Errorf("DecodeHint accepted event type %q", other)
			}
			if _, _, err := EncodeHint(eventID, other, "app", roomID, 1, at); err != ErrInvalidHint {
				t.Errorf("EncodeHint accepted event type %q", other)
			}
		}
	}
}
