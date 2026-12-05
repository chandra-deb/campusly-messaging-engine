package broker

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// A Subscription has one Receive caller. Close may run concurrently with it.
type Subscription interface {
	Receive(ctx context.Context) ([]byte, error)
	Close() error
}

type Subscriber interface {
	Subscribe(ctx context.Context, channel string) (Subscription, error)
	CheckSubscribe(ctx context.Context, app string) error
	Close() error
}

var _ Subscriber = (*RedisClient)(nil)

type redisSubscription struct {
	sock          *socket
	channel       string
	pingInterval  time.Duration
	pongTimeout   time.Duration
	nonce         string
	pongBy        time.Time
	writeMu       sync.Mutex
	closeOnce     sync.Once
	sockCloseOnce sync.Once
	closed        chan struct{}
	failed        chan struct{}
}

func (s *redisSubscription) closeSocket() {
	s.sockCloseOnce.Do(func() {
		close(s.failed)
		_ = s.sock.Close()
	})
}

func (s *redisSubscription) Close() error {
	s.closeOnce.Do(func() {
		close(s.closed)
		s.closeSocket()
	})
	return nil
}

// A canceled operation may leave a partial RESP frame. Discard its socket,
// including when cancellation interrupts a keepalive write.
func (s *redisSubscription) withContext(ctx context.Context, operation func() error) error {
	if err := ctx.Err(); err != nil {
		s.closeSocket()
		return err
	}
	select {
	case <-s.closed:
		return ErrClosed
	case <-s.failed:
		return ErrClosed
	default:
	}
	stop := context.AfterFunc(ctx, func() { s.closeSocket() })
	err := operation()
	stop()
	if ctx.Err() != nil {
		s.closeSocket()
		return ctx.Err()
	}
	if err != nil {
		select {
		case <-s.closed:
			return ErrClosed
		default:
		}
		s.closeSocket()
		return sanitized(ctx, err)
	}
	select {
	case <-s.closed:
		return ErrClosed
	default:
		return nil
	}
}

// Commands here take a single bulk argument. The socket reader remains in
// place throughout AUTH, SUBSCRIBE, pushed frames and UNSUBSCRIBE.
func (s *redisSubscription) write(command, argument string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := fmt.Fprintf(s.sock, "*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(command), command, len(argument), argument)
	return err
}

type pubsubFrame []reply

func readPubsubFrame(r *bufio.Reader) (pubsubFrame, error) {
	prefix, err := r.Peek(1)
	if err != nil {
		return nil, err
	}
	if prefix[0] == '-' {
		_, err := readReply(r)
		return nil, err
	}
	if prefix[0] != '*' {
		return nil, ErrBroker
	}
	header, err := r.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return nil, ErrBroker
	}
	if err != nil {
		return nil, err
	}
	if len(header) != 4 || header[1] < '0' || header[1] > '4' || header[2] != '\r' || header[3] != '\n' {
		return nil, ErrBroker
	}
	frame := make(pubsubFrame, int(header[1]-'0'))
	for i := range frame {
		frame[i], err = readReply(r)
		if err != nil {
			return nil, err
		}
	}
	return frame, nil
}

func (f pubsubFrame) matches(tag string, arity int) bool {
	return len(f) == arity && (f[0].kind == '$' || f[0].kind == '+') && f[0].text == tag
}

func (f pubsubFrame) ack(tag, channel string, count int64) bool {
	return f.matches(tag, 3) && f[1] == (reply{kind: '$', text: channel}) && f[2] == (reply{kind: ':', n: count})
}

func (f pubsubFrame) message(channel string) bool {
	return f.matches("message", 3) && f[1] == (reply{kind: '$', text: channel}) && f[2].kind == '$'
}

func subscriptionContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, 5*time.Second)
}

func (c *RedisClient) Subscribe(ctx context.Context, channel string) (Subscription, error) {
	return c.SubscribeWithKeepalive(ctx, channel, 15*time.Second, 5*time.Second)
}

// SubscribeWithKeepalive opens a dedicated socket. A zero interval disables
// keepalive. The caller owns the subscription after the handshake completes.
func (c *RedisClient) SubscribeWithKeepalive(ctx context.Context, channel string, pingInterval, pongTimeout time.Duration) (Subscription, error) {
	tail, ok := strings.CutPrefix(channel, channelPrefix)
	app, id, sep := strings.Cut(tail, channelSeparator)
	canonical, err := Channel(app, id)
	if !ok || !sep || err != nil || channel != canonical {
		return nil, ErrInvalidHint
	}
	if pingInterval < 0 || pongTimeout < 0 || (pingInterval > 0 && pongTimeout == 0) {
		return nil, ErrInvalidConfig
	}
	ctx, cancel := subscriptionContext(ctx)
	defer cancel()
	sub, err := c.subscribe(ctx, channel, pingInterval, pongTimeout)
	if err != nil {
		return nil, err
	}
	return sub, nil
}

func (c *RedisClient) subscribe(ctx context.Context, channel string, interval, timeout time.Duration) (*redisSubscription, error) {
	sock, _, err := c.acquire(ctx, true)
	if err != nil {
		return nil, sanitized(ctx, err)
	}
	sub := &redisSubscription{sock: sock, channel: channel, pingInterval: interval, pongTimeout: timeout, closed: make(chan struct{}), failed: make(chan struct{})}
	err = sub.withContext(ctx, func() error {
		deadline, _ := ctx.Deadline()
		if err := sock.SetDeadline(deadline); err != nil {
			return err
		}
		auth := [][]byte{[]byte("AUTH")}
		if c.cfg.Username != "" {
			auth = append(auth, []byte(c.cfg.Username))
		}
		authReply, err := sock.command(append(auth, []byte(c.cfg.Password))...)
		if err != nil {
			return err
		}
		if authReply != (reply{kind: '+', text: "OK"}) || sock.r.Buffered() != 0 {
			return ErrBroker
		}
		if err := sub.write("SUBSCRIBE", channel); err != nil {
			return err
		}
		ack, err := readPubsubFrame(sock.r)
		if err != nil {
			return err
		}
		if !ack.ack("subscribe", channel, 1) {
			return ErrBroker
		}
		return sock.SetDeadline(time.Time{})
	})
	if err != nil {
		return nil, err
	}
	return sub, nil
}

func (s *redisSubscription) sendPing() error {
	s.nonce = rand.Text()
	s.pongBy = time.Now().Add(s.pongTimeout)
	if err := s.sock.SetDeadline(s.pongBy); err != nil {
		return err
	}
	return s.write("PING", s.nonce)
}

func (s *redisSubscription) nextFrame() (pubsubFrame, error) {
	if s.pingInterval == 0 || s.nonce != "" {
		return readPubsubFrame(s.sock.r)
	}
	// A heartbeat must not interrupt decoding a fragmented frame. Only the
	// timer writes while the owner reads. Join it before inspecting ping state.
	pingDone := make(chan error, 1)
	timer := time.AfterFunc(s.pingInterval, func() {
		err := s.sendPing()
		if err != nil {
			s.closeSocket()
		}
		pingDone <- err
	})
	frame, err := readPubsubFrame(s.sock.r)
	if !timer.Stop() {
		if pingErr := <-pingDone; pingErr != nil {
			return nil, pingErr
		}
	}
	return frame, err
}

func (s *redisSubscription) Receive(ctx context.Context) ([]byte, error) {
	var payload []byte
	err := s.withContext(ctx, func() error {
		for {
			frame, err := s.nextFrame()
			if err != nil {
				return err
			}
			if frame.message(s.channel) {
				// Even a continuous stream of buffered messages cannot postpone
				// the outstanding pong across calls to Receive.
				if s.nonce != "" && !time.Now().Before(s.pongBy) {
					return context.DeadlineExceeded
				}
				payload = []byte(frame[2].text)
				return nil
			}
			if !frame.matches("pong", 2) || s.nonce == "" || frame[1] != (reply{kind: '$', text: s.nonce}) {
				return ErrBroker
			}
			s.nonce = ""
			if err := s.sock.SetDeadline(time.Time{}); err != nil {
				return err
			}
		}
	})
	if err != nil {
		return nil, err
	}
	return payload, nil
}

func (c *RedisClient) CheckSubscribe(ctx context.Context, app string) error {
	channel, err := Channel(app, "00000000-0000-0000-0000-000000000000")
	if err != nil {
		return err
	}
	ctx, cancel := subscriptionContext(ctx)
	defer cancel()
	sub, err := c.subscribe(ctx, channel, 0, 0)
	if err != nil {
		return err
	}
	defer sub.Close()
	return sub.withContext(ctx, func() error {
		deadline, _ := ctx.Deadline()
		if err := sub.sock.SetDeadline(deadline); err != nil {
			return err
		}
		if err := sub.write("UNSUBSCRIBE", channel); err != nil {
			return err
		}
		for skipped := 0; skipped <= 8; skipped++ {
			frame, err := readPubsubFrame(sub.sock.r)
			if err != nil {
				return err
			}
			if frame.ack("unsubscribe", channel, 0) {
				return nil
			}
			if !frame.message(channel) {
				return ErrBroker
			}
		}
		return ErrBroker
	})
}
