package broker

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type Publisher interface {
	Publish(ctx context.Context, channel string, payload []byte) (int64, error)
	Ping(ctx context.Context) error
	Close() error
}

var (
	ErrInvalidConfig = errors.New("invalid redis configuration")
	ErrAuth          = errors.New("redis authentication failed")
	ErrPermission    = errors.New("redis permission denied")
	ErrBroker        = errors.New("redis broker error")
	ErrClosed        = errors.New("redis client closed")
	errNetwork       = errors.New("redis network error")
)

func ErrorCategory(err error) string {
	var netErr net.Error
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, ErrInvalidConfig):
		return "config_error"
	case errors.Is(err, ErrInvalidHint):
		return "invalid_hint"
	case errors.Is(err, ErrAuth):
		return "redis_auth_error"
	case errors.Is(err, ErrPermission):
		return "redis_permission_error"
	case errors.Is(err, ErrBroker), errors.Is(err, ErrClosed):
		return "redis_error"
	case errors.As(err, &netErr):
		if netErr.Timeout() {
			return "timeout"
		}
		return "network_error"
	case errors.Is(err, errNetwork), staleSocket(err):
		return "network_error"
	default:
		return "internal_error"
	}
}

type RedisConfig struct {
	Scheme     string
	Host       string
	Port       int
	Username   string
	Password   string
	TLSConfig  *tls.Config
	MaxIdle    int
	MaxIdleAge time.Duration
}

func ParseRedisURL(raw string) (RedisConfig, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || u.ForceQuery || u.RawQuery != "" || strings.Contains(raw, "#") || u.User == nil {
		return RedisConfig{}, ErrInvalidConfig
	}
	switch u.EscapedPath() {
	case "", "/", "/0":
	default:
		return RedisConfig{}, ErrInvalidConfig
	}
	pw, ok := u.User.Password()
	if !ok || strings.HasSuffix(u.Host, ":") {
		return RedisConfig{}, ErrInvalidConfig
	}
	host := u.Hostname()
	// URL authorities must bracket IPv6 literals and only IPv6 literals.
	if strings.ContainsAny(u.Host, "[]") || strings.Contains(host, ":") {
		ip, err := netip.ParseAddr(host)
		if err != nil || !ip.Is6() || !strings.HasPrefix(u.Host, "[") ||
			(u.Host != "["+host+"]" && u.Host != "["+host+"]:"+u.Port()) {
			return RedisConfig{}, ErrInvalidConfig
		}
	}
	cfg := RedisConfig{Scheme: u.Scheme, Host: host, Port: 6379, Username: u.User.Username(), Password: pw}
	if p := u.Port(); p != "" {
		cfg.Port, err = strconv.Atoi(p)
		if err != nil || cfg.Port < 1 {
			return RedisConfig{}, ErrInvalidConfig
		}
	}
	return cfg.normalized()
}

func (cfg RedisConfig) normalized() (RedisConfig, error) {
	if cfg.Scheme != "redis" && cfg.Scheme != "rediss" || cfg.Host == "" ||
		strings.ContainsAny(cfg.Host, " \t\r\n\x00/?#@[]\\") || cfg.Password == "" ||
		strings.ContainsAny(cfg.Username, "\r\n\x00") || strings.ContainsAny(cfg.Password, "\r\n\x00") ||
		cfg.Port < 0 || cfg.Port > 65535 || cfg.MaxIdle < 0 || cfg.MaxIdleAge < 0 {
		return RedisConfig{}, ErrInvalidConfig
	}
	if strings.Contains(cfg.Host, ":") {
		if _, err := netip.ParseAddr(cfg.Host); err != nil {
			return RedisConfig{}, ErrInvalidConfig
		}
	}
	if cfg.Port == 0 {
		cfg.Port = 6379
	}
	if cfg.MaxIdle == 0 {
		cfg.MaxIdle = 2
	}
	if cfg.MaxIdleAge == 0 {
		cfg.MaxIdleAge = time.Minute
	}
	return cfg, nil
}

type socket struct {
	net.Conn
	r         *bufio.Reader
	idleSince time.Time
}

type RedisClient struct {
	cfg    RedisConfig
	mu     sync.Mutex
	idle   []*socket
	closed bool
}

func NewRedisClient(cfg RedisConfig) (*RedisClient, error) {
	cfg, err := cfg.normalized()
	if err != nil {
		return nil, err
	}
	if cfg.Scheme == "rediss" {
		if cfg.TLSConfig == nil {
			cfg.TLSConfig = &tls.Config{}
		} else {
			cfg.TLSConfig = cfg.TLSConfig.Clone()
		}
		if cfg.TLSConfig.MinVersion < tls.VersionTLS12 {
			cfg.TLSConfig.MinVersion = tls.VersionTLS12
		}
		if cfg.TLSConfig.ServerName == "" {
			cfg.TLSConfig.ServerName = cfg.Host
		}
		if max := cfg.TLSConfig.MaxVersion; max != 0 && max < cfg.TLSConfig.MinVersion {
			return nil, ErrInvalidConfig
		}
	}
	return &RedisClient{cfg: cfg}, nil
}

func NewRedisClientFromURL(raw string) (*RedisClient, error) {
	cfg, err := ParseRedisURL(raw)
	if err != nil {
		return nil, err
	}
	return NewRedisClient(cfg)
}

func (c *RedisClient) acquire(ctx context.Context, fresh bool) (*socket, bool, error) {
	var expired []*socket
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, false, ErrClosed
	}
	for !fresh && len(c.idle) > 0 {
		last := len(c.idle) - 1
		s := c.idle[last]
		c.idle[last] = nil
		c.idle = c.idle[:last]
		if time.Since(s.idleSince) < c.cfg.MaxIdleAge {
			c.mu.Unlock()
			for _, stale := range expired {
				_ = stale.Close()
			}
			return s, true, nil
		}
		expired = append(expired, s)
	}
	c.mu.Unlock()
	for _, stale := range expired {
		_ = stale.Close()
	}
	d := &net.Dialer{KeepAlive: 15 * time.Second}
	addr := net.JoinHostPort(c.cfg.Host, strconv.Itoa(c.cfg.Port))
	var conn net.Conn
	var err error
	if c.cfg.Scheme == "rediss" {
		conn, err = (&tls.Dialer{NetDialer: d, Config: c.cfg.TLSConfig}).DialContext(ctx, "tcp", addr)
	} else {
		conn, err = d.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, false, err
	}
	return &socket{Conn: conn, r: bufio.NewReaderSize(conn, maxLine+2)}, false, nil
}

func (c *RedisClient) release(s *socket) {
	c.mu.Lock()
	if c.closed || len(c.idle) >= c.cfg.MaxIdle {
		c.mu.Unlock()
		_ = s.Close()
		return
	}
	s.idleSince = time.Now()
	c.idle = append(c.idle, s)
	c.mu.Unlock()
}

func (c *RedisClient) Close() error {
	c.mu.Lock()
	c.closed = true
	idle := c.idle
	c.idle = nil
	c.mu.Unlock()
	for _, s := range idle {
		_ = s.Close()
	}
	return nil
}

const maxLine = 4096
const maxBulk = 65536

type reply struct {
	kind byte
	text string
	n    int64
}

func (s *socket) command(args ...[]byte) (reply, error) {
	var frame bytes.Buffer
	fmt.Fprintf(&frame, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&frame, "$%d\r\n", len(arg))
		frame.Write(arg)
		frame.WriteString("\r\n")
	}
	if _, err := frame.WriteTo(s.Conn); err != nil {
		return reply{}, err
	}
	return readReply(s.r)
}

func readReply(r *bufio.Reader) (reply, error) {
	line, err := r.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return reply{}, ErrBroker
	}
	if err != nil {
		return reply{}, err
	}
	if len(line) < 3 || len(line) > maxLine+2 || line[len(line)-2] != '\r' || bytes.ContainsRune(line[:len(line)-2], '\r') {
		return reply{}, ErrBroker
	}
	body := string(line[1 : len(line)-2])
	switch line[0] {
	case '+':
		return reply{kind: '+', text: body}, nil
	case '-':
		code, _, _ := strings.Cut(body, " ")
		switch code {
		case "NOAUTH", "WRONGPASS":
			return reply{}, ErrAuth
		case "NOPERM":
			return reply{}, ErrPermission
		default:
			return reply{}, ErrBroker
		}
	case ':', '$':
		kind := line[0]
		n, err := strconv.ParseInt(body, 10, 64)
		if err != nil {
			return reply{}, ErrBroker
		}
		if kind == ':' {
			return reply{kind: kind, n: n}, nil
		}
		if n < 0 || n > maxBulk {
			return reply{}, ErrBroker
		}
		data := make([]byte, int(n)+2)
		if _, err := io.ReadFull(r, data); err != nil {
			return reply{}, err
		}
		if data[n] != '\r' || data[n+1] != '\n' {
			return reply{}, ErrBroker
		}
		return reply{kind: kind, text: string(data[:n])}, nil
	default:
		return reply{}, ErrBroker
	}
}

func staleSocket(err error) bool {
	var op *net.OpError
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) ||
		(errors.As(err, &op) && !op.Timeout() && (op.Op == "write" || op.Op == "read"))
}

func sanitized(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	switch ErrorCategory(err) {
	case "timeout":
		return context.DeadlineExceeded
	case "network_error":
		return errNetwork
	case "redis_error", "redis_permission_error", "redis_auth_error":
		return err
	default:
		return ErrBroker
	}
}

// All deadline changes, AUTH and the operation run with exclusive socket ownership.
func (c *RedisClient) exchange(ctx context.Context, s *socket, needsAuth bool, args [][]byte, want reply) (int64, error) {
	deadline, _ := ctx.Deadline()
	if err := s.SetDeadline(deadline); err != nil {
		return 0, err
	}
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { s.SetDeadline(time.Now()); close(interrupted) })
	defer func() {
		if !stop() {
			<-interrupted
		}
	}()
	if needsAuth {
		auth := [][]byte{[]byte("AUTH")}
		if c.cfg.Username != "" {
			auth = append(auth, []byte(c.cfg.Username))
		}
		resp, err := s.command(append(auth, []byte(c.cfg.Password))...)
		if err != nil {
			return 0, err
		}
		if resp.kind != '+' || resp.text != "OK" || s.r.Buffered() != 0 {
			return 0, ErrBroker
		}
	}
	resp, err := s.command(args...)
	if err != nil {
		return 0, err
	}
	if resp.kind != want.kind || resp.text != want.text || resp.n < 0 || s.r.Buffered() != 0 {
		return 0, ErrBroker
	}
	return resp.n, nil
}

func (c *RedisClient) execute(ctx context.Context, args [][]byte, want reply) (int64, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	for fresh := false; ; fresh = true {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		s, reused, err := c.acquire(ctx, fresh)
		if err != nil {
			return 0, sanitized(ctx, err)
		}
		n, err := c.exchange(ctx, s, !reused, args, want)
		if err == nil {
			err = ctx.Err()
		}
		if err == nil {
			c.release(s)
			return n, nil
		}
		s.Close()
		// A lost reply can yield a duplicate hint. Its durable event ID is stable.
		if !reused || ctx.Err() != nil || !staleSocket(err) {
			return 0, sanitized(ctx, err)
		}
	}
}

func (c *RedisClient) Publish(ctx context.Context, channel string, payload []byte) (int64, error) {
	tail, ok := strings.CutPrefix(channel, channelPrefix)
	app, id, sep := strings.Cut(tail, channelSeparator)
	canonical, err := Channel(app, id)
	if !ok || !sep || err != nil || channel != canonical {
		return 0, ErrInvalidHint
	}
	return c.execute(ctx, [][]byte{[]byte("PUBLISH"), []byte(channel), payload}, reply{kind: ':'})
}

func (c *RedisClient) Ping(ctx context.Context) error {
	_, err := c.execute(ctx, [][]byte{[]byte("PING")}, reply{kind: '+', text: "PONG"})
	return err
}
