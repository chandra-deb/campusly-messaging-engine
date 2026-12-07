package edge

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"campusly.dev/messaging/internal/broker"
	"campusly.dev/messaging/internal/identity"

	"github.com/gorilla/websocket"
)

const (
	CloseNormal           = 1000
	CloseServiceRestart   = 1012
	CloseAuthFailed       = 4401
	CloseNotAuthorized    = 4403
	CloseAdmissionInvalid = 4408
	CloseSlowConsumer     = 4409
	CloseConnectionLimit  = 4429
	CloseUnavailable      = 4503

	maxAuthBytes = 4096
	dedupSize    = 256
)

type closeStatus struct {
	code   int
	reason string
}

var (
	normalClose      = closeStatus{CloseNormal, ""}
	serviceRestart   = closeStatus{CloseServiceRestart, "service restart"}
	authFailed       = closeStatus{CloseAuthFailed, "authentication failed"}
	notAuthorized    = closeStatus{CloseNotAuthorized, "not authorized"}
	admissionTimeout = closeStatus{CloseAdmissionInvalid, "admission timeout"}
	invalidFrame     = closeStatus{CloseAdmissionInvalid, "invalid client frame"}
	slowConsumer     = closeStatus{CloseSlowConsumer, "slow consumer; resync history"}
	connectionLimit  = closeStatus{CloseConnectionLimit, "connection limit reached"}
	unavailable      = closeStatus{CloseUnavailable, "unavailable"}
	transportEnded   = closeStatus{-1, ""}
)

type session struct {
	server       *Server
	overCapacity bool
	active       bool // Protected by server.mu.
	ctx          context.Context
	cancel       context.CancelFunc
	wake         chan struct{}
	workers      sync.WaitGroup
	sub          Subscription
	subClose     sync.Once
	subCounted   bool // Set before the subscription goroutine starts.
	slowClose    sync.Once

	mu           sync.Mutex
	raw          net.Conn
	forced       bool
	terminal     closeStatus
	queue        outboundQueue
	pongPending  bool
	peerPing     string
	awaitingPong string
	pongDeadline time.Time
}

func newSession(s *Server, overCapacity bool) *session {
	ctx, cancel := context.WithCancel(context.Background())
	return &session{server: s, overCapacity: overCapacity, ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1)}
}

func (x *session) attach(conn net.Conn) {
	x.mu.Lock()
	x.raw = conn
	forced := x.forced
	x.mu.Unlock()
	if forced {
		_ = conn.Close()
	}
}

func (x *session) forceClose() {
	x.mu.Lock()
	x.forced = true
	conn := x.raw
	x.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (x *session) notify() {
	select {
	case x.wake <- struct{}{}:
	default:
	}
}

func (x *session) stop(reason closeStatus) {
	x.mu.Lock()
	if x.terminal == (closeStatus{}) {
		x.terminal = reason
		x.cancel()
	}
	conn := x.raw
	x.mu.Unlock()
	if reason == serviceRestart && conn != nil {
		// Wake a pending first-frame read without closing the write side.
		_ = conn.SetReadDeadline(time.Now())
	}
	x.notify()
}

func (x *session) terminalStatus() closeStatus {
	if x.server.draining.Load() {
		return serviceRestart
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.terminal
}

func (x *session) serve(conn *websocket.Conn) {
	s := x.server
	conn.SetReadLimit(0)
	conn.SetCloseHandler(func(int, string) error { return nil })
	conn.SetPingHandler(x.receivePing)
	conn.SetPongHandler(x.receivePong)

	var reason closeStatus
	var writeCloseFrame bool
	defer func() {
		x.cancel()
		x.closeSubscription()
		if writeCloseFrame {
			x.writeClose(conn, reason)
		}
		_ = conn.Close()
		x.workers.Wait()
	}()

	decision := x.admit(conn)
	reason = decision.reason
	if reason != (closeStatus{}) {
		s.admissionFailures.Add(1)
	} else {
		reason = x.run(conn, decision)
	}
	writeCloseFrame = true
}

type admission struct {
	reason           closeStatus
	conversation     string
	principal        string
	expiry           time.Time
	lastCheckStarted time.Time
}

func (x *session) admit(conn *websocket.Conn) admission {
	s := x.server
	deny := func(reason closeStatus) admission {
		if terminal := x.terminalStatus(); terminal != (closeStatus{}) {
			reason = terminal
		}
		return admission{reason: reason}
	}

	request, reason := x.readAuth(conn)
	if reason != (closeStatus{}) {
		return deny(reason)
	}
	if request.credential == "" {
		return deny(authFailed)
	}
	claims, err := s.verifier.VerifyAt(request.credential, s.now())
	if err != nil || claims == nil || claims.ExpiresAt == nil || claims.App != s.cfg.App || !claims.Principal().Valid() {
		return deny(authFailed)
	}
	expiry := claims.ExpiresAt.Time.Add(identity.ClockLeeway)
	if !s.now().Before(expiry) {
		return deny(authFailed)
	}
	if !claims.Allows("history") {
		return deny(notAuthorized)
	}

	principal := claims.Principal().ID()
	member, err := x.isMember(request.conversation, principal)
	if err != nil {
		return deny(unavailable)
	}
	if !member {
		return deny(notAuthorized)
	}

	channel, err := broker.Channel(s.cfg.App, request.conversation)
	if err != nil {
		return deny(unavailable)
	}
	subCtx, cancel := context.WithTimeout(x.ctx, s.cfg.SubscribeTimeout)
	x.sub, err = s.broker.Subscribe(subCtx, channel)
	ctxErr := subCtx.Err()
	cancel()
	if err != nil || ctxErr != nil || x.sub == nil {
		if x.ctx.Err() == nil {
			s.subscribeErrors.Add(1)
		}
		return deny(unavailable)
	}
	// Readiness probes use CheckSubscribe and never touch these counters; only
	// a real session subscription is counted here and released exactly once.
	s.subscriptionsActive.Add(1)
	s.subscriptionsOpened.Add(1)
	x.subCounted = true

	x.workers.Go(func() { x.receiveHints(request.conversation) })

	lastCheckStarted := s.now()
	member, err = x.isMember(request.conversation, principal)
	if err != nil {
		return deny(unavailable)
	}
	if !member {
		return deny(notAuthorized)
	}
	if reason = x.writeText(conn, []byte(`{"type":"ready"}`), expiry, false); reason != (closeStatus{}) {
		return deny(reason)
	}
	s.activate(x)
	return admission{conversation: request.conversation, principal: principal, expiry: expiry, lastCheckStarted: lastCheckStarted}
}

func (x *session) isMember(conversation, principal string) (bool, error) {
	s := x.server
	ctx, cancel := context.WithTimeout(x.ctx, s.cfg.RevalidationTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	member, err := s.store.IsMember(ctx, s.cfg.App, conversation, principal)
	if err == nil {
		err = ctx.Err()
	}
	return member, err
}

type authRequest struct {
	credential   string
	conversation string
}

func (x *session) readAuth(conn *websocket.Conn) (authRequest, closeStatus) {
	x.mu.Lock()
	if x.server.draining.Load() {
		x.mu.Unlock()
		return authRequest{}, serviceRestart
	}
	err := conn.SetReadDeadline(time.Now().Add(x.server.cfg.AdmissionTimeout))
	x.mu.Unlock()
	if err != nil {
		return authRequest{}, transportEnded
	}

	messageType, reader, err := conn.NextReader()
	if err != nil {
		return authRequest{}, admissionReadError(err)
	}
	if messageType != websocket.TextMessage {
		return authRequest{}, invalidFrame
	}
	raw, err := io.ReadAll(io.LimitReader(reader, maxAuthBytes+1))
	if err != nil {
		return authRequest{}, admissionReadError(err)
	}
	if len(raw) > maxAuthBytes {
		return authRequest{}, invalidFrame
	}
	fields, ok := strictObject(raw, "type", "credential", "conversation_id")
	kind, _ := fields["type"].(string)
	credential, hasCredential := fields["credential"].(string)
	conversation, _ := fields["conversation_id"].(string)
	if !ok || kind != "auth" || !hasCredential || !uuid.MatchString(conversation) {
		return authRequest{}, invalidFrame
	}
	return authRequest{credential, strings.ToLower(conversation)}, closeStatus{}
}

func admissionReadError(err error) closeStatus {
	if errors.Is(err, websocket.ErrReadLimit) {
		return invalidFrame
	}
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return admissionTimeout
	}
	var closeErr *websocket.CloseError
	if errors.As(err, &closeErr) && closeErr.Code != websocket.CloseAbnormalClosure {
		return normalClose
	}
	return transportEnded
}

// strictObject accepts exactly the supplied keys, once each, with scalar
// values. Callers check each value's concrete type and the wire constraints.
func strictObject(raw []byte, keys ...string) (map[string]json.Token, bool) {
	if !utf8.Valid(raw) {
		return nil, false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	start, err := dec.Token()
	if err != nil || start != json.Delim('{') {
		return nil, false
	}
	fields := make(map[string]json.Token, len(keys))
	for dec.More() {
		key, err := dec.Token()
		name, ok := key.(string)
		if err != nil || !ok || !slices.Contains(keys, name) {
			return nil, false
		}
		if _, duplicate := fields[name]; duplicate {
			return nil, false
		}
		value, err := dec.Token()
		if _, nested := value.(json.Delim); err != nil || nested {
			return nil, false
		}
		fields[name] = value
	}
	end, err := dec.Token()
	if err != nil || end != json.Delim('}') || len(fields) != len(keys) {
		return nil, false
	}
	if _, err = dec.Token(); err != io.EOF {
		return nil, false
	}
	return fields, true
}

type outboundQueue struct {
	frames                       [][]byte
	head, length, bytes          int
	inFlightHints, inFlightBytes int
}

func (q *outboundQueue) push(frame []byte, maxHints, maxBytes int) bool {
	if q.length+q.inFlightHints >= maxHints || q.bytes+q.inFlightBytes+len(frame) > maxBytes {
		return false
	}
	if q.frames == nil {
		q.frames = make([][]byte, maxHints)
	}
	q.frames[(q.head+q.length)%len(q.frames)] = frame
	q.length++
	q.bytes += len(frame)
	return true
}

func (q *outboundQueue) pop() []byte {
	if q.length == 0 {
		return nil
	}
	frame := q.frames[q.head]
	q.frames[q.head] = nil
	q.head = (q.head + 1) % len(q.frames)
	q.length--
	q.bytes -= len(frame)
	q.inFlightHints++
	q.inFlightBytes += len(frame)
	return frame
}

func (q *outboundQueue) completeInFlight(size int) {
	if q.inFlightHints > 0 {
		q.inFlightHints--
	}
	q.inFlightBytes -= size
	if q.inFlightBytes < 0 {
		q.inFlightBytes = 0
	}
}

func (x *session) closeSubscription() {
	if x.sub == nil {
		return
	}
	x.subClose.Do(func() {
		_ = x.sub.Close()
		if x.subCounted {
			x.server.subscriptionsActive.Add(^uint64(0))
		}
	})
}

func (x *session) receiveHints(conversation string) {
	s := x.server
	decode := s.DecodeHint
	if decode == nil {
		decode = broker.DecodeHint
	}
	var recent [dedupSize]string
	seen := make(map[string]struct{}, dedupSize)
	next := 0
	for x.ctx.Err() == nil {
		raw, err := x.sub.Receive(x.ctx)
		if err == nil {
			// Count every data frame before decode and dedup so the counter
			// proves broker delivery, not application acceptance.
			s.brokerFrames.Add(1)
		}
		if x.ctx.Err() != nil {
			return
		}
		if err != nil {
			s.subscribeErrors.Add(1)
			x.closeSubscription()
			x.stop(unavailable)
			return
		}
		hint, err := decode(raw)
		if err != nil || hint.App != s.cfg.App || hint.ConversationID != conversation {
			s.subscribeErrors.Add(1)
			x.closeSubscription()
			x.stop(unavailable)
			return
		}
		if _, duplicate := seen[hint.EventID]; duplicate {
			s.hintsDuplicates.Add(1)
			continue
		}
		frame, err := json.Marshal(struct {
			Type string      `json:"type"`
			Hint broker.Hint `json:"hint"`
		}{"hint", hint})
		if err != nil {
			s.subscribeErrors.Add(1)
			x.closeSubscription()
			x.stop(unavailable)
			return
		}

		x.mu.Lock()
		if x.ctx.Err() != nil {
			x.mu.Unlock()
			return
		}
		if !x.queue.push(frame, s.cfg.MaxQueueHints, s.cfg.MaxQueueBytes) {
			x.queue = outboundQueue{}
			x.terminal = slowConsumer
			x.recordSlowClose()
			x.cancel()
			x.mu.Unlock()
			x.notify()
			x.closeSubscription()
			return
		}
		x.mu.Unlock()
		s.hintsEnqueued.Add(1)
		x.notify()

		delete(seen, recent[next])
		recent[next] = hint.EventID
		seen[hint.EventID] = struct{}{}
		next = (next + 1) % len(recent)
	}
}

func (x *session) receivePing(payload string) error {
	x.mu.Lock()
	if !x.pongPending {
		x.pongPending = true
		x.peerPing = payload
	}
	x.mu.Unlock()
	x.notify()
	return nil
}

func (x *session) receivePong(payload string) error {
	x.mu.Lock()
	matched := x.awaitingPong != "" && payload == x.awaitingPong && x.server.now().Before(x.pongDeadline)
	if matched {
		x.awaitingPong = ""
		x.pongDeadline = time.Time{}
	}
	x.mu.Unlock()
	if matched {
		x.notify()
	}
	return nil
}

func (x *session) readClient(conn *websocket.Conn) {
	_, _, err := conn.NextReader()
	if err == nil || errors.Is(err, websocket.ErrReadLimit) {
		x.stop(invalidFrame)
		return
	}
	var closeErr *websocket.CloseError
	if errors.As(err, &closeErr) && closeErr.Code != websocket.CloseAbnormalClosure {
		x.stop(normalClose)
		return
	}
	x.stop(transportEnded)
}

type membershipResult struct {
	member bool
	err    error
}

// revalidate runs one bounded membership check. The kind distinguishes a
// revalidation required to release a queued hint from an idle sweep.
func (x *session) revalidate(decision admission, result chan<- membershipResult, kind revalidationKind) {
	x.server.revalidations.Add(1)
	x.workers.Go(func() {
		start := time.Now()
		member, err := x.isMember(decision.conversation, decision.principal)
		x.server.revalidationDuration[kind].Observe(time.Since(start))
		result <- membershipResult{member, err}
		x.notify()
	})
}

func (x *session) run(conn *websocket.Conn, decision admission) closeStatus {
	s := x.server

	x.mu.Lock()
	if s.draining.Load() {
		x.mu.Unlock()
		return serviceRestart
	}
	_ = conn.SetReadDeadline(time.Time{})
	x.mu.Unlock()
	x.workers.Go(func() { x.readClient(conn) })

	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	results := make(chan membershipResult, 1)
	nextPing := s.now().Add(s.cfg.PingInterval)
	lastCheck := decision.lastCheckStarted
	var dispatch []byte
	checking := false

	for {
		if reason := x.terminalStatus(); reason != (closeStatus{}) {
			return reason
		}
		now := s.now()
		x.mu.Lock()
		pongDeadline := x.pongDeadline
		answerPing, peerPing := x.pongPending, x.peerPing
		x.pongPending, x.peerPing = false, ""
		x.mu.Unlock()

		if !pongDeadline.IsZero() && !now.Before(pongDeadline) {
			return transportEnded
		}
		if !now.Before(decision.expiry) {
			return authFailed
		}
		if pongDeadline.IsZero() && !now.Before(nextPing) {
			nonce := rand.Text()
			pongDeadline = now.Add(s.cfg.PongTimeout)
			x.mu.Lock()
			x.awaitingPong, x.pongDeadline = nonce, pongDeadline
			x.mu.Unlock()
			if err := conn.WriteControl(websocket.PingMessage, []byte(nonce), x.wallDeadline(now.Add(s.cfg.WriteTimeout), decision.expiry, pongDeadline)); err != nil {
				return transportEnded
			}
			nextPing = now.Add(s.cfg.PingInterval)
		}
		if answerPing {
			if err := conn.WriteControl(websocket.PongMessage, []byte(peerPing), x.wallDeadline(now.Add(s.cfg.WriteTimeout), decision.expiry)); err != nil {
				return transportEnded
			}
		}

		select {
		case result := <-results:
			checking = false
			if reason := x.terminalStatus(); reason != (closeStatus{}) {
				return reason
			}
			if !s.now().Before(decision.expiry) {
				return authFailed
			}
			if result.err != nil {
				s.revalidationErrors.Add(1)
				return unavailable
			}
			if !result.member {
				s.revocationCloses.Add(1)
				return notAuthorized
			}
			if dispatch != nil {
				writeStart := time.Now()
				reason := x.writeText(conn, dispatch, decision.expiry, true)
				s.hintWriteDuration.Observe(time.Since(writeStart))
				frameBytes := len(dispatch)
				dispatch = nil
				x.mu.Lock()
				x.queue.completeInFlight(frameBytes)
				x.mu.Unlock()
				if reason != (closeStatus{}) {
					return reason
				}
				s.hintsSent.Add(1)
			}
			continue
		default:
		}

		sweep := lastCheck.Add(s.cfg.RevalidationInterval)
		if !checking {
			if s.now().Before(sweep) {
				x.mu.Lock()
				if x.terminal == (closeStatus{}) && !s.draining.Load() && s.now().Before(decision.expiry) {
					dispatch = x.queue.pop()
				}
				x.mu.Unlock()
			}
			if dispatch != nil || !s.now().Before(sweep) {
				lastCheck = s.now()
				checking = true
				kind := revalidationIdle
				if dispatch != nil {
					kind = revalidationHint
				}
				x.revalidate(decision, results, kind)
			}
		}

		heartbeat := nextPing
		if !pongDeadline.IsZero() {
			heartbeat = pongDeadline
		}
		wakeAt := earlier(decision.expiry, heartbeat)
		if !checking {
			wakeAt = earlier(wakeAt, sweep)
		}
		timer.Reset(wakeAt.Sub(s.now()))
		select {
		case <-timer.C:
		case <-x.wake:
		}
	}
}

func earlier(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

func (x *session) wallDeadline(deadline time.Time, bounds ...time.Time) time.Time {
	for _, bound := range bounds {
		deadline = earlier(deadline, bound)
	}
	if x.server.draining.Load() {
		deadline = earlier(deadline, x.server.drainDeadline)
	}
	return time.Now().Add(deadline.Sub(x.server.now()))
}

func (x *session) writeText(conn *websocket.Conn, frame []byte, expiry time.Time, hint bool) closeStatus {
	// This is the final dispatch gate. Terminal signals cancel outstanding
	// checks without being blocked by an in-flight socket write.
	if reason := x.terminalStatus(); reason != (closeStatus{}) {
		return reason
	}
	now := x.server.now()
	if !now.Before(expiry) {
		return authFailed
	}
	writeLimit := now.Add(x.server.cfg.WriteTimeout)
	effectiveLimit := earlier(writeLimit, expiry)
	if x.server.draining.Load() {
		effectiveLimit = earlier(effectiveLimit, x.server.drainDeadline)
	}
	clamped := effectiveLimit.Before(writeLimit)
	_ = conn.SetWriteDeadline(x.wallDeadline(effectiveLimit))
	if err := conn.WriteMessage(websocket.TextMessage, frame); err != nil {
		var timeout net.Error
		if hint && !clamped && errors.As(err, &timeout) && timeout.Timeout() &&
			!x.server.draining.Load() && x.server.now().Before(expiry) {
			x.recordSlowClose()
		}
		return transportEnded
	}
	return closeStatus{}
}

func (x *session) recordSlowClose() {
	x.slowClose.Do(func() { x.server.slowConsumerCloses.Add(1) })
}

func (x *session) writeClose(conn *websocket.Conn, reason closeStatus) {
	if reason.code > 0 {
		deadline := x.wallDeadline(x.server.now().Add(time.Second))
		_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(reason.code, reason.reason), deadline)
	}
}
