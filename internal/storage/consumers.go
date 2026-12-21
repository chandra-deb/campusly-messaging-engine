package storage

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"campusly.dev/messaging/internal/identity"
	"github.com/lib/pq"
)

var (
	ErrCursorExpired  = errors.New("consumer cursor expired")
	ErrNotQuarantined = errors.New("delivery is not quarantined")
)

const (
	defaultConsumerMaxAttempts      = 5
	minConsumerMaxAttempts          = 1
	maxConsumerMaxAttempts          = 20
	defaultConsumerVisibilityMs     = 30000
	minConsumerVisibilityMs         = 1000
	maxConsumerVisibilityMs         = 300000
	defaultConsumerLeaseLimit       = 10
	maxConsumerLeaseLimit           = 50
	maxConsumerAckBatch             = 100
	maxConsumerRetryAfterMs         = 300000
	defaultConsumerRetryBackoffBase = 500 * time.Millisecond
	defaultConsumerRetryBackoffMax  = 30 * time.Second
	defaultSequenceBatchLimit       = 500
	maxSequenceDrainTotal           = 5000
	consumerMaterializeBatchLimit   = 500
	maxConsumerReselectRounds       = 10
	defaultSweepBatchSize           = 1000
	maxSweepBatchSize               = 10000
)

var (
	consumerNamePattern       = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	errorCodePattern          = regexp.MustCompile(`^[a-z0-9_.-]{1,64}$`)
	supportedDurableEventType = map[string]bool{
		"message.created.v1":      true,
		"message.redacted.v1":     true,
		"conversation.deleted.v1": true,
		"member.added.v1":         true,
		"member.removed.v1":       true,
	}
)

type SubscriptionCreate struct {
	Name                string   `json:"name"`
	ScopeKind           string   `json:"scope_kind,omitempty"`
	EventTypes          []string `json:"event_types"`
	StartMode           string   `json:"start_mode"`
	MaxAttempts         *int     `json:"max_attempts,omitempty"`
	DefaultVisibilityMs *int     `json:"default_visibility_ms,omitempty"`
}

type Subscription struct {
	ID                  string   `json:"id"`
	Name                string   `json:"name"`
	Principal           string   `json:"principal"`
	ScopeKind           string   `json:"scope_kind"`
	EventTypes          []string `json:"event_types"`
	StartMode           string   `json:"start_mode"`
	StartSeq            int64    `json:"start_seq"`
	CreatedHeadSeq      int64    `json:"created_head_seq"`
	ScanSeq             int64    `json:"scan_seq"`
	AckSeq              int64    `json:"ack_seq"`
	TrimSeq             int64    `json:"trim_seq"`
	LastEventSeq        int64    `json:"last_event_seq"`
	CursorExpired       bool     `json:"cursor_expired"`
	LagEvents           int64    `json:"lag_events"`
	PendingCount        int64    `json:"pending_count"`
	ActiveLeases        int64    `json:"active_leases"`
	QuarantinedCount    int64    `json:"quarantined_count"`
	MaxAttempts         int      `json:"max_attempts"`
	DefaultVisibilityMs int      `json:"default_visibility_ms"`
	CreatedAt           string   `json:"created_at"`
	UpdatedAt           string   `json:"updated_at"`
}

type LeaseOptions struct {
	MaxEvents    int `json:"limit,omitempty"`
	VisibilityMs int `json:"visibility_ms,omitempty"`
}

type LeasedDelivery struct {
	EventID          string   `json:"event_id"`
	EventSeq         int64    `json:"event_seq"`
	EventType        string   `json:"event_type"`
	ConversationID   string   `json:"conversation_id"`
	ConversationKind string   `json:"conversation_kind"`
	Sequence         int64    `json:"seq"`
	TargetPrincipal  string   `json:"target_principal,omitempty"`
	CreatedAt        string   `json:"created_at"`
	AttemptCount     int      `json:"attempt_count"`
	LeaseToken       string   `json:"lease_token"`
	LeasedUntil      string   `json:"leased_until"`
	Message          *Message `json:"message,omitempty"`
}

type LeaseResult struct {
	Deliveries           []LeasedDelivery `json:"deliveries"`
	ScanSeq              int64            `json:"scan_seq"`
	AckSeq               int64            `json:"ack_seq"`
	LastEventSeq         int64            `json:"last_event_seq"`
	HasMore              bool             `json:"has_more"`
	ReclaimedRetry       int64            `json:"-"`
	ReclaimedQuarantined int64            `json:"-"`
	RevokedCount         int64            `json:"-"`
	DeletedCount         int64            `json:"-"`
}

type AckItem struct {
	EventID    string `json:"event_id"`
	LeaseToken string `json:"lease_token"`
}

type AckItemResult struct {
	EventID string `json:"event_id"`
	Status  string `json:"status"`
}

type AckResult struct {
	Results []AckItemResult `json:"results"`
	AckSeq  int64           `json:"ack_seq"`
}

type NackInput struct {
	EventID      string `json:"event_id"`
	LeaseToken   string `json:"lease_token"`
	Action       string `json:"action"`
	RetryAfterMs *int   `json:"retry_after_ms,omitempty"`
	ErrorCode    string `json:"error_code,omitempty"`
}

type NackResult struct {
	EventID       string `json:"event_id"`
	State         string `json:"state"`
	NextAttemptAt string `json:"next_attempt_at,omitempty"`
	AckSeq        int64  `json:"ack_seq"`
}

type ExtendInput struct {
	EventID      string `json:"event_id"`
	LeaseToken   string `json:"lease_token"`
	VisibilityMs int    `json:"visibility_ms"`
}

type ExtendResult struct {
	EventID     string `json:"event_id"`
	LeasedUntil string `json:"leased_until"`
}

type QuarantinedDelivery struct {
	EventID          string `json:"event_id"`
	EventSeq         int64  `json:"event_seq"`
	EventType        string `json:"event_type"`
	ConversationID   string `json:"conversation_id"`
	ConversationKind string `json:"conversation_kind"`
	Sequence         int64  `json:"seq"`
	AttemptCount     int    `json:"attempt_count"`
	RequeueCount     int    `json:"requeue_count"`
	LastErrorCode    string `json:"last_error_code,omitempty"`
	EventCreatedAt   string `json:"event_created_at"`
	QuarantinedAt    string `json:"quarantined_at"`
}

type QuarantinePage struct {
	Items      []QuarantinedDelivery `json:"items"`
	NextCursor string                `json:"next_cursor,omitempty"`
}

type ConsumerStats struct {
	Subscriptions           int64   `json:"subscriptions"`
	UnsequencedEvents       int64   `json:"unsequenced_events"`
	LagEvents               int64   `json:"lag_events"`
	OldestPendingAgeSeconds float64 `json:"oldest_pending_age_seconds"`
	ActiveLeases            int64   `json:"active_leases"`
	QuarantinedEvents       int64   `json:"quarantined_events"`
	ExpiredSubscriptions    int64   `json:"expired_subscriptions"`
}

type SweepResult struct {
	EventsDeleted     int64 `json:"events_deleted"`
	TrimSeq           int64 `json:"trim_seq"`
	DeliveriesDeleted int64 `json:"deliveries_deleted"`
}

type normalizedSubscriptionCreate struct {
	name                string
	scopeKind           string
	eventTypes          []string
	startMode           string
	maxAttempts         int
	defaultVisibilityMs int
}

func (in SubscriptionCreate) normalize() (normalizedSubscriptionCreate, error) {
	var out normalizedSubscriptionCreate
	name := in.Name
	if name == "" {
		name = "default"
	}
	if !consumerNamePattern.MatchString(name) {
		return out, ErrInvalid
	}
	scopeKind := in.ScopeKind
	if scopeKind == "" {
		scopeKind = "member"
	}
	if scopeKind != "member" {
		return out, ErrInvalid
	}
	startMode := in.StartMode
	if startMode == "" {
		startMode = "head"
	}
	if startMode != "head" && startMode != "join_floor" {
		return out, ErrInvalid
	}
	rawTypes := in.EventTypes
	if rawTypes == nil {
		rawTypes = []string{
			"conversation.deleted.v1",
			"member.added.v1",
			"member.removed.v1",
			"message.created.v1",
			"message.redacted.v1",
		}
	}
	if len(rawTypes) < 1 || len(rawTypes) > 16 {
		return out, ErrInvalid
	}
	eventTypes := make([]string, len(rawTypes))
	copy(eventTypes, rawTypes)
	for _, et := range eventTypes {
		if !supportedDurableEventType[et] {
			return out, ErrInvalid
		}
	}
	slices.Sort(eventTypes)
	for i := 1; i < len(eventTypes); i++ {
		if eventTypes[i] == eventTypes[i-1] {
			return out, ErrInvalid
		}
	}
	maxAttempts := defaultConsumerMaxAttempts
	if in.MaxAttempts != nil {
		maxAttempts = *in.MaxAttempts
	}
	if maxAttempts < minConsumerMaxAttempts || maxAttempts > maxConsumerMaxAttempts {
		return out, ErrInvalid
	}
	visibilityMs := defaultConsumerVisibilityMs
	if in.DefaultVisibilityMs != nil {
		visibilityMs = *in.DefaultVisibilityMs
	}
	if visibilityMs < minConsumerVisibilityMs || visibilityMs > maxConsumerVisibilityMs {
		return out, ErrInvalid
	}
	return normalizedSubscriptionCreate{
		name:                name,
		scopeKind:           scopeKind,
		eventTypes:          eventTypes,
		startMode:           startMode,
		maxAttempts:         maxAttempts,
		defaultVisibilityMs: visibilityMs,
	}, nil
}

func validAgentCall(s Store, app string, actor identity.Principal) bool {
	return s.DB != nil && outboxAppPattern.MatchString(app) && actor.Valid() && actor.Kind == "agent"
}

func (s Store) retryBackoff(attemptCount int) time.Duration {
	base := s.RetryBackoffBase
	if base <= 0 {
		base = defaultConsumerRetryBackoffBase
	}
	maxDelay := s.RetryBackoffMax
	if maxDelay <= 0 {
		maxDelay = defaultConsumerRetryBackoffMax
	}
	if maxDelay < base {
		maxDelay = base
	}
	capDelay := base
	for i := 1; i < attemptCount && capDelay < maxDelay; i++ {
		if capDelay > maxDelay/2 {
			capDelay = maxDelay
			break
		}
		capDelay *= 2
	}
	half := capDelay / 2
	var r float64
	if s.RandFloat64 != nil {
		r = s.RandFloat64()
	} else {
		r = rand.Float64()
	}
	if r < 0 {
		r = 0
	} else if r > 1 {
		r = 1
	}
	return half + time.Duration(r*float64(capDelay-half))
}

type quarantineCursor struct {
	Version  int   `json:"v"`
	Time     int64 `json:"t"`
	EventSeq int64 `json:"seq"`
}

func encodeQuarantineCursor(ts time.Time, eventSeq int64) string {
	data, _ := json.Marshal(quarantineCursor{Version: 1, Time: ts.UTC().UnixMicro(), EventSeq: eventSeq})
	return base64.RawURLEncoding.EncodeToString(data)
}

func decodeQuarantineCursor(raw string) (quarantineCursor, error) {
	if raw == "" {
		return quarantineCursor{}, nil
	}
	fields, err := decodeCursorFields(raw)
	if err != nil {
		return quarantineCursor{}, err
	}
	ts, validTime := fields["t"].(json.Number)
	seq, validSeq := fields["seq"].(json.Number)
	if len(fields) != 3 || fields["v"] != json.Number("1") ||
		!validTime || !cursorInteger.MatchString(ts.String()) ||
		!validSeq || !cursorInteger.MatchString(seq.String()) {
		return quarantineCursor{}, ErrInvalid
	}
	micros, err := strconv.ParseInt(ts.String(), 10, 64)
	if err != nil || micros < 0 || micros > maxCursorTime {
		return quarantineCursor{}, ErrInvalid
	}
	eventSeq, err := strconv.ParseInt(seq.String(), 10, 64)
	if err != nil || eventSeq <= 0 {
		return quarantineCursor{}, ErrInvalid
	}
	return quarantineCursor{Version: 1, Time: micros, EventSeq: eventSeq}, nil
}

// SequenceDurableEvents assigns contiguous commit-visible event_seq values to
// unsequenced durable_events rows for app in bounded batches. Each batch runs
// three separate READ COMMITTED statements under app_event_streams FOR UPDATE
// to prevent both cold-app lock races and concurrent-sequencer snapshot skew.
func (s Store) SequenceDurableEvents(ctx context.Context, app string, batchLimit int) (int64, error) {
	if s.DB == nil || !outboxAppPattern.MatchString(app) {
		return 0, ErrInvalid
	}
	if batchLimit <= 0 {
		batchLimit = defaultSequenceBatchLimit
	} else if batchLimit > maxSequenceDrainTotal {
		batchLimit = maxSequenceDrainTotal
	}

	var total int64
	for total < maxSequenceDrainTotal {
		var pending bool
		if err := s.DB.QueryRowContext(ctx,
			"SELECT EXISTS (SELECT 1 FROM durable_events WHERE app=$1 AND event_seq IS NULL)",
			app,
		).Scan(&pending); err != nil {
			return total, err
		}
		if !pending {
			return total, nil
		}

		limit := batchLimit
		if remaining := int(maxSequenceDrainTotal - total); limit > remaining {
			limit = remaining
		}

		tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return total, err
		}
		_, _, assigned, err := sequenceBatchTx(ctx, tx, app, limit)
		if err != nil {
			_ = tx.Rollback()
			return total, err
		}
		if err := tx.Commit(); err != nil {
			return total, err
		}
		total += assigned
		if assigned < int64(limit) {
			return total, nil
		}
	}
	return total, nil
}

func sequenceBatchTx(ctx context.Context, tx *sql.Tx, app string, batchLimit int) (lastEventSeq, trimSeq, assigned int64, err error) {
	if _, err = tx.ExecContext(ctx,
		"INSERT INTO app_event_streams (app) VALUES ($1) ON CONFLICT (app) DO NOTHING",
		app,
	); err != nil {
		return 0, 0, 0, err
	}
	if err = tx.QueryRowContext(ctx,
		"SELECT last_event_seq, trim_seq FROM app_event_streams WHERE app=$1 FOR UPDATE",
		app,
	).Scan(&lastEventSeq, &trimSeq); err != nil {
		return 0, 0, 0, err
	}
	assigned, err = assignUnsequencedTx(ctx, tx, app, lastEventSeq, batchLimit)
	if err != nil {
		return 0, 0, 0, err
	}
	if assigned > 0 {
		lastEventSeq += assigned
		if _, err = tx.ExecContext(ctx,
			"UPDATE app_event_streams SET last_event_seq=$2, updated_at=statement_timestamp() WHERE app=$1",
			app, lastEventSeq,
		); err != nil {
			return 0, 0, 0, err
		}
	}
	return lastEventSeq, trimSeq, assigned, nil
}

func lockAndDrainAppStream(ctx context.Context, tx *sql.Tx, app string, batchLimit int) (lastEventSeq, trimSeq int64, err error) {
	if _, err = tx.ExecContext(ctx,
		"INSERT INTO app_event_streams (app) VALUES ($1) ON CONFLICT (app) DO NOTHING",
		app,
	); err != nil {
		return 0, 0, err
	}
	if err = tx.QueryRowContext(ctx,
		"SELECT last_event_seq, trim_seq FROM app_event_streams WHERE app=$1 FOR UPDATE",
		app,
	).Scan(&lastEventSeq, &trimSeq); err != nil {
		return 0, 0, err
	}
	for {
		if err = ctx.Err(); err != nil {
			return 0, 0, err
		}
		assigned, err := assignUnsequencedTx(ctx, tx, app, lastEventSeq, batchLimit)
		if err != nil {
			return 0, 0, err
		}
		if assigned > 0 {
			lastEventSeq += assigned
			if _, err = tx.ExecContext(ctx,
				"UPDATE app_event_streams SET last_event_seq=$2, updated_at=statement_timestamp() WHERE app=$1",
				app, lastEventSeq,
			); err != nil {
				return 0, 0, err
			}
		}
		if assigned < int64(batchLimit) {
			break
		}
	}
	return lastEventSeq, trimSeq, nil
}

func assignUnsequencedTx(ctx context.Context, tx *sql.Tx, app string, baseSeq int64, batchLimit int) (int64, error) {
	res, err := tx.ExecContext(ctx, `WITH batch AS (
  SELECT insert_order, ROW_NUMBER() OVER (ORDER BY insert_order ASC) AS rn
  FROM durable_events
  WHERE app=$1 AND event_seq IS NULL
  ORDER BY insert_order ASC
  LIMIT $2
)
UPDATE durable_events d
SET event_seq = $3 + b.rn
FROM batch b
WHERE d.insert_order = b.insert_order`, app, batchLimit, baseSeq)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

type subQueryable interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

const subscriptionSelectColumns = `c.id, c.name, c.principal, c.scope_kind, c.event_types, c.start_mode,
 c.start_seq, c.created_head_seq, c.scan_seq, c.ack_seq,
 COALESCE(s.trim_seq, 0), COALESCE(s.last_event_seq, 0),
 (SELECT COUNT(*) FROM consumer_deliveries d WHERE d.subscription_id = c.id AND d.state = 'pending'),
 (SELECT COUNT(*) FROM consumer_deliveries d WHERE d.subscription_id = c.id AND d.state = 'leased' AND d.leased_until > statement_timestamp()),
 (SELECT COUNT(*) FROM consumer_deliveries d WHERE d.subscription_id = c.id AND d.state = 'quarantined'),
 c.max_attempts, c.default_visibility_ms, c.created_at, c.updated_at`

func scanSubscription(scan func(dest ...any) error) (Subscription, error) {
	var sub Subscription
	var principal sql.NullString
	var eventTypes pq.StringArray
	var createdAt, updatedAt time.Time
	err := scan(
		&sub.ID, &sub.Name, &principal, &sub.ScopeKind, &eventTypes, &sub.StartMode,
		&sub.StartSeq, &sub.CreatedHeadSeq, &sub.ScanSeq, &sub.AckSeq,
		&sub.TrimSeq, &sub.LastEventSeq,
		&sub.PendingCount, &sub.ActiveLeases, &sub.QuarantinedCount,
		&sub.MaxAttempts, &sub.DefaultVisibilityMs, &createdAt, &updatedAt,
	)
	if err != nil {
		return Subscription{}, err
	}
	sub.Principal = principal.String
	sub.EventTypes = []string(eventTypes)
	if sub.EventTypes == nil {
		sub.EventTypes = []string{}
	}
	sub.CursorExpired = sub.ScanSeq < sub.TrimSeq
	if sub.LastEventSeq > sub.ScanSeq {
		sub.LagEvents = sub.LastEventSeq - sub.ScanSeq
	}
	sub.CreatedAt = formatTimestamp(createdAt)
	sub.UpdatedAt = formatTimestamp(updatedAt)
	return sub, nil
}

func loadSubscription(ctx context.Context, q subQueryable, app, subID, principal string) (Subscription, error) {
	row := q.QueryRowContext(ctx, `SELECT `+subscriptionSelectColumns+`
 FROM consumer_subscriptions c
 LEFT JOIN app_event_streams s ON s.app = c.app
 WHERE c.app=$1 AND c.id=$2 AND c.principal=$3 AND c.scope_kind='member'`, app, subID, principal)
	sub, err := scanSubscription(row.Scan)
	if err != nil {
		return Subscription{}, hidden(err)
	}
	return sub, nil
}

func subscriptionConfigMatches(sub Subscription, cfg normalizedSubscriptionCreate) bool {
	existingTypes := make([]string, len(sub.EventTypes))
	copy(existingTypes, sub.EventTypes)
	slices.Sort(existingTypes)
	return sub.Name == cfg.name &&
		sub.ScopeKind == cfg.scopeKind &&
		sub.StartMode == cfg.startMode &&
		sub.MaxAttempts == cfg.maxAttempts &&
		sub.DefaultVisibilityMs == cfg.defaultVisibilityMs &&
		slices.Equal(existingTypes, cfg.eventTypes)
}

func (s Store) CreateSubscription(ctx context.Context, app string, actor identity.Principal, input SubscriptionCreate) (Subscription, bool, error) {
	if !validAgentCall(s, app, actor) {
		return Subscription{}, false, ErrInvalid
	}
	cfg, err := input.normalize()
	if err != nil {
		return Subscription{}, false, err
	}

	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Subscription{}, false, err
	}
	defer tx.Rollback()

	lastEventSeq, trimSeq, err := lockAndDrainAppStream(ctx, tx, app, defaultSequenceBatchLimit)
	if err != nil {
		return Subscription{}, false, err
	}
	startSeq := lastEventSeq
	if cfg.startMode == "join_floor" {
		startSeq = trimSeq
	}
	principal := actor.ID()

	var id string
	err = tx.QueryRowContext(ctx, `INSERT INTO consumer_subscriptions(
  app, name, principal, scope_kind, event_types, start_mode,
  start_seq, created_head_seq, scan_seq, ack_seq,
  max_attempts, default_visibility_ms, created_at, updated_at
) VALUES (
  $1, $2, $3, $4, $5, $6,
  $7, $8, $7, $7,
  $9, $10, statement_timestamp(), statement_timestamp()
)
ON CONFLICT (app, principal) WHERE scope_kind = 'member' DO NOTHING
RETURNING id`,
		app, cfg.name, principal, cfg.scopeKind, pq.Array(cfg.eventTypes), cfg.startMode,
		startSeq, lastEventSeq, cfg.maxAttempts, cfg.defaultVisibilityMs,
	).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		existing, err := loadSubscriptionByPrincipal(ctx, tx, app, principal)
		if err != nil {
			return Subscription{}, false, err
		}
		if !subscriptionConfigMatches(existing, cfg) {
			return Subscription{}, false, ErrConflict
		}
		if err := tx.Commit(); err != nil {
			return Subscription{}, false, err
		}
		return existing, false, nil
	}
	if err != nil {
		return Subscription{}, false, err
	}
	sub, err := loadSubscription(ctx, tx, app, id, principal)
	if err != nil {
		return Subscription{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Subscription{}, false, err
	}
	return sub, true, nil
}

func loadSubscriptionByPrincipal(ctx context.Context, q subQueryable, app, principal string) (Subscription, error) {
	row := q.QueryRowContext(ctx, `SELECT `+subscriptionSelectColumns+`
 FROM consumer_subscriptions c
 LEFT JOIN app_event_streams s ON s.app = c.app
 WHERE c.app=$1 AND c.principal=$2 AND c.scope_kind='member'`, app, principal)
	sub, err := scanSubscription(row.Scan)
	if err != nil {
		return Subscription{}, hidden(err)
	}
	return sub, nil
}

func (s Store) ListSubscriptions(ctx context.Context, app string, actor identity.Principal) ([]Subscription, error) {
	if !validAgentCall(s, app, actor) {
		return nil, ErrInvalid
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT `+subscriptionSelectColumns+`
 FROM consumer_subscriptions c
 LEFT JOIN app_event_streams s ON s.app = c.app
 WHERE c.app=$1 AND c.principal=$2 AND c.scope_kind='member'
 ORDER BY c.created_at ASC, c.id ASC`, app, actor.ID())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Subscription{}
	for rows.Next() {
		sub, err := scanSubscription(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, sub)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s Store) GetSubscription(ctx context.Context, app, subID string, actor identity.Principal) (Subscription, error) {
	if !validAgentCall(s, app, actor) || !uuidPattern.MatchString(subID) {
		return Subscription{}, ErrInvalid
	}
	return loadSubscription(ctx, s.DB, app, subID, actor.ID())
}

func (s Store) DeleteSubscription(ctx context.Context, app, subID string, actor identity.Principal) error {
	if !validAgentCall(s, app, actor) || !uuidPattern.MatchString(subID) {
		return ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var id string
	err = tx.QueryRowContext(ctx,
		"SELECT id FROM consumer_subscriptions WHERE app=$1 AND id=$2 AND principal=$3 AND scope_kind='member' FOR UPDATE",
		app, subID, actor.ID(),
	).Scan(&id)
	if err != nil {
		return hidden(err)
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM consumer_subscriptions WHERE app=$1 AND id=$2", app, id); err != nil {
		return err
	}
	return tx.Commit()
}

type lockedSubscription struct {
	id                  string
	principal           string
	eventTypes          []string
	startMode           string
	startSeq            int64
	createdHeadSeq      int64
	scanSeq             int64
	ackSeq              int64
	maxAttempts         int
	defaultVisibilityMs int
}

func lockSubscription(ctx context.Context, tx *sql.Tx, app, subID, principal string) (lockedSubscription, error) {
	var sub lockedSubscription
	var eventTypes pq.StringArray
	err := tx.QueryRowContext(ctx, `SELECT id, principal, event_types, start_mode, start_seq, created_head_seq, scan_seq, ack_seq, max_attempts, default_visibility_ms
 FROM consumer_subscriptions
 WHERE app=$1 AND id=$2 AND principal=$3 AND scope_kind='member'
 FOR UPDATE`, app, subID, principal).Scan(
		&sub.id, &sub.principal, &eventTypes, &sub.startMode,
		&sub.startSeq, &sub.createdHeadSeq, &sub.scanSeq, &sub.ackSeq,
		&sub.maxAttempts, &sub.defaultVisibilityMs,
	)
	if err != nil {
		return lockedSubscription{}, hidden(err)
	}
	sub.eventTypes = []string(eventTypes)
	return sub, nil
}

func advanceAckSeqTx(ctx context.Context, tx *sql.Tx, subID string, scanSeq int64) (int64, error) {
	var candidate int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(
  (SELECT MIN(event_seq) - 1 FROM consumer_deliveries
   WHERE subscription_id=$1 AND state IN ('pending', 'leased') AND NOT requeued_from_terminal),
  $2
)`, subID, scanSeq).Scan(&candidate); err != nil {
		return 0, err
	}
	var ackSeq int64
	if err := tx.QueryRowContext(ctx, `UPDATE consumer_subscriptions
 SET ack_seq = GREATEST(ack_seq, $2), updated_at = statement_timestamp()
 WHERE id=$1
 RETURNING ack_seq`, subID, candidate).Scan(&ackSeq); err != nil {
		return 0, err
	}
	return ackSeq, nil
}

func (s Store) LeaseDeliveries(ctx context.Context, app, subID string, actor identity.Principal, opts LeaseOptions) (LeaseResult, error) {
	empty := LeaseResult{Deliveries: []LeasedDelivery{}}
	if !validAgentCall(s, app, actor) || !uuidPattern.MatchString(subID) {
		return empty, ErrInvalid
	}
	maxEvents := opts.MaxEvents
	if maxEvents == 0 {
		maxEvents = defaultConsumerLeaseLimit
	}
	if maxEvents < 1 || maxEvents > maxConsumerLeaseLimit {
		return empty, ErrInvalid
	}
	if opts.VisibilityMs != 0 && (opts.VisibilityMs < minConsumerVisibilityMs || opts.VisibilityMs > maxConsumerVisibilityMs) {
		return empty, ErrInvalid
	}

	// Stage 2 sequencing runs in its own transaction before taking FOR SHARE on
	// app_event_streams so hot writers never queue behind consumer leasing.
	if _, err := s.SequenceDurableEvents(ctx, app, defaultSequenceBatchLimit); err != nil {
		return empty, err
	}

	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()

	var lastEventSeq, trimSeq int64
	err = tx.QueryRowContext(ctx,
		"SELECT last_event_seq, trim_seq FROM app_event_streams WHERE app=$1 FOR SHARE",
		app,
	).Scan(&lastEventSeq, &trimSeq)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return empty, err
	}

	sub, err := lockSubscription(ctx, tx, app, subID, actor.ID())
	if err != nil {
		return empty, err
	}
	if sub.scanSeq < trimSeq {
		return empty, ErrCursorExpired
	}

	visibilityMs := opts.VisibilityMs
	if visibilityMs == 0 {
		visibilityMs = sub.defaultVisibilityMs
	}
	visibilityMicros := int64(visibilityMs) * 1000

	result := LeaseResult{
		Deliveries:   []LeasedDelivery{},
		ScanSeq:      sub.scanSeq,
		AckSeq:       sub.ackSeq,
		LastEventSeq: lastEventSeq,
	}

	// Step 1: Indexed sparse-room materialization into consumer_deliveries.
	if lastEventSeq > sub.scanSeq {
		var matchedCount, maxMatchedSeq int64
		err = tx.QueryRowContext(ctx, `WITH matched AS MATERIALIZED (
  SELECT event_seq, event_id, event_type, conversation, conversation_kind,
         seq, message_id, sender, reply_to_seq, mentions, created_at
  FROM (
    (
      SELECT e.event_seq, e.event_id, e.event_type, e.conversation, e.conversation_kind,
             e.seq, e.message_id, e.sender, e.reply_to_seq, e.mentions, e.created_at
      FROM members m
      JOIN durable_events e
        ON e.app = m.app
       AND e.conversation = m.conversation
      WHERE m.app = $1
        AND m.principal = $2
        AND e.event_seq IS NOT NULL
        AND e.event_type IN ('message.created.v1', 'message.redacted.v1')
        AND e.event_type = ANY($3::text[])
        AND e.event_seq > $4
        AND e.event_seq <= $5
        AND e.seq > m.joined_seq
      ORDER BY e.event_seq ASC
      LIMIT $7
    )
    UNION ALL
    (
      SELECT e.event_seq, e.event_id, e.event_type, e.conversation, e.conversation_kind,
             e.seq, e.message_id, e.sender, e.reply_to_seq, e.mentions, e.created_at
      FROM durable_event_targets t
      JOIN durable_events e
        ON e.insert_order = t.insert_order
      WHERE t.app = $1
        AND t.principal = $2
        AND e.event_seq IS NOT NULL
        AND e.event_type IN ('member.added.v1', 'member.removed.v1', 'conversation.deleted.v1')
        AND e.event_type = ANY($3::text[])
        AND e.event_seq > GREATEST($4, $6)
        AND e.event_seq <= $5
      ORDER BY e.event_seq ASC
      LIMIT $7
    )
  ) u
  ORDER BY event_seq ASC
  LIMIT $7
),
ins AS (
  INSERT INTO consumer_deliveries (
    subscription_id, app, event_seq, event_id, event_type,
    conversation, conversation_kind, seq, message_id, sender,
    reply_to_seq, mentions, event_created_at, state, next_attempt_at
  )
  SELECT $8, $1, event_seq, event_id, event_type,
         conversation, conversation_kind, seq, message_id, sender,
         reply_to_seq, mentions, created_at, 'pending', statement_timestamp()
  FROM matched
  ON CONFLICT (subscription_id, event_seq) DO NOTHING
)
SELECT COUNT(*)::bigint, COALESCE(MAX(event_seq), 0)::bigint FROM matched`,
			app, sub.principal, pq.Array(sub.eventTypes), sub.scanSeq, lastEventSeq,
			sub.createdHeadSeq, consumerMaterializeBatchLimit, sub.id,
		).Scan(&matchedCount, &maxMatchedSeq)
		if err != nil {
			return empty, err
		}
		if matchedCount >= consumerMaterializeBatchLimit {
			result.ScanSeq = maxMatchedSeq
			result.HasMore = result.ScanSeq < lastEventSeq
		} else {
			result.ScanSeq = lastEventSeq
		}
		if result.ScanSeq != sub.scanSeq {
			if _, err = tx.ExecContext(ctx,
				"UPDATE consumer_subscriptions SET scan_seq=$2, updated_at=statement_timestamp() WHERE id=$1",
				sub.id, result.ScanSeq,
			); err != nil {
				return empty, err
			}
		}
	}

	// Step 2: Reclaim expired leases in deterministic event_seq order.
	expRows, err := tx.QueryContext(ctx, `SELECT event_seq, attempt_count
 FROM consumer_deliveries
 WHERE subscription_id=$1 AND state='leased' AND leased_until <= statement_timestamp()
 ORDER BY event_seq ASC`, sub.id)
	if err != nil {
		return empty, err
	}
	type expiredRow struct {
		eventSeq     int64
		attemptCount int
	}
	var expired []expiredRow
	for expRows.Next() {
		var er expiredRow
		if err := expRows.Scan(&er.eventSeq, &er.attemptCount); err != nil {
			_ = expRows.Close()
			return empty, err
		}
		expired = append(expired, er)
	}
	if err := expRows.Err(); err != nil {
		_ = expRows.Close()
		return empty, err
	}
	if err := expRows.Close(); err != nil {
		return empty, err
	}

	var quarantineSeqs []int64
	for _, er := range expired {
		if er.attemptCount >= sub.maxAttempts {
			quarantineSeqs = append(quarantineSeqs, er.eventSeq)
			continue
		}
		delay := s.retryBackoff(er.attemptCount)
		if _, err = tx.ExecContext(ctx, `UPDATE consumer_deliveries
 SET state='pending',
     next_attempt_at=statement_timestamp() + ($3 * interval '1 microsecond'),
     leased_until=NULL,
     lease_token=NULL,
     last_error_code='lease_timeout',
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_seq=$2 AND state='leased'`,
			sub.id, er.eventSeq, delay.Microseconds(),
		); err != nil {
			return empty, err
		}
		result.ReclaimedRetry++
	}
	if len(quarantineSeqs) > 0 {
		if _, err = tx.ExecContext(ctx, `UPDATE consumer_deliveries
 SET state='quarantined',
     next_attempt_at=NULL,
     leased_until=NULL,
     lease_token=NULL,
     terminal_at=statement_timestamp(),
     last_error_code='lease_timeout_exhausted',
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_seq = ANY($2::bigint[]) AND state='leased'`,
			sub.id, pq.Array(quarantineSeqs),
		); err != nil {
			return empty, err
		}
		result.ReclaimedQuarantined += int64(len(quarantineSeqs))
	}

	// Step 3: Per-conversation FIFO head selection, single-snapshot live
	// hydration, and bounded revoke/delete re-selection loop.
	round := 0
	for ; round < maxConsumerReselectRounds && len(result.Deliveries) < maxEvents; round++ {
		remaining := maxEvents - len(result.Deliveries)
		rows, err := tx.QueryContext(ctx, `WITH room_heads AS (
  SELECT DISTINCT ON (d.conversation)
         d.event_seq, d.event_id, d.event_type, d.conversation, d.conversation_kind,
         d.seq, d.event_created_at, d.state, d.next_attempt_at
  FROM consumer_deliveries d
  WHERE d.subscription_id = $1
    AND d.state IN ('pending', 'leased')
    AND NOT EXISTS (
      SELECT 1 FROM consumer_deliveries b
      WHERE b.subscription_id = $1
        AND b.state = 'leased'
        AND b.conversation = d.conversation
    )
  ORDER BY d.conversation, d.event_seq ASC
),
ready AS (
  SELECT event_seq, event_id, event_type, conversation, conversation_kind, seq, event_created_at
  FROM room_heads
  WHERE state = 'pending' AND next_attempt_at <= statement_timestamp()
  ORDER BY event_seq ASC
  LIMIT $2
)
SELECT r.event_seq, r.event_id, r.event_type, r.conversation, r.conversation_kind,
       r.seq, r.event_created_at,
       (c.id IS NOT NULL) AS conv_exists,
       (m.principal IS NOT NULL) AS is_member,
       COALESCE(m.joined_seq, 0) AS joined_seq,
       msg.id, msg.seq, msg.sender, msg.created_at, msg.redacted_at, msg.body, msg.reply_to_seq, msg.mentions, msg.metadata
FROM ready r
LEFT JOIN conversations c ON c.app = $3 AND c.id = r.conversation
LEFT JOIN members m ON m.app = $3 AND m.conversation = r.conversation AND m.principal = $4
LEFT JOIN messages msg ON msg.app = $3 AND msg.conversation = r.conversation AND msg.seq = r.seq
  AND r.event_type IN ('message.created.v1', 'message.redacted.v1')
ORDER BY r.event_seq ASC`, sub.id, remaining, app, sub.principal)
		if err != nil {
			return empty, err
		}

		type candidate struct {
			eventSeq         int64
			eventID          string
			eventType        string
			conversationID   string
			conversationKind string
			seq              int64
			eventCreatedAt   time.Time
			targetPrincipal  string
			message          *Message
			terminalState    string
		}
		var candidates []candidate
		for rows.Next() {
			var c candidate
			var convExists, isMember bool
			var joinedSeq int64
			var msg messageRow
			dest := append([]any{
				&c.eventSeq, &c.eventID, &c.eventType, &c.conversationID, &c.conversationKind,
				&c.seq, &c.eventCreatedAt, &convExists, &isMember, &joinedSeq,
			}, msg.fields()...)
			if err := rows.Scan(dest...); err != nil {
				_ = rows.Close()
				return empty, err
			}
			switch c.eventType {
			case "message.created.v1", "message.redacted.v1":
				if !convExists || !msg.id.Valid {
					c.terminalState = "deleted"
				} else if !isMember || c.seq <= joinedSeq {
					c.terminalState = "revoked"
				} else {
					hydrated, err := msg.message()
					if err != nil {
						_ = rows.Close()
						return empty, err
					}
					c.message = &hydrated
				}
			case "member.added.v1":
				if !convExists {
					c.terminalState = "deleted"
				} else if !isMember {
					c.terminalState = "revoked"
				} else {
					c.targetPrincipal = sub.principal
				}
			case "member.removed.v1":
				c.targetPrincipal = sub.principal
			case "conversation.deleted.v1":
			}
			candidates = append(candidates, c)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return empty, err
		}
		if err := rows.Close(); err != nil {
			return empty, err
		}
		if len(candidates) == 0 {
			break
		}

		var revokedSeqs, deletedSeqs []int64
		for _, c := range candidates {
			switch c.terminalState {
			case "revoked":
				revokedSeqs = append(revokedSeqs, c.eventSeq)
			case "deleted":
				deletedSeqs = append(deletedSeqs, c.eventSeq)
			default:
				token, err := newUUID()
				if err != nil {
					return empty, err
				}
				var attemptCount int
				var leasedUntil time.Time
				if err := tx.QueryRowContext(ctx, `UPDATE consumer_deliveries
 SET state='leased',
     attempt_count=attempt_count + 1,
     next_attempt_at=NULL,
     lease_token=$3::uuid,
     leased_until=statement_timestamp() + ($4 * interval '1 microsecond'),
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_seq=$2 AND state='pending'
 RETURNING attempt_count, leased_until`,
					sub.id, c.eventSeq, token, visibilityMicros,
				).Scan(&attemptCount, &leasedUntil); err != nil {
					return empty, err
				}
				result.Deliveries = append(result.Deliveries, LeasedDelivery{
					EventID:          c.eventID,
					EventSeq:         c.eventSeq,
					EventType:        c.eventType,
					ConversationID:   c.conversationID,
					ConversationKind: c.conversationKind,
					Sequence:         c.seq,
					TargetPrincipal:  c.targetPrincipal,
					CreatedAt:        formatTimestamp(c.eventCreatedAt),
					AttemptCount:     attemptCount,
					LeaseToken:       token,
					LeasedUntil:      formatTimestamp(leasedUntil),
					Message:          c.message,
				})
			}
		}

		if len(revokedSeqs) > 0 {
			if _, err = tx.ExecContext(ctx, `UPDATE consumer_deliveries
 SET state='revoked',
     next_attempt_at=NULL,
     lease_token=NULL,
     leased_until=NULL,
     terminal_at=statement_timestamp(),
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_seq = ANY($2::bigint[]) AND state='pending'`,
				sub.id, pq.Array(revokedSeqs),
			); err != nil {
				return empty, err
			}
			result.RevokedCount += int64(len(revokedSeqs))
		}
		if len(deletedSeqs) > 0 {
			if _, err = tx.ExecContext(ctx, `UPDATE consumer_deliveries
 SET state='deleted',
     next_attempt_at=NULL,
     lease_token=NULL,
     leased_until=NULL,
     terminal_at=statement_timestamp(),
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_seq = ANY($2::bigint[]) AND state='pending'`,
				sub.id, pq.Array(deletedSeqs),
			); err != nil {
				return empty, err
			}
			result.DeletedCount += int64(len(deletedSeqs))
		}
		if len(revokedSeqs) == 0 && len(deletedSeqs) == 0 {
			break
		}
	}

	if !result.HasMore && (len(result.Deliveries) == maxEvents || round == maxConsumerReselectRounds) {
		var more bool
		if err := tx.QueryRowContext(ctx, `WITH busy_rooms AS (
  SELECT DISTINCT conversation
  FROM consumer_deliveries
  WHERE subscription_id = $1 AND state = 'leased'
),
room_heads AS (
  SELECT DISTINCT ON (conversation)
    state, next_attempt_at
  FROM consumer_deliveries
  WHERE subscription_id = $1
    AND state IN ('pending', 'leased')
    AND conversation NOT IN (SELECT conversation FROM busy_rooms)
  ORDER BY conversation, event_seq ASC
)
SELECT EXISTS (
  SELECT 1 FROM room_heads
  WHERE state = 'pending' AND next_attempt_at <= statement_timestamp()
)`, sub.id).Scan(&more); err != nil {
			return empty, err
		}
		result.HasMore = more
	}

	ackSeq, err := advanceAckSeqTx(ctx, tx, sub.id, result.ScanSeq)
	if err != nil {
		return empty, err
	}
	result.AckSeq = ackSeq

	if err := tx.Commit(); err != nil {
		return empty, err
	}
	return result, nil
}

func (s Store) AckDeliveries(ctx context.Context, app, subID string, actor identity.Principal, items []AckItem) (AckResult, error) {
	if !validAgentCall(s, app, actor) || !uuidPattern.MatchString(subID) || len(items) < 1 || len(items) > maxConsumerAckBatch {
		return AckResult{}, ErrInvalid
	}
	seen := make(map[string]bool, len(items))
	itemByEventID := make(map[string]AckItem, len(items))
	eventIDs := make([]string, len(items))
	for i, item := range items {
		if !uuidPattern.MatchString(item.EventID) || !uuidPattern.MatchString(item.LeaseToken) {
			return AckResult{}, ErrInvalid
		}
		key := strings.ToLower(item.EventID)
		if seen[key] {
			return AckResult{}, ErrInvalid
		}
		seen[key] = true
		itemByEventID[key] = item
		eventIDs[i] = item.EventID
	}

	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return AckResult{}, err
	}
	defer tx.Rollback()

	sub, err := lockSubscription(ctx, tx, app, subID, actor.ID())
	if err != nil {
		return AckResult{}, err
	}

	rows, err := tx.QueryContext(ctx, `SELECT event_seq, event_id, state, lease_token, acked_lease_token
 FROM consumer_deliveries
 WHERE subscription_id=$1 AND event_id = ANY($2::uuid[])
 ORDER BY event_seq ASC`, sub.id, pq.Array(eventIDs))
	if err != nil {
		return AckResult{}, err
	}
	type deliveryRow struct {
		eventSeq        int64
		eventID         string
		state           string
		leaseToken      sql.NullString
		ackedLeaseToken sql.NullString
	}
	var found []deliveryRow
	for rows.Next() {
		var dr deliveryRow
		if err := rows.Scan(&dr.eventSeq, &dr.eventID, &dr.state, &dr.leaseToken, &dr.ackedLeaseToken); err != nil {
			_ = rows.Close()
			return AckResult{}, err
		}
		found = append(found, dr)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return AckResult{}, err
	}
	if err := rows.Close(); err != nil {
		return AckResult{}, err
	}

	statusByEventID := make(map[string]string, len(items))
	for _, dr := range found {
		key := strings.ToLower(dr.eventID)
		item := itemByEventID[key]
		switch {
		case dr.state == "leased" && dr.leaseToken.Valid && strings.EqualFold(dr.leaseToken.String, item.LeaseToken):
			res, err := tx.ExecContext(ctx, `UPDATE consumer_deliveries
 SET state='acked',
     acked_lease_token=$3::uuid,
     lease_token=NULL,
     leased_until=NULL,
     next_attempt_at=NULL,
     terminal_at=statement_timestamp(),
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_seq=$2 AND state='leased' AND lease_token=$3::uuid`,
				sub.id, dr.eventSeq, item.LeaseToken)
			if err != nil {
				return AckResult{}, err
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return AckResult{}, err
			}
			if affected == 1 {
				statusByEventID[key] = "acked"
			} else {
				statusByEventID[key] = "lease_lost"
			}
		case dr.state == "acked" && dr.ackedLeaseToken.Valid && strings.EqualFold(dr.ackedLeaseToken.String, item.LeaseToken):
			statusByEventID[key] = "already_acked"
		default:
			statusByEventID[key] = "lease_lost"
		}
	}

	results := make([]AckItemResult, len(items))
	for i, item := range items {
		key := strings.ToLower(item.EventID)
		status, ok := statusByEventID[key]
		if !ok {
			status = "lease_lost"
		}
		results[i] = AckItemResult{EventID: item.EventID, Status: status}
	}

	ackSeq, err := advanceAckSeqTx(ctx, tx, sub.id, sub.scanSeq)
	if err != nil {
		return AckResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return AckResult{}, err
	}
	return AckResult{Results: results, AckSeq: ackSeq}, nil
}

func (s Store) NackDelivery(ctx context.Context, app, subID string, actor identity.Principal, input NackInput) (NackResult, error) {
	if !validAgentCall(s, app, actor) || !uuidPattern.MatchString(subID) ||
		!uuidPattern.MatchString(input.EventID) || !uuidPattern.MatchString(input.LeaseToken) {
		return NackResult{}, ErrInvalid
	}
	action := input.Action
	if action == "" {
		action = "retry"
	}
	if action != "retry" && action != "quarantine" {
		return NackResult{}, ErrInvalid
	}
	if input.RetryAfterMs != nil {
		if action != "retry" || *input.RetryAfterMs < 0 || *input.RetryAfterMs > maxConsumerRetryAfterMs {
			return NackResult{}, ErrInvalid
		}
	}
	if input.ErrorCode != "" && !errorCodePattern.MatchString(input.ErrorCode) {
		return NackResult{}, ErrInvalid
	}

	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return NackResult{}, err
	}
	defer tx.Rollback()

	sub, err := lockSubscription(ctx, tx, app, subID, actor.ID())
	if err != nil {
		return NackResult{}, err
	}

	var eventSeq int64
	var attemptCount int
	err = tx.QueryRowContext(ctx, `SELECT event_seq, attempt_count
 FROM consumer_deliveries
 WHERE subscription_id=$1 AND event_id=$2::uuid AND state='leased' AND lease_token=$3::uuid`,
		sub.id, input.EventID, input.LeaseToken,
	).Scan(&eventSeq, &attemptCount)
	if errors.Is(err, sql.ErrNoRows) {
		return NackResult{}, ErrLeaseLost
	}
	if err != nil {
		return NackResult{}, err
	}

	errCode := sql.NullString{String: input.ErrorCode, Valid: input.ErrorCode != ""}
	out := NackResult{EventID: input.EventID}
	if action == "quarantine" || attemptCount >= sub.maxAttempts {
		res, err := tx.ExecContext(ctx, `UPDATE consumer_deliveries
 SET state='quarantined',
     next_attempt_at=NULL,
     lease_token=NULL,
     leased_until=NULL,
     terminal_at=statement_timestamp(),
     last_error_code=$4,
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_seq=$2 AND state='leased' AND lease_token=$3::uuid`,
			sub.id, eventSeq, input.LeaseToken, errCode)
		if err != nil {
			return NackResult{}, err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return NackResult{}, err
		}
		if affected == 0 {
			return NackResult{}, ErrLeaseLost
		}
		out.State = "quarantined"
	} else {
		var delay time.Duration
		if input.RetryAfterMs != nil {
			delay = time.Duration(*input.RetryAfterMs) * time.Millisecond
		} else {
			delay = s.retryBackoff(attemptCount)
		}
		var nextAttemptAt time.Time
		err = tx.QueryRowContext(ctx, `UPDATE consumer_deliveries
 SET state='pending',
     next_attempt_at=statement_timestamp() + ($4 * interval '1 microsecond'),
     lease_token=NULL,
     leased_until=NULL,
     last_error_code=$5,
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_seq=$2 AND state='leased' AND lease_token=$3::uuid
 RETURNING next_attempt_at`,
			sub.id, eventSeq, input.LeaseToken, delay.Microseconds(), errCode,
		).Scan(&nextAttemptAt)
		if errors.Is(err, sql.ErrNoRows) {
			return NackResult{}, ErrLeaseLost
		}
		if err != nil {
			return NackResult{}, err
		}
		out.State = "pending"
		out.NextAttemptAt = formatTimestamp(nextAttemptAt)
	}

	ackSeq, err := advanceAckSeqTx(ctx, tx, sub.id, sub.scanSeq)
	if err != nil {
		return NackResult{}, err
	}
	out.AckSeq = ackSeq
	if err := tx.Commit(); err != nil {
		return NackResult{}, err
	}
	return out, nil
}

func (s Store) ExtendDelivery(ctx context.Context, app, subID string, actor identity.Principal, input ExtendInput) (ExtendResult, error) {
	if !validAgentCall(s, app, actor) || !uuidPattern.MatchString(subID) ||
		!uuidPattern.MatchString(input.EventID) || !uuidPattern.MatchString(input.LeaseToken) ||
		(input.VisibilityMs != 0 && (input.VisibilityMs < minConsumerVisibilityMs || input.VisibilityMs > maxConsumerVisibilityMs)) {
		return ExtendResult{}, ErrInvalid
	}

	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ExtendResult{}, err
	}
	defer tx.Rollback()

	sub, err := lockSubscription(ctx, tx, app, subID, actor.ID())
	if err != nil {
		return ExtendResult{}, err
	}

	visibilityMs := input.VisibilityMs
	if visibilityMs == 0 {
		visibilityMs = sub.defaultVisibilityMs
	}

	var leasedUntil time.Time
	err = tx.QueryRowContext(ctx, `UPDATE consumer_deliveries
 SET leased_until=GREATEST(leased_until, statement_timestamp() + ($4 * interval '1 microsecond')),
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_id=$2::uuid AND state='leased' AND lease_token=$3::uuid
 RETURNING leased_until`,
		sub.id, input.EventID, input.LeaseToken, int64(visibilityMs)*1000,
	).Scan(&leasedUntil)
	if errors.Is(err, sql.ErrNoRows) {
		return ExtendResult{}, ErrLeaseLost
	}
	if err != nil {
		return ExtendResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return ExtendResult{}, err
	}
	return ExtendResult{EventID: input.EventID, LeasedUntil: formatTimestamp(leasedUntil)}, nil
}

func (s Store) ListQuarantine(ctx context.Context, app, subID string, actor identity.Principal, cursor string, limit int) (QuarantinePage, error) {
	empty := QuarantinePage{Items: []QuarantinedDelivery{}}
	if !validAgentCall(s, app, actor) || !uuidPattern.MatchString(subID) || limit < 1 || limit > 100 {
		return empty, ErrInvalid
	}
	cur, err := decodeQuarantineCursor(cursor)
	if err != nil {
		return empty, err
	}

	const selectPrefix = `SELECT d.event_id, d.event_seq, d.event_type, d.conversation, d.conversation_kind,
 d.seq, d.attempt_count, d.requeue_count, d.last_error_code, d.event_created_at, d.terminal_at
 FROM consumer_subscriptions s
 LEFT JOIN LATERAL (
  SELECT event_id, event_seq, event_type, conversation, conversation_kind,
         seq, attempt_count, requeue_count, last_error_code, event_created_at, terminal_at
  FROM consumer_deliveries
  WHERE subscription_id = s.id AND state = 'quarantined'`
	const selectSuffix = ` WHERE s.app=$1 AND s.id=$2 AND s.principal=$3 AND s.scope_kind='member'
 ORDER BY d.terminal_at DESC, d.event_seq DESC`

	var query string
	var args []any
	if cursor == "" {
		query = selectPrefix + " ORDER BY terminal_at DESC, event_seq DESC LIMIT $4) d ON true" + selectSuffix
		args = []any{app, subID, actor.ID(), limit + 1}
	} else {
		query = selectPrefix + " AND (terminal_at, event_seq) < ($4::timestamptz, $5::bigint) ORDER BY terminal_at DESC, event_seq DESC LIMIT $6) d ON true" + selectSuffix
		args = []any{app, subID, actor.ID(), time.UnixMicro(cur.Time).UTC(), cur.EventSeq, limit + 1}
	}

	rows, err := s.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return empty, err
	}
	defer rows.Close()

	page := empty
	visible := false
	var lastTerminalAt time.Time
	for rows.Next() {
		visible = true
		var eventID, eventType, convID, convKind, lastErrorCode sql.NullString
		var eventSeq, seq sql.NullInt64
		var attemptCount, requeueCount sql.NullInt64
		var eventCreatedAt, terminalAt sql.NullTime
		if err := rows.Scan(
			&eventID, &eventSeq, &eventType, &convID, &convKind,
			&seq, &attemptCount, &requeueCount, &lastErrorCode, &eventCreatedAt, &terminalAt,
		); err != nil {
			return empty, err
		}
		if !eventID.Valid {
			continue
		}
		if len(page.Items) == limit {
			last := page.Items[limit-1]
			page.NextCursor = encodeQuarantineCursor(lastTerminalAt, last.EventSeq)
			break
		}
		page.Items = append(page.Items, QuarantinedDelivery{
			EventID:          eventID.String,
			EventSeq:         eventSeq.Int64,
			EventType:        eventType.String,
			ConversationID:   convID.String,
			ConversationKind: convKind.String,
			Sequence:         seq.Int64,
			AttemptCount:     int(attemptCount.Int64),
			RequeueCount:     int(requeueCount.Int64),
			LastErrorCode:    lastErrorCode.String,
			EventCreatedAt:   formatTimestamp(eventCreatedAt.Time),
			QuarantinedAt:    formatTimestamp(terminalAt.Time),
		})
		lastTerminalAt = terminalAt.Time
	}
	if err := rows.Err(); err != nil {
		return empty, err
	}
	if !visible {
		return empty, ErrHidden
	}
	if err := rows.Close(); err != nil {
		return empty, err
	}
	return page, nil
}

func (s Store) RequeueDelivery(ctx context.Context, app, subID, eventID string, actor identity.Principal) error {
	if !validAgentCall(s, app, actor) || !uuidPattern.MatchString(subID) || !uuidPattern.MatchString(eventID) {
		return ErrInvalid
	}

	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	sub, err := lockSubscription(ctx, tx, app, subID, actor.ID())
	if err != nil {
		return err
	}

	var eventSeq int64
	var state string
	err = tx.QueryRowContext(ctx,
		"SELECT event_seq, state FROM consumer_deliveries WHERE subscription_id=$1 AND event_id=$2::uuid",
		sub.id, eventID,
	).Scan(&eventSeq, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrHidden
	}
	if err != nil {
		return err
	}
	if state != "quarantined" {
		return ErrNotQuarantined
	}

	res, err := tx.ExecContext(ctx, `UPDATE consumer_deliveries
 SET state='pending',
     attempt_count=0,
     requeue_count=requeue_count + 1,
     requeued_from_terminal=true,
     next_attempt_at=statement_timestamp(),
     lease_token=NULL,
     leased_until=NULL,
     terminal_at=NULL,
     acked_lease_token=NULL,
     last_error_code=NULL,
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_seq=$2 AND state='quarantined'`, sub.id, eventSeq)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return ErrNotQuarantined
	}
	return tx.Commit()
}

func (s Store) ResetSubscription(ctx context.Context, app, subID string, actor identity.Principal, startMode string) (Subscription, error) {
	if !validAgentCall(s, app, actor) || !uuidPattern.MatchString(subID) ||
		(startMode != "head" && startMode != "join_floor") {
		return Subscription{}, ErrInvalid
	}

	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Subscription{}, err
	}
	defer tx.Rollback()

	lastEventSeq, trimSeq, err := lockAndDrainAppStream(ctx, tx, app, defaultSequenceBatchLimit)
	if err != nil {
		return Subscription{}, err
	}
	sub, err := lockSubscription(ctx, tx, app, subID, actor.ID())
	if err != nil {
		return Subscription{}, err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM consumer_deliveries WHERE subscription_id=$1", sub.id); err != nil {
		return Subscription{}, err
	}

	startSeq := lastEventSeq
	if startMode == "join_floor" {
		startSeq = trimSeq
	}
	if _, err := tx.ExecContext(ctx, `UPDATE consumer_subscriptions
 SET start_mode=$2,
     start_seq=$3,
     created_head_seq=$4,
     scan_seq=$3,
     ack_seq=$3,
     updated_at=statement_timestamp()
 WHERE id=$1`, sub.id, startMode, startSeq, lastEventSeq); err != nil {
		return Subscription{}, err
	}
	out, err := loadSubscription(ctx, tx, app, sub.id, actor.ID())
	if err != nil {
		return Subscription{}, err
	}
	if err := tx.Commit(); err != nil {
		return Subscription{}, err
	}
	return out, nil
}

func (s Store) SweepDurableEvents(ctx context.Context, app string, retention time.Duration, batchSize int) (int64, int64, error) {
	micros := retention.Microseconds()
	if s.DB == nil || !outboxAppPattern.MatchString(app) || retention <= 0 || micros <= 0 {
		return 0, 0, ErrInvalid
	}
	if batchSize <= 0 {
		batchSize = defaultSweepBatchSize
	} else if batchSize > maxSweepBatchSize {
		batchSize = maxSweepBatchSize
	}

	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()

	lastEventSeq, trimSeq, err := lockAndDrainAppStream(ctx, tx, app, defaultSequenceBatchLimit)
	if err != nil {
		return 0, 0, err
	}

	var prefix int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(
  (SELECT MIN(event_seq) - 1 FROM durable_events
   WHERE app=$1 AND event_seq IS NOT NULL
     AND created_at >= statement_timestamp() - ($2 * interval '1 microsecond')),
  $3
)`, app, micros, lastEventSeq).Scan(&prefix); err != nil {
		return 0, 0, err
	}
	if prefix <= trimSeq {
		if err := tx.Commit(); err != nil {
			return 0, 0, err
		}
		return 0, trimSeq, nil
	}

	var deletedCount, maxDeleted int64
	if err := tx.QueryRowContext(ctx, `WITH doomed AS (
  SELECT insert_order, event_seq
  FROM durable_events
  WHERE app=$1 AND event_seq IS NOT NULL AND event_seq > $2 AND event_seq <= $3
  ORDER BY event_seq ASC
  LIMIT $4
),
deleted AS (
  DELETE FROM durable_events d
  USING doomed
  WHERE d.insert_order = doomed.insert_order
  RETURNING d.event_seq
)
SELECT COUNT(*)::bigint, COALESCE(MAX(event_seq), 0)::bigint FROM deleted`,
		app, trimSeq, prefix, batchSize,
	).Scan(&deletedCount, &maxDeleted); err != nil {
		return 0, 0, err
	}

	if deletedCount > 0 && maxDeleted > trimSeq {
		if _, err := tx.ExecContext(ctx, `UPDATE app_event_streams
 SET trim_seq=$2, trimmed_at=statement_timestamp(), updated_at=statement_timestamp()
 WHERE app=$1`, app, maxDeleted); err != nil {
			return 0, 0, err
		}
		trimSeq = maxDeleted
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	return deletedCount, trimSeq, nil
}

func (s Store) SweepTerminalDeliveries(ctx context.Context, app string, retention time.Duration, batchSize int) (int64, error) {
	micros := retention.Microseconds()
	if s.DB == nil || !outboxAppPattern.MatchString(app) || retention <= 0 || micros <= 0 {
		return 0, ErrInvalid
	}
	if batchSize <= 0 {
		batchSize = defaultSweepBatchSize
	} else if batchSize > maxSweepBatchSize {
		batchSize = maxSweepBatchSize
	}

	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx, `WITH doomed AS (
  SELECT subscription_id, event_seq
  FROM consumer_deliveries
  WHERE app=$1
    AND state IN ('acked', 'quarantined', 'revoked', 'deleted')
    AND terminal_at <= statement_timestamp() - ($2 * interval '1 microsecond')
  ORDER BY terminal_at ASC
  LIMIT $3
  FOR UPDATE SKIP LOCKED
)
DELETE FROM consumer_deliveries d
USING doomed
WHERE d.subscription_id = doomed.subscription_id AND d.event_seq = doomed.event_seq`,
		app, micros, batchSize,
	)
	if err != nil {
		return 0, err
	}
	deleted, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return deleted, nil
}

func (s Store) ConsumerStats(ctx context.Context, app string) (ConsumerStats, error) {
	if s.DB == nil || !outboxAppPattern.MatchString(app) {
		return ConsumerStats{}, ErrInvalid
	}
	const query = `SELECT
 (SELECT COUNT(*) FROM consumer_subscriptions WHERE app=$1),
 (SELECT COUNT(*) FROM durable_events WHERE app=$1 AND event_seq IS NULL),
 COALESCE((
  SELECT SUM(GREATEST(0, COALESCE(s.last_event_seq, 0) - c.scan_seq))::bigint
  FROM consumer_subscriptions c
  LEFT JOIN app_event_streams s ON s.app = c.app
  WHERE c.app=$1
 ), 0)::bigint,
 COALESCE(EXTRACT(EPOCH FROM GREATEST(interval '0 seconds', statement_timestamp() - (
  SELECT MIN(created_at) FROM consumer_deliveries
  WHERE app=$1 AND state='pending'
 ))), 0)::double precision,
 (SELECT COUNT(*) FROM consumer_deliveries WHERE app=$1 AND state='leased' AND leased_until > statement_timestamp()),
 (SELECT COUNT(*) FROM consumer_deliveries WHERE app=$1 AND state='quarantined'),
 (SELECT COUNT(*) FROM consumer_subscriptions c
  JOIN app_event_streams s ON s.app = c.app
  WHERE c.app=$1 AND c.scan_seq < s.trim_seq)`

	var stats ConsumerStats
	err := s.DB.QueryRowContext(ctx, query, app).Scan(
		&stats.Subscriptions,
		&stats.UnsequencedEvents,
		&stats.LagEvents,
		&stats.OldestPendingAgeSeconds,
		&stats.ActiveLeases,
		&stats.QuarantinedEvents,
		&stats.ExpiredSubscriptions,
	)
	if err != nil {
		return ConsumerStats{}, err
	}
	if stats.OldestPendingAgeSeconds < 0 {
		stats.OldestPendingAgeSeconds = 0
	}
	return stats, nil
}
