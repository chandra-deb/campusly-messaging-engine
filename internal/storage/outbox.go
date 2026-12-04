package storage

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"time"
)

const maxOutboxDelay = 24 * time.Hour

var (
	ErrNoOutboxEvent = errors.New("no eligible outbox event")
	ErrLeaseLost     = errors.New("outbox lease lost")

	outboxAppPattern = regexp.MustCompile("^[A-Za-z0-9._-]{1,128}$")
)

type OutboxEvent struct {
	ID           string
	EventType    string
	App          string
	Conversation string
	Sequence     int64
	CreatedAt    time.Time
	AttemptCount int64
	LeaseToken   string
	LeaseExpired bool
}

type OutboxStats struct {
	Backlog                     int64
	OldestUnpublishedAgeSeconds float64
	ActiveLeases                int64
}

func (s Store) ClaimOutboxEvent(ctx context.Context, app string, leaseDuration time.Duration) (OutboxEvent, error) {
	micros := leaseDuration.Microseconds()
	if s.DB == nil || !outboxAppPattern.MatchString(app) || micros <= 0 || leaseDuration > maxOutboxDelay {
		return OutboxEvent{}, ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return OutboxEvent{}, err
	}
	defer tx.Rollback()

	const claim = `WITH candidate AS MATERIALIZED (
 SELECT id, (leased_until IS NOT NULL) AS lease_expired
 FROM outbox
 WHERE app=$1 AND published_at IS NULL AND next_attempt_at <= statement_timestamp()
 ORDER BY next_attempt_at ASC, created_at ASC, id ASC
 LIMIT 1
 FOR UPDATE SKIP LOCKED
)
UPDATE outbox o
SET lease_token = gen_random_uuid(),
    leased_until = statement_timestamp() + ($2 * interval '1 microsecond'),
    next_attempt_at = statement_timestamp() + ($2 * interval '1 microsecond'),
    attempt_count = CASE WHEN o.attempt_count < 9223372036854775807 THEN o.attempt_count + 1 ELSE o.attempt_count END
FROM candidate c
WHERE o.id = c.id AND o.app = $1 AND o.published_at IS NULL AND o.next_attempt_at <= statement_timestamp()
RETURNING o.id, o.event_type, o.app, o.conversation, o.seq, o.created_at, o.attempt_count, o.lease_token, c.lease_expired`

	var ev OutboxEvent
	err = tx.QueryRowContext(ctx, claim, app, micros).Scan(
		&ev.ID, &ev.EventType, &ev.App, &ev.Conversation, &ev.Sequence,
		&ev.CreatedAt, &ev.AttemptCount, &ev.LeaseToken, &ev.LeaseExpired,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return OutboxEvent{}, ErrNoOutboxEvent
	}
	if err != nil {
		return OutboxEvent{}, err
	}
	ev.CreatedAt = ev.CreatedAt.UTC()
	if err := tx.Commit(); err != nil {
		return OutboxEvent{}, err
	}
	return ev, nil
}

func (s Store) MarkOutboxPublished(ctx context.Context, app, eventID, leaseToken string) error {
	const publish = `UPDATE outbox
SET published_at = statement_timestamp(),
    leased_until = NULL,
    lease_token = NULL,
    next_attempt_at = NULL
WHERE id=$1 AND app=$2 AND published_at IS NULL AND lease_token=$3`
	return s.updateOutboxLease(ctx, publish, app, eventID, leaseToken)
}

func (s Store) ReleaseOutboxForRetry(ctx context.Context, app, eventID, leaseToken string, delay time.Duration) error {
	if delay < 0 || delay > maxOutboxDelay {
		return ErrInvalid
	}
	const release = `UPDATE outbox
SET leased_until = NULL,
    lease_token = NULL,
    next_attempt_at = statement_timestamp() + ($4 * interval '1 microsecond')
WHERE id=$1 AND app=$2 AND published_at IS NULL AND lease_token=$3`
	return s.updateOutboxLease(ctx, release, app, eventID, leaseToken, delay.Microseconds())
}

func (s Store) updateOutboxLease(ctx context.Context, statement, app, eventID, leaseToken string, extraArgs ...any) error {
	if s.DB == nil || !outboxAppPattern.MatchString(app) || !uuidPattern.MatchString(eventID) || !uuidPattern.MatchString(leaseToken) {
		return ErrInvalid
	}
	// The worker must explicitly commit after the UPDATE returns, so a process
	// exit during a blocked UPDATE leaves an uncommitted transaction.
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx, statement, append([]any{eventID, app, leaseToken}, extraArgs...)...)
	if err != nil {
		return err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrLeaseLost
	}
	return tx.Commit()
}

func (s Store) OutboxStats(ctx context.Context, app string) (OutboxStats, error) {
	if s.DB == nil || !outboxAppPattern.MatchString(app) {
		return OutboxStats{}, ErrInvalid
	}
	const query = `SELECT
 (SELECT COUNT(*) FROM outbox WHERE app=$1 AND published_at IS NULL),
 COALESCE(EXTRACT(EPOCH FROM GREATEST(interval '0 seconds', statement_timestamp() - (
  SELECT MIN(created_at) FROM outbox WHERE app=$1 AND published_at IS NULL
 ))), 0)::double precision,
 (SELECT COUNT(*) FROM outbox WHERE app=$1 AND published_at IS NULL AND lease_token IS NOT NULL AND leased_until > statement_timestamp())`

	var stats OutboxStats
	err := s.DB.QueryRowContext(ctx, query, app).Scan(&stats.Backlog, &stats.OldestUnpublishedAgeSeconds, &stats.ActiveLeases)
	if err != nil {
		return OutboxStats{}, err
	}
	if stats.OldestUnpublishedAgeSeconds < 0 {
		stats.OldestUnpublishedAgeSeconds = 0
	}
	return stats, nil
}
