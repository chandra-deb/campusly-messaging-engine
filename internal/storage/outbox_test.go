package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

const (
	outboxTestApp   = "Demo._-1"
	outboxTestID    = "01234567-89ab-cdef-0123-456789abcdef"
	outboxTestToken = "FEDCBA98-7654-3210-FEDC-BA9876543210"
)

func TestOutboxValidation(t *testing.T) {
	for _, app := range []string{"", "with space", "with/slash", "démo", "demo\n", strings.Repeat("a", 129)} {
		s := scriptedStore(t)
		if _, err := s.ClaimOutboxEvent(t.Context(), app, time.Second); !errors.Is(err, ErrInvalid) {
			t.Errorf("ClaimOutboxEvent with app %q: got %v, want ErrInvalid", app, err)
		}
		if err := s.MarkOutboxPublished(t.Context(), app, outboxTestID, outboxTestToken); !errors.Is(err, ErrInvalid) {
			t.Errorf("MarkOutboxPublished with app %q: got %v, want ErrInvalid", app, err)
		}
		if err := s.ReleaseOutboxForRetry(t.Context(), app, outboxTestID, outboxTestToken, 0); !errors.Is(err, ErrInvalid) {
			t.Errorf("ReleaseOutboxForRetry with app %q: got %v, want ErrInvalid", app, err)
		}
		if _, err := s.OutboxStats(t.Context(), app); !errors.Is(err, ErrInvalid) {
			t.Errorf("OutboxStats with app %q: got %v, want ErrInvalid", app, err)
		}
	}

	for _, id := range []string{"", "0123456789abcdef0123456789abcdef", "{" + outboxTestID + "}", "g" + outboxTestID[1:], outboxTestID + "\n"} {
		for _, pair := range [][2]string{{id, outboxTestToken}, {outboxTestID, id}} {
			s := scriptedStore(t)
			if err := s.MarkOutboxPublished(t.Context(), outboxTestApp, pair[0], pair[1]); !errors.Is(err, ErrInvalid) {
				t.Errorf("MarkOutboxPublished with UUIDs %q: got %v, want ErrInvalid", pair, err)
			}
			if err := s.ReleaseOutboxForRetry(t.Context(), outboxTestApp, pair[0], pair[1], 0); !errors.Is(err, ErrInvalid) {
				t.Errorf("ReleaseOutboxForRetry with UUIDs %q: got %v, want ErrInvalid", pair, err)
			}
		}
	}

	for _, duration := range []time.Duration{math.MinInt64, -time.Nanosecond, 0, time.Microsecond - 1, 24*time.Hour + 1, math.MaxInt64} {
		if _, err := scriptedStore(t).ClaimOutboxEvent(t.Context(), outboxTestApp, duration); !errors.Is(err, ErrInvalid) {
			t.Errorf("ClaimOutboxEvent with duration %v: got %v, want ErrInvalid", duration, err)
		}
	}
	for _, delay := range []time.Duration{math.MinInt64, -time.Nanosecond, 24*time.Hour + 1, math.MaxInt64} {
		err := scriptedStore(t).ReleaseOutboxForRetry(t.Context(), outboxTestApp, outboxTestID, outboxTestToken, delay)
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("ReleaseOutboxForRetry with delay %v: got %v, want ErrInvalid", delay, err)
		}
	}
}

func TestOutboxNilDB(t *testing.T) {
	s := Store{}
	if _, err := s.ClaimOutboxEvent(t.Context(), outboxTestApp, time.Second); !errors.Is(err, ErrInvalid) {
		t.Errorf("ClaimOutboxEvent: got %v, want ErrInvalid", err)
	}
	if err := s.MarkOutboxPublished(t.Context(), outboxTestApp, outboxTestID, outboxTestToken); !errors.Is(err, ErrInvalid) {
		t.Errorf("MarkOutboxPublished: got %v, want ErrInvalid", err)
	}
	if err := s.ReleaseOutboxForRetry(t.Context(), outboxTestApp, outboxTestID, outboxTestToken, 0); !errors.Is(err, ErrInvalid) {
		t.Errorf("ReleaseOutboxForRetry: got %v, want ErrInvalid", err)
	}
	if _, err := s.OutboxStats(t.Context(), outboxTestApp); !errors.Is(err, ErrInvalid) {
		t.Errorf("OutboxStats: got %v, want ErrInvalid", err)
	}
}

func TestClaimOutboxEvent(t *testing.T) {
	const statement = `WITH candidate AS MATERIALIZED (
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
	const conversation = "12345678-9abc-def0-1234-56789abcdef0"
	created := time.Date(2026, time.December, 4, 13, 42, 1, 123456000, time.FixedZone("UTC+8", 8*60*60))
	fresh := OutboxEvent{
		ID: outboxTestID, EventType: "message.created.v1", App: outboxTestApp, Conversation: conversation,
		Sequence: 12, CreatedAt: created.UTC(), AttemptCount: 1, LeaseToken: outboxTestToken,
	}
	takeover := fresh
	takeover.AttemptCount, takeover.LeaseExpired = 2, true
	freshQuery := queryStep(statement, []driver.Value{outboxTestApp, int64(1)}, fresh.ID, fresh.EventType,
		fresh.App, fresh.Conversation, fresh.Sequence, created, fresh.AttemptCount, fresh.LeaseToken, fresh.LeaseExpired)
	takeoverQuery := queryStep(statement, []driver.Value{outboxTestApp, int64(86_400_000_000)}, takeover.ID,
		takeover.EventType, takeover.App, takeover.Conversation, takeover.Sequence, created, takeover.AttemptCount,
		takeover.LeaseToken, takeover.LeaseExpired)
	empty := queryStep(statement, freshQuery.args)
	boom := errors.New("database failure")
	queryError := empty
	queryError.err = boom
	begin := sqlStep{op: "begin", isolation: sql.LevelReadCommitted}
	beginError := begin
	beginError.err = boom
	commit, rollback := sqlStep{op: "commit"}, sqlStep{op: "rollback"}

	for _, tc := range []struct {
		name     string
		duration time.Duration
		steps    []sqlStep
		want     OutboxEvent
		wantErr  error
	}{
		{"fresh", 1500 * time.Nanosecond, []sqlStep{begin, freshQuery, commit}, fresh, nil},
		{"expired lease", 24 * time.Hour, []sqlStep{begin, takeoverQuery, commit}, takeover, nil},
		{"empty", time.Microsecond, []sqlStep{begin, empty, rollback}, OutboxEvent{}, ErrNoOutboxEvent},
		{"begin error", time.Microsecond, []sqlStep{beginError}, OutboxEvent{}, boom},
		{"query error", time.Microsecond, []sqlStep{begin, queryError, rollback}, OutboxEvent{}, boom},
		{"commit error", time.Microsecond, []sqlStep{begin, freshQuery, {op: "commit", err: boom}}, OutboxEvent{}, boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := scriptedStore(t, tc.steps...).ClaimOutboxEvent(t.Context(), outboxTestApp, tc.duration)
			if !errors.Is(err, tc.wantErr) || got != tc.want {
				t.Fatalf("ClaimOutboxEvent = (%+v, %v), want (%+v, %v)", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestMarkOutboxPublished(t *testing.T) {
	update := sqlStep{op: "exec", statement: `UPDATE outbox
SET published_at = statement_timestamp(),
    leased_until = NULL,
    lease_token = NULL,
    next_attempt_at = NULL
WHERE id=$1 AND app=$2 AND published_at IS NULL AND lease_token=$3`,
		args: []driver.Value{outboxTestID, outboxTestApp, outboxTestToken}, affected: 1}
	testOutboxLeaseUpdate(t, update, func(ctx context.Context, s Store) error {
		return s.MarkOutboxPublished(ctx, outboxTestApp, outboxTestID, outboxTestToken)
	})
}

func TestReleaseOutboxForRetry(t *testing.T) {
	const statement = `UPDATE outbox
SET leased_until = NULL,
    lease_token = NULL,
    next_attempt_at = statement_timestamp() + ($4 * interval '1 microsecond')
WHERE id=$1 AND app=$2 AND published_at IS NULL AND lease_token=$3`
	update := sqlStep{op: "exec", statement: statement,
		args: []driver.Value{outboxTestID, outboxTestApp, outboxTestToken, int64(0)}, affected: 1}
	testOutboxLeaseUpdate(t, update, func(ctx context.Context, s Store) error {
		return s.ReleaseOutboxForRetry(ctx, outboxTestApp, outboxTestID, outboxTestToken, 0)
	})
	for _, tc := range []struct {
		name   string
		delay  time.Duration
		micros int64
	}{
		{"sub-microsecond delay", 500 * time.Nanosecond, 0},
		{"positive delay", 2*time.Second + 3456*time.Nanosecond, 2_000_003},
		{"maximum delay", 24 * time.Hour, 86_400_000_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			update := sqlStep{op: "exec", statement: statement,
				args: []driver.Value{outboxTestID, outboxTestApp, outboxTestToken, tc.micros}, affected: 1}
			s := scriptedStore(t, sqlStep{op: "begin", isolation: sql.LevelReadCommitted}, update, sqlStep{op: "commit"})
			if err := s.ReleaseOutboxForRetry(t.Context(), outboxTestApp, outboxTestID, outboxTestToken, tc.delay); err != nil {
				t.Fatalf("ReleaseOutboxForRetry: %v", err)
			}
		})
	}
}

func testOutboxLeaseUpdate(t *testing.T, update sqlStep, run func(context.Context, Store) error) {
	t.Helper()
	boom := errors.New("database failure")
	begin := sqlStep{op: "begin", isolation: sql.LevelReadCommitted}
	beginError := begin
	beginError.err = boom
	missing, execError := update, update
	missing.affected, execError.err = 0, boom
	commit, rollback := sqlStep{op: "commit"}, sqlStep{op: "rollback"}
	for _, tc := range []struct {
		name  string
		steps []sqlStep
		want  error
	}{
		{"commit success", []sqlStep{begin, update, commit}, nil},
		{"lease lost", []sqlStep{begin, missing, rollback}, ErrLeaseLost},
		{"begin error", []sqlStep{beginError}, boom},
		{"exec error", []sqlStep{begin, execError, rollback}, boom},
		{"commit error", []sqlStep{begin, update, {op: "commit", err: boom}}, boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := run(t.Context(), scriptedStore(t, tc.steps...)); !errors.Is(err, tc.want) {
				t.Fatalf("lease update error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestOutboxStats(t *testing.T) {
	const statement = `SELECT
 (SELECT COUNT(*) FROM outbox WHERE app=$1 AND published_at IS NULL),
 COALESCE(EXTRACT(EPOCH FROM GREATEST(interval '0 seconds', statement_timestamp() - (
  SELECT MIN(created_at) FROM outbox WHERE app=$1 AND published_at IS NULL
 ))), 0)::double precision,
 (SELECT COUNT(*) FROM outbox WHERE app=$1 AND published_at IS NULL AND lease_token IS NOT NULL AND leased_until > statement_timestamp())`
	boom := errors.New("database failure")
	for _, tc := range []struct {
		name    string
		app     string
		row     []driver.Value
		want    OutboxStats
		wantErr error
	}{
		{"empty", outboxTestApp, []driver.Value{int64(0), float64(0), int64(0)}, OutboxStats{}, nil},
		{"populated", strings.Repeat("a", 128), []driver.Value{int64(12), 3.25, int64(4)}, OutboxStats{12, 3.25, 4}, nil},
		{"negative age", outboxTestApp, []driver.Value{int64(2), -0.5, int64(1)}, OutboxStats{2, 0, 1}, nil},
		{"query error", outboxTestApp, nil, OutboxStats{}, boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := queryStep(statement, []driver.Value{tc.app}, tc.row...)
			query.nonTx, query.err = true, tc.wantErr
			got, err := scriptedStore(t, query).OutboxStats(t.Context(), tc.app)
			if !errors.Is(err, tc.wantErr) || got != tc.want {
				t.Fatalf("OutboxStats = (%+v, %v), want (%+v, %v)", got, err, tc.want, tc.wantErr)
			}
		})
	}
}
