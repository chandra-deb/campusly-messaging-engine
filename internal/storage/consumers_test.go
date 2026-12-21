package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"campusly.dev/messaging/internal/identity"
	"campusly.dev/messaging/migrations"
	_ "github.com/lib/pq"
)

const (
	testSubID   = "44444444-4444-4444-8444-444444444444"
	testEventID = "55555555-5555-4555-8555-555555555555"
	testEvent2  = "66666666-6666-4666-8666-666666666666"
	testToken1  = "77777777-7777-4777-8777-777777777777"
	testToken2  = "88888888-8888-4888-8888-888888888888"
)

var (
	agentActor  = identity.Principal{Kind: "agent", Subject: "assistant"}
	agentActor2 = identity.Principal{Kind: "agent", Subject: "assistant-2"}
	humanActor  = identity.Principal{Kind: "human", Subject: "alice"}
)

func intPtr(v int) *int { return &v }

func TestConsumerValidationAndNilDB(t *testing.T) {
	nilStore := Store{}
	validCreate := SubscriptionCreate{
		Name:       "ai-worker",
		EventTypes: []string{"message.created.v1"},
		StartMode:  "head",
	}
	if _, _, err := nilStore.CreateSubscription(t.Context(), "demo", agentActor, validCreate); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil DB CreateSubscription = %v, want ErrInvalid", err)
	}
	if _, err := nilStore.SequenceDurableEvents(t.Context(), "demo", 10); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil DB SequenceDurableEvents = %v, want ErrInvalid", err)
	}
	if _, err := nilStore.ConsumerStats(t.Context(), "demo"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil DB ConsumerStats = %v, want ErrInvalid", err)
	}
	if _, _, err := nilStore.SweepDurableEvents(t.Context(), "demo", time.Hour, 10); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil DB SweepDurableEvents = %v, want ErrInvalid", err)
	}
	if _, err := nilStore.SweepTerminalDeliveries(t.Context(), "demo", time.Hour, 10); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil DB SweepTerminalDeliveries = %v, want ErrInvalid", err)
	}

	s := scriptedStore(t)
	// Non-agent actors must be rejected on every member-scoped method.
	for _, actor := range []identity.Principal{humanActor, serviceActor, {}} {
		if _, _, err := s.CreateSubscription(t.Context(), "demo", actor, validCreate); !errors.Is(err, ErrInvalid) {
			t.Errorf("CreateSubscription(%+v) = %v, want ErrInvalid", actor, err)
		}
		if _, err := s.ListSubscriptions(t.Context(), "demo", actor); !errors.Is(err, ErrInvalid) {
			t.Errorf("ListSubscriptions(%+v) = %v, want ErrInvalid", actor, err)
		}
		if _, err := s.GetSubscription(t.Context(), "demo", testSubID, actor); !errors.Is(err, ErrInvalid) {
			t.Errorf("GetSubscription(%+v) = %v, want ErrInvalid", actor, err)
		}
		if err := s.DeleteSubscription(t.Context(), "demo", testSubID, actor); !errors.Is(err, ErrInvalid) {
			t.Errorf("DeleteSubscription(%+v) = %v, want ErrInvalid", actor, err)
		}
		if _, err := s.LeaseDeliveries(t.Context(), "demo", testSubID, actor, LeaseOptions{}); !errors.Is(err, ErrInvalid) {
			t.Errorf("LeaseDeliveries(%+v) = %v, want ErrInvalid", actor, err)
		}
		if _, err := s.AckDeliveries(t.Context(), "demo", testSubID, actor, []AckItem{{EventID: testEventID, LeaseToken: testToken1}}); !errors.Is(err, ErrInvalid) {
			t.Errorf("AckDeliveries(%+v) = %v, want ErrInvalid", actor, err)
		}
		if _, err := s.NackDelivery(t.Context(), "demo", testSubID, actor, NackInput{EventID: testEventID, LeaseToken: testToken1, Action: "retry"}); !errors.Is(err, ErrInvalid) {
			t.Errorf("NackDelivery(%+v) = %v, want ErrInvalid", actor, err)
		}
		if _, err := s.ExtendDelivery(t.Context(), "demo", testSubID, actor, ExtendInput{EventID: testEventID, LeaseToken: testToken1, VisibilityMs: 5000}); !errors.Is(err, ErrInvalid) {
			t.Errorf("ExtendDelivery(%+v) = %v, want ErrInvalid", actor, err)
		}
		if _, err := s.ListQuarantine(t.Context(), "demo", testSubID, actor, "", 10); !errors.Is(err, ErrInvalid) {
			t.Errorf("ListQuarantine(%+v) = %v, want ErrInvalid", actor, err)
		}
		if err := s.RequeueDelivery(t.Context(), "demo", testSubID, testEventID, actor); !errors.Is(err, ErrInvalid) {
			t.Errorf("RequeueDelivery(%+v) = %v, want ErrInvalid", actor, err)
		}
		if _, err := s.ResetSubscription(t.Context(), "demo", testSubID, actor, "head"); !errors.Is(err, ErrInvalid) {
			t.Errorf("ResetSubscription(%+v) = %v, want ErrInvalid", actor, err)
		}
	}

	// CreateSubscription normalization defaults & errors.
	if norm, err := (SubscriptionCreate{}).normalize(); err != nil {
		t.Fatalf("empty SubscriptionCreate normalize = %v, want defaults", err)
	} else if norm.name != "default" || norm.scopeKind != "member" || norm.startMode != "head" || len(norm.eventTypes) != 5 {
		t.Fatalf("empty SubscriptionCreate defaults = %+v", norm)
	}
	for _, tc := range []struct {
		name string
		in   SubscriptionCreate
	}{
		{"bad name chars", SubscriptionCreate{Name: "bad name", EventTypes: []string{"message.created.v1"}, StartMode: "head"}},
		{"app scope rejected in F8", SubscriptionCreate{Name: "svc", ScopeKind: "app", EventTypes: []string{"message.created.v1"}, StartMode: "head"}},
		{"unknown scope", SubscriptionCreate{Name: "svc", ScopeKind: "global", EventTypes: []string{"message.created.v1"}, StartMode: "head"}},
		{"explicit empty event types", SubscriptionCreate{Name: "sub", EventTypes: []string{}, StartMode: "head"}},
		{"unknown event type", SubscriptionCreate{Name: "sub", EventTypes: []string{"message.unknown.v1"}, StartMode: "head"}},
		{"duplicate event type", SubscriptionCreate{Name: "sub", EventTypes: []string{"message.created.v1", "message.created.v1"}, StartMode: "head"}},
		{"bad start mode", SubscriptionCreate{Name: "sub", EventTypes: []string{"message.created.v1"}, StartMode: "earliest"}},
		{"max attempts low", SubscriptionCreate{Name: "sub", EventTypes: []string{"message.created.v1"}, StartMode: "head", MaxAttempts: intPtr(0)}},
		{"max attempts high", SubscriptionCreate{Name: "sub", EventTypes: []string{"message.created.v1"}, StartMode: "head", MaxAttempts: intPtr(21)}},
		{"visibility low", SubscriptionCreate{Name: "sub", EventTypes: []string{"message.created.v1"}, StartMode: "head", DefaultVisibilityMs: intPtr(999)}},
		{"visibility high", SubscriptionCreate{Name: "sub", EventTypes: []string{"message.created.v1"}, StartMode: "head", DefaultVisibilityMs: intPtr(300001)}},
	} {
		t.Run("create/"+tc.name, func(t *testing.T) {
			if _, _, err := s.CreateSubscription(t.Context(), "demo", agentActor, tc.in); !errors.Is(err, ErrInvalid) {
				t.Fatalf("CreateSubscription = %v, want ErrInvalid", err)
			}
		})
	}

	// LeaseOptions validation.
	for _, opts := range []LeaseOptions{
		{MaxEvents: -1},
		{MaxEvents: 51},
		{VisibilityMs: 999},
		{VisibilityMs: 300001},
	} {
		if _, err := s.LeaseDeliveries(t.Context(), "demo", testSubID, agentActor, opts); !errors.Is(err, ErrInvalid) {
			t.Errorf("LeaseDeliveries(%+v) = %v, want ErrInvalid", opts, err)
		}
	}

	// AckDeliveries validation.
	tooMany := make([]AckItem, 101)
	for i := range tooMany {
		tooMany[i] = AckItem{EventID: fmt.Sprintf("00000000-0000-4000-8000-%012d", i+1), LeaseToken: testToken1}
	}
	for _, items := range [][]AckItem{
		nil,
		tooMany,
		{{EventID: "not-uuid", LeaseToken: testToken1}},
		{{EventID: testEventID, LeaseToken: "not-uuid"}},
		{{EventID: testEventID, LeaseToken: testToken1}, {EventID: strings.ToUpper(testEventID), LeaseToken: testToken2}},
	} {
		if _, err := s.AckDeliveries(t.Context(), "demo", testSubID, agentActor, items); !errors.Is(err, ErrInvalid) {
			t.Errorf("AckDeliveries len=%d = %v, want ErrInvalid", len(items), err)
		}
	}

	// NackDelivery validation.
	for _, in := range []NackInput{
		{EventID: "bad", LeaseToken: testToken1, Action: "retry"},
		{EventID: testEventID, LeaseToken: "bad", Action: "retry"},
		{EventID: testEventID, LeaseToken: testToken1, Action: "drop"},
		{EventID: testEventID, LeaseToken: testToken1, Action: "quarantine", RetryAfterMs: intPtr(1000)},
		{EventID: testEventID, LeaseToken: testToken1, Action: "retry", RetryAfterMs: intPtr(-1)},
		{EventID: testEventID, LeaseToken: testToken1, Action: "retry", RetryAfterMs: intPtr(300001)},
		{EventID: testEventID, LeaseToken: testToken1, Action: "retry", ErrorCode: "Bad Space"},
		{EventID: testEventID, LeaseToken: testToken1, Action: "retry", ErrorCode: strings.Repeat("a", 65)},
	} {
		if _, err := s.NackDelivery(t.Context(), "demo", testSubID, agentActor, in); !errors.Is(err, ErrInvalid) {
			t.Errorf("NackDelivery(%+v) = %v, want ErrInvalid", in, err)
		}
	}

	// ExtendDelivery validation (0 means use subscription default).
	for _, vis := range []int{-1, 999, 300001} {
		if _, err := s.ExtendDelivery(t.Context(), "demo", testSubID, agentActor, ExtendInput{EventID: testEventID, LeaseToken: testToken1, VisibilityMs: vis}); !errors.Is(err, ErrInvalid) {
			t.Errorf("ExtendDelivery(vis=%d) = %v, want ErrInvalid", vis, err)
		}
	}

	// Quarantine cursor validation.
	for _, raw := range []string{
		"+",
		cursorJSON(`{"v":2,"t":0,"seq":1}`),
		cursorJSON(`{"v":1,"t":0,"seq":0}`),
		cursorJSON(`{"v":1,"t":-1,"seq":1}`),
		cursorJSON(`{"v":1,"t":0,"seq":1,"extra":1}`),
		cursorJSON(`{"v":1,"t":0}`),
	} {
		if _, err := s.ListQuarantine(t.Context(), "demo", testSubID, agentActor, raw, 10); !errors.Is(err, ErrInvalid) {
			t.Errorf("ListQuarantine(cursor=%q) = %v, want ErrInvalid", raw, err)
		}
	}
	for _, limit := range []int{0, 101} {
		if _, err := s.ListQuarantine(t.Context(), "demo", testSubID, agentActor, "", limit); !errors.Is(err, ErrInvalid) {
			t.Errorf("ListQuarantine(limit=%d) = %v, want ErrInvalid", limit, err)
		}
	}

	// Sweep and reset validation.
	if _, err := s.ResetSubscription(t.Context(), "demo", testSubID, agentActor, "earliest"); !errors.Is(err, ErrInvalid) {
		t.Errorf("ResetSubscription bad startMode = %v, want ErrInvalid", err)
	}
	for _, d := range []time.Duration{0, -time.Second, time.Nanosecond} {
		if _, _, err := s.SweepDurableEvents(t.Context(), "demo", d, 10); !errors.Is(err, ErrInvalid) {
			t.Errorf("SweepDurableEvents(%v) = %v, want ErrInvalid", d, err)
		}
		if _, err := s.SweepTerminalDeliveries(t.Context(), "demo", d, 10); !errors.Is(err, ErrInvalid) {
			t.Errorf("SweepTerminalDeliveries(%v) = %v, want ErrInvalid", d, err)
		}
	}
}

func TestConsumerJSONTags(t *testing.T) {
	assertKeys := func(name string, v any, want []string) {
		t.Helper()
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal %s: %v", name, err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal %s: %v", name, err)
		}
		got := make([]string, 0, len(m))
		for k := range m {
			got = append(got, k)
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("%s JSON keys = %v, want %v", name, got, want)
		}
	}

	assertKeys("Subscription", Subscription{EventTypes: []string{"message.created.v1"}}, []string{
		"id", "name", "principal", "scope_kind", "event_types", "start_mode",
		"start_seq", "created_head_seq", "scan_seq", "ack_seq",
		"trim_seq", "last_event_seq", "cursor_expired", "lag_events",
		"pending_count", "active_leases", "quarantined_count",
		"max_attempts", "default_visibility_ms", "created_at", "updated_at",
	})
	assertKeys("LeasedDelivery", LeasedDelivery{EventID: testEventID}, []string{
		"event_id", "event_seq", "event_type", "conversation_id", "conversation_kind",
		"seq", "created_at", "attempt_count", "lease_token", "leased_until",
	})
	assertKeys("LeaseResult", LeaseResult{
		Deliveries:           []LeasedDelivery{},
		ReclaimedRetry:       3,
		ReclaimedQuarantined: 1,
		RevokedCount:         2,
		DeletedCount:         4,
	}, []string{"deliveries", "scan_seq", "ack_seq", "last_event_seq", "has_more"})
	assertKeys("AckItemResult", AckItemResult{EventID: testEventID, Status: "acked"}, []string{"event_id", "status"})
	assertKeys("AckResult", AckResult{Results: []AckItemResult{}}, []string{"results", "ack_seq"})
	assertKeys("NackResult", NackResult{EventID: testEventID, State: "quarantined"}, []string{"event_id", "state", "ack_seq"})
	assertKeys("ExtendResult", ExtendResult{EventID: testEventID, LeasedUntil: canonicalNow}, []string{"event_id", "leased_until"})
	assertKeys("QuarantinedDelivery", QuarantinedDelivery{EventID: testEventID}, []string{
		"event_id", "event_seq", "event_type", "conversation_id", "conversation_kind",
		"seq", "attempt_count", "requeue_count", "event_created_at", "quarantined_at",
	})
	assertKeys("QuarantinePage", QuarantinePage{Items: []QuarantinedDelivery{}}, []string{"items"})
	assertKeys("ConsumerStats", ConsumerStats{}, []string{
		"subscriptions", "unsequenced_events", "lag_events", "oldest_pending_age_seconds",
		"active_leases", "quarantined_events", "expired_subscriptions",
	})
	assertKeys("SweepResult", SweepResult{}, []string{"events_deleted", "trim_seq", "deliveries_deleted"})
}

func TestRetryBackoffBoundsAndDeterminism(t *testing.T) {
	sMin := Store{RetryBackoffBase: 500 * time.Millisecond, RetryBackoffMax: 4 * time.Second, RandFloat64: func() float64 { return 0 }}
	sMax := Store{RetryBackoffBase: 500 * time.Millisecond, RetryBackoffMax: 4 * time.Second, RandFloat64: func() float64 { return 1 }}
	if got := sMin.retryBackoff(1); got != 250*time.Millisecond {
		t.Fatalf("attempt 1 min backoff = %v, want 250ms", got)
	}
	if got := sMax.retryBackoff(1); got != 500*time.Millisecond {
		t.Fatalf("attempt 1 max backoff = %v, want 500ms", got)
	}
	if got := sMin.retryBackoff(2); got != 500*time.Millisecond {
		t.Fatalf("attempt 2 min backoff = %v, want 500ms", got)
	}
	if got := sMax.retryBackoff(1000); got != 4*time.Second {
		t.Fatalf("attempt 1000 max backoff = %v, want 4s (no overflow)", got)
	}
	sClamp := Store{RetryBackoffBase: time.Second, RetryBackoffMax: time.Second, RandFloat64: func() float64 { return 99 }}
	if got := sClamp.retryBackoff(1); got != time.Second {
		t.Fatalf("clamped backoff = %v, want 1s", got)
	}
}

func TestSequenceDurableEventsScripted(t *testing.T) {
	exists := func(v bool) sqlStep {
		st := queryStep("SELECT EXISTS (SELECT 1 FROM durable_events WHERE app=$1 AND event_seq IS NULL)", []driver.Value{"demo"}, v)
		st.nonTx = true
		return st
	}
	insertStream := sqlStep{op: "exec", statement: "INSERT INTO app_event_streams (app) VALUES ($1) ON CONFLICT (app) DO NOTHING", args: []driver.Value{"demo"}}
	lockStream := queryStep("SELECT last_event_seq, trim_seq FROM app_event_streams WHERE app=$1 FOR UPDATE", []driver.Value{"demo"}, int64(10), int64(2))
	assign := sqlStep{
		op: "exec",
		statement: `WITH batch AS (
  SELECT insert_order, ROW_NUMBER() OVER (ORDER BY insert_order ASC) AS rn
  FROM durable_events
  WHERE app=$1 AND event_seq IS NULL
  ORDER BY insert_order ASC
  LIMIT $2
)
UPDATE durable_events d
SET event_seq = $3 + b.rn
FROM batch b
WHERE d.insert_order = b.insert_order`,
		args:     []driver.Value{"demo", int64(2), int64(10)},
		affected: 1,
	}
	updateStream := sqlStep{
		op:        "exec",
		statement: "UPDATE app_event_streams SET last_event_seq=$2, updated_at=statement_timestamp() WHERE app=$1",
		args:      []driver.Value{"demo", int64(11)},
		affected:  1,
	}

	t.Run("no unsequenced rows", func(t *testing.T) {
		got, err := scriptedStore(t, exists(false)).SequenceDurableEvents(t.Context(), "demo", 2)
		if err != nil || got != 0 {
			t.Fatalf("SequenceDurableEvents = (%d, %v), want (0, nil)", got, err)
		}
	})
	t.Run("separate read committed statements", func(t *testing.T) {
		got, err := scriptedStore(t, exists(true), beginStep, insertStream, lockStream, assign, updateStream, commitStep).SequenceDurableEvents(t.Context(), "demo", 2)
		if err != nil || got != 1 {
			t.Fatalf("SequenceDurableEvents = (%d, %v), want (1, nil)", got, err)
		}
	})
}

func TestConsumerStatsScripted(t *testing.T) {
	const statement = `SELECT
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
	q := queryStep(statement, []driver.Value{"demo"}, int64(2), int64(3), int64(15), -0.25, int64(4), int64(1), int64(1))
	q.nonTx = true
	got, err := scriptedStore(t, q).ConsumerStats(t.Context(), "demo")
	want := ConsumerStats{
		Subscriptions: 2, UnsequencedEvents: 3, LagEvents: 15,
		OldestPendingAgeSeconds: 0, ActiveLeases: 4, QuarantinedEvents: 1, ExpiredSubscriptions: 1,
	}
	if err != nil || got != want {
		t.Fatalf("ConsumerStats = (%+v, %v), want %+v", got, err, want)
	}
}

func TestAckNackExtendRequeueScripted(t *testing.T) {
	lockSub := queryStep(`SELECT id, principal, event_types, start_mode, start_seq, created_head_seq, scan_seq, ack_seq, max_attempts, default_visibility_ms
 FROM consumer_subscriptions
 WHERE app=$1 AND id=$2 AND principal=$3 AND scope_kind='member'
 FOR UPDATE`, []driver.Value{"demo", testSubID, agentActor.ID()},
		testSubID, agentActor.ID(), `{"message.created.v1"}`, "head", int64(0), int64(0), int64(10), int64(0), int64(2), int64(30000))
	advanceCandidate := func(v int64) sqlStep {
		return queryStep(`SELECT COALESCE(
  (SELECT MIN(event_seq) - 1 FROM consumer_deliveries
   WHERE subscription_id=$1 AND state IN ('pending', 'leased') AND NOT requeued_from_terminal),
  $2
)`, []driver.Value{testSubID, int64(10)}, v)
	}
	advanceUpdate := func(v int64) sqlStep {
		return queryStep(`UPDATE consumer_subscriptions
 SET ack_seq = GREATEST(ack_seq, $2), updated_at = statement_timestamp()
 WHERE id=$1
 RETURNING ack_seq`, []driver.Value{testSubID, v}, v)
	}

	t.Run("ack returns acked, already_acked, and lease_lost", func(t *testing.T) {
		thirdEvent := "99999999-9999-4999-8999-999999999999"
		read := sqlStep{
			op: "query",
			statement: `SELECT event_seq, event_id, state, lease_token, acked_lease_token
 FROM consumer_deliveries
 WHERE subscription_id=$1 AND event_id = ANY($2::uuid[])
 ORDER BY event_seq ASC`,
			args: []driver.Value{testSubID, fmt.Sprintf(`{"%s","%s","%s"}`, testEvent2, testEventID, thirdEvent)},
			rows: [][]driver.Value{
				{int64(1), testEventID, "leased", testToken1, nil},
				{int64(2), testEvent2, "acked", nil, testToken2},
			},
		}
		ackExec := sqlStep{
			op: "exec",
			statement: `UPDATE consumer_deliveries
 SET state='acked',
     acked_lease_token=$3::uuid,
     lease_token=NULL,
     leased_until=NULL,
     next_attempt_at=NULL,
     terminal_at=statement_timestamp(),
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_seq=$2 AND state='leased' AND lease_token=$3::uuid`,
			args:     []driver.Value{testSubID, int64(1), testToken1},
			affected: 1,
		}
		s := scriptedStore(t, beginStep, lockSub, read, ackExec, advanceCandidate(10), advanceUpdate(10), commitStep)
		got, err := s.AckDeliveries(t.Context(), "demo", testSubID, agentActor, []AckItem{
			{EventID: testEvent2, LeaseToken: testToken2},
			{EventID: testEventID, LeaseToken: testToken1},
			{EventID: thirdEvent, LeaseToken: testToken1},
		})
		want := AckResult{
			Results: []AckItemResult{
				{EventID: testEvent2, Status: "already_acked"},
				{EventID: testEventID, Status: "acked"},
				{EventID: thirdEvent, Status: "lease_lost"},
			},
			AckSeq: 10,
		}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("AckDeliveries = (%+v, %v), want %+v", got, err, want)
		}
	})

	t.Run("nack auto-quarantines at max_attempts", func(t *testing.T) {
		sel := queryStep(`SELECT event_seq, attempt_count
 FROM consumer_deliveries
 WHERE subscription_id=$1 AND event_id=$2::uuid AND state='leased' AND lease_token=$3::uuid`,
			[]driver.Value{testSubID, testEventID, testToken1}, int64(5), int64(2))
		upd := sqlStep{
			op: "exec",
			statement: `UPDATE consumer_deliveries
 SET state='quarantined',
     next_attempt_at=NULL,
     lease_token=NULL,
     leased_until=NULL,
     terminal_at=statement_timestamp(),
     last_error_code=$4,
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_seq=$2 AND state='leased' AND lease_token=$3::uuid`,
			args:     []driver.Value{testSubID, int64(5), testToken1, "upstream_error"},
			affected: 1,
		}
		s := scriptedStore(t, beginStep, lockSub, sel, upd, advanceCandidate(10), advanceUpdate(10), commitStep)
		got, err := s.NackDelivery(t.Context(), "demo", testSubID, agentActor, NackInput{
			EventID: testEventID, LeaseToken: testToken1, Action: "retry", ErrorCode: "upstream_error",
		})
		want := NackResult{EventID: testEventID, State: "quarantined", AckSeq: 10}
		if err != nil || got != want {
			t.Fatalf("NackDelivery = (%+v, %v), want %+v", got, err, want)
		}
	})

	t.Run("extend returns leased_until", func(t *testing.T) {
		upd := queryStep(`UPDATE consumer_deliveries
 SET leased_until=GREATEST(leased_until, statement_timestamp() + ($4 * interval '1 microsecond')),
     updated_at=statement_timestamp()
 WHERE subscription_id=$1 AND event_id=$2::uuid AND state='leased' AND lease_token=$3::uuid
 RETURNING leased_until`, []driver.Value{testSubID, testEventID, testToken1, int64(5_000_000)}, testNow)
		s := scriptedStore(t, beginStep, lockSub, upd, commitStep)
		got, err := s.ExtendDelivery(t.Context(), "demo", testSubID, agentActor, ExtendInput{
			EventID: testEventID, LeaseToken: testToken1, VisibilityMs: 5000,
		})
		if err != nil || got != (ExtendResult{EventID: testEventID, LeasedUntil: canonicalNow}) {
			t.Fatalf("ExtendDelivery = (%+v, %v)", got, err)
		}
	})

	t.Run("requeue rejects non-quarantined row", func(t *testing.T) {
		sel := queryStep("SELECT event_seq, state FROM consumer_deliveries WHERE subscription_id=$1 AND event_id=$2::uuid",
			[]driver.Value{testSubID, testEventID}, int64(5), "acked")
		s := scriptedStore(t, beginStep, lockSub, sel, rollbackStep)
		if err := s.RequeueDelivery(t.Context(), "demo", testSubID, testEventID, agentActor); !errors.Is(err, ErrNotQuarantined) {
			t.Fatalf("RequeueDelivery = %v, want ErrNotQuarantined", err)
		}
	})
}

// ---------------------------------------------------------------------------
// Real-PostgreSQL deterministic barrier tests
// ---------------------------------------------------------------------------

func openConsumerTestPG(t *testing.T) (*sql.DB, string) {
	t.Helper()
	dsn := os.Getenv("MESSAGING_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MESSAGING_TEST_DATABASE_URL not set")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	db.SetMaxOpenConns(16)
	t.Cleanup(func() { _ = db.Close() })
	if err := db.PingContext(t.Context()); err != nil {
		t.Fatalf("ping postgres: %v", err)
	}
	if err := migrations.Apply(t.Context(), db); err != nil {
		t.Fatalf("migrations.Apply: %v", err)
	}
	var rnd [6]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	app := "f8test-" + hex.EncodeToString(rnd[:])
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = db.ExecContext(ctx, "DELETE FROM consumer_subscriptions WHERE app=$1", app)
		_, _ = db.ExecContext(ctx, "DELETE FROM durable_events WHERE app=$1", app)
		_, _ = db.ExecContext(ctx, "DELETE FROM app_event_streams WHERE app=$1", app)
		_, _ = db.ExecContext(ctx, "DELETE FROM outbox WHERE app=$1", app)
		_, _ = db.ExecContext(ctx, "DELETE FROM messages WHERE app=$1", app)
		_, _ = db.ExecContext(ctx, "DELETE FROM invitations WHERE app=$1", app)
		_, _ = db.ExecContext(ctx, "DELETE FROM members WHERE app=$1", app)
		_, _ = db.ExecContext(ctx, "DELETE FROM retired_provision_keys WHERE app=$1", app)
		_, _ = db.ExecContext(ctx, "DELETE FROM conversations WHERE app=$1", app)
	})
	return db, app
}

func testPGStore(db *sql.DB) Store {
	return Store{
		DB:               db,
		RetryBackoffBase: 500 * time.Millisecond,
		RetryBackoffMax:  2 * time.Second,
		RandFloat64:      func() float64 { return 0 },
	}
}

func createGroupForTest(t *testing.T, s Store, app string, members ...SeedMember) string {
	t.Helper()
	id, err := s.Create(t.Context(), app, serviceActor.ID(), Conversation{
		Kind: "group", Visibility: "public", Admission: "open", Members: members,
	})
	if err != nil {
		t.Fatalf("Create group: %v", err)
	}
	return id
}

func TestPGScenario1_OutOfOrderCommitSequencerAndColdAppRace(t *testing.T) {
	db, app := openConsumerTestPG(t)
	s := testPGStore(db)
	ctx := t.Context()

	roomA := createGroupForTest(t, s, app,
		SeedMember{Kind: "human", Subject: "alice", Role: "manager"},
		SeedMember{Kind: "agent", Subject: "assistant"},
	)
	roomB := createGroupForTest(t, s, app,
		SeedMember{Kind: "human", Subject: "alice", Role: "manager"},
		SeedMember{Kind: "agent", Subject: "assistant"},
	)
	// Drain initial member.added.v1 events and remove app_event_streams row to test cold-app race.
	if _, err := db.ExecContext(ctx, "DELETE FROM durable_events WHERE app=$1", app); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "DELETE FROM app_event_streams WHERE app=$1", app); err != nil {
		t.Fatal(err)
	}

	// Verify Send idempotent replay, Join idempotent replay, AddMember replay,
	// RemoveMember on absent target, and ErrLastManager emit no duplicate events.
	msgA1, err := s.Send(ctx, app, roomA, "human:alice", Send{ClientKey: "k1", Text: "first"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, app, roomA, "human:alice", Send{ClientKey: "k1", Text: "first"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Join(ctx, app, roomA, "human:alice"); err != nil {
		t.Fatal(err)
	}
	if err := s.AddMember(ctx, app, roomA, SeedMember{Kind: "human", Subject: "alice"}); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveMember(ctx, app, roomA, identity.Principal{Kind: "human", Subject: "nobody"}); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveMember(ctx, app, roomA, humanActor); !errors.Is(err, ErrLastManager) {
		t.Fatalf("RemoveMember last manager = %v, want ErrLastManager", err)
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM durable_events WHERE app=$1", app).Scan(&count); err != nil || count != 1 {
		t.Fatalf("durable_events count after idempotent/failed ops = %d, err=%v, want 1", count, err)
	}
	// Verify outbox.id == durable_events.event_id.
	var outboxID, durableID string
	if err := db.QueryRowContext(ctx, "SELECT id FROM outbox WHERE app=$1 AND conversation=$2 AND seq=$3 AND event_type='message.created.v1'", app, roomA, msgA1.Sequence).Scan(&outboxID); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, "SELECT event_id FROM durable_events WHERE app=$1 AND conversation=$2 AND seq=$3 AND event_type='message.created.v1'", app, roomA, msgA1.Sequence).Scan(&durableID); err != nil {
		t.Fatal(err)
	}
	if outboxID != durableID {
		t.Fatalf("event_id mismatch: outbox=%s durable=%s", outboxID, durableID)
	}

	// Out-of-order commit: TxA inserts into roomA (smaller insert_order) and holds open.
	txA, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer txA.Rollback()
	if _, err := txA.ExecContext(ctx, `INSERT INTO durable_events(app,event_type,conversation,conversation_kind,seq,message_id,sender,created_at)
 VALUES ($1,'message.created.v1',$2,'group',99,gen_random_uuid(),'human:alice',statement_timestamp())`, app, roomA); err != nil {
		t.Fatal(err)
	}

	// TxB commits roomB message (larger insert_order).
	msgB1, err := s.Send(ctx, app, roomB, "human:alice", Send{ClientKey: "b1", Text: "committed-first"})
	if err != nil {
		t.Fatal(err)
	}

	// Two concurrent sequencers race on cold app (no app_event_streams row yet).
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, 2)
	counts := make([]int64, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			counts[idx], errs[idx] = s.SequenceDurableEvents(ctx, app, 500)
		}(i)
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("sequencer %d failed: %v", i, err)
		}
	}
	if counts[0]+counts[1] != 2 {
		t.Fatalf("total sequenced before txA commit = %d (%v), want 2", counts[0]+counts[1], counts)
	}

	// Commit TxA (smaller insert_order, still event_seq IS NULL) and sequence again.
	if err := txA.Commit(); err != nil {
		t.Fatal(err)
	}
	assigned, err := s.SequenceDurableEvents(ctx, app, 500)
	if err != nil || assigned != 1 {
		t.Fatalf("late SequenceDurableEvents = (%d, %v), want (1, nil)", assigned, err)
	}

	// Verify strictly contiguous event_seq 1, 2, 3 with roomA's late-committing row at 3.
	var seqs []int64
	rows, err := db.QueryContext(ctx, "SELECT event_seq, conversation, seq FROM durable_events WHERE app=$1 ORDER BY event_seq ASC", app)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type row struct {
		eventSeq int64
		conv     string
		seq      int64
	}
	var gotRows []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.eventSeq, &r.conv, &r.seq); err != nil {
			t.Fatal(err)
		}
		seqs = append(seqs, r.eventSeq)
		gotRows = append(gotRows, r)
	}
	if !slices.Equal(seqs, []int64{1, 2, 3}) {
		t.Fatalf("event_seqs = %v, want [1 2 3]", seqs)
	}
	if gotRows[1].conv != roomB || gotRows[1].seq != msgB1.Sequence {
		t.Fatalf("row[1] = %+v, want roomB seq %d", gotRows[1], msgB1.Sequence)
	}
	if gotRows[2].conv != roomA || gotRows[2].seq != 99 {
		t.Fatalf("row[2] = %+v, want late-committing roomA seq 99", gotRows[2])
	}
}

func TestPGScenario2_SparseRoomNoisyNeighborFIFOAndRequeue(t *testing.T) {
	db, app := openConsumerTestPG(t)
	s := testPGStore(db)
	ctx := t.Context()

	room1 := createGroupForTest(t, s, app,
		SeedMember{Kind: "human", Subject: "alice", Role: "manager"},
		SeedMember{Kind: "agent", Subject: "assistant"},
	)
	room2 := createGroupForTest(t, s, app,
		SeedMember{Kind: "human", Subject: "alice", Role: "manager"},
		SeedMember{Kind: "agent", Subject: "assistant"},
	)
	noisyRoom := createGroupForTest(t, s, app,
		SeedMember{Kind: "human", Subject: "alice", Role: "manager"},
	)

	sub, created, err := s.CreateSubscription(ctx, app, agentActor, SubscriptionCreate{
		Name:        "sparse-sub",
		EventTypes:  []string{"message.created.v1", "message.redacted.v1"},
		StartMode:   "head",
		MaxAttempts: intPtr(2),
	})
	if err != nil || !created {
		t.Fatalf("CreateSubscription = (%+v, %v, %v)", sub, created, err)
	}
	// Idempotent replay with reordered event_types returns created=false.
	subReplay, created, err := s.CreateSubscription(ctx, app, agentActor, SubscriptionCreate{
		Name:        "sparse-sub",
		EventTypes:  []string{"message.redacted.v1", "message.created.v1"},
		StartMode:   "head",
		MaxAttempts: intPtr(2),
	})
	if err != nil || created || subReplay.ID != sub.ID {
		t.Fatalf("idempotent CreateSubscription = (%+v, %v, %v)", subReplay, created, err)
	}
	// Config mismatch returns ErrConflict.
	if _, _, err := s.CreateSubscription(ctx, app, agentActor, SubscriptionCreate{
		Name:        "different-name",
		EventTypes:  []string{"message.created.v1", "message.redacted.v1"},
		StartMode:   "head",
		MaxAttempts: intPtr(2),
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("mismatched CreateSubscription = %v, want ErrConflict", err)
	}

	m1, err := s.Send(ctx, app, room1, "human:alice", Send{ClientKey: "m1", Text: "r1-1"})
	if err != nil {
		t.Fatal(err)
	}
	m2, err := s.Send(ctx, app, room1, "human:alice", Send{ClientKey: "m2", Text: "r1-2"})
	if err != nil {
		t.Fatal(err)
	}
	// Insert 5001 noisy-neighbor events for a room agent:assistant is NOT in.
	if _, err := db.ExecContext(ctx, `INSERT INTO durable_events(app,event_type,conversation,conversation_kind,seq,message_id,sender,created_at)
 SELECT $1,'message.created.v1',$2,'group',g,gen_random_uuid(),'human:alice',statement_timestamp()
 FROM generate_series(1, 5001) g`, app, noisyRoom); err != nil {
		t.Fatal(err)
	}
	m3, err := s.Send(ctx, app, room2, "human:alice", Send{ClientKey: "m3", Text: "r2-1"})
	if err != nil {
		t.Fatal(err)
	}
	// Sequence everything in bounded batches (5000 cap per call -> call twice).
	if _, err := s.SequenceDurableEvents(ctx, app, 500); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SequenceDurableEvents(ctx, app, 500); err != nil {
		t.Fatal(err)
	}

	// Lease: scan_seq jumps directly across 5001 noisy events to last_event_seq.
	res, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
	if err != nil {
		t.Fatal(err)
	}
	if res.ScanSeq != res.LastEventSeq || res.HasMore {
		t.Fatalf("expected sparse jump to last_event_seq: scan=%d last=%d has_more=%v", res.ScanSeq, res.LastEventSeq, res.HasMore)
	}
	if len(res.Deliveries) != 2 {
		t.Fatalf("got %d deliveries, want 2 (one per room)", len(res.Deliveries))
	}
	if res.Deliveries[0].Sequence != m1.Sequence || res.Deliveries[1].Sequence != m3.Sequence {
		t.Fatalf("unexpected leased seqs: %+v", res.Deliveries)
	}

	// Nack m1 with retry backoff -> must block m2 in room1 while room2 proceeds.
	d1, d3 := res.Deliveries[0], res.Deliveries[1]
	nackRes, err := s.NackDelivery(ctx, app, sub.ID, agentActor, NackInput{
		EventID: d1.EventID, LeaseToken: d1.LeaseToken, Action: "retry", RetryAfterMs: intPtr(60000), ErrorCode: "temp_err",
	})
	if err != nil || nackRes.State != "pending" {
		t.Fatalf("Nack retry = (%+v, %v)", nackRes, err)
	}
	// Extend d3 and verify leased_until moves forward.
	extRes, err := s.ExtendDelivery(ctx, app, sub.ID, agentActor, ExtendInput{
		EventID: d3.EventID, LeaseToken: d3.LeaseToken, VisibilityMs: 120000,
	})
	if err != nil || extRes.LeasedUntil <= d3.LeasedUntil {
		t.Fatalf("ExtendDelivery = (%+v, %v), prev=%s", extRes, err, d3.LeasedUntil)
	}
	// Ack d3.
	if _, err := s.AckDeliveries(ctx, app, sub.ID, agentActor, []AckItem{{EventID: d3.EventID, LeaseToken: d3.LeaseToken}}); err != nil {
		t.Fatal(err)
	}
	// While m1 is backed off, leasing must return 0 deliveries (m2 is blocked by m1).
	blocked, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
	if err != nil || len(blocked.Deliveries) != 0 {
		t.Fatalf("expected m2 blocked by backed-off m1, got %d deliveries, err=%v", len(blocked.Deliveries), err)
	}

	// Force m1 retry due; lease (attempt_count becomes 2 == max_attempts); expire lease via SQL -> auto-quarantine!
	if _, err := db.ExecContext(ctx, "UPDATE consumer_deliveries SET next_attempt_at = now() - interval '1 second' WHERE subscription_id=$1 AND event_id=$2", sub.ID, d1.EventID); err != nil {
		t.Fatal(err)
	}
	reRes, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
	if err != nil || len(reRes.Deliveries) != 1 || reRes.Deliveries[0].EventID != d1.EventID || reRes.Deliveries[0].AttemptCount != 2 {
		t.Fatalf("re-lease m1 = (%+v, %v)", reRes, err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE consumer_deliveries SET leased_until = now() - interval '1 second' WHERE subscription_id=$1 AND event_id=$2", sub.ID, d1.EventID); err != nil {
		t.Fatal(err)
	}
	// Next lease reclaims m1 into quarantine and unlocks m2!
	qRes, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
	if err != nil {
		t.Fatal(err)
	}
	if qRes.ReclaimedQuarantined != 1 || len(qRes.Deliveries) != 1 || qRes.Deliveries[0].Sequence != m2.Sequence {
		t.Fatalf("expected m1 quarantined and m2 leased, got %+v", qRes)
	}
	d2 := qRes.Deliveries[0]

	// Quarantine page shows m1 with last_error_code='lease_timeout_exhausted'.
	qp, err := s.ListQuarantine(ctx, app, sub.ID, agentActor, "", 10)
	if err != nil || len(qp.Items) != 1 || qp.Items[0].EventID != d1.EventID || qp.Items[0].LastErrorCode != "lease_timeout_exhausted" {
		t.Fatalf("ListQuarantine = (%+v, %v)", qp, err)
	}

	// Requeue m1 while m2 is actively leased: must NOT rewind ack_seq and must NOT allow leasing m1 while m2 is active.
	subBeforeRequeue, err := s.GetSubscription(ctx, app, sub.ID, agentActor)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RequeueDelivery(ctx, app, sub.ID, d1.EventID, agentActor); err != nil {
		t.Fatal(err)
	}
	subAfterRequeue, err := s.GetSubscription(ctx, app, sub.ID, agentActor)
	if err != nil {
		t.Fatal(err)
	}
	if subAfterRequeue.AckSeq < subBeforeRequeue.AckSeq {
		t.Fatalf("ack_seq rewound on requeue: before=%d after=%d", subBeforeRequeue.AckSeq, subAfterRequeue.AckSeq)
	}
	whileActive, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
	if err != nil || len(whileActive.Deliveries) != 0 {
		t.Fatalf("requeued m1 must wait behind active lease m2, got %+v, err=%v", whileActive, err)
	}
	// Ack m2, then m1 leases with attempt_count=1.
	if _, err := s.AckDeliveries(ctx, app, sub.ID, agentActor, []AckItem{{EventID: d2.EventID, LeaseToken: d2.LeaseToken}}); err != nil {
		t.Fatal(err)
	}
	requeuedLease, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
	if err != nil || len(requeuedLease.Deliveries) != 1 || requeuedLease.Deliveries[0].EventID != d1.EventID || requeuedLease.Deliveries[0].AttemptCount != 1 {
		t.Fatalf("expected requeued m1 leased with attempt_count=1, got %+v, err=%v", requeuedLease, err)
	}
}

func TestPGScenario3_EPQSafeConcurrentAcks(t *testing.T) {
	db, app := openConsumerTestPG(t)
	s := testPGStore(db)
	ctx := t.Context()

	r1 := createGroupForTest(t, s, app,
		SeedMember{Kind: "human", Subject: "alice", Role: "manager"},
		SeedMember{Kind: "agent", Subject: "assistant"},
	)
	r2 := createGroupForTest(t, s, app,
		SeedMember{Kind: "human", Subject: "alice", Role: "manager"},
		SeedMember{Kind: "agent", Subject: "assistant"},
	)
	sub, _, err := s.CreateSubscription(ctx, app, agentActor, SubscriptionCreate{
		Name: "ack-sub", EventTypes: []string{"message.created.v1"}, StartMode: "head",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, app, r1, "human:alice", Send{ClientKey: "a1", Text: "one"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, app, r2, "human:alice", Send{ClientKey: "a2", Text: "two"}); err != nil {
		t.Fatal(err)
	}
	res, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
	if err != nil || len(res.Deliveries) != 2 {
		t.Fatalf("LeaseDeliveries = (%+v, %v)", res, err)
	}

	// Concurrent acks synchronized with a start barrier.
	start := make(chan struct{})
	var wg sync.WaitGroup
	ackResults := make([]AckResult, 2)
	ackErrs := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			d := res.Deliveries[idx]
			ackResults[idx], ackErrs[idx] = s.AckDeliveries(ctx, app, sub.ID, agentActor, []AckItem{
				{EventID: d.EventID, LeaseToken: d.LeaseToken},
			})
		}(i)
	}
	close(start)
	wg.Wait()
	for i := 0; i < 2; i++ {
		if ackErrs[i] != nil || len(ackResults[i].Results) != 1 || ackResults[i].Results[0].Status != "acked" {
			t.Fatalf("ack[%d] = (%+v, %v)", i, ackResults[i], ackErrs[i])
		}
	}
	finalSub, err := s.GetSubscription(ctx, app, sub.ID, agentActor)
	if err != nil {
		t.Fatal(err)
	}
	if finalSub.AckSeq != finalSub.ScanSeq {
		t.Fatalf("EPQ ack_seq mismatch: ack_seq=%d scan_seq=%d", finalSub.AckSeq, finalSub.ScanSeq)
	}

	// Retry with same token -> already_acked; wrong token -> lease_lost.
	retryRes, err := s.AckDeliveries(ctx, app, sub.ID, agentActor, []AckItem{
		{EventID: res.Deliveries[0].EventID, LeaseToken: res.Deliveries[0].LeaseToken},
		{EventID: res.Deliveries[1].EventID, LeaseToken: testToken1},
	})
	if err != nil || retryRes.Results[0].Status != "already_acked" || retryRes.Results[1].Status != "lease_lost" {
		t.Fatalf("retry ack = (%+v, %v)", retryRes, err)
	}
}

func TestPGScenario4_SweepPrefixCursorExpiredResetAndTerminalSweep(t *testing.T) {
	db, app := openConsumerTestPG(t)
	s := testPGStore(db)
	ctx := t.Context()

	room := createGroupForTest(t, s, app,
		SeedMember{Kind: "human", Subject: "alice", Role: "manager"},
		SeedMember{Kind: "agent", Subject: "assistant"},
	)
	// Clear setup events so event_seq starts at 1 cleanly.
	if _, err := db.ExecContext(ctx, "DELETE FROM durable_events WHERE app=$1", app); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE app_event_streams SET last_event_seq=0, trim_seq=0 WHERE app=$1", app); err != nil {
		t.Fatal(err)
	}

	// Create lagging subscription at seq 0, and active subscription that will hold an in-flight lease.
	subLag, _, err := s.CreateSubscription(ctx, app, agentActor, SubscriptionCreate{
		Name: "lag-sub", EventTypes: []string{"message.created.v1"}, StartMode: "join_floor",
	})
	if err != nil {
		t.Fatal(err)
	}
	subActive, _, err := s.CreateSubscription(ctx, app, agentActor2, SubscriptionCreate{
		Name: "active-sub", EventTypes: []string{"message.created.v1"}, StartMode: "join_floor",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AddMember(ctx, app, room, SeedMember{Kind: "agent", Subject: "assistant-2"}); err != nil {
		t.Fatal(err)
	}

	// Emit 5 messages (event_seq 2..6; event_seq 1 is member.added.v1 for assistant-2).
	for i := 1; i <= 5; i++ {
		if _, err := s.Send(ctx, app, room, "human:alice", Send{ClientKey: fmt.Sprintf("s%d", i), Text: fmt.Sprintf("msg-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.SequenceDurableEvents(ctx, app, 500); err != nil {
		t.Fatal(err)
	}
	// subActive leases one event BEFORE sweeping event_seq 1 so its scan_seq advances past 1
	// while subLag remains at scan_seq=0 and will expire after the sweep.
	actLease, err := s.LeaseDeliveries(ctx, app, subActive.ID, agentActor2, LeaseOptions{MaxEvents: 1})
	if err != nil || len(actLease.Deliveries) != 1 {
		t.Fatalf("subActive lease = (%+v, %v)", actLease, err)
	}

	// Backdate event_seq 1, 3, 4 older than 7 days; leave 2 and 5, 6 recent.
	if _, err := db.ExecContext(ctx, `UPDATE durable_events SET created_at = now() - interval '8 days' WHERE app=$1 AND event_seq IN (1, 3, 4)`, app); err != nil {
		t.Fatal(err)
	}

	// Contiguous prefix sweep must delete ONLY event_seq 1 (stops before recent event_seq 2).
	deleted, trimSeq, err := s.SweepDurableEvents(ctx, app, 7*24*time.Hour, 100)
	if err != nil || deleted != 1 || trimSeq != 1 {
		t.Fatalf("SweepDurableEvents contiguous prefix = (%d, %d, %v), want (1, 1, nil)", deleted, trimSeq, err)
	}

	// Backdate event_seq 2 as well; sweep in batches of 2 then 10.
	if _, err := db.ExecContext(ctx, `UPDATE durable_events SET created_at = now() - interval '8 days' WHERE app=$1 AND event_seq = 2`, app); err != nil {
		t.Fatal(err)
	}
	deleted, trimSeq, err = s.SweepDurableEvents(ctx, app, 7*24*time.Hour, 2)
	if err != nil || deleted != 2 || trimSeq != 3 {
		t.Fatalf("SweepDurableEvents batch 1 = (%d, %d, %v), want (2, 3, nil)", deleted, trimSeq, err)
	}
	deleted, trimSeq, err = s.SweepDurableEvents(ctx, app, 7*24*time.Hour, 10)
	if err != nil || deleted != 1 || trimSeq != 4 {
		t.Fatalf("SweepDurableEvents batch 2 = (%d, %d, %v), want (1, 4, nil)", deleted, trimSeq, err)
	}

	// subLag is at scan_seq=0 < trim_seq=4 -> fails closed with ErrCursorExpired.
	if _, err := s.LeaseDeliveries(ctx, app, subLag.ID, agentActor, LeaseOptions{MaxEvents: 10}); !errors.Is(err, ErrCursorExpired) {
		t.Fatalf("expired LeaseDeliveries = %v, want ErrCursorExpired", err)
	}
	lagStatus, err := s.GetSubscription(ctx, app, subLag.ID, agentActor)
	if err != nil || !lagStatus.CursorExpired || lagStatus.ScanSeq != 0 || lagStatus.TrimSeq != 4 {
		t.Fatalf("lagStatus = (%+v, %v)", lagStatus, err)
	}
	stats, err := s.ConsumerStats(ctx, app)
	if err != nil || stats.ExpiredSubscriptions != 1 {
		t.Fatalf("ConsumerStats = (%+v, %v), want expired=1", stats, err)
	}

	// Ack on subActive succeeds even if we reset/expire? Wait: test Ack while in-flight,
	// then Reset invalidates old tokens.
	ackRes, err := s.AckDeliveries(ctx, app, subActive.ID, agentActor2, []AckItem{
		{EventID: actLease.Deliveries[0].EventID, LeaseToken: actLease.Deliveries[0].LeaseToken},
	})
	if err != nil || ackRes.Results[0].Status != "acked" {
		t.Fatalf("subActive ack = (%+v, %v)", ackRes, err)
	}

	// Terminal delivery sweep removes only old terminal rows and leaves pending/leased rows intact.
	if _, err := db.ExecContext(ctx, `UPDATE consumer_deliveries SET terminal_at = now() - interval '8 days' WHERE subscription_id=$1 AND state='acked'`, subActive.ID); err != nil {
		t.Fatal(err)
	}
	sweptDel, err := s.SweepTerminalDeliveries(ctx, app, 7*24*time.Hour, 100)
	if err != nil || sweptDel != 1 {
		t.Fatalf("SweepTerminalDeliveries = (%d, %v), want (1, nil)", sweptDel, err)
	}
	var pendingLeft int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM consumer_deliveries WHERE subscription_id=$1 AND state='pending'", subActive.ID).Scan(&pendingLeft); err != nil || pendingLeft != 4 {
		t.Fatalf("pending rows remaining = %d, err=%v, want 4", pendingLeft, err)
	}

	// Reset subLag to head and subActive to join_floor.
	resetLag, err := s.ResetSubscription(ctx, app, subLag.ID, agentActor, "head")
	if err != nil || resetLag.CursorExpired || resetLag.ScanSeq != resetLag.LastEventSeq || resetLag.AckSeq != resetLag.LastEventSeq {
		t.Fatalf("ResetSubscription(head) = (%+v, %v)", resetLag, err)
	}
	resetActive, err := s.ResetSubscription(ctx, app, subActive.ID, agentActor2, "join_floor")
	if err != nil || resetActive.ScanSeq != 4 || resetActive.AckSeq != 4 {
		t.Fatalf("ResetSubscription(join_floor) = (%+v, %v)", resetActive, err)
	}
	// Old ack token is invalidated after reset.
	lost, err := s.AckDeliveries(ctx, app, subActive.ID, agentActor2, []AckItem{
		{EventID: actLease.Deliveries[0].EventID, LeaseToken: actLease.Deliveries[0].LeaseToken},
	})
	if err != nil || lost.Results[0].Status != "lease_lost" {
		t.Fatalf("post-reset ack = (%+v, %v), want lease_lost", lost, err)
	}
}

func TestPGScenario5_RevocationRejoinFloorTombstoneAndDeleteGroup(t *testing.T) {
	db, app := openConsumerTestPG(t)
	s := testPGStore(db)
	ctx := t.Context()

	// G1: message creation + redaction tombstone hydration (zero leak of redacted fields).
	g1 := createGroupForTest(t, s, app,
		SeedMember{Kind: "human", Subject: "alice", Role: "manager"},
		SeedMember{Kind: "agent", Subject: "assistant"},
	)
	m1, err := s.Send(ctx, app, g1, "human:alice", Send{ClientKey: "g1-1", Text: "parent"})
	if err != nil {
		t.Fatal(err)
	}
	reply := m1.Sequence
	m2, err := s.Send(ctx, app, g1, "human:alice", Send{
		ClientKey: "g1-2", Text: "secret", ReplyToSeq: &reply,
		Mentions: []identity.Principal{agentActor}, Metadata: json.RawMessage(`{"k":"v"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.RedactMessage(ctx, app, g1, "human:alice", m2.Sequence); err != nil {
		t.Fatal(err)
	}

	// G2: pre-join messages hidden, leave+rejoin floor hides messages sent while absent.
	g2 := createGroupForTest(t, s, app, SeedMember{Kind: "human", Subject: "alice", Role: "manager"})
	if _, err := s.Send(ctx, app, g2, "human:alice", Send{ClientKey: "g2-pre", Text: "before-join"}); err != nil {
		t.Fatal(err)
	}
	if err := s.AddMember(ctx, app, g2, SeedMember{Kind: "agent", Subject: "assistant"}); err != nil {
		t.Fatal(err)
	}
	g2AbsentMsg, err := s.Send(ctx, app, g2, "human:alice", Send{ClientKey: "g2-mid", Text: "sent-before-remove"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveMember(ctx, app, g2, agentActor); err != nil {
		t.Fatal(err)
	}
	if err := s.AddMember(ctx, app, g2, SeedMember{Kind: "agent", Subject: "assistant"}); err != nil {
		t.Fatal(err)
	}
	g2After, err := s.Send(ctx, app, g2, "human:alice", Send{ClientKey: "g2-post", Text: "after-rejoin"})
	if err != nil {
		t.Fatal(err)
	}

	// Subscription created with join_floor:
	// - content events honor current joined_seq (g2-pre and g2-mid excluded)
	// - pre-subscription lifecycle events (event_seq <= created_head_seq) are excluded.
	sub, _, err := s.CreateSubscription(ctx, app, agentActor, SubscriptionCreate{
		Name: "lifecycle-sub",
		EventTypes: []string{
			"message.created.v1", "message.redacted.v1",
			"member.added.v1", "member.removed.v1", "conversation.deleted.v1",
		},
		StartMode: "join_floor",
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 20})
	if err != nil {
		t.Fatal(err)
	}
	// Should receive: g1 m1 (head of g1) and g2 g2After (head of g2); zero pre-subscription lifecycle events.
	if len(res.Deliveries) != 2 {
		t.Fatalf("initial deliveries = %+v, want 2", res.Deliveries)
	}
	var gotG1, gotG2 *LeasedDelivery
	for i := range res.Deliveries {
		d := &res.Deliveries[i]
		if d.ConversationID == g1 {
			gotG1 = d
		} else if d.ConversationID == g2 {
			gotG2 = d
		}
	}
	if gotG1 == nil || gotG1.Sequence != m1.Sequence || gotG1.Message == nil || gotG1.Message.Text != "parent" {
		t.Fatalf("unexpected g1 delivery: %+v", gotG1)
	}
	if gotG2 == nil || gotG2.Sequence != g2After.Sequence || gotG2.Sequence == g2AbsentMsg.Sequence {
		t.Fatalf("unexpected g2 delivery: %+v (absent=%d)", gotG2, g2AbsentMsg.Sequence)
	}
	// Ack g1 m1 so g1 m2 (message.created.v1) becomes head and hydrates as live tombstone!
	if _, err := s.AckDeliveries(ctx, app, sub.ID, agentActor, []AckItem{
		{EventID: gotG1.EventID, LeaseToken: gotG1.LeaseToken},
		{EventID: gotG2.EventID, LeaseToken: gotG2.LeaseToken},
	}); err != nil {
		t.Fatal(err)
	}
	tombRes, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
	if err != nil || len(tombRes.Deliveries) != 1 {
		t.Fatalf("tombstone lease = (%+v, %v)", tombRes, err)
	}
	tm := tombRes.Deliveries[0].Message
	if tm == nil || tm.RedactedAt == "" || tm.Text != "" || tm.ReplyToSeq != nil || len(tm.Mentions) != 0 || len(tm.Metadata) != 0 {
		t.Fatalf("expected clean tombstone without leaked fields, got %+v", tm)
	}
	if _, err := s.AckDeliveries(ctx, app, sub.ID, agentActor, []AckItem{
		{EventID: tombRes.Deliveries[0].EventID, LeaseToken: tombRes.Deliveries[0].LeaseToken},
	}); err != nil {
		t.Fatal(err)
	}

	// G3: post-subscription message followed by DeleteGroup -> delivery becomes deleted and conversation.deleted.v1 is leased!
	g3 := createGroupForTest(t, s, app,
		SeedMember{Kind: "human", Subject: "alice", Role: "manager"},
		SeedMember{Kind: "agent", Subject: "assistant"},
	)
	if _, err := s.Send(ctx, app, g3, "human:alice", Send{ClientKey: "g3-1", Text: "ephemeral"}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteGroup(ctx, app, g3, humanActor); err != nil {
		t.Fatal(err)
	}
	delRes, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
	if err != nil {
		t.Fatal(err)
	}
	// Expect g1's message.redacted.v1, g3's member.added.v1 (revoked/deleted), and g3's conversation.deleted.v1 leased!
	var sawDeletedEvent bool
	for _, d := range delRes.Deliveries {
		if d.EventType == "conversation.deleted.v1" && d.ConversationID == g3 {
			sawDeletedEvent = true
			if d.Message != nil || d.TargetPrincipal != "" {
				t.Fatalf("unexpected payload on conversation.deleted.v1: %+v", d)
			}
		}
	}
	if !sawDeletedEvent || delRes.DeletedCount == 0 {
		t.Fatalf("expected deleted g3 message + conversation.deleted.v1, got %+v", delRes)
	}
	for _, d := range delRes.Deliveries {
		if _, err := s.AckDeliveries(ctx, app, sub.ID, agentActor, []AckItem{{EventID: d.EventID, LeaseToken: d.LeaseToken}}); err != nil {
			t.Fatal(err)
		}
	}

	// G4: materialize a pending content delivery, then remove and re-add agent:assistant at a higher seq.
	// On the next lease, the pre-removal pending delivery must transition to revoked (RevokedCount > 0),
	// unlocking the post-rejoin message in the bounded re-selection loop.
	g4 := createGroupForTest(t, s, app,
		SeedMember{Kind: "human", Subject: "alice", Role: "manager"},
		SeedMember{Kind: "agent", Subject: "assistant"},
	)
	g4Hold, err := s.Send(ctx, app, g4, "human:alice", Send{ClientKey: "g4-1", Text: "hold-head"})
	if err != nil {
		t.Fatal(err)
	}
	g4Stale, err := s.Send(ctx, app, g4, "human:alice", Send{ClientKey: "g4-2", Text: "stale-after-rejoin"})
	if err != nil {
		t.Fatal(err)
	}
	// Drain g4's member.added.v1 head if present so g4Hold becomes the room head.
	g4First, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
	if err != nil {
		t.Fatal(err)
	}
	var holdDelivery *LeasedDelivery
	for i := range g4First.Deliveries {
		d := &g4First.Deliveries[i]
		if d.ConversationID == g4 && d.EventType == "member.added.v1" {
			if _, err := s.AckDeliveries(ctx, app, sub.ID, agentActor, []AckItem{{EventID: d.EventID, LeaseToken: d.LeaseToken}}); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if d.ConversationID == g4 && d.Sequence == g4Hold.Sequence {
			holdDelivery = d
		}
	}
	if holdDelivery == nil {
		g4Second, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
		if err != nil {
			t.Fatal(err)
		}
		for i := range g4Second.Deliveries {
			d := &g4Second.Deliveries[i]
			if d.ConversationID == g4 && d.EventType == "message.created.v1" && d.Sequence == g4Hold.Sequence {
				holdDelivery = d
			}
		}
	}
	if holdDelivery == nil {
		t.Fatalf("expected g4 hold delivery seq=%d", g4Hold.Sequence)
	}
	// Ack g4Hold so g4Stale is materialized & pending. Remove and re-add agent:assistant -> joined_seq = 2.
	if _, err := s.AckDeliveries(ctx, app, sub.ID, agentActor, []AckItem{
		{EventID: holdDelivery.EventID, LeaseToken: holdDelivery.LeaseToken},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveMember(ctx, app, g4, agentActor); err != nil {
		t.Fatal(err)
	}
	if err := s.AddMember(ctx, app, g4, SeedMember{Kind: "agent", Subject: "assistant"}); err != nil {
		t.Fatal(err)
	}
	g4Fresh, err := s.Send(ctx, app, g4, "human:alice", Send{ClientKey: "g4-3", Text: "fresh-after-rejoin"})
	if err != nil {
		t.Fatal(err)
	}
	g4Next, err := s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
	if err != nil {
		t.Fatal(err)
	}
	if g4Next.RevokedCount == 0 {
		t.Fatalf("expected revoked g4Stale (seq=%d), got %+v", g4Stale.Sequence, g4Next)
	}
	var sawG4Stale, sawG4Fresh bool
	cur := g4Next
	for i := 0; i < 4; i++ {
		if len(cur.Deliveries) == 0 {
			break
		}
		var acks []AckItem
		for _, d := range cur.Deliveries {
			if d.ConversationID == g4 && d.EventType == "message.created.v1" {
				if d.Sequence == g4Stale.Sequence {
					sawG4Stale = true
				}
				if d.Sequence == g4Fresh.Sequence {
					sawG4Fresh = true
				}
			}
			acks = append(acks, AckItem{EventID: d.EventID, LeaseToken: d.LeaseToken})
		}
		if _, err := s.AckDeliveries(ctx, app, sub.ID, agentActor, acks); err != nil {
			t.Fatal(err)
		}
		if sawG4Fresh {
			break
		}
		cur, err = s.LeaseDeliveries(ctx, app, sub.ID, agentActor, LeaseOptions{MaxEvents: 10})
		if err != nil {
			t.Fatal(err)
		}
	}
	if sawG4Stale || !sawG4Fresh {
		t.Fatalf("expected g4Stale revoked and g4Fresh leased: stale=%v fresh=%v", sawG4Stale, sawG4Fresh)
	}
}

func TestPGSchemaV6Constraints(t *testing.T) {
	db, app := openConsumerTestPG(t)
	ctx := t.Context()

	// Invalid scope_kind/principal combo rejected.
	if _, err := db.ExecContext(ctx, `INSERT INTO consumer_subscriptions(app,name,principal,scope_kind,event_types,start_mode,start_seq,created_head_seq,scan_seq,ack_seq)
 VALUES ($1,'bad','human:alice','member',ARRAY['message.created.v1'],'head',0,0,0,0)`, app); err == nil {
		t.Fatal("expected CHECK failure for human principal in member subscription")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO consumer_subscriptions(app,name,principal,scope_kind,event_types,start_mode,start_seq,created_head_seq,scan_seq,ack_seq)
 VALUES ($1,'bad','agent:a','app',ARRAY['message.created.v1'],'head',0,0,0,0)`, app); err == nil {
		t.Fatal("expected CHECK failure for non-null principal in app subscription")
	}
	// Invalid durable_events shape rejected.
	if _, err := db.ExecContext(ctx, `INSERT INTO durable_events(app,event_type,conversation,conversation_kind,seq)
 VALUES ($1,'conversation.deleted.v1',gen_random_uuid(),'direct',0)`, app); err == nil {
		t.Fatal("expected CHECK failure for conversation.deleted.v1 on direct conversation")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO durable_events(app,event_type,conversation,conversation_kind,seq,message_id,sender,mentions)
 VALUES ($1,'message.redacted.v1',gen_random_uuid(),'group',1,gen_random_uuid(),'human:a',ARRAY['human:b'])`, app); err == nil {
		t.Fatal("expected CHECK failure for mentions on message.redacted.v1")
	}
}
