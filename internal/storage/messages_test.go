package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"campusly.dev/messaging/internal/identity"
)

const messageID = "33333333-3333-4333-8333-333333333333"

var (
	beginStep    = sqlStep{op: "begin", isolation: sql.LevelReadCommitted}
	commitStep   = sqlStep{op: "commit"}
	rollbackStep = sqlStep{op: "rollback"}
)

// sentRow is a stored message in messageColumns order.
func sentRow(seq int64, sender, body string) []driver.Value {
	return []driver.Value{messageID, seq, sender, testNow, nil, body, nil, "{}", nil}
}

func tombstoneRow(seq int64, sender string) []driver.Value {
	return []driver.Value{messageID, seq, sender, testNow, testNow.Add(time.Second), nil, nil, "{}", nil}
}

func TestSendValidationRichFields(t *testing.T) {
	seq := func(n int64) *int64 { return &n }
	people := make([]identity.Principal, 33)
	for i := range people {
		people[i] = identity.Principal{Kind: "human", Subject: fmt.Sprint(i)}
	}
	valid := Send{ClientKey: "key", Text: "text", ReplyToSeq: seq(1), Mentions: people[:32], Metadata: json.RawMessage(`{"a":1}`)}
	if err := valid.Validate(); err != nil {
		t.Fatalf("Validate(valid) = %v", err)
	}
	for _, tc := range []struct {
		name   string
		change func(*Send)
	}{
		{"zero reply", func(s *Send) { s.ReplyToSeq = seq(0) }},
		{"negative reply", func(s *Send) { s.ReplyToSeq = seq(-1) }},
		{"too many mentions", func(s *Send) { s.Mentions = people }},
		{"invalid mention", func(s *Send) { s.Mentions = []identity.Principal{{Kind: "human", Subject: "a b"}} }},
		{"duplicate mention", func(s *Send) { s.Mentions = []identity.Principal{people[0], people[1], people[0]} }},
		{"metadata not an object", func(s *Send) { s.Metadata = json.RawMessage(`[]`) }},
		{"null metadata", func(s *Send) { s.Metadata = json.RawMessage(`null`) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := valid
			tc.change(&input)
			if err := input.Validate(); !errors.Is(err, ErrInvalid) {
				t.Fatalf("Validate = %v, want ErrInvalid", err)
			}
			if _, err := scriptedStore(t).Send(t.Context(), "demo", roomID, "human:a", input); !errors.Is(err, ErrInvalid) {
				t.Fatalf("Send = %v, want ErrInvalid", err)
			}
		})
	}
}

func sendLock(row ...driver.Value) sqlStep {
	if len(row) == 1 {
		row = []driver.Value{"group", row[0]}
	}
	return queryStep("SELECT kind, last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE", []driver.Value{"demo", roomID}, row...)
}

func sendMember(row ...driver.Value) sqlStep {
	return queryStep("SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3",
		[]driver.Value{"demo", roomID, "human:a"}, row...)
}

func sendReplay(row ...driver.Value) sqlStep {
	return queryStep("SELECT id, seq, sender, created_at, redacted_at, body, reply_to_seq, mentions, metadata, send_hash FROM messages WHERE app=$1 AND conversation=$2 AND sender=$3 AND client_key=$4",
		[]driver.Value{"demo", roomID, "human:a", "retry"}, row...)
}

func mentionCount(mentions string, row ...driver.Value) sqlStep {
	return queryStep("SELECT count(*) FROM members WHERE app=$1 AND conversation=$2 AND principal = ANY($3::text[])",
		[]driver.Value{"demo", roomID, mentions}, row...)
}

// sendWrites scripts the insert and the three writes that follow it. The
// message ID is random, so the hash argument is checked against whichever ID
// the insert received.
func sendWrites(t *testing.T, seq int64, text string, reply *int64, mentions []string, mentionArray string, meta []byte, insertedID *string) []sqlStep {
	var replyArg, metaArg driver.Value
	if reply != nil {
		replyArg = *reply
	}
	if meta != nil {
		metaArg = string(meta)
	}
	id := argMatcher(func(v driver.Value) bool {
		s, ok := v.(string)
		*insertedID = s
		return ok && uuidPattern.MatchString(s)
	})
	hash := argMatcher(func(v driver.Value) bool {
		want, err := ComputeSendHash(*insertedID, text, reply, mentions, meta)
		return err == nil && v == want
	})
	var eventID string
	evID := argMatcher(func(v driver.Value) bool {
		s, ok := v.(string)
		eventID = s
		return ok && uuidPattern.MatchString(s)
	})
	return []sqlStep{
		queryStep(`INSERT INTO messages(app,conversation,seq,id,sender,client_key,body,reply_to_seq,mentions,metadata,send_hash,created_at)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,statement_timestamp()) RETURNING created_at`,
			[]driver.Value{"demo", roomID, seq, id, "human:a", "retry", text, replyArg, mentionArray, metaArg, hash}, testNow),
		{op: "exec", statement: "UPDATE conversations SET last_seq=$3, last_activity_at=GREATEST(last_activity_at, $4) WHERE app=$1 AND id=$2",
			args: []driver.Value{"demo", roomID, seq, testNow}, affected: 1},
		{op: "exec", statement: "UPDATE members SET read_seq=GREATEST(read_seq, $4) WHERE app=$1 AND conversation=$2 AND principal=$3",
			args: []driver.Value{"demo", roomID, "human:a", seq}, affected: 1},
		queryStep(`INSERT INTO outbox(id,app,conversation,seq,event_type,created_at,next_attempt_at)
 VALUES ($1,$2,$3,$4,'message.created.v1',$5,$5) ON CONFLICT DO NOTHING RETURNING id`,
			[]driver.Value{evID, "demo", roomID, seq, testNow}, messageID),
		{op: "exec", statement: `INSERT INTO durable_events(event_id,app,event_type,conversation,conversation_kind,seq,message_id,sender,reply_to_seq,mentions,created_at)
 VALUES ($1,$2,'message.created.v1',$3,$4,$5,$6,$7,$8,$9,$10)`,
			args: []driver.Value{messageID, "demo", roomID, "group", seq,
				argMatcher(func(v driver.Value) bool { return v == *insertedID && eventID != "" }),
				"human:a", replyArg, mentionArray, testNow}, affected: 1},
	}
}

func TestSendNewMessage(t *testing.T) {
	reply := int64(7)
	input := Send{
		ClientKey: "retry", Text: "hello", ReplyToSeq: &reply,
		Mentions: []identity.Principal{{Kind: "human", Subject: "b"}, {Kind: "agent", Subject: "z"}},
		Metadata: json.RawMessage(`{ "b": 1, "a": "x" }`),
	}
	var inserted string
	writes := sendWrites(t, 8, "hello", &reply, []string{"agent:z", "human:b"}, `{"agent:z","human:b"}`, []byte(`{"a":"x","b":1}`), &inserted)
	steps := []sqlStep{beginStep, sendLock(int64(7)), sendMember(int64(1)), sendReplay(), mentionCount(`{"agent:z","human:b"}`, int64(2))}
	steps = append(append(steps, writes...), commitStep)
	got, err := scriptedStore(t, steps...).Send(t.Context(), "demo", roomID, "human:a", input)
	if err != nil {
		t.Fatal(err)
	}
	want := Message{
		ID: inserted, Sequence: 8, Sender: "human:a", CreatedAt: canonicalNow, Text: "hello", ReplyToSeq: &reply,
		Mentions: []string{"agent:z", "human:b"}, Metadata: json.RawMessage(`{"a":"x","b":1}`),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Send = %+v, want %+v", got, want)
	}
	if got.ReplyToSeq == input.ReplyToSeq {
		t.Error("result aliases the caller's reply pointer")
	}
}

func TestSendPlainMessageJSON(t *testing.T) {
	var inserted string
	steps := []sqlStep{beginStep, sendLock(int64(0)), sendMember(int64(1)), sendReplay()}
	steps = append(append(steps, sendWrites(t, 1, "hi", nil, []string{}, "{}", nil, &inserted)...), commitStep)
	got, err := scriptedStore(t, steps...).Send(t.Context(), "demo", roomID, "human:a", Send{ClientKey: "retry", Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(got)
	want := `{"id":"` + inserted + `","seq":1,"sender":"human:a","created_at":"` + canonicalNow + `","text":"hi"}`
	if err != nil || string(data) != want {
		t.Fatalf("JSON = %s, %v, want %s", data, err, want)
	}
}

func TestSendReplayAndTargets(t *testing.T) {
	reply, departed := int64(9), []identity.Principal{{Kind: "human", Subject: "gone"}}
	hashOf := func(text string, replyTo *int64, mentions []string) string {
		sum, err := ComputeSendHash(messageID, text, replyTo, mentions, nil)
		if err != nil {
			t.Fatal(err)
		}
		return sum
	}
	plain := Send{ClientKey: "retry", Text: "original"}
	changed := Send{ClientKey: "retry", Text: "changed"}
	// The target checks would fail for this send; the replay must come first.
	rich := Send{ClientKey: "retry", Text: "original", ReplyToSeq: &reply, Mentions: departed}

	replay := sendReplay(append(sentRow(7, "human:a", "original"), hashOf("original", nil, nil))...)
	richReplay := sendReplay(append(sentRow(7, "human:a", "original"), hashOf("original", &reply, []string{"human:gone"}))...)
	recalled := sendReplay(append(tombstoneRow(7, "human:a"), hashOf("original", nil, nil))...)
	original := Message{ID: messageID, Sequence: 7, Sender: "human:a", CreatedAt: canonicalNow, Text: "original"}
	tombstone := Message{ID: messageID, Sequence: 7, Sender: "human:a", CreatedAt: canonicalNow, RedactedAt: "2026-12-04T04:30:32.123456Z"}

	lock, member := sendLock(int64(7)), sendMember(int64(1))
	for _, tc := range []struct {
		name  string
		input Send
		steps []sqlStep
		got   Message
		err   error
	}{
		{"missing conversation", plain, []sqlStep{sendLock(), rollbackStep}, Message{}, ErrHidden},
		{"missing membership", plain, []sqlStep{lock, sendMember(), rollbackStep}, Message{}, ErrHidden},
		{"identical replay", plain, []sqlStep{lock, member, replay, commitStep}, original, nil},
		{"identical replay of a rich send", rich, []sqlStep{lock, member, richReplay, commitStep}, original, nil},
		{"changed replay", changed, []sqlStep{lock, member, replay, rollbackStep}, Message{}, ErrConflict},
		{"changed optional field", rich, []sqlStep{lock, member, replay, rollbackStep}, Message{}, ErrConflict},
		{"identical replay after recall", plain, []sqlStep{lock, member, recalled, commitStep}, tombstone, nil},
		{"changed replay after recall", changed, []sqlStep{lock, member, recalled, rollbackStep}, Message{}, ErrConflict},
		{"reply beyond last sequence", Send{ClientKey: "retry", Text: "x", ReplyToSeq: &reply}, []sqlStep{lock, member, sendReplay(), rollbackStep}, Message{}, ErrReplyTargetNotFound},
		{"mention of a nonmember", Send{ClientKey: "retry", Text: "x", Mentions: departed},
			[]sqlStep{lock, member, sendReplay(), mentionCount(`{"human:gone"}`, int64(0)), rollbackStep}, Message{}, ErrMentionNotMember},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := scriptedStore(t, append([]sqlStep{beginStep}, tc.steps...)...)
			got, err := store.Send(t.Context(), "demo", roomID, "human:a", tc.input)
			if !errors.Is(err, tc.err) || !reflect.DeepEqual(got, tc.got) {
				t.Fatalf("Send = %+v, %v, want %+v, %v", got, err, tc.got, tc.err)
			}
		})
	}
}

func TestSendDBErrors(t *testing.T) {
	var inserted string
	steps := []sqlStep{beginStep, sendLock(int64(7)), sendMember(int64(1)), sendReplay(), mentionCount(`{"human:b"}`, int64(1))}
	steps = append(append(steps, sendWrites(t, 8, "hi", nil, []string{"human:b"}, `{"human:b"}`, nil, &inserted)...), commitStep)
	testEveryStepFails(t, steps, func(ctx context.Context, s Store) error {
		_, err := s.Send(ctx, "demo", roomID, "human:a", Send{ClientKey: "retry", Text: "hi", Mentions: []identity.Principal{{Kind: "human", Subject: "b"}}})
		return err
	})
}

// testEveryStepFails fails each scripted operation of a transaction in turn and
// expects the error to be returned after a rollback.
func testEveryStepFails(t *testing.T, steps []sqlStep, call func(context.Context, Store) error) {
	t.Helper()
	boom := errors.New("database unavailable")
	for i, step := range steps {
		t.Run(fmt.Sprintf("%d_%s", i, step.op), func(t *testing.T) {
			script := append([]sqlStep(nil), steps[:i+1]...)
			script[i].err = boom
			if step.op != "begin" && step.op != "commit" {
				script = append(script, rollbackStep)
			}
			if err := call(t.Context(), scriptedStore(t, script...)); !errors.Is(err, boom) {
				t.Fatalf("error = %v, want %v", err, boom)
			}
		})
	}
}

func redactRead(seq int64, row ...driver.Value) sqlStep {
	return queryStep(`SELECT id, seq, sender, created_at, redacted_at, body, reply_to_seq, mentions, metadata,
 (statement_timestamp() <= created_at + interval '30 seconds') AS within_window,
 GREATEST(statement_timestamp(), created_at) AS now_ts
 FROM messages WHERE app=$1 AND conversation=$2 AND seq=$3`, []driver.Value{"demo", roomID, seq}, row...)
}

func redactWrites(seq int64, now time.Time) []sqlStep {
	evID := argMatcher(func(v driver.Value) bool {
		s, ok := v.(string)
		return ok && uuidPattern.MatchString(s)
	})
	return []sqlStep{
		{op: "exec", statement: `UPDATE messages SET body=NULL, reply_to_seq=NULL, mentions='{}'::text[], metadata=NULL, redacted_at=$4
 WHERE app=$1 AND conversation=$2 AND seq=$3`, args: []driver.Value{"demo", roomID, seq, now}, affected: 1},
		queryStep(`INSERT INTO outbox(id,app,conversation,seq,event_type,created_at,next_attempt_at)
 VALUES ($1,$2,$3,$4,'message.redacted.v1',$5,$5) ON CONFLICT DO NOTHING RETURNING id`,
			[]driver.Value{evID, "demo", roomID, seq, now}, messageID),
		{op: "exec", statement: `INSERT INTO durable_events(event_id,app,event_type,conversation,conversation_kind,seq,message_id,sender,reply_to_seq,mentions,created_at)
 VALUES ($1,$2,'message.redacted.v1',$3,$4,$5,$6,$7,NULL,'{}'::text[],$8)`,
			args: []driver.Value{messageID, "demo", roomID, "group", seq, messageID, "human:a", now}, affected: 1},
	}
}

func TestRedactMessage(t *testing.T) {
	for _, tc := range []struct {
		id  string
		seq int64
	}{{"room", 1}, {roomID, 0}, {roomID, -1}} {
		if _, err := scriptedStore(t).RedactMessage(t.Context(), "demo", tc.id, "human:a", tc.seq); !errors.Is(err, ErrInvalid) {
			t.Errorf("RedactMessage(%q, %d) = %v, want ErrInvalid", tc.id, tc.seq, err)
		}
	}

	group, member := invitationGroup("group"), invitationManager("member")
	now := testNow.Add(10 * time.Second)
	rich := []driver.Value{messageID, int64(3), "human:a", testNow, nil, "secret", int64(2), `{"human:b"}`, []byte(`{"k": 1}`)}
	read := func(row []driver.Value, within bool) sqlStep {
		return redactRead(3, append(append([]driver.Value(nil), row...), within, now)...)
	}
	own, stale := read(rich, true), read(rich, false)
	other := read(sentRow(3, "human:b", "theirs"), true)
	gone := read(tombstoneRow(3, "human:a"), false)
	tombstone := Message{ID: messageID, Sequence: 3, Sender: "human:a", CreatedAt: canonicalNow, RedactedAt: "2026-12-04T04:30:41.123456Z"}
	earlier := tombstone
	earlier.RedactedAt = "2026-12-04T04:30:32.123456Z"

	for _, tc := range []struct {
		name  string
		steps []sqlStep
		got   Message
		err   error
	}{
		{"missing conversation", []sqlStep{invitationGroup(), rollbackStep}, Message{}, ErrHidden},
		{"not a member", []sqlStep{group, invitationManager(), rollbackStep}, Message{}, ErrHidden},
		{"missing message", []sqlStep{group, member, redactRead(3), rollbackStep}, Message{}, ErrHidden},
		{"another sender", []sqlStep{group, member, other, rollbackStep}, Message{}, ErrHidden},
		{"window expired", []sqlStep{group, member, stale, rollbackStep}, Message{}, ErrRecallWindowExpired},
		{"already redacted after the window", []sqlStep{group, member, gone, commitStep}, earlier, nil},
		{"redacts", append(append([]sqlStep{group, member, own}, redactWrites(3, now)...), commitStep), tombstone, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := scriptedStore(t, append([]sqlStep{beginStep}, tc.steps...)...)
			got, err := store.RedactMessage(t.Context(), "demo", roomID, "human:a", 3)
			if !errors.Is(err, tc.err) || !reflect.DeepEqual(got, tc.got) {
				t.Fatalf("RedactMessage = %+v, %v, want %+v, %v", got, err, tc.got, tc.err)
			}
		})
	}

	steps := append(append([]sqlStep{beginStep, group, member, own}, redactWrites(3, now)...), commitStep)
	testEveryStepFails(t, steps, func(ctx context.Context, s Store) error {
		_, err := s.RedactMessage(ctx, "demo", roomID, "human:a", 3)
		return err
	})
}

const historyColumns = "SELECT c.last_seq, msg.id, msg.seq, msg.sender, msg.created_at, msg.redacted_at, msg.body, msg.reply_to_seq, msg.mentions, msg.metadata FROM members me" +
	" JOIN conversations c ON c.app=me.app AND c.id=me.conversation" +
	" LEFT JOIN LATERAL (SELECT id, seq, sender, created_at, redacted_at, body, reply_to_seq, mentions, metadata FROM messages WHERE app=me.app AND conversation=me.conversation AND seq<=c.last_seq"
const historyWhere = ") msg ON true WHERE me.app=$1 AND me.conversation=$2 AND me.principal=$3 ORDER BY msg.seq"

func TestHistoryPage(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	for _, opts := range []HistoryOptions{
		{Limit: 0}, {Limit: 101}, {After: n(1), Before: n(5), Limit: 1}, {After: n(-1), Limit: 1}, {Before: n(0), Limit: 1},
	} {
		if _, err := scriptedStore(t).HistoryPage(t.Context(), "demo", roomID, "human:a", opts); !errors.Is(err, ErrInvalid) {
			t.Errorf("HistoryPage(%+v) = %v, want ErrInvalid", opts, err)
		}
	}
	if _, err := scriptedStore(t).HistoryPage(t.Context(), "demo", "room", "human:a", HistoryOptions{Limit: 1}); !errors.Is(err, ErrInvalid) {
		t.Errorf("HistoryPage invalid ID = %v", err)
	}

	empty := []driver.Value{int64(9), nil, nil, nil, nil, nil, nil, nil, nil, nil}
	for _, tc := range []struct {
		name string
		opts HistoryOptions
		page string
		args []driver.Value
	}{
		{"tail", HistoryOptions{Limit: 2}, " ORDER BY seq DESC LIMIT $4", []driver.Value{"demo", roomID, "human:a", int64(2)}},
		{"after", HistoryOptions{After: n(0), Limit: 2}, " AND seq>$4 ORDER BY seq LIMIT $5", []driver.Value{"demo", roomID, "human:a", int64(0), int64(2)}},
		{"before", HistoryOptions{Before: n(1), Limit: 2}, " AND seq<$4 ORDER BY seq DESC LIMIT $5", []driver.Value{"demo", roomID, "human:a", int64(1), int64(2)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := scriptedStore(t, pageQuery(historyColumns+tc.page+historyWhere, tc.args, empty))
			got, err := store.HistoryPage(t.Context(), "demo", roomID, "human:a", tc.opts)
			want := HistoryResult{Messages: []Message{}, LastSeq: 9}
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("HistoryPage = %+v, %v, want %+v", got, err, want)
			}
		})
	}

	args := []driver.Value{"demo", roomID, "human:a", int64(3)}
	tail := historyColumns + " ORDER BY seq DESC LIMIT $4" + historyWhere
	t.Run("hidden", func(t *testing.T) {
		store := scriptedStore(t, pageQuery(tail, args))
		if _, err := store.HistoryPage(t.Context(), "demo", roomID, "human:a", HistoryOptions{Limit: 3}); !errors.Is(err, ErrHidden) {
			t.Fatalf("HistoryPage = %v, want ErrHidden", err)
		}
	})
	t.Run("rich rows and tombstone", func(t *testing.T) {
		rich := []driver.Value{int64(3), messageID, int64(2), "human:b", testNow, nil, "re", int64(1), `{"human:a"}`, []byte(`{"b": 2, "a": 1}`)}
		gone := append([]driver.Value{int64(3)}, tombstoneRow(3, "human:a")...)
		store := scriptedStore(t, pageQuery(tail, args, rich, gone))
		got, err := store.HistoryPage(t.Context(), "demo", roomID, "human:a", HistoryOptions{Limit: 3})
		want := HistoryResult{LastSeq: 3, Messages: []Message{
			{ID: messageID, Sequence: 2, Sender: "human:b", CreatedAt: canonicalNow, Text: "re", ReplyToSeq: n(1),
				Mentions: []string{"human:a"}, Metadata: json.RawMessage(`{"a":1,"b":2}`)},
			{ID: messageID, Sequence: 3, Sender: "human:a", CreatedAt: canonicalNow, RedactedAt: "2026-12-04T04:30:32.123456Z"},
		}}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("HistoryPage = %+v, %v, want %+v", got, err, want)
		}
		data, _ := json.Marshal(got.Messages[1])
		for _, field := range []string{"text", "reply_to_seq", "mentions", "metadata"} {
			if strings.Contains(string(data), field) {
				t.Errorf("tombstone JSON has %s: %s", field, data)
			}
		}
	})
	t.Run("History reads forwards", func(t *testing.T) {
		row := append([]driver.Value{int64(5)}, sentRow(5, "human:b", "new")...)
		store := scriptedStore(t, pageQuery(historyColumns+" AND seq>$4 ORDER BY seq LIMIT $5"+historyWhere,
			[]driver.Value{"demo", roomID, "human:a", int64(4), int64(50)}, row))
		got, err := store.History(t.Context(), "demo", roomID, "human:a", 4, 50)
		if err != nil || len(got) != 1 || got[0].Sequence != 5 || got[0].Text != "new" {
			t.Fatalf("History = %+v, %v", got, err)
		}
	})
}

func TestMarkRead(t *testing.T) {
	for _, tc := range []struct {
		id  string
		seq int64
	}{{"room", 1}, {roomID, -1}} {
		if _, err := scriptedStore(t).MarkRead(t.Context(), "demo", tc.id, "human:a", tc.seq); !errors.Is(err, ErrInvalid) {
			t.Errorf("MarkRead(%q, %d) = %v, want ErrInvalid", tc.id, tc.seq, err)
		}
	}
	const update = `UPDATE members m SET read_seq = GREATEST(m.read_seq, $4) FROM conversations c
 WHERE m.app=$1 AND m.conversation=$2 AND m.principal=$3 AND c.app=m.app AND c.id=m.conversation AND $4 <= c.last_seq
 RETURNING m.read_seq, GREATEST(c.last_seq, m.read_seq)`
	write := func(row ...driver.Value) sqlStep {
		return queryStep(update, []driver.Value{"demo", roomID, "human:a", int64(4)}, row...)
	}
	exists := func(member bool) sqlStep {
		return queryStep("SELECT EXISTS (SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3)",
			[]driver.Value{"demo", roomID, "human:a"}, member)
	}
	boom := errors.New("database unavailable")
	writeFailure, existsFailure := write(), exists(false)
	writeFailure.err, existsFailure.err = boom, boom
	for _, tc := range []struct {
		name  string
		steps []sqlStep
		got   ReadState
		err   error
	}{
		{"advances", []sqlStep{beginStep, write(int64(4), int64(10)), commitStep}, ReadState{ReadSeq: 4, LastSeq: 10, UnreadCount: 6}, nil},
		{"never moves back", []sqlStep{beginStep, write(int64(10), int64(10)), commitStep}, ReadState{ReadSeq: 10, LastSeq: 10}, nil},
		{"evalplanqual raises last_seq rather than regressing read_seq", []sqlStep{beginStep, write(int64(11), int64(11)), commitStep}, ReadState{ReadSeq: 11, LastSeq: 11}, nil},
		{"not a member", []sqlStep{beginStep, write(), exists(false), rollbackStep}, ReadState{}, ErrHidden},
		{"beyond the last sequence", []sqlStep{beginStep, write(), exists(true), rollbackStep}, ReadState{}, ErrInvalid},
		{"update failure", []sqlStep{beginStep, writeFailure, rollbackStep}, ReadState{}, boom},
		{"membership failure", []sqlStep{beginStep, write(), existsFailure, rollbackStep}, ReadState{}, boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := scriptedStore(t, tc.steps...).MarkRead(t.Context(), "demo", roomID, "human:a", 4)
			if !errors.Is(err, tc.err) || got != tc.got {
				t.Fatalf("MarkRead = %+v, %v, want %+v, %v", got, err, tc.got, tc.err)
			}
		})
	}
	if got := newReadState(11, 10); got != (ReadState{ReadSeq: 11, LastSeq: 11, UnreadCount: 0}) {
		t.Fatalf("newReadState(11, 10) = %+v, want {11 11 0}", got)
	}
}
