package storage

import (
	"database/sql/driver"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDirectPeer(t *testing.T) {
	for _, tc := range []struct{ pair, who, want string }{
		{"agent:a|human:a", "human:a", "agent:a"},
		{"agent:a|human:a", "agent:a", "human:a"},
		{"agent:a|human:a", "human:b", ""},
		{"agent:a|human:a", "a", ""},
		{"", "human:a", ""},
		{"human:a", "human:a", ""},
	} {
		if got := directPeer(tc.pair, tc.who); got != tc.want {
			t.Errorf("directPeer(%q, %q) = %q, want %q", tc.pair, tc.who, got, tc.want)
		}
	}
}

func TestInboxCursor(t *testing.T) {
	for _, kind := range []string{"", "direct", "group"} {
		cur, err := decodeInboxCursor(encodeInboxCursor(testNow, strings.ToUpper(inviteID), kind), kind)
		want := inboxCursor{Version: 1, Time: testNow.UnixMicro(), ID: inviteID, Kind: kind}
		if err != nil || cur != want {
			t.Errorf("round trip %q = %+v, %v, want %+v", kind, cur, err, want)
		}
	}
	const valid = `{"v":1,"t":5,"id":"` + inviteID + `","k":"group"}`
	for _, tc := range []struct{ name, raw string }{
		{"bad base64", "+"},
		{"padded", cursorJSON(valid) + "="},
		{"too large", strings.Repeat("A", 257)},
		{"not an object", cursorJSON(`[]`)},
		{"trailing value", cursorJSON(valid + `{}`)},
		{"duplicate key", cursorJSON(strings.Replace(valid, `"v":1`, `"v":1,"v":1`, 1))},
		{"other kind", cursorJSON(strings.Replace(valid, `"group"`, `"direct"`, 1))},
		{"unfiltered", cursorJSON(strings.Replace(valid, `"group"`, `""`, 1))},
		{"numeric kind", cursorJSON(strings.Replace(valid, `"group"`, `1`, 1))},
		{"null kind", cursorJSON(strings.Replace(valid, `"group"`, `null`, 1))},
		{"missing kind", cursorJSON(strings.Replace(valid, `,"k":"group"`, "", 1))},
		{"extra key", cursorJSON(strings.TrimSuffix(valid, "}") + `,"x":1}`)},
		{"wrong version", cursorJSON(strings.Replace(valid, `"v":1`, `"v":2`, 1))},
		{"negative time", cursorJSON(strings.Replace(valid, `"t":5`, `"t":-5`, 1))},
		{"fractional time", cursorJSON(strings.Replace(valid, `"t":5`, `"t":5.0`, 1))},
		{"invalid ID", cursorJSON(strings.Replace(valid, inviteID, "x", 1))},
		{"discovery cursor", encodePageCursor(testNow, inviteID, new(string))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := scriptedStore(t).ListConversations(t.Context(), "demo", "human:a", "group", tc.raw, 1); !errors.Is(err, ErrInvalid) {
				t.Fatalf("ListConversations = %v, want ErrInvalid", err)
			}
		})
	}
}

const inboxSelect = "SELECT c.id, c.kind, c.visibility, c.admission, c.created_at, c.last_activity_at, c.direct_pair, c.last_seq, m.role, m.read_seq," +
	" lm.id, lm.seq, lm.sender, lm.created_at, lm.redacted_at, lm.body, lm.reply_to_seq, lm.mentions, lm.metadata FROM members m" +
	" JOIN conversations c ON c.app=m.app AND c.id=m.conversation" +
	" LEFT JOIN messages lm ON lm.app=c.app AND lm.conversation=c.id AND lm.seq=c.last_seq AND c.last_seq > 0" +
	" WHERE m.app=$1 AND m.principal=$2"
const inboxOrder = " ORDER BY c.last_activity_at DESC, c.id DESC LIMIT "

func TestListConversations(t *testing.T) {
	for _, tc := range []struct {
		kind  string
		limit int
	}{{"room", 1}, {"", 0}, {"", 101}} {
		if _, err := scriptedStore(t).ListConversations(t.Context(), "demo", "human:a", tc.kind, "", tc.limit); !errors.Is(err, ErrInvalid) {
			t.Errorf("ListConversations(%q, %d) = %v, want ErrInvalid", tc.kind, tc.limit, err)
		}
	}

	active := testNow.Add(time.Minute)
	noMessage := []driver.Value{nil, nil, nil, nil, nil, nil, nil, nil, nil}
	row := func(id, kind string, pair driver.Value, lastSeq int64, role string, readSeq int64, last []driver.Value) []driver.Value {
		visibility, admission := "private", "managed"
		return append([]driver.Value{id, kind, visibility, admission, testNow, active, pair, lastSeq, role, readSeq}, last...)
	}
	direct := row(roomID, "direct", "agent:b|human:a", 5, "member", 2, sentRow(5, "agent:b", "latest"))
	recalled := row(olderID, "group", nil, 3, "manager", 3, tombstoneRow(3, "human:a"))
	quiet := row(inviteID, "group", nil, 0, "member", 0, noMessage)

	const activeText = "2026-12-04T04:31:31.123456Z"
	wantDirect := InboxConversation{
		ID: roomID, Kind: "direct", Visibility: "private", Admission: "managed", CreatedAt: canonicalNow, LastActivityAt: activeText,
		Role: "member", Peer: "agent:b", LastSeq: 5, ReadSeq: 2, UnreadCount: 3,
		LastMessage: &Message{ID: messageID, Sequence: 5, Sender: "agent:b", CreatedAt: canonicalNow, Text: "latest"},
	}
	wantRecalled := InboxConversation{
		ID: olderID, Kind: "group", Visibility: "private", Admission: "managed", CreatedAt: canonicalNow, LastActivityAt: activeText,
		Role: "manager", LastSeq: 3, ReadSeq: 3,
		LastMessage: &Message{ID: messageID, Sequence: 3, Sender: "human:a", CreatedAt: canonicalNow, RedactedAt: "2026-12-04T04:30:32.123456Z"},
	}
	wantQuiet := InboxConversation{
		ID: inviteID, Kind: "group", Visibility: "private", Admission: "managed", CreatedAt: canonicalNow, LastActivityAt: activeText,
		Role: "member",
	}

	t.Run("first page", func(t *testing.T) {
		store := scriptedStore(t, pageQuery(inboxSelect+inboxOrder+"$3", []driver.Value{"demo", "human:a", int64(4)}, direct, recalled, quiet))
		got, err := store.ListConversations(t.Context(), "demo", "human:a", "", "", 3)
		want := InboxPage{Conversations: []InboxConversation{wantDirect, wantRecalled, wantQuiet}}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("ListConversations = %+v, %v, want %+v", got, err, want)
		}
	})
	t.Run("continued and filtered", func(t *testing.T) {
		first := pageQuery(inboxSelect+" AND c.kind=$3"+inboxOrder+"$4",
			[]driver.Value{"demo", "human:a", "group", int64(2)}, recalled, quiet)
		next := encodeInboxCursor(active, olderID, "group")
		second := pageQuery(inboxSelect+" AND c.kind=$3 AND (c.last_activity_at, c.id) < ($4::timestamptz, $5::uuid)"+inboxOrder+"$6",
			[]driver.Value{"demo", "human:a", "group", active.UTC(), olderID, int64(2)}, quiet)
		store := scriptedStore(t, first, second)
		got, err := store.ListConversations(t.Context(), "demo", "human:a", "group", "", 1)
		if err != nil || got.NextCursor != next || !reflect.DeepEqual(got.Conversations, []InboxConversation{wantRecalled}) {
			t.Fatalf("first page = %+v, %v", got, err)
		}
		got, err = store.ListConversations(t.Context(), "demo", "human:a", "group", got.NextCursor, 1)
		want := InboxPage{Conversations: []InboxConversation{wantQuiet}}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("second page = %+v, %v, want %+v", got, err, want)
		}
	})
	t.Run("empty", func(t *testing.T) {
		store := scriptedStore(t, pageQuery(inboxSelect+inboxOrder+"$3", []driver.Value{"demo", "human:a", int64(2)}))
		got, err := store.ListConversations(t.Context(), "demo", "human:a", "", "", 1)
		if err != nil || got.Conversations == nil || len(got.Conversations) != 0 || got.NextCursor != "" {
			t.Fatalf("ListConversations = %+v, %v", got, err)
		}
	})
}
