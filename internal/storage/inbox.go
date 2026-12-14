package storage

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

// InboxConversation is one conversation as seen by one of its members.
type InboxConversation struct {
	ID             string   `json:"id"`
	Kind           string   `json:"kind"`
	Visibility     string   `json:"visibility"`
	Admission      string   `json:"admission"`
	CreatedAt      string   `json:"created_at"`
	LastActivityAt string   `json:"last_activity_at"`
	Role           string   `json:"role"`
	Peer           string   `json:"peer,omitempty"`
	LastSeq        int64    `json:"last_seq"`
	ReadSeq        int64    `json:"read_seq"`
	UnreadCount    int64    `json:"unread_count"`
	LastMessage    *Message `json:"last_message,omitempty"`
}

type InboxPage struct {
	Conversations []InboxConversation `json:"conversations"`
	NextCursor    string              `json:"next_cursor,omitempty"`
}

// An inbox cursor is bound to the kind filter it was issued under.
type inboxCursor struct {
	Version int    `json:"v"`
	Time    int64  `json:"t"`
	ID      string `json:"id"`
	Kind    string `json:"k"`
}

func encodeInboxCursor(ts time.Time, id, kind string) string {
	// All fields marshal directly to JSON scalars.
	data, _ := json.Marshal(inboxCursor{Version: 1, Time: ts.UTC().UnixMicro(), ID: strings.ToLower(id), Kind: kind})
	return base64.RawURLEncoding.EncodeToString(data)
}

func decodeInboxCursor(raw, kind string) (inboxCursor, error) {
	fields, err := decodeCursorFields(raw)
	if err != nil {
		return inboxCursor{}, err
	}
	micros, id, err := cursorPosition(fields)
	if err != nil {
		return inboxCursor{}, err
	}
	if len(fields) != 4 || fields["k"] != kind {
		return inboxCursor{}, ErrInvalid
	}
	return inboxCursor{Version: 1, Time: micros, ID: id, Kind: kind}, nil
}

// directPeer returns the other principal of a "a|b" direct pair.
func directPeer(pair, who string) string {
	first, second, ok := strings.Cut(pair, "|")
	switch {
	case ok && first == who:
		return second
	case ok && second == who:
		return first
	default:
		return ""
	}
}

// ListConversations returns the caller's conversations, most recently active
// first. kind is "", "direct" or "group".
func (s Store) ListConversations(ctx context.Context, app, who, kind, cursor string, limit int) (InboxPage, error) {
	empty := InboxPage{Conversations: []InboxConversation{}}
	if (kind != "" && kind != "direct" && kind != "group") || limit < 1 || limit > 100 {
		return empty, ErrInvalid
	}
	query := `SELECT c.id, c.kind, c.visibility, c.admission, c.created_at, c.last_activity_at, c.direct_pair, c.last_seq, m.role, m.read_seq, ` +
		qualifiedMessageColumns("lm") + ` FROM members m
 JOIN conversations c ON c.app=m.app AND c.id=m.conversation
 LEFT JOIN messages lm ON lm.app=c.app AND lm.conversation=c.id AND lm.seq=c.last_seq AND c.last_seq > 0
 WHERE m.app=$1 AND m.principal=$2`
	args := []any{app, who}
	// placeholder binds one argument and returns its parameter reference.
	placeholder := func(value any) string {
		args = append(args, value)
		return "$" + strconv.Itoa(len(args))
	}
	if kind != "" {
		query += " AND c.kind=" + placeholder(kind)
	}
	if cursor != "" {
		cur, err := decodeInboxCursor(cursor, kind)
		if err != nil {
			return empty, err
		}
		query += " AND (c.last_activity_at, c.id) < (" + placeholder(time.UnixMicro(cur.Time).UTC()) + "::timestamptz, "
		query += placeholder(cur.ID) + "::uuid)"
	}
	query += " ORDER BY c.last_activity_at DESC, c.id DESC LIMIT " + placeholder(limit+1)

	rows, err := s.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return empty, err
	}
	defer rows.Close()

	page := empty
	var lastActivity time.Time
	for rows.Next() {
		var c InboxConversation
		var createdAt, activeAt time.Time
		var pair sql.NullString
		var readSeq int64
		var last messageRow
		targets := []any{&c.ID, &c.Kind, &c.Visibility, &c.Admission, &createdAt, &activeAt, &pair, &c.LastSeq, &c.Role, &readSeq}
		if err := rows.Scan(append(targets, last.fields()...)...); err != nil {
			return empty, err
		}
		if len(page.Conversations) == limit {
			page.NextCursor = encodeInboxCursor(lastActivity, page.Conversations[limit-1].ID, kind)
			break
		}
		c.CreatedAt, c.LastActivityAt = formatTimestamp(createdAt), formatTimestamp(activeAt)
		if c.Kind == "direct" {
			c.Peer = directPeer(pair.String, who)
		}
		state := newReadState(readSeq, c.LastSeq)
		c.ReadSeq, c.LastSeq, c.UnreadCount = state.ReadSeq, state.LastSeq, state.UnreadCount
		if last.seq.Valid {
			m, err := last.message()
			if err != nil {
				return empty, err
			}
			c.LastMessage = &m
		}
		page.Conversations = append(page.Conversations, c)
		lastActivity = activeAt
	}
	if err := rows.Err(); err != nil {
		return empty, err
	}
	if err := rows.Close(); err != nil {
		return empty, err
	}
	return page, nil
}
