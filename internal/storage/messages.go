package storage

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"campusly.dev/messaging/internal/identity"
	"github.com/lib/pq"
)

const maxMentions = 32

// Message is one history entry. A redacted message is a tombstone: it keeps its
// position, sender and timestamps and has no content.
type Message struct {
	ID         string          `json:"id"`
	Sequence   int64           `json:"seq"`
	Sender     string          `json:"sender"`
	CreatedAt  string          `json:"created_at"`
	RedactedAt string          `json:"redacted_at,omitempty"`
	Text       string          `json:"text,omitempty"`
	ReplyToSeq *int64          `json:"reply_to_seq,omitempty"`
	Mentions   []string        `json:"mentions,omitempty"`
	Metadata   json.RawMessage `json:"metadata,omitempty"`
}

type Send struct {
	ClientKey  string               `json:"client_key"`
	Text       string               `json:"text"`
	ReplyToSeq *int64               `json:"reply_to_seq,omitempty"`
	Mentions   []identity.Principal `json:"mentions,omitempty"`
	Metadata   json.RawMessage      `json:"metadata,omitempty"`
}

var clientKey = regexp.MustCompile("^[A-Za-z0-9._-]{1,128}$")

func (in Send) Validate() error {
	_, _, err := in.normalize()
	return err
}

// normalize validates a send and returns the forms that are hashed and stored:
// mentions sorted bytewise (never nil) and metadata in canonical encoding.
func (in Send) normalize() (mentions []string, metadata []byte, err error) {
	if !clientKey.MatchString(in.ClientKey) || !utf8.ValidString(in.Text) || strings.TrimSpace(in.Text) == "" || len(in.Text) > 8192 || strings.ContainsRune(in.Text, 0) ||
		(in.ReplyToSeq != nil && *in.ReplyToSeq <= 0) || len(in.Mentions) > maxMentions {
		return nil, nil, ErrInvalid
	}
	mentions = make([]string, 0, len(in.Mentions))
	for _, p := range in.Mentions {
		if !p.Valid() {
			return nil, nil, ErrInvalid
		}
		mentions = append(mentions, p.ID())
	}
	slices.Sort(mentions)
	for i := 1; i < len(mentions); i++ {
		if mentions[i] == mentions[i-1] {
			return nil, nil, ErrInvalid
		}
	}
	metadata, err = CanonicalizeMetadata(in.Metadata)
	if err != nil {
		return nil, nil, err
	}
	return mentions, metadata, nil
}

const messageColumns = "id, seq, sender, created_at, redacted_at, body, reply_to_seq, mentions, metadata"

// qualifiedMessageColumns is messageColumns read through a table alias.
func qualifiedMessageColumns(alias string) string {
	return alias + "." + strings.ReplaceAll(messageColumns, ", ", ", "+alias+".")
}

// messageRow scans messageColumns. Every field is nullable so that the same row
// works on the optional side of an outer join.
type messageRow struct {
	id, sender, body      sql.NullString
	seq, replyToSeq       sql.NullInt64
	createdAt, redactedAt sql.NullTime
	mentions              pq.StringArray
	metadata              []byte
}

func (r *messageRow) fields() []any {
	return []any{&r.id, &r.seq, &r.sender, &r.createdAt, &r.redactedAt, &r.body, &r.replyToSeq, &r.mentions, &r.metadata}
}

func (r *messageRow) message() (Message, error) {
	m := Message{ID: r.id.String, Sequence: r.seq.Int64, Sender: r.sender.String, CreatedAt: formatTimestamp(r.createdAt.Time)}
	if r.redactedAt.Valid {
		m.RedactedAt = formatTimestamp(r.redactedAt.Time)
		return m, nil
	}
	m.Text = r.body.String
	if r.replyToSeq.Valid {
		reply := r.replyToSeq.Int64
		m.ReplyToSeq = &reply
	}
	if len(r.mentions) > 0 {
		m.Mentions = []string(r.mentions)
	}
	var err error
	m.Metadata, err = storedMetadata(r.metadata)
	return m, err
}

func formatTimestamp(t time.Time) string { return t.UTC().Format(timestampFormat) }

// Send appends one message. A repeated client key returns the original message,
// or its tombstone, when the content is identical and ErrConflict when it is
// not. Idempotency is decided before reply and mention targets are checked, so
// a retry still succeeds after a mentioned member has left.
func (s Store) Send(ctx context.Context, app, id, who string, input Send) (Message, error) {
	var none Message
	mentions, metadata, err := input.normalize()
	if err != nil {
		return none, err
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return none, err
	}
	defer tx.Rollback()
	var kind string
	var lastSeq int64
	err = tx.QueryRowContext(ctx, "SELECT kind, last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE", app, id).Scan(&kind, &lastSeq)
	if err != nil {
		return none, hidden(err)
	}
	// Read membership in a fresh snapshot after the previous lock holder commits.
	var member int
	err = tx.QueryRowContext(ctx, "SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3", app, id, who).Scan(&member)
	if err != nil {
		return none, hidden(err)
	}

	var existing messageRow
	var existingHash string
	err = tx.QueryRowContext(ctx, "SELECT "+messageColumns+", send_hash FROM messages WHERE app=$1 AND conversation=$2 AND sender=$3 AND client_key=$4",
		app, id, who, input.ClientKey).Scan(append(existing.fields(), &existingHash)...)
	if err == nil {
		// The stored row may be a tombstone, so compare digests, not content.
		hash, err := ComputeSendHash(existing.id.String, input.Text, input.ReplyToSeq, mentions, metadata)
		if err != nil {
			return none, err
		}
		if subtle.ConstantTimeCompare([]byte(hash), []byte(existingHash)) != 1 {
			return none, ErrConflict
		}
		m, err := existing.message()
		if err != nil {
			return none, err
		}
		return m, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return none, err
	}

	// Sequences are contiguous and rows are only removed with their whole
	// conversation, so every sequence up to lastSeq exists.
	if input.ReplyToSeq != nil && *input.ReplyToSeq > lastSeq {
		return none, ErrReplyTargetNotFound
	}
	if len(mentions) > 0 {
		var found int
		err = tx.QueryRowContext(ctx, "SELECT count(*) FROM members WHERE app=$1 AND conversation=$2 AND principal = ANY($3::text[])",
			app, id, pq.Array(mentions)).Scan(&found)
		if err != nil {
			return none, err
		}
		if found != len(mentions) {
			return none, ErrMentionNotMember
		}
	}

	m := Message{Sequence: lastSeq + 1, Sender: who, Text: input.Text, Metadata: metadata}
	if input.ReplyToSeq != nil {
		reply := *input.ReplyToSeq
		m.ReplyToSeq = &reply
	}
	if len(mentions) > 0 {
		m.Mentions = mentions
	}
	if m.ID, err = newUUID(); err != nil {
		return none, err
	}
	hash, err := ComputeSendHash(m.ID, input.Text, input.ReplyToSeq, mentions, metadata)
	if err != nil {
		return none, err
	}
	// lib/pq sends []byte as bytea, so jsonb has to be bound as text.
	storedMeta := sql.NullString{String: string(metadata), Valid: metadata != nil}
	var createdAt time.Time
	err = tx.QueryRowContext(ctx, `INSERT INTO messages(app,conversation,seq,id,sender,client_key,body,reply_to_seq,mentions,metadata,send_hash,created_at)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,statement_timestamp()) RETURNING created_at`,
		app, id, m.Sequence, m.ID, who, input.ClientKey, input.Text, input.ReplyToSeq, pq.Array(mentions), storedMeta, hash).Scan(&createdAt)
	if err != nil {
		return none, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE conversations SET last_seq=$3, last_activity_at=GREATEST(last_activity_at, $4) WHERE app=$1 AND id=$2",
		app, id, m.Sequence, createdAt); err != nil {
		return none, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE members SET read_seq=GREATEST(read_seq, $4) WHERE app=$1 AND conversation=$2 AND principal=$3",
		app, id, who, m.Sequence); err != nil {
		return none, err
	}
	eventID, err := newUUID()
	if err != nil {
		return none, err
	}
	var insertedEventID string
	err = tx.QueryRowContext(ctx, `INSERT INTO outbox(id,app,conversation,seq,event_type,created_at,next_attempt_at)
 VALUES ($1,$2,$3,$4,'message.created.v1',$5,$5) ON CONFLICT DO NOTHING RETURNING id`,
		eventID, app, id, m.Sequence, createdAt).Scan(&insertedEventID)
	if err == nil {
		if _, err = tx.ExecContext(ctx, `INSERT INTO durable_events(event_id,app,event_type,conversation,conversation_kind,seq,message_id,sender,reply_to_seq,mentions,created_at)
 VALUES ($1,$2,'message.created.v1',$3,$4,$5,$6,$7,$8,$9,$10)`,
			insertedEventID, app, id, kind, m.Sequence, m.ID, who, input.ReplyToSeq, pq.Array(mentions), createdAt); err != nil {
			return none, err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return none, err
	}
	m.CreatedAt = formatTimestamp(createdAt)
	return m, tx.Commit()
}

// RedactMessage lets a current member recall their own message for 30 seconds.
// The row keeps its sequence as a tombstone. Repeating a redaction returns the
// tombstone at any later time and emits no further event.
func (s Store) RedactMessage(ctx context.Context, app, id, who string, seq int64) (Message, error) {
	var none Message
	if !uuidPattern.MatchString(id) || seq <= 0 {
		return none, ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return none, err
	}
	defer tx.Rollback()
	kind, err := lockConversationKind(ctx, tx, app, id)
	if err != nil {
		return none, err
	}
	if _, err = memberRole(ctx, tx, app, id, who); err != nil {
		return none, hidden(err)
	}

	var row messageRow
	var withinWindow bool
	var now time.Time
	err = tx.QueryRowContext(ctx, "SELECT "+messageColumns+`,
 (statement_timestamp() <= created_at + interval '30 seconds') AS within_window,
 GREATEST(statement_timestamp(), created_at) AS now_ts
 FROM messages WHERE app=$1 AND conversation=$2 AND seq=$3`, app, id, seq).Scan(append(row.fields(), &withinWindow, &now)...)
	if err != nil {
		return none, hidden(err)
	}
	if row.sender.String != who {
		return none, ErrHidden
	}
	if row.redactedAt.Valid {
		m, err := row.message()
		if err != nil {
			return none, err
		}
		return m, tx.Commit()
	}
	if !withinWindow {
		return none, ErrRecallWindowExpired
	}
	if _, err = tx.ExecContext(ctx, `UPDATE messages SET body=NULL, reply_to_seq=NULL, mentions='{}'::text[], metadata=NULL, redacted_at=$4
 WHERE app=$1 AND conversation=$2 AND seq=$3`, app, id, seq, now); err != nil {
		return none, err
	}
	// The conversation's last activity is unchanged: a recall is not activity.
	eventID, err := newUUID()
	if err != nil {
		return none, err
	}
	var insertedEventID string
	err = tx.QueryRowContext(ctx, `INSERT INTO outbox(id,app,conversation,seq,event_type,created_at,next_attempt_at)
 VALUES ($1,$2,$3,$4,'message.redacted.v1',$5,$5) ON CONFLICT DO NOTHING RETURNING id`,
		eventID, app, id, seq, now).Scan(&insertedEventID)
	if err == nil {
		if _, err = tx.ExecContext(ctx, `INSERT INTO durable_events(event_id,app,event_type,conversation,conversation_kind,seq,message_id,sender,reply_to_seq,mentions,created_at)
 VALUES ($1,$2,'message.redacted.v1',$3,$4,$5,$6,$7,NULL,'{}'::text[],$8)`,
			insertedEventID, app, id, kind, seq, row.id.String, row.sender.String, now); err != nil {
			return none, err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return none, err
	}
	tombstone := Message{
		ID:         row.id.String,
		Sequence:   row.seq.Int64,
		Sender:     row.sender.String,
		CreatedAt:  formatTimestamp(row.createdAt.Time),
		RedactedAt: formatTimestamp(now),
	}
	return tombstone, tx.Commit()
}

// HistoryOptions selects one page. After reads forwards from a sequence, Before
// reads backwards from one, and with neither the page is the latest messages.
type HistoryOptions struct {
	After  *int64
	Before *int64
	Limit  int
}

// HistoryResult holds messages in ascending sequence order and the
// conversation's last sequence in the same snapshot.
type HistoryResult struct {
	Messages []Message `json:"messages"`
	LastSeq  int64     `json:"last_seq"`
}

func (s Store) HistoryPage(ctx context.Context, app, id, who string, opts HistoryOptions) (HistoryResult, error) {
	var none HistoryResult
	if !uuidPattern.MatchString(id) || opts.Limit < 1 || opts.Limit > 100 || (opts.After != nil && opts.Before != nil) ||
		(opts.After != nil && *opts.After < 0) || (opts.Before != nil && *opts.Before < 1) {
		return none, ErrInvalid
	}
	page := " ORDER BY seq DESC LIMIT $4"
	args := []any{app, id, who, opts.Limit}
	switch {
	case opts.After != nil:
		page, args = " AND seq>$4 ORDER BY seq LIMIT $5", []any{app, id, who, *opts.After, opts.Limit}
	case opts.Before != nil:
		page, args = " AND seq<$4 ORDER BY seq DESC LIMIT $5", []any{app, id, who, *opts.Before, opts.Limit}
	}
	// A single snapshot distinguishes an authorized empty page from a hidden room.
	rows, err := s.DB.QueryContext(ctx, "SELECT c.last_seq, "+qualifiedMessageColumns("msg")+` FROM members me
 JOIN conversations c ON c.app=me.app AND c.id=me.conversation
 LEFT JOIN LATERAL (SELECT `+messageColumns+` FROM messages WHERE app=me.app AND conversation=me.conversation
 AND seq<=c.last_seq`+page+`) msg ON true
 WHERE me.app=$1 AND me.conversation=$2 AND me.principal=$3 ORDER BY msg.seq`, args...)
	if err != nil {
		return none, err
	}
	defer rows.Close()
	result := HistoryResult{Messages: []Message{}}
	member := false
	for rows.Next() {
		member = true
		var row messageRow
		if err = rows.Scan(append([]any{&result.LastSeq}, row.fields()...)...); err != nil {
			return none, err
		}
		if !row.seq.Valid {
			continue
		}
		m, err := row.message()
		if err != nil {
			return none, err
		}
		result.Messages = append(result.Messages, m)
	}
	if err = rows.Err(); err != nil {
		return none, err
	}
	if !member {
		return none, ErrHidden
	}
	return result, nil
}

// History is the forward-only form of HistoryPage.
func (s Store) History(ctx context.Context, app, id, who string, after int64, limit int) ([]Message, error) {
	page, err := s.HistoryPage(ctx, app, id, who, HistoryOptions{After: &after, Limit: limit})
	if err != nil {
		return nil, err
	}
	return page.Messages, nil
}

// ReadState is a member's read position in one conversation.
type ReadState struct {
	ReadSeq     int64 `json:"read_seq"`
	LastSeq     int64 `json:"last_seq"`
	UnreadCount int64 `json:"unread_count"`
}

// newReadState raises lastSeq to at least readSeq so an EvalPlanQual race
// against a concurrent same-user Send never reports a regressed read_seq or
// negative unread_count.
func newReadState(readSeq, lastSeq int64) ReadState {
	lastSeq = max(lastSeq, readSeq)
	return ReadState{ReadSeq: readSeq, LastSeq: lastSeq, UnreadCount: lastSeq - readSeq}
}

// MarkRead advances the caller's read position; it never moves backwards. It
// runs under explicit READ COMMITTED and locks only the caller's member row, so
// it does not queue behind sends.
func (s Store) MarkRead(ctx context.Context, app, id, who string, seq int64) (ReadState, error) {
	if !uuidPattern.MatchString(id) || seq < 0 {
		return ReadState{}, ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ReadState{}, err
	}
	defer tx.Rollback()
	var readSeq, lastSeq int64
	err = tx.QueryRowContext(ctx, `UPDATE members m SET read_seq = GREATEST(m.read_seq, $4) FROM conversations c
 WHERE m.app=$1 AND m.conversation=$2 AND m.principal=$3 AND c.app=m.app AND c.id=m.conversation AND $4 <= c.last_seq
 RETURNING m.read_seq, GREATEST(c.last_seq, m.read_seq)`, app, id, who, seq).Scan(&readSeq, &lastSeq)
	if errors.Is(err, sql.ErrNoRows) {
		var member bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3)`,
			app, id, who).Scan(&member); err != nil {
			return ReadState{}, err
		}
		if !member {
			return ReadState{}, ErrHidden
		}
		return ReadState{}, ErrInvalid
	}
	if err != nil {
		return ReadState{}, err
	}
	if err = tx.Commit(); err != nil {
		return ReadState{}, err
	}
	return newReadState(readSeq, lastSeq), nil
}
