package storage

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"strings"
)

type Message struct {
	ID       string `json:"id"`
	Sequence int64  `json:"seq"`
	Sender   string `json:"sender"`
	Text     string `json:"text"`
}
type Send struct {
	ClientKey string `json:"client_key"`
	Text      string `json:"text"`
}

var clientKey = regexp.MustCompile("^[A-Za-z0-9._-]{1,128}$")

func (in Send) Validate() error {
	if !clientKey.MatchString(in.ClientKey) || strings.TrimSpace(in.Text) == "" || len(in.Text) > 8192 || strings.ContainsRune(in.Text, 0) {
		return ErrInvalid
	}
	return nil
}

func (s Store) Send(ctx context.Context, app, id, who string, input Send) (Message, error) {
	var m Message
	if err := input.Validate(); err != nil {
		return m, err
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return m, err
	}
	defer tx.Rollback()
	var seq int64
	err = tx.QueryRowContext(ctx, "SELECT last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE", app, id).Scan(&seq)
	if err != nil {
		return m, hidden(err)
	}
	// Read membership in a fresh snapshot after the previous lock holder commits.
	var member int
	err = tx.QueryRowContext(ctx, "SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3", app, id, who).Scan(&member)
	if err != nil {
		return m, hidden(err)
	}
	err = tx.QueryRowContext(ctx, "SELECT id,seq,sender,body FROM messages WHERE app=$1 AND conversation=$2 AND sender=$3 AND client_key=$4", app, id, who, input.ClientKey).Scan(&m.ID, &m.Sequence, &m.Sender, &m.Text)
	if err == nil {
		if m.Text != input.Text {
			return m, ErrConflict
		}
		return m, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return m, err
	}
	m.Sequence = seq + 1
	m.Sender = who
	m.Text = input.Text
	err = tx.QueryRowContext(ctx, `INSERT INTO messages(app,conversation,seq,sender,client_key,body) VALUES($1,$2,$3,$4,$5,$6) RETURNING id`, app, id, m.Sequence, who, input.ClientKey, input.Text).Scan(&m.ID)
	if err != nil {
		return m, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE conversations SET last_seq=$3 WHERE app=$1 AND id=$2", app, id, m.Sequence); err != nil {
		return m, err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO outbox(app,conversation,seq,event_type) VALUES ($1,$2,$3,'message.created.v1')", app, id, m.Sequence); err != nil {
		return m, err
	}
	return m, tx.Commit()
}
func (s Store) History(ctx context.Context, app, id, who string, after int64, limit int) ([]Message, error) {
	// A single snapshot distinguishes an authorized empty page from a hidden room.
	rows, err := s.DB.QueryContext(ctx, `SELECT msg.id,msg.seq,msg.sender,msg.body FROM members me
 LEFT JOIN LATERAL (SELECT id,seq,sender,body FROM messages WHERE app=me.app AND conversation=me.conversation
 AND seq>$4 ORDER BY seq LIMIT $5) msg ON true
 WHERE me.app=$1 AND me.conversation=$2 AND me.principal=$3 ORDER BY msg.seq`, app, id, who, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []Message{}
	member := false
	for rows.Next() {
		member = true
		var id, who, body sql.NullString
		var seq sql.NullInt64
		if err = rows.Scan(&id, &seq, &who, &body); err != nil {
			return nil, err
		}
		if seq.Valid {
			result = append(result, Message{id.String, seq.Int64, who.String, body.String})
		}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if !member {
		return nil, ErrHidden
	}
	return result, nil
}
