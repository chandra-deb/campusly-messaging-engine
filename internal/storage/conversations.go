package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"campusly.dev/messaging/internal/identity"
	"github.com/lib/pq"
)

var (
	ErrInvalid        = errors.New("invalid request")
	ErrHidden         = errors.New("unavailable conversation")
	ErrConflict       = errors.New("idempotency conflict")
	ErrLastManager    = errors.New("last manager")
	ErrAlreadyMember  = errors.New("already a member")
	ErrInvitePending  = errors.New("invitation already pending")
	ErrInviteAccepted = errors.New("invitation already accepted")

	ErrRecallWindowExpired = errors.New("recall window expired")
	ErrReplyTargetNotFound = errors.New("reply target not found")
	ErrMentionNotMember    = errors.New("mention target is not a member")
)

type Store struct {
	DB               *sql.DB
	RetryBackoffBase time.Duration
	RetryBackoffMax  time.Duration
	RandFloat64      func() float64
}

type SeedMember struct {
	Kind    string `json:"kind"`
	Subject string `json:"sub"`
	Role    string `json:"role,omitempty"`
}

func (m SeedMember) Principal() identity.Principal {
	return identity.Principal{Kind: m.Kind, Subject: m.Subject}
}

// UnmarshalJSON distinguishes an omitted role from explicit "role": "" or
// "role": null and enforces exact case-sensitive field names.
func (m *SeedMember) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil || raw == nil {
		return ErrInvalid
	}
	var out SeedMember
	for k, v := range raw {
		trimmed := bytes.TrimSpace(v)
		switch k {
		case "kind":
			if bytes.Equal(trimmed, []byte("null")) || json.Unmarshal(trimmed, &out.Kind) != nil {
				return ErrInvalid
			}
		case "sub":
			if bytes.Equal(trimmed, []byte("null")) || json.Unmarshal(trimmed, &out.Subject) != nil {
				return ErrInvalid
			}
		case "role":
			if bytes.Equal(trimmed, []byte("null")) || json.Unmarshal(trimmed, &out.Role) != nil {
				return ErrInvalid
			}
			if out.Role != "member" && out.Role != "manager" {
				return ErrInvalid
			}
		default:
			return ErrInvalid
		}
	}
	*m = out
	return nil
}

type Conversation struct {
	Kind       string       `json:"kind"`
	Visibility string       `json:"visibility"`
	Admission  string       `json:"admission"`
	Members    []SeedMember `json:"members"`
	ClientKey  *string      `json:"client_key,omitempty"`
}

func (c Conversation) Validate() error {
	_, _, err := c.validateMembers()
	return err
}

func (c Conversation) validateMembers() ([]string, []string, error) {
	if c.ClientKey != nil && (c.Kind != "group" || !clientKey.MatchString(*c.ClientKey)) {
		return nil, nil, ErrInvalid
	}
	if len(c.Members) < 1 || len(c.Members) > 64 || (c.Visibility != "private" && c.Visibility != "public") ||
		(c.Admission != "managed" && c.Admission != "open") {
		return nil, nil, ErrInvalid
	}
	switch c.Kind {
	case "direct":
		if len(c.Members) != 2 || c.Visibility != "private" || c.Admission != "managed" {
			return nil, nil, ErrInvalid
		}
	case "group":
	default:
		return nil, nil, ErrInvalid
	}
	ids := make([]string, 0, len(c.Members))
	roles := make([]string, 0, len(c.Members))
	seen := map[string]bool{}
	for _, m := range c.Members {
		p := m.Principal()
		principal := p.ID()
		if !p.Valid() || seen[principal] || (c.Kind == "direct" && m.Role != "") {
			return nil, nil, ErrInvalid
		}
		role := m.Role
		switch role {
		case "":
			role = "member"
		case "member", "manager":
		default:
			return nil, nil, ErrInvalid
		}
		ids = append(ids, principal)
		roles = append(roles, role)
		seen[principal] = true
	}
	return ids, roles, nil
}

func (c Conversation) provisionHash(roles []string) (string, error) {
	members := make([][3]string, len(c.Members))
	for i, m := range c.Members {
		members[i] = [3]string{m.Kind, m.Subject, roles[i]}
	}
	sort.Slice(members, func(i, j int) bool {
		if members[i][0] != members[j][0] {
			return members[i][0] < members[j][0]
		}
		return members[i][1] < members[j][1]
	})
	canonical, err := json.Marshal([]any{"group-provision-v1", "group", c.Visibility, c.Admission, members})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

func (s Store) Create(ctx context.Context, app, creator string, c Conversation) (string, error) {
	ids, roles, err := c.validateMembers()
	if err != nil {
		return "", err
	}
	var provisionHash string
	if c.ClientKey != nil {
		subject, service := strings.CutPrefix(creator, "service:")
		if !service || !(identity.Principal{Kind: "service", Subject: subject}).Valid() {
			return "", ErrInvalid
		}
		provisionHash, err = c.provisionHash(roles)
		if err != nil {
			return "", err
		}
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	var id string
	if c.Kind == "direct" {
		// Both roles are "member", so sorting the IDs preserves their role assignments.
		sort.Strings(ids)
		pair := strings.Join(ids, "|")
		const lookup = "SELECT id FROM conversations WHERE app=$1 AND direct_pair=$2"
		err = tx.QueryRowContext(ctx, lookup, app, pair).Scan(&id)
		if err == nil {
			return id, tx.Commit()
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
		err = tx.QueryRowContext(ctx, `INSERT INTO conversations(app,kind,visibility,admission,direct_pair)
 VALUES ($1,$2,$3,$4,$5) ON CONFLICT(app,direct_pair) DO NOTHING RETURNING id`, app, c.Kind, c.Visibility, c.Admission, pair).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			// A concurrent insert won. Its row and members are visible in this new snapshot.
			if err = tx.QueryRowContext(ctx, lookup, app, pair).Scan(&id); err != nil {
				return "", err
			}
			return id, tx.Commit()
		}
	} else if c.ClientKey != nil {
		if err := retiredProvisionKey(ctx, tx, app, creator, *c.ClientKey, provisionHash); err != nil {
			return "", err
		}
		err = tx.QueryRowContext(ctx, `INSERT INTO conversations(app,kind,visibility,admission,provision_creator,client_key,provision_hash)
 VALUES ($1,'group',$2,$3,$4,$5,$6)
 ON CONFLICT (app,provision_creator,client_key) WHERE client_key IS NOT NULL
 DO NOTHING RETURNING id`, app, c.Visibility, c.Admission, creator, *c.ClientKey, provisionHash).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			// The conflicting insert may have committed after the previous statement took its snapshot.
			var existingHash string
			err = tx.QueryRowContext(ctx, "SELECT id, provision_hash FROM conversations WHERE app=$1 AND provision_creator=$2 AND client_key=$3",
				app, creator, *c.ClientKey).Scan(&id, &existingHash)
			if errors.Is(err, sql.ErrNoRows) {
				// The conflicting group was deleted in between, which retired the key.
				if retired := retiredProvisionKey(ctx, tx, app, creator, *c.ClientKey, provisionHash); retired != nil {
					return "", retired
				}
			}
			if err != nil {
				return "", err
			}
			if existingHash != provisionHash {
				return "", ErrConflict
			}
			return id, tx.Commit()
		}
		// The insert waits out a concurrent deletion of the group holding this
		// key, so look again before admitting anyone to a replacement.
		if err == nil {
			if err := retiredProvisionKey(ctx, tx, app, creator, *c.ClientKey, provisionHash); err != nil {
				return "", err
			}
		}
	} else {
		err = tx.QueryRowContext(ctx, `INSERT INTO conversations(app,kind,visibility,admission)
 VALUES ($1,$2,$3,$4) RETURNING id`, app, c.Kind, c.Visibility, c.Admission).Scan(&id)
	}
	if err != nil {
		return "", err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO members(app,conversation,principal,role)
 SELECT $1,$2,p,r FROM unnest($3::text[], $4::text[]) AS t(p,r) ON CONFLICT DO NOTHING`,
		app, id, pq.Array(ids), pq.Array(roles)); err != nil {
		return "", err
	}
	for _, principal := range ids {
		if err = emitMemberEvent(ctx, tx, app, id, c.Kind, "member.added.v1", principal, 0); err != nil {
			return "", err
		}
	}
	return id, tx.Commit()
}

func (s Store) Join(ctx context.Context, app, id, who string) error {
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var kind, admission string
	var lastSeq int64
	err = tx.QueryRowContext(ctx, "SELECT kind, admission, last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE",
		app, id).Scan(&kind, &admission, &lastSeq)
	if err != nil {
		return hidden(err)
	}
	if kind != "group" || admission != "open" {
		return ErrHidden
	}

	// A new member starts fully read with joined_seq set to the current last_seq;
	// a repeated join keeps the existing row and emits no lifecycle event.
	res, err := tx.ExecContext(ctx, "INSERT INTO members(app,conversation,principal,read_seq,joined_seq,joined_at) VALUES ($1,$2,$3,$4,$4,statement_timestamp()) ON CONFLICT DO NOTHING",
		app, id, who, lastSeq)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 1 {
		if err = emitMemberEvent(ctx, tx, app, id, kind, "member.added.v1", who, lastSeq); err != nil {
			return err
		}
	}
	if err = closePendingInvitations(ctx, tx, app, id, who); err != nil {
		return err
	}
	return tx.Commit()
}

// DeleteGroup removes a group and everything in it. Its manager or an
// authorized service may do so. A provisioned group's key is retired so that a
// late retry of the original create cannot bring the group back.
func (s Store) DeleteGroup(ctx context.Context, app, id string, actor identity.Principal) error {
	if !uuidPattern.MatchString(id) || !actor.Valid() {
		return ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	kind, lastSeq, err := lockConversation(ctx, tx, app, id)
	if err != nil {
		return err
	}
	if kind != "group" {
		return ErrHidden
	}
	if actor.Kind != "service" {
		role, err := memberRole(ctx, tx, app, id, actor.ID())
		if err != nil {
			return hidden(err)
		}
		if role != "manager" {
			return ErrHidden
		}
	}

	// Snapshot current members before deleting them so the deletion event targets
	// the exact membership present when the group was removed.
	rows, err := tx.QueryContext(ctx, "SELECT principal FROM members WHERE app=$1 AND conversation=$2 ORDER BY principal", app, id)
	if err != nil {
		return err
	}
	var principals []string
	for rows.Next() {
		var principal string
		if err := rows.Scan(&principal); err != nil {
			_ = rows.Close()
			return err
		}
		principals = append(principals, principal)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}

	// The conversation lock already excludes every writer that follows the
	// conversations -> members -> invitations/messages -> outbox -> durable_events
	// order. Rows are deleted children first to satisfy the foreign keys.
	for _, statement := range []string{
		"DELETE FROM outbox WHERE app=$1 AND conversation=$2",
		"DELETE FROM messages WHERE app=$1 AND conversation=$2",
		"DELETE FROM invitations WHERE app=$1 AND conversation=$2",
		"DELETE FROM members WHERE app=$1 AND conversation=$2",
	} {
		if _, err := tx.ExecContext(ctx, statement, app, id); err != nil {
			return err
		}
	}
	var creator, key, hash sql.NullString
	err = tx.QueryRowContext(ctx, "DELETE FROM conversations WHERE app=$1 AND id=$2 RETURNING provision_creator, client_key, provision_hash",
		app, id).Scan(&creator, &key, &hash)
	if err != nil {
		return hidden(err)
	}
	var insertOrder int64
	if err := tx.QueryRowContext(ctx, `INSERT INTO durable_events(app,event_type,conversation,conversation_kind,seq,created_at)
 VALUES ($1,'conversation.deleted.v1',$2,'group',$3,statement_timestamp()) RETURNING insert_order`,
		app, id, lastSeq).Scan(&insertOrder); err != nil {
		return err
	}
	if len(principals) > 0 {
		if _, err := tx.ExecContext(ctx, `INSERT INTO durable_event_targets(insert_order,app,principal)
 SELECT $1,$2,p FROM unnest($3::text[]) AS t(p)`,
			insertOrder, app, pq.Array(principals)); err != nil {
			return err
		}
	}
	if key.Valid {
		if _, err := tx.ExecContext(ctx, `INSERT INTO retired_provision_keys(app,provision_creator,client_key,provision_hash)
 VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, app, creator.String, key.String, hash.String); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// retiredProvisionKey reports how a keyed create must fail because the group
// provisioned under its key was deleted, or nil when the key is not retired.
// An identical replay is hidden; different content is a conflict.
func retiredProvisionKey(ctx context.Context, tx *sql.Tx, app, creator, key, provisionHash string) error {
	var retiredHash string
	err := tx.QueryRowContext(ctx, "SELECT provision_hash FROM retired_provision_keys WHERE app=$1 AND provision_creator=$2 AND client_key=$3",
		app, creator, key).Scan(&retiredHash)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil
	case err != nil:
		return err
	case retiredHash == provisionHash:
		return ErrHidden
	default:
		return ErrConflict
	}
}

func (s Store) Leave(ctx context.Context, app, id, who string) error {
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	kind, lastSeq, err := lockConversation(ctx, tx, app, id)
	if err != nil {
		return err
	}
	// Check the caller's membership before inspecting the conversation kind.
	role, err := memberRole(ctx, tx, app, id, who)
	if err != nil {
		return hidden(err)
	}
	if kind != "group" {
		return ErrHidden
	}
	deleted, err := deleteMember(ctx, tx, app, id, who, role)
	if err != nil {
		return err
	}
	if deleted {
		if err = emitMemberEvent(ctx, tx, app, id, kind, "member.removed.v1", who, lastSeq); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s Store) RemoveMember(ctx context.Context, app, id string, target identity.Principal) error {
	if !target.Valid() {
		return ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	kind, lastSeq, err := lockConversation(ctx, tx, app, id)
	if err != nil {
		return err
	}
	if kind != "group" {
		return ErrHidden
	}
	principal := target.ID()
	role, err := memberRole(ctx, tx, app, id, principal)
	if errors.Is(err, sql.ErrNoRows) {
		return tx.Commit()
	}
	if err != nil {
		return err
	}
	deleted, err := deleteMember(ctx, tx, app, id, principal, role)
	if err != nil {
		return err
	}
	if deleted {
		if err = emitMemberEvent(ctx, tx, app, id, kind, "member.removed.v1", principal, lastSeq); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s Store) SetMemberRole(ctx context.Context, app, id string, target identity.Principal, role string) error {
	if !target.Valid() || (role != "member" && role != "manager") {
		return ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	kind, err := lockConversationKind(ctx, tx, app, id)
	if err != nil {
		return err
	}
	if kind != "group" {
		return ErrHidden
	}
	principal := target.ID()
	currentRole, err := memberRole(ctx, tx, app, id, principal)
	if err != nil {
		return hidden(err)
	}
	if currentRole == role {
		return tx.Commit()
	}
	if currentRole == "manager" && role == "member" {
		var hasOtherManager bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS (
 SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND role='manager' AND principal<>$3
 )`, app, id, principal).Scan(&hasOtherManager)
		if err != nil {
			return err
		}
		if !hasOtherManager {
			return ErrLastManager
		}
	}
	if _, err = tx.ExecContext(ctx, "UPDATE members SET role=$4 WHERE app=$1 AND conversation=$2 AND principal=$3",
		app, id, principal, role); err != nil {
		return err
	}
	return tx.Commit()
}

// Acquire the conversation lock in its own statement so subsequent membership
// statements see the previous lock holder's changes under READ COMMITTED.
func lockConversationKind(ctx context.Context, tx *sql.Tx, app, id string) (string, error) {
	var kind string
	err := tx.QueryRowContext(ctx, "SELECT kind FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE", app, id).Scan(&kind)
	return kind, hidden(err)
}

// lockConversation is lockConversationKind that also returns last_seq, the read
// position of a member admitted while the lock is held.
func lockConversation(ctx context.Context, tx *sql.Tx, app, id string) (string, int64, error) {
	var kind string
	var lastSeq int64
	err := tx.QueryRowContext(ctx, "SELECT kind, last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE", app, id).Scan(&kind, &lastSeq)
	return kind, lastSeq, hidden(err)
}

func memberRole(ctx context.Context, tx *sql.Tx, app, id, principal string) (string, error) {
	var role string
	err := tx.QueryRowContext(ctx, "SELECT role FROM members WHERE app=$1 AND conversation=$2 AND principal=$3",
		app, id, principal).Scan(&role)
	return role, err
}

func deleteMember(ctx context.Context, tx *sql.Tx, app, id, principal, role string) (bool, error) {
	if role == "manager" {
		var hasOtherManager, hasOtherMember bool
		err := tx.QueryRowContext(ctx, `SELECT
 EXISTS (SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND role='manager' AND principal<>$3),
 EXISTS (SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal<>$3)`,
			app, id, principal).Scan(&hasOtherManager, &hasOtherMember)
		if err != nil {
			return false, err
		}
		if !hasOtherManager && hasOtherMember {
			return false, ErrLastManager
		}
	}
	res, err := tx.ExecContext(ctx, "DELETE FROM members WHERE app=$1 AND conversation=$2 AND principal=$3", app, id, principal)
	if err != nil {
		return false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected == 1, nil
}

func emitMemberEvent(ctx context.Context, tx *sql.Tx, app, convID, kind, eventType, principal string, seq int64) error {
	var insertOrder int64
	if err := tx.QueryRowContext(ctx, `INSERT INTO durable_events(app,event_type,conversation,conversation_kind,seq,created_at)
 VALUES ($1,$2,$3,$4,$5,statement_timestamp()) RETURNING insert_order`,
		app, eventType, convID, kind, seq).Scan(&insertOrder); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO durable_event_targets(insert_order,app,principal) VALUES ($1,$2,$3)`,
		insertOrder, app, principal)
	return err
}

func hidden(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrHidden
	}
	return err
}
