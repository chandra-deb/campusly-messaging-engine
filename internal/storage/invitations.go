package storage

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"campusly.dev/messaging/internal/identity"
)

const (
	DefaultInviteTTLSeconds int64 = 86400
	MinInviteTTLSeconds     int64 = 1
	MaxInviteTTLSeconds     int64 = 604800
)

type Invitation struct {
	ID             string `json:"id"`
	ConversationID string `json:"conversation_id"`
	Inviter        string `json:"inviter"`
	Invitee        string `json:"invitee"`
	Status         string `json:"status"`
	CreatedAt      string `json:"created_at"`
	ExpiresAt      string `json:"expires_at"`
	ResolvedAt     string `json:"resolved_at,omitempty"`
}

type InvitationPage struct {
	Invitations []Invitation `json:"invitations"`
	NextCursor  string       `json:"next_cursor,omitempty"`
}

type CreateInviteInput struct {
	Kind       string `json:"kind"`
	Subject    string `json:"sub"`
	TTLSeconds *int64 `json:"ttl_seconds,omitempty"`
}

func (in CreateInviteInput) Validate() (identity.Principal, int64, error) {
	invitee := identity.Principal{Kind: in.Kind, Subject: in.Subject}
	ttl := DefaultInviteTTLSeconds
	if in.TTLSeconds != nil {
		ttl = *in.TTLSeconds
	}
	if !invitee.Valid() || ttl < MinInviteTTLSeconds || ttl > MaxInviteTTLSeconds {
		return identity.Principal{}, 0, ErrInvalid
	}
	return invitee, ttl, nil
}

type invitationRecord struct {
	Invitation
	createdAt  time.Time
	expiresAt  time.Time
	resolvedAt sql.NullTime
}

func (r *invitationRecord) fields() []any {
	return []any{&r.ID, &r.ConversationID, &r.Inviter, &r.Invitee, &r.Status, &r.createdAt, &r.expiresAt}
}

func (r invitationRecord) formatted() Invitation {
	inv := r.Invitation
	inv.CreatedAt = r.createdAt.UTC().Format(timestampFormat)
	inv.ExpiresAt = r.expiresAt.UTC().Format(timestampFormat)
	if r.resolvedAt.Valid {
		inv.ResolvedAt = r.resolvedAt.Time.UTC().Format(timestampFormat)
	}
	return inv
}

const invitationColumns = "id, conversation, inviter, invitee, status, created_at, expires_at"

// All invitation writes serialize on the conversation row. Membership and
// invitation state are read in later statements, after any lock wait.
func lockInvitationGroup(ctx context.Context, tx *sql.Tx, app, conversationID string) error {
	kind, err := lockConversationKind(ctx, tx, app, conversationID)
	if err != nil {
		return err
	}
	if kind != "group" {
		return ErrHidden
	}
	return nil
}

func authorizeInvitationManager(ctx context.Context, tx *sql.Tx, app, conversationID string, actor identity.Principal) error {
	if err := lockInvitationGroup(ctx, tx, app, conversationID); err != nil {
		return err
	}
	if actor.Kind == "service" {
		return nil
	}
	role, err := memberRole(ctx, tx, app, conversationID, actor.ID())
	if err != nil {
		return hidden(err)
	}
	if role != "manager" {
		return ErrHidden
	}
	return nil
}

func invitationMembership(ctx context.Context, tx *sql.Tx, app, conversationID, principal string) (bool, error) {
	var member bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (
 SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3
 )`, app, conversationID, principal).Scan(&member)
	return member, err
}

func (s Store) CreateInvitation(ctx context.Context, app, conversationID string, actor identity.Principal, input CreateInviteInput) (Invitation, error) {
	if !actor.Valid() || !uuidPattern.MatchString(conversationID) {
		return Invitation{}, ErrInvalid
	}
	invitee, ttl, err := input.Validate()
	if err != nil {
		return Invitation{}, err
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Invitation{}, err
	}
	defer tx.Rollback()

	if err := authorizeInvitationManager(ctx, tx, app, conversationID, actor); err != nil {
		return Invitation{}, err
	}
	isMember, err := invitationMembership(ctx, tx, app, conversationID, invitee.ID())
	if err != nil {
		return Invitation{}, err
	}
	if isMember {
		return Invitation{}, ErrAlreadyMember
	}
	if _, err := tx.ExecContext(ctx, `UPDATE invitations
 SET status = 'expired', resolved_at = statement_timestamp()
 WHERE app = $1 AND conversation = $2 AND invitee = $3 AND status = 'pending' AND expires_at <= statement_timestamp()`,
		app, conversationID, invitee.ID()); err != nil {
		return Invitation{}, err
	}
	var r invitationRecord
	err = tx.QueryRowContext(ctx, `INSERT INTO invitations(app, conversation, inviter, invitee, created_at, expires_at)
 VALUES ($1, $2, $3, $4, statement_timestamp(), statement_timestamp() + make_interval(secs => $5))
 ON CONFLICT (app, conversation, invitee) WHERE status = 'pending'
 DO NOTHING
 RETURNING `+invitationColumns, app, conversationID, actor.ID(), invitee.ID(), ttl).Scan(r.fields()...)
	if errors.Is(err, sql.ErrNoRows) {
		return Invitation{}, ErrInvitePending
	}
	if err != nil {
		return Invitation{}, err
	}
	return r.formatted(), tx.Commit()
}

func (s Store) RevokeInvitation(ctx context.Context, app, conversationID, inviteID string, actor identity.Principal) error {
	if !actor.Valid() || !uuidPattern.MatchString(conversationID) || !uuidPattern.MatchString(inviteID) {
		return ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := authorizeInvitationManager(ctx, tx, app, conversationID, actor); err != nil {
		return err
	}
	var status string
	var overdue bool
	var now time.Time
	err = tx.QueryRowContext(ctx, `SELECT status, expires_at <= statement_timestamp() AS overdue, statement_timestamp()
 FROM invitations WHERE app=$1 AND conversation=$2 AND id=$3`, app, conversationID, inviteID).Scan(&status, &overdue, &now)
	if err != nil {
		return hidden(err)
	}
	switch status {
	case "accepted":
		return ErrInviteAccepted
	case "revoked", "declined", "expired", "superseded":
		return tx.Commit()
	case "pending":
		query := "UPDATE invitations SET status='revoked', resolved_at=$4"
		if overdue {
			query = "UPDATE invitations SET status='expired', resolved_at=$4"
		}
		res, err := tx.ExecContext(ctx, query+" WHERE app=$1 AND conversation=$2 AND id=$3 AND status='pending'",
			app, conversationID, inviteID, now)
		if err != nil {
			return err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected != 1 {
			return ErrHidden
		}
		return tx.Commit()
	default:
		return errors.New("unexpected invitation status")
	}
}

// Read only the immutable conversation ID before locking. The bound invitee
// avoids acquiring a room lock for a caller who cannot act on the invitation.
func invitedConversation(ctx context.Context, tx *sql.Tx, app, inviteID, invitee string) (string, error) {
	var conversationID string
	err := tx.QueryRowContext(ctx, "SELECT conversation FROM invitations WHERE app=$1 AND id=$2 AND invitee=$3",
		app, inviteID, invitee).Scan(&conversationID)
	return conversationID, hidden(err)
}

// closePendingInvitations resolves the pending invitation of a principal who was
// admitted by another route, so that it cannot readmit them after a removal.
func closePendingInvitations(ctx context.Context, tx *sql.Tx, app, conversationID, principal string) error {
	_, err := tx.ExecContext(ctx, `UPDATE invitations
 SET status = CASE WHEN expires_at <= statement_timestamp() THEN 'expired' ELSE 'superseded' END,
     resolved_at = statement_timestamp()
 WHERE app=$1 AND conversation=$2 AND invitee=$3 AND status='pending'`, app, conversationID, principal)
	return err
}

func (s Store) AcceptInvitation(ctx context.Context, app, inviteID string, actor identity.Principal) (Invitation, error) {
	if !actor.Valid() || !uuidPattern.MatchString(inviteID) {
		return Invitation{}, ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Invitation{}, err
	}
	defer tx.Rollback()

	invitee := actor.ID()
	conversationID, err := invitedConversation(ctx, tx, app, inviteID, invitee)
	if err != nil {
		return Invitation{}, err
	}
	kind, lastSeq, err := lockConversation(ctx, tx, app, conversationID)
	if err != nil {
		return Invitation{}, err
	}
	if kind != "group" {
		return Invitation{}, ErrHidden
	}
	isMember, err := invitationMembership(ctx, tx, app, conversationID, invitee)
	if err != nil {
		return Invitation{}, err
	}
	var r invitationRecord
	var live bool
	var now time.Time
	err = tx.QueryRowContext(ctx, `SELECT `+invitationColumns+`, resolved_at, (expires_at > statement_timestamp()) AS live, statement_timestamp()
 FROM invitations WHERE app=$1 AND conversation=$2 AND id=$3 AND invitee=$4`,
		app, conversationID, inviteID, invitee).Scan(append(r.fields(), &r.resolvedAt, &live, &now)...)
	if err != nil {
		return Invitation{}, hidden(err)
	}
	if r.Status == "accepted" && isMember {
		return r.formatted(), tx.Commit()
	}
	if r.Status != "pending" || !live {
		return Invitation{}, ErrHidden
	}

	if !isMember {
		res, err := tx.ExecContext(ctx, `INSERT INTO members(app, conversation, principal, role, read_seq, joined_seq, joined_at)
 VALUES ($1, $2, $3, 'member', $4, $4, statement_timestamp()) ON CONFLICT (app, conversation, principal) DO NOTHING`,
			app, conversationID, invitee, lastSeq)
		if err != nil {
			return Invitation{}, err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return Invitation{}, err
		}
		if affected == 1 {
			if err := emitMemberEvent(ctx, tx, app, conversationID, kind, "member.added.v1", invitee, lastSeq); err != nil {
				return Invitation{}, err
			}
		}
	}
	err = tx.QueryRowContext(ctx, `UPDATE invitations SET status='accepted', resolved_at=$5
 WHERE app=$1 AND conversation=$2 AND id=$3 AND invitee=$4 AND status='pending' AND expires_at > $5
 RETURNING `+invitationColumns+`, resolved_at`, app, conversationID, inviteID, invitee, now).Scan(append(r.fields(), &r.resolvedAt)...)
	if err != nil {
		return Invitation{}, hidden(err)
	}
	return r.formatted(), tx.Commit()
}

func (s Store) DeclineInvitation(ctx context.Context, app, inviteID string, actor identity.Principal) error {
	if !actor.Valid() || !uuidPattern.MatchString(inviteID) {
		return ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	invitee := actor.ID()
	conversationID, err := invitedConversation(ctx, tx, app, inviteID, invitee)
	if err != nil {
		return err
	}
	if err := lockInvitationGroup(ctx, tx, app, conversationID); err != nil {
		return err
	}
	isMember, err := invitationMembership(ctx, tx, app, conversationID, invitee)
	if err != nil {
		return err
	}
	var status string
	var live bool
	var now time.Time
	err = tx.QueryRowContext(ctx, `SELECT status, (expires_at > statement_timestamp()) AS live, statement_timestamp()
 FROM invitations WHERE app=$1 AND conversation=$2 AND id=$3 AND invitee=$4`,
		app, conversationID, inviteID, invitee).Scan(&status, &live, &now)
	if err != nil {
		return hidden(err)
	}
	if status == "declined" {
		return tx.Commit()
	}
	if status == "accepted" && isMember {
		return ErrInviteAccepted
	}
	if status != "pending" || !live {
		return ErrHidden
	}

	result, err := tx.ExecContext(ctx, `UPDATE invitations SET status='declined', resolved_at=$5
 WHERE app=$1 AND conversation=$2 AND id=$3 AND invitee=$4 AND status='pending' AND expires_at > $5`,
		app, conversationID, inviteID, invitee, now)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return ErrHidden
	}
	return tx.Commit()
}

func (s Store) ListRoomInvitations(ctx context.Context, app, conversationID string, actor identity.Principal, cursor string, limit int) (InvitationPage, error) {
	if !actor.Valid() || !uuidPattern.MatchString(conversationID) || limit < 1 || limit > 100 {
		return InvitationPage{}, ErrInvalid
	}
	cur, err := decodePageCursor(cursor, nil)
	if err != nil {
		return InvitationPage{}, err
	}

	const selectRoom = "SELECT inv.id, inv.conversation, inv.inviter, inv.invitee, inv.status, inv.created_at, inv.expires_at FROM "
	anchor := "conversations c"
	where := " WHERE c.app=$1 AND c.id=$2 AND c.kind='group'"
	args := []any{app, conversationID}
	if actor.Kind != "service" {
		anchor = "members me JOIN conversations c ON c.app=me.app AND c.id=me.conversation"
		where = " WHERE me.app=$1 AND me.conversation=$2 AND me.principal=$3 AND me.role='manager' AND c.kind='group'"
		args = append(args, actor.ID())
	}

	const lateral = ` LEFT JOIN LATERAL (SELECT ` + invitationColumns + ` FROM invitations
 WHERE app=c.app AND conversation=c.id AND status='pending' AND expires_at > statement_timestamp()`
	const order = " ORDER BY created_at DESC, id DESC LIMIT "
	pageClause := order + "$3"
	switch {
	case cursor == "" && actor.Kind != "service":
		pageClause = order + "$4"
	case cursor != "" && actor.Kind == "service":
		pageClause = " AND (created_at, id) < ($3::timestamptz, $4::uuid)" + order + "$5"
	case cursor != "":
		pageClause = " AND (created_at, id) < ($4::timestamptz, $5::uuid)" + order + "$6"
	}
	if cursor != "" {
		args = append(args, time.UnixMicro(cur.Time).UTC(), cur.ID)
	}
	args = append(args, limit+1)
	query := selectRoom + anchor + lateral + pageClause + ") inv ON true" + where + " ORDER BY inv.created_at DESC, inv.id DESC"
	rows, err := s.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return InvitationPage{}, err
	}
	return readInvitationPage(rows, limit, true)
}

func (s Store) ListIncomingInvitations(ctx context.Context, app string, actor identity.Principal, cursor string, limit int) (InvitationPage, error) {
	if !actor.Valid() || limit < 1 || limit > 100 {
		return InvitationPage{}, ErrInvalid
	}
	cur, err := decodePageCursor(cursor, nil)
	if err != nil {
		return InvitationPage{}, err
	}

	const selectIncoming = `SELECT ` + invitationColumns + ` FROM invitations
 WHERE app=$1 AND invitee=$2 AND status='pending' AND expires_at > statement_timestamp()`
	const order = " ORDER BY created_at DESC, id DESC LIMIT "
	query := selectIncoming + order + "$3"
	args := []any{app, actor.ID(), limit + 1}
	if cursor != "" {
		query = selectIncoming + " AND (created_at, id) < ($3::timestamptz, $4::uuid)" + order + "$5"
		args = []any{app, actor.ID(), time.UnixMicro(cur.Time).UTC(), cur.ID, limit + 1}
	}
	rows, err := s.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return InvitationPage{}, err
	}
	return readInvitationPage(rows, limit, false)
}

func readInvitationPage(rows *sql.Rows, limit int, roomList bool) (InvitationPage, error) {
	defer rows.Close()
	page := InvitationPage{Invitations: []Invitation{}}
	var sawRow bool
	var lastCreatedAt time.Time
	for rows.Next() {
		sawRow = true
		var id, conversationID, inviter, invitee, status sql.NullString
		var createdAt, expiresAt sql.NullTime
		if err := rows.Scan(&id, &conversationID, &inviter, &invitee, &status, &createdAt, &expiresAt); err != nil {
			return InvitationPage{}, err
		}
		// An authorized room has an anchor row even when its lateral page is empty.
		if !id.Valid {
			continue
		}
		if len(page.Invitations) == limit {
			last := page.Invitations[limit-1]
			page.NextCursor = encodePageCursor(lastCreatedAt, last.ID, nil)
			break
		}
		page.Invitations = append(page.Invitations, Invitation{
			ID: id.String, ConversationID: conversationID.String, Inviter: inviter.String, Invitee: invitee.String, Status: status.String,
			CreatedAt: createdAt.Time.UTC().Format(timestampFormat), ExpiresAt: expiresAt.Time.UTC().Format(timestampFormat),
		})
		lastCreatedAt = createdAt.Time
	}
	if err := rows.Err(); err != nil {
		return InvitationPage{}, err
	}
	if roomList && !sawRow {
		return InvitationPage{}, ErrHidden
	}
	if err := rows.Close(); err != nil {
		return InvitationPage{}, err
	}
	return page, nil
}
