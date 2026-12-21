package storage

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"campusly.dev/messaging/internal/identity"
)

type Member struct {
	Principal string `json:"principal"`
	Role      string `json:"role"`
	JoinedAt  string `json:"joined_at"`
}

type MemberPage struct {
	Members    []Member `json:"members"`
	NextCursor string   `json:"next_cursor,omitempty"`
}

type memberCursor struct {
	Version   int    `json:"v"`
	Principal string `json:"p"`
}

func encodeMemberCursor(principal string) string {
	data, _ := json.Marshal(memberCursor{Version: 1, Principal: principal})
	return base64.RawURLEncoding.EncodeToString(data)
}

func decodeMemberCursor(raw string) (string, error) {
	fields, err := decodeCursorFields(raw)
	if err != nil {
		return "", err
	}
	principal, ok := fields["p"].(string)
	kind, subject, _ := strings.Cut(principal, ":")
	if !ok || len(fields) != 2 || fields["v"] != json.Number("1") || !(identity.Principal{Kind: kind, Subject: subject}).Valid() {
		return "", ErrInvalid
	}
	return principal, nil
}

// AddMember admits a principal to a group on behalf of an authorized service.
// Repeating it for a current member succeeds unless it asks for another role,
// and never resets that member's read position. Either way any pending
// invitation is closed, so it cannot readmit the member after a later removal.
func (s Store) AddMember(ctx context.Context, app, id string, target SeedMember) error {
	principal := target.Principal()
	if !uuidPattern.MatchString(id) || !principal.Valid() ||
		(target.Role != "" && target.Role != "member" && target.Role != "manager") {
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
	current, err := memberRole(ctx, tx, app, id, principal.ID())
	switch {
	case err == nil:
		if target.Role != "" && target.Role != current {
			return ErrAlreadyMember
		}
	case errors.Is(err, sql.ErrNoRows):
		role := target.Role
		if role == "" {
			role = "member"
		}
		res, err := tx.ExecContext(ctx, `INSERT INTO members(app,conversation,principal,role,read_seq,joined_seq,joined_at)
 VALUES ($1,$2,$3,$4,$5,$5,statement_timestamp()) ON CONFLICT DO NOTHING`, app, id, principal.ID(), role, lastSeq)
		if err != nil {
			return err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 1 {
			if err := emitMemberEvent(ctx, tx, app, id, kind, "member.added.v1", principal.ID(), lastSeq); err != nil {
				return err
			}
		}
	default:
		return err
	}
	if err := closePendingInvitations(ctx, tx, app, id, principal.ID()); err != nil {
		return err
	}
	return tx.Commit()
}

// ListMembers pages through a conversation's members in principal order. A
// service sees any conversation in the app; other callers must be members.
func (s Store) ListMembers(ctx context.Context, app, id string, actor identity.Principal, cursor string, limit int) (MemberPage, error) {
	empty := MemberPage{Members: []Member{}}
	if !uuidPattern.MatchString(id) || !actor.Valid() || limit < 1 || limit > 100 {
		return empty, ErrInvalid
	}
	var after string
	if cursor != "" {
		var err error
		if after, err = decodeMemberCursor(cursor); err != nil {
			return empty, err
		}
	}

	// The anchor row separates an authorized empty page from a hidden
	// conversation, in the same snapshot as the members.
	anchor := "conversations c"
	where := " WHERE c.app=$1 AND c.id=$2"
	outer := "c.app AND conversation=c.id"
	args := []any{app, id}
	if actor.Kind != "service" {
		anchor = "members me"
		where = " WHERE me.app=$1 AND me.conversation=$2 AND me.principal=$3"
		outer = "me.app AND conversation=me.conversation"
		args = append(args, actor.ID())
	}
	lateral := " LEFT JOIN LATERAL (SELECT principal, role, joined_at FROM members WHERE app=" + outer
	if cursor != "" {
		args = append(args, after)
		lateral += " AND principal>$" + strconv.Itoa(len(args))
	}
	args = append(args, limit+1)
	lateral += " ORDER BY principal LIMIT $" + strconv.Itoa(len(args)) + ") m ON true"

	rows, err := s.DB.QueryContext(ctx, "SELECT m.principal, m.role, m.joined_at FROM "+anchor+lateral+where+" ORDER BY m.principal", args...)
	if err != nil {
		return empty, err
	}
	defer rows.Close()

	page := empty
	visible := false
	for rows.Next() {
		visible = true
		var principal, role sql.NullString
		var joinedAt sql.NullTime
		if err := rows.Scan(&principal, &role, &joinedAt); err != nil {
			return empty, err
		}
		if !principal.Valid {
			continue
		}
		if len(page.Members) == limit {
			page.NextCursor = encodeMemberCursor(page.Members[limit-1].Principal)
			break
		}
		page.Members = append(page.Members, Member{Principal: principal.String, Role: role.String, JoinedAt: formatTimestamp(joinedAt.Time)})
	}
	if err := rows.Err(); err != nil {
		return empty, err
	}
	if !visible {
		return empty, ErrHidden
	}
	if err := rows.Close(); err != nil {
		return empty, err
	}
	return page, nil
}
