package storage

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"strings"

	"campusly.dev/messaging/internal/identity"
	"github.com/lib/pq"
)

var (
	ErrInvalid  = errors.New("invalid request")
	ErrHidden   = errors.New("unavailable conversation")
	ErrConflict = errors.New("idempotency conflict")
)

type Store struct{ DB *sql.DB }
type Conversation struct {
	Kind       string               `json:"kind"`
	Visibility string               `json:"visibility"`
	Admission  string               `json:"admission"`
	Members    []identity.Principal `json:"members"`
}

func (s Store) Create(ctx context.Context, app string, c Conversation) (string, error) {
	if len(c.Members) < 1 || len(c.Members) > 64 || (c.Visibility != "private" && c.Visibility != "public") ||
		(c.Admission != "managed" && c.Admission != "open") {
		return "", ErrInvalid
	}
	ids := make([]string, 0, len(c.Members))
	seen := map[string]bool{}
	for _, p := range c.Members {
		if !p.Valid() || seen[p.ID()] {
			return "", ErrInvalid
		}
		ids = append(ids, p.ID())
		seen[p.ID()] = true
	}
	var pair string
	switch c.Kind {
	case "direct":
		if len(ids) != 2 || c.Visibility != "private" || c.Admission != "managed" {
			return "", ErrInvalid
		}
		sort.Strings(ids)
		pair = strings.Join(ids, "|")
	case "group":
	default:
		return "", ErrInvalid
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	var id string
	if c.Kind == "direct" {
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
	} else {
		err = tx.QueryRowContext(ctx, `INSERT INTO conversations(app,kind,visibility,admission)
 VALUES ($1,$2,$3,$4) RETURNING id`, app, c.Kind, c.Visibility, c.Admission).Scan(&id)
	}
	if err != nil {
		return "", err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO members(app,conversation,principal)
 SELECT $1,$2,p FROM unnest($3::text[]) AS p ON CONFLICT DO NOTHING`, app, id, pq.Array(ids)); err != nil {
		return "", err
	}
	return id, tx.Commit()
}
func (s Store) Join(ctx context.Context, app, id, who string) error {
	var found bool
	return hidden(s.DB.QueryRowContext(ctx, `WITH target AS (
 SELECT id FROM conversations WHERE app=$1 AND id=$2 AND kind='group' AND admission='open' FOR UPDATE
 ), added AS (INSERT INTO members(app,conversation,principal) SELECT $1,id,$3 FROM target ON CONFLICT DO NOTHING)
 SELECT true FROM target`, app, id, who).Scan(&found))
}
func hidden(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrHidden
	}
	return err
}
