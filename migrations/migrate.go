package migrations

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
)

//go:embed 001_foundation.sql
var foundation string

func Apply(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(385962741)"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS schema_versions (version integer PRIMARY KEY)"); err != nil {
		return err
	}
	var version int
	if err = tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(version),0) FROM schema_versions").Scan(&version); err != nil {
		return err
	}
	switch version {
	case 0:
		if _, err = tx.ExecContext(ctx, foundation); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO schema_versions VALUES (1)"); err != nil {
			return err
		}
	case 1:
	default:
		return errors.New("unsupported schema version")
	}
	return tx.Commit()
}
