package migrations

import (
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
)

const (
	MinSupportedVersion = 6
	MaxSupportedVersion = 6
)

var (
	ErrUnsupportedSchema = errors.New("unsupported schema version")
	ErrChecksumMismatch  = errors.New("migration checksum mismatch")
)

// SchemaVersionError attaches a low-cardinality schema version to a migration error.
type SchemaVersionError struct {
	Err     error
	Version int
}

func (e *SchemaVersionError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("migration version %d", e.Version)
	}
	return fmt.Sprintf("%s: version %d", e.Err.Error(), e.Version)
}

func (e *SchemaVersionError) Unwrap() error {
	return e.Err
}

//go:embed 001_foundation.sql
var foundation string

//go:embed 002_group_manager_lookup.sql
var groupManagerLookup string

//go:embed 003_invitations_discovery_provisioning.sql
var invitationsDiscoveryProvisioning string

//go:embed 004_outbox_worker_lease.sql
var outboxWorkerLease string

//go:embed 005_engine_readiness.sql
var engineReadiness string

//go:embed 006_durable_consumers.sql
var durableConsumers string

type Migration struct {
	Version  int
	Name     string
	SQL      string
	Checksum string
}

var registry = []Migration{
	newMigration(1, "001_foundation", foundation),
	newMigration(2, "002_group_manager_lookup", groupManagerLookup),
	newMigration(3, "003_invitations_discovery_provisioning", invitationsDiscoveryProvisioning),
	newMigration(4, "004_outbox_worker_lease", outboxWorkerLease),
	newMigration(5, "005_engine_readiness", engineReadiness),
	newMigration(6, "006_durable_consumers", durableConsumers),
}

func newMigration(version int, name, sqlText string) Migration {
	return Migration{
		Version:  version,
		Name:     name,
		SQL:      sqlText,
		Checksum: sha256Hex(sqlText),
	}
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// Registry returns a copy of the ordered migration list.
func Registry() []Migration {
	out := make([]Migration, len(registry))
	copy(out, registry)
	return out
}

func Apply(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("nil database")
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(385962741)"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_versions (
  version integer PRIMARY KEY,
  checksum text,
  applied_at timestamptz NOT NULL DEFAULT now()
)`); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "ALTER TABLE schema_versions ADD COLUMN IF NOT EXISTS checksum text"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "ALTER TABLE schema_versions ADD COLUMN IF NOT EXISTS applied_at timestamptz NOT NULL DEFAULT now()"); err != nil {
		return err
	}

	rows, err := tx.QueryContext(ctx, "SELECT version, checksum FROM schema_versions ORDER BY version")
	if err != nil {
		return err
	}
	type appliedRow struct {
		version  int
		checksum sql.NullString
	}
	var existing []appliedRow
	for rows.Next() {
		var row appliedRow
		if err = rows.Scan(&row.version, &row.checksum); err != nil {
			_ = rows.Close()
			return err
		}
		existing = append(existing, row)
	}
	if err = rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err = rows.Close(); err != nil {
		return err
	}

	known := make(map[int]Migration, len(registry))
	for _, m := range registry {
		known[m.Version] = m
	}

	applied := make(map[int]bool, len(existing))
	for i, row := range existing {
		if row.version > MaxSupportedVersion {
			return &SchemaVersionError{Err: ErrUnsupportedSchema, Version: row.version}
		}
		m, ok := known[row.version]
		if !ok || row.version != i+1 {
			return &SchemaVersionError{Err: ErrUnsupportedSchema, Version: row.version}
		}
		if !row.checksum.Valid {
			if _, err = tx.ExecContext(ctx, "UPDATE schema_versions SET checksum=$1 WHERE version=$2", m.Checksum, m.Version); err != nil {
				return err
			}
		} else if row.checksum.String != m.Checksum {
			return &SchemaVersionError{Err: ErrChecksumMismatch, Version: m.Version}
		}
		applied[row.version] = true
	}

	for _, m := range registry {
		if applied[m.Version] {
			continue
		}
		if _, err = tx.ExecContext(ctx, m.SQL); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO schema_versions(version, checksum) VALUES ($1, $2)", m.Version, m.Checksum); err != nil {
			return err
		}
	}

	return tx.Commit()
}

func CheckCompatibility(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("nil database")
	}
	var count, minVer, maxVer int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(MIN(version), 0), COALESCE(MAX(version), 0) FROM schema_versions").Scan(&count, &minVer, &maxVer); err != nil {
		return err
	}
	if count == 0 || minVer != 1 || count != maxVer || maxVer < MinSupportedVersion || maxVer > MaxSupportedVersion {
		return &SchemaVersionError{Err: ErrUnsupportedSchema, Version: maxVer}
	}
	return nil
}
