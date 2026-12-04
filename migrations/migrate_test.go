package migrations

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"testing"
)

const stubDriverName = "migrations-test-stub"

var (
	stubOnce   sync.Once
	stubMu     sync.Mutex
	stubStates = map[string]*stubDBState{}
)

type stubDBState struct {
	mu               sync.Mutex
	tableExists      bool
	hasChecksumCol   bool
	hasAppliedAtCol  bool
	versions         map[int]*string // nil value represents SQL NULL checksum
	locked           bool
	foundationExecs  int
	updateExecs      int
	insertExecs      int
	commits          int
	rollbacks        int
	queryErr         error
	execErrOnPrefix  string
	execErr          error
	committedQueries []string
}

func newStubDB(t *testing.T, state *stubDBState) *sql.DB {
	t.Helper()
	stubOnce.Do(func() {
		sql.Register(stubDriverName, stubDriver{})
	})
	if state.versions == nil {
		state.versions = map[int]*string{}
	}
	dsn := fmt.Sprintf("stub-%s-%p", t.Name(), state)
	stubMu.Lock()
	stubStates[dsn] = state
	stubMu.Unlock()
	t.Cleanup(func() {
		stubMu.Lock()
		delete(stubStates, dsn)
		stubMu.Unlock()
	})
	db, err := sql.Open(stubDriverName, dsn)
	if err != nil {
		t.Fatalf("open stub db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

type stubDriver struct{}

func (stubDriver) Open(name string) (driver.Conn, error) {
	stubMu.Lock()
	st, ok := stubStates[name]
	stubMu.Unlock()
	if !ok {
		return nil, fmt.Errorf("unknown stub dsn %q", name)
	}
	return &stubConn{state: st}, nil
}

type stubConn struct {
	state *stubDBState
	tx    *stubTx
}

func (c *stubConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (c *stubConn) Close() error                        { return nil }
func (c *stubConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *stubConn) BeginTx(_ context.Context, _ driver.TxOptions) (driver.Tx, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	staged := make(map[int]*string, len(c.state.versions))
	for k, v := range c.state.versions {
		if v != nil {
			cp := *v
			staged[k] = &cp
		} else {
			staged[k] = nil
		}
	}
	tx := &stubTx{
		conn:            c,
		tableExists:     c.state.tableExists,
		hasChecksumCol:  c.state.hasChecksumCol,
		hasAppliedAtCol: c.state.hasAppliedAtCol,
		versions:        staged,
	}
	c.tx = tx
	return tx, nil
}

func (c *stubConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	if c.state.execErr != nil && (c.state.execErrOnPrefix == "" || strings.HasPrefix(strings.TrimSpace(query), c.state.execErrOnPrefix)) {
		return nil, c.state.execErr
	}
	if c.tx == nil {
		return nil, errors.New("unexpected non-transactional exec")
	}

	q := strings.TrimSpace(query)
	switch {
	case q == "SELECT pg_advisory_xact_lock(385962741)":
		c.tx.locked = true
	case strings.HasPrefix(q, "CREATE TABLE IF NOT EXISTS schema_versions"):
		c.tx.tableExists = true
		c.tx.hasChecksumCol = true
		c.tx.hasAppliedAtCol = true
	case q == "ALTER TABLE schema_versions ADD COLUMN IF NOT EXISTS checksum text":
		if !c.tx.tableExists {
			return nil, errors.New("schema_versions does not exist")
		}
		c.tx.hasChecksumCol = true
	case q == "ALTER TABLE schema_versions ADD COLUMN IF NOT EXISTS applied_at timestamptz NOT NULL DEFAULT now()":
		if !c.tx.tableExists {
			return nil, errors.New("schema_versions does not exist")
		}
		c.tx.hasAppliedAtCol = true
	case q == "UPDATE schema_versions SET checksum=$1 WHERE version=$2":
		if len(args) != 2 {
			return nil, errors.New("expected 2 args for update")
		}
		cs, ok := args[0].Value.(string)
		if !ok {
			return nil, errors.New("checksum arg must be string")
		}
		ver, ok := args[1].Value.(int64)
		if !ok {
			return nil, errors.New("version arg must be int64")
		}
		if _, exists := c.tx.versions[int(ver)]; !exists {
			return nil, errors.New("version not found")
		}
		cp := cs
		c.tx.versions[int(ver)] = &cp
		c.tx.updateExecs++
	case q == "INSERT INTO schema_versions(version, checksum) VALUES ($1, $2)":
		if len(args) != 2 {
			return nil, errors.New("expected 2 args for insert")
		}
		ver, ok := args[0].Value.(int64)
		if !ok {
			return nil, errors.New("version arg must be int64")
		}
		if _, exists := c.tx.versions[int(ver)]; exists {
			return nil, errors.New("duplicate schema_versions key")
		}
		var val *string
		if args[1].Value != nil {
			cs, ok := args[1].Value.(string)
			if !ok {
				return nil, errors.New("checksum arg must be string")
			}
			cp := cs
			val = &cp
		}
		c.tx.versions[int(ver)] = val
		c.tx.insertExecs++
	case q == strings.TrimSpace(foundation):
		c.tx.foundationExecs++
	default:
		return nil, fmt.Errorf("unexpected exec SQL: %q", q)
	}
	c.tx.queries = append(c.tx.queries, q)
	return driver.RowsAffected(1), nil
}

func (c *stubConn) QueryContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	if c.state.queryErr != nil {
		return nil, c.state.queryErr
	}

	q := strings.TrimSpace(query)
	switch q {
	case "SELECT version, checksum FROM schema_versions ORDER BY version":
		if c.tx == nil || !c.tx.tableExists || !c.tx.hasChecksumCol {
			return nil, errors.New("schema_versions missing or lacks checksum")
		}
		keys := make([]int, 0, len(c.tx.versions))
		for k := range c.tx.versions {
			keys = append(keys, k)
		}
		sort.Ints(keys)
		rows := make([][]driver.Value, 0, len(keys))
		for _, k := range keys {
			var cs driver.Value
			if c.tx.versions[k] != nil {
				cs = *c.tx.versions[k]
			}
			rows = append(rows, []driver.Value{int64(k), cs})
		}
		return &stubRows{cols: []string{"version", "checksum"}, data: rows}, nil

	case "SELECT COALESCE(MAX(version), 0) FROM schema_versions":
		if !c.state.tableExists {
			return nil, errors.New("relation schema_versions does not exist")
		}
		var maxVer int64
		first := true
		for k := range c.state.versions {
			if first || int64(k) > maxVer {
				maxVer = int64(k)
				first = false
			}
		}
		return &stubRows{cols: []string{"coalesce"}, data: [][]driver.Value{{maxVer}}}, nil

	default:
		return nil, fmt.Errorf("unexpected query SQL: %q", q)
	}
}

type stubTx struct {
	conn            *stubConn
	tableExists     bool
	hasChecksumCol  bool
	hasAppliedAtCol bool
	versions        map[int]*string
	locked          bool
	foundationExecs int
	updateExecs     int
	insertExecs     int
	queries         []string
}

func (t *stubTx) Commit() error {
	s := t.conn.state
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tableExists = t.tableExists
	s.hasChecksumCol = t.hasChecksumCol
	s.hasAppliedAtCol = t.hasAppliedAtCol
	s.versions = t.versions
	s.locked = s.locked || t.locked
	s.foundationExecs += t.foundationExecs
	s.updateExecs += t.updateExecs
	s.insertExecs += t.insertExecs
	s.committedQueries = append(s.committedQueries, t.queries...)
	s.commits++
	t.conn.tx = nil
	return nil
}

func (t *stubTx) Rollback() error {
	s := t.conn.state
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rollbacks++
	t.conn.tx = nil
	return nil
}

type stubRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *stubRows) Columns() []string { return r.cols }
func (r *stubRows) Close() error      { return nil }
func (r *stubRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func strPtr(s string) *string { return &s }

func TestRegistryOrderAndChecksums(t *testing.T) {
	list := Registry()
	if len(list) == 0 {
		t.Fatal("expected non-empty migration registry")
	}
	if list[0].Version != MinSupportedVersion {
		t.Fatalf("first migration version = %d, want %d", list[0].Version, MinSupportedVersion)
	}
	if list[len(list)-1].Version != MaxSupportedVersion {
		t.Fatalf("last migration version = %d, want %d", list[len(list)-1].Version, MaxSupportedVersion)
	}
	prev := 0
	for _, m := range list {
		if m.Version <= prev {
			t.Fatalf("migrations not strictly ordered: version %d after %d", m.Version, prev)
		}
		prev = m.Version
		if m.Name == "" || m.SQL == "" {
			t.Fatalf("migration %d missing name or SQL", m.Version)
		}
		sum := sha256.Sum256([]byte(m.SQL))
		want := hex.EncodeToString(sum[:])
		if m.Checksum != want {
			t.Fatalf("migration %d checksum = %q, want %q", m.Version, m.Checksum, want)
		}
		if len(m.Checksum) != 64 || m.Checksum != strings.ToLower(m.Checksum) {
			t.Fatalf("migration %d checksum is not lowercase hex sha256: %q", m.Version, m.Checksum)
		}
	}
	// Verify Registry returns a defensive copy.
	list[0].Name = "mutated"
	if Registry()[0].Name == "mutated" {
		t.Fatal("Registry() must return a copy")
	}
}

func TestApplyFreshAndIdempotent(t *testing.T) {
	state := &stubDBState{}
	db := newStubDB(t, state)
	wantChecksum := Registry()[0].Checksum

	// Fresh DB: version 0 -> 1 with checksum.
	if err := Apply(context.Background(), db); err != nil {
		t.Fatalf("fresh Apply failed: %v", err)
	}
	if !state.locked {
		t.Fatal("expected advisory transaction lock to be acquired")
	}
	if state.foundationExecs != 1 || state.insertExecs != 1 || state.commits != 1 {
		t.Fatalf("unexpected fresh counts: foundation=%d insert=%d commits=%d", state.foundationExecs, state.insertExecs, state.commits)
	}
	got := state.versions[1]
	if got == nil || *got != wantChecksum {
		t.Fatalf("stored checksum = %v, want %q", got, wantChecksum)
	}

	// Idempotent re-run on version 1.
	if err := Apply(context.Background(), db); err != nil {
		t.Fatalf("idempotent Apply failed: %v", err)
	}
	if state.foundationExecs != 1 || state.insertExecs != 1 || state.updateExecs != 0 || state.commits != 2 {
		t.Fatalf("unexpected idempotent counts: foundation=%d insert=%d update=%d commits=%d",
			state.foundationExecs, state.insertExecs, state.updateExecs, state.commits)
	}
}

func TestApplyLegacyBackfill(t *testing.T) {
	state := &stubDBState{
		tableExists: true,
		versions:    map[int]*string{1: nil}, // legacy F0 row without checksum column/value
	}
	db := newStubDB(t, state)
	wantChecksum := Registry()[0].Checksum

	if err := Apply(context.Background(), db); err != nil {
		t.Fatalf("legacy backfill Apply failed: %v", err)
	}
	if state.foundationExecs != 0 {
		t.Fatalf("foundation SQL should not re-run on legacy DB, got %d", state.foundationExecs)
	}
	if state.updateExecs != 1 || state.insertExecs != 0 || state.commits != 1 {
		t.Fatalf("unexpected backfill counts: update=%d insert=%d commits=%d", state.updateExecs, state.insertExecs, state.commits)
	}
	if !state.hasChecksumCol || !state.hasAppliedAtCol {
		t.Fatal("expected legacy schema_versions columns to be added")
	}
	if state.versions[1] == nil || *state.versions[1] != wantChecksum {
		t.Fatalf("backfilled checksum = %v, want %q", state.versions[1], wantChecksum)
	}
}

func TestApplyChecksumMismatch(t *testing.T) {
	for _, tc := range []struct {
		name     string
		checksum string
	}{
		{"different_hex", strings.Repeat("a", 64)},
		{"empty_non_null", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &stubDBState{
				tableExists:     true,
				hasChecksumCol:  true,
				hasAppliedAtCol: true,
				versions:        map[int]*string{1: strPtr(tc.checksum)},
			}
			db := newStubDB(t, state)
			err := Apply(context.Background(), db)
			if !errors.Is(err, ErrChecksumMismatch) {
				t.Fatalf("Apply err = %v, want ErrChecksumMismatch", err)
			}
			var verErr *SchemaVersionError
			if !errors.As(err, &verErr) || verErr.Version != 1 {
				t.Fatalf("Apply SchemaVersionError = %+v, want version 1", verErr)
			}
			if state.commits != 0 || state.rollbacks != 1 || state.foundationExecs != 0 {
				t.Fatalf("expected rollback without applying SQL: commits=%d rollbacks=%d foundation=%d",
					state.commits, state.rollbacks, state.foundationExecs)
			}
		})
	}
}

func TestApplyUnsupportedSchema(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version int
	}{
		{"future_version", 99},
		{"unknown_low_version", 0},
		{"negative_version", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &stubDBState{
				tableExists:     true,
				hasChecksumCol:  true,
				hasAppliedAtCol: true,
				versions:        map[int]*string{tc.version: nil},
			}
			db := newStubDB(t, state)
			err := Apply(context.Background(), db)
			if !errors.Is(err, ErrUnsupportedSchema) {
				t.Fatalf("Apply err = %v, want ErrUnsupportedSchema", err)
			}
			var verErr *SchemaVersionError
			if !errors.As(err, &verErr) || verErr.Version != tc.version {
				t.Fatalf("Apply SchemaVersionError = %+v, want version %d", verErr, tc.version)
			}
			if state.commits != 0 || state.rollbacks != 1 || state.foundationExecs != 0 {
				t.Fatalf("expected rollback without applying SQL: commits=%d rollbacks=%d foundation=%d",
					state.commits, state.rollbacks, state.foundationExecs)
			}
		})
	}
}

func TestCheckCompatibility(t *testing.T) {
	t.Run("supported_version_1", func(t *testing.T) {
		state := &stubDBState{
			tableExists: true,
			versions:    map[int]*string{1: strPtr(Registry()[0].Checksum)},
		}
		db := newStubDB(t, state)
		if err := CheckCompatibility(context.Background(), db); err != nil {
			t.Fatalf("CheckCompatibility returned unexpected error: %v", err)
		}
	})

	t.Run("version_0_empty_table", func(t *testing.T) {
		state := &stubDBState{
			tableExists: true,
			versions:    map[int]*string{},
		}
		db := newStubDB(t, state)
		err := CheckCompatibility(context.Background(), db)
		if !errors.Is(err, ErrUnsupportedSchema) {
			t.Fatalf("CheckCompatibility err = %v, want ErrUnsupportedSchema", err)
		}
		var verErr *SchemaVersionError
		if !errors.As(err, &verErr) || verErr.Version != 0 {
			t.Fatalf("CheckCompatibility SchemaVersionError = %+v, want version 0", verErr)
		}
	})

	t.Run("version_99_with_null_checksum", func(t *testing.T) {
		state := &stubDBState{
			tableExists: true,
			versions:    map[int]*string{1: strPtr(Registry()[0].Checksum), 99: nil},
		}
		db := newStubDB(t, state)
		err := CheckCompatibility(context.Background(), db)
		if !errors.Is(err, ErrUnsupportedSchema) {
			t.Fatalf("CheckCompatibility err = %v, want ErrUnsupportedSchema", err)
		}
		var verErr *SchemaVersionError
		if !errors.As(err, &verErr) || verErr.Version != 99 {
			t.Fatalf("CheckCompatibility SchemaVersionError = %+v, want version 99", verErr)
		}
	})

	t.Run("db_query_error", func(t *testing.T) {
		boom := errors.New("connection reset")
		state := &stubDBState{
			tableExists: true,
			versions:    map[int]*string{1: nil},
			queryErr:    boom,
		}
		db := newStubDB(t, state)
		err := CheckCompatibility(context.Background(), db)
		if !errors.Is(err, boom) {
			t.Fatalf("CheckCompatibility err = %v, want %v", err, boom)
		}
		if errors.Is(err, ErrUnsupportedSchema) {
			t.Fatal("DB failure must not be misclassified as ErrUnsupportedSchema")
		}
	})

	t.Run("missing_table_error", func(t *testing.T) {
		state := &stubDBState{tableExists: false}
		db := newStubDB(t, state)
		err := CheckCompatibility(context.Background(), db)
		if err == nil || errors.Is(err, ErrUnsupportedSchema) {
			t.Fatalf("expected DB error for missing table, got %v", err)
		}
	})
}
