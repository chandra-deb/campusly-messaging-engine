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
	"maps"
	"slices"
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
	mu                    sync.Mutex
	tableExists           bool
	hasChecksumCol        bool
	hasAppliedAtCol       bool
	versions              map[int]*string // nil value represents SQL NULL checksum
	locked                bool
	foundationExecs       int
	managerIndexExecs     int
	provisioningExecs     int
	outboxLeaseExecs      int
	readinessExecs        int
	durableConsumersExecs int
	updateExecs           int
	insertExecs           int
	commits               int
	rollbacks             int
	queryErr              error
	execErrOnPrefix       string
	execErr               error
	committedQueries      []string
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

func (c *stubConn) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if opts.ReadOnly || opts.Isolation != driver.IsolationLevel(sql.LevelReadCommitted) {
		return nil, fmt.Errorf("unexpected migration tx options: %+v", opts)
	}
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
		if !c.tx.tableExists {
			c.tx.tableExists = true
			c.tx.hasChecksumCol = true
			c.tx.hasAppliedAtCol = true
		}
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
	case q == strings.TrimSpace(groupManagerLookup):
		c.tx.managerIndexExecs++
	case q == strings.TrimSpace(invitationsDiscoveryProvisioning):
		c.tx.provisioningExecs++
	case q == strings.TrimSpace(outboxWorkerLease):
		c.tx.outboxLeaseExecs++
	case q == strings.TrimSpace(engineReadiness):
		c.tx.readinessExecs++
	case q == strings.TrimSpace(durableConsumers):
		c.tx.durableConsumersExecs++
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

	case "SELECT COUNT(*), COALESCE(MIN(version), 0), COALESCE(MAX(version), 0) FROM schema_versions":
		if !c.state.tableExists {
			return nil, errors.New("relation schema_versions does not exist")
		}
		var count, minVer, maxVer int64
		first := true
		for k := range c.state.versions {
			v := int64(k)
			count++
			if first || v < minVer {
				minVer = v
			}
			if first || v > maxVer {
				maxVer = v
			}
			first = false
		}
		return &stubRows{cols: []string{"count", "min", "max"}, data: [][]driver.Value{{count, minVer, maxVer}}}, nil

	default:
		return nil, fmt.Errorf("unexpected query SQL: %q", q)
	}
}

type stubTx struct {
	conn                  *stubConn
	tableExists           bool
	hasChecksumCol        bool
	hasAppliedAtCol       bool
	versions              map[int]*string
	locked                bool
	foundationExecs       int
	managerIndexExecs     int
	provisioningExecs     int
	outboxLeaseExecs      int
	readinessExecs        int
	durableConsumersExecs int
	updateExecs           int
	insertExecs           int
	queries               []string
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
	s.managerIndexExecs += t.managerIndexExecs
	s.provisioningExecs += t.provisioningExecs
	s.outboxLeaseExecs += t.outboxLeaseExecs
	s.readinessExecs += t.readinessExecs
	s.durableConsumersExecs += t.durableConsumersExecs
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
	if MinSupportedVersion != 6 || MaxSupportedVersion != 6 {
		t.Fatalf("supported schema range = %d..%d, want 6..6", MinSupportedVersion, MaxSupportedVersion)
	}
	list := Registry()
	wantNames := []string{
		"001_foundation", "002_group_manager_lookup", "003_invitations_discovery_provisioning", "004_outbox_worker_lease",
		"005_engine_readiness", "006_durable_consumers",
	}
	if len(list) != len(wantNames) {
		t.Fatalf("migration count = %d, want %d", len(list), len(wantNames))
	}
	for i, m := range list {
		if m.Version != i+1 || m.Name != wantNames[i] {
			t.Fatalf("migration %d = (%d, %q), want (%d, %q)", i, m.Version, m.Name, i+1, wantNames[i])
		}
		if m.SQL == "" {
			t.Fatalf("migration %d missing SQL", m.Version)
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

	// Apply all six migrations in one advisory-locked transaction.
	if err := Apply(context.Background(), db); err != nil {
		t.Fatalf("fresh Apply failed: %v", err)
	}
	if !state.locked {
		t.Fatal("expected advisory transaction lock to be acquired")
	}
	if state.foundationExecs != 1 || state.managerIndexExecs != 1 || state.provisioningExecs != 1 ||
		state.outboxLeaseExecs != 1 || state.readinessExecs != 1 || state.durableConsumersExecs != 1 ||
		state.insertExecs != 6 || state.commits != 1 {
		t.Fatalf("unexpected fresh counts: foundation=%d index=%d provisioning=%d outbox=%d readiness=%d durable=%d inserts=%d commits=%d",
			state.foundationExecs, state.managerIndexExecs, state.provisioningExecs, state.outboxLeaseExecs,
			state.readinessExecs, state.durableConsumersExecs, state.insertExecs, state.commits)
	}
	insert := "INSERT INTO schema_versions(version, checksum) VALUES ($1, $2)"
	want := []string{
		strings.TrimSpace(foundation), insert,
		strings.TrimSpace(groupManagerLookup), insert,
		strings.TrimSpace(invitationsDiscoveryProvisioning), insert,
		strings.TrimSpace(outboxWorkerLease), insert,
		strings.TrimSpace(engineReadiness), insert,
		strings.TrimSpace(durableConsumers), insert,
	}
	if got := state.committedQueries; len(got) < len(want) || !slices.Equal(got[len(got)-len(want):], want) {
		t.Fatal("expected all migrations in registry order, each followed by its version insert")
	}
	assertAppliedChecksums(t, state)

	// Re-running at version 6 leaves every migration and checksum in place.
	if err := Apply(context.Background(), db); err != nil {
		t.Fatalf("idempotent Apply failed: %v", err)
	}
	if state.foundationExecs != 1 || state.managerIndexExecs != 1 || state.provisioningExecs != 1 ||
		state.outboxLeaseExecs != 1 || state.readinessExecs != 1 || state.durableConsumersExecs != 1 ||
		state.insertExecs != 6 || state.updateExecs != 0 || state.commits != 2 {
		t.Fatalf("unexpected idempotent counts: foundation=%d index=%d provisioning=%d outbox=%d readiness=%d durable=%d inserts=%d updates=%d commits=%d",
			state.foundationExecs, state.managerIndexExecs, state.provisioningExecs, state.outboxLeaseExecs,
			state.readinessExecs, state.durableConsumersExecs, state.insertExecs, state.updateExecs, state.commits)
	}
	assertAppliedChecksums(t, state)
}

func TestApplyUpgradeFromVersion1(t *testing.T) {
	for _, tc := range []struct {
		name        string
		checksum    *string
		hasColumns  bool
		wantUpdates int
	}{
		{"valid_checksum", strPtr(Registry()[0].Checksum), true, 0},
		{"null_checksum", nil, true, 1},
		{"legacy_table_without_columns", nil, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &stubDBState{
				tableExists:     true,
				hasChecksumCol:  tc.hasColumns,
				hasAppliedAtCol: tc.hasColumns,
				versions:        map[int]*string{1: tc.checksum},
			}
			if err := Apply(t.Context(), newStubDB(t, state)); err != nil {
				t.Fatalf("upgrade Apply failed: %v", err)
			}
			if state.foundationExecs != 0 || state.managerIndexExecs != 1 || state.provisioningExecs != 1 ||
				state.outboxLeaseExecs != 1 || state.readinessExecs != 1 || state.durableConsumersExecs != 1 ||
				state.updateExecs != tc.wantUpdates || state.insertExecs != 5 || state.commits != 1 {
				t.Fatalf("unexpected upgrade counts: foundation=%d index=%d provisioning=%d outbox=%d readiness=%d durable=%d updates=%d inserts=%d commits=%d",
					state.foundationExecs, state.managerIndexExecs, state.provisioningExecs, state.outboxLeaseExecs,
					state.readinessExecs, state.durableConsumersExecs, state.updateExecs, state.insertExecs, state.commits)
			}
			if !state.hasChecksumCol || !state.hasAppliedAtCol {
				t.Fatal("expected schema_versions columns for checksum and applied_at")
			}
			assertAppliedChecksums(t, state)
		})
	}
}

func TestApplyUpgradeFromVersion2To5(t *testing.T) {
	for _, version := range []int{2, 3, 4, 5} {
		t.Run(fmt.Sprintf("version_%d", version), func(t *testing.T) {
			state := &stubDBState{
				tableExists:     true,
				hasChecksumCol:  true,
				hasAppliedAtCol: true,
				versions:        versionChecksums(version),
			}
			if err := Apply(t.Context(), newStubDB(t, state)); err != nil {
				t.Fatalf("upgrade Apply failed: %v", err)
			}
			wantReadiness := 0
			if version < 5 {
				wantReadiness = 1
			}
			if state.foundationExecs != 0 || state.managerIndexExecs != 0 || state.provisioningExecs != max(3-version, 0) ||
				state.outboxLeaseExecs != min(max(4-version, 0), 1) || state.readinessExecs != wantReadiness ||
				state.durableConsumersExecs != 1 || state.updateExecs != 0 ||
				state.insertExecs != 6-version || state.commits != 1 {
				t.Fatalf("unexpected upgrade counts: foundation=%d index=%d provisioning=%d outbox=%d readiness=%d durable=%d updates=%d inserts=%d commits=%d",
					state.foundationExecs, state.managerIndexExecs, state.provisioningExecs, state.outboxLeaseExecs,
					state.readinessExecs, state.durableConsumersExecs, state.updateExecs, state.insertExecs, state.commits)
			}
			assertAppliedChecksums(t, state)
		})
	}
}

func TestApplyMigrationFailureRollsBack(t *testing.T) {
	for _, tc := range []struct {
		name   string
		prefix string
	}{
		{"migration_003", "ALTER TABLE conversations"},
		{"migration_004", "ALTER TABLE outbox"},
		{"migration_005", "-- Schema v5"},
		{"migration_006", "-- Schema v6"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boom := errors.New("migration DDL failed")
			state := &stubDBState{
				tableExists:     true,
				hasChecksumCol:  true,
				hasAppliedAtCol: true,
				versions:        map[int]*string{1: nil},
				execErrOnPrefix: tc.prefix,
				execErr:         boom,
			}
			err := Apply(t.Context(), newStubDB(t, state))
			if !errors.Is(err, boom) {
				t.Fatalf("Apply error = %v, want %v", err, boom)
			}
			if state.commits != 0 || state.rollbacks != 1 || len(state.committedQueries) != 0 ||
				!maps.Equal(state.versions, map[int]*string{1: nil}) {
				t.Fatal("failed migration committed earlier migration state")
			}
		})
	}
}

func versionChecksums(version int) map[int]*string {
	versions := make(map[int]*string, version)
	for _, m := range Registry()[:version] {
		versions[m.Version] = strPtr(m.Checksum)
	}
	return versions
}

func assertAppliedChecksums(t *testing.T, state *stubDBState) {
	t.Helper()
	list := Registry()
	if len(state.versions) != len(list) {
		t.Fatalf("stored %d versions, want %d", len(state.versions), len(list))
	}
	for _, m := range list {
		got := state.versions[m.Version]
		if got == nil || *got != m.Checksum {
			t.Errorf("version %d did not store checksum %s", m.Version, m.Checksum)
		}
	}
}

func TestApplyChecksumMismatch(t *testing.T) {
	for _, tc := range []struct {
		name           string
		version        int
		checksum       string
		legacyBackfill bool
	}{
		{"version_1_different_hex", 1, strings.Repeat("a", 64), false},
		{"version_1_empty_non_null", 1, "", false},
		{"version_2_different_hex", 2, strings.Repeat("a", 64), false},
		{"version_2_rolls_back_legacy_backfill", 2, "", true},
		{"version_3_different_hex", 3, strings.Repeat("a", 64), false},
		{"version_3_rolls_back_legacy_backfill", 3, "", true},
		{"version_4_different_hex", 4, strings.Repeat("a", 64), false},
		{"version_4_rolls_back_legacy_backfill", 4, "", true},
		{"version_5_different_hex", 5, strings.Repeat("a", 64), false},
		{"version_5_rolls_back_legacy_backfill", 5, "", true},
		{"version_6_different_hex", 6, strings.Repeat("a", 64), false},
		{"version_6_rolls_back_legacy_backfill", 6, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			versions := versionChecksums(tc.version)
			versions[tc.version] = strPtr(tc.checksum)
			if tc.legacyBackfill {
				for v := 1; v < tc.version; v++ {
					versions[v] = nil
				}
			}
			before := maps.Clone(versions)
			state := &stubDBState{
				tableExists:     true,
				hasChecksumCol:  true,
				hasAppliedAtCol: true,
				versions:        versions,
			}
			db := newStubDB(t, state)
			err := Apply(context.Background(), db)
			if !errors.Is(err, ErrChecksumMismatch) {
				t.Fatalf("Apply err = %v, want ErrChecksumMismatch", err)
			}
			var verErr *SchemaVersionError
			if !errors.As(err, &verErr) || verErr.Version != tc.version {
				t.Fatalf("Apply SchemaVersionError = %+v, want version %d", verErr, tc.version)
			}
			if state.commits != 0 || state.rollbacks != 1 || len(state.committedQueries) != 0 {
				t.Fatalf("expected rollback without committing SQL: commits=%d rollbacks=%d",
					state.commits, state.rollbacks)
			}
			if !maps.Equal(state.versions, before) {
				t.Fatal("checksum mismatch changed recorded checksums")
			}
		})
	}
}

func TestApplyUnsupportedSchema(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version int
		rows    map[int]*string
	}{
		{"next_future_version", 7, map[int]*string{1: nil, 2: nil, 3: nil, 4: nil, 5: nil, 6: nil, 7: nil}},
		{"future_version", 99, map[int]*string{99: nil}},
		{"unknown_low_version", 0, map[int]*string{0: nil}},
		{"negative_version", -1, map[int]*string{-1: nil}},
		{"missing_version_1", 2, map[int]*string{2: nil}},
		{"missing_version_2", 3, map[int]*string{1: nil, 3: nil}},
		{"missing_version_3", 4, map[int]*string{1: nil, 2: nil, 4: nil}},
		{"missing_version_4", 5, map[int]*string{1: nil, 2: nil, 3: nil, 5: nil}},
		{"missing_version_5", 6, map[int]*string{1: nil, 2: nil, 3: nil, 4: nil, 6: nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &stubDBState{
				tableExists:     true,
				hasChecksumCol:  true,
				hasAppliedAtCol: true,
				versions:        tc.rows,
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
			if state.commits != 0 || state.rollbacks != 1 || len(state.committedQueries) != 0 {
				t.Fatalf("expected rollback without committing SQL: commits=%d rollbacks=%d",
					state.commits, state.rollbacks)
			}
		})
	}
}

func TestCheckCompatibility(t *testing.T) {
	t.Run("supported_version_6", func(t *testing.T) {
		state := &stubDBState{
			tableExists: true,
			versions:    versionChecksums(6),
		}
		db := newStubDB(t, state)
		if err := CheckCompatibility(context.Background(), db); err != nil {
			t.Fatalf("CheckCompatibility returned unexpected error: %v", err)
		}
	})

	for _, tc := range []struct {
		name    string
		version int
		rows    map[int]*string
	}{
		{"empty_table", 0, nil},
		{"unmigrated_f0", 1, map[int]*string{1: strPtr(Registry()[0].Checksum)}},
		{"unmigrated_f1_1", 2, map[int]*string{1: nil, 2: nil}},
		{"unmigrated_f1_2", 3, versionChecksums(3)},
		{"unmigrated_f6", 4, versionChecksums(4)},
		{"unmigrated_f7", 5, versionChecksums(5)},
		{"missing_version_1_gap", 2, map[int]*string{2: strPtr(Registry()[1].Checksum)}},
		{"missing_version_2_gap", 3, map[int]*string{1: nil, 3: nil}},
		{"missing_version_3_gap", 4, map[int]*string{1: nil, 2: nil, 4: nil}},
		{"missing_version_4_gap", 5, map[int]*string{1: nil, 2: nil, 3: nil, 5: nil}},
		{"missing_version_5_gap", 6, map[int]*string{1: nil, 2: nil, 3: nil, 4: nil, 6: nil}},
		{"negative_and_version_6", 6, map[int]*string{-1: nil, 1: nil, 2: nil, 3: nil, 4: nil, 6: nil}},
		{"next_future_version", 7, map[int]*string{1: nil, 2: nil, 3: nil, 4: nil, 5: nil, 6: nil, 7: nil}},
		{"future_version", 99, map[int]*string{1: nil, 2: nil, 99: nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newStubDB(t, &stubDBState{tableExists: true, versions: tc.rows})
			err := CheckCompatibility(t.Context(), db)
			if !errors.Is(err, ErrUnsupportedSchema) {
				t.Fatalf("CheckCompatibility err = %v, want ErrUnsupportedSchema", err)
			}
			var verErr *SchemaVersionError
			if !errors.As(err, &verErr) || verErr.Version != tc.version {
				t.Fatalf("CheckCompatibility SchemaVersionError = %+v, want version %d", verErr, tc.version)
			}
		})
	}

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
