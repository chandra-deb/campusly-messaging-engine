package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"campusly.dev/messaging/internal/identity"
)

func TestCreateValidation(t *testing.T) {
	alice := SeedMember{Kind: "human", Subject: "a"}
	agent := SeedMember{Kind: "agent", Subject: "a"}
	manager := SeedMember{Kind: "human", Subject: "a", Role: "manager"}
	explicitMember := SeedMember{Kind: "human", Subject: "a", Role: "member"}
	members := []SeedMember{alice, agent}
	tooMany := make([]SeedMember, 65)
	for i := range tooMany {
		tooMany[i] = SeedMember{Kind: "human", Subject: fmt.Sprintf("member-%d", i)}
	}
	for _, tc := range []struct {
		name string
		body Conversation
	}{
		{"empty members", Conversation{"group", "private", "managed", nil, nil}},
		{"too many members", Conversation{"group", "private", "managed", tooMany, nil}},
		{"invalid visibility", Conversation{"group", "unknown", "managed", members, nil}},
		{"invalid admission", Conversation{"group", "private", "unknown", members, nil}},
		{"invalid kind", Conversation{"unknown", "private", "managed", members, nil}},
		{"duplicate principal", Conversation{"group", "private", "managed", []SeedMember{alice, alice}, nil}},
		{"duplicate principal with different roles", Conversation{"group", "private", "managed", []SeedMember{explicitMember, manager}, nil}},
		{"invalid principal", Conversation{"group", "private", "managed", []SeedMember{{Kind: "other", Subject: "a"}}, nil}},
		{"invalid group role", Conversation{"group", "private", "managed", []SeedMember{{Kind: "human", Subject: "a", Role: "owner"}}, nil}},
		{"direct with one member", Conversation{"direct", "private", "managed", members[:1], nil}},
		{"direct with three members", Conversation{"direct", "private", "managed", []SeedMember{alice, agent, {Kind: "service", Subject: "a"}}, nil}},
		{"public direct", Conversation{"direct", "public", "managed", members, nil}},
		{"open direct", Conversation{"direct", "private", "open", members, nil}},
		{"explicit member on direct", Conversation{"direct", "private", "managed", []SeedMember{explicitMember, agent}, nil}},
		{"explicit manager on direct", Conversation{"direct", "private", "managed", []SeedMember{manager, agent}, nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := scriptedStore(t).Create(t.Context(), "demo", "service:provisioner", tc.body); !errors.Is(err, ErrInvalid) {
				t.Fatalf("Create error = %v, want %v", err, ErrInvalid)
			}
		})
	}
}

func TestSeedMemberUnmarshalJSON(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
		want SeedMember
	}{
		{"omitted role", `{"kind":"human","sub":"a"}`, SeedMember{Kind: "human", Subject: "a"}},
		{"explicit member", `{"kind":"human","sub":"a","role":"member"}`, SeedMember{Kind: "human", Subject: "a", Role: "member"}},
		{"explicit manager", `{"kind":"agent","sub":"b","role":"manager"}`, SeedMember{Kind: "agent", Subject: "b", Role: "manager"}},
	} {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			var got SeedMember
			if err := json.Unmarshal([]byte(tc.raw), &got); err != nil {
				t.Fatalf("Unmarshal(%s) failed: %v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("Unmarshal(%s) = %+v, want %+v", tc.raw, got, tc.want)
			}
		})
	}
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"empty role string", `{"kind":"human","sub":"a","role":""}`},
		{"null role", `{"kind":"human","sub":"a","role":null}`},
		{"invalid role", `{"kind":"human","sub":"a","role":"owner"}`},
		{"null kind", `{"kind":null,"sub":"a"}`},
		{"null sub", `{"kind":"human","sub":null}`},
		{"uppercase key", `{"kind":"human","SUB":"a"}`},
		{"unknown key", `{"kind":"human","sub":"a","extra":1}`},
		{"null object", `null`},
	} {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			var got SeedMember
			if err := json.Unmarshal([]byte(tc.raw), &got); err == nil {
				t.Fatalf("Unmarshal(%s) = %+v, want error", tc.raw, got)
			}
		})
	}
}

func TestSendValidation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		key, text string
	}{
		{"empty key", "", "text"},
		{"invalid key", "with space", "text"},
		{"long key", strings.Repeat("a", 129), "text"},
		{"empty text", "key", ""},
		{"whitespace text", "key", " \t\n"},
		{"embedded NUL", "key", "before\x00after"},
		{"too many text bytes", "key", strings.Repeat("é", 4097)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := Send{ClientKey: tc.key, Text: tc.text}
			if _, err := (Store{}).Send(t.Context(), "demo", "room", "human:a", input); !errors.Is(err, ErrInvalid) {
				t.Fatalf("Send error = %v, want %v", err, ErrInvalid)
			}
		})
	}
}

func TestCreateDirect(t *testing.T) {
	direct := Conversation{Kind: "direct", Visibility: "private", Admission: "managed", Members: []SeedMember{
		{Kind: "human", Subject: "a"}, {Kind: "agent", Subject: "a"},
	}}
	lookup := queryStep("SELECT id FROM conversations WHERE app=$1 AND direct_pair=$2",
		[]driver.Value{"demo", "agent:a|human:a"}, "room")
	insert := queryStep(`INSERT INTO conversations(app,kind,visibility,admission,direct_pair)
 VALUES ($1,$2,$3,$4,$5) ON CONFLICT(app,direct_pair) DO NOTHING RETURNING id`,
		[]driver.Value{"demo", "direct", "private", "managed", "agent:a|human:a"}, "room")
	missing, lostInsert := lookup, insert
	missing.row, lostInsert.row = nil, nil

	for _, tc := range []struct {
		name  string
		steps []sqlStep
	}{
		{"existing pair", []sqlStep{lookup}},
		{"concurrent winner", []sqlStep{missing, lostInsert, lookup}},
		// Direct pairs use the same batched insert as groups with both roles set to the default.
		{"new pair", append([]sqlStep{missing, insert, insertMembers(`{"agent:a","human:a"}`, `{"member","member"}`)},
			emitMemberEventSteps("room", "direct", "member.added.v1", 0, "agent:a", "human:a")...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := append([]sqlStep{{op: "begin", isolation: sql.LevelReadCommitted}}, tc.steps...)
			store := scriptedStore(t, append(steps, sqlStep{op: "commit"})...)
			if id, err := store.Create(t.Context(), "demo", "service:provisioner", direct); err != nil || id != "room" {
				t.Fatalf("Create = (%q, %v), want room", id, err)
			}
		})
	}
}

func TestCreateGroupBatchesMembers(t *testing.T) {
	group := Conversation{Kind: "group", Visibility: "public", Admission: "open", Members: []SeedMember{
		{Kind: "human", Subject: "a"},
		{Kind: "agent", Subject: "a", Role: "manager"},
		{Kind: "service", Subject: "a", Role: "member"},
	}}
	steps := []sqlStep{
		{op: "begin", isolation: sql.LevelReadCommitted},
		queryStep(`INSERT INTO conversations(app,kind,visibility,admission)
 VALUES ($1,$2,$3,$4) RETURNING id`, []driver.Value{"demo", "group", "public", "open"}, "room"),
		insertMembers(`{"human:a","agent:a","service:a"}`, `{"member","manager","member"}`),
	}
	steps = append(steps, emitMemberEventSteps("room", "group", "member.added.v1", 0, "human:a", "agent:a", "service:a")...)
	steps = append(steps, sqlStep{op: "commit"})
	store := scriptedStore(t, steps...)
	if id, err := store.Create(t.Context(), "demo", "service:provisioner", group); err != nil || id != "room" {
		t.Fatalf("Create = (%q, %v), want room", id, err)
	}
}

func TestJoin(t *testing.T) {
	const lock = "SELECT kind, admission, last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE"
	args := []driver.Value{"demo", "room"}
	open := queryStep(lock, args, "group", "open", int64(5))
	join := joinMemberStep()
	alreadyJoined := join
	alreadyJoined.affected = 0
	runMemberWriteCases(t, func(t *testing.T, s Store) error {
		return s.Join(t.Context(), "demo", "room", "human:a")
	}, []memberWriteCase{
		{"missing conversation", []sqlStep{queryStep(lock, args)}, ErrHidden},
		{"direct conversation", []sqlStep{queryStep(lock, args, "direct", "managed", int64(0))}, ErrHidden},
		{"managed group", []sqlStep{queryStep(lock, args, "group", "managed", int64(0))}, ErrHidden},
		{"join open group", append(append([]sqlStep{open, join}, emitMemberEventSteps("room", "group", "member.added.v1", 5, "human:a")...), supersedeInvitationsStep()), nil},
		{"already joined", []sqlStep{open, alreadyJoined, supersedeInvitationsStep()}, nil},
	})
}

func TestLeave(t *testing.T) {
	group := conversationLock("group", int64(5))
	direct := conversationLock("direct", int64(0))
	member := queriedMemberRole("member")
	manager := queriedMemberRole("manager")
	remove := deleteMemberStep()
	removedEvent := emitMemberEventSteps("room", "group", "member.removed.v1", 5, "human:a")
	runMemberWriteCases(t, func(t *testing.T, s Store) error {
		return s.Leave(t.Context(), "demo", "room", "human:a")
	}, []memberWriteCase{
		{"missing conversation", []sqlStep{conversationLock()}, ErrHidden},
		{"nonmember in group", []sqlStep{group, queriedMemberRole()}, ErrHidden},
		{"nonmember in direct", []sqlStep{direct, queriedMemberRole()}, ErrHidden},
		{"member in direct", []sqlStep{direct, member}, ErrHidden},
		{"member in group", append([]sqlStep{group, member, remove}, removedEvent...), nil},
		{"last manager with other members", []sqlStep{group, manager, otherGroupMembers(false, true)}, ErrLastManager},
		{"sole member is a manager", append([]sqlStep{group, manager, otherGroupMembers(false, false), remove}, removedEvent...), nil},
		{"another manager remains", append([]sqlStep{group, manager, otherGroupMembers(true, true), remove}, removedEvent...), nil},
	})
}

func TestRemoveMember(t *testing.T) {
	target := identity.Principal{Kind: "human", Subject: "a"}
	if err := scriptedStore(t).RemoveMember(t.Context(), "demo", "room", identity.Principal{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("RemoveMember invalid target error = %v, want %v", err, ErrInvalid)
	}
	group := conversationLock("group", int64(5))
	manager := queriedMemberRole("manager")
	remove := deleteMemberStep()
	removedEvent := emitMemberEventSteps("room", "group", "member.removed.v1", 5, "human:a")
	runMemberWriteCases(t, func(t *testing.T, s Store) error {
		return s.RemoveMember(t.Context(), "demo", "room", target)
	}, []memberWriteCase{
		{"missing conversation", []sqlStep{conversationLock()}, ErrHidden},
		{"direct conversation", []sqlStep{conversationLock("direct", int64(0))}, ErrHidden},
		{"already absent", []sqlStep{group, queriedMemberRole()}, nil},
		{"member in group", append([]sqlStep{group, queriedMemberRole("member"), remove}, removedEvent...), nil},
		{"last manager with other members", []sqlStep{group, manager, otherGroupMembers(false, true)}, ErrLastManager},
		{"sole member is a manager", append([]sqlStep{group, manager, otherGroupMembers(false, false), remove}, removedEvent...), nil},
		{"another manager remains", append([]sqlStep{group, manager, otherGroupMembers(true, true), remove}, removedEvent...), nil},
	})
}

func TestSetMemberRole(t *testing.T) {
	target := identity.Principal{Kind: "human", Subject: "a"}
	for _, tc := range []struct {
		name   string
		target identity.Principal
		role   string
	}{
		{"invalid target", identity.Principal{}, "manager"},
		{"invalid role", target, "owner"},
		{"empty role", target, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := scriptedStore(t).SetMemberRole(t.Context(), "demo", "room", tc.target, tc.role); !errors.Is(err, ErrInvalid) {
				t.Fatalf("SetMemberRole error = %v, want %v", err, ErrInvalid)
			}
		})
	}

	group := conversationKind("group")
	member := queriedMemberRole("member")
	manager := queriedMemberRole("manager")
	runMemberWriteCases(t, func(t *testing.T, s Store) error {
		return s.SetMemberRole(t.Context(), "demo", "room", target, "manager")
	}, []memberWriteCase{
		{"missing conversation", []sqlStep{conversationKind()}, ErrHidden},
		{"direct conversation", []sqlStep{conversationKind("direct")}, ErrHidden},
		{"absent target", []sqlStep{group, queriedMemberRole()}, ErrHidden},
		{"already manager", []sqlStep{group, manager}, nil},
		{"promote member", []sqlStep{group, member, updateMemberRole("manager")}, nil},
	})
	runMemberWriteCases(t, func(t *testing.T, s Store) error {
		return s.SetMemberRole(t.Context(), "demo", "room", target, "member")
	}, []memberWriteCase{
		{"already member", []sqlStep{group, member}, nil},
		{"demote last manager including sole member", []sqlStep{group, manager, otherGroupManagers(false)}, ErrLastManager},
		{"demote with another manager remaining", []sqlStep{group, manager, otherGroupManagers(true), updateMemberRole("member")}, nil},
	})
}

func TestMembershipWriteDBErrors(t *testing.T) {
	target := identity.Principal{Kind: "human", Subject: "a"}
	begin := sqlStep{op: "begin", isolation: sql.LevelReadCommitted}
	commit := sqlStep{op: "commit"}
	group := conversationKind("group")
	groupLock := conversationLock("group", int64(5))
	manager := queriedMemberRole("manager")
	addedEvent := emitMemberEventSteps("room", "group", "member.added.v1", 5, "human:a")
	removedEvent := emitMemberEventSteps("room", "group", "member.removed.v1", 5, "human:a")
	for _, tc := range []struct {
		name  string
		call  func(context.Context, Store) error
		steps []sqlStep
	}{
		{"join", func(ctx context.Context, s Store) error { return s.Join(ctx, "demo", "room", "human:a") },
			append(append([]sqlStep{begin, queryStep("SELECT kind, admission, last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE",
				[]driver.Value{"demo", "room"}, "group", "open", int64(5)), joinMemberStep()}, addedEvent...), supersedeInvitationsStep(), commit)},
		{"leave", func(ctx context.Context, s Store) error { return s.Leave(ctx, "demo", "room", "human:a") },
			append(append([]sqlStep{begin, groupLock, manager, otherGroupMembers(false, false), deleteMemberStep()}, removedEvent...), commit)},
		{"remove", func(ctx context.Context, s Store) error { return s.RemoveMember(ctx, "demo", "room", target) },
			append(append([]sqlStep{begin, groupLock, manager, otherGroupMembers(false, false), deleteMemberStep()}, removedEvent...), commit)},
		{"set role", func(ctx context.Context, s Store) error {
			return s.SetMemberRole(ctx, "demo", "room", target, "member")
		},
			[]sqlStep{begin, group, manager, otherGroupManagers(true), updateMemberRole("member"), commit}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boom := errors.New("database unavailable")
			for i, step := range tc.steps {
				t.Run(fmt.Sprintf("%d_%s", i, step.op), func(t *testing.T) {
					steps := append([]sqlStep(nil), tc.steps[:i+1]...)
					steps[i].err = boom
					if step.op != "begin" && step.op != "commit" {
						steps = append(steps, sqlStep{op: "rollback"})
					}
					if err := tc.call(t.Context(), scriptedStore(t, steps...)); !errors.Is(err, boom) {
						t.Fatalf("error = %v, want %v", err, boom)
					}
				})
			}
		})
	}
}

type memberWriteCase struct {
	name  string
	steps []sqlStep
	want  error
}

func runMemberWriteCases(t *testing.T, call func(*testing.T, Store) error, cases []memberWriteCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			steps := append([]sqlStep{{op: "begin", isolation: sql.LevelReadCommitted}}, tc.steps...)
			finish := "commit"
			if tc.want != nil {
				finish = "rollback"
			}
			store := scriptedStore(t, append(steps, sqlStep{op: finish})...)
			if err := call(t, store); !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
		})
	}
}

func conversationKind(row ...driver.Value) sqlStep {
	return queryStep("SELECT kind FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE", []driver.Value{"demo", "room"}, row...)
}

func conversationLock(row ...driver.Value) sqlStep {
	return queryStep("SELECT kind, last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE", []driver.Value{"demo", "room"}, row...)
}

func emitMemberEventSteps(convID, kind, eventType string, seq int64, principals ...string) []sqlStep {
	var steps []sqlStep
	for i, principal := range principals {
		order := int64(i + 1)
		steps = append(steps,
			queryStep(`INSERT INTO durable_events(app,event_type,conversation,conversation_kind,seq,created_at)
 VALUES ($1,$2,$3,$4,$5,statement_timestamp()) RETURNING insert_order`,
				[]driver.Value{"demo", eventType, convID, kind, seq}, order),
			sqlStep{op: "exec", statement: `INSERT INTO durable_event_targets(insert_order,app,principal) VALUES ($1,$2,$3)`,
				args: []driver.Value{order, "demo", principal}, affected: 1},
		)
	}
	return steps
}

func queriedMemberRole(row ...driver.Value) sqlStep {
	return queryStep("SELECT role FROM members WHERE app=$1 AND conversation=$2 AND principal=$3",
		[]driver.Value{"demo", "room", "human:a"}, row...)
}

func otherGroupMembers(manager, member bool) sqlStep {
	return queryStep(`SELECT
 EXISTS (SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND role='manager' AND principal<>$3),
 EXISTS (SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal<>$3)`,
		[]driver.Value{"demo", "room", "human:a"}, manager, member)
}

func otherGroupManagers(manager bool) sqlStep {
	return queryStep(`SELECT EXISTS (
 SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND role='manager' AND principal<>$3
 )`, []driver.Value{"demo", "room", "human:a"}, manager)
}

func joinMemberStep() sqlStep {
	return sqlStep{op: "exec", statement: "INSERT INTO members(app,conversation,principal,read_seq,joined_seq,joined_at) VALUES ($1,$2,$3,$4,$4,statement_timestamp()) ON CONFLICT DO NOTHING",
		args: []driver.Value{"demo", "room", "human:a", int64(5)}, affected: 1}
}

func supersedeInvitationsStep() sqlStep {
	return sqlStep{op: "exec", statement: `UPDATE invitations
 SET status = CASE WHEN expires_at <= statement_timestamp() THEN 'expired' ELSE 'superseded' END,
     resolved_at = statement_timestamp()
 WHERE app=$1 AND conversation=$2 AND invitee=$3 AND status='pending'`,
		args: []driver.Value{"demo", "room", "human:a"}}
}

func deleteMemberStep() sqlStep {
	return sqlStep{op: "exec", statement: "DELETE FROM members WHERE app=$1 AND conversation=$2 AND principal=$3",
		args: []driver.Value{"demo", "room", "human:a"}, affected: 1}
}

func updateMemberRole(role string) sqlStep {
	return sqlStep{op: "exec", statement: "UPDATE members SET role=$4 WHERE app=$1 AND conversation=$2 AND principal=$3",
		args: []driver.Value{"demo", "room", "human:a", role}, affected: 1}
}

type sqlStep struct {
	op, statement string
	args, row     []driver.Value
	rows          [][]driver.Value
	nonTx         bool
	isolation     sql.IsolationLevel
	affected      int64
	err           error
}

// argMatcher stands in for a scripted argument that the test cannot predict.
type argMatcher func(driver.Value) bool

func argsMatch(got, want []driver.Value) bool {
	if len(got) != len(want) {
		return false
	}
	for i, expected := range want {
		if match, ok := expected.(argMatcher); ok {
			if !match(got[i]) {
				return false
			}
		} else if !reflect.DeepEqual(got[i], expected) {
			return false
		}
	}
	return true
}

func queryStep(statement string, args []driver.Value, row ...driver.Value) sqlStep {
	return sqlStep{op: "query", statement: statement, args: args, row: row}
}

func pageQuery(statement string, args []driver.Value, rows ...[]driver.Value) sqlStep {
	return sqlStep{op: "query", statement: statement, args: args, rows: rows, nonTx: true}
}

func insertMembers(ids, roles string) sqlStep {
	return sqlStep{op: "exec", statement: `INSERT INTO members(app,conversation,principal,role)
 SELECT $1,$2,p,r FROM unnest($3::text[], $4::text[]) AS t(p,r) ON CONFLICT DO NOTHING`,
		args: []driver.Value{"demo", "room", ids, roles}}
}

// Each test has a private connector, connection, and script. No global driver registration is needed.
type sqlScript struct {
	t     *testing.T
	steps []sqlStep
	inTx  bool
}

func scriptedStore(t *testing.T, steps ...sqlStep) Store {
	s := &sqlScript{t: t, steps: steps}
	db := sql.OpenDB(s)
	t.Cleanup(func() {
		db.Close()
		if len(s.steps) != 0 {
			t.Errorf("%d SQL operations were never called, starting with %s", len(s.steps), s.steps[0].op)
		}
	})
	return Store{DB: db}
}

func (s *sqlScript) Connect(context.Context) (driver.Conn, error) { return s, nil }
func (s *sqlScript) Driver() driver.Driver                        { return s }
func (s *sqlScript) Open(string) (driver.Conn, error)             { return s, nil }
func (s *sqlScript) Close() error                                 { return nil }

func (s *sqlScript) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepared statement")
}

func (s *sqlScript) Begin() (driver.Tx, error) {
	return s.BeginTx(context.Background(), driver.TxOptions{})
}

func (s *sqlScript) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	step, err := s.consume("begin", "", nil)
	if err != nil {
		return nil, err
	}
	if s.inTx || opts.ReadOnly || opts.Isolation != driver.IsolationLevel(step.isolation) {
		s.t.Errorf("unexpected transaction options %+v, want read-write %s", opts, step.isolation)
		return nil, errors.New("transaction options did not match")
	}
	s.inTx = true
	return s, nil
}

func (s *sqlScript) Commit() error {
	s.inTx = false
	_, err := s.consume("commit", "", nil)
	return err
}

func (s *sqlScript) Rollback() error {
	s.inTx = false
	_, err := s.consume("rollback", "", nil)
	return err
}

func (s *sqlScript) QueryContext(_ context.Context, statement string, args []driver.NamedValue) (driver.Rows, error) {
	step, err := s.consume("query", statement, args)
	if err != nil {
		return nil, err
	}
	rows := step.rows
	if step.row != nil {
		rows = [][]driver.Value{step.row}
	}
	return &scriptRows{rows: rows}, nil
}

func (s *sqlScript) ExecContext(_ context.Context, statement string, args []driver.NamedValue) (driver.Result, error) {
	step, err := s.consume("exec", statement, args)
	return driver.RowsAffected(step.affected), err
}

func (s *sqlScript) consume(op, statement string, args []driver.NamedValue) (sqlStep, error) {
	if len(s.steps) == 0 {
		s.t.Errorf("unexpected SQL operation: %s %s", op, statement)
		return sqlStep{}, errors.New("extra SQL operation")
	}
	want := s.steps[0]
	s.steps = s.steps[1:]
	if (op == "query" || op == "exec") && s.inTx == want.nonTx {
		s.t.Errorf("incorrect transaction for %s: %s", op, statement)
		return sqlStep{}, errors.New("SQL transaction did not match")
	}
	var values []driver.Value
	for _, arg := range args {
		values = append(values, arg.Value)
	}
	if op != want.op || strings.Join(strings.Fields(statement), " ") != strings.Join(strings.Fields(want.statement), " ") ||
		!argsMatch(values, want.args) {
		s.t.Errorf("got %s %s %v, want %s %s %v", op, statement, values, want.op, want.statement, want.args)
		return sqlStep{}, errors.New("SQL operation did not match")
	}
	return want, want.err
}

type scriptRows struct {
	rows [][]driver.Value
}

func (r *scriptRows) Columns() []string {
	if len(r.rows) == 0 {
		return nil
	}
	return make([]string, len(r.rows[0]))
}

func (r *scriptRows) Close() error { return nil }

func (r *scriptRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

func TestKeyedCreateValidation(t *testing.T) {
	members := []SeedMember{{Kind: "human", Subject: "a"}, {Kind: "agent", Subject: "a"}}
	for _, tc := range []struct {
		name, kind, key, creator string
	}{
		{"valid key on direct", "direct", "valid", "service:a"},
		{"empty key on direct", "direct", "", "service:a"},
		{"empty group key", "group", "", "service:a"},
		{"invalid group key", "group", "has space", "service:a"},
		{"long group key", "group", strings.Repeat("x", 129), "service:a"},
		{"human creator", "group", "valid", "human:a"},
		{"agent creator", "group", "valid", "agent:a"},
		{"missing creator", "group", "valid", ""},
		{"empty service subject", "group", "valid", "service:"},
		{"invalid service subject", "group", "valid", "service:bad:subject"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := Conversation{Kind: tc.kind, Visibility: "private", Admission: "managed", Members: members, ClientKey: &tc.key}
			if _, err := (Store{}).Create(t.Context(), "demo", tc.creator, c); !errors.Is(err, ErrInvalid) {
				t.Fatalf("Create error = %v, want %v", err, ErrInvalid)
			}
		})
	}
}

func TestKeyedCreate(t *testing.T) {
	const creator, key = "service:provisioner", "retry"
	group := Conversation{
		Kind: "group", Visibility: "public", Admission: "open",
		Members: []SeedMember{
			{Kind: "human", Subject: "z"},
			{Kind: "agent", Subject: "a", Role: "manager"},
			{Kind: "human", Subject: "z-", Role: "manager"},
		},
	}
	clientKey := key
	group.ClientKey = &clientKey
	reordered := group
	reordered.Members = []SeedMember{group.Members[2], group.Members[1], {Kind: "human", Subject: "z", Role: "member"}}
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(`["group-provision-v1","group","public","open",[["agent","a","manager"],["human","z","member"],["human","z-","manager"]]]`)))
	insert := queryStep(`INSERT INTO conversations(app,kind,visibility,admission,provision_creator,client_key,provision_hash)
 VALUES ($1,'group',$2,$3,$4,$5,$6)
 ON CONFLICT (app,provision_creator,client_key) WHERE client_key IS NOT NULL DO NOTHING RETURNING id`,
		[]driver.Value{"demo", "public", "open", creator, key, hash}, "room")
	lostInsert := insert
	lostInsert.row = nil
	const lookup = "SELECT id, provision_hash FROM conversations WHERE app=$1 AND provision_creator=$2 AND client_key=$3"
	lookupArgs := []driver.Value{"demo", creator, key}
	live, retiredSame := retiredKeyStep(creator, key), retiredKeyStep(creator, key, hash)
	retiredOther := retiredKeyStep(creator, key, strings.Repeat("f", 64))
	boom := errors.New("database unavailable")
	insertFailure, lookupFailure, seedFailure := insert, queryStep(lookup, lookupArgs), insertMembers(`{"human:z","agent:a","human:z-"}`, `{"member","manager","manager"}`)
	insertFailure.err, lookupFailure.err, seedFailure.err = boom, boom, boom
	for _, tc := range []struct {
		name  string
		body  Conversation
		steps []sqlStep
		want  error
	}{
		{"fresh", group, append([]sqlStep{live, insert, live, insertMembers(`{"human:z","agent:a","human:z-"}`, `{"member","manager","manager"}`)},
			emitMemberEventSteps("room", "group", "member.added.v1", 0, "human:z", "agent:a", "human:z-")...), nil},
		{"matching concurrent winner", reordered, []sqlStep{live, lostInsert, queryStep(lookup, lookupArgs, "room", hash)}, nil},
		{"different concurrent winner", group, []sqlStep{live, lostInsert, queryStep(lookup, lookupArgs, "room", strings.Repeat("f", 64))}, ErrConflict},
		{"winner missing after conflict", group, []sqlStep{live, lostInsert, queryStep(lookup, lookupArgs), live}, sql.ErrNoRows},
		{"insert error", group, []sqlStep{live, insertFailure}, boom},
		{"lookup error", group, []sqlStep{live, lostInsert, lookupFailure}, boom},
		{"seed error", group, []sqlStep{live, insert, live, seedFailure}, boom},
		{"retired identical replay", group, []sqlStep{retiredSame}, ErrHidden},
		{"retired changed replay", group, []sqlStep{retiredOther}, ErrConflict},
		{"deleted while inserting, identical", group, []sqlStep{live, insert, retiredSame}, ErrHidden},
		{"deleted while inserting, changed", group, []sqlStep{live, insert, retiredOther}, ErrConflict},
		{"deleted after lost insert, identical", group, []sqlStep{live, lostInsert, queryStep(lookup, lookupArgs), retiredSame}, ErrHidden},
		{"deleted after lost insert, changed", group, []sqlStep{live, lostInsert, queryStep(lookup, lookupArgs), retiredOther}, ErrConflict},
	} {
		runMemberWriteCases(t, func(t *testing.T, s Store) error {
			id, err := s.Create(t.Context(), "demo", creator, tc.body)
			if (tc.want == nil && id != "room") || (tc.want != nil && id != "") {
				t.Errorf("Create returned ID %q", id)
			}
			return err
		}, []memberWriteCase{{tc.name, tc.steps, tc.want}})
	}
}

const (
	roomID       = "11111111-1111-1111-1111-111111111111"
	inviteID     = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	olderID      = "22222222-2222-2222-2222-222222222222"
	canonicalNow = "2026-12-04T04:30:31.123456Z"
)

var (
	testNow      = time.Date(2026, 12, 4, 12, 30, 31, 123456000, time.FixedZone("CST", 8*3600))
	managerActor = identity.Principal{Kind: "human", Subject: "a"}
	serviceActor = identity.Principal{Kind: "service", Subject: "provisioner"}
	inviteeActor = identity.Principal{Kind: "agent", Subject: "b"}
)

func cursorJSON(raw string) string { return base64.RawURLEncoding.EncodeToString([]byte(raw)) }

func TestPageCursorValidation(t *testing.T) {
	const valid = `{"v":1,"t":0,"id":"` + inviteID + `","a":"open"}`
	for _, tc := range []struct{ name, raw string }{
		{"bad base64", "+"},
		{"padded base64", cursorJSON(valid) + "="},
		{"newline in base64", cursorJSON(valid) + "\n"},
		{"too large", strings.Repeat("A", 257)},
		{"malformed JSON", cursorJSON("{")},
		{"array", cursorJSON("[]")},
		{"trailing value", cursorJSON(valid + " null")},
		{"trailing invalid token", cursorJSON(valid + " x")},
		{"duplicate", cursorJSON(strings.Replace(valid, `"v":1`, `"v":1,"v":1`, 1))},
		{"duplicate escaped key", cursorJSON(strings.Replace(valid, `"t":0`, `"t":0,"\u0074":0`, 1))},
		{"case sensitivity", cursorJSON(strings.Replace(valid, `"id"`, `"ID"`, 1))},
		{"unknown field", cursorJSON(strings.TrimSuffix(valid, "}") + `,"extra":0}`)},
		{"missing admission", cursorJSON(strings.Replace(valid, `,"a":"open"`, "", 1))},
		{"different admission", cursorJSON(strings.Replace(valid, "open", "managed", 1))},
		{"null admission", cursorJSON(strings.Replace(valid, `"open"`, "null", 1))},
		{"missing timestamp", cursorJSON(strings.Replace(valid, `"t":0,`, "", 1))},
		{"string timestamp", cursorJSON(strings.Replace(valid, `"t":0`, `"t":"0"`, 1))},
		{"fractional timestamp", cursorJSON(strings.Replace(valid, `"t":0`, `"t":0.0`, 1))},
		{"exponent timestamp", cursorJSON(strings.Replace(valid, `"t":0`, `"t":0e0`, 1))},
		{"leading zero", cursorJSON(strings.Replace(valid, `"t":0`, `"t":00`, 1))},
		{"negative zero", cursorJSON(strings.Replace(valid, `"t":0`, `"t":-0`, 1))},
		{"timestamp below epoch", cursorJSON(strings.Replace(valid, `"t":0`, `"t":-1`, 1))},
		{"timestamp above year 9999", cursorJSON(strings.Replace(valid, `"t":0`, `"t":253402300800000000`, 1))},
		{"max int64", cursorJSON(strings.Replace(valid, `"t":0`, `"t":9223372036854775807`, 1))},
		{"int64 overflow", cursorJSON(strings.Replace(valid, `"t":0`, `"t":9223372036854775808`, 1))},
		{"invalid UUID", cursorJSON(strings.Replace(valid, inviteID, "not-a-uuid", 1))},
		{"wrong version", cursorJSON(strings.Replace(valid, `"v":1`, `"v":2`, 1))},
		{"fractional version", cursorJSON(strings.Replace(valid, `"v":1`, `"v":1.0`, 1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := (Store{}).Discover(t.Context(), "demo", "open", tc.raw, 1); !errors.Is(err, ErrInvalid) {
				t.Fatalf("Discover error = %v, want %v", err, ErrInvalid)
			}
		})
	}
	open := "open"
	for _, bound := range []string{"0", "253402300799999999"} {
		cur, err := decodePageCursor(cursorJSON(strings.Replace(valid, `"t":0`, `"t":`+bound, 1)), &open)
		if err != nil || fmt.Sprint(cur.Time) != bound {
			t.Errorf("decode boundary %s = %+v, %v", bound, cur, err)
		}
	}
	if _, err := decodePageCursor(cursorJSON(valid), nil); !errors.Is(err, ErrInvalid) {
		t.Errorf("invitation cursor with admission: %v", err)
	}
}

func TestDiscoverPages(t *testing.T) {
	const selectPublic = `SELECT id, kind, visibility, admission, created_at FROM conversations
 WHERE app=$1 AND kind = 'group' AND visibility = 'public'`
	const order = " ORDER BY created_at DESC, id DESC LIMIT "
	firstRow := []driver.Value{strings.ToUpper(inviteID), "group", "public", "open", testNow}
	secondRow := []driver.Value{olderID, "group", "public", "open", testNow}
	for _, tc := range []struct {
		admission, firstSQL, nextSQL string
		firstArgs, nextArgs          []driver.Value
	}{
		{"", selectPublic + order + "$2", selectPublic + " AND (created_at, id) < ($2::timestamptz, $3::uuid)" + order + "$4",
			[]driver.Value{"demo", int64(2)}, []driver.Value{"demo", testNow.UTC(), inviteID, int64(2)}},
		{"open", selectPublic + " AND admission = $2" + order + "$3",
			selectPublic + " AND admission = $2 AND (created_at, id) < ($3::timestamptz, $4::uuid)" + order + "$5",
			[]driver.Value{"demo", "open", int64(2)}, []driver.Value{"demo", "open", testNow.UTC(), inviteID, int64(2)}},
	} {
		t.Run("admission="+tc.admission, func(t *testing.T) {
			store := scriptedStore(t,
				pageQuery(tc.firstSQL, tc.firstArgs, firstRow, secondRow),
				pageQuery(tc.nextSQL, tc.nextArgs, secondRow), pageQuery(tc.firstSQL, tc.firstArgs))
			page, err := store.Discover(t.Context(), "demo", tc.admission, "", 1)
			want := PublicConversation{strings.ToUpper(inviteID), "group", "public", "open", canonicalNow}
			if err != nil || len(page.Conversations) != 1 || page.Conversations[0] != want {
				t.Fatalf("first page = %+v, err = %v", page, err)
			}
			wantCursor := cursorJSON(fmt.Sprintf(`{"v":1,"t":%d,"id":"%s","a":%q}`, testNow.UnixMicro(), inviteID, tc.admission))
			if page.NextCursor != wantCursor {
				t.Fatalf("first page cursor = %q, want %q", page.NextCursor, wantCursor)
			}
			next, err := store.Discover(t.Context(), "demo", tc.admission, page.NextCursor, 1)
			if err != nil || len(next.Conversations) != 1 || next.Conversations[0].ID != olderID || next.NextCursor != "" {
				t.Fatalf("next page = %+v, err = %v", next, err)
			}
			empty, err := store.Discover(t.Context(), "demo", tc.admission, "", 1)
			if err != nil || empty.Conversations == nil || len(empty.Conversations) != 0 || empty.NextCursor != "" {
				t.Fatalf("empty page = %+v, err = %v", empty, err)
			}
			boom := errors.New("database unavailable")
			failed := pageQuery(tc.firstSQL, tc.firstArgs)
			failed.err = boom
			page, err = scriptedStore(t, failed).Discover(t.Context(), "demo", tc.admission, "", 1)
			if !errors.Is(err, boom) || page.Conversations == nil || len(page.Conversations) != 0 || page.NextCursor != "" {
				t.Errorf("failed page = %+v, err = %v", page, err)
			}
		})
	}
	for _, limit := range []int{-1, 0, 101} {
		if _, err := (Store{}).Discover(t.Context(), "demo", "", "", limit); !errors.Is(err, ErrInvalid) {
			t.Errorf("limit %d: %v", limit, err)
		}
	}
	if _, err := (Store{}).Discover(t.Context(), "demo", "closed", "", 1); !errors.Is(err, ErrInvalid) {
		t.Errorf("admission: %v", err)
	}
}

func invitationGroup(row ...driver.Value) sqlStep {
	return queryStep("SELECT kind FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE", []driver.Value{"demo", roomID}, row...)
}

func invitationManager(row ...driver.Value) sqlStep {
	return queryStep("SELECT role FROM members WHERE app=$1 AND conversation=$2 AND principal=$3",
		[]driver.Value{"demo", roomID, managerActor.ID()}, row...)
}

func inviteeMembership(isMember bool) sqlStep {
	return queryStep("SELECT EXISTS ( SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3 )",
		[]driver.Value{"demo", roomID, inviteeActor.ID()}, isMember)
}

func TestInvitationValidation(t *testing.T) {
	minimum, maximum, zero, over := int64(1), int64(604800), int64(0), int64(604801)
	for _, tc := range []struct {
		input CreateInviteInput
		ttl   int64
	}{
		{CreateInviteInput{"human", "a", nil}, 86400},
		{CreateInviteInput{"agent", ".", &minimum}, minimum},
		{CreateInviteInput{"service", "svc-01", &maximum}, maximum},
		{CreateInviteInput{"agent", "a", &zero}, 0},
		{CreateInviteInput{"service", "b", &over}, 0},
		{CreateInviteInput{"other", "a", nil}, 0},
		{CreateInviteInput{"human", "bad:subject", nil}, 0},
	} {
		principal, ttl, err := tc.input.Validate()
		if tc.ttl == 0 {
			if !errors.Is(err, ErrInvalid) {
				t.Errorf("Validate(%+v) error = %v", tc.input, err)
			}
		} else if err != nil || ttl != tc.ttl || principal.Kind != tc.input.Kind || principal.Subject != tc.input.Subject {
			t.Errorf("Validate(%+v) = %+v, %d, %v", tc.input, principal, ttl, err)
		}
	}
	store := Store{}
	invalidActor := identity.Principal{}
	input := CreateInviteInput{Kind: "agent", Subject: "b"}
	if _, err := store.CreateInvitation(t.Context(), "demo", roomID, invalidActor, input); !errors.Is(err, ErrInvalid) {
		t.Errorf("CreateInvitation invalid actor: %v", err)
	}
	if _, err := store.CreateInvitation(t.Context(), "demo", roomID, managerActor, CreateInviteInput{}); !errors.Is(err, ErrInvalid) {
		t.Errorf("CreateInvitation invalid invitee: %v", err)
	}
	if _, err := store.CreateInvitation(t.Context(), "demo", "invalid", managerActor, input); !errors.Is(err, ErrInvalid) {
		t.Errorf("CreateInvitation invalid room: %v", err)
	}
	if err := store.RevokeInvitation(t.Context(), "demo", roomID, inviteID, invalidActor); !errors.Is(err, ErrInvalid) {
		t.Errorf("RevokeInvitation invalid actor: %v", err)
	}
	if err := store.RevokeInvitation(t.Context(), "demo", roomID, "invalid", managerActor); !errors.Is(err, ErrInvalid) {
		t.Errorf("RevokeInvitation invalid UUID: %v", err)
	}
	if _, err := store.AcceptInvitation(t.Context(), "demo", inviteID, invalidActor); !errors.Is(err, ErrInvalid) {
		t.Errorf("AcceptInvitation invalid actor: %v", err)
	}
	if _, err := store.AcceptInvitation(t.Context(), "demo", "invalid", inviteeActor); !errors.Is(err, ErrInvalid) {
		t.Errorf("AcceptInvitation invalid UUID: %v", err)
	}
	if err := store.DeclineInvitation(t.Context(), "demo", inviteID, invalidActor); !errors.Is(err, ErrInvalid) {
		t.Errorf("DeclineInvitation invalid actor: %v", err)
	}
	if err := store.DeclineInvitation(t.Context(), "demo", "invalid", inviteeActor); !errors.Is(err, ErrInvalid) {
		t.Errorf("DeclineInvitation invalid UUID: %v", err)
	}
}

func invitationRow(id, inviter, status string) []driver.Value {
	return []driver.Value{id, roomID, inviter, inviteeActor.ID(), status, testNow, testNow.Add(24 * time.Hour)}
}

func invitationResult(inviter, status, resolved string) Invitation {
	return Invitation{inviteID, roomID, inviter, inviteeActor.ID(), status, canonicalNow, "2026-12-05T04:30:31.123456Z", resolved}
}

func invitationCreateStep(actor identity.Principal, row ...driver.Value) sqlStep {
	return queryStep(`INSERT INTO invitations(app, conversation, inviter, invitee, created_at, expires_at)
 VALUES ($1, $2, $3, $4, statement_timestamp(), statement_timestamp() + make_interval(secs => $5))
 ON CONFLICT (app, conversation, invitee) WHERE status = 'pending'
 DO NOTHING RETURNING id, conversation, inviter, invitee, status, created_at, expires_at`,
		[]driver.Value{"demo", roomID, actor.ID(), inviteeActor.ID(), int64(86400)}, row...)
}

func expireOverdueInvitationStep() sqlStep {
	return sqlStep{op: "exec", statement: `UPDATE invitations
 SET status = 'expired', resolved_at = statement_timestamp()
 WHERE app = $1 AND conversation = $2 AND invitee = $3 AND status = 'pending' AND expires_at <= statement_timestamp()`,
		args: []driver.Value{"demo", roomID, inviteeActor.ID()}, affected: 1}
}

func TestCreateInvitation(t *testing.T) {
	group, manager, absent := invitationGroup("group"), invitationManager("manager"), inviteeMembership(false)
	expire := expireOverdueInvitationStep()
	managerInsert := invitationCreateStep(managerActor, invitationRow(inviteID, managerActor.ID(), "pending")...)
	serviceInsert := invitationCreateStep(serviceActor, invitationRow(inviteID, serviceActor.ID(), "pending")...)
	for _, tc := range []struct {
		actor identity.Principal
		memberWriteCase
	}{
		{managerActor, memberWriteCase{"manager creates after expiring prior invite", []sqlStep{group, manager, absent, expire, managerInsert}, nil}},
		{serviceActor, memberWriteCase{"service needs no membership", []sqlStep{group, absent, expire, serviceInsert}, nil}},
		{managerActor, memberWriteCase{"manager is absent", []sqlStep{group, invitationManager()}, ErrHidden}},
		{managerActor, memberWriteCase{"ordinary member", []sqlStep{group, invitationManager("member")}, ErrHidden}},
		{serviceActor, memberWriteCase{"direct conversation", []sqlStep{invitationGroup("direct")}, ErrHidden}},
		{serviceActor, memberWriteCase{"missing conversation", []sqlStep{invitationGroup()}, ErrHidden}},
		{managerActor, memberWriteCase{"invitee already a member", []sqlStep{group, manager, inviteeMembership(true)}, ErrAlreadyMember}},
		{managerActor, memberWriteCase{"live pending invitation already exists", []sqlStep{group, manager, absent, expire, invitationCreateStep(managerActor)}, ErrInvitePending}},
	} {
		runMemberWriteCases(t, func(t *testing.T, s Store) error {
			got, err := s.CreateInvitation(t.Context(), "demo", roomID, tc.actor, CreateInviteInput{Kind: "agent", Subject: "b"})
			if tc.want == nil && got != invitationResult(tc.actor.ID(), "pending", "") {
				t.Errorf("CreateInvitation = %+v", got)
			}
			return err
		}, []memberWriteCase{tc.memberWriteCase})
	}
}

func revokeRead(row ...driver.Value) sqlStep {
	return queryStep(`SELECT status, expires_at <= statement_timestamp() AS overdue, statement_timestamp()
 FROM invitations WHERE app=$1 AND conversation=$2 AND id=$3`, []driver.Value{"demo", roomID, inviteID}, row...)
}

func revokeWrite(status string) sqlStep {
	return sqlStep{op: "exec", statement: "UPDATE invitations SET status='" + status + "', resolved_at=$4 WHERE app=$1 AND conversation=$2 AND id=$3 AND status='pending'",
		args: []driver.Value{"demo", roomID, inviteID, testNow}, affected: 1}
}

func TestRevokeInvitation(t *testing.T) {
	group, manager := invitationGroup("group"), invitationManager("manager")
	revoked, expired := revokeWrite("revoked"), revokeWrite("expired")
	runMemberWriteCases(t, func(t *testing.T, s Store) error {
		return s.RevokeInvitation(t.Context(), "demo", roomID, inviteID, managerActor)
	}, []memberWriteCase{
		{"missing room", []sqlStep{invitationGroup()}, ErrHidden},
		{"direct room", []sqlStep{invitationGroup("direct")}, ErrHidden},
		{"non-manager", []sqlStep{group, invitationManager("member")}, ErrHidden},
		{"missing or cross-room invitation", []sqlStep{group, manager, revokeRead()}, ErrHidden},
		{"accepted", []sqlStep{group, manager, revokeRead("accepted", false, testNow)}, ErrInviteAccepted},
		{"pending live", []sqlStep{group, manager, revokeRead("pending", false, testNow), revoked}, nil},
		{"pending overdue", []sqlStep{group, manager, revokeRead("pending", true, testNow), expired}, nil},
		{"revoked", []sqlStep{group, manager, revokeRead("revoked", true, testNow)}, nil},
		{"declined", []sqlStep{group, manager, revokeRead("declined", false, testNow)}, nil},
		{"expired", []sqlStep{group, manager, revokeRead("expired", true, testNow)}, nil},
		{"superseded", []sqlStep{group, manager, revokeRead("superseded", false, testNow)}, nil},
	})
	runMemberWriteCases(t, func(t *testing.T, s Store) error {
		return s.RevokeInvitation(t.Context(), "demo", roomID, inviteID, serviceActor)
	}, []memberWriteCase{{"service without member lookup", []sqlStep{group, revokeRead("pending", false, testNow), revoked}, nil}})
}

func preReadInvite(row ...driver.Value) sqlStep {
	return queryStep("SELECT conversation FROM invitations WHERE app=$1 AND id=$2 AND invitee=$3",
		[]driver.Value{"demo", inviteID, inviteeActor.ID()}, row...)
}

func acceptRead(row ...driver.Value) sqlStep {
	return queryStep(`SELECT id, conversation, inviter, invitee, status, created_at, expires_at, resolved_at,
 (expires_at > statement_timestamp()) AS live, statement_timestamp()
 FROM invitations WHERE app=$1 AND conversation=$2 AND id=$3 AND invitee=$4`,
		[]driver.Value{"demo", roomID, inviteID, inviteeActor.ID()}, row...)
}

func acceptWrite(row ...driver.Value) sqlStep {
	return queryStep(`UPDATE invitations SET status='accepted', resolved_at=$5
 WHERE app=$1 AND conversation=$2 AND id=$3 AND invitee=$4 AND status='pending' AND expires_at > $5
 RETURNING id, conversation, inviter, invitee, status, created_at, expires_at, resolved_at`,
		[]driver.Value{"demo", roomID, inviteID, inviteeActor.ID(), testNow}, row...)
}

func acceptGroup(row ...driver.Value) sqlStep {
	return queryStep("SELECT kind, last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE", []driver.Value{"demo", roomID}, row...)
}

func acceptMemberInsert() sqlStep {
	return sqlStep{op: "exec", statement: `INSERT INTO members(app, conversation, principal, role, read_seq, joined_seq, joined_at)
 VALUES ($1, $2, $3, 'member', $4, $4, statement_timestamp()) ON CONFLICT (app, conversation, principal) DO NOTHING`,
		args: []driver.Value{"demo", roomID, inviteeActor.ID(), int64(5)}, affected: 1}
}

func TestAcceptInvitation(t *testing.T) {
	lookup, group, noMember, member := preReadInvite(roomID), acceptGroup("group", int64(5)), inviteeMembership(false), inviteeMembership(true)
	inviter := managerActor.ID()
	accepted := append(invitationRow(inviteID, inviter, "accepted"), testNow)
	pending := acceptRead(append(invitationRow(inviteID, inviter, "pending"), nil, true, testNow)...)
	already := acceptRead(append(accepted, false, testNow)...)
	insert, update := acceptMemberInsert(), acceptWrite(accepted...)
	addedEvent := emitMemberEventSteps(roomID, "group", "member.added.v1", 5, inviteeActor.ID())
	cases := []memberWriteCase{
		{"invite absent or bound to another invitee", []sqlStep{preReadInvite()}, ErrHidden},
		{"missing room", []sqlStep{lookup, acceptGroup()}, ErrHidden},
		{"direct room", []sqlStep{lookup, acceptGroup("direct", int64(5))}, ErrHidden},
		{"post-lock invitation missing", []sqlStep{lookup, group, noMember, acceptRead()}, ErrHidden},
		{"pending live", append(append([]sqlStep{lookup, group, noMember, pending, insert}, addedEvent...), update), nil},
		{"pending live with membership already present", []sqlStep{lookup, group, member, pending, update}, nil},
		{"accepted with membership", []sqlStep{lookup, group, member, already}, nil},
		{"accepted after removal", []sqlStep{lookup, group, noMember, already}, ErrHidden},
		{"update guard missed after membership insert", append(append([]sqlStep{lookup, group, noMember, pending, insert}, addedEvent...), acceptWrite()), ErrHidden},
		{"pending overdue", []sqlStep{lookup, group, noMember, acceptRead(append(invitationRow(inviteID, inviter, "pending"), nil, false, testNow)...)}, ErrHidden},
	}
	for _, status := range []string{"declined", "revoked", "expired", "superseded"} {
		terminal := acceptRead(append(invitationRow(inviteID, inviter, status), testNow, true, testNow)...)
		cases = append(cases, memberWriteCase{status, []sqlStep{lookup, group, noMember, terminal}, ErrHidden})
	}
	for _, tc := range cases {
		runMemberWriteCases(t, func(t *testing.T, s Store) error {
			got, err := s.AcceptInvitation(t.Context(), "demo", inviteID, inviteeActor)
			if tc.want == nil && got != invitationResult(inviter, "accepted", canonicalNow) {
				t.Errorf("AcceptInvitation = %+v", got)
			}
			return err
		}, []memberWriteCase{tc})
	}
}

func declineRead(row ...driver.Value) sqlStep {
	return queryStep(`SELECT status, (expires_at > statement_timestamp()) AS live, statement_timestamp()
 FROM invitations WHERE app=$1 AND conversation=$2 AND id=$3 AND invitee=$4`,
		[]driver.Value{"demo", roomID, inviteID, inviteeActor.ID()}, row...)
}

func declineWrite(affected int64) sqlStep {
	return sqlStep{op: "exec", statement: `UPDATE invitations SET status='declined', resolved_at=$5
 WHERE app=$1 AND conversation=$2 AND id=$3 AND invitee=$4 AND status='pending' AND expires_at > $5`,
		args: []driver.Value{"demo", roomID, inviteID, inviteeActor.ID(), testNow}, affected: affected}
}

func TestDeclineInvitation(t *testing.T) {
	lookup, group, noMember, member := preReadInvite(roomID), invitationGroup("group"), inviteeMembership(false), inviteeMembership(true)
	pending := declineRead("pending", true, testNow)
	accepted := declineRead("accepted", false, testNow)
	cases := []memberWriteCase{
		{"invite absent or bound to another invitee", []sqlStep{preReadInvite()}, ErrHidden},
		{"missing room", []sqlStep{lookup, invitationGroup()}, ErrHidden},
		{"direct room", []sqlStep{lookup, invitationGroup("direct")}, ErrHidden},
		{"post-lock invitation missing", []sqlStep{lookup, group, noMember, declineRead()}, ErrHidden},
		{"pending live", []sqlStep{lookup, group, noMember, pending, declineWrite(1)}, nil},
		{"declined", []sqlStep{lookup, group, noMember, declineRead("declined", false, testNow)}, nil},
		{"accepted with membership", []sqlStep{lookup, group, member, accepted}, ErrInviteAccepted},
		{"accepted after removal", []sqlStep{lookup, group, noMember, accepted}, ErrHidden},
		{"update guard missed", []sqlStep{lookup, group, noMember, pending, declineWrite(0)}, ErrHidden},
		{"pending overdue", []sqlStep{lookup, group, noMember, declineRead("pending", false, testNow)}, ErrHidden},
	}
	for _, status := range []string{"revoked", "expired", "superseded"} {
		cases = append(cases, memberWriteCase{status, []sqlStep{lookup, group, noMember, declineRead(status, true, testNow)}, ErrHidden})
	}
	runMemberWriteCases(t, func(t *testing.T, s Store) error {
		return s.DeclineInvitation(t.Context(), "demo", inviteID, inviteeActor)
	}, cases)
}

func TestInvitationWriteDBErrors(t *testing.T) {
	group, manager, absent := invitationGroup("group"), invitationManager("manager"), inviteeMembership(false)
	const inviter = "human:a"
	boom := errors.New("database unavailable")
	for _, tc := range []struct {
		name  string
		call  func(context.Context, Store) error
		steps []sqlStep
	}{
		{"create", func(ctx context.Context, s Store) error {
			_, err := s.CreateInvitation(ctx, "demo", roomID, managerActor, CreateInviteInput{Kind: "agent", Subject: "b"})
			return err
		}, []sqlStep{group, manager, absent, expireOverdueInvitationStep(),
			invitationCreateStep(managerActor, invitationRow(inviteID, inviter, "pending")...)}},
		{"revoke", func(ctx context.Context, s Store) error {
			return s.RevokeInvitation(ctx, "demo", roomID, inviteID, managerActor)
		}, []sqlStep{group, manager, revokeRead("pending", false, testNow), revokeWrite("revoked")}},
		{"accept", func(ctx context.Context, s Store) error {
			_, err := s.AcceptInvitation(ctx, "demo", inviteID, inviteeActor)
			return err
		}, append(append([]sqlStep{preReadInvite(roomID), acceptGroup("group", int64(5)), absent,
			acceptRead(append(invitationRow(inviteID, inviter, "pending"), nil, true, testNow)...),
			acceptMemberInsert()}, emitMemberEventSteps(roomID, "group", "member.added.v1", 5, inviteeActor.ID())...),
			acceptWrite(append(invitationRow(inviteID, inviter, "accepted"), testNow)...))},
		{"decline", func(ctx context.Context, s Store) error {
			return s.DeclineInvitation(ctx, "demo", inviteID, inviteeActor)
		}, []sqlStep{preReadInvite(roomID), group, absent, declineRead("pending", true, testNow), declineWrite(1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := append([]sqlStep{{op: "begin", isolation: sql.LevelReadCommitted}}, tc.steps...)
			steps = append(steps, sqlStep{op: "commit"})
			for i, step := range steps {
				t.Run(fmt.Sprintf("%d_%s", i, step.op), func(t *testing.T) {
					script := append([]sqlStep(nil), steps[:i+1]...)
					script[i].err = boom
					if step.op != "begin" && step.op != "commit" {
						script = append(script, sqlStep{op: "rollback"})
					}
					if err := tc.call(t.Context(), scriptedStore(t, script...)); !errors.Is(err, boom) {
						t.Fatalf("error = %v, want %v", err, boom)
					}
				})
			}
		})
	}
}

func TestListRoomInvitations(t *testing.T) {
	const first = "SELECT inv.id, inv.conversation, inv.inviter, inv.invitee, inv.status, inv.created_at, inv.expires_at FROM "
	const lateral = ` LEFT JOIN LATERAL (SELECT id, conversation, inviter, invitee, status, created_at, expires_at FROM invitations
 WHERE app=c.app AND conversation=c.id AND status='pending' AND expires_at > statement_timestamp()`
	const order = " ORDER BY created_at DESC, id DESC LIMIT "
	const service = first + "conversations c" + lateral
	const manager = first + "members me JOIN conversations c ON c.app=me.app AND c.id=me.conversation" + lateral
	const serviceWhere = ") inv ON true WHERE c.app=$1 AND c.id=$2 AND c.kind='group' ORDER BY inv.created_at DESC, inv.id DESC"
	const managerWhere = ") inv ON true WHERE me.app=$1 AND me.conversation=$2 AND me.principal=$3 AND me.role='manager' AND c.kind='group' ORDER BY inv.created_at DESC, inv.id DESC"
	for _, tc := range []struct {
		actor               identity.Principal
		firstPage, nextPage string
		firstArgs, nextArgs []driver.Value
	}{
		{serviceActor, service + order + "$3" + serviceWhere,
			service + " AND (created_at, id) < ($3::timestamptz, $4::uuid)" + order + "$5" + serviceWhere,
			[]driver.Value{"demo", roomID, int64(2)}, []driver.Value{"demo", roomID, testNow.UTC(), inviteID, int64(2)}},
		{managerActor, manager + order + "$4" + managerWhere,
			manager + " AND (created_at, id) < ($4::timestamptz, $5::uuid)" + order + "$6" + managerWhere,
			[]driver.Value{"demo", roomID, managerActor.ID(), int64(2)}, []driver.Value{"demo", roomID, managerActor.ID(), testNow.UTC(), inviteID, int64(2)}},
	} {
		t.Run(tc.actor.Kind, func(t *testing.T) {
			listCase := func(t *testing.T, s Store, cursor string) (InvitationPage, error) {
				return s.ListRoomInvitations(t.Context(), "demo", roomID, tc.actor, cursor, 1)
			}
			testInvitationPages(t, listCase, tc.firstPage, tc.nextPage, tc.firstArgs, tc.nextArgs, []driver.Value{nil, nil, nil, nil, nil, nil, nil})
			// Missing room, direct room and missing manager authority all eliminate the anchor.
			if _, err := listCase(t, scriptedStore(t, pageQuery(tc.firstPage, tc.firstArgs)), ""); !errors.Is(err, ErrHidden) {
				t.Errorf("hidden room error = %v", err)
			}
		})
	}
}

func TestListIncomingInvitations(t *testing.T) {
	const first = `SELECT id, conversation, inviter, invitee, status, created_at, expires_at FROM invitations
 WHERE app=$1 AND invitee=$2 AND status='pending' AND expires_at > statement_timestamp()`
	const order = " ORDER BY created_at DESC, id DESC LIMIT "
	testInvitationPages(t, func(t *testing.T, s Store, cursor string) (InvitationPage, error) {
		return s.ListIncomingInvitations(t.Context(), "demo", inviteeActor, cursor, 1)
	}, first+order+"$3", first+" AND (created_at, id) < ($3::timestamptz, $4::uuid)"+order+"$5",
		[]driver.Value{"demo", inviteeActor.ID(), int64(2)}, []driver.Value{"demo", inviteeActor.ID(), testNow.UTC(), inviteID, int64(2)})
}

func testInvitationPages(t *testing.T, list func(*testing.T, Store, string) (InvitationPage, error),
	firstSQL, nextSQL string, firstArgs, nextArgs []driver.Value, emptyRows ...[]driver.Value) {
	t.Helper()
	inviter := managerActor.ID()
	older := invitationRow(olderID, inviter, "pending")
	store := scriptedStore(t,
		pageQuery(firstSQL, firstArgs, invitationRow(strings.ToUpper(inviteID), inviter, "pending"), older),
		pageQuery(nextSQL, nextArgs, older),
		pageQuery(firstSQL, firstArgs, emptyRows...))
	page, err := list(t, store, "")
	want := invitationResult(inviter, "pending", "")
	want.ID = strings.ToUpper(want.ID)
	if err != nil || len(page.Invitations) != 1 || page.Invitations[0] != want {
		t.Fatalf("first page = %+v, err = %v", page, err)
	}
	wantCursor := cursorJSON(fmt.Sprintf(`{"v":1,"t":%d,"id":"%s"}`, testNow.UnixMicro(), inviteID))
	if page.NextCursor != wantCursor {
		t.Fatalf("first page cursor = %q, want %q", page.NextCursor, wantCursor)
	}
	next, err := list(t, store, page.NextCursor)
	if err != nil || len(next.Invitations) != 1 || next.Invitations[0].ID != olderID || next.NextCursor != "" {
		t.Fatalf("next page = %+v, err = %v", next, err)
	}
	empty, err := list(t, store, "")
	if err != nil || empty.Invitations == nil || len(empty.Invitations) != 0 || empty.NextCursor != "" {
		t.Fatalf("empty page = %+v, err = %v", empty, err)
	}

	boom := errors.New("database unavailable")
	failed := pageQuery(firstSQL, firstArgs)
	failed.err = boom
	if _, err := list(t, scriptedStore(t, failed), ""); !errors.Is(err, boom) {
		t.Errorf("list query error = %v, want %v", err, boom)
	}
}

func TestListInvitationValidation(t *testing.T) {
	for _, tc := range []struct {
		actor  identity.Principal
		cursor string
		limit  int
	}{
		{identity.Principal{}, "", 1},
		{managerActor, "", 0},
		{serviceActor, "", 101},
		{inviteeActor, "invalid", 100},
		{inviteeActor, cursorJSON(`{"v":1,"t":0,"id":"` + inviteID + `","a":""}`), 1},
		{inviteeActor, cursorJSON(`{"v":1,"t":9223372036854775807,"id":"` + inviteID + `"}`), 1},
	} {
		if _, err := (Store{}).ListRoomInvitations(t.Context(), "demo", roomID, tc.actor, tc.cursor, tc.limit); !errors.Is(err, ErrInvalid) {
			t.Errorf("ListRoomInvitations(%+v) error = %v", tc, err)
		}
		if _, err := (Store{}).ListIncomingInvitations(t.Context(), "demo", tc.actor, tc.cursor, tc.limit); !errors.Is(err, ErrInvalid) {
			t.Errorf("ListIncomingInvitations(%+v) error = %v", tc, err)
		}
	}
	if _, err := (Store{}).ListRoomInvitations(t.Context(), "demo", "invalid", managerActor, "", 1); !errors.Is(err, ErrInvalid) {
		t.Errorf("ListRoomInvitations invalid room: %v", err)
	}
}

func retiredKeyStep(creator, key string, row ...driver.Value) sqlStep {
	return queryStep("SELECT provision_hash FROM retired_provision_keys WHERE app=$1 AND provision_creator=$2 AND client_key=$3",
		[]driver.Value{"demo", creator, key}, row...)
}
