package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"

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
		{"empty members", Conversation{"group", "private", "managed", nil}},
		{"too many members", Conversation{"group", "private", "managed", tooMany}},
		{"invalid visibility", Conversation{"group", "unknown", "managed", members}},
		{"invalid admission", Conversation{"group", "private", "unknown", members}},
		{"invalid kind", Conversation{"unknown", "private", "managed", members}},
		{"duplicate principal", Conversation{"group", "private", "managed", []SeedMember{alice, alice}}},
		{"duplicate principal with different roles", Conversation{"group", "private", "managed", []SeedMember{explicitMember, manager}}},
		{"invalid principal", Conversation{"group", "private", "managed", []SeedMember{{Kind: "other", Subject: "a"}}}},
		{"invalid group role", Conversation{"group", "private", "managed", []SeedMember{{Kind: "human", Subject: "a", Role: "owner"}}}},
		{"direct with one member", Conversation{"direct", "private", "managed", members[:1]}},
		{"direct with three members", Conversation{"direct", "private", "managed", []SeedMember{alice, agent, {Kind: "service", Subject: "a"}}}},
		{"public direct", Conversation{"direct", "public", "managed", members}},
		{"open direct", Conversation{"direct", "private", "open", members}},
		{"explicit member on direct", Conversation{"direct", "private", "managed", []SeedMember{explicitMember, agent}}},
		{"explicit manager on direct", Conversation{"direct", "private", "managed", []SeedMember{manager, agent}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := scriptedStore(t).Create(t.Context(), "demo", tc.body); !errors.Is(err, ErrInvalid) {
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
		name string
		body Send
	}{
		{"empty key", Send{"", "text"}},
		{"invalid key", Send{"with space", "text"}},
		{"long key", Send{strings.Repeat("a", 129), "text"}},
		{"empty text", Send{"key", ""}},
		{"whitespace text", Send{"key", " \t\n"}},
		{"embedded NUL", Send{"key", "before\x00after"}},
		{"too many text bytes", Send{"key", strings.Repeat("é", 4097)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := (Store{}).Send(t.Context(), "demo", "room", "human:a", tc.body); !errors.Is(err, ErrInvalid) {
				t.Fatalf("Send error = %v, want %v", err, ErrInvalid)
			}
		})
	}
}

func TestSendMembershipAndReplay(t *testing.T) {
	lock := queryStep("SELECT last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE",
		[]driver.Value{"demo", "room"}, int64(7))
	member := queryStep("SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3",
		[]driver.Value{"demo", "room", "human:a"}, int64(1))
	replay := queryStep("SELECT id,seq,sender,body FROM messages WHERE app=$1 AND conversation=$2 AND sender=$3 AND client_key=$4",
		[]driver.Value{"demo", "room", "human:a", "retry"}, "message", int64(7), "human:a", "original")
	noRoom, noMember := lock, member
	noRoom.row, noMember.row = nil, nil

	for _, tc := range []struct {
		name  string
		text  string
		steps []sqlStep
		want  error
	}{
		{"missing conversation", "original", []sqlStep{noRoom, {op: "rollback"}}, ErrHidden},
		{"missing membership", "original", []sqlStep{lock, noMember, {op: "rollback"}}, ErrHidden},
		{"identical replay", "original", []sqlStep{lock, member, replay, {op: "commit"}}, nil},
		{"different replay", "changed", []sqlStep{lock, member, replay, {op: "rollback"}}, ErrConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := scriptedStore(t, append([]sqlStep{{op: "begin", isolation: sql.LevelReadCommitted}}, tc.steps...)...)
			got, err := store.Send(t.Context(), "demo", "room", "human:a", Send{"retry", tc.text})
			if !errors.Is(err, tc.want) {
				t.Fatalf("Send error = %v, want %v", err, tc.want)
			}
			if want := (Message{"message", 7, "human:a", "original"}); tc.want == nil && got != want {
				t.Errorf("Send = %+v, want %+v", got, want)
			}
		})
	}
}

func TestCreateDirect(t *testing.T) {
	direct := Conversation{"direct", "private", "managed", []SeedMember{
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
		{"new pair", []sqlStep{missing, insert, insertMembers(`{"agent:a","human:a"}`, `{"member","member"}`)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := append([]sqlStep{{op: "begin", isolation: sql.LevelReadCommitted}}, tc.steps...)
			store := scriptedStore(t, append(steps, sqlStep{op: "commit"})...)
			if id, err := store.Create(t.Context(), "demo", direct); err != nil || id != "room" {
				t.Fatalf("Create = (%q, %v), want room", id, err)
			}
		})
	}
}

func TestCreateGroupBatchesMembers(t *testing.T) {
	group := Conversation{"group", "public", "open", []SeedMember{
		{Kind: "human", Subject: "a"},
		{Kind: "agent", Subject: "a", Role: "manager"},
		{Kind: "service", Subject: "a", Role: "member"},
	}}
	store := scriptedStore(t, sqlStep{op: "begin", isolation: sql.LevelReadCommitted},
		queryStep(`INSERT INTO conversations(app,kind,visibility,admission)
 VALUES ($1,$2,$3,$4) RETURNING id`, []driver.Value{"demo", "group", "public", "open"}, "room"),
		insertMembers(`{"human:a","agent:a","service:a"}`, `{"member","manager","member"}`), sqlStep{op: "commit"})
	if id, err := store.Create(t.Context(), "demo", group); err != nil || id != "room" {
		t.Fatalf("Create = (%q, %v), want room", id, err)
	}
}

func TestJoin(t *testing.T) {
	const lock = "SELECT kind, admission FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE"
	args := []driver.Value{"demo", "room"}
	open := queryStep(lock, args, "group", "open")
	join := joinMemberStep()
	alreadyJoined := join
	alreadyJoined.affected = 0
	runMemberWriteCases(t, func(t *testing.T, s Store) error {
		return s.Join(t.Context(), "demo", "room", "human:a")
	}, []memberWriteCase{
		{"missing conversation", []sqlStep{queryStep(lock, args)}, ErrHidden},
		{"direct conversation", []sqlStep{queryStep(lock, args, "direct", "managed")}, ErrHidden},
		{"managed group", []sqlStep{queryStep(lock, args, "group", "managed")}, ErrHidden},
		{"join open group", []sqlStep{open, join}, nil},
		{"already joined", []sqlStep{open, alreadyJoined}, nil},
	})
}

func TestLeave(t *testing.T) {
	group := conversationKind("group")
	direct := conversationKind("direct")
	member := queriedMemberRole("member")
	manager := queriedMemberRole("manager")
	remove := deleteMemberStep()
	runMemberWriteCases(t, func(t *testing.T, s Store) error {
		return s.Leave(t.Context(), "demo", "room", "human:a")
	}, []memberWriteCase{
		{"missing conversation", []sqlStep{conversationKind()}, ErrHidden},
		{"nonmember in group", []sqlStep{group, queriedMemberRole()}, ErrHidden},
		{"nonmember in direct", []sqlStep{direct, queriedMemberRole()}, ErrHidden},
		{"member in direct", []sqlStep{direct, member}, ErrHidden},
		{"member in group", []sqlStep{group, member, remove}, nil},
		{"last manager with other members", []sqlStep{group, manager, otherGroupMembers(false, true)}, ErrLastManager},
		{"sole member is a manager", []sqlStep{group, manager, otherGroupMembers(false, false), remove}, nil},
		{"another manager remains", []sqlStep{group, manager, otherGroupMembers(true, true), remove}, nil},
	})
}

func TestRemoveMember(t *testing.T) {
	target := identity.Principal{Kind: "human", Subject: "a"}
	if err := scriptedStore(t).RemoveMember(t.Context(), "demo", "room", identity.Principal{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("RemoveMember invalid target error = %v, want %v", err, ErrInvalid)
	}
	group := conversationKind("group")
	manager := queriedMemberRole("manager")
	remove := deleteMemberStep()
	runMemberWriteCases(t, func(t *testing.T, s Store) error {
		return s.RemoveMember(t.Context(), "demo", "room", target)
	}, []memberWriteCase{
		{"missing conversation", []sqlStep{conversationKind()}, ErrHidden},
		{"direct conversation", []sqlStep{conversationKind("direct")}, ErrHidden},
		{"already absent", []sqlStep{group, queriedMemberRole()}, nil},
		{"member in group", []sqlStep{group, queriedMemberRole("member"), remove}, nil},
		{"last manager with other members", []sqlStep{group, manager, otherGroupMembers(false, true)}, ErrLastManager},
		{"sole member is a manager", []sqlStep{group, manager, otherGroupMembers(false, false), remove}, nil},
		{"another manager remains", []sqlStep{group, manager, otherGroupMembers(true, true), remove}, nil},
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
	manager := queriedMemberRole("manager")
	for _, tc := range []struct {
		name  string
		call  func(context.Context, Store) error
		steps []sqlStep
	}{
		{"join", func(ctx context.Context, s Store) error { return s.Join(ctx, "demo", "room", "human:a") },
			[]sqlStep{begin, queryStep("SELECT kind, admission FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE",
				[]driver.Value{"demo", "room"}, "group", "open"), joinMemberStep(), commit}},
		{"leave", func(ctx context.Context, s Store) error { return s.Leave(ctx, "demo", "room", "human:a") },
			[]sqlStep{begin, group, manager, otherGroupMembers(false, false), deleteMemberStep(), commit}},
		{"remove", func(ctx context.Context, s Store) error { return s.RemoveMember(ctx, "demo", "room", target) },
			[]sqlStep{begin, group, manager, otherGroupMembers(false, false), deleteMemberStep(), commit}},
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
	return sqlStep{op: "exec", statement: "INSERT INTO members(app,conversation,principal) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
		args: []driver.Value{"demo", "room", "human:a"}, affected: 1}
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
	isolation     sql.IsolationLevel
	affected      int64
	err           error
}

func queryStep(statement string, args []driver.Value, row ...driver.Value) sqlStep {
	return sqlStep{op: "query", statement: statement, args: args, row: row}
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
	return &scriptRows{row: step.row}, nil
}

func (s *sqlScript) ExecContext(_ context.Context, statement string, args []driver.NamedValue) (driver.Result, error) {
	step, err := s.consume("exec", statement, args)
	return driver.RowsAffected(step.affected), err
}

func (s *sqlScript) consume(op, statement string, args []driver.NamedValue) (sqlStep, error) {
	if (op == "query" || op == "exec") && !s.inTx {
		s.t.Errorf("nontransactional %s: %s", op, statement)
		return sqlStep{}, errors.New("SQL outside transaction")
	}
	if len(s.steps) == 0 {
		s.t.Errorf("unexpected SQL operation: %s %s", op, statement)
		return sqlStep{}, errors.New("extra SQL operation")
	}
	want := s.steps[0]
	s.steps = s.steps[1:]
	var values []driver.Value
	for _, arg := range args {
		values = append(values, arg.Value)
	}
	if op != want.op || strings.Join(strings.Fields(statement), " ") != strings.Join(strings.Fields(want.statement), " ") ||
		!reflect.DeepEqual(values, want.args) {
		s.t.Errorf("got %s %s %v, want %s %s %v", op, statement, values, want.op, want.statement, want.args)
		return sqlStep{}, errors.New("SQL operation did not match")
	}
	return want, want.err
}

type scriptRows struct {
	row  []driver.Value
	read bool
}

func (r *scriptRows) Columns() []string { return make([]string, len(r.row)) }
func (r *scriptRows) Close() error      { return nil }

func (r *scriptRows) Next(dest []driver.Value) error {
	if r.read || r.row == nil {
		return io.EOF
	}
	copy(dest, r.row)
	r.read = true
	return nil
}
