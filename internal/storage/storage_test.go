package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"

	"campusly.dev/messaging/internal/identity"
)

func TestCreateValidation(t *testing.T) {
	alice := identity.Principal{Kind: "human", Subject: "a"}
	agent := identity.Principal{Kind: "agent", Subject: "a"}
	members := []identity.Principal{alice, agent}
	tooMany := make([]identity.Principal, 65)
	for i := range tooMany {
		tooMany[i] = identity.Principal{Kind: "human", Subject: fmt.Sprintf("member-%d", i)}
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
		{"duplicate principal", Conversation{"group", "private", "managed", []identity.Principal{alice, alice}}},
		{"invalid principal", Conversation{"group", "private", "managed", []identity.Principal{{Kind: "other", Subject: "a"}}}},
		{"direct with one member", Conversation{"direct", "private", "managed", members[:1]}},
		{"direct with three members", Conversation{"direct", "private", "managed", []identity.Principal{alice, agent, {Kind: "service", Subject: "a"}}}},
		{"public direct", Conversation{"direct", "public", "managed", members}},
		{"open direct", Conversation{"direct", "private", "open", members}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := (Store{}).Create(t.Context(), "demo", tc.body); !errors.Is(err, ErrInvalid) {
				t.Fatalf("Create error = %v, want %v", err, ErrInvalid)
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
			store := scriptedStore(t, append([]sqlStep{{op: "begin"}}, tc.steps...)...)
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
	direct := Conversation{"direct", "private", "managed", []identity.Principal{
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
		{"new pair", []sqlStep{missing, insert, insertMembers(`{"agent:a","human:a"}`)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := append([]sqlStep{{op: "begin"}}, tc.steps...)
			store := scriptedStore(t, append(steps, sqlStep{op: "commit"})...)
			if id, err := store.Create(t.Context(), "demo", direct); err != nil || id != "room" {
				t.Fatalf("Create = (%q, %v), want room", id, err)
			}
		})
	}
}

func TestCreateGroupBatchesMembers(t *testing.T) {
	group := Conversation{"group", "public", "open", []identity.Principal{
		{Kind: "human", Subject: "a"}, {Kind: "agent", Subject: "a"}, {Kind: "service", Subject: "a"},
	}}
	store := scriptedStore(t, sqlStep{op: "begin"},
		queryStep(`INSERT INTO conversations(app,kind,visibility,admission)
 VALUES ($1,$2,$3,$4) RETURNING id`, []driver.Value{"demo", "group", "public", "open"}, "room"),
		insertMembers(`{"human:a","agent:a","service:a"}`), sqlStep{op: "commit"})
	if id, err := store.Create(t.Context(), "demo", group); err != nil || id != "room" {
		t.Fatalf("Create = (%q, %v), want room", id, err)
	}
}

type sqlStep struct {
	op, statement string
	args, row     []driver.Value
}

func queryStep(statement string, args []driver.Value, row ...driver.Value) sqlStep {
	return sqlStep{"query", statement, args, row}
}

func insertMembers(array string) sqlStep {
	return sqlStep{op: "exec", statement: `INSERT INTO members(app,conversation,principal)
 SELECT $1,$2,p FROM unnest($3::text[]) AS p ON CONFLICT DO NOTHING`, args: []driver.Value{"demo", "room", array}}
}

// Each test has a private connector, connection, and script. No global driver registration is needed.
type sqlScript struct {
	t     *testing.T
	steps []sqlStep
}

func scriptedStore(t *testing.T, steps ...sqlStep) Store {
	s := &sqlScript{t, steps}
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
	_, err := s.consume("begin", "", nil)
	return s, err
}

func (s *sqlScript) Commit() error {
	_, err := s.consume("commit", "", nil)
	return err
}

func (s *sqlScript) Rollback() error {
	_, err := s.consume("rollback", "", nil)
	return err
}

func (s *sqlScript) QueryContext(_ context.Context, statement string, args []driver.NamedValue) (driver.Rows, error) {
	row, err := s.consume("query", statement, args)
	return &scriptRows{row: row}, err
}

func (s *sqlScript) ExecContext(_ context.Context, statement string, args []driver.NamedValue) (driver.Result, error) {
	_, err := s.consume("exec", statement, args)
	return driver.RowsAffected(1), err
}

func (s *sqlScript) consume(op, statement string, args []driver.NamedValue) ([]driver.Value, error) {
	if len(s.steps) == 0 {
		s.t.Errorf("unexpected SQL operation: %s %s", op, statement)
		return nil, errors.New("extra SQL operation")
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
		return nil, errors.New("SQL operation did not match")
	}
	return want.row, nil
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
