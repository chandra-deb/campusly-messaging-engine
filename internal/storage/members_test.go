package storage

import (
	"context"
	"database/sql/driver"
	"errors"
	"reflect"
	"strings"
	"testing"

	"campusly.dev/messaging/internal/identity"
)

func addMemberLock(row ...driver.Value) sqlStep {
	return queryStep("SELECT kind, last_seq FROM conversations WHERE app=$1 AND id=$2 FOR UPDATE", []driver.Value{"demo", roomID}, row...)
}

func addMemberRole(row ...driver.Value) sqlStep {
	return queryStep("SELECT role FROM members WHERE app=$1 AND conversation=$2 AND principal=$3",
		[]driver.Value{"demo", roomID, "agent:b"}, row...)
}

func addMemberInsert(role string) sqlStep {
	return sqlStep{op: "exec", statement: `INSERT INTO members(app,conversation,principal,role,read_seq,joined_seq,joined_at)
 VALUES ($1,$2,$3,$4,$5,$5,statement_timestamp()) ON CONFLICT DO NOTHING`, args: []driver.Value{"demo", roomID, "agent:b", role, int64(12)}, affected: 1}
}

func addMemberCloseInvites() sqlStep {
	step := supersedeInvitationsStep()
	step.args = []driver.Value{"demo", roomID, "agent:b"}
	return step
}

func TestAddMember(t *testing.T) {
	target := SeedMember{Kind: "agent", Subject: "b"}
	for _, tc := range []struct {
		id     string
		target SeedMember
	}{
		{"room", target},
		{roomID, SeedMember{Kind: "other", Subject: "b"}},
		{roomID, SeedMember{Kind: "agent", Subject: "b", Role: "owner"}},
	} {
		if err := scriptedStore(t).AddMember(t.Context(), "demo", tc.id, tc.target); !errors.Is(err, ErrInvalid) {
			t.Errorf("AddMember(%q, %+v) = %v, want ErrInvalid", tc.id, tc.target, err)
		}
	}

	group := addMemberLock("group", int64(12))
	absent, member, manager := addMemberRole(), addMemberRole("member"), addMemberRole("manager")
	closeInvites := addMemberCloseInvites()
	addedEvent := emitMemberEventSteps(roomID, "group", "member.added.v1", 12, "agent:b")
	for _, tc := range []struct {
		name  string
		role  string
		steps []sqlStep
		want  error
	}{
		{"missing conversation", "", []sqlStep{addMemberLock()}, ErrHidden},
		{"direct conversation", "", []sqlStep{addMemberLock("direct", int64(0))}, ErrHidden},
		{"admits as member", "", append(append([]sqlStep{group, absent, addMemberInsert("member")}, addedEvent...), closeInvites), nil},
		{"admits as manager", "manager", append(append([]sqlStep{group, absent, addMemberInsert("manager")}, addedEvent...), closeInvites), nil},
		{"current member", "", []sqlStep{group, manager, closeInvites}, nil},
		{"current member with the same role", "member", []sqlStep{group, member, closeInvites}, nil},
		{"current member with another role", "manager", []sqlStep{group, member}, ErrAlreadyMember},
		{"current manager asked as member", "member", []sqlStep{group, manager}, ErrAlreadyMember},
	} {
		asked := target
		asked.Role = tc.role
		runMemberWriteCases(t, func(t *testing.T, s Store) error {
			return s.AddMember(t.Context(), "demo", roomID, asked)
		}, []memberWriteCase{{tc.name, tc.steps, tc.want}})
	}

	steps := append(append([]sqlStep{beginStep, group, absent, addMemberInsert("member")}, addedEvent...), closeInvites, commitStep)
	testEveryStepFails(t, steps, func(ctx context.Context, s Store) error { return s.AddMember(ctx, "demo", roomID, target) })
}

func deleteGroupWrites(creator, key, hash driver.Value) []sqlStep {
	args := []driver.Value{"demo", roomID}
	steps := []sqlStep{
		{op: "query", statement: "SELECT principal FROM members WHERE app=$1 AND conversation=$2 ORDER BY principal",
			args: args, rows: [][]driver.Value{{"agent:b"}, {"human:a"}}},
	}
	for _, table := range []string{"outbox", "messages", "invitations", "members"} {
		steps = append(steps, sqlStep{op: "exec", statement: "DELETE FROM " + table + " WHERE app=$1 AND conversation=$2", args: args})
	}
	steps = append(steps, queryStep("DELETE FROM conversations WHERE app=$1 AND id=$2 RETURNING provision_creator, client_key, provision_hash",
		args, creator, key, hash))
	if key != nil {
		steps = append(steps, sqlStep{op: "exec", statement: `INSERT INTO retired_provision_keys(app,provision_creator,client_key,provision_hash)
 VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, args: []driver.Value{"demo", creator, key, hash}, affected: 1})
	}
	steps = append(steps,
		queryStep(`INSERT INTO durable_events(app,event_type,conversation,conversation_kind,seq,created_at)
 VALUES ($1,'conversation.deleted.v1',$2,'group',$3,statement_timestamp()) RETURNING insert_order`,
			[]driver.Value{"demo", roomID, int64(12)}, int64(9)),
		sqlStep{op: "exec", statement: `INSERT INTO durable_event_targets(insert_order,app,principal)
 SELECT $1,$2,p FROM unnest($3::text[]) AS t(p)`,
			args: []driver.Value{int64(9), "demo", `{"agent:b","human:a"}`}, affected: 2},
	)
	return steps
}

func TestDeleteGroup(t *testing.T) {
	for _, tc := range []struct {
		id    string
		actor identity.Principal
	}{{"room", serviceActor}, {roomID, identity.Principal{}}} {
		if err := scriptedStore(t).DeleteGroup(t.Context(), "demo", tc.id, tc.actor); !errors.Is(err, ErrInvalid) {
			t.Errorf("DeleteGroup(%q, %+v) = %v, want ErrInvalid", tc.id, tc.actor, err)
		}
	}

	group := addMemberLock("group", int64(12))
	plain := deleteGroupWrites(nil, nil, nil)
	keyed := deleteGroupWrites("service:provisioner", "retry", strings.Repeat("a", 64))
	for _, tc := range []struct {
		name  string
		actor identity.Principal
		steps []sqlStep
		want  error
	}{
		{"missing conversation", serviceActor, []sqlStep{addMemberLock()}, ErrHidden},
		{"direct conversation", serviceActor, []sqlStep{addMemberLock("direct", int64(0))}, ErrHidden},
		{"not a member", managerActor, []sqlStep{group, invitationManager()}, ErrHidden},
		{"ordinary member", managerActor, []sqlStep{group, invitationManager("member")}, ErrHidden},
		{"manager", managerActor, append([]sqlStep{group, invitationManager("manager")}, plain...), nil},
		{"service", serviceActor, append([]sqlStep{group}, plain...), nil},
		{"provisioned group retires its key", serviceActor, append([]sqlStep{group}, keyed...), nil},
	} {
		runMemberWriteCases(t, func(t *testing.T, s Store) error {
			return s.DeleteGroup(t.Context(), "demo", roomID, tc.actor)
		}, []memberWriteCase{{tc.name, tc.steps, tc.want}})
	}

	steps := append(append([]sqlStep{beginStep, group, invitationManager("manager")}, keyed...), commitStep)
	testEveryStepFails(t, steps, func(ctx context.Context, s Store) error {
		return s.DeleteGroup(ctx, "demo", roomID, managerActor)
	})
}

func TestListMembers(t *testing.T) {
	for _, tc := range []struct {
		id    string
		actor identity.Principal
		limit int
	}{{"room", serviceActor, 1}, {roomID, identity.Principal{}, 1}, {roomID, serviceActor, 0}, {roomID, serviceActor, 101}} {
		if _, err := scriptedStore(t).ListMembers(t.Context(), "demo", tc.id, tc.actor, "", tc.limit); !errors.Is(err, ErrInvalid) {
			t.Errorf("ListMembers(%q, %+v, %d) = %v, want ErrInvalid", tc.id, tc.actor, tc.limit, err)
		}
	}

	const columns = "SELECT m.principal, m.role, m.joined_at FROM "
	const serviceQuery = columns + "conversations c LEFT JOIN LATERAL (SELECT principal, role, joined_at FROM members WHERE app=c.app AND conversation=c.id"
	const serviceWhere = ") m ON true WHERE c.app=$1 AND c.id=$2 ORDER BY m.principal"
	const memberQuery = columns + "members me LEFT JOIN LATERAL (SELECT principal, role, joined_at FROM members WHERE app=me.app AND conversation=me.conversation"
	const memberWhere = ") m ON true WHERE me.app=$1 AND me.conversation=$2 AND me.principal=$3 ORDER BY m.principal"
	alice, bob := []driver.Value{"agent:a", "manager", testNow}, []driver.Value{"human:a", "member", testNow}
	wantAlice, wantBob := Member{"agent:a", "manager", canonicalNow}, Member{"human:a", "member", canonicalNow}
	next := encodeMemberCursor("agent:a")

	for _, tc := range []struct {
		name            string
		actor           identity.Principal
		first, second   string
		firstA, secondA []driver.Value
	}{
		{"service", serviceActor,
			serviceQuery + " ORDER BY principal LIMIT $3" + serviceWhere,
			serviceQuery + " AND principal>$3 ORDER BY principal LIMIT $4" + serviceWhere,
			[]driver.Value{"demo", roomID, int64(2)}, []driver.Value{"demo", roomID, "agent:a", int64(2)}},
		{"member", managerActor,
			memberQuery + " ORDER BY principal LIMIT $4" + memberWhere,
			memberQuery + " AND principal>$4 ORDER BY principal LIMIT $5" + memberWhere,
			[]driver.Value{"demo", roomID, "human:a", int64(2)}, []driver.Value{"demo", roomID, "human:a", "agent:a", int64(2)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := scriptedStore(t, pageQuery(tc.first, tc.firstA, alice, bob), pageQuery(tc.second, tc.secondA, bob))
			got, err := store.ListMembers(t.Context(), "demo", roomID, tc.actor, "", 1)
			want := MemberPage{Members: []Member{wantAlice}, NextCursor: next}
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("first page = %+v, %v, want %+v", got, err, want)
			}
			got, err = store.ListMembers(t.Context(), "demo", roomID, tc.actor, got.NextCursor, 1)
			want = MemberPage{Members: []Member{wantBob}}
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("second page = %+v, %v, want %+v", got, err, want)
			}
		})
	}

	first := serviceQuery + " ORDER BY principal LIMIT $3" + serviceWhere
	args := []driver.Value{"demo", roomID, int64(2)}
	t.Run("empty group for a service", func(t *testing.T) {
		store := scriptedStore(t, pageQuery(first, args, []driver.Value{nil, nil, nil}))
		got, err := store.ListMembers(t.Context(), "demo", roomID, serviceActor, "", 1)
		if err != nil || got.Members == nil || len(got.Members) != 0 || got.NextCursor != "" {
			t.Fatalf("ListMembers = %+v, %v", got, err)
		}
	})
	t.Run("hidden", func(t *testing.T) {
		store := scriptedStore(t, pageQuery(first, args))
		if _, err := store.ListMembers(t.Context(), "demo", roomID, serviceActor, "", 1); !errors.Is(err, ErrHidden) {
			t.Fatalf("ListMembers = %v, want ErrHidden", err)
		}
	})
}

func TestMemberCursor(t *testing.T) {
	longest := "service:" + strings.Repeat("a", 128)
	for _, principal := range []string{"human:a", "agent:.", longest} {
		raw := encodeMemberCursor(principal)
		if got, err := decodeMemberCursor(raw); err != nil || got != principal || len(raw) > 256 {
			t.Errorf("round trip %q = %q, %v (%d bytes)", principal, got, err, len(raw))
		}
	}
	const valid = `{"v":1,"p":"human:a"}`
	for _, tc := range []struct{ name, raw string }{
		{"bad base64", "+"},
		{"padded", cursorJSON(valid) + "="},
		{"too large", strings.Repeat("A", 257)},
		{"trailing value", cursorJSON(valid + `1`)},
		{"duplicate key", cursorJSON(strings.Replace(valid, `"v":1`, `"v":1,"v":1`, 1))},
		{"extra key", cursorJSON(strings.TrimSuffix(valid, "}") + `,"x":1}`)},
		{"missing version", cursorJSON(`{"p":"human:a"}`)},
		{"wrong version", cursorJSON(strings.Replace(valid, `"v":1`, `"v":2`, 1))},
		{"missing principal", cursorJSON(`{"v":1}`)},
		{"numeric principal", cursorJSON(strings.Replace(valid, `"human:a"`, `1`, 1))},
		{"unknown kind", cursorJSON(strings.Replace(valid, "human", "other", 1))},
		{"no separator", cursorJSON(strings.Replace(valid, "human:a", "human", 1))},
		{"extra separator", cursorJSON(strings.Replace(valid, "human:a", "human:a:b", 1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := scriptedStore(t).ListMembers(t.Context(), "demo", roomID, serviceActor, tc.raw, 1); !errors.Is(err, ErrInvalid) {
				t.Fatalf("ListMembers = %v, want ErrInvalid", err)
			}
		})
	}
}
