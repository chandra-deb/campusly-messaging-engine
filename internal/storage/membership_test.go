package storage

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
)

func TestIsMember(t *testing.T) {
	const statement = `SELECT EXISTS (SELECT 1 FROM members WHERE app=$1 AND conversation=$2 AND principal=$3)`
	boom := errors.New("database unavailable")
	for _, tc := range []struct {
		name, app, room, principal string
		member                     bool
		err                        error
	}{
		{"member", "demo", outboxTestID, "human:123", true, nil},
		{"uppercase UUID", "demo", strings.ToUpper(outboxTestID), "agent:123", true, nil},
		{"absent", "other", outboxTestID, "human:123", false, nil},
		{"database failure", "demo", outboxTestID, "service:123", false, boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := queryStep(statement, []driver.Value{tc.app, tc.room, tc.principal}, tc.member)
			q.nonTx, q.err = true, tc.err
			member, err := scriptedStore(t, q).IsMember(t.Context(), tc.app, tc.room, tc.principal)
			if member != tc.member || !errors.Is(err, tc.err) {
				t.Fatalf("IsMember = %v, %v", member, err)
			}
		})
	}
	for _, id := range []string{"", "bad", strings.ReplaceAll(outboxTestID, "-", ""), outboxTestID + "\n"} {
		member, err := scriptedStore(t).IsMember(t.Context(), "demo", id, "human:123")
		if member || err != nil {
			t.Fatalf("invalid UUID produced %v, %v", member, err)
		}
		member, err = (Store{}).IsMember(t.Context(), "demo", id, "human:123")
		if member || !errors.Is(err, ErrInvalid) {
			t.Fatalf("nil DB with invalid UUID produced %v, %v", member, err)
		}
	}
}
