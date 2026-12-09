package pdustore

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/platform/pdu"
)

// Synapse 1.167 (#20556): a state_groups_state row with a NULL event_id is a
// tombstone, and get_state_group_delta answers no delta for a group whose
// delta holds one. On a fresh database, since Synapse's schema still says
// NOT NULL.
func TestStateGroupTombstones(t *testing.T) {
	admin := os.Getenv("INBOUND_TEST_ADMIN_DSN")
	if admin == "" {
		t.Skip("INBOUND_TEST_ADMIN_DSN not set")
	}
	if strings.Contains(admin, "/var/sockets") {
		t.Fatal("INBOUND_TEST_ADMIN_DSN must be a throwaway database, not the live one")
	}
	ctx := context.Background()
	ac, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("pdustore_tombstone_%d", time.Now().UnixNano())
	if _, err := ac.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = ac.Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)")
		_ = ac.Close(context.Background())
	})
	dsn := admin + " dbname=" + name
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, `
		CREATE TABLE state_groups_state (state_group BIGINT NOT NULL, room_id TEXT NOT NULL,
			type TEXT NOT NULL, state_key TEXT NOT NULL, event_id TEXT);
		CREATE TABLE state_group_edges (state_group BIGINT NOT NULL, prev_state_group BIGINT NOT NULL);
		INSERT INTO state_groups_state VALUES
			(1, '!r', 'm.room.topic', '', '$t'),
			(1, '!r', 'm.room.member', '@b:x', '$b'),
			(2, '!r', 'm.room.member', '@b:x', NULL),
			(3, '!r', 'm.room.member', '@b:x', '$b2');
		INSERT INTO state_group_edges VALUES (2, 1), (3, 2);`); err != nil {
		t.Fatal(err)
	}
	st, err := Open(ctx, dsn, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	topic := pdu.StateKey{Type: "m.room.topic"}
	b := pdu.StateKey{Type: "m.room.member", StateKey: "@b:x"}
	for group, want := range map[int64]pdu.StateMap{
		1: {topic: "$t", b: "$b"},
		2: {topic: "$t"},
		3: {topic: "$t", b: "$b2"},
	} {
		got, err := st.StateForGroup(ctx, group)
		if err != nil || len(got) != len(want) || got[topic] != want[topic] || got[b] != want[b] {
			t.Errorf("StateForGroup(%d) = %v, %v; want %v", group, got, err, want)
		}
	}
	if prev, hasPrev, delta, err := st.StateDelta(ctx, 2); err != nil || hasPrev || delta != nil {
		t.Errorf("StateDelta(2) = %d, %v, %v, %v; want no delta", prev, hasPrev, delta, err)
	}
	if prev, hasPrev, delta, err := st.StateDelta(ctx, 3); err != nil || !hasPrev || prev != 2 || len(delta) != 1 || delta[b] != "$b2" {
		t.Errorf("StateDelta(3) = %d, %v, %v, %v; want 2 and @b", prev, hasPrev, delta, err)
	}
}
