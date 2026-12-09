package store

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Synapse 1.167 (#20556): a state_groups_state row with a NULL event_id is a
// tombstone. On a fresh database in a throwaway PostgreSQL, since Synapse's
// schema still says NOT NULL:
//
//	GOPRO_TEST_ADMIN_DSN="host=127.0.0.1 port=55432 user=synapse password=test dbname=synapse"
func TestStateGroupTombstones(t *testing.T) {
	admin := os.Getenv("GOPRO_TEST_ADMIN_DSN")
	if admin == "" {
		t.Skip("GOPRO_TEST_ADMIN_DSN not set (a throwaway PostgreSQL)")
	}
	if strings.Contains(admin, "/var/sockets") {
		t.Fatal("GOPRO_TEST_ADMIN_DSN must be a throwaway database, not the live one")
	}
	ctx := context.Background()
	ac, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("gopro_tombstone_%d", time.Now().UnixNano())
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
			(1, '!r', 'm.room.history_visibility', '', '$h'),
			(1, '!r', 'm.room.member', '@b:x', '$b'),
			(2, '!r', 'm.room.member', '@b:x', NULL),
			(3, '!r', 'm.room.member', '@b:x', '$b2');
		INSERT INTO state_group_edges VALUES (2, 1), (3, 2);`); err != nil {
		t.Fatal(err)
	}
	s, err := Open(ctx, Config{DSN: dsn, MaxConns: 2, ConnectTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	b := StateKey{Type: "m.room.member", StateKey: "@b:x"}
	for group, want := range map[int64]string{1: "$b", 2: "", 3: "$b2"} {
		wantLen := 1 // m.room.history_visibility
		if want != "" {
			wantLen++
		}
		full, err := s.GetStateForGroup(ctx, group)
		if _, ok := full[b]; err != nil || len(full) != wantLen || ok != (want != "") || full[b] != want {
			t.Errorf("GetStateForGroup(%d) = %v, %v; want @b %q", group, full, err, want)
		}
		filtered, err := s.GetFilteredStateForGroup(ctx, group, []string{"m.room.member"})
		if err != nil || filtered[b] != want || len(filtered) != wantLen-1 {
			t.Errorf("GetFilteredStateForGroup(%d) = %v, %v; want @b %q", group, filtered, err, want)
		}
		members, err := s.GetServerMembershipStateForGroup(ctx, group, "x")
		if _, ok := members[b]; err != nil || ok != (want != "") || members[b] != want {
			t.Errorf("GetServerMembershipStateForGroup(%d) = %v, %v; want @b %q", group, members, err, want)
		}
	}
}
