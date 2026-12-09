package slidingsync

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/slidingstore"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/store"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/streamtoken"
)

const stickyTestSchema = `
CREATE TABLE event_json (event_id text NOT NULL, room_id text NOT NULL, internal_metadata text NOT NULL,
	json text NOT NULL, format_version integer);
CREATE TABLE sticky_events (stream_id integer NOT NULL PRIMARY KEY, instance_name text NOT NULL,
	event_id text NOT NULL, room_id text NOT NULL, event_stream_ordering integer NOT NULL UNIQUE,
	sender text NOT NULL, expires_at bigint NOT NULL);
CREATE SEQUENCE sticky_events_sequence;`

// stickyStore is a throwaway database with sticky rows: !a at 1, 2, 3; !b
// at 4; !c at 5 (expired, still awaiting cleanup); !d at 6.
func stickyStore(t *testing.T) *store.Store {
	t.Helper()
	admin := os.Getenv("GOSYNC_TEST_ADMIN_DSN")
	if admin == "" {
		t.Skip("GOSYNC_TEST_ADMIN_DSN not set")
	}
	if strings.Contains(admin, "/var/sockets") {
		t.Fatal("GOSYNC_TEST_ADMIN_DSN must be a throwaway database, not the live one")
	}
	ctx := context.Background()
	ac, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("sticky_test_%d", time.Now().UnixNano())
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
	if _, err := conn.Exec(ctx, stickyTestSchema); err != nil {
		t.Fatal(err)
	}
	for _, r := range []struct {
		pos     int
		room    string
		expires int64
	}{{1, "!a", 1e13}, {2, "!a", 1e13}, {3, "!a", 1e13}, {4, "!b", 1e13}, {5, "!c", 1}, {6, "!d", 1e13}} {
		id := fmt.Sprintf("$%d", r.pos)
		if _, err := conn.Exec(ctx, `INSERT INTO event_json VALUES ($1, $2, '{}', '{}', 3)`, id, r.room); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO sticky_events VALUES ($1, 'p', $2, $3, $1, '@u:x', $4)`,
			r.pos, id, r.room, r.expires); err != nil {
			t.Fatal(err)
		}
	}
	st, err := store.Open(ctx, store.Config{DSN: dsn})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	return st
}

func stickyInputs(from *int64, rooms []string, prev map[string]slidingstore.HaveSent) extensionInputs {
	in := extensionInputs{
		UserID: "@u:x",
		Now:    streamtoken.Token{StickyEvents: 6},
		NowMS:  1000,
		Lists:  map[string]ListResult{"l": {Ops: []ListOp{{Op: "SYNC", RoomIDs: rooms}}}},
		Previous: &slidingstore.PerConnectionState{
			StickyEvents: slidingstore.NewRoomStatusMap(prev),
		},
		New: &slidingstore.PerConnectionState{
			StickyEvents: slidingstore.NewRoomStatusMap(prev),
		},
	}
	if from != nil {
		in.From = &streamtoken.Token{StickyEvents: *from}
	}
	return in
}

func pos(n int64) *int64 { return &n }

func sticky(limit int) *StickyEventsExtension {
	return &StickyEventsExtension{
		ExtensionScope: ExtensionScope{Enabled: true, Lists: []string{Wildcard}, Rooms: []string{Wildcard}},
		Limit:          limit,
	}
}

func statuses(in extensionInputs) string {
	var parts []string
	for _, id := range sortedKeys(boolSet2(in.New.StickyEvents.All())) {
		hs := in.New.StickyEvents.HaveSentRoom(id)
		parts = append(parts, id+"="+string(hs.Status)+hs.LastToken)
	}
	return strings.Join(parts, " ")
}

func boolSet2(m map[string]slidingstore.HaveSent) map[string]bool {
	out := map[string]bool{}
	for k := range m {
		out[k] = true
	}
	return out
}

// read is readStickyRoom for one room: the IDs and the progress, as
// "ids | live" or "ids | previously<token>".
func read(t *testing.T, d Deps, roomID string, initial bool, from *int64,
	prev map[string]slidingstore.HaveSent, limit int) string {
	t.Helper()
	req := RoomDataRequest{
		UserID: "@u:x", RoomID: roomID, NowMS: 1000,
		To:          streamtoken.Token{StickyEvents: 6},
		Previous:    &slidingstore.PerConnectionState{StickyEvents: slidingstore.NewRoomStatusMap(prev)},
		StickyLimit: limit,
	}
	if from != nil {
		req.From = &streamtoken.Token{StickyEvents: *from}
	}
	got, room, err := d.readStickyRoom(context.Background(), req, initial)
	if err != nil {
		t.Fatal(err)
	}
	progress := "live"
	if room.Partial {
		progress = "previously" + room.ReadTo
	}
	return strings.Join(got, ",") + " | " + progress
}

// _get_sticky_events_for_room's selection (Synapse 1.167, #20376): the
// limit applies per room, and a room that hits it resumes from where the
// read stopped.
func TestStickySelection(t *testing.T) {
	d := Deps{Store: stickyStore(t), MSC4354Enabled: true}
	live := map[string]slidingstore.HaveSent{"!a": slidingstore.Live(), "!b": slidingstore.Live(),
		"!c": slidingstore.Live(), "!d": slidingstore.Live()}

	for name, tc := range map[string]struct {
		room    string
		initial bool
		from    *int64
		prev    map[string]slidingstore.HaveSent
		limit   int
		want    string
	}{
		"initial: every unexpired event":       {"!a", true, nil, nil, 100, "$1,$2,$3 | live"},
		"expired rows are not read":            {"!c", true, nil, nil, 100, " | live"},
		"the limit is per room":                {"!a", true, nil, nil, 2, "$1,$2 | previously2"},
		"another room has its own limit":       {"!b", true, nil, nil, 2, "$4 | live"},
		"capped at 100":                        {"!a", true, nil, nil, 1000, "$1,$2,$3 | live"},
		"live reads from the request's pos":    {"!a", false, pos(2), live, 100, "$3 | live"},
		"a room sent from scratch starts over": {"!a", true, pos(3), live, 100, "$1,$2,$3 | live"},
		"never sent starts over":               {"!a", false, pos(3), nil, 100, "$1,$2,$3 | live"},
		"previously resumes from its position": {"!a", false, pos(3),
			map[string]slidingstore.HaveSent{"!a": slidingstore.Previously("2")}, 100, "$3 | live"},
		"previously, limited again": {"!a", false, pos(6),
			map[string]slidingstore.HaveSent{"!a": slidingstore.Previously("1")}, 1, "$2 | previously2"},
	} {
		if got := read(t, d, tc.room, tc.initial, tc.from, tc.prev, tc.limit); got != tc.want {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
	}
}

// _record_sticky_events_in_out_of_scope_rooms: a live room the request did
// not fetch sticky events for that gained sticky rows (expired ones too)
// goes previously at the pos, so it is caught up when it comes back; also
// with the extension off. The rooms fetched (RoomResult.Sticky set) are
// the in-scope ones.
func TestStickyOutOfScope(t *testing.T) {
	d := Deps{Store: stickyStore(t), MSC4354Enabled: true}
	ctx := context.Background()
	live := map[string]slidingstore.HaveSent{"!a": slidingstore.Live(), "!b": slidingstore.Live(),
		"!c": slidingstore.Live(), "!d": slidingstore.Previously("1")}

	in := stickyInputs(pos(3), []string{"!a"}, live)
	in.Rooms = map[string]*RoomResult{"!a": {Sticky: &StickyRoom{}}}
	if v, err := stickyEventsExtension(ctx, d, in, sticky(100)); err != nil || v != nil {
		t.Fatal(v, err)
	}
	// !a in scope; !b and !c had rows in (3, 6]; !d keeps its own position.
	if st := statuses(in); st != "!a=live !b=previously3 !c=previously3 !d=previously1" {
		t.Errorf("in scope !a: %s", st)
	}

	off := stickyInputs(pos(3), []string{"!a", "!b"}, live)
	v, err := stickyEventsExtension(ctx, d, off, nil)
	if err != nil || v != nil {
		t.Fatal(v, err)
	}
	if st := statuses(off); st != "!a=live !b=previously3 !c=previously3 !d=previously1" {
		t.Errorf("off: %s", st)
	}

	// Back in scope, !b is read from 3.
	if got := read(t, d, "!b", false, pos(6), off.New.StickyEvents.All(), 100); got != "$4 | live" {
		t.Errorf("back in scope: %s", got)
	}

	if _, err := stickyEventsExtension(ctx, d, stickyInputs(nil, nil, nil), nil); err != nil {
		t.Errorf("initial with the extension off: %v", err)
	}
}
