package store

import (
	"context"
	"maps"
	"testing"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/platform/statecache"
)

// Synapse 1.167 (#20556, schema 96): a state_groups_state row with a NULL
// event_id is a tombstone. The key is absent from the group's state, and the
// tombstone hides the rows further down the chain. Synapse still declares
// the column NOT NULL and writes no tombstones; its readers are ready for
// them, and so must ours be.
const tombstoneSchema = `
	CREATE TABLE state_groups_state (state_group BIGINT NOT NULL, room_id TEXT NOT NULL,
		type TEXT NOT NULL, state_key TEXT NOT NULL, event_id TEXT);
	CREATE TABLE state_group_edges (state_group BIGINT NOT NULL, prev_state_group BIGINT NOT NULL);
	CREATE TABLE room_memberships (event_id TEXT NOT NULL, membership TEXT);
	CREATE TABLE event_json (event_id TEXT NOT NULL, json TEXT NOT NULL);

	-- 1, in full: a topic and two members. 2 on 1: @b tombstoned. 3 on 2:
	-- @b back.
	INSERT INTO state_groups_state VALUES
		(1, '!r', 'm.room.topic', '', '$t'),
		(1, '!r', 'm.room.member', '@a:x', '$a'),
		(1, '!r', 'm.room.member', '@b:x', '$b'),
		(2, '!r', 'm.room.member', '@b:x', NULL),
		(3, '!r', 'm.room.member', '@b:x', '$b2');
	INSERT INTO state_group_edges VALUES (2, 1), (3, 2);
	INSERT INTO room_memberships VALUES ('$a', 'join'), ('$b', 'join'), ('$b2', 'join');
`

func TestStateGroupTombstones(t *testing.T) {
	st, _ := throwawayStore(t, tombstoneSchema)
	ctx := context.Background()
	topic := StateKey{Type: "m.room.topic"}
	a := StateKey{Type: "m.room.member", StateKey: "@a:x"}
	b := StateKey{Type: "m.room.member", StateKey: "@b:x"}

	for _, tc := range []struct {
		group int64
		want  map[StateKey]string
	}{
		{1, map[StateKey]string{topic: "$t", a: "$a", b: "$b"}},
		{2, map[StateKey]string{topic: "$t", a: "$a"}},
		{3, map[StateKey]string{topic: "$t", a: "$a", b: "$b2"}},
	} {
		full, err := st.FullStateForGroup(ctx, tc.group)
		if err != nil || !maps.Equal(full, tc.want) {
			t.Errorf("FullStateForGroup(%d) = %v, %v; want %v", tc.group, full, err, tc.want)
		}
		lazy, err := st.LazyStateForGroup(ctx, tc.group, []string{"@a:x", "@b:x"})
		if err != nil || !maps.Equal(lazy, tc.want) {
			t.Errorf("LazyStateForGroup(%d) = %v, %v; want %v", tc.group, lazy, err, tc.want)
		}
		filtered, err := st.FilteredStateForGroup(ctx, tc.group, []StateKey{a, b})
		if err != nil || len(filtered) != len(tc.want)-1 || (tc.want[b] != "") != (filtered[b].EventID != "") ||
			filtered[b].EventID != tc.want[b] {
			t.Errorf("FilteredStateForGroup(%d) = %v, %v; want %v", tc.group, filtered, err, tc.want)
		}
		wild, err := st.StateForGroupWithWildcards(ctx, tc.group, []StateKey{topic}, []string{"m.room.member"})
		if err != nil || len(wild) != len(tc.want) || wild[b].EventID != tc.want[b] {
			t.Errorf("StateForGroupWithWildcards(%d) = %v, %v; want %v", tc.group, wild, err, tc.want)
		}
		viaCache, err := stateLoader{st}.Full(ctx, tc.group)
		if err != nil || len(viaCache) != len(tc.want) || viaCache[statecache.Key{Type: b.Type, StateKey: b.StateKey}] != tc.want[b] {
			t.Errorf("stateLoader.Full(%d) = %v, %v; want %v", tc.group, viaCache, err, tc.want)
		}
	}

	// get_state_group_delta: no delta for a group whose delta holds a
	// tombstone; 3's own delta has none.
	if prev, hasPrev, delta, err := (stateLoader{st}).Delta(ctx, 2); err != nil || hasPrev || delta != nil {
		t.Errorf("Delta(2) = %d, %v, %v, %v; want no delta", prev, hasPrev, delta, err)
	}
	if prev, hasPrev, delta, err := (stateLoader{st}).Delta(ctx, 3); err != nil || !hasPrev || prev != 2 ||
		delta[statecache.Key{Type: b.Type, StateKey: b.StateKey}] != "$b2" {
		t.Errorf("Delta(3) = %d, %v, %v, %v; want 2 and @b", prev, hasPrev, delta, err)
	}
}
