package handlers

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/filter"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/lazyload"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/store"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/streamtoken"
)

// A full-state block sends every lazy-loaded member, even one the cache
// says was sent (#20433); an incremental one leaves those out unless their
// state changed.
func TestDedupeLazyMembersFullState(t *testing.T) {
	f, err := filter.New(json.RawMessage(`{"room":{"state":{"lazy_load_members":true}}}`))
	if err != nil {
		t.Fatal(err)
	}
	d := Deps{LazyLoad: lazyload.NewMembers(0, 0)}
	b := store.StateKey{Type: memberType, StateKey: "@b:x"}
	c := store.StateKey{Type: memberType, StateKey: "@c:x"}
	block := func() map[store.StateKey]string { return map[store.StateKey]string{b: "$b", c: "$c"} }

	// pass runs one response's dedupe from since to next, and finishes it.
	pass := func(since *streamtoken.RoomKey, next int64, block map[store.StateKey]string,
		changed map[store.StateKey]bool, fullState bool) {
		ctx, h := beginLazyMembers(context.Background(), d, f, "@a:x", "D", since, streamtoken.Live(next))
		dedupeLazyMembers(ctx, f, block, changed, nil, fullState)
		h.Finish()
	}
	key := func(n int64) *streamtoken.RoomKey { k := streamtoken.Live(n); return &k }

	first := block()
	pass(nil, 10, first, nil, true)
	if len(first) != 2 {
		t.Fatalf("initial: %v", first)
	}

	full := block()
	pass(key(10), 11, full, nil, true)
	if len(full) != 2 {
		t.Errorf("full state filtered: %v", full)
	}

	inc := block()
	pass(key(11), 12, inc, map[store.StateKey]bool{c: true}, false)
	if _, ok := inc[b]; ok || inc[c] != "$c" {
		t.Errorf("incremental: want b left out, c sent as changed: %v", inc)
	}

	// The client lost the responses after 10 and retries from it: what was
	// recorded at 11 and 12 is not trusted.
	retry := block()
	pass(key(10), 13, retry, nil, false)
	if len(retry) != 2 {
		t.Errorf("retry from 10: %v", retry)
	}
}
