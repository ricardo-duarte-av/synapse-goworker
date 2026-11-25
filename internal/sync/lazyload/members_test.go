package lazyload

import (
	"testing"
	"time"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/streamtoken"
)

func at(s int64) streamtoken.RoomKey { return streamtoken.Live(s) }

func ptr(s int64) *streamtoken.RoomKey { k := at(s); return &k }

func device() *SentMembers { return NewMembers(0, 0).For(Key{UserID: "@a:x", DeviceID: "D"}) }

// pass builds one response from since to next that sends the given
// memberships (user -> event), and finishes it.
func pass(m *SentMembers, since *streamtoken.RoomKey, next int64, sends map[string]string) {
	r := m.Begin(since, at(next))
	for u, e := range sends {
		r.MarkSent(u, e)
	}
	r.Finish()
}

func TestWasSentMatchesTheEventID(t *testing.T) {
	m := device()
	pass(m, nil, 10, map[string]string{"@b:x": "$e1"})
	r := m.Begin(ptr(10), at(11))
	if !r.WasSent("@b:x", "$e1") || r.WasSent("@b:x", "$e2") || r.WasSent("@c:x", "$e1") {
		t.Error("WasSent")
	}
	if m.Begin(nil, at(11)).WasSent("@b:x", "$e1") {
		t.Error("an initial sync trusted an entry")
	}
}

// Sequential syncs: what one response sent is trusted by the next.
func TestSteadyState(t *testing.T) {
	m := device()
	pass(m, nil, 10, map[string]string{"@b:x": "$b"})
	pass(m, ptr(10), 20, map[string]string{"@c:x": "$c"})
	r := m.Begin(ptr(20), at(30))
	if !r.WasSent("@b:x", "$b") || !r.WasSent("@c:x", "$c") {
		t.Error("want b and c trusted")
	}
}

// A reload from an older token (Element Web persists one every few
// minutes) keeps what was sent up to it, and forgets the rest once built.
func TestOlderSinceKeepsWhatCameBefore(t *testing.T) {
	m := device()
	pass(m, nil, 10, map[string]string{"@b:x": "$b"})
	pass(m, ptr(10), 20, map[string]string{"@c:x": "$c"})
	pass(m, ptr(20), 30, map[string]string{"@d:x": "$d"})

	r := m.Begin(ptr(20), at(35))
	// Rule 1, before anything is forgotten.
	if !r.WasSent("@b:x", "$b") || !r.WasSent("@c:x", "$c") || r.WasSent("@d:x", "$d") {
		t.Error("from 20: want b and c trusted, d not")
	}
	r.Finish()
	// 35 is after newest (30): recorded, and d was forgotten (rule 2).
	if r := m.Begin(ptr(35), at(40)); !r.WasSent("@c:x", "$c") || r.WasSent("@d:x", "$d") {
		t.Error("after the reload: want c kept, d forgotten")
	}
}

// Two requests from the same since built at once: neither may trust the
// other's members, and since neither is known to be the one the client
// kept, nothing they sent is recorded.
func TestConcurrentResponsesRecordNothing(t *testing.T) {
	m := device()
	pass(m, nil, 10, map[string]string{"@b:x": "$b"})
	a := m.Begin(ptr(10), at(20))
	b := m.Begin(ptr(10), at(20))
	a.MarkSent("@c:x", "$c")
	b.MarkSent("@d:x", "$d")
	a.Finish()
	if b.WasSent("@c:x", "$c") {
		t.Error("b trusted a's member (rule 1)")
	}
	b.Finish()
	r := m.Begin(ptr(20), at(30))
	if r.WasSent("@c:x", "$c") || r.WasSent("@d:x", "$d") {
		t.Error("a member of a concurrent response survived")
	}
	if !r.WasSent("@b:x", "$b") {
		t.Error("the common ancestor's member was forgotten")
	}
}

// Responses that finish out of order: the earlier-ending one, finishing
// last, forgets the other's members and records nothing (rule 3).
func TestOutOfOrderFinish(t *testing.T) {
	m := device()
	pass(m, nil, 10, nil)
	early := m.Begin(ptr(10), at(20))
	late := m.Begin(ptr(10), at(25))
	early.MarkSent("@c:x", "$c")
	late.MarkSent("@d:x", "$d")
	late.Finish()
	early.Finish()
	r := m.Begin(ptr(25), at(30))
	if r.WasSent("@c:x", "$c") || r.WasSent("@d:x", "$d") {
		t.Error("want nothing recorded")
	}
	r.MarkSent("@e:x", "$e")
	r.Finish()
	// One branch has moved past the others: recording resumes.
	if !m.Begin(ptr(30), at(40)).WasSent("@e:x", "$e") {
		t.Error("recording did not resume")
	}
}

// A pass that failed (or was cancelled) is never finished: it forgets and
// records nothing, and the client syncs from since again.
func TestUnfinishedPassChangesNothing(t *testing.T) {
	m := device()
	pass(m, nil, 10, map[string]string{"@b:x": "$b"})
	r := m.Begin(ptr(10), at(20))
	r.MarkSent("@c:x", "$c")
	if r := m.Begin(ptr(10), at(20)); !r.WasSent("@b:x", "$b") || r.WasSent("@c:x", "$c") {
		t.Error("an unfinished pass changed the cache")
	}
}

// An initial sync forgets everything once built.
func TestInitialSyncForgetsEverything(t *testing.T) {
	m := device()
	pass(m, nil, 10, map[string]string{"@b:x": "$b"})
	pass(m, nil, 20, map[string]string{"@c:x": "$c"})
	r := m.Begin(ptr(20), at(30))
	if r.WasSent("@b:x", "$b") || !r.WasSent("@c:x", "$c") {
		t.Error("want only the second initial sync's member")
	}
}

// LAZY_LOADED_MEMBERS_CACHE_MAX_SIZE, least recently used first; a match
// counts as a use.
func TestSentMembersBound(t *testing.T) {
	m := NewMembers(2, 0).For(Key{UserID: "@a:x"})
	pass(m, nil, 1, map[string]string{"@b:x": "$b"})
	pass(m, ptr(1), 2, map[string]string{"@c:x": "$c"})
	m.Begin(ptr(2), at(3)).WasSent("@b:x", "$b")
	pass(m, ptr(2), 3, map[string]string{"@d:x": "$d"})
	r := m.Begin(ptr(3), at(4))
	if !r.WasSent("@b:x", "$b") || r.WasSent("@c:x", "$c") || !r.WasSent("@d:x", "$d") {
		t.Error("want c evicted")
	}
	if DefaultMaxMembers != 100 {
		t.Error("LAZY_LOADED_MEMBERS_CACHE_MAX_SIZE is 100")
	}
}

// reset_expiry_on_get (v1.166.0): a device's members are dropped once
// unused for the TTL, however old the cache is.
func TestMemberCacheExpiresAfterLastUse(t *testing.T) {
	c := NewMembers(0, time.Minute)
	now := time.Now()
	c.now = func() time.Time { return now }
	k := Key{UserID: "@a:x", DeviceID: "D"}
	pass(c.For(k), nil, 10, map[string]string{"@b:x": "$b"})
	for i := 0; i < 3; i++ {
		now = now.Add(50 * time.Second)
		if !c.For(k).Begin(ptr(10), at(11)).WasSent("@b:x", "$b") {
			t.Fatalf("dropped while in use, after %d uses", i)
		}
	}
	now = now.Add(61 * time.Second)
	if c.For(k).Begin(ptr(10), at(11)).WasSent("@b:x", "$b") {
		t.Error("kept after a minute unused")
	}
}
