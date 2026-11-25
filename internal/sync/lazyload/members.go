package lazyload

import (
	"container/list"
	"sync"
	"time"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/streamtoken"
)

// DefaultMaxMembers is LAZY_LOADED_MEMBERS_CACHE_MAX_SIZE: 100 members per
// device, not scaled by caches.global_factor, since Synapse's #20289
// (v1.164) replaced the LruCache with an OrderedDict.
const DefaultMaxMembers = 100

// MemberCache holds one SentMembers per device.
type MemberCache = Sessions[SentMembers]

// NewMembers builds a member cache. A non-positive size or TTL takes the
// default.
func NewMembers(maxPerDevice int, ttl time.Duration) *MemberCache {
	if maxPerDevice <= 0 {
		maxPerDevice = DefaultMaxMembers
	}
	// reset_expiry_on_get (v1.166.0, #20435): a device's cache goes once
	// it has been unused for the TTL, not the TTL after it was made.
	s := newSessions(ttl, func() *SentMembers {
		return &SentMembers{max: maxPerDevice, byUser: map[string]*list.Element{}, order: list.New()}
	})
	s.touch = true
	return s
}

// SentMembers is Synapse's LazyLoadedMembersCache (handlers/sync.py,
// v1.166.0): the membership events a lazy-loading client has been sent,
// each with the `next_batch` room position of the response that carried
// it. Least recently used first; a lookup that matches counts as a use.
//
// A client's syncs form a tree, each request pointing at its parent by
// `since`. A member may be left out only if an ancestor response carried
// it, and with concurrent requests (a retry, a reload from an older
// token, two tabs) the cache cannot tell which response the client kept.
// So, Synapse's three rules (#20435):
//  1. a response trusts only entries recorded at or before its `since`;
//  2. once built, it forgets the entries recorded after its `since`;
//  3. it records what it sent only if its `next_batch` is after `newest`,
//     the furthest any request's `since` or response's `next_batch` has
//     reached for this device.
//
// Each response is built through Begin, which returns its handle; Finish,
// called only when the response was built, applies rules 2 and 3.
type SentMembers struct {
	mu     sync.Mutex
	max    int
	byUser map[string]*list.Element
	order  *list.List // of *sent, least recently used at the front
	// newest is _newest: every entry is at or before it; only ever raised.
	newest *streamtoken.RoomKey
}

type sent struct {
	userID, eventID string
	at              streamtoken.RoomKey
}

// Response is LazyLoadedMembersHandle: one response's view of the cache.
// Safe for the concurrent room builders of one response.
type Response struct {
	cache *SentMembers
	// since is the request's room position, nil for an initial sync.
	since     *streamtoken.RoomKey
	nextBatch streamtoken.RoomKey

	mu     sync.Mutex
	staged map[string]string // user -> event, in order
	order  []string
}

// Begin is building_response's start, for a response from since (nil for
// an initial sync) whose next_batch room position is nextBatch.
func (m *SentMembers) Begin(since *streamtoken.RoomKey, nextBatch streamtoken.RoomKey) *Response {
	if m == nil {
		return nil
	}
	if since != nil {
		m.mu.Lock()
		m.raiseNewest(*since)
		m.mu.Unlock()
	}
	return &Response{cache: m, since: since, nextBatch: nextBatch, staged: map[string]string{}}
}

// WasSent is the handle's was_sent: whether the client has received eventID
// as userID's membership in a response that ended at or before since. A
// match counts as a use.
func (r *Response) WasSent(userID, eventID string) bool {
	if r == nil || r.since == nil {
		return false
	}
	m := r.cache
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.byUser[userID]
	if !ok {
		return false
	}
	s := e.Value.(*sent)
	if s.eventID != eventID || !s.at.IsBeforeOrEq(*r.since) {
		return false
	}
	m.order.MoveToBack(e)
	return true
}

// MarkSent stages that eventID is being sent as userID's membership.
func (r *Response) MarkSent(userID, eventID string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.staged[userID]; !ok {
		r.order = append(r.order, userID)
	}
	r.staged[userID] = eventID
}

// Finish is building_response's end, once the response has been built: the
// entries after since are forgotten (rule 2), and what it staged is recorded
// at next_batch if that is after newest (rule 3).
func (r *Response) Finish() {
	if r == nil {
		return
	}
	m := r.cache
	m.mu.Lock()
	defer m.mu.Unlock()
	m.forgetAfter(r.since)
	if m.newest != nil && r.nextBatch.IsBeforeOrEq(*m.newest) {
		// Another request or response reached this position without
		// having seen this response.
		return
	}
	nb := r.nextBatch
	m.newest = &nb
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, u := range r.order {
		m.record(u, r.staged[u], r.nextBatch)
	}
}

func (m *SentMembers) raiseNewest(at streamtoken.RoomKey) {
	if m.newest == nil || m.newest.IsBeforeOrEq(at) {
		m.newest = &at
	}
}

// forgetAfter is _forget_after: the entries recorded after since go, all of
// them for an initial sync. newest is left alone.
func (m *SentMembers) forgetAfter(since *streamtoken.RoomKey) {
	if since == nil {
		m.byUser = map[string]*list.Element{}
		m.order.Init()
		return
	}
	if m.newest == nil || m.newest.IsBeforeOrEq(*since) {
		return
	}
	for e := m.order.Front(); e != nil; {
		next := e.Next()
		if s := e.Value.(*sent); !s.at.IsBeforeOrEq(*since) {
			m.order.Remove(e)
			delete(m.byUser, s.userID)
		}
		e = next
	}
}

// record is record: eventID is userID's membership the client received in
// the response ending at at.
func (m *SentMembers) record(userID, eventID string, at streamtoken.RoomKey) {
	if e, ok := m.byUser[userID]; ok {
		*e.Value.(*sent) = sent{userID: userID, eventID: eventID, at: at}
		m.order.MoveToBack(e)
	} else {
		m.byUser[userID] = m.order.PushBack(&sent{userID: userID, eventID: eventID, at: at})
	}
	for m.order.Len() > m.max {
		e := m.order.Front()
		m.order.Remove(e)
		delete(m.byUser, e.Value.(*sent).userID)
	}
	m.raiseNewest(at)
}
