package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"

	"github.com/ricardo-duarte-av/synapse-goworker/internal/platform/clientauth"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/clientevent"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/eventfilter"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/filter"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/matrixerr"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/metrics"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/pushrules"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/server"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/store"
	"github.com/ricardo-duarte-av/synapse-goworker/internal/sync/streamtoken"
)

// Sync serves /sync.
//
// The client's filter decides most of what follows -- the timeline limit, which
// rooms and event types appear, and whether member events are lazy-loaded -- so
// it is resolved once here and threaded through both the initial and the
// incremental path.
func Sync(d Deps) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ann := server.Annotate(r.Context())
		if ann != nil {
			ann.Endpoint = "sync"
		}

		verdict, ok := authenticate(w, r, d, ann)
		if !ok {
			return
		}

		var (
			body   []byte
			status int
		)
		// Synapse parses its query parameters before it does any work, in
		// this order, and 400s on the first bad one: set_presence, then the
		// booleans full_state and use_state_after. Only then is the filter
		// resolved and the poll begun.
		setPresence, presErr := parseSetPresence(r)
		if presErr != nil {
			refuse(w, ann, http.StatusBadRequest, *presErr)
			return
		}
		fullState, boolErr := parseBoolean(r, "full_state")
		if boolErr != nil {
			refuse(w, ann, http.StatusBadRequest, *boolErr)
			return
		}
		useStateAfter, unstableName, boolErr := parseUseStateAfter(r)
		if boolErr != nil {
			refuse(w, ann, http.StatusBadRequest, *boolErr)
			return
		}
		if unstableName {
			r = r.WithContext(context.WithValue(r.Context(), unstableStateAfterKey{}, true))
		}

		f, mxErr := resolveFilter(r.Context(), d, verdict.UserID, filterQueryParam(r))
		if mxErr != nil {
			refuse(w, ann, http.StatusBadRequest, *mxErr)
			return
		}
		// Around the sync, where Synapse wraps the wait in
		// presence_handler.user_syncing(): the writer in this process, or
		// the relay to it.
		if hook := d.PresenceWriter.get(); hook != nil {
			defer hook(r.Context(), verdict, setPresence, true)()
		} else {
			relayPresence(r.Context(), d, verdict, setPresence)
		}

		if since := r.URL.Query().Get("since"); since != "" {
			if ann != nil {
				ann.Since = since
			}
			// Synapse deletes acknowledged to-device messages once per request,
			// before it starts waiting -- not once per pass round the long-poll
			// loop, and not per room. Doing it here keeps that shape.
			if tok, err := streamtoken.Parse(since); err == nil {
				deleteAcknowledgedToDevice(r.Context(), d, verdict, tok)
			}
			body, status, mxErr = longPoll(r, d, verdict, since, useStateAfter, fullState, f, ann)
		} else {
			body, status, mxErr = initialSyncV2(r, d, verdict, useStateAfter, f)
		}
		if mxErr != nil {
			refuse(w, ann, status, *mxErr)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
}

func initialSyncV2(r *http.Request, d Deps, verdict clientauth.Verdict, useStateAfter bool,
	f *filter.Collection) (_ []byte, _ int, failed *matrixerr.Error) {
	ctx := store.WithRequestCache(r.Context())
	ann := server.Annotate(ctx)

	now, mxErr := nowToken(r, d)
	if mxErr != nil {
		return nil, http.StatusBadRequest, mxErr
	}
	// An initial sync forgets every member once built (building_response).
	ctx, lazy := beginLazyMembers(ctx, d, f, verdict.UserID, verdict.DeviceID, nil, now.Room)
	defer func() {
		if failed == nil {
			lazy.Finish()
		}
	}()

	// The guarded caches may only answer for a token that replication has
	// caught up to. Set once per pass, from the token this response will
	// actually report; without it every guarded cache falls through to the
	// database, which is the correct default for anything with no token.
	ctx = store.WithHorizon(ctx, store.Horizon{
		Events:      now.Room.MaxStreamPos(),
		AccountData: now.AccountData,
	})
	timeNow, mxErr := nowMillis(r, d)
	if mxErr != nil {
		return nil, http.StatusBadRequest, mxErr
	}
	// Before next_batch is recorded anywhere: a truncated to-device backlog
	// winds the token back, and the annotation must show what the client will
	// actually be handed.
	toDevice, err := toDeviceEvents(ctx, d, verdict, 0, &now)
	if err != nil {
		return nil, http.StatusInternalServerError, internalError(d, "to-device", err)
	}
	if ann != nil {
		ann.NextBatch = now.String()
	}

	// Every membership, as Synapse's _get_room_changes_for_initial_sync asks
	// for (`membership_list=Membership.LIST`). A full sync is the only chance
	// the client has to learn about a room it is no longer in: there is no
	// earlier token to have carried the news.
	rooms, err := d.Store.RoomsForUser(ctx, verdict.UserID,
		[]string{"invite", "join", "knock", "leave", "ban"})
	if err != nil {
		return nil, http.StatusInternalServerError, internalError(d, "rooms for user", err)
	}
	// Forgetting a room is how a client says it never wants to see one again,
	// and it is the leave section that makes that necessary: without this, an
	// account with a history of left rooms is handed all of them, with their
	// full state, on every initial sync. Synapse filters them inside the same
	// query, but only when the membership list reaches past join and invite --
	// which is why this arrived with that list and not before it.
	forgotten, err := d.Store.ForgottenRooms(ctx, verdict.UserID)
	if err != nil {
		return nil, http.StatusInternalServerError, internalError(d, "forgotten rooms", err)
	}
	if len(forgotten) > 0 {
		kept := rooms[:0]
		for _, room := range rooms {
			if !forgotten[room.RoomID] {
				kept = append(kept, room)
			}
		}
		rooms = kept
	}

	requester := clientevent.Requester{
		UserID:   verdict.UserID,
		DeviceID: verdict.DeviceID,
		IsGuest:  verdict.IsGuest,
	}
	requester.TokenID = verdict.TokenID
	// /sync strips room_id: the room is already the key in the response.
	cfg := clientevent.Config{
		Format:         eventFormat(f, clientevent.FormatV2NoRoomID),
		Requester:      requester,
		MSC4354Enabled: d.MSC4354Enabled,
		EventFields:    f.EventFields,
	}
	// A server admin who asked to see soft-failed events is told which they
	// are, matching Synapse's include_admin_metadata. The visibility filter
	// lets them through; without this they arrive indistinguishable from
	// ordinary events.
	if wants, err := d.Store.AdminWantsSoftFailedEvents(ctx, verdict.UserID); err == nil {
		cfg.IncludeAdminMetadata = wants
	}
	// The invite section carries stripped room state, which every other
	// section must not.
	strippedCfg := cfg
	strippedCfg.IncludeStrippedRoomState = true

	// A filter that can match no room account data at all is answered without
	// the query, as Synapse does: there is nothing for the query to return.
	accountDataByRoom := map[string][]store.AccountDataEntry{}
	if !f.BlocksAllRooms() && !f.BlocksAllRoomAccountData() {
		accountDataByRoom, err = d.Store.AllRoomAccountData(ctx, verdict.UserID, d.MSC3391Enabled)
		if err != nil {
			return nil, http.StatusInternalServerError, internalError(d, "room account data", err)
		}
	}

	// Invites from ignored users are dropped, as Synapse's
	// _get_room_changes_for_initial_sync does. Being shown the invitations of
	// somebody you have ignored is the one case where ignoring plainly does
	// not work -- and on a real account it is not rare: four invites from 2025
	// reappeared the first time a 500-room account synced here.
	ignored, err := d.Store.IgnoredUsers(ctx, verdict.UserID)
	if err != nil {
		return nil, http.StatusInternalServerError, internalError(d, "ignored users", err)
	}
	// And those its invite config IGNOREs (MSC4155).
	rules := inviteRules(ctx, d, verdict.UserID)

	joinedIDs := make([]string, 0, len(rooms))
	joinedSet := map[string]bool{}
	for _, room := range rooms {
		if room.Membership == "join" {
			joinedIDs = append(joinedIDs, room.RoomID)
			joinedSet[room.RoomID] = true
		}
	}
	// Server announcement rooms shown to this user as joined. An initial
	// sync has no membership changes to weigh: every one they are not in.
	announce, err := announcementRooms(ctx, d, verdict.UserID)
	if err != nil {
		return nil, http.StatusInternalServerError, internalError(d, "announcement rooms", err)
	}
	synthetic := syntheticJoinRooms(d, announce, f, joinedSet, nil)
	// Before any room entry is built, because it moves the now token and every
	// prev_batch in the response carries that token. An initial sync asks from
	// position 0: the client has seen nothing, so every unexpired sticky event
	// is news.
	sticky, err := stickyByRoom(ctx, d, joinedIDs, 0, &now, timeNow)
	if err != nil {
		return nil, http.StatusInternalServerError, internalError(d, "sticky events", err)
	}

	// From position 0, which is what Synapse's typing source is given when
	// there is no `since`.
	typingRooms := map[string]bool{}
	if d.Replication != nil {
		for _, id := range d.Replication.TypingChangedSince(0) {
			typingRooms[id] = true
		}
	}
	if ann != nil {
		ann.NextBatch = now.String()
	}

	joinedRooms := map[string]any{}
	invitedRooms := map[string]any{}
	knockedRooms := map[string]any{}
	archivedRooms := map[string]any{}

	// Invites and knocks first, and sequentially: there are few of them and
	// each is one event, so there is nothing to parallelise.
	var toBuild, toArchive []store.RoomForUser
	var inviteSenders []string
	for _, room := range rooms {
		// A filter naming no rooms drops the whole section, which is cheaper
		// than building it and discarding every entry.
		if f.BlocksAllRooms() {
			break
		}
		switch room.Membership {
		case "invite":
			if ignored[room.Sender] {
				continue
			}
			if skip, err := rules.Ignores(room.Sender); err != nil {
				return nil, http.StatusInternalServerError, internalError(d, "invite config", err)
			} else if skip {
				continue
			}
			invite, err := d.Store.InviteEvent(ctx, room.EventID, room.RoomID, room.RoomVersion)
			if err != nil {
				return nil, http.StatusInternalServerError, internalError(d, "invite event", err)
			}
			body, err := clientevent.Serialize(invite.Stored, timeNow, strippedCfg)
			if err != nil {
				return nil, http.StatusInternalServerError, internalError(d, "serialise invite", err)
			}
			events, err := strippedStateEvents(body, "invite_room_state")
			if err != nil {
				return nil, http.StatusInternalServerError, internalError(d, "serialise invite", err)
			}
			invitedRooms[room.RoomID] = map[string]any{
				"invite_state": map[string]any{"events": events},
			}
			inviteSenders = append(inviteSenders, room.Sender)
		case "knock":
			knock, err := d.Store.InviteEvent(ctx, room.EventID, room.RoomID, room.RoomVersion)
			if err != nil {
				return nil, http.StatusInternalServerError, internalError(d, "knock event", err)
			}
			body, err := clientevent.Serialize(knock.Stored, timeNow, strippedCfg)
			if err != nil {
				return nil, http.StatusInternalServerError, internalError(d, "serialise knock", err)
			}
			// As on the incremental path: the stripped state a knock carries
			// lives in the event's unsigned block, and the response lifts it
			// out into knock_state.
			events, err := strippedStateEvents(body, "knock_room_state")
			if err != nil {
				return nil, http.StatusInternalServerError, internalError(d, "serialise knock", err)
			}
			knockedRooms[room.RoomID] = map[string]any{
				"knock_state": map[string]any{"events": events},
			}
			inviteSenders = append(inviteSenders, room.Sender)
		case "leave", "ban":
			// A former member of an announcement room gets the synthetic
			// join instead.
			if synthetic[room.RoomID] {
				continue
			}
			if !enumeratesArchived(room.Membership, room.Sender, verdict.UserID, f.IncludeLeave) {
				continue
			}
			toArchive = append(toArchive, room)
		default:
			toBuild = append(toBuild, room)
		}
	}

	// Receipts for every room in one query rather than one per room.
	//
	// The per-room form cost 654 round trips on a large account's initial
	// sync, for a query whose batched shape was already sitting in
	// initialsync.go. Bounded by the same now token either way, so a room sees
	// exactly the receipts it saw before.
	var receiptsByRoom map[string][]store.ReceiptRow
	if !f.BlocksAllRoomEphemeral() {
		ids := make([]string, 0, len(toBuild))
		for _, room := range toBuild {
			ids = append(ids, room.RoomID)
		}
		var err error
		receiptsByRoom, err = d.Store.MultiRoomReceipts(ctx, ids, now.Receipt.MaxStreamPos())
		if err != nil {
			return nil, http.StatusInternalServerError, internalError(d, "receipts", err)
		}
		// No receipt in an announcement room is shared.
		for id, rows := range receiptsByRoom {
			if announce.all[id] {
				receiptsByRoom[id] = ownReceipts(rows, verdict.UserID)
			}
		}
	}

	// The announcement rooms not otherwise in the response
	// (_get_room_changes_for_initial_sync): an invite or a knock is shown as
	// itself.
	pending := map[string]bool{}
	for id := range synthetic {
		if invitedRooms[id] == nil && knockedRooms[id] == nil {
			pending[id] = true
		}
	}
	announcements, err := announcementEntries(ctx, d, pending, nil, now, f, false, nil, nil, nil)
	if err != nil {
		return nil, http.StatusInternalServerError, internalError(d, "announcement rooms", err)
	}
	if len(announcements) > 0 && !f.BlocksAllRoomEphemeral() {
		ids := make([]string, 0, len(announcements))
		for _, e := range announcements {
			ids = append(ids, e.room.RoomID)
		}
		rows, err := d.Store.MultiRoomReceipts(ctx, ids, now.Receipt.MaxStreamPos())
		if err != nil {
			return nil, http.StatusInternalServerError, internalError(d, "receipts", err)
		}
		if receiptsByRoom == nil {
			receiptsByRoom = map[string][]store.ReceiptRow{}
		}
		for id, r := range rows {
			receiptsByRoom[id] = ownReceipts(r, verdict.UserID)
		}
	}
	var strippedSenders senderSet

	// Rooms are built ten at a time, which is what Synapse does --
	// `concurrently_execute(handle_room_entries, room_entries, 10)`,
	// handlers/sync.py:2700 -- and not a liberty taken for speed.
	//
	// It is the difference between a usable initial sync and an unusable one at
	// real scale. Each room costs a handful of sequential round trips to a
	// database holding a 17GB state table, and 500 of them one after another
	// took 193 seconds on a live account. The response is a map keyed by room
	// id, so the order rooms complete in does not reach the client.
	group, gctx := errgroup.WithContext(ctx)
	group.SetLimit(roomEntryConcurrency)
	var mu sync.Mutex
	for _, room := range toBuild {
		group.Go(func() error {
			entry, err := syncRoomEntry(gctx, d, room, verdict.UserID, now.Room, timeNow, cfg,
				accountDataByRoom[room.RoomID], now, useStateAfter, f, verdict.DeviceID, true,
				timelineSource{upto: now}, sticky[room.RoomID], typingRooms[room.RoomID],
				receiptsByRoom[room.RoomID], false)
			if err != nil {
				return err
			}
			mu.Lock()
			joinedRooms[room.RoomID] = entry
			mu.Unlock()
			return nil
		})
	}
	// Rooms the caller has left, been kicked from or banned from. Built in the
	// same pool as the joined ones, and bounded by the LEAVE rather than by
	// `now`: a departed member is not entitled to what happened after they
	// went. Synapse expresses that by setting both upto_token and end_token to
	// the leave position.
	//
	// An out-of-band leave (a rejected remote invite, a rescinded knock) is
	// not in the room's timeline, so since v1.167 (#20453) it is handed in
	// as the window, and the history the user may see goes before it.
	// Unlike the incremental path, the room's state is still sent: the
	// client has nothing yet.
	archiveIDs := make([]string, 0, len(toArchive))
	for _, room := range toArchive {
		archiveIDs = append(archiveIDs, room.EventID)
	}
	outOfBand, err := d.Store.OutOfBandMemberships(ctx, archiveIDs)
	if err != nil {
		return nil, http.StatusInternalServerError, internalError(d, "out-of-band leaves", err)
	}
	for _, room := range toArchive {
		group.Go(func() error {
			leaveKey := streamtoken.Live(room.StreamOrdering)
			src := timelineSource{upto: now.WithRoomKey(leaveKey), initialSync: true}
			if outOfBand[room.EventID] {
				// get_events: a rejected leave is not returned, and the
				// room is then built as any other.
				events, err := d.Store.EventsByID(gctx, []string{room.EventID}, room.RoomVersion)
				if err != nil {
					return err
				}
				if ev, ok := events[room.EventID]; ok {
					src.potential = []store.TimelineEvent{{
						Stored: ev.Stored, Sender: ev.Sender, StateKey: ev.StateKey,
						IsState: true, StreamOrdering: room.StreamOrdering,
					}}
					src.hasPotential = true
				}
			}
			entry, err := syncRoomEntry(gctx, d, room, verdict.UserID, leaveKey, timeNow, cfg,
				accountDataByRoom[room.RoomID], now, useStateAfter, f, verdict.DeviceID, true,
				src, nil, false, nil, true)
			if err != nil {
				return err
			}
			if entry == nil {
				return nil
			}
			mu.Lock()
			archivedRooms[room.RoomID] = entry
			mu.Unlock()
			return nil
		})
	}
	// Announcement rooms, as joined rooms with full state, in the same pool.
	for _, e := range announcements {
		group.Go(func() error {
			id := e.room.RoomID
			view, err := newAnnouncementView(gctx, d, id, &strippedSenders)
			if err != nil {
				return err
			}
			// The m.tag of all room account data is the room's current tags
			// (get_tags_for_room), which is what a full-state entry starts from.
			var tags json.RawMessage
			for _, ad := range accountDataByRoom[id] {
				if ad.Type == "m.tag" {
					tags = ad.Content
				}
			}
			src := timelineSource{upto: e.upto, potential: e.raw, hasPotential: e.loaded, announcement: view}
			entry, err := syncRoomEntry(gctx, d, e.room, verdict.UserID, now.Room, timeNow, cfg,
				announcementAccountData(tags, accountDataByRoom[id]), now, useStateAfter, f,
				verdict.DeviceID, true, src, nil, false, receiptsByRoom[id], false)
			if err != nil {
				return err
			}
			mu.Lock()
			joinedRooms[id] = entry
			mu.Unlock()
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, http.StatusInternalServerError, internalError(d, "room entry", err)
	}

	resp := map[string]any{"next_batch": now.String()}

	// Absent rather than empty when there is nothing, as Synapse's
	// `if sync_result.to_device:` gives.
	if len(toDevice) > 0 {
		resp["to_device"] = map[string]any{"events": toDevice}
	}

	if !f.BlocksAllGlobalAccountData() {
		globalAD, err := d.Store.GlobalAccountData(ctx, verdict.UserID, d.MSC3391Enabled)
		if err != nil {
			return nil, http.StatusInternalServerError, internalError(d, "global account data", err)
		}
		events, err := accountDataEvents(globalAD)
		if err != nil {
			return nil, http.StatusInternalServerError, internalError(d, "global account data", err)
		}

		// Prepended, as _generate_sync_entry_for_account_data does.
		rulesEvent, err := pushRulesAccountData(ctx, d, verdict.UserID)
		if err != nil {
			return nil, http.StatusInternalServerError, internalError(d, "push rules", err)
		}
		events = append([]json.RawMessage{rulesEvent}, events...)

		// The filter is applied to the whole section, m.push_rules included:
		// Synapse builds the dict first and filters it afterwards, so a client
		// asking only for `m.direct` does not get its push rules as well.
		events = filterAccountDataEvents(f, "", events)

		if len(events) > 0 {
			resp["account_data"] = map[string]any{"events": events}
		}
	}

	// Only while presence is enabled (include_presence_data).
	var presenceStates []store.PresenceState
	if !f.BlocksAllPresence() && d.presenceEnabled() {
		presenceStates, err = d.Store.SharedRoomPresence(ctx, verdict.UserID)
		if err != nil {
			return nil, http.StatusInternalServerError, internalError(d, "presence", err)
		}
		presenceStates = filterPresence(f, presenceStates)
	}
	if len(presenceStates) > 0 {
		events, err := syncPresenceEvents(presenceStates, timeNow)
		if err != nil {
			return nil, http.StatusInternalServerError, internalError(d, "presence", err)
		}
		resp["presence"] = map[string]any{"events": events}
	}

	keys, err := d.Store.DeviceKeyCounts(ctx, verdict.UserID, verdict.DeviceID)
	if err != nil {
		return nil, http.StatusInternalServerError, internalError(d, "device keys", err)
	}
	// Always present, even when empty: a client cannot otherwise tell "no keys"
	// from "nothing changed".
	resp["device_one_time_keys_count"] = keys.OneTimeKeys
	resp["device_unused_fallback_key_types"] = keys.UnusedFallbackKeyTypes

	roomsOut := map[string]any{}
	if len(joinedRooms) > 0 {
		roomsOut["join"] = joinedRooms
	}
	if len(invitedRooms) > 0 {
		roomsOut["invite"] = invitedRooms
	}
	if len(knockedRooms) > 0 {
		roomsOut["knock"] = knockedRooms
	}
	if len(archivedRooms) > 0 {
		roomsOut["leave"] = archivedRooms
	}
	if len(roomsOut) > 0 {
		resp["rooms"] = roomsOut
	}

	// After the rooms: a lazy-loading sync names the users they mention.
	profiles, err := syncProfileUpdates(ctx, d, f, verdict.UserID, verdict.DeviceID, nil, now,
		joinedRooms, archivedRooms, append(inviteSenders, strippedSenders.list()...))
	if err != nil {
		return nil, http.StatusInternalServerError, internalError(d, "profile updates", err)
	}
	if profiles != nil {
		resp[profileUsersKey] = profiles
	}

	body, err := json.Marshal(resp)
	if err != nil {
		return nil, http.StatusInternalServerError, internalError(d, "encode response", err)
	}
	return body, http.StatusOK, nil
}

// enumeratesArchived says whether a room the caller is no longer in belongs in
// an INITIAL sync's `leave` section.
//
// Here, and only here, `include_leave` applies: _get_room_changes_for_initial_sync
// is the filter's one reader in the whole of Synapse. A room the caller left of
// their own accord is enumerated only when the filter asks for it; a kick or a
// ban is always sent, because the client would otherwise have no way to learn it
// happened.
//
// The incremental path has no such check and must not grow one -- see
// incrementalSection, and the room that stayed in a client's room list for a
// week because this rule was applied there too.
func enumeratesArchived(membership, sender, userID string, includeLeave bool) bool {
	if includeLeave {
		return true
	}
	return !(membership == "leave" && sender == userID)
}

// syncPresenceEvents renders presence for /sync, which differs from the legacy
// endpoints: the user is named by a top-level `sender`, not inside `content`.
// pushRulesAccountData builds the m.push_rules global account data event.
//
// It is synthesised, not stored: Synapse keeps only a user's deviations from a
// built-in ruleset and rebuilds the whole thing on every read.
func pushRulesAccountData(ctx context.Context, d Deps, userID string) (json.RawMessage, error) {
	userRules, ruleEnabled, err := d.Store.PushRules(ctx, userID)
	if err != nil {
		return nil, err
	}
	content, err := pushrules.Format(userID, userRules, ruleEnabled, d.PushRuleFeatures)
	if err != nil {
		return nil, err
	}
	return json.Marshal(map[string]any{"type": "m.push_rules", "content": content})
}

func syncPresenceEvents(states []store.PresenceState, timeNow int64) ([]json.RawMessage, error) {
	out := make([]json.RawMessage, 0, len(states))
	for _, p := range states {
		content := map[string]any{"presence": p.State}
		if p.HasLastActive && p.LastActiveTS != 0 {
			content["last_active_ago"] = timeNow - p.LastActiveTS
		}
		if p.HasStatusMsg && p.StatusMsg != "" {
			content["status_msg"] = p.StatusMsg
		}
		if p.State == "online" {
			content["currently_active"] = p.CurrentlyActive
		}
		body, err := json.Marshal(map[string]any{
			"type": "m.presence", "sender": p.UserID, "content": content,
		})
		if err != nil {
			return nil, err
		}
		out = append(out, body)
	}
	return out, nil
}

// timelineSource describes where a room's timeline is to come from.
//
// Both callers of syncRoomEntry give the room a full-state entry, but they do
// not build its timeline the same way, and Synapse does not either. An initial
// sync has no window and no `since`, so everything is paginated backwards from
// the now token. A room joined inside an incremental sync's window HAS a
// window: Synapse loads it like any other joined room and only then treats it
// as newly joined, which leaves the room's `upto_token` — and so the prev_batch
// of an untrimmed timeline — at the start of that chunk rather than at the now
// token.
type timelineSource struct {
	// upto is Synapse's upto_token: where a client paginates from when the
	// timeline was not trimmed.
	upto streamtoken.Token
	// potential is the window already loaded, with hasPotential separating
	// "loaded, and there were none" from "not loaded at all".
	potential    []store.TimelineEvent
	hasPotential bool
	// newlyJoined makes the timeline limited whatever the pagination says: the
	// client has none of this room's history.
	newlyJoined bool
	// initialSync is an initial /sync (Synapse's since_token None). It only
	// changes anything with a window: an archived room's out-of-band leave,
	// which then goes after the room's history (v1.167, #20453).
	initialSync bool
	// announcement, when set, makes this a server announcement room shown to
	// a user who is not in it: see announcementView.
	announcement *announcementView
}

// syncRoomEntry builds one room's full-state section.
//
// `archived` makes it a room the caller is no longer in, which is the same
// timeline and the same state block bounded by the leave rather than by `now`,
// and none of what describes a room you are in. Synapse shares
// _generate_room_entry between the two and drops the difference at the
// serialiser: ArchivedSyncResult carries only timeline, state and account data,
// so the summary it computed for an archived room is thrown away unused. We
// skip computing it instead -- the summary, the unread counts, the receipts and
// the sticky events are each a query, and an account with a long history of
// left rooms would pay for all of them to have the answer discarded.
func syncRoomEntry(ctx context.Context, d Deps, room store.RoomForUser, userID string,
	endKey streamtoken.RoomKey, timeNow int64, cfg clientevent.Config,
	accountData []store.AccountDataEntry, now streamtoken.Token,
	useStateAfter bool, f *filter.Collection, deviceID string, initial bool,
	src timelineSource, stickyIDs []string, typingChanged bool,
	receiptRows []store.ReceiptRow, archived bool) (map[string]any, error) {

	// No `since` in either case: a newly joined room is paginated as history,
	// exactly as an initial sync is, because the client has none of it.
	messages, memberships, prevBatch, limited, err := loadFilteredRecents(ctx, d, room, userID,
		now, src.upto, nil, src.potential, src.hasPotential, src.newlyJoined, src.initialSync, timeNow, f, nil)
	if err != nil {
		return nil, err
	}

	// Lazy loading restricts the state block to the memberships this timeline
	// actually needs. Our own membership is always included on a full-state
	// sync: without it a client cannot tell whether it is still in the room,
	// and Element got this wrong for exactly that reason (riot-web#7209).
	// The sticky section first: its senders' memberships are lazy-loaded
	// too (#20362).
	stickyBlock, stickySenders, err := stickySection(ctx, d, room, userID, stickyIDs, messages, timeNow, cfg)
	if err != nil {
		return nil, err
	}
	var stateMembers map[string]bool
	if f.LazyLoadMembers() {
		stateMembers = timelineMembers(messages, useStateAfter)
		stateMembers[userID] = true
		for _, s := range stickySenders {
			stateMembers[s] = true
		}
	}

	// The `state` block is what the client needs to interpret the timeline that
	// follows it, so it is the state at the START of the timeline, minus
	// anything the timeline itself carries. See _calculate_state.
	// MSC4222 reports the state AFTER the timeline rather than before it, which
	// is simply the state at the end token -- no union with the timeline start,
	// and nothing subtracted, because the client is being told where the room
	// ended up rather than what it must apply first.
	stateIDs, err := fullStateBlock(ctx, d, room, messages, endKey, stateMembers, useStateAfter, !archived)
	if err != nil {
		return nil, err
	}
	// A full-state block has no changed keys (_compute_state_delta_for_full_sync).
	dedupeLazyMembers(ctx, f, stateIDs, nil, messages, true)

	// The summary is computed BEFORE the state block is loaded, because it can
	// add to it: a hero whose membership the client has never been sent is
	// added here, and would otherwise be named in the summary with no profile
	// to render.
	summary := map[string]any{}
	var summaryValue any = summary
	if !archived && wantSummary(f, messages, stateIDs, limited, initial) {
		computed, err := roomSummary(ctx, d, room.RoomID, userID, f, stateIDs,
			messages, endKey)
		if err != nil {
			return nil, err
		}
		// A room with no events at all reports a null summary, not an empty
		// one: Synapse assigns compute_summary's None straight into the
		// response.
		if computed == nil {
			summaryValue = nil
		} else {
			summaryValue = computed
		}
	}

	// The encoder takes the user's own membership out of an announcement
	// room after everything above has seen it.
	messages, memberships = src.announcement.stripOwnMembership(userID, messages, memberships, stateIDs)

	stateEventIDs := make([]string, 0, len(stateIDs))
	for _, id := range stateIDs {
		stateEventIDs = append(stateEventIDs, id)
	}
	sort.Strings(stateEventIDs)
	stateEvents, err := d.Store.EventsByID(ctx, stateEventIDs, room.RoomVersion)
	if err != nil {
		return nil, err
	}
	stateEventIDs = filterStateBlock(f, room.RoomID, stateEventIDs, stateEvents)

	ids := timelineEventIDs(messages)
	ids = append(ids, stateEventIDs...)
	redactions, err := d.Store.Redactions(ctx, ids)
	if err != nil {
		return nil, err
	}

	prevTargets := src.announcement.strippedEvents()
	for i := range messages {
		prevTargets = append(prevTargets, &messages[i].Stored)
	}
	if err := d.Store.AttachPrevContent(ctx, prevTargets); err != nil {
		return nil, err
	}

	// Bundled aggregations, for a limited timeline only -- which an initial
	// sync always is. A client given the whole history can aggregate for
	// itself; one given a window cannot see the replies outside it.
	var aggs map[string]eventfilter.Aggregation
	var nestedIDs []string
	if limited {
		vis, err := d.Store.VisibilityExtras(ctx, room.RoomID, userID, nil)
		if err != nil {
			return nil, err
		}
		aggs, nestedIDs, err = bundleAggregations(ctx, d, userID, messages, vis.IgnoredSenders)
		if err != nil {
			return nil, err
		}
	}
	// The events nested inside a bundle -- a thread's latest reply, an edit --
	// are serialised in full, so they have to be loaded.
	var nested map[string]store.StateEvent
	if len(aggs) > 0 {
		want := append([]string(nil), nestedIDs...)
		for _, a := range aggs {
			if a.ReplaceID() != "" {
				want = append(want, a.ReplaceID())
			}
		}
		nested, err = d.Store.EventsByID(ctx, want, room.RoomVersion)
		if err != nil {
			return nil, err
		}
	}

	timeline := make([]json.RawMessage, 0, len(messages))
	for i, ev := range messages {
		stored := ev.Stored
		stored.Membership = memberships[i]
		if err := attachRedaction(&stored, redactions, timeNow, cfg); err != nil {
			return nil, err
		}
		body, err := clientevent.Serialize(stored, timeNow, cfg)
		if err != nil {
			return nil, err
		}
		if agg, ok := aggs[ev.EventID]; ok {
			body, err = attachAggregations(body, agg, aggs, nested, timeNow, cfg)
			if err != nil {
				return nil, err
			}
		}
		timeline = append(timeline, body)
	}

	stateJSON := make([]json.RawMessage, 0, len(stateEventIDs))
	for _, id := range stateEventIDs {
		ev, ok := stateEvents[id]
		if !ok {
			continue
		}
		stored := ev.Stored
		// What Synapse's cached copy of a state event carries (prevCache).
		d.Store.AttachCachedPrevContent(&stored)
		if err := attachRedaction(&stored, redactions, timeNow, cfg); err != nil {
			return nil, err
		}
		body, err := clientevent.Serialize(stored, timeNow, cfg)
		if err != nil {
			return nil, err
		}
		stateJSON = append(stateJSON, body)
	}
	if src.announcement != nil {
		join, err := src.announcement.syntheticJoin(room.RoomID, userID, cfg)
		if err != nil {
			return nil, err
		}
		stateJSON = append(stateJSON, join)
	}

	adEvents, err := accountDataEvents(filterAccountDataEntries(f, room.RoomID, accountData))
	if err != nil {
		return nil, err
	}

	ephemeral := []json.RawMessage{}
	if !archived && !f.BlocksAllRoomEphemeral() {
		// Typing before receipts: that is the order ephemeral_by_room appends
		// them in. syncdiff keys ephemeral events by type, so it cannot see
		// this; only a raw diff does.
		//
		// Synapse asks the typing source from position 0 on an initial sync,
		// which yields every room whose serial it knows -- and nothing for
		// rooms that have never had a typist. Asking unconditionally instead
		// would attach an empty m.typing to all 654 rooms of a large account.
		if typingChanged {
			if ev, err := typingEvent(d, room.RoomID); err != nil {
				return nil, err
			} else if ev != nil {
				ephemeral = append(ephemeral, ev)
			}
		}

		// withThreads: /sync uses the multi-room receipt path, which selects
		// thread_id and applies MSC4102 -- unlike /rooms/{id}/initialSync.
		// Rows of an announcement room come filtered to the user's own.
		if ev, err := receiptEvent(room.RoomID, receiptRows, userID, true, false); err != nil {
			return nil, err
		} else if ev != nil {
			ephemeral = append(ephemeral, ev)
		}
		// The filter sees the room_id, which is stripped only afterwards:
		// Synapse filters the dict it built and removes the key on the way out.
		ephemeral = stripRoomIDs(filterEphemeral(f, room.RoomID, ephemeral))
	}

	// A left room is timeline, state and account data, and nothing else --
	// and it is reported only when it has one of them, as ArchivedSyncResult's
	// __bool__ decides. In practice the full state block always makes it
	// non-empty; the check is here because Synapse's is.
	if archived {
		if len(timeline) == 0 && len(stateJSON) == 0 && len(adEvents) == 0 {
			return nil, nil
		}
		return map[string]any{
			"timeline": map[string]any{
				"events":     timeline,
				"prev_batch": prevBatch.String(),
				"limited":    limited,
			},
			stateKeyName(ctx, useStateAfter): map[string]any{"events": stateJSON},
			"account_data":                   map[string]any{"events": adEvents},
		}, nil
	}

	// An announcement room counts nothing (RoomNotifCounts.empty()).
	var unread store.RoomNotifCounts
	if src.announcement == nil {
		if unread, err = d.Store.UnreadNotifications(ctx, room.RoomID, userID); err != nil {
			return nil, err
		}
	}

	entry := map[string]any{
		"timeline": map[string]any{
			"events":     timeline,
			"prev_batch": prevBatch.String(),
			"limited":    limited,
		},
		stateKeyName(ctx, useStateAfter): map[string]any{"events": stateJSON},
		"account_data":                   map[string]any{"events": adEvents},
		"ephemeral":                      map[string]any{"events": ephemeral},
		// A summary is computed only when the filter enables lazy-loading of
		// members, because that is when a client lacks the memberships to name
		// the room itself. Otherwise the key is present and empty -- not
		// populated, and not missing.
		"summary": summaryValue,
	}
	applyUnreadCounts(entry, unread, f, d.MSC3773Enabled, d.MSC2654Enabled)
	if stickyBlock != nil {
		entry["msc4354_sticky"] = stickyBlock
	}
	return entry, nil
}

// fullStateBlock is _compute_state_delta_for_full_sync: the state at the
// start of the timeline, or with MSC4222 the state after it, for a room
// whose client is given all of it (an initial sync, a newly joined room,
// or full_state). Aliases are dropped from the state_after form here; the
// other form drops them where the block is filtered.
func fullStateBlock(ctx context.Context, d Deps, room store.RoomForUser, messages []store.TimelineEvent,
	endKey streamtoken.RoomKey, members map[string]bool, useStateAfter, joined bool) (map[store.StateKey]string, error) {

	if useStateAfter {
		stateIDs, err := initialStateAfter(ctx, d, room.RoomID, endKey, members, joined)
		if err != nil {
			return nil, err
		}
		dropAliases(stateIDs)
		return stateIDs, nil
	}
	return syncStateBlock(ctx, d, room, messages, endKey, members)
}

// syncStateBlock works out the `state` block for an initial sync.
//
// Synapse's _calculate_state, with previous_timeline_end empty:
//
//	state = (state_at_timeline_end | state_at_timeline_start) - state_in_timeline
//
// Both ends are needed, not just the start. With a forked DAG a state event can
// sit off to one side of the timeline: it is absent from the state at the
// timeline's first event, yet the client still needs it. And the start is
// needed too, for a state event superseded *within* the timeline -- the end
// only knows about the later one, but the earlier one may be what an event in
// the timeline was interpreted under.
//
// Events carried by the timeline itself are subtracted: sending them twice
// would be redundant, and Synapse does not.
func syncStateBlock(ctx context.Context, d Deps, room store.RoomForUser,
	messages []store.TimelineEvent, endKey streamtoken.RoomKey,
	members map[string]bool) (map[store.StateKey]string, error) {

	// A lazy-loading client keeps every non-member state event and the members
	// its timeline mentions, so that is what is asked for. Resolving the whole
	// state map and then discarding it is the same answer and a different
	// order of cost: 500 rooms that way took 209 seconds and 1.5GB on a real
	// account, because a large public room's state is six figures of members
	// and every one of them was fetched to be thrown away.
	//
	// StateFilter.from_lazy_load_member_list is the same idea upstream.
	wanted := memberList(members)

	// The state at the END of the timeline -- which is the now token, NOT the
	// room's current state. They differ whenever the room changed between the
	// token being minted and this query running, which in a busy room is most
	// of the time, and the response would then describe state the client's
	// token does not cover.
	var (
		end map[store.StateKey]string
		err error
	)
	if members != nil {
		end, err = d.Store.LazyStateIDsAt(ctx, room.RoomID, endKey, wanted)
	} else {
		end, err = d.Store.StateIDsAt(ctx, room.RoomID, endKey)
	}
	if err != nil {
		return nil, err
	}
	restrictToMembers(end, members)

	start := end
	if len(messages) > 0 {
		groups, err := d.Store.StateGroupsForEvents(ctx, []string{messages[0].EventID})
		if err != nil {
			return nil, err
		}
		if group, ok := groups[messages[0].EventID]; ok {
			// Strictly this is the state *after* the first timeline event
			// rather than before it, which is what Synapse uses too.
			if members != nil {
				start, err = d.Store.LazyStateForGroup(ctx, group, wanted)
			} else {
				start, err = d.Store.FullStateForGroup(ctx, group)
			}
			if err != nil {
				return nil, err
			}
			restrictToMembers(start, members)
		}
	}

	// What the timeline itself contributes to room state: the LAST state event
	// per state key, not every state event in the timeline.
	//
	// The distinction decides whether an earlier state event in the same
	// timeline is repeated in the `state` block. It must be: a client reads
	// `state` as the state before the timeline, so if the timeline changes a
	// key twice, the block has to carry the value in force at the start.
	// Subtracting every state event in the timeline drops that key entirely,
	// and the client is left interpreting the timeline against nothing.
	timelineContains := map[store.StateKey]string{}
	for _, ev := range messages {
		if ev.IsState {
			timelineContains[store.StateKey{Type: ev.Type, StateKey: ev.StateKey}] = ev.EventID
		}
	}
	inTimeline := make(map[string]bool, len(timelineContains))
	for _, id := range timelineContains {
		inTimeline[id] = true
	}

	out := map[store.StateKey]string{}
	// `end` last: when the state at both ends of the timeline carries a
	// different event for one key, and neither is in the timeline itself, both
	// survive the subtraction and only one can be reported. Synapse resolves
	// that collision by iterating a Python set, so its choice is arbitrary --
	// but observed consistently to be the later event, and the later one is
	// what the client's state will be going forward.
	for _, m := range []map[store.StateKey]string{start, end} {
		for k, id := range m {
			if inTimeline[id] {
				continue
			}
			// m.room.aliases is dropped from the state block outright, a
			// second and separate place from the timeline filter that drops
			// it. Until MSC2261, a malicious alias event cannot be redacted.
			if k.Type == "m.room.aliases" {
				continue
			}
			out[k] = id
		}
	}
	return out, nil
}

// stripRoomID removes the room_id from an ephemeral event.
//
// The legacy endpoints put receipts in a flat list and so must say which room
// each belongs to; /sync nests them under the room and does not.
func stripRoomID(body json.RawMessage) json.RawMessage {
	out, err := sjson.DeleteBytes(body, "room_id")
	if err != nil {
		return body
	}
	return out
}

// stateEventIDsInCurrentState returns the timeline's state events that are
// still part of the room's current state.
func stateEventIDsInCurrentState(ctx context.Context, d Deps,
	messages []store.TimelineEvent) (map[string]bool, error) {

	var ids []string
	for _, ev := range messages {
		if ev.IsState {
			ids = append(ids, ev.EventID)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	return d.Store.EventsInCurrentState(ctx, ids)
}

// stateKeyName is the response field the state block goes under.
//
// MSC4222 deliberately uses a different key rather than changing what `state`
// means: a client that did not opt in must not silently start receiving state
// with the opposite meaning. A client that opted in with the unstable
// parameter gets the unstable field back (until 2027-09-01 in Synapse).
func stateKeyName(ctx context.Context, useStateAfter bool) string {
	switch {
	case !useStateAfter:
		return "state"
	case ctx.Value(unstableStateAfterKey{}) != nil:
		return "org.matrix.msc4222.state_after"
	}
	return "state_after"
}

// unstableStateAfterKey marks a request that asked for state_after with
// org.matrix.msc4222.use_state_after rather than the stable name.
type unstableStateAfterKey struct{}

// parseUseStateAfter is MSC4222's opt-in, stable since Synapse v1.164:
// use_state_after, or else the unstable org.matrix.msc4222.use_state_after,
// in which case unstable is true.
func parseUseStateAfter(r *http.Request) (on, unstable bool, err *matrixerr.Error) {
	if on, err = parseBoolean(r, "use_state_after"); on || err != nil {
		return on, false, err
	}
	on, err = parseBoolean(r, "org.matrix.msc4222.use_state_after")
	return on, on, err
}

// parseBoolean is parse_boolean with default False: absent is false, and
// anything but "true" or "false" is refused.
func parseBoolean(r *http.Request, name string) (bool, *matrixerr.Error) {
	v, ok := r.URL.Query()[name]
	if !ok || len(v) == 0 {
		return false, nil
	}
	switch v[0] {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	return false, &matrixerr.Error{
		ErrCode: matrixerr.CodeInvalidParam,
		Error:   "Boolean query parameter '" + name + "' must be one of ['true', 'false']",
	}
}

// dropAliases removes every m.room.aliases entry from a state map.
//
// Their state key is the server name, not the empty string, so there is one per
// server that ever set an alias -- deleting a single key misses them all but
// the one lucky match. Synapse refuses to carry the type in any state block
// until MSC2261 lands.
func dropAliases(state map[store.StateKey]string) {
	for k := range state {
		if k.Type == "m.room.aliases" {
			delete(state, k)
		}
	}
}

// longPoll answers an incremental sync, waiting for something to happen if
// there is nothing yet.
//
// The order here is the whole point, and it is the thing Synapse's notifier
// comments dwell on: the waiter REGISTERS ITS INTEREST BEFORE computing an
// answer. An event that lands while the answer is being computed then still
// wakes it. Registering afterwards loses everything that arrives in the gap,
// and the client hangs for its full timeout on news that had already come.
func longPoll(r *http.Request, d Deps, verdict clientauth.Verdict, since string,
	useStateAfter, fullState bool, f *filter.Collection, ann *server.Annotation) ([]byte, int, *matrixerr.Error) {

	timeout := time.Duration(intParam(r, "timeout", 0)) * time.Millisecond
	if ann != nil {
		ann.Timeout = intParam(r, "timeout", 0)
	}
	// wait_for_sync_for_user: full_state answers at once, as an initial sync.
	if timeout <= 0 || d.Notifier == nil || fullState {
		return incrementalSync(r, d, verdict, since, useStateAfter, fullState, f, nil)
	}
	if timeout > maxSyncTimeout {
		timeout = maxSyncTimeout
	}

	ctx := r.Context()
	deadline := time.Now().Add(timeout)
	started := time.Now()

	// Counted for as long as the client is parked here, which on a worker
	// serving real clients is almost all of the time.
	metrics.SyncWaiters.Inc()
	defer metrics.SyncWaiters.Dec()

	// The rooms this caller is in, so a wakeup elsewhere on the server does not
	// wake them. Recomputed on each pass, because joining a room mid-poll
	// should start mattering.
	for {
		rooms, err := d.Store.RoomsForUser(ctx, verdict.UserID, []string{"invite", "join"})
		if err != nil {
			return nil, http.StatusInternalServerError, internalError(d, "rooms for user", err)
		}
		roomIDs := make([]string, 0, len(rooms))
		for _, room := range rooms {
			roomIDs = append(roomIDs, room.RoomID)
		}

		handle := d.Notifier.Register(roomIDs, []string{verdict.UserID})

		body, status, mxErr := incrementalSync(r, d, verdict, since, useStateAfter, false, f, rooms)
		if mxErr != nil || !isEmptySync(body) {
			handle.Close()
			if ann != nil {
				ann.Waited = time.Since(started)
			}
			return body, status, mxErr
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			handle.Close()
			if ann != nil {
				ann.Waited = time.Since(started)
			}
			return body, status, mxErr
		}
		woken := handle.Wait(ctx, remaining)
		handle.Close()
		if !woken {
			if ann != nil {
				ann.Waited = time.Since(started)
			}
			return body, status, mxErr
		}
		if ctx.Err() != nil {
			// The client hung up. Ordinary for a long poll, and not a failure.
			if ann != nil {
				ann.Outcome = "client_gone"
			}
			return body, status, mxErr
		}
	}
}

// roomEntryConcurrency is how many rooms are built at once.
//
// Ten, because that is Synapse's number: `concurrently_execute(...,
// room_entries, 10)`. Matching it matters for more than speed -- the
// lazy-loaded member cache is written as rooms are built, so how many run
// concurrently changes which members a sync considers already sent.
const roomEntryConcurrency = 10

// maxSyncTimeout caps how long a client may ask to wait.
//
// Without a cap a client can pin a connection and a goroutine indefinitely, and
// the server's own idle timeouts are a blunter instrument than refusing.
const maxSyncTimeout = 5 * time.Minute

// isEmptySync reports whether a sync response carries nothing worth returning.
//
// Synapse asks the same question of its SyncResult before deciding to keep
// waiting. The device key counts and next_batch are always present and never
// count as content: returning on those alone would turn every long poll into a
// busy loop.
func isEmptySync(body []byte) bool {
	for _, section := range []string{
		"rooms", "presence", "account_data", "to_device", "device_lists",
		`org\.matrix\.msc4429\.users`,
	} {
		if gjson.GetBytes(body, section).Exists() {
			return false
		}
	}
	return true
}
