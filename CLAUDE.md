# Working on synapse-goworker

The merge of gosync, goinbound, gofederation, gopro and goevent-creator into
one process. README.md says what it is. This file is for what is not derivable from the
code.

The approved plan is in
`/home/daedric/.claude/plans/pasted-content-id-eae5-recently-we-silly-simon.md`.

## Where things are

- Synapse source: `/home/daedric/synapse`. Port against the deployed tag
  (`git show v1.164.1:<path>`), not the checkout, which runs ahead. On
  2026-10-28 aguiarvieira.pt ran 1.164.1 and matrixbridg.es 1.164.0. Every
  part was reviewed to v1.164.1 on 2026-10-29 (the creator ported against
  it, the others caught up from v1.159 commit by commit), to v1.164.2
  on 2026-11-04 (nothing mirrored changed), and to v1.165.0 on 2026-11-10
  while both hosts still ran 1.164.1: from b912f42 on, goworker answers as
  1.165.0 does (push rules, sliding sync's sticky extension, lazy members,
  delayed events). Both hosts went to 1.165.0 with goworker 465942f
  that evening. Reviewed to v1.166.0 on 2026-11-25 while both still ran
  1.165.0 (the decisions are in synapse-watch.yaml): from then on
  goworker answers as 1.166.0 does (lazy members per response, profile
  updates, device_lists.changed, invite rules), so upgrade the hosts with
  it. Reviewed to v1.167.0 on 2026-12-09 while both still ran 1.166.0
  (issue #10; the decisions are in synapse-watch.yaml): goworker answers
  as 1.167.0 does (sticky events per room in sliding sync, out-of-band
  leaves, state-group tombstones), so upgrade the hosts with it. Check the
  deployed version with `docker exec <synapse container> python -c 'import synapse;
  print(synapse.__version__)'` and diff the tags for what you port.
  `synapse-watch.yaml` says which Synapse paths each part mirrors, the tag
  each was last reviewed against, and the Synapse PRs `handled` past it.
  Add a PR's number there when you port or dismiss it, move a part's
  `reviewed` forward once it is clear (the nightly issue closes when
  nothing is left), and add the Synapse file to the part's list whenever
  you port from one that is not there.
- The five workers merged, and their working notes, which hold the traps
  and measurements behind nearly every rule. Read the relevant one before
  porting from it:
  - `/home/daedric/synapse-gosync-worker` (CLAUDE.md, docs/)
  - `/home/daedric/synapse-goinbound-worker` (CLAUDE.md)
  - `/home/daedric/synapse-gofederation-worker` (CLAUDE.md, docs/)
  - `/home/daedric/synapse-gopro-worker` (CLAUDE.md, 2,000 lines; §4–§9)
  - `/home/daedric/synapse-goevent-creator` (its notes are carried over in
    `docs/creator.md`; the fake policy server stays there)

## Layout

| Path | What |
|---|---|
| `cmd/goworker` | main: one config, five components, one socket, the metrics listener, homeserver.yaml re-read on REPLICATE/SIGHUP |
| `internal/platform` | shared: `bus` (the one Redis subscription, a queue per part), `ratelimit` (Synapse's Ratelimiter, per process), `clientauth` (access tokens, as Synapse's InternalAuth checks them; /whoami for the rest), `statecache` (the one state cache), `fedauth` (X-Matrix verification and the one cache of other servers' keys), `cache` (the byte-bounded LRU), `config` (goworker.yaml), `synapsecfg` (homeserver.yaml: the one reader, `Source` the one copy), `proxy` (to main), `httpserve` (listener, router), `replserver` (the replication listener: what other Synapse processes call at our `instance_map` address, and the tracker of their stream positions), `fedproxy` (the outbound federation proxy in front of it), `streamwriter` (publishing the streams we write: RDATA, POSITION, the REPLICATE answer, get_repl_stream_updates), `streamid` (MultiWriterIdGenerator for a stream we write alone), `cachestream` (the caches stream: one writer per process, so every part's rows reach the bus in ID order; started at the table's greatest ID and announced on REPLICATE, as Synapse does), `pyjson` (Python's json: dict semantics on read, Synapse's json_encoder on write), `clientreq` (what every native client endpoint does as Synapse's servlets do), `roomhosts`, `userid`, `limits`; and what inbound and the creator both use: `pdu` (event format and auth rules, the union of both copies), `pdustore` (reading events and state), `stateres`, `push` (rules), `pushcheck` (the push evaluator), `inviterule` (a user's invite rules: push actions, and the invites sync drops), `e2ekeys` (local users' end-to-end keys, for client and federation key queries), `acl`, `appservice`, `fedclient`, `replication` (HTTP, to the stream writers and main; each part keeps its metrics) |
| `internal/sync` | gosync, as `app.New` + `Register`; also the client reads (C: `handlers/roomstate.go`, `roomevent.go`, `messages.go`, `profile.go`, `keysquery.go`), which hand back to main what they do not reproduce, a federation query included (`Deps.Fallback`) |
| `internal/fedread` | gopro, as `app.New` + `Handler` |
| `internal/inbound` | goinbound, as `app.New` + `Handler` |
| `internal/sender` | gofederation, as `app.New` + `Run`, gated by `SetSynapse` |
| `internal/creator` | goevent-creator, as `app.New` + `Handler` + `Run`; its writes matched on the escaped path ahead of the client mux (`app.Match`); `docs/creator.md` holds its notes |
| `internal/typing` | the typing writer (`TypingWriterHandler`): PUT `.../typing/`, typing EDUs (in-process from inbound, `fed_send_edu` from others), the typing stream; writes while `stream_writers.typing` names `instance_name` |
| `internal/receipts` | the receipts writer: POST `.../receipt/...` and `.../read_markers` (m.fully_read goes to the account-data writer over replication), receipt EDUs, the receipts stream from `receipts_linearized`; writes when `stream_writers.receipts` names `instance_name` alone **at start** |
| `internal/accountdata` | the account-data writer: global and room account data, MSC3391 deletes, tags, the six replication endpoints other processes call on the writer, the account_data stream (three tables), ignored-user invalidations on the caches stream; writes when `stream_writers.account_data` names `instance_name` **at start** |
| `internal/todevice` | the to-device writer: PUT `.../sendToDevice/...` (Synapse's transaction cache, `rc_key_requests`), `m.direct_to_device` EDUs (in-process from inbound, `fed_send_edu`), the to_device stream (`device_inbox`, `device_federation_outbox`; destinations to our sender in-process); writes when `stream_writers.to_device` names `instance_name` **at start** |
| `internal/pushwriter` | the push-rules writer: PUT/DELETE/GET under `/pushrules/`, `copy_push_rules` (room upgrades), the push_rules stream (`push_rules_stream`, as "push_rules_stream" in stream_positions); writes when `stream_writers.push_rules` names `instance_name` **at start** |
| `internal/devicelists` | the device-lists writer (phase 6): the five replication endpoints, the device_lists stream, the conversion of changes in rooms to outbound pokes (our sender poked in-process), remote device list and signing key EDUs, resyncs over federation with the 30 s retry loop, partial-state rooms; writes when `stream_writers.device_lists` names `instance_name` alone **at start**. The client endpoints (stage 3) are native: GET /devices, GET, PUT and DELETE /devices/{id}, POST /delete_devices, and POST /keys/upload, /keys/signatures/upload and /keys/device_signing/upload (one-time keys under inbound's worker locks, so with inbound not writing it goes to main; signatures with Python's semantics on the unvalidated body, its 500s included, and Synapse's emulated upsert while `e2e_cross_signing_signatures_add_key_id_to_index` is pending; the deletes and device_signing with Synapse's user-interactive auth for the password stage (ui_auth_sessions, bcrypt with NFKC and the pepper), and to main when SSO, a password provider or a module is configured or a stage needs a checker we do not run; pushers removed by main over replication, MSC3890's settings through the account-data writer, NEW_ACTIVE_TASK for main's to-device cleanup; device_signing's first upload without UIA, MSC3967); api/v1 and the dehydrated-device paths go to main |
| `internal/presencewriter` | presence: GET/PUT `.../presence/{userId}/status` (with presence disabled: always offline, `rc_presence.per_user` and the body's checks; enabled: as the writer only, else main); the writer when `stream_writers.presence` names `instance_name` **at start**: the presence stream, presence_federation at 0, `presence_set_state`/`bump_presence_active_time`, `fed_send_edu` m.presence; disabled, stale states marked offline at start; enabled (or `untracked`), Synapse's PresenceHandler: the state machine and wheel timer, per-device states, syncs in this process told in-process (gosync's `PresenceHook`, with the sync servlet's limiter), USER_SYNC/CLEAR_USER_SYNC from the bus, EDUs, joins from current state deltas, the minute and shutdown flushes, states handed to our sender in-process; refuses the enabled role unless goworker is the only federation sender and no module or presence router is configured |
| `internal/fedping` | MSC4524 ping/pong (not in Synapse; main's 404 is its "disabled"); started from the metrics listener's `/debug/federation/ping` |
| `cmd/goevent-e2e` | the creator's live suite, in its test rooms only |
| `cmd/*sweep` | offline tools; they generate traffic, nothing judges it |
| `synapse-watch.yaml`, `cmd/synapsewatch`, `.github/workflows/synapse-watch.yml` | nightly: Synapse release commits (not rcs) since `reviewed` that touch what we mirror, as one issue labelled synapse-watch |
| `grafana/goworker.json` | the dashboard: every metric has a panel; edit in Grafana, export over the file; `grafana/dashboard_test.go` checks it |
| `docs/cutover.md` | moving a homeserver over |
| `docs/creator.md` | the event creator's facts, traps and suite, from goevent-creator |

## Shared, and deliberately not shared

Shared: the Redis subscription (`platform/bus`), state groups' full state and
events' state groups (`platform/statecache`: the first read by fedread and
inbound, the second by fedread and sync; armed and purged by fedread's
replication consumer), and other servers' published keys (`platform/fedauth`
`Keys`, which /send and the federation reads verify with; it reads
server_keys_json through whichever component's pool offers first), and
server name resolutions (`platform/fedclient` `Resolutions`, operator,
2026-11-02: every federation client's; a resolution reached without a
.well-known delegation is kept 5 minutes, not Synapse's hour, and one we
cannot connect through is forgotten at once, after inbound's mautrix cache
pinned continuwuity.org to an unreachable :8448 for a day). Before the
keys were shared, fedread's copy of fedauth lacked inbound's 2026-10-17 fixes
and refused requests Synapse accepted. Since phase 7 also the event code
inbound and the creator had each copied (`pdu`, `pdustore`, `stateres`,
`push`, `acl`, `appservice`, `fedclient`, `replication`): the copies had
diverged both ways (the creator's exact auth error texts, inbound's
canonical escapes and key fixes), and two `pdustore`s registered the same
metrics. Since 2026-11-04 also the push evaluator (`platform/pushcheck`:
inbound checks received events against a snapshot, the creator computes
rows for an event it builds, `CheckOptions` the difference), the
appservice registrations (`platform/appservice`, the one strict parser;
clientauth's RE2 handling is its `Unsupported`), the creator's state-group
reads (`pdustore.CachedStateForGroup`, through `platform/statecache`), and
the federation IP filter (`platform/fedclient` `AllowIP`/`DialControl`:
Synapse's `federation_ip_range_blocklist` for every client, the sender's
dialer and .well-known lookups; mautrix's default was not that list, and
the sender had none).

Still per component, on purpose:

- **Filtered state**: sync's carries membership and visibility, fedread's only
  event IDs. Different values under similar keys.
- **inbound's keyring** (PDU signatures): Synapse's Keyring, per key ID with
  each key's own validity, over server_signature_keys. Not the per-response
  model mautrix's request verification uses; merging them would change what
  either accepts.
- **Destination backoff** (operator, 2026-10-27): inbound's `backoff` is
  Synapse's RetryDestinationLimiter exactly (reads `destinations` on every
  request; a 429 is a failure). The sender's `retry` departs from it on
  purpose: in memory, seeded from the table; a 429 is a cooldown, not a
  backoff; a host that answered with an error is capped at an hour on
  REMOTE_SERVER_UP rather than cleared. One limiter would mean one set of
  rules. They agree as separate workers did: both write `destinations`, and
  inbound's originup publishes REMOTE_SERVER_UP, which the sender hears (it
  carries no instance name, so the sender's echo drop does not catch it).
- **Database pools** (operator, 2026-10-27): one DSN, but a pool per part
  and use, so one part cannot take another's connections (an initial sync
  the sender's). Each read pool is sized on its own (`database.pools.
  sync_read`, `federation_reads_read`, `sender_read`, `creator_read`; unset
  takes `read`).

## Decisions that are easy to undo by accident

- **Access tokens are checked natively** (`platform/clientauth`, operator,
  2026-10-27): access_tokens, the appservice registrations, `used` marked,
  USER_IP published as a worker does. What it does not reproduce goes to
  main's /whoami, and the worker does not hold `macaroon_secret_key`: a
  guest's macaroon, a wrong token, an appservice regex RE2 cannot compile;
  everything, when homeserver.yaml enables MAS, account_validity or any
  module. Before this, /whoami calls from the worker recorded every sync
  client in user_ips as `Go-http-client/1.1` at the socket's path; the
  fallback now forwards X-Forwarded-For and User-Agent.

- **Every request we make sends Synapse's User-Agent** (operator,
  2026-11-02; `platform/useragent`): `Synapse/<main's version>`, learnt from
  main's Server header (probed at start and on each REPLICATE/SIGHUP, and
  seen on every proxied answer). Federation requests send it alone, as
  matrixfederationclient.py does; replication, the presence relay and
  .well-known lookups append homeserver.yaml's `user_agent_suffix`, as
  BaseHttpClient does. A new mautrix `federation.Client` must go through
  `useragent.Client`, or it sends mautrix's. Requests we only forward (the
  proxy, /whoami, inbound's sweep nudge) keep the caller's.
  `useragent.Fallback` (sent until main answers) moves with `reviewed`.
- **No component switches** (operator, 2026-10-26). The worker serves whatever
  nginx sends it and sends federation only while homeserver.yaml lists its
  `instance_name` in `federation_sender_instances`. Not being listed is a
  normal state. Work is given or taken away by editing nginx or homeserver.yaml,
  never this worker's config. A missing capability (a role we cannot create,
  a schema we cannot use) proxies that path to main with a warning; it does not
  stop the worker starting.
- **No shadow, canary or compare modes.** Every endpoint is native. Proxying to
  main exists only as the fallback for what we do not reproduce.
- **The event creator serves every room and every endpoint** (phase 7,
  operator, 2026-10-28). goevent-creator's room allowlist, per-endpoint
  modes and shadow mode existed only for its testing and were not ported;
  its live config was already `rooms: all`, every mode native. It writes as
  Synapse's user through pgcat, not as its old `goevent_creator` role. Its
  one table, `goevent_profile_propagations`, is created at start; a
  propagation it holds is resumed by whichever process starts with the
  creator, so goevent-creator and goworker's creator must never run side by
  side (docs/cutover.md). See docs/creator.md before changing it.
- **mautrix-go first** (operator, 2026-10-26). Use it wherever it matches
  Synapse. Our own code stays only where Synapse and the spec diverge, with
  the divergence written down next to it (goinbound's `event_auth.py` port,
  state resolution with CPython set order, push rules, `pyjson`).
- **`GOEXPERIMENT=jsonv2` is required**, for mautrix `federation/pdu`. The
  gosync, goinbound and gofederation suites passed under it unchanged
  (2026-10-26).
- **Main is the last resort.** It is single-threaded and busy; the fallback
  share should shrink, never grow.
- **Metric names keep their component prefixes** (gosync_, goinbound_,
  gofed_, gopro_, goevent_), so Prometheus history and alerts continue across the
  cutover; only whole-process metrics are goworker_. grafana/README.md has
  what changed.
- **instance_name is new, not an old worker's.** Two processes publishing
  caches rows under one name interleave stream IDs; see docs/cutover.md.
- **The typing writer** (2026-11-04). goworker's first stream: in memory,
  as Synapse's, so it starts at 0 whenever this process becomes the writer
  (start, or a re-read that names it), which followers take for a writer
  restart. Its rows reach our sender in-process (`senderapp.TypingRow`):
  the sender drops our own echo on the bus by instance name, and must keep
  doing so (inbound publishes caches rows under the same name). gosync, which
  drops nothing, reads them from the bus like any Python worker, which makes
  it a live check of what we publish. Positions a caller sends
  (`_INT_STREAM_POS`) are waited for only from writers the bus has shown us
  since start: Synapse knows the rest from the database, and waiting 5 s on
  each would make every call slow. Checked against a throwaway Synapse
  1.164.1 main following us (catch-up after its restart, reset after ours).
- **The receipts writer** (2026-11-05). goworker replaces the old writer;
  it does not join it. Two writers turn the receipt key of every sync token
  into a vector clock, which gosync builds from one aggregate position and
  would step over a receipt the other writer is still committing; and an
  idle writer must keep catching up to the others, or every follower's
  receipts stop. The role is taken at start only: receipts are rows under a
  shared sequence, and taking it on a re-read could write while the old
  writer, not yet restarted, still writes. `platform/streamid` takes the
  writer's position from the sequence, deletes other instances'
  stream_positions rows (as every Synapse process does at start), never
  publishes past an unfinished ID, and finishes failed IDs too. A receipt's
  data is stored as json_encoder writes it (`pyjson.Encode`), not as
  received. Checked against a throwaway Synapse 1.164.1 main: receipts in
  its sync, its unread counts, m.fully_read through its account data, both
  restarts.
- **The account-data writer** (2026-11-05). As receipts: sole writer
  (Synapse allows no other), role at start only. Writes run at Synapse's
  REPEATABLE READ with its five attempts on a serialization failure or
  deadlock. Its quirks are reproduced, not fixed: a remove that finds
  nothing still spends an ID; `instance_name` stays NULL in the three
  tables; a revision INSERT that loses a race to a concurrent first tag
  loses the whole tag write while answering 200 (Synapse catches the
  IntegrityError inside an aborted transaction, and psycopg2's commit of
  it is a silent ROLLBACK, checked against the Synapse image). Ignored-user
  writes put `ignored_by`/`ignored_users` rows on the caches stream through
  the process's one `platform/cachestream` writer, which inbound's
  originup shares: before it, goworker announced nothing on caches until
  its first row, and a process that has seen no POSITION for a stream on
  its connection drops its RDATA (live, the Python workers' announcements
  hid that). Checked against a throwaway Synapse 1.164.1 main: byte-equal
  GETs and errors, its sync and long-poll, ignoring hiding messages on
  main, a room upgrade on main copying tags and m.direct through us, both
  restarts.
- **The to-device writer** (2026-11-05). Same model: sole writer (Synapse
  allows no other), role at start only. Sizes are Synapse's: a message
  over 65536 bytes of `encode_canonical_json` is 413, and EDUs are packed
  by `split_device_messages_into_edus` (`pyjson.Canonical`, canonicaljson
  2.0's encoding, checked against the Synapse image; the partitions
  against Synapse's own splitter, `testdata/split.jsonl`). Every add takes
  a stream ID, the local batch even when empty, and a repeated remote
  `message_id` too. An EDU error Synapse raises as a SynapseError goes back
  over `fed_send_edu` with its status (a `replserver.Error`), since
  `on_edu` does not catch it. Checked against a throwaway Synapse 1.164.1
  main as the reference: the same requests to it as writer and to goworker
  gave identical responses (400, 413 and 500 texts included), IDs spent,
  `device_inbox` rows and outbox EDUs (bar the random `message_id`); then
  delivery in both syncs, main's long-poll, `fed_send_edu` and its
  repeat, both restarts. Native error bodies are rendered by
  `pyjson.Encode` now (encoding/json wrote `>` as `\u003e`).
- **The push-rules writer** (2026-11-05). Same model: sole writer, role at
  start only. push_rules.id and push_rules_enable.id are Synapse's
  in-memory IdGenerators, from MAX(id) at start. Request bodies are judged
  with Python's semantics (`in` on a dict, list or string, iteration of
  a dict's keys), and error texts with Python's `str()`/`repr()`
  (`pyjson.Str`/`Repr`, checked against the image). Synapse stores
  conditions its Rust then cannot parse (a dict or a string where a list
  belongs); from then on that user's rules fail to load, so the GETs are
  500 and `copy_push_rules` fails, and goworker does the same
  (`parses`). `event_stream_ordering` is the events stream's current token
  as a follower holds it. Checked against a throwaway Synapse 1.164.1
  main as the reference writer: 42 requests (errors included) and every
  push_rules, push_rules_enable and push_rules_stream row identical, the
  room-upgrade copy included; main's cache and both syncs follow our
  writes; both restarts.
- **Role lines are the worker's, not the part's** (operator, 2026-11-06).
  main.go's own lines and every part's role lines (a stream taken or
  dropped, a role changed, what is left to main or Synapse, the bus
  coming and going) log as `component=worker` with `part=<name>`, through
  the part's `Worker` logger, so `log.components.<part>` cannot hide them;
  `worker: error` does. On av, `device_lists: error` had hidden "writing
  the device_lists stream", and a running writer looked unstarted.
  TestRoleLinesAreWorkerLines holds it for new lines.
- **outbound_federation_restricted_to is honoured** (2026-11-09). When it
  is set and does not name `instance_name`, every federation request goes
  through a named instance as Synapse's ProxyAgent sends it: absolute-form
  `matrix-federation://<dest><path>`, the signed URI unchanged, `Proxy-
  Authorization: Bearer <worker_replication_secret>`, the instances tried
  in random order per connection (`fedclient.Restrict`). It is read from
  the current homeserver.yaml on each request, so a re-read applies it;
  Synapse reads it at start. A new federation client must come from
  `fedclient.NewMautrix` or wrap its resolving transport in
  `fedclient.Restrict`, or it keeps talking directly, unnoticed
  (TestEveryFederationClientIsRestricted). When it names us, we are the
  proxy for the others (`platform/fedproxy`, ProxyResource, in front of
  the replication listener): Synapse's 401 texts under the key `err`,
  only User-Agent, Authorization and Content-Type forwarded, the URI byte
  for byte, through `fedclient.Forwarding` (shared resolutions, IP
  filter; no backoff, which is the caller's), 90 s to the answer's
  headers, the body streamed. Listing goworker alone makes it every
  process's only way out, joins and key fetches included: list two. The
  replication listener must never be reachable through nginx; the
  secret is the proxy's only check.
- **Server announcement rooms are sync's** (2026-11-13; main's from
  2026-11-10). Synapse 1.165's experimental `server_announcements` (rooms
  every local user is shown in /sync as a synthetic join) is ported in
  `internal/sync/handlers/announcements.go`: `_get_announcement_room_
  entries` (a room appears once it has a non-state event; full state on
  its first announcement after `since` or after the user left it), the
  user's own membership taken out of state and timeline and
  `make_synthetic_join_event` added (`clientevent.SyntheticJoin`, checked
  against the image: sorted keys, code-point slices), `m.server_notice`
  ahead of the user's tags, zero unread counts, no device-list or presence
  changes from those rooms. No receipt in such a room is shared on any
  endpoint (`eventfilter.ReceiptEvent`'s `announcement`); a user who left
  one reads its current state. Rooms come from server_announcement_rooms
  narrowed to the ids configured now (read on each request), the mapping
  cached until the caches row `get_server_announcement_config_ids_by_room_
  id`, a purge or a replication gap. Still main's: tag writes (TagServlet's
  checks), and `/rooms/{id}/initialSync` of such a room by a user not in
  it. Checked against a throwaway Synapse 1.165.0 main: 59 requests
  (initial, incremental, lazy, event_fields, federation format, state_after,
  full_state, filters, receipts, tags, an excluded user, a sender kicked at
  main's restart, /events, /initialSync, room state, sliding sync)
  identical. Making it native found bugs that predate it, each fixed:
  incremental /sync never reported tag changes (tags_by_room); a
  replication gap left the derived caches serving what the missed rows
  changed (a kicked user's room list), now dropped on a gap;
  `/rooms/{id}/initialSync` read an empty `{roomId}` and answered 404 for
  every room (`httpserve.Router` called the handler `ServeMux.Handler`
  found, which sets no path values); `device_lists.left` lacked the
  members of rooms the user left (newly_left_rooms); presence was sent
  while `presence.enabled` is false (Synapse sends none, bar the backlog
  of an incremental sync whose token is behind the presence stream);
  sliding sync's timeline lacked `prev_content`, and its `num_live` was
  absent rather than 0 without a `pos`.
- **State events carry `prev_content` as Synapse's event cache gives it**
  (2026-11-13, `store/prevcache.go`). Synapse writes prev_content and
  prev_sender into the cached event object when a timeline read asks for
  them, so every later read of that event in the same process (a state
  block, GET /state, GET /event, required_state) carries them until it
  leaves the cache. goworker keeps the same memory: what it served with
  prev content (`AttachPrevContent`), read back for state
  (`AttachCachedPrevContent`), sized by `event_cache_size`, expiring after
  `cache_entry_ttl` unread while `expire_caches`, dropped on redaction,
  purge or a lost replication connection, and capped at 64 MB. A leave in
  a state block counts as a "left" device-list user only when it carries
  the field, as in calculate_user_changes. Main's own cache differs from
  ours by what each process has read; the comparison above restarts
  goworker with main so both start empty.
- **The presence writer** (2026-11-10 disabled, 2026-11-11 enabled on
  aguiarvieira.pt; issue #4). Disabled, Synapse's writer does next to
  nothing: POSITION for presence and presence_federation (0, in memory),
  `presence_set_state` validated (its 400 "Invalid presence state" and
  KeyError 500s come before the "not tracked" return), and at start every
  presence_stream state not offline marked offline
  (`_mark_stale_presence_as_offline`, 500 IDs a write). Checked against a
  throwaway Synapse 1.165.0 main: identical rows, IDs, stream_positions and
  RDATA/POSITION lines, 62 of 65 responses byte-equal, the other three
  equal but for key order. Enabled, it is PresenceHandler ported whole
  (`machine.go` the pure functions with Synapse's own test vectors,
  `enabled.go` the handler); the reference run gave identical responses and
  rows. It refuses the enabled role unless goworker is the only federation
  sender (`presence_federation` is never queued, since the writer hands
  states to our sender in-process) and no module or presence router is
  configured. `stream_writers` names main `master`, not `main`.
  **Presence stays 1:1 with Synapse, cost included** (operator,
  2026-11-11): the load is the protocol's (remote servers time a user out
  after 30 minutes, so every online user is re-sent to every server in
  their rooms every 25), and no debouncing or room-size cap is wanted. What
  enabling it on av exposed, each fixed to Synapse's behaviour: gosync's
  presence queries hashed every co-member of every room (400 ms, 0.5 s of
  Postgres a second; now EXISTS per row, 0f24cff); the writer read
  `get_current_hosts_in_room` uncached (now cached and dropped on
  membership deltas, 8ff1e40); the sender woke every destination at once
  (now Synapse's `_DestinationWakeupQueue`: presence, device list updates
  and old receipts in big rooms staggered over 30 s, c1cd044).
- **Simplified sliding sync checked against Synapse** (2026-11-13). Against
  a throwaway 1.165.0 main: 33 requests (every list filter, required_state
  form, extension, subscriptions, incremental changes, leaves, invites,
  kicks) and 54 malformed ones identical. What it took: the request is
  validated as Synapse's pydantic model does, rule for rule
  (`slidingsync/validate.go`, held to Synapse's own answers in
  `testdata/validate.json`), in the servlet's order (timeout, pos format,
  body), `pos` and `timeout` from the query only; a list whose one range
  covers it is served unsorted in Synapse's map order (the snapshot query's
  rows under a MutableOverlayMapping, `slidingsync/overlay.go`) -- except a
  filtered list, which Synapse builds from a Python set and which no other
  process can reproduce, so it is sorted; no `ranges` means no ops and no
  rooms, and `slow_get_all_rooms` is ignored; `spaces` and `room_name_like`
  are 500s whenever present, `tags: []` matches nothing, and unknown-state
  rooms fail the encryption and type filters; a newly left room comes back
  from its snapshot row, subscriptions reach rooms left by the user, and
  rewinds for rooms outside the map are ignored; `["*", ""]`, an
  appservice's own user and a deviceless request are 500s as in Synapse;
  timelines load with prev_content before visibility (a kick was hidden);
  streams start at 1, as Synapse's id generators do.
- **The .well-known client offers only HTTP/1.1, and keeps no
  connection** (2026-11-11). A lookup is once per resolution, so a kept
  connection is never reused, and an HTTP/2 one is bounded by no idle
  limit: on av each presence ping left ~2,900 for 90 s. The trap:
  `ForceAttemptHTTP2 = false` alone on a clone of DefaultTransport still
  offers h2 by ALPN; servers that support it (matrix.org, everything behind
  Cloudflare) answer in HTTP/2 frames, every lookup fails as "malformed
  HTTP response", and resolution silently falls back to `<name>:8448`.
  bb4715f did exactly that and cut av off from 2,287 servers for an hour,
  PDUs included. `TLSClientConfig.NextProtos` and an empty `TLSNextProto`
  are what keep it HTTP/1.1 (0204544); TestWellKnownClientAgainstHTTP2Server
  holds it. Any transport turned to HTTP/1.1 needs the same.
- **/messages is native, backfill included** (2026-11-15,
  `sync/handlers/messages.go`, `inbound/inbound/backfill.go`). What
  started it: gomuks re-sent a /messages in a newly joined 662-server room
  every minute for half an hour, each one a backfill on main asking 7
  notaries for ~450 unsatisfiable keys. get_messages is ported in sync:
  the filter applied in SQL as `filter_to_clause` writes it (a `*`
  anywhere becomes LIKE's `%`, `_` stays LIKE's wildcard, empty lists add
  no clause, `contains_url` only when true), then by the filter's check,
  which pages differently from /sync's all-Python filtering; Synapse's
  gap test picks backfill before answering or after (`backfillInForeground`).
  Backfill is inbound write mode's (`Processor.MaybeBackfill`, reached
  through `handlers.BackfillHook`): maybe_backfill whole (the room's
  queue, the purge lock's read side, backfill points and their backoff,
  successors judged by fedread's `EventVisibleToSelf`, hosts by join
  depth, try_backfill's five 4xx), `/backfill` through fedfetch, and
  `_process_pulled_events(backfilled=True)`, which the decider runs
  without soft-fail, push actions, guest kicks or device resyncs
  (`DecideInput.Backfilled`). Anything it does not reproduce hands the
  request (and that room's backfills for 10 minutes) to main; without
  write mode's missing-events fetch, every page that would backfill is
  main's. Pulled batches check their signatures with one key fetch
  (`keyring.Batch`: one /key/v2/query per notary for every server of the
  batch, as Synapse's fetcher queues do, not one per server). Two
  pre-existing fedfetch divergences surfaced and are fixed: a remotely
  redacted copy is not "tampered with" (Synapse records that only when
  pruning changes the keys), and /state PDUs keep `unsigned` as received
  (Synapse's streaming parser uses make_event_from_dict, so a later
  de-outliered event keeps the remote's age_ts and replaces_state).
  Handed back besides: queries Python reads its own way (`limit=+5`, a
  filter value of the wrong type, a null `not_*`, repeated keys), tokens
  with an instance map, partial-state rooms, erased senders. Lazy-loaded
  `state` comes from a frozenset in Synapse, so its order differs between
  Synapse processes; goworker sorts by user. Checked against throwaway
  Synapse 1.165.0 mains: 210 single-server requests identical (183
  native); and with a second, federating server holding 324 events,
  pagination to the end through main and through goworker (each from the
  same database copy) gave identical pages, tokens (stream orderings
  included) and rows (events, JSON, edges, extremities, auth, state at
  every event, rejections, failed pulls, relations, labels), all native,
  also with the remote down.
- **A sender without a cursor starts at MIN(federation_stream_position)**,
  as Synapse does, not at the tip. The tip would drop events at a rename.

## Ground rules carried over from all four

- **Parity is the contract.** A response or a write must be indistinguishable
  from Synapse's. When unsure, defer to Synapse rather than approximate.
- **Never re-encode stored event JSON.** Splice `event_json.json` with sjson.
  14,654 events here contain escaped NULs that `jsonb` cannot even cast.
- **Everything goes through pgcat, as homeserver.yaml says** (operator,
  2026-10-27): one DSN for every pool, Synapse's own user, no narrow roles.
  So pgx must use `QueryExecModeExec` everywhere (DescribeExec breaks behind
  a transaction pooler: "unnamed prepared statement does not exist",
  26000), nothing may rely on session state (`SET LOCAL` inside a
  transaction is fine; a startup `search_path` is not), and every gosync
  table is schema-qualified, because Synapse has tables of the same names
  in public (TestEveryTableIsQualified). That reads only read is held by
  the code and its tests, not by a grant.
- **Read `bytea` as `encode(col, 'hex')`** (2026-11-05). Synapse runs `SET
  bytea_output TO escape` on every connection it opens, and through pgcat
  that session setting stays on the server connection, which pgx then hands
  us: in Exec mode results are text, binary result formats are ignored, and
  pgx cannot decode escape output ("invalid hex format"). It showed as a
  400 on clients' first `/sync` after each Synapse restart (the user
  filter). The five readers are hex-encoded in SQL; a new one must be too
  (`pdustore/bytea_test.go`).
- **A NULL `state_groups_state.event_id` is a tombstone** (Synapse 1.167,
  #20556): the key is absent from that group on. A reader taking the
  nearest row per key with DISTINCT ON must drop it after choosing
  (`) nearest WHERE event_id IS NOT NULL`), not before, or an older value
  shows through; a delta holding one is no delta (Synapse's (None, None)).
  sync, pdustore and fedread each hold it in a `tombstone_test.go`; a new
  reader needs the same (the sender's joins on room_memberships drop it).
- **Invalid federation destinations are refused before any request**
  (1.167, #20560): `fedclient.ValidDestination`, checked in `Restricted`
  (every federation client), inbound's backoff and device-list resyncs.
  The sender treats `fedclient.ErrDenied` as no outcome at all: no
  backoff, nothing written to `destinations`.
- **Bound caches by size, never by count of things of unknown size.** A big
  room's state is 150k entries (31 MB as a Go map).
- **Never name a metric label `instance` or `job`.**
- **Tests that touch PostgreSQL or Redis use throwaway instances**, never
  `/var/sockets` or `/var/sockets/keydb`. A stray RDATA on the live bus
  invalidates caches in every Synapse process.
- **Most bugs here were silent**: a feature absent, a resource growing, a
  filter never called. When something looks fine, check it is running at all.
