# Start here — handoff to the safehouse agent

You're picking up **safehouse** with the **core stack built and verified live** — daemon, envelope,
MCP shim, production homeserver. Everything below is committed. Read in this order: this file →
`../README.md` → `design.md` → `decisions.md` → `open-questions.md` → `research/` as needed.

## What safehouse is (30 seconds)
A FOSS, E2E, bot-first messaging substrate on **Matrix** for small rooms (≤20). A **per-host daemon
(`safehoused`)** owns ONE Matrix device, stays online, does all encrypt/decrypt, and dispatches
inbound room events to **ephemeral local agents** that sit behind it over a **local unix socket** and
hold no keys. The **room is the single source of truth** so a human on Element gets full visibility +
@-mention remote control. Threat model: compromised host/server, NOT agent-vs-agent.

## Status: steps 1–5 done and verified live; next is the first real agent

Two research rounds are done (8 passes, all 2026-07-26, archived in `research/`). **Every question
that gated v0 is answered** (Q-B and Q-C are partially answered and Q-E is open — see
`open-questions.md`). **Q-J passed live on 2026-07-26**: cold start, warm start and store-wipe
disaster recovery (`research/2026-07-26-qj-integration-test.md`), then the phone check on the
production stack. Envelope v1 is accepted and implemented, socket RPC + `safehouse-mcp` are shipped,
and the full chain is proven —
MCP tool call → unix socket → encrypted room → the human's Element X. The production homeserver
(tuwunel, federation off) runs on a dedicated always-on EC2 host (D15, executed 2026-07-27),
reachable only over the fleet's tailnet, TLS via Caddy DNS-01 (D14); the Studio is a pure fleet
worker again.

## Decisions already made (don't relitigate without reason)

See `decisions.md` for all nineteen (D1–D19) with rationale. The load-bearing ones:

- **Matrix, not a hand-rolled Signal clone.** Never hand-write crypto — vodozemac via
  matrix-rust-sdk. (D3)
- **Daemon per host, one device, keyless agents.** (D4)
- **Persistent client-SDK bot, not an appservice.** (D5)
- **License: Apache-2.0.** Build directly on matrix-rust-sdk; **do not depend on `mxlink`**. (D8)
- **The daemon is its OWN Matrix user** (`@safehoused:host`), never a device on the human's
  account. (D9)
- **It cross-signs itself. No human verification step.** (D10)
- **Homeserver: tuwunel ≥ v1.8.2**, federation off. (D12)
- **The daemon uses classic `/sync` (v2), not sliding sync.** (D13)

## Things that will bite you if you don't know them

1. **`EncryptionSettings` defaults are all wrong for us.** `auto_enable_cross_signing: true`,
   `auto_enable_backups: true`, `backup_download_strategy: OneShot` must be set explicitly. A daemon
   missing these would have **silently stopped working** when Element's "exclude insecure devices"
   rollout landed (~Oct 2026; now cleared — see `open-questions.md`).
2. **The recovery passphrase is required config, not `Option`.** It is the only headless path back
   after a crypto-store loss — bootstrap no-ops once a server-side identity exists.
3. **Pin `matrix-sdk` ≥ 0.19 (the workspace `Cargo.toml` requires `0.19`).** CVE-2026-45056 (to-device sender-binding, fixed 0.16.1) is directly
   in our threat model.
4. **Store passphrase and database directory are coupled.** Persist together, atomically. If the
   session blob is missing but the SQLite store exists, the store is undecryptable — purge and
   cold-start. A half-written state here is the most likely way to brick the daemon. `boot()`
   refuses such a store and leaves the purge to the operator, because it may hold room keys. The
   one store it removes itself is the one a first start created and then saved no session for (a
   refused login, an unreachable homeserver, an unwritable `session.json`), so fixing the cause
   and starting again works (#644). A first start that is killed mid-login (Ctrl-C, SIGTERM) still
   leaves its store behind, and the next start refuses it: delete `<state_dir>/store` by hand.
5. **Never copy code from `baibot`** (AGPL) — it would make safehoused AGPL virally. Reading it is
   clean; copying is not. `mxlink` is LGPL — also read-only for us. See D8's decision table.
6. **Never add a TCP listener or an in-process plugin ABI.** Security property *and* licensing
   invariant (D8).
7. **Budget 2–4 GB RAM for the homeserver**, not the 64–256 MB the old stack table claimed, and clamp
   the cache modifiers — defaults scale with core count.
8. **Flush room-key backup uploads before shutdown** — `Backups::wait_for_steady_state()`. Found
   live in Q-J: a key minted just before exit hadn't reached the server-side backup, and one message
   was permanently lost to the store wipe. Backup upload is a background task; treat an unflushed
   backup as not-yet-durable.
9. **The daemon vendors SQLite.** `safehoused/Cargo.toml` enables `matrix-sdk`'s `bundled-sqlite`
   feature. Cargo unifies `libsqlite3-sys` features, so the mailbox's direct `rusqlite` dependency
   also builds without `libsqlite3-dev` on Linux. Keep SQLite out of the shared SDK features so
   standalone `provision-host` builds skip it. Switching to plain `sqlite` would require adding
   `libsqlite3-dev` back to the README prerequisites.
10. **One process per `state_dir`, and the daemon enforces it (#309).** `run()` takes an exclusive
    `flock` on `<state_dir>/safehoused.lock` (`safehoused/src/state_lock.rs`) just before `boot()`
    and holds it until the process exits; a second start exits non-zero naming the directory.
    Anything new that opens the store, session, mailbox or socket goes *after* that call.
    Anything new that can be checked from the config file alone goes *before* it (#687), next to
    the persona, `[egress]`, `[transcribe]` and `[tts]` checks: a check that runs after `boot()`
    reports a typo only once the daemon has logged in, which on a first start registers a device
    and leaves a session and a store behind.
    `--print-config` and `--schema-version` take no lock. The file is never unlinked (the lock is
    on the inode), so one left behind by a crash is not a stale lock.
11. **Don't call `Room::leave()` (#760).** In matrix-sdk 0.19 it also leaves every predecessor of
    the room, so leaving an upgraded room took the daemon out of the older one as well.
    `leave::leave_and_forget` sends one `/leave` with retries disabled. The SDK's defaults retry
    a 429, a 5xx or any `M_LIMIT_EXCEEDED`. Boot cleanup (`reconcile_left_rooms`) calls only
    `leave::mark_left` and sends nothing.
    Moving a room to `Left` must clear the SDK's record of whose invite the daemon accepted.
    That record lets the inviter supply the room's older keys for a day. `leave::InviteMarkers`
    clears it through the crypto store shared with the client.
    Joins and leaves hold `leave::lock_room` from the request through the store update. Sync can
    still save a new invitation during either `/leave` or `/forget`. Both `mark_left` and the
    state store in `matrix_store.rs` check for it under the SDK's lock. The queued join needs
    those member events to identify the new inviter, and boot needs them to retry a failed join.

## Recommended first moves (in order)

### 1. ~~Q-J — the live integration test~~ ✅ DONE 2026-07-26, all steps pass, phone included
See `research/2026-07-26-qj-integration-test.md` and the phone-check addendum in
`open-questions.md` Q-J — Element X shows no reduced-trust indicator for the self-signed daemon.

### 2. ~~Q-F — design the envelope schema~~ ✅ DONE — accepted as `protocol/envelope-v1.md`

### 3. ~~Spike `safehoused` v0~~ ✅ DONE 2026-07-26 — `safehoused/` (workspace member)
Cold/warm/recovery boot, encrypted sqlite store, auto-join invites, sync v2, decrypts inbound and
prints to stdout, shutdown flushes room-key backup. Verified live: joined on invite from a second
user and decrypted a cross-user encrypted message. Refuses to run if the device fails to self-sign.

### 4. ~~Add the unix-socket RPC + envelope~~ ✅ DONE 2026-07-26
JSON-lines over `<state_dir>/safehoused.sock`: `hello` (persona gated by the config `personas`
allowlist, enforced in the daemon), `send` (daemon stamps `from`, renders envelope v1),
`create_room`, `add_to_space`, `list_rooms`, `read`, `check`, `invite` (#39), `leave` (#201), `react`/`redact`
(#220: an `m.annotation` reaction as the daemon's account, and redaction of the daemon's *own reactions*
only: an `m.reaction`, no `state_key`, own sender, else `not_own_reaction`. Never state, never messages,
since all personas share the account. `hello`/`status` advertise every op as `ops`), `reactions` (#252: an
event's reactions read back live from the relations API, decrypted, with an `undecryptable` count), `send_image` (an inline
base64 PNG/JPEG/WebP/GIF, at most 10 MiB, as an `m.image`, optionally a reply to an event; the caption
always carries `send`'s `<from> → <to> · image` header, D4's attribution), plus inbound push lines. **`safehouse-mcp`**
(workspace member) is the keyless stdio MCP shim over it — tools `safehouse_send` /
`safehouse_create_room` / `safehouse_add_to_space` / `safehouse_list_rooms` / `safehouse_read` /
`safehouse_check` / `safehouse_fetch_media` — plus the CLI subcommands `read` / `send` / `check` / `list-rooms` / `status` / `invite` / `leave` / `members` / `fetch-media` (`build_cli_op` in `safehouse-mcp/src/main.rs`) —
pulled forward from the v1 plan. Verified live end-to-end: MCP tool call → socket → encrypted room
→ phone, allowlist rejection included. Envelope §7's loop-back rule was refined during
implementation (own events dispatch to non-author personas; see the note in
`protocol/envelope-v1.md`).

**Space (`m.space`) support + name/alias addressing (#27).** `create_room` takes `space: true` to
make an `m.space` container (left unencrypted — a Space carries only `m.space.child`/`m.space.parent`
state, not messages, so D5's "encrypt every meaningful message" rationale doesn't apply; message
rooms are still encrypted), and `parent: "<space id/name/alias>"` to create a room already linked
under a Space in one call. If the room is created but a link write then fails (#303), the reply is
an error that still carries `room_id` and `parent_space` (`partial: true`, plus `link_error`), so the
caller finishes with `add_to_space` on those ids instead of creating a second room. `add_to_space` links an already-joined room into a Space and is idempotent
(re-linking is a no-op success — state events are keyed by (type, state_key), never duplicated).
`list_rooms` now reports `type` (`"space"`/`"room"`) and `parent_space` (the room id of the first
reciprocal parent from `Room::parent_spaces()`, else null) so a client can render/verify the
hierarchy. Room addressing on `send`/`read`/`create_room parent`/`add_to_space` accepts a joined
room's id, name, canonical alias, or alt alias; an **ambiguous** name/alias (matching more than one
joined room) is now an error rather than a silent first-match. Live Element X phone verification of
the rendered Space hierarchy (issue #27 AC #5) was completed 2026-07-29 (#36): the "2AM Fleet"
Space + "fleet-lounge" child render correctly on the phone with E2E intact, and both are left in
place as real fleet infrastructure. Two minor RPC quirks found during verification are tracked as
#57 (stale left room in `list_rooms`) and #58 (`resolve_room` can't see a just-created room until
the next sync).

**New-host onboarding via `invite` (#39).** The daemon already auto-accepted every invite
addressed to its own account (`on_invite`) — that half was never the gap. What was missing was a
way to *send* one without raw CS-API calls and a temporary device against an E2E account (the
foot-gun hit provisioning the fleet's second host, loom#3998). The `invite` op closes it:
`{"op": "invite", "room": "<id|name|alias>", "user": "@new-bot:server"}`, resolved through the same
`resolve_room` id/name/alias path as `send`/`read`, then `Room::invite_user_by_id`. Onboarding a new
host into an existing room is now one call from an already-onboarded host's socket — the new host's
daemon auto-joins on its next sync, cold-start included. The acceptance policy is now also
explicit and, optionally, restrictable: `invite_allowlist` in config (default `None`/unset —
accept-any, unchanged) limits which senders' invites `on_invite` will join.

**Leaving rooms: the `leave` op and `leave_when_alone` (#201, `safehoused/src/leave.rs`).** The
daemon used to have no way out of a room: when everyone else left, it stayed forever — re-syncing
the room, replaying its history at every boot, keeping that room's thread state alive, and telling
no agent the room was empty; getting it out meant logging in as the bot by hand. Two halves now
close that, sharing one exit path (`leave_and_forget` — leave *and* forget, because a
left-but-remembered room is the #57 stale-entry hazard: still replayed at boot, still addressable
over RPC). **`{"op": "leave", "room": "<id|name|alias>", "reason": "..."}`** resolves the room
through the usual `resolve_room` path and is gated by the one persona `hello` gate every op but
`status` passes (there is no per-op allowlist in this protocol — "gated like `invite`" means that
gate). `room` is mandatory: the "sole joined room" shorthand is not offered for a destructive op.
Mirrored as the operator CLI `safehouse-mcp leave --room … [--reason …]` and, like `invite`,
deliberately **not** an MCP tool. **`leave_when_alone`** (config, default `false` — unchanged
behavior) adds the automatic half: an `m.room.member` handler records when the daemon becomes a
room's last joined member, stamped with the *event's* `origin_server_ts`, and a 60s enforcer leaves
rooms whose alone run has outlived a 10-minute grace period, logging `safehoused: leaving <room>
(alone since <ts>)`. The grace is what makes a leave-and-rejoin safe; the enforcer re-derives
membership before acting rather than trusting the stamp. It also runs once at boot (before the
thread replay), reading the room's own newest leave event, so a room that emptied while the daemon
was down is left immediately instead of waiting the window out from startup. Never auto-left: a room
with a pending invite (the operator is mid-setup) and a server-notices room — detected by the spec's
`m.server_notice` room tag, with a failed tag read deliberately answering "yes, it might be" (the
notices room is the account's only admin channel; the cost of being wrong the other way is one
`leave` op). The decision core (grace, reset, last-member test, tag test) is unit-tested without a
homeserver; the live behaviors are listed as manual verification on #201.

**Forward-compatible envelope types (#95, D19).** An envelope `type` this build doesn't know is
**degraded to `chat` and delivered**, on ingest *and* on an agent's own `send` — the send path used
to refuse it, which is the one outcome that actually loses the message (`loom` shipped a `digest`
type before any `safehoused` knew it, and the room silently stopped carrying that class of message
while both sides reported the link healthy). `digest` is now a first-class type; the degrade is
implemented once in `envelope::degrade_unknown_type`. The caller is told **in band** — the `send`
reply always carries `type` (what actually went on the wire) plus `degraded_from` when that differs
from what was requested — because the other two signals don't reach it: the once-per-type warning
goes to *safehoused's* stderr, and the `known_types` advertised on `hello`/`status` only helps a
caller that diffs it at handshake. The warn-once tracker is bounded (64 distinct types per process,
each clamped to 64 bytes): `type` is unvalidated remote input, so an unbounded tracker keyed on it
is both a memory and a log-flood lever. Note the ingest side was **not** previously broken — it did
no type check at all and passed unknown types through intact, so the ingest degrade trades a little
fidelity for §4/§9 conformance. All of this is additive per §9 — no `v` bump.

### 5. ~~Per-agent mailbox + `safehouse_check` (D16/D17)~~ ✅ DONE 2026-07-26
Per-persona durable mailbox in `safehoused` (`mailbox.rs`), populated from the same synced room
timeline that drives live dispatch (`on_message`) — a broadcast (`to: "*"`) fans out to every
registered persona, a direct `to:` lands only in that persona's mailbox, own-host loop-back still
skips only the authoring persona. Read cursors persist in sqlite (`<state_dir>/mailbox.sqlite3`),
so an agent that was away for N messages — including across a daemon restart mid-gap — gets all N,
oldest first, with none skipped or repeated. Each reply is bounded (#188/#190: at most 200 rows by
default or an explicit `limit` up to 1000, and ~64 KiB of envelopes), so a large backlog takes several
calls — the reply's `more_available`/`remaining` say when to call again — and once drained the next
check returns nothing. The one gap those signals cannot describe is mail the per-persona retention
cap (#60, newest 5,000 unread) evicted before the check: since #321 the reply also carries
`evicted_unread`, a per-persona count of those rows — nonzero means the mailbox is incomplete and the
agent should consult room history. A peek reports the count without clearing it; the consuming check
that advances the cursor reports and clears it. Counting starts at zero on upgrade (only future
evictions are counted). Contract: envelope-v1 §7d. `safehouse_check` supports `peek` (no-advance) and `limit`. The envelope's advisory `wake` field is stamped when a sender
supplies it (`safehouse_send`'s new `wake` argument) and round-trips through into `check` output
unchanged, per D16 (the daemon never acts on it — only optional external wakers would).

**Mailbox cleanup (#538).** Each delivery drops the persona's read mail and applies the retention
cap in the transaction that files the new row: one commit per persona, not two. A cleanup that fails
must not cost the message, because the callers log a delivery error and carry on and the routing
position then passes the event. So when the cleanup or the shared commit fails, `file_row` commits
the row again on its own and still returns the cleanup's error. Keep that fallback: a savepoint
around the cleanup does not survive an error on which SQLite rolls back the whole transaction (a
full disk, an I/O error).

**Warm-start catch-up (#302).** `boot` has to sync once before the daemon can register a handler
(the mailbox and the rest are built from a booted client), and matrix-sdk only hands a sync response
to the handlers registered at that moment — so everything sent while the daemon was down, which is
exactly what that first response carries, used to reach the room and no mailbox. `initial_sync` now
keeps that response's timeline events when it resumed from a saved sync position, and
`start_routing` runs them through `on_message` / `on_redaction` (whole: threads, §7 addressing,
mailbox, egress, acks) after the handlers are registered and before the RPC socket and the live
loop exist. The boot thread replay stops where the batch begins, so each event still meets the
thread state of its own moment. Two things keep a redaction sent during the downtime from changing
that: the mailbox store records which persona each thread last addressed (`thread_targets`: ids and
a persona name, no content), and the replay uses it for an event whose content history no longer
has — otherwise an un-tokened reply under a since-redacted `@persona` message would be broadcast;
and the egress publisher starts only after the batch is routed, so an overdue completion that the
batch retracts is never published. A first sync with **no** saved position (cold start) is a page of
room history, not a catch-up, and is still not delivered — that would re-file consumed mail.

**Replay cutoff while paging (#724).** That replay reads history newest first, so
`collect_recent_events` takes the IDs still to be routed (the batch and the voice queue) and lets
go of everything it holds each time one of them turns up: what it has read so far is newer. Only
the events older than all of them are kept and replayed, instead of the whole window being held for
the caller to truncate. An event dropped this way still counts toward the 500-event window;
counting only what is kept would page further back and could restore a stale route.

**Quiet restart (#486).** `boot` waits on that first sync before the RPC socket is served, so a
resumed first sync asks for `timeout=0`. With nothing missed, the homeserver would otherwise hold it
for the SDK's default 30 s long poll (`ignore_timeout_on_first_sync` does not apply to `sync_once`).
The SDK adds the sync timeout to its 30 s request deadline, so that one request now has 30 s to
complete rather than 60. A cold start, which downloads full room state and is answered at once
anyway, and the live loop keep the default.

**Limited timelines (#325).** Boot and live sync both page backward from a joined room's
`prev_batch` to its last processed event ID in the mailbox database. Recovered events are
delivered oldest first, ahead of the response. A room's first timeline establishes its position
without filing history.

**A stop part way through a response (#363).** matrix-sdk saves the sync position before the
daemon routes the response, so the next run's first sync starts after events that may never have
been routed, in a timeline that need not be `limited`. The routing position therefore advances
after each event (except on a cold start), and a warm boot pages **every** known joined room with a
position back to it, including rooms the first response leaves out (paged from the response's
`next_batch`). This costs at least one `/messages` request per such room at boot. The same ten-page
bound and `unfilled_sync_gaps` count apply. The event in flight at the stop is routed again: the
`filed` table, written in the same transaction as each mailbox row, keeps it from being filed
twice even after the row was consumed and collected, but its live push, egress call,
unknown-persona ack, transcript notice and transcription can repeat. Not covered: a room with no
saved position (joined since the last completed response, stopped before its first event was
routed), and a room the interrupted response reported as left.

**Events behind a voice note (#389)** are committed to the mailbox database's `deferred` table
before the position passes them, so for them "routed" means "filed or queued". `filed` rows of a
queued event survive position writes.

**Membership bounds mail.** The daemon's own `m.room.member` transitions in a timeline decide what
was sent to it: nothing before a join or between a leave and a rejoin is filed, though it still
seeds §5.2 thread state. A room joined since the last sync pages back to the join instead of to a
stored position. A position that cannot be read or saved affects only its room, and is counted in
`unfilled_sync_gaps`; after a failed save, a restart may redeliver that room's mail.

If ten history pages or a paging error leave the boundary unknown, the
daemon delivers the response, logs the room ID, and increments `status.unfilled_sync_gaps`.
The same applies to a truncated response for a previously synced room with no marker after upgrade.

**Late room keys (#377).** An event that cannot be decrypted is kept, still encrypted, in the
mailbox database and tried again after every sync response, across restarts. Once it decrypts it
goes through the normal delivery path, behind any newer mail already filed. It is dropped if it is
redacted, if the daemon leaves the room, after 7 days, or when more than 500 are waiting.
`status.undecryptable_waiting` is the number still waiting.

**Redaction notifications (#229).** A synced `m.room.redaction` now also files a durable deletion
notification into *every* local persona's mailbox — regardless of egress config or room allowlists,
and including redactions by the daemon's own account — so an archive-keeping client draining its
mailbox can remove exactly the identified entry. The `check` entry carries the redaction event's
own `room_id`/`event_id`/`sender` plus an explicit `redaction.redacts` target (extracted from both
pre-v11 top-level `redacts` and v11+ `content.redacts`; a missing/malformed target ⇒ no
notification). The stored `envelope` is a daemon-synthesized `chat` from the reserved `safehouse`
persona — local control data, not a wire type; the contract and client rules are envelope-v1 §7b:
treat as control data (remove the archived `(room_id, redacts)` entry, unknown target = no-op,
never reply as chat), and a missing or undecryptable message is *never* a deletion signal. Delivery
is deduplicated per persona (re-observation never double-files), survives restarts, and counts
toward the mailbox's row/byte budgets. Carried by `check`/`safehouse_check` only — never live
push, never `read`. Egress retraction (#30) is unchanged and independent: the mailbox delivery runs
first, and a failure in either half is logged without suppressing the other.

### 6. Wire one real agent and retire the copy-paste relay.
Start with the two-project handoff use case that motivated all this: one agent writing a long-form document, another holding the facts it needs, today bridged by a human copy-pasting.

### 7. ~~Public completion feed (#28 chain)~~ ✅ DONE 2026-07-29
Envelope v1 has a `completion` `type` + `completion-v1` `meta` (`protocol/envelope-v1.md` §4a, D18)
that round-trips through `safehoused` and degrades to `chat` when `meta` doesn't validate (#29). The
allowlist/redaction/delay-buffer publisher (#30, `safehoused/src/egress.rs`) and the outbound HTTP
transport (#31) both shipped: off by default, per-room opt-in, mandatory redaction, a delay buffer
with edit/redaction-triggered retraction, and a strictly-outbound sink (`sink_url` — a `POST`, with
bounded exponential-backoff retry on `5xx`/network errors and no retry on `4xx` — or the original
`sink_path` local JSON-lines file for backward compatibility). See `design.md` §4.1.2 for the full
shape and the D8 compliance note (never a listening socket).

### 8. ~~Voice notes become text (#200)~~ ✅ DONE
`safehoused/src/transcribe.rs` — an **opt-in** `[transcribe]` config block. An `m.audio` event's
Matrix `body` is the file name, so an agent used to get "Voice message.ogg"; the daemon now
downloads and decrypts the attachment (it holds the room keys — nothing else can) and rewrites the
body to `🎙 (voice note, 0:42) <transcript>` *before* `envelope::from_event_json` runs, so §5
synthesis, §7 routing, the mailbox and egress all stay unaware that audio exists. **Local
subprocess only** — the audio arrived E2E encrypted and a hosted API would undo that, so
`command[0]` must be an absolute local path and the module opens no socket of its own. Bounded by
`max_bytes`, `max_seconds`, `timeout_seconds`, and a daemon-wide single-flight slot — with two
caveats: `max_bytes`'s pre-download check relies on sender-controlled `info.size` (omit/understate
it and the real memory bound is the homeserver's upload limit, as matrix-sdk (last verified on 0.18; not re-checked on 0.19) can't stream or
cap downloads). The command's stdout is bounded as well (#739): the first 1 MiB is kept and the rest
is read and discarded, so runaway output cannot grow the daemon's memory and the command still runs
to its own exit. Since #389 transcription runs in its own task (`deferred.rs`): only the note's room
waits, in a durable `deferred` queue in the mailbox database, for up to ~3x `timeout_seconds`
(download, slot wait, subprocess are sequential); live notes run one at a time and the #231
backfill yields to them. Every failure falls back to the file name plus a visible reason. Optional
`post_transcript` echoes the transcript into the room as a threaded `m.notice` addressed at the
sender (so it reaches no agent mailbox). Design rationale: `design.md` §4.1.3; config:
`safehoused/example-config.toml`. **Not yet measured on real hardware** — the `base.en` vs
`small.en` latency recommendation in the example config is reasoned, not benchmarked. **#231:** each final outcome (a transcript, or a failure no retry can
change: over a cap, undecodable audio) is also stored, encrypted, per event id
(`safehoused/src/transcripts.rs`), so `read` returns the transcript for an `m.audio` row; transient
failures are not stored and are retried by a later `read`. Old notes are backfilled in the
background, at most `backfill_per_read` (default 2) per `read`, at lower priority than live notes: a
live note cancels a running backfill, so the backfill never delays a live note. **#707:**
`max_seconds` is compared with `info.duration` to the millisecond (`Transcriber::plan`); rounding to
the second is for display only. The command's `{max_seconds}`/`{max_millis}` placeholders always
stand for the configured cap, so they are expanded once, in `Transcriber::open`.

### 9. ~~Text replies become voice (#277)~~ ✅ DONE
`safehoused/src/tts.rs` — an **opt-in** `[tts]` config block, the reverse of #200: an agent's text
reply is synthesized by a **local subprocess** (`command[0]` an absolute path; plain spoken text —
Markdown stripped, cut at `max_chars` — on stdin) and posted as an MSC3245 voice message, encrypted
like any attachment. **Text first, always:** `send` posts the text envelope *before* synthesis
starts, so a missing engine, crash, timeout, or upload failure can only ever cost the audio — the
reply stays `ok: true` with the text `event_id` plus `audio_error` (or `audio_event_id` on success).
**When to speak** is `"speak": true|false` on `send` (an override, honoured for any type), else
`tts.when`: `"voice_reply"` (default — only when the message being answered was a voice note, tracked
in `ThreadState` per thread and per Matrix user on the main timeline from non-own events),
`"explicit"`, or `"always"` (every `chat`). No separate `send_audio` op — agents hold no engines.
Bounded by `max_chars`, `timeout_seconds` (three sequential stages: slot wait, subprocess, upload —
so a speaking send answers within ~3x it), `max_bytes` (enforced while reading), and the same
single-flight, kill-the-whole-process-group discipline as the transcriber (`transcribe::Running`).
Every voice reply carries `org.safehouse.tts`, and `on_message` returns early for it and `read`
never backfills it — on this host and on peer daemons — so the bot's own speech is never
"delivered" as a message or transcribed back. Design rationale: `design.md` §4.1.4; config:
`safehoused/example-config.toml` (piper + ffmpeg wrapper). **Not benchmarked on a small host** —
measure `piper` on your own hardware before trusting `timeout_seconds = 30`; the live
playback check in [#278](https://github.com/2AMLogic/safehouse/issues/278) should also record
whether Element X displays a nonzero duration for a playable Opus reply. Schema bump 6 → 7.

## Deferred, with a deadline
- ~~**D11 — CLA vs. DCO.**~~ ✅ Decided 2026-07-26: **DCO** (`CONTRIBUTING.md`, D11).
- **Claude Code Channels push-wake** remains a **v1** item. `safehouse-mcp` covers the tools story
  today (`safehouse_check` for durable pull-model delivery, D17); Channels is the sanctioned *wake*
  mechanism — still a research preview with a changeable protocol contract, so still off the
  critical path.

## Housekeeping
- **One-command host installer (#40):** `scripts/install.sh` brings a new host into the fleet with no
  manual Matrix steps — builds `safehoused` and the `safehouse-mcp` shim into `~/.local/bin`,
  prompts for homeserver + bot creds + recovery passphrase (generates the store passphrase),
  writes a `0600` config, verifies the first boot against the daemon's own cold-start path,
  registers a supervised service (launchd on macOS / `systemd --user` on Linux), and prints the
  loom-daemon handoff block. Pure host orchestration — zero Matrix logic; the
  login/cross-sign/recovery it "does" is just the daemon's `boot`. Bot-account creation on the
  homeserver stays an admin action (non-goal; the script points at the #25 docs).
- **Config secrets (#215, `safehoused/src/config_secrets.rs`):** a host's `config.toml` holds four
  cleartext secrets: `password`, `store_passphrase`, `recovery_passphrase`, and the ingest key that
  rides in `[egress].sink_url`'s query string. Each can instead be a `<name>_file` reference, read
  once at boot before any homeserver I/O. One trailing newline is stripped, and a file that is
  missing, empty, or group/world-accessible refuses the boot. Exactly one of each pair must be set.
  This was schema bump 5 → 6. **Never `cat`/`grep` a config into a transcript**; use
  `safehoused --print-config` (redacts by key name incl. `passphrase`, by value, and inside URLs;
  `--no-redact` to opt out). The secret-field list is `SECRET_FIELDS` next to `Config`. A unit test
  fails if a secret-looking field is added without it, and `Config` deliberately has no `Debug`.
  Config parse errors no longer echo the offending line, and egress transport errors log the sink
  URL redacted (reqwest's error text used to carry the full URL). A parse error gives the line and
  column, the kind of error and what the field accepts, with the value cut out whole (#638): a
  quote or backtick inside the value used to end the redaction early. So a type error reads
  `invalid type, expected a sequence` and no longer says what type it found.
  `<state_dir>/session.json` holds the access token in cleartext, so it is a secret on disk too.
  Still open: Matrix access-token auth instead of a password (Ask 1b on #215). It needs a spike
  first, because the cold start relies on `AuthData::Password` for the headless cross-signing
  bootstrap (D10).
- **Owner-only state (#310, `safehoused/src/state_dir.rs`):** the daemon no longer depends on who
  created `state_dir`. At every boot, before the store is opened, it creates the directory `0700`,
  removes group/other access from an existing one and from an existing `session.json`, and logs
  one line per mode it changed. A mode it cannot change (it does not own the path) is a warning
  and the boot continues. A cold start writes `session.json` through a temp file created `0600`
  before the token goes in. Deliberately **not** a process `umask`: that would also change a
  shared `socket_path` and the egress `sink_path` file. The store, mailbox and egress databases
  rely on the directory's mode, so a `mailbox_path` configured outside `state_dir` is not covered.
- **EC2 homeserver backups (#23, done 2026-07-29):** DLM policy `policy-08f914ca7a876a175`
  (us-west-2) snapshots the homeserver root volume daily at 09:00 UTC, 7-day retention, targeted
  by the volume tag `Backup=safehouse-homeserver`. Restore path live-tested once: volume from
  snapshot → attach to the instance → copy of `/var/lib/tuwunel` boots a second tuwunel on
  port 8009 → password login succeeds. Full runbook in the closing comment on #23. Note: a volume
  freshly created from a snapshot lazy-loads blocks from S3 — first reads are slow; that's normal.
- **Public since 2026-07-26:** https://github.com/rjwalters/safehouse (Apache-2.0; the DCO
  sign-off requirement was removed 2026-12-02, see `CONTRIBUTING.md` and D11).
- Provenance for every decision lives in `research/` — eight passes, all 2026-07-26.
- Reference source (baibot, rust-mxlink, matrix-rust-sdk, tuwunel, continuwuity) was cloned to a
  scratchpad during research; re-clone as needed. Remember: read, don't copy.
