//! Per-persona mailbox (D16/D17) — the pull-model delivery primitive.
//!
//! `safehoused` never spawns, wakes, or push-notifies an agent (D16). Instead,
//! for each registered persona it keeps a durable mailbox: the envelopes
//! addressed to that persona (`to: <persona>` or `to: "*"`), populated from
//! the same synced room timeline that already drives live dispatch
//! (`on_message` in `main.rs`). An agent calls the `check` RPC op (surfaced as
//! the `safehouse_check` MCP tool) on its own cadence and gets exactly what it
//! missed, whether or not it was ever connected.
//!
//! **This is a derived view, not a second source of truth (D6).** Every row
//! here is reconstructible from the room: if this database were deleted, a
//! fresh mailbox would repopulate correctly as the daemon resyncs (matrix-sdk
//! persists its own sync position; the first response after a restart is
//! consumed by `boot` before any handler exists and is routed here right
//! after). The SDK saves that position *before* the daemon routes the
//! response, so it does not say what was processed. `routing_positions` does:
//! the newest timeline event ID routed in each room, advanced after every
//! event. When /sync skips older events (#325), or a restart finds a room
//! behind because the daemon stopped mid-response (#363), that ID bounds how
//! far back to read (`timeline.rs`).
//!
//! The event being routed at a stop is routed again. `filed` records each
//! (room, event, persona) delivery in the same transaction as its mailbox
//! row, so the repeat files nothing even if the row has since been consumed
//! and collected. A room's records are dropped when its position advances,
//! except those of events still queued behind a voice note.
//!
//! **Queued events (#389)** wait here, decrypted, behind a voice note that is
//! being transcribed (`deferred.rs`). The routing position may pass them:
//! a restart routes them from this queue, not from room history.
//!
//! **Thread targets (#302)** are also kept here, and only
//! because a redaction takes them out of the room: which persona a thread
//! last addressed (§5.2), with the id of the event that said so and nothing
//! of its content. The boot thread replay reads the room first and falls
//! back to this record only for an event whose content has been redacted
//! (see [`Mailbox::record_thread_target`]).
//!
//! **Undecryptable events (#377)** wait here, still encrypted, for a room key
//! that arrives after the message did (see [`Mailbox::keep_undecryptable`]).
//!
//! **Storage is bounded, not unbounded (#60).** Being a derived/rebuildable
//! view (above) means it is always safe for `safehoused` to be *lossy* about
//! what it retains locally — the room, not the mailbox, is the durable
//! record. Two policies keep a persona's mailbox from growing without bound
//! when nothing ever consumes it:
//!
//! 1. **Ephemeral coordination broadcasts are never persisted per-persona**
//!    (see [`is_ephemeral_body`]). A `to: "*"` broadcast whose `body` is a
//!    JSON object carrying the [`EPHEMERAL_BODY_MARKER`] key is a live
//!    coordination heartbeat (e.g. loom-daemon's cross-host claim
//!    advertisement, re-published every ~30s per in-flight issue) — a stale
//!    copy has negative value to an agent that checks in after the fact, so
//!    it is dropped at `deliver()` rather than fanned out into every local
//!    persona's mailbox. Live delivery to a *connected* socket
//!    (`Registry::dispatch`) is unaffected — this only changes what gets
//!    durably stored for later pickup.
//! 2. **Per-persona retention is capped** (see [`gc_persona`]): every
//!    `deliver()` also, in the transaction that files the row (#538),
//!    (a) drops rows the persona has already consumed
//!    (`seq <= cursor` — dead weight, `check` never returns them again
//!    regardless of retention) and (b) caps the remaining unconsumed backlog
//!    at [`MAX_UNCONSUMED_PER_PERSONA`], dropping the oldest excess. A
//!    persona with a live, regularly-advancing cursor never approaches the
//!    cap in practice, so this only bites a mailbox nobody has ever consumed
//!    from. An eviction is a real loss to a returning agent, though — the
//!    room is the durable record, but the agent has no way to know it should
//!    look there — so every over-cap drop is counted per persona in the
//!    `evicted` table and reported on `check` replies as `evicted_unread`
//!    (#321); see [`Mailbox::check_bounded`] for the peek/consume rules.
//!
//! **Redaction notifications (#229).** Besides ordinary mail, the mailbox
//! carries durable deletion signals: every observed `m.room.redaction` is
//! filed into every local persona's mailbox as a row whose explicit
//! [`RedactionMeta`] names the target event (`redacts`), so an archive-keeping
//! client draining its mailbox with `check` can remove exactly the identified
//! entry. These rows use the same table, cursor, ordering, row/byte caps, and
//! GC as ordinary mail; they differ only in being deduplicated per persona
//! (one row per redaction event id, via a partial unique index) and in never
//! being eligible for the #60 ephemeral filter (see
//! [`Mailbox::deliver_redaction`]). A missing or undecryptable message is
//! never a deletion signal — only these explicit rows are.

use std::{collections::HashSet, path::Path};

use anyhow::{Context, Result};
use rusqlite::{params, types::ValueRef, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::{
    envelope::{Envelope, MatrixMeta},
    sqlite::add_column_if_missing,
};

/// JSON object key that marks a `body` payload as an ephemeral coordination
/// broadcast rather than agent-facing content — e.g. loom-daemon's
/// cross-host claim-advertisement heartbeat (`peer_claims.rs`'s
/// `PEER_CLAIM_MARKER`), which rides a `to: "*"` `task` envelope and is
/// re-published on a short interval for as long as an issue is in flight. A
/// message matching this marker is never written into any persona's mailbox
/// (see [`is_ephemeral_body`]) — `safehoused` is a generic protocol daemon
/// and does not otherwise interpret `body`; this is a narrow, documented
/// storage-policy exception motivated by #60 (studio's mailbox held 208k+
/// rows, 92% of which were stale claim heartbeats with an empty `cursors`
/// table), not a protocol change.
const EPHEMERAL_BODY_MARKER: &str = "loom_claim";

/// Cap on how many *unconsumed* rows (`seq` greater than the persona's
/// cursor) a single persona's mailbox may hold. Chosen generously above any
/// plausible legitimate backlog for a persona that checks in at all, while
/// still bounding worst-case storage for one that never does (#60).
const MAX_UNCONSUMED_PER_PERSONA: i64 = 5_000;

/// Default cap on how many envelopes a single [`Mailbox::check`] call returns
/// when the caller doesn't pass an explicit `limit` (#188). This is a
/// *response-size* bound, distinct from [`MAX_UNCONSUMED_PER_PERSONA`]'s
/// *storage* bound above: a persona with a stale cursor in a busy broadcast
/// room can legitimately have thousands of unconsumed rows on disk, but
/// handing all of them back in one `safehouse_check` reply produces a
/// multi-megabyte payload no bounded-context MCP client (an LLM agent) can
/// consume — the one tool this substrate exists to make reliable for agents
/// becomes unusable for exactly the caller who most needs it (a first/
/// returning agent in an active room). A caller that wants more than this in
/// one shot still can — pass an explicit `limit` (`check`'s cap on an
/// explicit value is 1000, set in `rpc.rs`) — this only bounds the *unset*
/// case. `more_available`/`remaining` in [`MailboxCheckResult`] tell the
/// caller when a cap (default or explicit) left unread rows behind, so it can
/// call again with a smaller/larger `limit` as needed instead of discovering
/// the truncation only by counting.
pub(crate) const DEFAULT_CHECK_LIMIT: u32 = 200;

/// [`Mailbox::check_bounded`]'s page: the rows of persona `?1` past `seq`
/// `?2`, oldest first, at most `?3` of them.
const CHECK_PAGE_SQL: &str =
    "SELECT seq, room_id, event_id, sender, envelope, matrix, redacts FROM messages \
     WHERE persona = ?1 AND seq > ?2 ORDER BY seq ASC LIMIT ?3";

/// Size budget, in bytes, on the envelopes a single [`Mailbox::check`] call
/// returns (#190) — applied *in addition to* the row cap
/// ([`DEFAULT_CHECK_LIMIT`] or an explicit `limit`), whichever bites first.
///
/// The row cap is only a proxy for what actually breaks a bounded MCP
/// client: the reply's *size*. #188's repro measured ~619 chars/envelope in a
/// busy room, so 200 of those is ~124K chars (~31K tokens at ~4 chars/token)
/// — over Claude Code's default 25K-token `MAX_MCP_OUTPUT_TOKENS`. 64 KiB
/// keeps a reply under ~22K tokens even at a pessimistic ~3 chars/token for
/// JSON-heavy text, leaving headroom for the reply's own framing and for
/// clients with somewhat smaller budgets. Each entry's cost is estimated by
/// [`entry_cost`] (stored envelope JSON + routing fields + a fixed allowance
/// for keys/pretty-printing), so this is an approximate bound on the
/// rendered reply, not an exact byte count.
///
/// The budget never drops mail: at least one envelope is always returned (a
/// single envelope larger than the budget comes back alone rather than
/// wedging the mailbox), the cursor only advances past what was returned, and
/// a budget-triggered truncation is reported through the same
/// `more_available`/`remaining` signal as a row-cap truncation.
pub(crate) const DEFAULT_CHECK_BYTE_BUDGET: usize = 64 * 1024;

/// Fixed per-entry allowance for what [`entry_cost`] can't see from the raw
/// stored strings: the `room_id`/`event_id`/`sender`/`envelope` keys, JSON
/// punctuation, and the indentation the MCP shim adds when it pretty-prints
/// the reply (`serde_json::to_string_pretty`) — each envelope field lands on
/// its own indented line there. Measured at ~154 bytes for a typical
/// five-field envelope (`v`/`from`/`to`/`type`/`body`); 192 leaves room for
/// the optional `task_id`/`wake` fields while keeping a default-cap reply of
/// 200 short envelopes (~50 KB rendered) under the budget, so #188's row cap
/// remains the binding bound for ordinary chat traffic.
const ENTRY_OVERHEAD_BYTES: usize = 192;

/// Estimated contribution of one mailbox row to a `check` reply, for
/// [`DEFAULT_CHECK_BYTE_BUDGET`] accounting.
fn entry_cost(room_id: &str, event_id: &str, sender: &str, envelope_json: &str) -> usize {
    room_id.len() + event_id.len() + sender.len() + envelope_json.len() + ENTRY_OVERHEAD_BYTES
}

/// True when `body` parses as a JSON object carrying [`EPHEMERAL_BODY_MARKER`]
/// as a top-level key. Anything that isn't valid JSON, or is JSON but not an
/// object, or is an object without the marker, is never ephemeral — plain
/// prose `body` (the overwhelming common case) fails the `serde_json::from_str`
/// parse immediately and this is a cheap no-op.
fn is_ephemeral_body(body: &str) -> bool {
    matches!(
        serde_json::from_str::<serde_json::Value>(body),
        Ok(serde_json::Value::Object(map)) if map.contains_key(EPHEMERAL_BODY_MARKER)
    )
}

const READ_CURSOR_SQL: &str = "SELECT seq FROM cursors WHERE persona = ?1";

/// The last sequence read by `persona`, or zero if it has no cursor yet.
fn read_cursor(conn: &Connection, persona: &str) -> rusqlite::Result<i64> {
    let mut stmt = conn.prepare_cached(READ_CURSOR_SQL)?;
    Ok(stmt
        .query_row([persona], |row| row.get(0))
        .optional()?
        .unwrap_or(0))
}

/// [`gc_persona`] step 1: drop the rows of persona `?1` at or below its read
/// cursor `?2`.
const DROP_CONSUMED_SQL: &str = "DELETE FROM messages WHERE persona = ?1 AND seq <= ?2";

/// [`gc_persona`] step 2: drop every row of persona `?1` but its newest `?2`.
///
/// #434: one cutoff, not a list of rows to keep. The newest row outside the
/// cap and everything older go; with no such row the cutoff is NULL and
/// nothing does. A negative cap is no cap, as it was for `LIMIT`.
const CAP_UNCONSUMED_SQL: &str =
    "DELETE FROM messages WHERE persona = ?1 AND ?2 >= 0 AND seq <= ( \
         SELECT seq FROM messages WHERE persona = ?1 \
         ORDER BY seq DESC LIMIT 1 OFFSET ?2 \
     )";

/// Bound `persona`'s mailbox (#60) and commit `tx`, the transaction that has
/// just filed a row for it — one commit for a delivery and its cleanup, not
/// a second one to drop mail the persona has read (#538):
///
/// 1. Delete rows already covered by `persona`'s read cursor (`seq <=
///    cursor`) — `check` never returns them again regardless of retention,
///    so keeping them around is pure dead weight. A persona with no cursor
///    yet (never checked in) has nothing deleted by this step.
/// 2. Cap the remaining (unconsumed) rows at `cap`, deleting the oldest
///    excess first. A persona whose cursor advances promptly never
///    accumulates more than a handful of unconsumed rows, so this step is a
///    no-op for a live consumer — it only bites a mailbox nobody has ever
///    drained.
///
/// Step 2 is the one lossy operation on unread mail, so the number of rows
/// it drops is added to `persona`'s pending count in the `evicted` table
/// (#321) — in the same transaction as the delete, so an eviction can never
/// happen uncounted — and surfaced as `evicted_unread` by [`Mailbox::check`]
/// until a consuming check or an `ack` acknowledges it. Rows dropped by step 1 were
/// already read and are not a loss.
///
/// On an error `tx` is rolled back, with everything else in it: no part of a
/// cleanup is committed without the rest. [`Mailbox::file_row`] covers for
/// the delivery that goes with it.
///
/// Any rows actually dropped are logged (`safehoused: mailbox GC …`) so the
/// bounded-retention behavior is observable in operation, not just inferred
/// from a static row count — once the commit has gone through, and not
/// before.
fn gc_persona(tx: Transaction<'_>, persona: &str, cap: i64) -> Result<()> {
    let cursor = read_cursor(&tx, persona).context("reading mailbox cursor for gc")?;

    let consumed_dropped = tx
        .prepare_cached(DROP_CONSUMED_SQL)
        .and_then(|mut stmt| stmt.execute(params![persona, cursor]))
        .context("dropping consumed mailbox rows")?;

    let capped_dropped = tx
        .prepare_cached(CAP_UNCONSUMED_SQL)
        .and_then(|mut stmt| stmt.execute(params![persona, cap]))
        .context("capping unconsumed mailbox backlog")?;

    if capped_dropped > 0 {
        tx.execute(
            "INSERT INTO evicted (persona, unread) VALUES (?1, ?2) \
             ON CONFLICT(persona) DO UPDATE SET unread = unread + excluded.unread",
            params![persona, capped_dropped as i64],
        )
        .context("counting evicted unread mailbox rows")?;
    }
    tx.commit()
        .context("committing mailbox delivery with its gc")?;

    if consumed_dropped > 0 || capped_dropped > 0 {
        println!(
            "safehoused: mailbox GC for persona {persona:?}: dropped {consumed_dropped} \
             consumed row(s), {capped_dropped} over-cap row(s) (cap {cap})"
        );
    }
    Ok(())
}

/// Note that `event_id` is being filed for `persona`; `false` if it already
/// was since the room's routing position last advanced (#363).
fn mark_filed(conn: &Connection, persona: &str, room_id: &str, event_id: &str) -> Result<bool> {
    let added = conn
        .execute(
            "INSERT OR IGNORE INTO filed (room_id, event_id, persona) VALUES (?1, ?2, ?3)",
            params![room_id, event_id, persona],
        )
        .context("recording mailbox delivery")?;
    Ok(added > 0)
}

/// Begin filing `row` for `persona`: its delivery record and the row, in a
/// transaction the caller commits. `None`, with nothing written, if the
/// event was already filed for `persona`. Once the room advances and clears
/// `filed`, the partial unique index still suppresses duplicate redactions.
/// Other insert errors must reach the caller.
fn begin_delivery<'conn>(
    conn: &'conn Connection,
    persona: &str,
    row: &MailboxRow<'_>,
) -> Result<Option<Transaction<'conn>>> {
    let tx = conn
        .unchecked_transaction()
        .context("beginning mailbox delivery transaction")?;
    if !mark_filed(&tx, persona, row.room_id, row.event_id)? {
        return Ok(None);
    }
    tx.execute(
        "INSERT INTO messages (persona, room_id, event_id, sender, envelope, matrix, redacts) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) \
         ON CONFLICT(persona, event_id) WHERE redacts IS NOT NULL DO NOTHING",
        params![
            persona,
            row.room_id,
            row.event_id,
            row.sender,
            row.envelope,
            row.matrix,
            row.redacts
        ],
    )
    .context("inserting mailbox row")?;
    Ok(Some(tx))
}

/// Move `persona`'s cursor up to `seq` and clear evictions up to the running
/// total `evicted_total` (#321, #364), in one transaction, so a restart can
/// never land between "mail consumed" and "loss acknowledged". Neither value
/// ever moves backward. Returns whether the cursor moved.
fn acknowledge(conn: &Connection, persona: &str, seq: i64, evicted_total: i64) -> Result<bool> {
    let tx = conn
        .unchecked_transaction()
        .context("beginning mailbox cursor transaction")?;
    let moved = tx
        .execute(
            "INSERT INTO cursors (persona, seq) VALUES (?1, ?2) \
             ON CONFLICT(persona) DO UPDATE SET seq = excluded.seq \
             WHERE excluded.seq > cursors.seq",
            params![persona, seq],
        )
        .context("advancing mailbox cursor")?;
    tx.execute(
        "UPDATE evicted SET \
             acked = acked + MIN(unread, MAX(?2 - acked, 0)), \
             unread = unread - MIN(unread, MAX(?2 - acked, 0)) \
         WHERE persona = ?1",
        params![persona, evicted_total],
    )
    .context("acknowledging evicted unread count")?;
    tx.commit().context("committing mailbox cursor")?;
    Ok(moved > 0)
}

/// The random id written when this mailbox store was created. Sequence numbers
/// mean nothing in a rebuilt store, so an `ack` token carries it.
fn store_identity(conn: &Connection) -> Result<String> {
    conn.query_row("SELECT value FROM store_identity WHERE id = 1", [], |row| {
        row.get(0)
    })
    .context("reading mailbox store identity")
}

/// #561: the text in `column` of a saved thread target, read where SQLite
/// holds it instead of copied out. Valid until the statement moves to its
/// next row. Anything but text is an error, as it is for an owned `String`.
fn thread_target_text<'row>(row: &'row rusqlite::Row<'_>, column: usize) -> Result<&'row str> {
    let value = row.get_ref(column).context("reading thread target row")?;
    value.as_str().with_context(|| {
        format!(
            "reading thread target column {column} ({})",
            value.data_type()
        )
    })
}

/// One delivered-and-stored envelope, as returned by [`Mailbox::check`].
///
/// Its `Serialize` form **is** an entry of the `check` reply's `messages`
/// (envelope-v1 §7a/§7b), written straight into the reply (#435): every
/// field here reaches every agent. Mark a field that is not part of that
/// contract `#[serde(skip)]`.
#[derive(Clone, Debug, Serialize)]
pub struct MailboxEntry {
    pub room_id: String,
    pub event_id: String,
    /// The Matrix sender of the underlying event (may be a human, this
    /// daemon's own user, or a remote host's daemon user — see envelope-v1
    /// §6 on why this is surfaced alongside `envelope.from`).
    pub sender: String,
    pub envelope: Envelope,
    /// Daemon-observed Matrix addressing metadata (#194); `None` when the
    /// event carried none (and for rows stored before this column existed).
    /// Left out of the reply when it has nothing to report, which a stored
    /// blob can decode to: `{}`, or only keys this build does not know.
    #[serde(skip_serializing_if = "matrix_has_nothing_to_report")]
    pub matrix: Option<MatrixMeta>,
    /// #229: explicit deletion metadata when this row is a redaction
    /// notification; `None` for ordinary messages and rows stored before
    /// this column existed. See [`RedactionMeta`]. Left out of the reply
    /// when `None`: only an explicit object signals a deletion (§7b).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub redaction: Option<RedactionMeta>,
}

/// Whether a [`MailboxEntry`] has no `matrix` object to show. Its `check`
/// entry then has no `matrix` key at all (§7a), rather than `null` or `{}`.
fn matrix_has_nothing_to_report(matrix: &Option<MatrixMeta>) -> bool {
    matrix.as_ref().is_none_or(MatrixMeta::is_empty)
}

/// #229: deletion metadata stored on a redaction-notification row and
/// surfaced by `check` as the entry's `redaction` object. Deliberately an
/// object (not a bare string column in the reply) so additive facts about a
/// redaction can join it later without another shape change.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedactionMeta {
    /// The id of the event this redaction removed — the deletion target a
    /// client acts on, always paired with the entry's `room_id`.
    pub redacts: String,
}

/// Result of [`Mailbox::check`]: the entries returned, plus whether a cap
/// (default or caller-supplied) left more unread rows behind (#188). Derefs
/// to `Vec<MailboxEntry>` so existing call sites that only care about the
/// entries (`.len()`, `.is_empty()`, indexing, `.iter()`) don't need to
/// change; a caller that needs the backlog signal reaches for `.more_available`
/// / `.remaining` explicitly.
#[derive(Clone, Debug)]
pub struct MailboxCheckResult {
    pub entries: Vec<MailboxEntry>,
    /// True when at least one unread row exists beyond what `entries`
    /// contains — i.e. the row cap (default or explicit `limit`) or the
    /// size budget ([`DEFAULT_CHECK_BYTE_BUDGET`], #190) was the reason fewer
    /// than the full unread backlog came back, not that there was nothing
    /// more to return.
    pub more_available: bool,
    /// Count of unread rows beyond `entries` — `0` iff `more_available` is
    /// `false`. Lets a caller decide how much bigger a follow-up `limit`
    /// needs to be instead of only learning that *some* backlog remains.
    pub remaining: i64,
    /// #321: unread rows the per-persona retention cap
    /// ([`MAX_UNCONSUMED_PER_PERSONA`]) evicted before this call and that no
    /// check of this persona has acknowledged yet. Nonzero means this reply
    /// is incomplete — mail reached the room that is no longer in the
    /// mailbox — so the caller should consult room history rather than
    /// conclude nothing was said. Counted atomically with the eviction,
    /// per persona, durable across restarts, and independent of `remaining`
    /// (which only counts rows still stored). A peek reports it and leaves
    /// it standing; a consuming check that advances the cursor reports it
    /// and clears it in the same transaction, so this value is what the
    /// caller is being told now. Never counts rows dropped because the
    /// cursor already covered them, nor rows a `limit` merely paged past.
    pub evicted_unread: i64,
    /// Opaque token for [`Mailbox::ack`]; `None` when `entries` is empty (#364).
    pub ack_token: Option<String>,
}

impl std::ops::Deref for MailboxCheckResult {
    type Target = Vec<MailboxEntry>;

    fn deref(&self) -> &Vec<MailboxEntry> {
        &self.entries
    }
}

impl std::ops::Index<usize> for MailboxCheckResult {
    type Output = MailboxEntry;

    fn index(&self, idx: usize) -> &MailboxEntry {
        &self.entries[idx]
    }
}

pub struct Mailbox {
    conn: Mutex<Connection>,
    /// See [`Mailbox::deferred_targets_reads`].
    #[cfg(test)]
    deferred_targets_reads: std::sync::atomic::AtomicUsize,
}

/// The fields shared by every recipient of one event, ready for SQLite.
struct MailboxRow<'a> {
    room_id: &'a str,
    event_id: &'a str,
    sender: &'a str,
    envelope: String,
    matrix: Option<String>,
    redacts: Option<String>,
}

/// #229: the control envelope stored alongside a redaction notification's
/// explicit [`RedactionMeta`]. Local-storage compatibility, **not** a wire
/// type: the mailbox row's `envelope` column is NOT NULL, so a redaction
/// notification carries a plain v1 `chat` from the reserved `safehouse`
/// persona ([`crate::envelope::DAEMON_PERSONA`]) — an older client that knows
/// nothing of `redaction` sees one line of daemon-authored prose, and
/// envelope-v1 gains no new `type` merely to transport local control data.
/// The body is prose (never a JSON object) and the redaction delivery path
/// never consults [`is_ephemeral_body`], so the #60 ephemeral filter cannot
/// discard it.
fn redaction_envelope(sender: &str, room_id: &str, redacts: &str) -> Envelope {
    Envelope::new(
        crate::envelope::DAEMON_PERSONA,
        "*",
        "chat",
        format!("redaction: {sender} redacted {redacts} in {room_id}"),
    )
}

/// Cap on the thread targets kept per room (#302). The boot thread replay
/// that consults them reads at most this many events of a room's history
/// (`THREAD_REPLAY_MAX_EVENTS`), and each row names a distinct event, so a
/// row older than the newest this-many can never be looked up again.
const MAX_THREAD_TARGETS_PER_ROOM: i64 = crate::THREAD_REPLAY_MAX_EVENTS as i64;

/// Drop every thread target of room `?1` except its newest `?2`, where newer
/// means a higher rowid (see [`Mailbox::record_thread_target`]).
///
/// The inner query finds the newest row that is over the cap and the outer
/// one deletes it and everything older. Both name the room: rowids are shared
/// by every room in the table, so a cutoff alone would reach into the others.
///
/// #667: `idx_thread_targets_room` is what keeps this from sorting. The
/// primary key keeps a room's rows in thread-root order, so finding the
/// cutoff through it meant sorting the whole room by rowid on every write.
/// An index on `room_id` alone keeps them in rowid order instead, because
/// SQLite ends every index entry with the rowid: the inner query steps back
/// from the room's newest entry to the cutoff, and the outer one reads only
/// the entries it deletes.
const CAP_THREAD_TARGETS_SQL: &str =
    "DELETE FROM thread_targets WHERE room_id = ?1 AND rowid <= ( \
         SELECT rowid FROM thread_targets WHERE room_id = ?1 \
         ORDER BY rowid DESC LIMIT 1 OFFSET ?2 \
     )";

/// Cap on the events waiting for a room key, across all rooms (#377). Each is
/// tried again after every sync, so this bounds that work too.
const MAX_UNDECRYPTABLE: i64 = 500;

/// How long an event waits for its room key before the daemon gives up (#377).
const UNDECRYPTABLE_MAX_AGE_SECS: i64 = 7 * 24 * 60 * 60;

/// [`Mailbox::deferred_head`]: the oldest event queued in room `?1`.
/// `idx_deferred_room_seq` keeps each room in queue order — `seq` is the
/// rowid, which ends every entry of that index (#848) — so this is the
/// room's first entry there, with nothing to sort (#571).
const DEFERRED_HEAD_SQL: &str = "SELECT seq, event_id, event, deliver FROM deferred \
     WHERE room_id = ?1 ORDER BY seq LIMIT 1";

/// [`Mailbox::deferred_targets`]: a queued event of room `?1` that redacts or
/// edits `?2`. Answered from `idx_deferred_target` (#571).
const DEFERRED_TARGETS_SQL: &str = "SELECT 1 FROM deferred WHERE room_id = ?1 AND target = ?2";

/// An event kept by [`Mailbox::keep_undecryptable`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UndecryptableEvent {
    pub room_id: String,
    pub event_id: String,
    /// The `m.room.encrypted` event's JSON, as synced.
    pub event: String,
}

/// An event queued by [`Mailbox::defer`].
#[derive(Debug, Clone)]
pub struct DeferredEvent {
    pub seq: i64,
    pub event_id: String,
    /// The decrypted timeline event's JSON.
    pub event: String,
    /// False for history that only seeds thread state.
    pub deliver: bool,
}

/// [`Mailbox::deferred_exceeds`]: a row exists at offset `?2` of room `?1`'s
/// queue exactly when the room holds more than that many events.
const DEFERRED_EXCEEDS_SQL: &str = "SELECT 1 FROM deferred WHERE room_id = ?1 LIMIT 1 OFFSET ?2";

/// [`Mailbox::deferred_rooms`]: the rooms with queued events, the one whose
/// oldest event has waited longest first.
const DEFERRED_ROOMS_SQL: &str = "SELECT room_id FROM deferred GROUP BY room_id ORDER BY MIN(seq)";

/// [`Mailbox::deferred_event_ids`]: the IDs of the events queued in room `?1`.
const DEFERRED_EVENT_IDS_SQL: &str = "SELECT event_id FROM deferred WHERE room_id = ?1";

/// [`Mailbox::remove_deferred`]: take the event numbered `?2` out of room
/// `?1`'s queue.
const REMOVE_DEFERRED_SQL: &str = "DELETE FROM deferred WHERE room_id = ?1 AND seq = ?2";

/// [`Mailbox::set_routing_position`]: the filings of room `?1` whose event
/// is no longer queued. Each delivery is looked up by the queue's
/// `(room_id, event_id)` key, so the whole queue is not listed on every save.
const DROP_UNQUEUED_FILED_SQL: &str = "DELETE FROM filed WHERE room_id = ?1 AND NOT EXISTS ( \
     SELECT 1 FROM deferred \
     WHERE deferred.room_id = filed.room_id \
       AND deferred.event_id = filed.event_id \
 )";

/// The original recipient of an event, including `*` for a broadcast.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadTarget {
    pub persona: String,
    /// Only a `thread_targets` row can restore §5.2 routing after redaction.
    /// A retained delivery may be an implicit reply to a previous address.
    pub addressed_root: Option<String>,
}

impl Mailbox {
    /// Open (creating if needed) the durable mailbox store at `path`.
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating {}", parent.display()))?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("opening mailbox store {}", path.display()))?;
        Self::from_connection(conn)
    }

    /// An in-memory mailbox — only used by tests (`rpc.rs`'s included), which
    /// need a scratch mailbox with no durability requirement.
    #[cfg(test)]
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory().context("opening in-memory mailbox store")?;
        Self::from_connection(conn)
    }

    fn from_connection(conn: Connection) -> Result<Self> {
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS messages (
                seq       INTEGER PRIMARY KEY AUTOINCREMENT,
                persona   TEXT NOT NULL,
                room_id   TEXT NOT NULL,
                event_id  TEXT NOT NULL,
                sender    TEXT NOT NULL,
                envelope  TEXT NOT NULL,
                matrix    TEXT,
                redacts   TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_messages_persona_seq ON messages(persona);
            CREATE INDEX IF NOT EXISTS idx_messages_room_event ON messages(room_id, event_id);
            CREATE TABLE IF NOT EXISTS cursors (
                persona TEXT PRIMARY KEY,
                seq     INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS routing_positions (
                room_id TEXT PRIMARY KEY,
                event_id TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS undecryptable (
                room_id  TEXT NOT NULL,
                event_id TEXT NOT NULL,
                event    TEXT NOT NULL,
                kept_at  INTEGER NOT NULL DEFAULT (unixepoch()),
                PRIMARY KEY (room_id, event_id)
            );
            CREATE TABLE IF NOT EXISTS deferred (
                seq      INTEGER PRIMARY KEY AUTOINCREMENT,
                room_id  TEXT NOT NULL,
                event_id TEXT NOT NULL,
                event    TEXT NOT NULL,
                deliver  INTEGER NOT NULL,
                target   TEXT,
                UNIQUE (room_id, event_id)
            );
            CREATE INDEX IF NOT EXISTS idx_deferred_room_seq ON deferred(room_id);
            CREATE INDEX IF NOT EXISTS idx_deferred_target
                ON deferred(room_id, target) WHERE target IS NOT NULL;
            CREATE TABLE IF NOT EXISTS filed (
                room_id  TEXT NOT NULL,
                event_id TEXT NOT NULL,
                persona  TEXT NOT NULL,
                PRIMARY KEY (room_id, event_id, persona)
            );
            CREATE TABLE IF NOT EXISTS thread_targets (
                room_id     TEXT NOT NULL,
                thread_root TEXT NOT NULL,
                persona     TEXT NOT NULL,
                event_id    TEXT NOT NULL,
                PRIMARY KEY (room_id, thread_root)
            );
            CREATE INDEX IF NOT EXISTS idx_thread_targets_room ON thread_targets(room_id);
            CREATE TABLE IF NOT EXISTS evicted (
                persona TEXT PRIMARY KEY,
                unread  INTEGER NOT NULL,
                acked   INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS store_identity (
                id    INTEGER PRIMARY KEY CHECK (id = 1),
                value TEXT NOT NULL
            );
            INSERT OR IGNORE INTO store_identity (id, value)
                VALUES (1, lower(hex(randomblob(16))));
            ",
        )
        .context("creating mailbox schema")?;
        // #782: `idx_messages_persona_seq` names `persona` alone. `seq` is
        // the rowid, and SQLite ends every index entry with the rowid, so an
        // index on `persona` already holds a persona's rows in `seq` order
        // and answers a bound on `seq` — everything `CHECK_PAGE_SQL`, the
        // count of what a page leaves and both statements of `gc_persona`
        // ask of it. Naming `seq` as well stored each row's number twice.
        // The name is kept, `_seq` and all, because it is what `IF NOT
        // EXISTS` goes by: a store from before this change keeps the wider
        // index it has and is not rebuilt, and the same statements read it
        // the same way. Only a store created since has the narrower one.
        // #571: `deferred`'s unique key orders a room by event ID, so it can
        // find neither the room's oldest event nor the events that target
        // another. The first is asked for every event routed from the queue,
        // the second for those the feed or a transcript notice needs (#738).
        // `idx_deferred_room_seq` and `idx_deferred_target` answer them; the
        // second holds only the redactions and edits. `IF NOT EXISTS` is the
        // whole upgrade: a queue written before them is indexed when its
        // store is next opened.
        // #848: `idx_deferred_room_seq` names `room_id` alone, for the
        // reason `idx_messages_persona_seq` above does: `seq` is the rowid,
        // and SQLite ends every index entry with the rowid, so an index on
        // `room_id` already holds a room's rows in `seq` order. That is
        // what `DEFERRED_HEAD_SQL` takes from it — the room's first entry,
        // with nothing to sort — and the depth check and the rooms scan
        // read it the same way; naming `seq` as well stored each row's
        // number twice. The name is kept the same way and for the same
        // reason: a store from before this change keeps the index it has,
        // and a build from before it leaves a new store's alone.
        // #667: `idx_thread_targets_room` lets the per-room cap find its
        // cutoff without sorting (see `CAP_THREAD_TARGETS_SQL`). `IF NOT
        // EXISTS` is the whole upgrade here too: a store from before the
        // index builds it over the rows it already holds, once, on this open.
        // #321: `evicted` is the per-persona count of unread rows the
        // retention cap has dropped and no advancing check has acknowledged
        // (no row = 0). `IF NOT EXISTS` is the whole upgrade: a store from
        // before this feature gains an empty table, so every persona starts
        // at zero and only evictions after the upgrade are counted — rows the
        // cap dropped before then cannot be reconstructed and are not
        // reported.
        // #364: `acked` is the running total of evictions already acknowledged,
        // so `acked + unread` only ever grows and an `ack` token can name the
        // point it covers. `unread` keeps its meaning.
        add_column_if_missing(&conn, "evicted", "acked", "INTEGER NOT NULL DEFAULT 0")?;
        // #194 and #229: old rows have NULL metadata. Add `redacts` before
        // creating the partial index below, which references it.
        add_column_if_missing(&conn, "messages", "matrix", "TEXT")?;
        add_column_if_missing(&conn, "messages", "redacts", "TEXT")?;
        // #229: per-persona idempotency for redaction notifications —
        // re-observing the same redaction (sync replay overlap) must not file
        // a second row for a persona. Scoped to redaction rows (`WHERE redacts
        // IS NOT NULL`) so ordinary-message delivery semantics — which permit
        // the same event to be re-filed, keyed by distinct `seq` — are
        // untouched.
        conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_persona_redaction \
             ON messages(persona, event_id) WHERE redacts IS NOT NULL",
            [],
        )
        .context("creating mailbox redaction idempotency index")?;
        Ok(Self {
            conn: Mutex::new(conn),
            #[cfg(test)]
            deferred_targets_reads: Default::default(),
        })
    }

    /// [`Self::deliver_with_matrix`] to one persona, with no Matrix metadata.
    #[cfg(test)]
    pub async fn deliver(
        &self,
        persona: &str,
        room_id: &str,
        event_id: &str,
        sender: &str,
        env: &Envelope,
    ) -> Result<()> {
        self.deliver_with_matrix(
            &[persona],
            room_id,
            event_id,
            sender,
            env,
            std::future::ready(MatrixMeta::default()),
        )
        .await
    }

    /// File one inbound envelope into the mailbox of each of `personas`: the
    /// local recipients envelope-v1 §7 resolves for it
    /// (`Registry::mailbox_recipients`), one row each. A broadcast fans out
    /// to every locally-hosted persona; a direct `to:` has one recipient.
    ///
    /// Nothing is filed for an empty `personas`, or when `env.body` matches
    /// [`is_ephemeral_body`] — see the module doc for why (#60). That holds
    /// for a direct message as much as for a broadcast.
    ///
    /// `matrix` resolves to the event's Matrix addressing metadata (#194),
    /// stored as JSON in the nullable `matrix` column; empty metadata is
    /// stored as NULL. It is awaited only when there is something to file,
    /// so an event nobody here receives costs no lookup to describe. The same
    /// metadata goes to every recipient: it describes the underlying Matrix
    /// event, not the addressing resolution, so a broadcast recipient sees
    /// exactly what a directly-addressed one would.
    ///
    /// What the recipients share is prepared once (#438). Each persona's row
    /// is still committed on its own, together with its delivery record and
    /// the [`gc_persona`] pass that keeps that mailbox bounded. A persona the
    /// event was already filed for is skipped, not an end to the delivery: a
    /// stop part way through a broadcast leaves the later personas without
    /// it, and routing the event again files it for exactly those. The first
    /// error stops the delivery and is returned.
    pub async fn deliver_with_matrix(
        &self,
        personas: &[&str],
        room_id: &str,
        event_id: &str,
        sender: &str,
        env: &Envelope,
        matrix: impl std::future::Future<Output = MatrixMeta>,
    ) -> Result<()> {
        if personas.is_empty() || is_ephemeral_body(&env.body) {
            return Ok(());
        }
        let envelope = serde_json::to_string(env).context("serializing envelope for mailbox")?;
        let matrix = matrix.await;
        let matrix_json = if matrix.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&matrix).context("serializing matrix metadata")?)
        };
        let row = MailboxRow {
            room_id,
            event_id,
            sender,
            envelope,
            matrix: matrix_json,
            redacts: None,
        };
        for persona in personas {
            self.file_row(persona, &row).await?;
        }
        Ok(())
    }

    /// Commit one persona's delivery record and row together, and in the
    /// same transaction the cleanup of its mailbox ([`gc_persona`], #538).
    ///
    /// A cleanup that fails must not cost the message. The callers log a
    /// delivery error and carry on, and the room's routing position then
    /// passes the event, so nothing would file it again. When the cleanup or
    /// the shared commit fails, that transaction is gone — SQLite itself
    /// rolls all of it back on an error such as a full disk — and the
    /// delivery is committed again on its own. The cleanup's error is still
    /// returned, and a later delivery cleans up.
    async fn file_row(&self, persona: &str, row: &MailboxRow<'_>) -> Result<()> {
        let conn = self.conn.lock().await;
        let Some(tx) = begin_delivery(&conn, persona, row)? else {
            return Ok(());
        };
        let Err(cleanup) = gc_persona(tx, persona, MAX_UNCONSUMED_PER_PERSONA) else {
            return Ok(());
        };
        let again = || format!("filing mailbox row again after its gc failed ({cleanup:#})");
        if let Some(tx) = begin_delivery(&conn, persona, row).with_context(again)? {
            tx.commit()
                .context("committing mailbox delivery")
                .with_context(again)?;
        }
        Err(cleanup.context("mailbox gc failed, delivery committed without it"))
    }

    /// Last timeline event processed in this room, including non-mail events.
    pub async fn routing_position(&self, room_id: &str) -> Result<Option<String>> {
        self.conn
            .lock()
            .await
            .query_row(
                "SELECT event_id FROM routing_positions WHERE room_id = ?1",
                [room_id],
                |row| row.get(0),
            )
            .optional()
            .context("reading room routing position")
    }

    /// A leave (or a first appearance with an empty timeline) clears any
    /// marker from a previous membership.
    pub async fn set_routing_position(&self, room_id: &str, event_id: Option<&str>) -> Result<()> {
        let conn = self.conn.lock().await;
        let tx = conn.unchecked_transaction()?;
        if let Some(id) = event_id {
            tx.execute(
                "INSERT OR REPLACE INTO routing_positions (room_id, event_id) VALUES (?1, ?2)",
                params![room_id, id],
            )?;
        } else {
            tx.execute(
                "DELETE FROM routing_positions WHERE room_id = ?1",
                [room_id],
            )?;
        }
        // Nothing up to the new position is routed again, except what is
        // still queued and may be part way through routing.
        tx.execute(DROP_UNQUEUED_FILED_SQL, [room_id])?;
        tx.commit()?;
        Ok(())
    }

    /// #389: queue a timeline event behind a voice note. `target` is the
    /// event it redacts or edits. Queueing an event again keeps its place.
    pub async fn defer(
        &self,
        room_id: &str,
        event_id: &str,
        event: &str,
        deliver: bool,
        target: Option<&str>,
    ) -> Result<()> {
        self.conn
            .lock()
            .await
            .execute(
                "INSERT OR IGNORE INTO deferred (room_id, event_id, event, deliver, target) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![room_id, event_id, event, deliver, target],
            )
            .context("queueing event")?;
        Ok(())
    }

    /// Rooms with queued events, the longest waiting first.
    pub async fn deferred_rooms(&self) -> Result<Vec<String>> {
        let conn = self.conn.lock().await;
        let mut stmt = conn
            .prepare(DEFERRED_ROOMS_SQL)
            .context("preparing queued rooms query")?;
        let rows = stmt
            .query_map([], |row| row.get(0))
            .context("reading queued rooms")?;
        rows.collect::<rusqlite::Result<_>>()
            .context("reading queued room row")
    }

    /// The event that has waited longest in `room_id`: the next to route.
    pub async fn deferred_head(&self, room_id: &str) -> Result<Option<DeferredEvent>> {
        self.conn
            .lock()
            .await
            .query_row(DEFERRED_HEAD_SQL, [room_id], |row| {
                Ok(DeferredEvent {
                    seq: row.get(0)?,
                    event_id: row.get(1)?,
                    event: row.get(2)?,
                    deliver: row.get(3)?,
                })
            })
            .optional()
            .context("reading the next queued event")
    }

    /// The IDs of a room's queued events, mail and history alike. Answered
    /// from the `(room_id, event_id)` index, so no event body is read.
    pub async fn deferred_event_ids(&self, room_id: &str) -> Result<HashSet<String>> {
        let conn = self.conn.lock().await;
        let mut stmt = conn
            .prepare(DEFERRED_EVENT_IDS_SQL)
            .context("preparing queued event IDs query")?;
        let rows = stmt
            .query_map([room_id], |row| row.get(0))
            .context("reading queued event IDs")?;
        rows.collect::<rusqlite::Result<_>>()
            .context("reading queued event ID row")
    }

    /// Whether more than `limit` events are queued in `room_id`, history rows
    /// included. A row at offset `limit` exists exactly then, whatever the
    /// order, so the read stops there instead of counting the whole queue
    /// for every event that arrives behind a note (#462).
    pub async fn deferred_exceeds(&self, room_id: &str, limit: usize) -> Result<bool> {
        // No table holds more rows than an `i64` counts.
        let offset = i64::try_from(limit).unwrap_or(i64::MAX);
        let conn = self.conn.lock().await;
        let mut stmt = conn
            .prepare_cached(DEFERRED_EXCEEDS_SQL)
            .context("preparing queued events check")?;
        stmt.exists(params![room_id, offset])
            .context("checking queued events")
    }

    /// Whether an event queued in `room_id` redacts or edits `event_id`.
    /// Asked of an event routed from the queue when the feed or a transcript
    /// notice needs to know (#738), and usually answered with no: an event
    /// with no target is not in the index this reads.
    pub async fn deferred_targets(&self, room_id: &str, event_id: &str) -> Result<bool> {
        #[cfg(test)]
        self.deferred_targets_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let conn = self.conn.lock().await;
        let mut stmt = conn
            .prepare_cached(DEFERRED_TARGETS_SQL)
            .context("preparing queued redaction or edit check")?;
        stmt.exists([room_id, event_id])
            .context("looking for a queued redaction or edit")
    }

    pub async fn remove_deferred(&self, room_id: &str, seq: i64) -> Result<()> {
        self.conn
            .lock()
            .await
            .execute(REMOVE_DEFERRED_SQL, params![room_id, seq])
            .context("removing queued event")?;
        Ok(())
    }

    /// #377: keep an event that could not be decrypted, as the encrypted JSON
    /// it arrived in, so it can be delivered once its room key turns up.
    /// Bounded by [`MAX_UNDECRYPTABLE`], oldest first.
    pub async fn keep_undecryptable(
        &self,
        room_id: &str,
        event_id: &str,
        event: &str,
    ) -> Result<()> {
        let conn = self.conn.lock().await;
        conn.execute(
            "INSERT OR IGNORE INTO undecryptable (room_id, event_id, event) VALUES (?1, ?2, ?3)",
            params![room_id, event_id, event],
        )
        .context("keeping undecryptable event")?;
        let dropped = conn
            .execute(
                "DELETE FROM undecryptable WHERE rowid <= ( \
                     SELECT rowid FROM undecryptable ORDER BY rowid DESC LIMIT 1 OFFSET ?1 \
                 )",
                [MAX_UNDECRYPTABLE],
            )
            .context("capping undecryptable events")?;
        if dropped > 0 {
            eprintln!(
                "safehoused: gave up on {dropped} undecryptable event(s): \
                 more than {MAX_UNDECRYPTABLE} waiting"
            );
        }
        Ok(())
    }

    /// The events still waiting for a room key, oldest first, after giving up
    /// on any kept longer than [`UNDECRYPTABLE_MAX_AGE_SECS`].
    pub async fn undecryptable(&self) -> Result<Vec<UndecryptableEvent>> {
        let conn = self.conn.lock().await;
        let expired = conn
            .execute(
                "DELETE FROM undecryptable WHERE kept_at < unixepoch() - ?1",
                [UNDECRYPTABLE_MAX_AGE_SECS],
            )
            .context("expiring undecryptable events")?;
        if expired > 0 {
            eprintln!(
                "safehoused: gave up on {expired} undecryptable event(s): no room key in {} days",
                UNDECRYPTABLE_MAX_AGE_SECS / 86_400
            );
        }
        let mut stmt = conn
            .prepare("SELECT room_id, event_id, event FROM undecryptable ORDER BY rowid")
            .context("preparing undecryptable query")?;
        let rows = stmt
            .query_map([], |row| {
                Ok(UndecryptableEvent {
                    room_id: row.get(0)?,
                    event_id: row.get(1)?,
                    event: row.get(2)?,
                })
            })
            .context("reading undecryptable events")?;
        rows.collect::<rusqlite::Result<_>>()
            .context("reading undecryptable event row")
    }

    /// Stop waiting for a key: the event was read, redacted, or its room left.
    pub async fn forget_undecryptable(&self, room_id: &str, event_id: &str) -> Result<()> {
        self.conn
            .lock()
            .await
            .execute(
                "DELETE FROM undecryptable WHERE room_id = ?1 AND event_id = ?2",
                [room_id, event_id],
            )
            .context("forgetting undecryptable event")?;
        Ok(())
    }

    /// #302: record that `event_id` addressed the thread rooted at
    /// `thread_root` to `persona` — the thread's §5.2 target from then on.
    /// One row per thread, replaced by each later event that re-addresses
    /// it, so the row always names the *latest* such event.
    ///
    /// Thread state is rebuilt from room history at boot (D6), and this is
    /// not a second copy of it: it exists for the one case the room cannot
    /// answer. Redacting an event removes its content, and with it the
    /// `@persona` token or envelope `to` that addressed the thread; after a
    /// restart an un-tokened reply in that thread would be broadcast instead
    /// of reaching the persona it was meant for. Only ids and the persona
    /// name are kept — never the redacted body.
    ///
    /// Bounded per room at [`MAX_THREAD_TARGETS_PER_ROOM`], oldest first.
    pub async fn record_thread_target(
        &self,
        room_id: &str,
        thread_root: &str,
        persona: &str,
        event_id: &str,
    ) -> Result<()> {
        let conn = self.conn.lock().await;
        // `OR REPLACE` gives the row a fresh rowid, so rowid order is the
        // order in which threads were last (re-)addressed.
        conn.execute(
            "INSERT OR REPLACE INTO thread_targets (room_id, thread_root, persona, event_id) \
             VALUES (?1, ?2, ?3, ?4)",
            params![room_id, thread_root, persona, event_id],
        )
        .context("recording thread target")?;
        conn.execute(
            CAP_THREAD_TARGETS_SQL,
            params![room_id, MAX_THREAD_TARGETS_PER_ROOM],
        )
        .context("capping recorded thread targets")?;
        Ok(())
    }

    /// #302: the thread targets recorded for `room_id`, keyed by the id of
    /// the event that set each one (see [`Self::record_thread_target`]).
    /// For replayed events without a saved target, recover only the original
    /// recipient from a retained delivery. Read the envelope's `to` so a
    /// broadcast stays a broadcast regardless of which mailbox still holds it.
    ///
    /// #561: only the targets set by `replay_ids` are returned. A room keeps
    /// up to [`MAX_THREAD_TARGETS_PER_ROOM`] of them and most lookups ask
    /// about one event, so a saved row is read in place and copied only when
    /// it was asked for. With no ids every saved target of the room is
    /// returned; [`crate::rpc::Registry::recorded_thread_targets`] never
    /// asks that.
    pub async fn thread_targets(
        &self,
        room_id: &str,
        mut replay_ids: Vec<&str>,
    ) -> Result<std::collections::HashMap<String, ThreadTarget>> {
        // Ordered for the search below, before the store is held.
        replay_ids.sort_unstable();
        replay_ids.dedup();
        let conn = self.conn.lock().await;
        let mut stmt = conn
            .prepare("SELECT event_id, thread_root, persona FROM thread_targets WHERE room_id = ?1")
            .context("preparing thread target query")?;
        let mut rows = stmt
            .query(params![room_id])
            .context("reading thread targets")?;
        let mut targets = std::collections::HashMap::new();
        while let Some(row) = rows.next().context("reading thread target row")? {
            // Every row is checked, asked for or not: a row that cannot be
            // read fails the lookup instead of quietly dropping out of it.
            let event_id = thread_target_text(row, 0)?;
            let thread_root = thread_target_text(row, 1)?;
            let persona = thread_target_text(row, 2)?;
            if replay_ids.is_empty() || replay_ids.binary_search(&event_id).is_ok() {
                targets.insert(
                    event_id.to_owned(),
                    ThreadTarget {
                        addressed_root: Some(thread_root.to_owned()),
                        persona: persona.to_owned(),
                    },
                );
            }
        }
        let mut delivery = conn.prepare(
            "SELECT json_extract(envelope, '$.to') FROM messages \
             WHERE room_id = ?1 AND event_id = ?2 AND redacts IS NULL \
             ORDER BY seq LIMIT 1",
        )?;
        for &id in &replay_ids {
            if targets.contains_key(id) {
                continue;
            }
            if let Some(target) = delivery
                .query_row(params![room_id, id], |row| {
                    Ok(ThreadTarget {
                        persona: row.get(0)?,
                        addressed_root: None,
                    })
                })
                .optional()
                .context("reading original delivery for replay")?
            {
                targets.insert(id.to_owned(), target);
            }
        }
        Ok(targets)
    }

    /// #229: notify every local persona, including for our own redactions.
    /// Once the target is stripped we cannot reconstruct its recipients,
    /// so neither message routing nor the ephemeral body filter applies.
    /// Try every mailbox and return the first failure for logging.
    pub async fn deliver_redaction(
        &self,
        personas: &[String],
        room_id: &str,
        event_id: &str,
        sender: &str,
        redacts: &str,
    ) -> Result<()> {
        let env = redaction_envelope(sender, room_id, redacts);
        let meta = RedactionMeta {
            redacts: redacts.to_owned(),
        };
        let row = MailboxRow {
            room_id,
            event_id,
            sender,
            envelope: serde_json::to_string(&env).context("serializing envelope for mailbox")?,
            matrix: None,
            redacts: Some(
                serde_json::to_string(&meta)
                    .context("serializing redaction metadata for mailbox")?,
            ),
        };
        let mut first_err = None;
        for persona in personas {
            if let Err(err) = self.file_row(persona, &row).await {
                first_err.get_or_insert_with(|| {
                    err.context(format!(
                        "delivering redaction {event_id} to persona {persona:?}"
                    ))
                });
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    /// Unread envelopes for `persona`, oldest first (so the caller can render
    /// "newest last", per the issue's `safehouse_check` spec). When `advance`
    /// is true the persona's read cursor moves past everything returned; a
    /// peek (`advance = false`) leaves the cursor untouched, so a repeated
    /// peek is idempotent. `limit`, when set, caps how many are returned; when
    /// unset, [`DEFAULT_CHECK_LIMIT`] applies instead of an unbounded return
    /// (#188) — the cursor only ever advances to cover what was actually
    /// returned, so a capped check never skips unread mail, it just may take
    /// more than one call to fully drain a large backlog. The returned
    /// [`MailboxCheckResult`] reports whether a cap (default or explicit)
    /// left more unread rows behind, so the caller can tell a genuinely empty
    /// mailbox apart from a truncated read.
    ///
    /// Independently of the row cap, the reply is also bounded by
    /// [`DEFAULT_CHECK_BYTE_BUDGET`] (#190), so a backlog of large envelopes
    /// may come back in fewer rows than `limit`; see [`Self::check_bounded`].
    ///
    /// The reply also carries `evicted_unread` (#321): unread rows the
    /// retention cap dropped before this call, which no cap on *this* reply
    /// can bring back. A peek reports that count and leaves it standing; a
    /// call that advances the cursor reports it and clears it, so a client
    /// that only peeks keeps being told until it consumes something.
    ///
    /// A call that returns an error has moved neither the cursor nor that
    /// count (#601): the write is the last thing a check does, so the mail
    /// is still unread and the count still stands for the next call.
    pub async fn check(
        &self,
        persona: &str,
        advance: bool,
        limit: Option<u32>,
    ) -> Result<MailboxCheckResult> {
        self.check_bounded(persona, advance, limit, DEFAULT_CHECK_BYTE_BUDGET)
            .await
    }

    /// [`Self::check`] with an explicit size budget (`max_bytes`, measured by
    /// [`entry_cost`]). Rows are taken oldest-first until either the row cap
    /// is reached or including the next row would push the accumulated cost
    /// over `max_bytes` — except that the first row is always included, even
    /// if it alone exceeds the budget, so one oversized envelope can never
    /// wedge a persona's mailbox. Rows left behind by either bound are
    /// reported via `more_available`/`remaining` and stay unread.
    pub async fn check_bounded(
        &self,
        persona: &str,
        advance: bool,
        limit: Option<u32>,
        max_bytes: usize,
    ) -> Result<MailboxCheckResult> {
        let conn = self.conn.lock().await;
        let cursor = read_cursor(&conn, persona).context("reading mailbox cursor")?;
        // #321: read before anything is acknowledged, so the value reported
        // is the one this call is clearing (when it clears it at all). No
        // row means nothing has been evicted — or the last advancing check
        // already acknowledged it.
        let (evicted_unread, evicted_acked): (i64, i64) = conn
            .query_row(
                "SELECT unread, acked FROM evicted WHERE persona = ?1",
                params![persona],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .context("reading evicted unread count")?
            .unwrap_or((0, 0));
        let evicted_total = evicted_acked + evicted_unread;

        let cap: i64 = limit
            .map(i64::from)
            .unwrap_or(i64::from(DEFAULT_CHECK_LIMIT));
        let mut stmt = conn
            .prepare(CHECK_PAGE_SQL)
            .context("preparing mailbox query")?;
        let mut used_bytes: usize = 0;
        let mut first = true;
        let rows = stmt
            .query_map(params![persona, cursor, cap], |row| {
                // #413, #570: validate every column through the SQL limit,
                // but borrow the text until we know the row fits. Preserve
                // the column index and type errors reported by Row::get.
                let text = |index, value| match value {
                    ValueRef::Text(bytes) => std::str::from_utf8(bytes)
                        .map_err(|err| rusqlite::Error::Utf8Error(index, err)),
                    other => Err(rusqlite::Error::InvalidColumnType(
                        index,
                        row.as_ref().column_name(index)?.to_owned(),
                        other.data_type(),
                    )),
                };
                let required = |i| text(i, row.get_ref(i)?);
                let optional = |i| match row.get_ref(i)? {
                    ValueRef::Null => Ok(None),
                    value => text(i, value).map(Some),
                };
                let seq = row.get::<_, i64>(0)?;
                let room_id = required(1)?;
                let event_id = required(2)?;
                let sender = required(3)?;
                let envelope = required(4)?;
                let matrix = optional(5)?;
                let redacts = optional(6)?;

                // #190: always deliver the first row. Count even excluded
                // rows so a later, smaller one cannot jump ahead of them.
                let cost = entry_cost(room_id, event_id, sender, envelope)
                    + matrix.map_or(0, str::len)
                    + redacts.map_or(0, str::len);
                used_bytes = used_bytes.saturating_add(cost);
                let keep = first || used_bytes <= max_bytes;
                first = false;
                if !keep {
                    return Ok(None);
                }
                Ok(Some((
                    seq,
                    room_id.to_owned(),
                    event_id.to_owned(),
                    sender.to_owned(),
                    envelope.to_owned(),
                    matrix.map(str::to_owned),
                    redacts.map(str::to_owned),
                )))
            })
            .context("querying mailbox rows")?
            .filter_map(Result::transpose)
            .collect::<rusqlite::Result<Vec<_>>>()
            .context("reading mailbox rows")?;

        // A column error anywhere in the query takes precedence over a
        // JSON error in the page, so decode only after collecting the rows.
        let mut entries = Vec::with_capacity(rows.len());
        // #601: the one boundary of this page. The query returns rows after
        // the cursor in ascending `seq` and the size budget keeps a prefix of
        // them, so the last row kept is the newest the reply carries. The
        // token names it and a consuming check moves the cursor to it; an
        // empty page has none, and so neither a token nor anything to move.
        let last_seq = rows.last().map(|row| row.0);
        for (_, room_id, event_id, sender, envelope, matrix, redacts) in rows {
            let envelope: Envelope =
                serde_json::from_str(&envelope).context("decoding stored envelope")?;
            // A matrix blob that fails to decode is dropped rather than
            // failing the whole check — it's advisory metadata.
            let matrix = matrix.and_then(|m| serde_json::from_str::<MatrixMeta>(&m).ok());
            // #229: unlike `matrix`, redaction metadata is the payload, not
            // an adornment — a row that *has* it but won't decode fails the
            // check loudly rather than arriving as an ordinary chat and
            // silently losing a deletion signal.
            let redaction = redacts
                .map(|r| serde_json::from_str::<RedactionMeta>(&r))
                .transpose()
                .context("decoding stored redaction metadata")?;
            entries.push(MailboxEntry {
                room_id,
                event_id,
                sender,
                envelope,
                matrix,
                redaction,
            });
        }

        // Rows still unread beyond what this call is about to return — same
        // "seq > N" shape as the primary query above, anchored to the last
        // seq actually included (or the original cursor, when `entries` is
        // empty) so this is correct whether the row cap, the byte budget, or
        // neither was the limiting factor.
        let remaining: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE persona = ?1 AND seq > ?2",
                params![persona, last_seq.unwrap_or(cursor)],
                |row| row.get(0),
            )
            .context("counting remaining unread mailbox rows")?;

        // #364: the token names what this reply covers, for a later `ack`. A
        // reply with no entries covers nothing, so it carries none and moves
        // nothing.
        // #601: the cursor is written last, after everything the reply needs
        // has been read. A check that cannot name its page must not mark it
        // read: the caller gets an error in place of the mail, and a cursor
        // that had already moved would leave nothing to ask for again.
        let ack_token = match last_seq {
            None => None,
            Some(seq) => {
                let store = store_identity(&conn)?;
                let token = format!("v1.{store}.{seq}.{evicted_total}.{persona}");
                if advance {
                    acknowledge(&conn, persona, seq, evicted_total)?;
                }
                Some(token)
            }
        };
        Ok(MailboxCheckResult {
            entries,
            more_available: remaining > 0,
            remaining,
            evicted_unread,
            ack_token,
        })
    }

    /// Acknowledge a [`Self::check`] reply by its `ack_token` (#364): move
    /// `persona`'s cursor to the last entry that reply returned and clear the
    /// eviction count it reported. The cursor never moves backward, and mail
    /// or evictions newer than the reply are left alone, so repeating a token
    /// changes nothing. A token that is malformed, or was issued for another
    /// persona or mailbox store, is an error and changes nothing. Returns
    /// whether the cursor moved.
    pub async fn ack(&self, persona: &str, token: &str) -> Result<bool> {
        let conn = self.conn.lock().await;
        let mut parts = token.splitn(5, '.');
        let (Some("v1"), Some(store), Some(seq), Some(evicted), Some(owner)) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        ) else {
            anyhow::bail!("malformed ack token");
        };
        let number = |raw: &str| {
            raw.parse::<i64>()
                .ok()
                .filter(|n| *n >= 0)
                .context("malformed ack token")
        };
        let (seq, evicted) = (number(seq)?, number(evicted)?);
        anyhow::ensure!(owner == persona, "ack token was issued for another persona");
        anyhow::ensure!(
            store == store_identity(&conn)?,
            "ack token was issued by another mailbox store"
        );
        acknowledge(&conn, persona, seq, evicted)
    }

    /// [`gc_persona`] at an arbitrary cap, in a transaction of its own —
    /// tests only. The production path always runs it from `deliver*` at
    /// [`MAX_UNCONSUMED_PER_PERSONA`], which is far too large to reach from
    /// most unit tests, so this is how the retention and eviction-count
    /// tests exercise the mechanism itself.
    #[cfg(test)]
    pub(crate) async fn gc_with_cap(&self, persona: &str, cap: i64) -> Result<()> {
        let conn = self.conn.lock().await;
        let tx = conn
            .unchecked_transaction()
            .context("beginning mailbox gc transaction")?;
        gc_persona(tx, persona, cap)
    }

    /// How many times [`Self::deferred_exceeds`] has asked the database since
    /// this mailbox was opened: SQLite's own count of the runs of its cached
    /// statement, which is how a test sees a read that changes no answer.
    /// A run SQLite repeats because the schema changed under it counts twice.
    #[cfg(test)]
    pub(crate) async fn deferred_exceeds_runs(&self) -> i32 {
        let conn = self.conn.lock().await;
        let stmt = conn
            .prepare_cached(DEFERRED_EXCEEDS_SQL)
            .expect("queued events check");
        stmt.get_status(rusqlite::StatementStatus::Run)
    }

    /// How many times [`Self::deferred_targets`] has locked this mailbox to
    /// ask the database since it was opened — tests only (#738). Counted
    /// here, not by SQLite as for [`Self::deferred_exceeds_runs`], so a run
    /// repeated after a schema change is not counted twice.
    #[cfg(test)]
    pub(crate) fn deferred_targets_reads(&self) -> usize {
        self.deferred_targets_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Overwrite one stored row's `matrix` blob verbatim — tests only.
    /// [`Self::deliver_with_matrix`] stores an empty value as NULL, so this
    /// is how a test plants what another build could have left there: `{}`,
    /// keys this build does not know, or something that does not decode.
    #[cfg(test)]
    pub(crate) async fn set_stored_matrix(
        &self,
        persona: &str,
        event_id: &str,
        matrix: &str,
    ) -> Result<()> {
        let conn = self.conn.lock().await;
        let rows = conn
            .execute(
                "UPDATE messages SET matrix = ?3 WHERE persona = ?1 AND event_id = ?2",
                params![persona, event_id, matrix],
            )
            .context("overwriting stored matrix metadata")?;
        anyhow::ensure!(rows == 1, "no stored row {event_id} for {persona}");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::Scratch;

    fn env(from: &str, to: &str, body: &str) -> Envelope {
        crate::test_support::envelope(from, to, "chat", body)
    }

    /// #377: the wait for a room key is bounded in number and in time.
    #[tokio::test]
    async fn undecryptable_events_are_capped_and_expire() {
        let mb = Mailbox::open_in_memory().unwrap();
        for i in 0..=MAX_UNDECRYPTABLE {
            mb.keep_undecryptable("!r", &format!("$e{i}"), "{}")
                .await
                .unwrap();
        }
        let kept = mb.undecryptable().await.unwrap();
        assert_eq!(kept.len() as i64, MAX_UNDECRYPTABLE);
        assert_eq!(kept[0].event_id, "$e1");
        mb.conn
            .lock()
            .await
            .execute(
                "UPDATE undecryptable SET kept_at = kept_at - ?1 WHERE event_id != '$e9'",
                [UNDECRYPTABLE_MAX_AGE_SECS + 60],
            )
            .unwrap();
        let kept = mb.undecryptable().await.unwrap();
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].event_id, "$e9");
    }

    /// #434: the wait is capped across all rooms together, and an event kept
    /// a second time stays where it was — so it is still the first to go.
    #[tokio::test]
    async fn a_duplicate_undecryptable_event_keeps_its_place_across_rooms() {
        let mb = Mailbox::open_in_memory().unwrap();
        let waiting = |room: &str, event_id: &str| UndecryptableEvent {
            room_id: room.to_owned(),
            event_id: event_id.to_owned(),
            event: "{}".to_owned(),
        };
        for i in 0..MAX_UNDECRYPTABLE {
            let room = if i % 2 == 0 { "!a" } else { "!b" };
            mb.keep_undecryptable(room, &format!("$e{i}"), "{}")
                .await
                .unwrap();
        }
        // Seen again with the table full: nothing is added or dropped.
        mb.keep_undecryptable("!a", "$e0", r#"{"again":true}"#)
            .await
            .unwrap();
        let kept = mb.undecryptable().await.unwrap();
        assert_eq!(kept.len() as i64, MAX_UNDECRYPTABLE);
        assert_eq!(kept[0], waiting("!a", "$e0"));

        // One more, from the other room, displaces it all the same.
        mb.keep_undecryptable("!b", "$new", "{}").await.unwrap();
        let kept = mb.undecryptable().await.unwrap();
        assert_eq!(kept.len() as i64, MAX_UNDECRYPTABLE);
        assert_eq!(kept[0], waiting("!b", "$e1"));
        assert_eq!(kept.last(), Some(&waiting("!b", "$new")));
    }

    /// #442: thread replay stops at whatever is queued, mail or history.
    #[tokio::test]
    async fn deferred_event_ids_cover_one_room_and_both_kinds_of_event() {
        let mb = Mailbox::open_in_memory().unwrap();
        mb.defer("!r", "$mail", "{}", true, None).await.unwrap();
        mb.defer("!r", "$history", "{}", false, None).await.unwrap();
        mb.defer("!other", "$elsewhere", "{}", true, None)
            .await
            .unwrap();
        let ids = mb.deferred_event_ids("!r").await.unwrap();
        assert_eq!(ids, HashSet::from(["$mail", "$history"].map(String::from)));
        assert!(mb.deferred_event_ids("!quiet").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn check_returns_exactly_what_was_missed_oldest_first() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        for i in 0..3 {
            mailbox
                .deliver(
                    "writer_agent",
                    "!room:x",
                    &format!("$event{i}"),
                    "@robb:x",
                    &env("@robb:x", "writer_agent", &format!("msg {i}")),
                )
                .await
                .unwrap();
        }
        let unread = mailbox.check("writer_agent", true, None).await.unwrap();
        let bodies: Vec<_> = unread.iter().map(|e| e.envelope.body.clone()).collect();
        assert_eq!(bodies, vec!["msg 0", "msg 1", "msg 2"]);
    }

    #[tokio::test]
    async fn second_immediate_check_returns_none() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        mailbox
            .deliver(
                "writer_agent",
                "!room:x",
                "$1",
                "@robb:x",
                &env("@robb:x", "writer_agent", "hi"),
            )
            .await
            .unwrap();
        let first = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(first.len(), 1);
        let second = mailbox.check("writer_agent", true, None).await.unwrap();
        assert!(second.is_empty(), "second immediate check must be empty");
    }

    #[tokio::test]
    async fn peek_does_not_advance_the_cursor() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        mailbox
            .deliver(
                "writer_agent",
                "!room:x",
                "$1",
                "@robb:x",
                &env("@robb:x", "writer_agent", "hi"),
            )
            .await
            .unwrap();
        let peek1 = mailbox.check("writer_agent", false, None).await.unwrap();
        let peek2 = mailbox.check("writer_agent", false, None).await.unwrap();
        assert_eq!(peek1.len(), 1);
        assert_eq!(peek2.len(), 1, "a repeated peek must be idempotent");
        // The genuine (advancing) check afterward still sees it, then clears.
        let real = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(real.len(), 1);
        let after = mailbox.check("writer_agent", true, None).await.unwrap();
        assert!(after.is_empty());
    }

    #[tokio::test]
    async fn limit_caps_results_and_cursor_only_advances_past_what_was_returned() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        for i in 0..5 {
            mailbox
                .deliver(
                    "writer_agent",
                    "!room:x",
                    &format!("$event{i}"),
                    "@robb:x",
                    &env("@robb:x", "writer_agent", &format!("msg {i}")),
                )
                .await
                .unwrap();
        }
        let first = mailbox.check("writer_agent", true, Some(2)).await.unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(first[0].envelope.body, "msg 0");
        assert_eq!(first[1].envelope.body, "msg 1");
        assert!(
            first.more_available,
            "3 rows remain unread beyond the explicit limit of 2"
        );
        assert_eq!(first.remaining, 3);

        let rest = mailbox.check("writer_agent", true, None).await.unwrap();
        let bodies: Vec<_> = rest.iter().map(|e| e.envelope.body.clone()).collect();
        assert_eq!(bodies, vec!["msg 2", "msg 3", "msg 4"]);
        assert!(
            !rest.more_available,
            "nothing left unread after draining the rest"
        );
        assert_eq!(rest.remaining, 0);
    }

    /// #188: an unset `limit` must not return an unbounded backlog — a
    /// persona with a stale cursor in a busy room gets `DEFAULT_CHECK_LIMIT`
    /// envelopes per call, with `more_available`/`remaining` telling it a
    /// bigger backlog is still waiting so it can call again.
    #[tokio::test]
    async fn check_with_no_limit_applies_the_default_cap_and_reports_more_available() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let total = DEFAULT_CHECK_LIMIT as usize + 50;
        for i in 0..total {
            mailbox
                .deliver(
                    "writer_agent",
                    "!room:x",
                    &format!("$event{i}"),
                    "@robb:x",
                    &env("@robb:x", "writer_agent", &format!("msg {i}")),
                )
                .await
                .unwrap();
        }

        let first = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(
            first.len(),
            DEFAULT_CHECK_LIMIT as usize,
            "an unset limit must be capped at DEFAULT_CHECK_LIMIT, not unbounded"
        );
        assert_eq!(first[0].envelope.body, "msg 0");
        assert!(
            first.more_available,
            "50 rows remain beyond the default cap"
        );
        assert_eq!(first.remaining, 50);

        // The cursor only advanced past what was actually returned, so a
        // follow-up call (still uncapped by the caller) drains the rest.
        let rest = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(rest.len(), 50);
        assert!(!rest.more_available);
        assert_eq!(rest.remaining, 0);
    }

    /// #188: a mailbox whose entire unread backlog fits under the default cap
    /// must report `more_available: false` — the signal only fires when a cap
    /// actually truncated the result, never unconditionally.
    #[tokio::test]
    async fn check_more_available_is_false_when_the_whole_backlog_fits() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        for i in 0..3 {
            mailbox
                .deliver(
                    "writer_agent",
                    "!room:x",
                    &format!("$event{i}"),
                    "@robb:x",
                    &env("@robb:x", "writer_agent", &format!("msg {i}")),
                )
                .await
                .unwrap();
        }
        let unread = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(unread.len(), 3);
        assert!(!unread.more_available);
        assert_eq!(unread.remaining, 0);
    }

    async fn deliver_bodies(mailbox: &Mailbox, persona: &str, bodies: &[String]) {
        // Matrix event ids are unique, across calls too.
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        for body in bodies {
            let i = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            mailbox
                .deliver(
                    persona,
                    "!room:x",
                    &format!("$event{i}"),
                    "@robb:x",
                    &env("@robb:x", persona, body),
                )
                .await
                .unwrap();
        }
    }

    /// #363: an event routed again after a stop files nothing, for mail and
    /// redactions alike, though its first row was consumed and collected.
    #[tokio::test]
    async fn a_repeated_delivery_stays_filed_until_the_position_advances() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let mail = env("@robb:x", "writer_agent", "hi");
        let route = || async {
            mailbox
                .deliver("writer_agent", "!room:x", "$mail", "@robb:x", &mail)
                .await
                .unwrap();
            mailbox
                .deliver_redaction(
                    &["writer_agent".to_owned()],
                    "!room:x",
                    "$gone",
                    "@robb:x",
                    "$mail",
                )
                .await
                .unwrap();
        };
        route().await;
        let first = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(first.len(), 2);
        // The next delivery collects both consumed rows.
        deliver_bodies(&mailbox, "writer_agent", &["later".to_owned()]).await;
        mailbox.check("writer_agent", true, None).await.unwrap();
        route().await;
        let repeat = mailbox.check("writer_agent", true, None).await.unwrap();
        assert!(repeat.is_empty());
    }

    /// #586: after a restart, moving or clearing a room's position must
    /// preserve every recipient's delivery for events still in its queue.
    #[tokio::test]
    async fn position_changes_forget_only_unqueued_deliveries_in_that_room() {
        async fn route(mailbox: &Mailbox, persona: &str) -> Vec<MailboxEntry> {
            let mail = env("@robb:x", "*", "hi");
            for (room, event) in [
                ("!room", "$queued"),
                ("!room", "$history"),
                ("!room", "$elsewhere"),
                ("!other", "$queued"),
            ] {
                mailbox
                    .deliver(persona, room, event, "@robb:x", &mail)
                    .await
                    .unwrap();
            }
            mailbox.check(persona, true, None).await.unwrap().entries
        }

        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let path = dir.join("mailbox.sqlite3");
        let mb = Mailbox::open(&path).unwrap();
        mb.set_routing_position("!other", Some("$saved"))
            .await
            .unwrap();
        for (room, event, deliver) in [
            ("!room", "$queued", true),
            ("!room", "$history", false),
            ("!other", "$elsewhere", true),
        ] {
            mb.defer(room, event, "{}", deliver, None).await.unwrap();
        }
        let personas = ["writer_agent", "reviewer_agent"];
        for persona in personas {
            assert_eq!(route(&mb, persona).await.len(), 4);
        }
        drop(mb);

        let mb = Mailbox::open(&path).unwrap();
        for position in [Some("$next"), None] {
            mb.set_routing_position("!room", position).await.unwrap();
            assert_eq!(
                mb.routing_position("!room").await.unwrap().as_deref(),
                position
            );
            assert_eq!(
                mb.routing_position("!other").await.unwrap().as_deref(),
                Some("$saved")
            );
            // Only the event queued exclusively in the other room can be
            // filed again here. Replaying it also sets up the next pass.
            for persona in personas {
                let got = route(&mb, persona).await;
                assert_eq!(got.len(), 1, "{persona}: {got:?}");
                assert_eq!(got[0].room_id, "!room");
                assert_eq!(got[0].event_id, "$elsewhere");
            }
        }
        drop(mb);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The fleet's documented allowlist: five personas on one host.
    const FLEET: [&str; 5] = [
        "loom_daemon",
        "loom_builder_1",
        "loom_builder_2",
        "loom_builder_3",
        "loom_builder_4",
    ];

    /// Each persona's `messages` rows for `event_id`, in `FLEET` order.
    async fn rows_per_persona(mailbox: &Mailbox, event_id: &str) -> Vec<i64> {
        let conn = mailbox.conn.lock().await;
        FLEET
            .iter()
            .map(|persona| {
                conn.query_row(
                    "SELECT COUNT(*) FROM messages WHERE persona = ?1 AND event_id = ?2",
                    params![persona, event_id],
                    |row| row.get(0),
                )
                .unwrap()
            })
            .collect()
    }

    /// Fail delivery to the third persona in FLEET until this connection closes.
    async fn fail_third_insert(mailbox: &Mailbox) {
        mailbox
            .conn
            .lock()
            .await
            .execute_batch(
                "CREATE TEMP TRIGGER fail_third BEFORE INSERT ON messages \
                 WHEN NEW.persona = 'loom_builder_2' \
                 BEGIN SELECT RAISE(ABORT, 'no room for it'); END;",
            )
            .unwrap();
    }

    /// #438: a broadcast that failed at its third recipient is finished by
    /// routing the event again — the recipients already filed for are passed
    /// over, not taken as the end of it — and a further replay files nothing.
    /// The first recipient's copy, consumed in between, does not come back.
    #[tokio::test]
    async fn a_replay_finishes_a_broadcast_that_failed_part_way() {
        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let path = dir.join("mailbox.sqlite3");
        async fn route(mailbox: &Mailbox) -> Result<()> {
            mailbox
                .deliver_with_matrix(
                    &FLEET,
                    "!room:x",
                    "$all",
                    "@robb:x",
                    &env("@robb:x", "*", "all hands"),
                    std::future::ready(MatrixMeta::default()),
                )
                .await
        }
        {
            let mailbox = Mailbox::open(&path).unwrap();
            fail_third_insert(&mailbox).await;
            let err = route(&mailbox).await.unwrap_err();
            assert!(format!("{err:#}").contains("no room for it"), "{err:#}");
            assert_eq!(
                rows_per_persona(&mailbox, "$all").await,
                [1, 1, 0, 0, 0],
                "an ordinary delivery stops at its first error"
            );
            let first = mailbox.check(FLEET[0], true, None).await.unwrap();
            assert_eq!(first.len(), 1);
        }

        let mailbox = Mailbox::open(&path).unwrap();
        for _ in 0..2 {
            route(&mailbox).await.unwrap();
        }
        assert_eq!(rows_per_persona(&mailbox, "$all").await, [1, 1, 1, 1, 1]);
        let consumed = mailbox.check(FLEET[0], true, None).await.unwrap();
        assert!(consumed.is_empty(), "consumed mail was filed again");
        for persona in &FLEET[1..] {
            let got = mailbox.check(persona, true, None).await.unwrap();
            assert_eq!(got.len(), 1, "{persona}");
            assert_eq!(got[0].event_id, "$all");
        }
        drop(mailbox);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn redaction_reaches_later_personas_and_replay_fills_only_the_gap() {
        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let path = dir.join("mailbox.sqlite3");
        async fn route(mailbox: &Mailbox) -> Result<()> {
            mailbox
                .deliver_redaction(
                    &FLEET.map(str::to_owned),
                    "!room:x",
                    "$gone",
                    "@robb:x",
                    "$mail",
                )
                .await
        }
        {
            let mailbox = Mailbox::open(&path).unwrap();
            fail_third_insert(&mailbox).await;
            let err = route(&mailbox).await.unwrap_err();
            let message = format!("{err:#}");
            assert!(message.contains(FLEET[2]), "{message}");
            assert!(message.contains("no room for it"), "{message}");
            assert_eq!(rows_per_persona(&mailbox, "$gone").await, [1, 1, 0, 1, 1]);
        }

        let mailbox = Mailbox::open(&path).unwrap();
        route(&mailbox).await.unwrap();
        assert_eq!(rows_per_persona(&mailbox, "$gone").await, [1, 1, 1, 1, 1]);

        // Once the room advances, only the redaction index guards against replay.
        mailbox
            .set_routing_position("!room:x", Some("$later"))
            .await
            .unwrap();
        route(&mailbox).await.unwrap();
        assert_eq!(rows_per_persona(&mailbox, "$gone").await, [1, 1, 1, 1, 1]);
        drop(mailbox);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #438: the Matrix metadata is built once per event, and only for an
    /// event that is filed: not when no persona here receives it, and not
    /// for an ephemeral body, broadcast or direct.
    #[tokio::test]
    async fn matrix_metadata_is_built_once_and_only_for_mail_that_is_filed() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let built = std::cell::Cell::new(0);
        let meta = || async {
            built.set(built.get() + 1);
            MatrixMeta {
                joined_members: Some(6),
                ..Default::default()
            }
        };
        let direct_claim = Envelope {
            to: FLEET[1].to_owned(),
            ..claim_env(60)
        };
        for (personas, event_id, env) in [
            (
                &[][..],
                "$elsewhere",
                &env("@robb:x", "research_agent", "hi"),
            ),
            (&FLEET[..], "$claim", &claim_env(60)),
            (&FLEET[1..2], "$direct_claim", &direct_claim),
        ] {
            mailbox
                .deliver_with_matrix(personas, "!room:x", event_id, "@robb:x", env, meta())
                .await
                .unwrap();
        }
        assert_eq!(built.get(), 0, "metadata was built for mail nobody keeps");
        let rows: i64 = mailbox
            .conn
            .lock()
            .await
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 0);

        let all = env("@robb:x", "*", "all hands");
        mailbox
            .deliver_with_matrix(&FLEET, "!room:x", "$all", "@robb:x", &all, meta())
            .await
            .unwrap();
        assert_eq!(built.get(), 1, "once for the event, not once per recipient");
        assert_eq!(rows_per_persona(&mailbox, "$all").await, [1, 1, 1, 1, 1]);
        for persona in FLEET {
            let got = mailbox.check(persona, true, None).await.unwrap();
            assert_eq!(got[0].envelope.body, "all hands", "{persona}");
            assert_eq!(got[0].matrix.as_ref().unwrap().joined_members, Some(6));
        }
    }

    /// #190: a backlog of large envelopes is bounded by the byte budget well
    /// before the row cap, with the truncation reported through the same
    /// `more_available`/`remaining` signal, and nothing is skipped across
    /// the follow-up calls that drain it.
    #[tokio::test]
    async fn byte_budget_truncates_before_the_row_cap_and_reports_more_available() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        // 50 envelopes of ~4 KiB body each (~200 KiB total) — far under the
        // 200-row default cap, well over the 64 KiB budget.
        let bodies: Vec<String> = (0..50)
            .map(|i| format!("msg {i:02} {}", "x".repeat(4096)))
            .collect();
        deliver_bodies(&mailbox, "writer_agent", &bodies).await;

        let first = mailbox.check("writer_agent", true, None).await.unwrap();
        assert!(!first.is_empty());
        assert!(
            first.len() < bodies.len(),
            "the byte budget, not the row cap, must bound this reply"
        );
        let first_bytes: usize = first
            .iter()
            .map(|e| serde_json::to_string(&e.envelope).unwrap().len())
            .sum();
        assert!(
            first_bytes <= DEFAULT_CHECK_BYTE_BUDGET,
            "returned envelopes ({first_bytes} bytes) must fit the budget"
        );
        assert!(first.more_available);
        assert_eq!(first.remaining, (bodies.len() - first.len()) as i64);

        // Drain the rest; every envelope comes back exactly once, in order.
        let mut seen: Vec<String> = first.iter().map(|e| e.envelope.body.clone()).collect();
        let mut more = first.more_available;
        while more {
            let next = mailbox.check("writer_agent", true, None).await.unwrap();
            assert!(!next.is_empty(), "more_available must imply progress");
            seen.extend(next.iter().map(|e| e.envelope.body.clone()));
            more = next.more_available;
        }
        assert_eq!(seen, bodies);
    }

    /// #190: an envelope whose own size exceeds the budget is still returned
    /// — alone — rather than wedging the mailbox, and the envelopes behind it
    /// are reported as remaining.
    #[tokio::test]
    async fn single_oversized_envelope_is_returned_alone() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let bodies = vec![
            "y".repeat(DEFAULT_CHECK_BYTE_BUDGET * 2),
            "small 1".to_owned(),
            "small 2".to_owned(),
        ];
        deliver_bodies(&mailbox, "writer_agent", &bodies).await;

        let first = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(first.len(), 1, "the oversized envelope comes back alone");
        assert_eq!(first[0].envelope.body, bodies[0]);
        assert!(first.more_available);
        assert_eq!(first.remaining, 2);

        let rest = mailbox.check("writer_agent", true, None).await.unwrap();
        let got: Vec<_> = rest.iter().map(|e| e.envelope.body.clone()).collect();
        assert_eq!(got, vec!["small 1", "small 2"]);
        assert!(!rest.more_available);
    }

    /// #190: an oversized envelope *behind* smaller ones is deferred to the
    /// next call (where it is returned alone), not dropped.
    #[tokio::test]
    async fn oversized_envelope_after_small_ones_is_deferred_not_dropped() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let bodies = vec![
            "small 0".to_owned(),
            "z".repeat(DEFAULT_CHECK_BYTE_BUDGET + 1),
            "small 2".to_owned(),
        ];
        deliver_bodies(&mailbox, "writer_agent", &bodies).await;

        let first = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].envelope.body, "small 0");
        assert_eq!(first.remaining, 2);

        let second = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].envelope.body, bodies[1]);
        assert_eq!(second.remaining, 1);

        let third = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(third.len(), 1);
        assert_eq!(third[0].envelope.body, "small 2");
        assert!(!third.more_available);
    }

    /// #190: the byte budget applies to an explicit `limit` too — a large
    /// explicit limit over large envelopes is still size-bounded — while a
    /// small explicit limit under budget still bounds by rows as before.
    #[tokio::test]
    async fn explicit_limit_is_also_subject_to_the_byte_budget() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let bodies: Vec<String> = (0..40)
            .map(|i| format!("msg {i:02} {}", "x".repeat(4096)))
            .collect();
        deliver_bodies(&mailbox, "writer_agent", &bodies).await;

        // Small explicit limit: the row cap bites first, as before #190.
        let peek = mailbox.check("writer_agent", false, Some(3)).await.unwrap();
        assert_eq!(peek.len(), 3);
        assert_eq!(peek.remaining, 37);

        // Large explicit limit: the byte budget bites first.
        let big = mailbox
            .check("writer_agent", true, Some(1000))
            .await
            .unwrap();
        assert!(big.len() > 3 && big.len() < bodies.len());
        assert!(big.more_available);
        assert_eq!(big.remaining, (bodies.len() - big.len()) as i64);
        assert_eq!(big[0].envelope.body, bodies[0]);
    }

    /// #190: `check_bounded` exposes the mechanism with an arbitrary budget;
    /// a backlog entirely under budget is returned unchanged.
    #[tokio::test]
    async fn backlog_under_budget_is_unchanged_and_small_budget_truncates() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let bodies: Vec<String> = (0..5).map(|i| format!("msg {i}")).collect();
        deliver_bodies(&mailbox, "writer_agent", &bodies).await;

        let all = mailbox.check("writer_agent", false, None).await.unwrap();
        let got: Vec<_> = all.iter().map(|e| e.envelope.body.clone()).collect();
        assert_eq!(got, bodies, "an under-budget backlog is returned whole");
        assert!(!all.more_available);
        assert_eq!(all.remaining, 0);

        // A budget of zero still returns exactly one row (never wedges).
        let one = mailbox
            .check_bounded("writer_agent", false, None, 0)
            .await
            .unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one.remaining, 4);
    }

    /// #601: a check that fails marks nothing read. The store id is the last
    /// thing a reply with mail needs, so a check that cannot read it returns
    /// an error in place of the mail. Had the cursor moved by then, each
    /// retry would consume one more page unseen, and the check that finally
    /// succeeded would find an empty mailbox with no eviction to report.
    #[tokio::test]
    async fn a_check_that_cannot_read_the_store_id_keeps_its_mail_and_evictions_unread() {
        fn bodies(reply: &MailboxCheckResult) -> Vec<&str> {
            reply.iter().map(|e| e.envelope.body.as_str()).collect()
        }
        let dir = Scratch::new("sh-mbx-store-id");
        let db_path = dir.join("mailbox.sqlite3");
        {
            let mailbox = Mailbox::open(&db_path).unwrap();
            // The two mailboxes alternate, so each has gaps in `seq`.
            for i in 0..5 {
                for persona in ["writer_agent", "research_agent"] {
                    mailbox
                        .deliver(
                            persona,
                            "!room:x",
                            &format!("$event{i}"),
                            "@robb:x",
                            &env("@robb:x", persona, &format!("msg {i}")),
                        )
                        .await
                        .unwrap();
                }
            }
            mailbox.gc_with_cap("writer_agent", 3).await.unwrap();

            let store_id = {
                let conn = mailbox.conn.lock().await;
                let store_id = store_identity(&conn).unwrap();
                conn.execute("UPDATE store_identity SET value = x'00' WHERE id = 1", [])
                    .unwrap();
                store_id
            };
            // One more attempt than there are pages: with three unread rows
            // and a page of one, a cursor that moved on each failure would
            // let the fourth succeed, with nothing in it.
            for attempt in 1..=4 {
                let err = mailbox
                    .check("writer_agent", true, Some(1))
                    .await
                    .expect_err("no check of unread mail can succeed without the store id");
                assert!(
                    format!("{err:#}").contains("reading mailbox store identity"),
                    "attempt {attempt}: {err:#}"
                );
            }

            // Nothing was written: no cursor, and the loss unacknowledged.
            let conn = mailbox.conn.lock().await;
            let cursors: i64 = conn
                .query_row("SELECT COUNT(*) FROM cursors", [], |row| row.get(0))
                .unwrap();
            assert_eq!(cursors, 0, "a failed check must not move a cursor");
            let evicted: (i64, i64) = conn
                .query_row(
                    "SELECT unread, acked FROM evicted WHERE persona = 'writer_agent'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            assert_eq!(evicted, (2, 0), "a failed check must not clear evictions");
            conn.execute(
                "UPDATE store_identity SET value = ?1 WHERE id = 1",
                [store_id],
            )
            .unwrap();
        }
        let reopened = Mailbox::open(&db_path).unwrap();

        let peek = reopened.check("writer_agent", false, None).await.unwrap();
        assert_eq!(bodies(&peek), ["msg 2", "msg 3", "msg 4"]);
        assert_eq!((peek.remaining, peek.evicted_unread), (0, 2));
        let other = reopened.check("research_agent", false, None).await.unwrap();
        assert_eq!(
            bodies(&other),
            ["msg 0", "msg 1", "msg 2", "msg 3", "msg 4"]
        );
        assert_eq!((other.remaining, other.evicted_unread), (0, 0));

        // The same check now succeeds. Its token names the row its cursor
        // moved to, so acknowledging that token moves nothing further.
        let one = reopened.check("writer_agent", true, Some(1)).await.unwrap();
        assert_eq!(bodies(&one), ["msg 2"]);
        assert_eq!((one.remaining, one.evicted_unread), (2, 2));
        assert!(!reopened
            .ack("writer_agent", &one.ack_token.unwrap())
            .await
            .unwrap());
        let rest = reopened.check("writer_agent", false, None).await.unwrap();
        assert_eq!(bodies(&rest), ["msg 3", "msg 4"]);
        assert_eq!((rest.remaining, rest.evicted_unread), (0, 0));
    }

    /// #601: a reply with no entries names no page, so it needs neither the
    /// store id nor a write. It succeeds where a reply with mail cannot,
    /// carries no token, and leaves the cursor and the eviction count alone —
    /// whether the caller asked for no rows or the mailbox has none.
    #[tokio::test]
    async fn an_empty_page_carries_no_token_and_needs_no_store_id() {
        /// A peek, then two consuming checks: the first cleared nothing, so
        /// the second reports the same loss.
        async fn assert_empty_pages(
            mailbox: &Mailbox,
            persona: &str,
            limit: Option<u32>,
            (remaining, evicted_unread): (i64, i64),
        ) {
            for advance in [false, true, true] {
                let page = mailbox.check(persona, advance, limit).await.unwrap();
                let case = format!("{persona}, limit {limit:?}, advance {advance}");
                assert!(page.is_empty(), "{case}");
                assert_eq!(page.ack_token, None, "{case}");
                assert_eq!(
                    (page.remaining, page.more_available, page.evicted_unread),
                    (remaining, remaining > 0, evicted_unread),
                    "{case}"
                );
            }
        }
        let mailbox = Mailbox::open_in_memory().unwrap();
        let sent: Vec<String> = (0..5).map(|i| format!("msg {i}")).collect();
        deliver_bodies(&mailbox, "writer_agent", &sent).await;
        mailbox.gc_with_cap("writer_agent", 3).await.unwrap();
        mailbox
            .conn
            .lock()
            .await
            .execute("UPDATE store_identity SET value = x'00' WHERE id = 1", [])
            .unwrap();
        // The store id is unreadable here: a page with mail in it fails.
        let err = mailbox
            .check("writer_agent", false, Some(1))
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "reading mailbox store identity");

        // Unread mail, none of it asked for.
        assert_empty_pages(&mailbox, "writer_agent", Some(0), (3, 2)).await;
        // A persona that was never written to.
        assert_empty_pages(&mailbox, "research_agent", None, (0, 0)).await;
        // A backlog the retention cap has taken whole.
        mailbox.gc_with_cap("writer_agent", 0).await.unwrap();
        assert_empty_pages(&mailbox, "writer_agent", None, (0, 5)).await;

        let conn = mailbox.conn.lock().await;
        let cursors: i64 = conn
            .query_row("SELECT COUNT(*) FROM cursors", [], |row| row.get(0))
            .unwrap();
        assert_eq!(cursors, 0, "an empty page must not move a cursor");
    }

    /// #413: a row the size budget leaves out of the reply is dropped as it
    /// is read, but it is still read. A column that cannot be read, in a row
    /// past the ones the reply would carry, fails the check and leaves the
    /// cursor where it was — it does not come back as a shorter page that a
    /// consuming check then marks read.
    #[tokio::test]
    async fn unreadable_row_past_the_byte_budget_fails_the_check_and_keeps_the_cursor() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        // Two of these exceed the 64 KiB budget, so the reply carries only
        // the first; the third is two rows past it.
        let bodies: Vec<String> = (0..3)
            .map(|i| format!("msg {i} {}", "x".repeat(32 * 1024)))
            .collect();
        deliver_bodies(&mailbox, "writer_agent", &bodies).await;
        {
            let conn = mailbox.conn.lock().await;
            let changed = conn
                .execute(
                    "UPDATE messages SET matrix = x'00' WHERE seq = \
                     (SELECT MAX(seq) FROM messages WHERE persona = 'writer_agent')",
                    [],
                )
                .unwrap();
            assert_eq!(changed, 1);
        }

        let err = mailbox.check("writer_agent", true, None).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("reading mailbox rows"),
            "{err:#}"
        );

        // The failed check consumed nothing: the first event is still unread.
        // A row cap of one keeps this read short of the bad row.
        let peek = mailbox.check("writer_agent", false, Some(1)).await.unwrap();
        assert_eq!(peek.len(), 1);
        assert_eq!(peek[0].envelope.body, bodies[0]);
        assert_eq!(peek.remaining, 2);
    }

    #[tokio::test]
    async fn check_validates_utf8_but_skips_json_decoding_past_the_byte_budget() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let bodies = ["first".to_owned(), "second".to_owned(), "third".to_owned()];
        deliver_bodies(&mailbox, "writer_agent", &bodies).await;
        // A zero budget admits only the first row. Even after the second
        // has been excluded, the third must still be valid SQLite text.
        let update = "UPDATE messages SET envelope = CAST(?1 AS TEXT) \
                      WHERE seq = (SELECT MAX(seq) FROM messages)";
        let invalid: &[u8] = &[0xff];
        let changed = mailbox
            .conn
            .lock()
            .await
            .execute(update, [invalid])
            .unwrap();
        assert_eq!(changed, 1);
        let err = mailbox
            .check_bounded("writer_agent", true, None, 0)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<rusqlite::Error>(),
                Some(rusqlite::Error::Utf8Error(4, _))
            ),
            "{err:#}"
        );

        // Valid text, still invalid JSON. The failed check left the first
        // message unread, and only that message needs to decode.
        mailbox.conn.lock().await.execute(update, ["{"]).unwrap();
        let page = mailbox
            .check_bounded("writer_agent", true, None, 0)
            .await
            .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].envelope.body, bodies[0]);
        assert_eq!(page.remaining, 2);
    }

    #[tokio::test]
    async fn later_column_error_precedes_decoding_the_first_envelope() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        deliver_bodies(&mailbox, "writer_agent", &["first".into(), "second".into()]).await;
        mailbox
            .conn
            .lock()
            .await
            .execute_batch(
                "UPDATE messages SET envelope = '{' WHERE seq = (SELECT MIN(seq) FROM messages); \
                 UPDATE messages SET redacts = x'00' WHERE seq = (SELECT MAX(seq) FROM messages);",
            )
            .unwrap();
        let err = mailbox
            .check_bounded("writer_agent", true, None, 0)
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<rusqlite::Error>(),
            Some(&rusqlite::Error::InvalidColumnType(
                6,
                "redacts".into(),
                rusqlite::types::Type::Blob,
            ))
        );

        // With the BLOB outside the SQL limit, the first row is still
        // unread and its JSON error is now the one reported.
        let err = mailbox
            .check("writer_agent", true, Some(1))
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "decoding stored envelope");
    }

    #[tokio::test]
    async fn mailboxes_are_independent_per_persona() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        mailbox
            .deliver(
                "writer_agent",
                "!room:x",
                "$1",
                "@robb:x",
                &env("@robb:x", "writer_agent", "for writer"),
            )
            .await
            .unwrap();
        mailbox
            .deliver(
                "research_agent",
                "!room:x",
                "$2",
                "@robb:x",
                &env("@robb:x", "research_agent", "for research"),
            )
            .await
            .unwrap();
        let writer = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(writer.len(), 1);
        assert_eq!(writer[0].envelope.body, "for writer");

        let research = mailbox.check("research_agent", true, None).await.unwrap();
        assert_eq!(research.len(), 1);
        assert_eq!(research[0].envelope.body, "for research");
    }

    /// Mirrors loom-daemon's `ClaimAd::to_body_json` shape closely enough to
    /// exercise the detector faithfully (see `peer_claims.rs` upstream) —
    /// `to: "*"`, `type: "task"`, and a `body` that is a JSON object carrying
    /// the `loom_claim` marker key.
    fn claim_env(issue: u32) -> Envelope {
        Envelope {
            v: 1,
            from: "loom_daemon".to_owned(),
            to: "*".to_owned(),
            kind: "task".to_owned(),
            task_id: Some(issue.to_string()),
            body: format!(
                r#"{{"loom_claim":1,"kind":"advertise","issue":{issue},"repo":"r","host":"h"}}"#
            ),
            wake: None,
            meta: None,
            in_reply_to: None,
            extra: serde_json::Map::new(),
        }
    }

    #[test]
    fn is_ephemeral_body_matches_only_the_marker_shape() {
        assert!(is_ephemeral_body(
            r#"{"loom_claim":1,"kind":"advertise","issue":5,"repo":"r","host":"h"}"#
        ));
        // Plain prose — the overwhelming common case — is never ephemeral.
        assert!(!is_ephemeral_body("hmm, the timeline looks off"));
        // Valid JSON without the marker key is left alone.
        assert!(!is_ephemeral_body(r#"{"foo":"bar"}"#));
        // Valid JSON that isn't an object (e.g. an array) is left alone.
        assert!(!is_ephemeral_body("[1,2,3]"));
    }

    #[tokio::test]
    async fn ephemeral_loom_claim_broadcasts_are_never_persisted() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        mailbox
            .deliver(
                "loom_builder_1",
                "!room:x",
                "$claim1",
                "@loom:x",
                &claim_env(60),
            )
            .await
            .unwrap();
        let unread = mailbox.check("loom_builder_1", true, None).await.unwrap();
        assert!(
            unread.is_empty(),
            "a loom_claim heartbeat must never land in a persona's durable mailbox"
        );
    }

    #[tokio::test]
    async fn json_body_without_the_marker_is_persisted_normally() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        mailbox
            .deliver(
                "writer_agent",
                "!room:x",
                "$1",
                "@robb:x",
                &env("@robb:x", "writer_agent", r#"{"foo":"bar"}"#),
            )
            .await
            .unwrap();
        let unread = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(
            unread.len(),
            1,
            "only the exact loom_claim marker shape is treated as ephemeral"
        );
    }

    #[tokio::test]
    async fn gc_drops_rows_already_covered_by_the_cursor() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        for i in 0..3 {
            mailbox
                .deliver(
                    "writer_agent",
                    "!room:x",
                    &format!("$event{i}"),
                    "@robb:x",
                    &env("@robb:x", "writer_agent", &format!("msg {i}")),
                )
                .await
                .unwrap();
        }
        // Consume everything, advancing the cursor past all three rows.
        mailbox.check("writer_agent", true, None).await.unwrap();

        // One more delivery triggers the next gc pass, which should sweep the
        // three now-consumed rows away, leaving only the new one.
        mailbox
            .deliver(
                "writer_agent",
                "!room:x",
                "$event3",
                "@robb:x",
                &env("@robb:x", "writer_agent", "msg 3"),
            )
            .await
            .unwrap();

        let row_count: i64 = {
            let conn = mailbox.conn.lock().await;
            conn.query_row(
                "SELECT COUNT(*) FROM messages WHERE persona = 'writer_agent'",
                [],
                |row| row.get(0),
            )
            .unwrap()
        };
        assert_eq!(
            row_count, 1,
            "already-consumed rows are garbage-collected on the next delivery"
        );

        // The consumer's own view is unaffected — the new row is still there.
        let unread = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].envelope.body, "msg 3");
    }

    #[tokio::test]
    async fn bounded_retention_caps_an_unconsumed_backlog() {
        // A persona that never calls `check` (the exact #60 scenario: 8
        // loom_builder_N personas, an empty `cursors` table) must not
        // accumulate an unbounded backlog. Exercise `gc_persona` on its own
        // with a small cap — the mechanism, not the production constant.
        let mailbox = Mailbox::open_in_memory().unwrap();
        for i in 0..10 {
            mailbox
                .deliver(
                    "loom_builder_1",
                    "!room:x",
                    &format!("$event{i}"),
                    "@robb:x",
                    &env("@robb:x", "loom_builder_1", &format!("msg {i}")),
                )
                .await
                .unwrap();
        }
        mailbox.gc_with_cap("loom_builder_1", 3).await.unwrap();

        let remaining = mailbox.check("loom_builder_1", false, None).await.unwrap();
        let bodies: Vec<_> = remaining.iter().map(|e| e.envelope.body.clone()).collect();
        assert_eq!(
            bodies,
            vec!["msg 7", "msg 8", "msg 9"],
            "the cap keeps only the most recent rows, dropping the oldest excess"
        );
    }

    #[tokio::test]
    async fn a_live_consumer_never_hits_the_retention_cap() {
        // Existing consumers with live cursors are unaffected (#60 AC3): a
        // persona that checks in regularly keeps a small unconsumed backlog
        // (well under the production cap), so gc never trims anything it
        // hasn't already delivered and had the chance to advance past.
        let mailbox = Mailbox::open_in_memory().unwrap();
        for round in 0..5 {
            mailbox
                .deliver(
                    "writer_agent",
                    "!room:x",
                    &format!("$event{round}"),
                    "@robb:x",
                    &env("@robb:x", "writer_agent", &format!("msg {round}")),
                )
                .await
                .unwrap();
            let unread = mailbox.check("writer_agent", true, None).await.unwrap();
            assert_eq!(unread.len(), 1);
            assert_eq!(unread[0].envelope.body, format!("msg {round}"));
        }
        // A fresh check confirms nothing was skipped or duplicated by gc.
        let after = mailbox.check("writer_agent", true, None).await.unwrap();
        assert!(after.is_empty());
    }

    /// #434: the cap at its edges. Nothing lies outside a cap the backlog
    /// fits in, a negative cap is no cap, a repeated pass drops nothing
    /// more, and a cap of zero keeps nothing.
    #[tokio::test]
    async fn the_retention_cap_drops_only_what_lies_outside_it() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let bodies: Vec<String> = (0..4).map(|i| format!("msg {i}")).collect();
        // The other persona's rows lie on both sides of every cutoff.
        deliver_bodies(&mailbox, "research_agent", &bodies[..2]).await;
        deliver_bodies(&mailbox, "writer_agent", &bodies).await;
        deliver_bodies(&mailbox, "research_agent", &bodies[2..]).await;
        for (cap, kept, evicted) in [(-1, 4, 0), (5, 4, 0), (4, 4, 0), (3, 3, 1), (3, 3, 1)] {
            mailbox.gc_with_cap("writer_agent", cap).await.unwrap();
            let peek = mailbox.check("writer_agent", false, None).await.unwrap();
            assert_eq!(
                (peek.len(), peek.evicted_unread),
                (kept, evicted),
                "cap {cap}"
            );
            assert_eq!(peek.last().unwrap().envelope.body, "msg 3", "cap {cap}");
        }
        mailbox.gc_with_cap("writer_agent", 0).await.unwrap();
        let peek = mailbox.check("writer_agent", false, None).await.unwrap();
        assert_eq!((peek.len(), peek.evicted_unread), (0, 4));

        let other = mailbox.check("research_agent", false, None).await.unwrap();
        assert_eq!((other.len(), other.evicted_unread), (4, 0));
    }

    /// Fill each of `personas`' mailboxes exactly, in one commit; `deliver`
    /// would take one for every row. Each round goes in against the delivery
    /// order, so the persona collected first always has an older row of
    /// another's below its cutoff.
    async fn fill_to_the_cap(mailbox: &Mailbox, personas: &[&str]) {
        let conn = mailbox.conn.lock().await;
        let tx = conn.unchecked_transaction().unwrap();
        for i in 0..MAX_UNCONSUMED_PER_PERSONA {
            let payload = serde_json::to_string(&env("@robb:x", "*", &format!("msg {i}"))).unwrap();
            for persona in personas.iter().rev() {
                tx.execute(
                    "INSERT INTO messages (persona, room_id, event_id, sender, envelope) \
                     VALUES (?1, '!room:x', ?2, '@robb:x', ?3)",
                    params![persona, format!("$seed{i}"), payload],
                )
                .unwrap();
            }
        }
        tx.commit().unwrap();
    }

    /// #434: the cap as `deliver*` applies it, at the production limit. Two
    /// personas' rows alternate, so each cutoff must count its own persona's
    /// rows across the gaps the other leaves in `seq`, and drop only those.
    #[tokio::test]
    async fn the_production_cap_drops_each_personas_oldest_rows_across_a_reopen() {
        const PERSONAS: [&str; 2] = ["writer_agent", "research_agent"];
        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let db_path = dir.join("mailbox.sqlite3");
        {
            let mailbox = Mailbox::open(&db_path).unwrap();
            fill_to_the_cap(&mailbox, &PERSONAS).await;
            // `research_agent` has read its oldest row, `writer_agent` none.
            let read = mailbox
                .check("research_agent", true, Some(1))
                .await
                .unwrap();
            assert_eq!(read[0].envelope.body, "msg 0");

            mailbox
                .deliver_with_matrix(
                    &PERSONAS,
                    "!room:x",
                    "$mail",
                    "@robb:x",
                    &env("@robb:x", "*", "one more"),
                    std::future::ready(MatrixMeta::default()),
                )
                .await
                .unwrap();
            for persona in PERSONAS {
                deliver_one_redaction(&mailbox, persona, "$redaction", "$mail")
                    .await
                    .unwrap();
            }
        }
        let reopened = Mailbox::open(&db_path).unwrap();

        // Each mailbox is full again, from `msg 2` to the two new rows. Both
        // dropped `msg 0` and `msg 1`, but the row `research_agent` had read
        // was swept first and is not a loss.
        for (persona, evicted) in [("writer_agent", 2), ("research_agent", 1)] {
            let peek = reopened.check(persona, false, Some(1)).await.unwrap();
            assert_eq!(peek[0].envelope.body, "msg 2", "{persona}");
            assert_eq!(peek.remaining, MAX_UNCONSUMED_PER_PERSONA - 1, "{persona}");
            assert_eq!(peek.evicted_unread, evicted, "{persona}");
            let newest: Vec<String> = reopened
                .conn
                .lock()
                .await
                .prepare(
                    "SELECT event_id FROM messages WHERE persona = ?1 ORDER BY seq DESC LIMIT 2",
                )
                .unwrap()
                .query_map([persona], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            assert_eq!(newest, ["$redaction", "$mail"], "{persona}");
        }

        // Acknowledging one reply twice moves the cursor and clears the loss
        // once, and leaves the other persona's count standing.
        let token = reopened
            .check("writer_agent", false, Some(1))
            .await
            .unwrap()
            .ack_token
            .unwrap();
        assert!(reopened.ack("writer_agent", &token).await.unwrap());
        assert!(!reopened.ack("writer_agent", &token).await.unwrap());
        let after = reopened
            .check("writer_agent", false, Some(1))
            .await
            .unwrap();
        assert_eq!(after[0].envelope.body, "msg 3");
        assert_eq!(after.remaining, MAX_UNCONSUMED_PER_PERSONA - 2);
        assert_eq!(after.evicted_unread, 0);
        let other = reopened
            .check("research_agent", false, Some(1))
            .await
            .unwrap();
        assert_eq!(other.evicted_unread, 1);

        std::fs::remove_dir_all(dir).ok();
    }

    // ---- #782: the persona index names `persona` alone ----------------------

    /// The two definitions `idx_messages_persona_seq` has had. Every store
    /// made before #782 has the first and keeps it; a store made since has
    /// the second.
    const PERSONA_INDEXES: [&str; 2] = [
        "CREATE INDEX idx_messages_persona_seq ON messages(persona, seq)",
        "CREATE INDEX idx_messages_persona_seq ON messages(persona)",
    ];

    /// The start of a store from before #782, when the persona index named
    /// `seq` as well: its `messages` table with that index on it. Opening
    /// the store adds the rest of the schema and finds the index's name
    /// taken.
    fn create_messages_as_before_782(conn: &Connection) {
        conn.execute_batch(&format!(
            "CREATE TABLE messages (
                seq       INTEGER PRIMARY KEY AUTOINCREMENT,
                persona   TEXT NOT NULL,
                room_id   TEXT NOT NULL,
                event_id  TEXT NOT NULL,
                sender    TEXT NOT NULL,
                envelope  TEXT NOT NULL,
                matrix    TEXT,
                redacts   TEXT
            );
            {};",
            PERSONA_INDEXES[0]
        ))
        .unwrap();
    }

    /// How this store defines `idx_messages_persona_seq`, and the columns
    /// SQLite keeps in each of its entries, in order: `None` is the rowid
    /// that ends every entry.
    fn persona_index(conn: &Connection) -> (String, Vec<Option<String>>) {
        let sql = conn
            .query_row(
                "SELECT sql FROM sqlite_schema WHERE name = 'idx_messages_persona_seq'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let columns = conn
            .prepare(
                "SELECT name FROM pragma_index_xinfo('idx_messages_persona_seq') ORDER BY seqno",
            )
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        (sql, columns)
    }

    /// The count [`Mailbox::check_bounded`] makes of the rows its page left
    /// unread. That statement is written where it is run, so this is a copy
    /// of it, kept in step by hand.
    const COUNT_UNREAD_SQL: &str = "SELECT COUNT(*) FROM messages WHERE persona = ?1 AND seq > ?2";

    /// #782: SQLite's plan for `sql` reads `messages` once for each of
    /// `searches`, in that order, and each read is a search of the persona
    /// index under that constraint. Nothing is scanned and nothing sorted.
    fn assert_plan_searches_the_persona_index(
        conn: &Connection,
        sql: &str,
        params: impl rusqlite::Params,
        searches: &[&str],
    ) {
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(params, |row| row.get("detail"))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(
            plan.iter()
                .all(|step| !step.starts_with("SCAN") && !step.contains("TEMP B-TREE")),
            "{sql} scans or sorts: {plan:#?}"
        );
        let reads: Vec<_> = plan
            .iter()
            .filter(|step| step.contains("messages"))
            .collect();
        assert_eq!(reads.len(), searches.len(), "{sql}: {plan:#?}");
        for (read, search) in reads.iter().zip(searches) {
            assert!(
                read.ends_with(&format!("INDEX idx_messages_persona_seq {search}")),
                "{sql} does not search the persona index by {search}: {plan:#?}"
            );
        }
    }

    /// #782: `stmt` has just run, and running it sorted nothing and stepped
    /// through nothing from end to end.
    fn assert_ran_without_sorting_or_scanning(stmt: &rusqlite::Statement<'_>) {
        use rusqlite::StatementStatus::{FullscanStep, Sort};
        let sql = stmt.expanded_sql().unwrap_or_default();
        assert_eq!(stmt.get_status(Sort), 0, "sorted: {sql}");
        assert_eq!(stmt.get_status(FullscanStep), 0, "scanned: {sql}");
    }

    /// #782: the four statements that take a persona's rows in `seq` order —
    /// a check's page, the count of what the page left, and the two deletes
    /// of [`gc_persona`] — find them by a bounded search of the persona
    /// index and sort nothing, whether that index names `seq` (a store from
    /// before #782) or leaves it to the rowid that ends every entry. They
    /// return and drop the same rows either way.
    ///
    /// Three personas' rows alternate, so every range, and the cap's count
    /// back from a persona's newest row, passes over rows that are someone
    /// else's. The sequence starts at one, above ten million, and above five
    /// billion, where a bound no longer fits in 32 bits.
    #[test]
    fn statements_in_seq_order_search_the_persona_index_whether_or_not_it_names_seq() {
        const PERSONAS: [&str; 3] = ["writer_agent", "research_agent", "ops_agent"];
        const ROUNDS: i64 = 40;
        const READ: i64 = 10;
        const PAGE: i64 = 7;
        const CAP: i64 = 12;

        // How SQLite names the bound on `seq` that each index answers.
        let searches = [
            ["(persona=? AND seq>?)", "(persona=? AND seq<?)"],
            ["(persona=? AND rowid>?)", "(persona=? AND rowid<?)"],
        ];
        for (index, [above, at_or_below]) in PERSONA_INDEXES.iter().zip(searches) {
            for first in [1_i64, 10_000_001, 5_000_000_001] {
                let case = format!("{index}, from seq {first}");
                let conn = Connection::open_in_memory().unwrap();
                if *index == PERSONA_INDEXES[0] {
                    create_messages_as_before_782(&conn);
                }
                let conn = Mailbox::from_connection(conn).unwrap().conn.into_inner();
                assert_eq!(persona_index(&conn).0, *index);

                // The `seq` of the row a persona gets in one round, and in
                // each of several.
                let seq_of = |slot: usize, round: i64| first + round * 3 + slot as i64;
                let seqs = |slot: usize, rounds: std::ops::Range<i64>| -> Vec<i64> {
                    rounds.map(|round| seq_of(slot, round)).collect()
                };
                for round in 0..ROUNDS {
                    for (slot, persona) in PERSONAS.iter().enumerate() {
                        conn.execute(
                            "INSERT INTO messages \
                             (seq, persona, room_id, event_id, sender, envelope) \
                             VALUES (?1, ?2, '!room:x', ?3, '@robb:x', '{}')",
                            params![seq_of(slot, round), persona, format!("$seed{round}")],
                        )
                        .unwrap();
                    }
                }
                // What a persona still holds, read without any index.
                let held = |slot: usize| -> Vec<i64> {
                    conn.prepare(
                        "SELECT seq FROM messages NOT INDEXED WHERE persona = ?1 ORDER BY seq",
                    )
                    .unwrap()
                    .query_map([PERSONAS[slot]], |row| row.get(0))
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap()
                };

                // The persona in the middle of every round has read its
                // first `READ` rows.
                let (slot, persona) = (1, PERSONAS[1]);
                let cursor = seq_of(slot, READ - 1);

                let mut page = conn.prepare(CHECK_PAGE_SQL).unwrap();
                let got: Vec<i64> = page
                    .query_map(params![persona, cursor, PAGE], |row| row.get("seq"))
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap();
                assert_eq!(got, seqs(slot, READ..READ + PAGE), "{case}");
                assert_ran_without_sorting_or_scanning(&page);
                assert_plan_searches_the_persona_index(
                    &conn,
                    CHECK_PAGE_SQL,
                    params![persona, cursor, PAGE],
                    &[above],
                );

                let mut count = conn.prepare(COUNT_UNREAD_SQL).unwrap();
                let unread: i64 = count
                    .query_row(params![persona, cursor], |row| row.get(0))
                    .unwrap();
                assert_eq!(unread, ROUNDS - READ, "{case}");
                assert_ran_without_sorting_or_scanning(&count);
                assert_plan_searches_the_persona_index(
                    &conn,
                    COUNT_UNREAD_SQL,
                    params![persona, cursor],
                    &[above],
                );

                let mut drop_consumed = conn.prepare(DROP_CONSUMED_SQL).unwrap();
                let dropped = drop_consumed.execute(params![persona, cursor]).unwrap();
                assert_eq!(dropped as i64, READ, "{case}");
                assert_eq!(held(slot), seqs(slot, READ..ROUNDS), "{case}");
                assert_ran_without_sorting_or_scanning(&drop_consumed);
                assert_plan_searches_the_persona_index(
                    &conn,
                    DROP_CONSUMED_SQL,
                    params![persona, cursor],
                    &[at_or_below],
                );

                // One read drops the rows at or below the cutoff. The other
                // steps back from the persona's newest row to find it.
                let mut cap = conn.prepare(CAP_UNCONSUMED_SQL).unwrap();
                let dropped = cap.execute(params![persona, CAP]).unwrap();
                assert_eq!(dropped as i64, ROUNDS - READ - CAP, "{case}");
                assert_eq!(held(slot), seqs(slot, ROUNDS - CAP..ROUNDS), "{case}");
                assert_ran_without_sorting_or_scanning(&cap);
                assert_plan_searches_the_persona_index(
                    &conn,
                    CAP_UNCONSUMED_SQL,
                    params![persona, CAP],
                    &[at_or_below, "(persona=?)"],
                );

                // None of it reached the rows on either side.
                for other in [0, 2] {
                    assert_eq!(held(other), seqs(other, 0..ROUNDS), "{case}");
                }
            }
        }
    }

    /// One check's whole reply as a line of text. The part of the ack token
    /// that names the store is left out, so two stores can be compared; the
    /// rest of it is the `seq` the reply reached.
    fn reply_line(persona: &str, page: &MailboxCheckResult) -> String {
        let reached = page.ack_token.as_deref().map(|token| {
            let parts: Vec<&str> = token.splitn(5, '.').collect();
            [parts[0], parts[2], parts[3], parts[4]].join(".")
        });
        format!(
            "{persona}: remaining {} more {} evicted {} reached {reached:?} {}",
            page.remaining,
            page.more_available,
            page.evicted_unread,
            serde_json::to_string(&page.entries).unwrap()
        )
    }

    /// Every row a check, an ack or a cleanup reads or writes, as lines of
    /// text: the mail with its `seq`, and what it redacts if it is a
    /// redaction, then the cursors and the eviction counts.
    async fn mailbox_lines(mailbox: &Mailbox) -> Vec<String> {
        let conn = mailbox.conn.lock().await;
        let mut lines = Vec::new();
        for sql in [
            "SELECT format('mail %d %s %s', seq, persona, event_id) \
             || ifnull(' redacts ' || redacts, '') FROM messages ORDER BY seq",
            "SELECT format('cursor %s %d', persona, seq) FROM cursors ORDER BY persona",
            "SELECT format('evicted %s %d unread %d acked', persona, unread, acked) \
             FROM evicted ORDER BY persona",
        ] {
            let mut stmt = conn.prepare(sql).unwrap();
            let rows = stmt.query_map([], |row| row.get(0)).unwrap();
            lines.extend(rows.map(Result::unwrap));
        }
        lines
    }

    /// #782: a store that has the persona index on `(persona, seq)` and a
    /// new one that has it on `persona` give the same replies and end up
    /// holding the same rows, and each still has the index it began with
    /// after it is opened again: this build narrows no old index and a
    /// reopen widens no new one.
    ///
    /// Three personas' mailboxes are filled to the production cap with their
    /// rows alternating. One persona peeks and acknowledges, one consumes,
    /// one never checks in, and a broadcast and a redaction then take each
    /// mailbox through its cleanup, before and after the reopen.
    #[tokio::test]
    async fn a_store_with_either_persona_index_answers_alike_and_keeps_its_index_when_reopened() {
        const PERSONAS: [&str; 3] = ["writer_agent", "research_agent", "ops_agent"];
        const CAP: i64 = MAX_UNCONSUMED_PER_PERSONA;

        async fn broadcast(mailbox: &Mailbox, event_id: &str, body: &str) {
            mailbox
                .deliver_with_matrix(
                    &PERSONAS,
                    "!room:x",
                    event_id,
                    "@robb:x",
                    &env("@robb:x", "*", body),
                    std::future::ready(MatrixMeta::default()),
                )
                .await
                .unwrap();
        }

        let dir = Scratch::new("safehoused-mailbox-test");
        let column = |name: &str| Some(name.to_owned());
        let mut outcomes = Vec::new();
        for (index, columns) in PERSONA_INDEXES.iter().zip([
            vec![column("persona"), column("seq"), None],
            vec![column("persona"), None],
        ]) {
            let defined = ((*index).to_owned(), columns);
            let db_path = dir.join(format!("{}-columns.sqlite3", defined.1.len()));
            if *index == PERSONA_INDEXES[0] {
                create_messages_as_before_782(&Connection::open(&db_path).unwrap());
            }
            let mut seen = Vec::new();
            {
                let mailbox = Mailbox::open(&db_path).unwrap();
                assert_eq!(persona_index(&*mailbox.conn.lock().await), defined);
                fill_to_the_cap(&mailbox, &PERSONAS).await;

                let peek = mailbox.check("writer_agent", false, Some(3)).await.unwrap();
                seen.push(reply_line("writer_agent", &peek));
                let token = peek.ack_token.as_deref().unwrap();
                assert!(mailbox.ack("writer_agent", token).await.unwrap());
                for _ in 0..2 {
                    let page = mailbox
                        .check("research_agent", true, Some(2))
                        .await
                        .unwrap();
                    seen.push(reply_line("research_agent", &page));
                }

                // Each delivery drops what its persona has read and caps the
                // rest. Two deliveries cost the persona that has read
                // nothing its two oldest rows, and the other two none.
                broadcast(&mailbox, "$mail", "one more").await;
                for persona in PERSONAS {
                    deliver_one_redaction(&mailbox, persona, "$redaction", "$mail")
                        .await
                        .unwrap();
                }
                for (persona, oldest, unread, evicted) in [
                    ("writer_agent", "msg 3", CAP - 1, 0),
                    ("research_agent", "msg 4", CAP - 2, 0),
                    ("ops_agent", "msg 2", CAP, 2),
                ] {
                    let peek = mailbox.check(persona, false, Some(2)).await.unwrap();
                    assert_eq!(
                        (
                            peek[0].envelope.body.as_str(),
                            peek.len() as i64 + peek.remaining,
                            peek.evicted_unread
                        ),
                        (oldest, unread, evicted),
                        "{persona}, {index}"
                    );
                    seen.push(reply_line(persona, &peek));
                }
                seen.extend(mailbox_lines(&mailbox).await);
            }

            let reopened = Mailbox::open(&db_path).unwrap();
            assert_eq!(persona_index(&*reopened.conn.lock().await), defined);
            broadcast(&reopened, "$later", "after the reopen").await;
            for persona in PERSONAS {
                // The default page, then the rest of the backlog.
                let mut page = reopened.check(persona, true, None).await.unwrap();
                seen.push(reply_line(persona, &page));
                while page.more_available {
                    page = reopened.check(persona, true, Some(1000)).await.unwrap();
                    seen.push(reply_line(persona, &page));
                }
            }
            // A delivery to a mailbox read to its end leaves the new row.
            broadcast(&reopened, "$last", "to empty mailboxes").await;
            let left = mailbox_lines(&reopened).await;
            assert_eq!(
                left,
                [
                    "mail 15010 writer_agent $last",
                    "mail 15011 research_agent $last",
                    "mail 15012 ops_agent $last",
                    "cursor ops_agent 15009",
                    "cursor research_agent 15008",
                    "cursor writer_agent 15007",
                    "evicted ops_agent 0 unread 3 acked",
                ],
                "{index}"
            );
            assert_eq!(persona_index(&*reopened.conn.lock().await), defined);
            outcomes.push(seen);
        }

        // Line by line, so a difference shows the one reply or row it is in.
        let [wide, narrow] = &outcomes[..] else {
            unreachable!("one outcome for each index")
        };
        assert_eq!(wide.len(), narrow.len());
        for (line, (wide, narrow)) in wide.iter().zip(narrow).enumerate() {
            assert_eq!(wide, narrow, "line {line}");
        }
    }

    // ---- #538: the cleanup shares the delivery's transaction ---------------

    /// The change counter in the database file's header, which SQLite raises
    /// by one for each write transaction it commits.
    fn change_counter(db_path: &Path) -> u32 {
        let file = std::fs::read(db_path).unwrap();
        u32::from_be_bytes(file[24..28].try_into().unwrap())
    }

    /// The events `writer_agent` has a row for in `table`, oldest first: in
    /// `messages` its stored mail, read or not, and in `filed` its delivery
    /// records.
    async fn events_in(mailbox: &Mailbox, table: &str) -> Vec<String> {
        let conn = mailbox.conn.lock().await;
        let mut rows = conn
            .prepare(&format!(
                "SELECT event_id FROM {table} WHERE persona = 'writer_agent' ORDER BY rowid"
            ))
            .unwrap();
        let events = rows.query_map([], |row| row.get(0)).unwrap();
        events.collect::<rusqlite::Result<_>>().unwrap()
    }

    /// A mailbox whose one row, `$read`, `writer_agent` has read: the next
    /// delivery has it to collect.
    async fn with_read_mail(mailbox: Mailbox) -> Mailbox {
        deliver_event(&mailbox, "$read").await.unwrap();
        let read = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(read.len(), 1);
        mailbox
    }

    async fn deliver_event(mailbox: &Mailbox, event_id: &str) -> Result<()> {
        let mail = env("@robb:x", "writer_agent", event_id);
        mailbox
            .deliver("writer_agent", "!room:x", event_id, "@robb:x", &mail)
            .await
    }

    /// Run `sql` on the mailbox's own connection, as a fault has to be
    /// planted in an in-memory store.
    async fn run_sql(mailbox: &Mailbox, sql: &str) {
        mailbox.conn.lock().await.execute_batch(sql).unwrap();
    }

    #[tokio::test]
    async fn cleanup_and_checks_share_one_cached_cursor_query() {
        let mailbox = with_read_mail(Mailbox::open_in_memory().unwrap()).await;
        deliver_event(&mailbox, "$mail").await.unwrap();
        assert_eq!(events_in(&mailbox, "messages").await, ["$mail"]);
        let peek = mailbox.check("writer_agent", false, None).await.unwrap();
        assert_eq!(peek.len(), 1);
        assert_eq!(peek[0].event_id, "$mail");

        // Both cleanups, the consuming check and the peek ran the same statement.
        let conn = mailbox.conn.lock().await;
        let stmt = conn.prepare_cached(READ_CURSOR_SQL).unwrap();
        assert_eq!(stmt.get_status(rusqlite::StatementStatus::Run), 4);
    }

    #[tokio::test]
    async fn mail_and_redactions_reuse_both_cleanup_deletes() {
        let mailbox = with_read_mail(Mailbox::open_in_memory().unwrap()).await;
        for persona in ["research_agent", "writer_agent", "writer_agent"] {
            deliver_one_redaction(&mailbox, persona, "$gone", "$read")
                .await
                .unwrap();
        }
        assert_eq!(events_in(&mailbox, "messages").await, ["$gone"]);

        // One message and two newly filed redactions. The replay skips cleanup.
        let conn = mailbox.conn.lock().await;
        for sql in [DROP_CONSUMED_SQL, CAP_UNCONSUMED_SQL] {
            let stmt = conn.prepare_cached(sql).unwrap();
            assert_eq!(stmt.get_status(rusqlite::StatementStatus::Run), 3, "{sql}");
        }
    }

    #[tokio::test]
    async fn an_unreadable_cursor_fails_checks_and_cleanup_but_keeps_deliveries() {
        let mailbox = with_read_mail(Mailbox::open_in_memory().unwrap()).await;
        run_sql(&mailbox, "UPDATE cursors SET seq = CAST(seq AS BLOB)").await;

        for err in [
            deliver_event(&mailbox, "$mail").await.unwrap_err(),
            deliver_one_redaction(&mailbox, "writer_agent", "$gone", "$mail")
                .await
                .unwrap_err(),
        ] {
            assert!(
                format!("{err:#}").contains("reading mailbox cursor for gc"),
                "{err:#}"
            );
        }
        for advance in [false, true] {
            let err = mailbox
                .check("writer_agent", advance, None)
                .await
                .unwrap_err();
            assert_eq!(err.to_string(), "reading mailbox cursor");
        }
        for table in ["messages", "filed"] {
            assert_eq!(
                events_in(&mailbox, table).await,
                ["$read", "$mail", "$gone"]
            );
        }

        run_sql(&mailbox, "UPDATE cursors SET seq = CAST(seq AS INTEGER)").await;
        let unread = mailbox.check("writer_agent", true, None).await.unwrap();
        let ids: Vec<_> = unread.iter().map(|e| e.event_id.as_str()).collect();
        assert_eq!(ids, ["$mail", "$gone"]);
    }

    /// #538: mail the persona has read is dropped by the transaction that
    /// files its new row, not by a second one after it.
    #[tokio::test]
    async fn a_delivery_and_its_cleanup_are_one_commit() {
        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let db_path = dir.join("mailbox.sqlite3");
        let mailbox = with_read_mail(Mailbox::open(&db_path).unwrap()).await;

        let before = change_counter(&db_path);
        deliver_event(&mailbox, "$mail").await.unwrap();
        assert_eq!(change_counter(&db_path) - before, 1);
        assert_eq!(events_in(&mailbox, "messages").await, ["$mail"]);
        drop(mailbox);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #538: a cleanup that fails costs only the cleanup. `ROLLBACK` undoes
    /// the whole transaction, delivery included, as SQLite itself does on a
    /// full disk or an I/O error; the other two leave it open.
    #[tokio::test]
    async fn a_failed_cleanup_keeps_the_delivery_and_its_record() {
        for raise in ["ABORT", "FAIL", "ROLLBACK"] {
            let mailbox = with_read_mail(Mailbox::open_in_memory().unwrap()).await;
            let refuse = format!(
                "CREATE TEMP TRIGGER refuse BEFORE DELETE ON messages \
                 BEGIN SELECT RAISE({raise}, 'injected'); END"
            );
            run_sql(&mailbox, &refuse).await;

            // The error is the cleanup's, and is still returned.
            let err = deliver_event(&mailbox, "$mail").await.unwrap_err();
            assert!(format!("{err:#}").contains("injected"), "{raise}: {err:#}");
            let err = deliver_one_redaction(&mailbox, "writer_agent", "$gone", "$mail")
                .await
                .unwrap_err();
            assert!(format!("{err:#}").contains("injected"), "{raise}: {err:#}");
            // Nothing was collected, and both are stored and on record.
            for table in ["messages", "filed"] {
                let events = events_in(&mailbox, table).await;
                assert_eq!(events, ["$read", "$mail", "$gone"], "{raise}: {table}");
            }

            // Routed again, each finds its delivery record and files nothing.
            deliver_event(&mailbox, "$mail").await.unwrap();
            deliver_one_redaction(&mailbox, "writer_agent", "$gone", "$mail")
                .await
                .unwrap();

            // A later delivery cleans up.
            run_sql(&mailbox, "DROP TRIGGER refuse").await;
            deliver_event(&mailbox, "$next").await.unwrap();
            let kept = ["$mail", "$gone", "$next"];
            assert_eq!(events_in(&mailbox, "messages").await, kept, "{raise}");
            let unread = mailbox.check("writer_agent", true, None).await.unwrap();
            let unread: Vec<_> = unread.iter().map(|e| e.event_id.as_str()).collect();
            assert_eq!(unread, kept, "{raise}");
        }
    }

    /// #538: inside the delivery's transaction, rows dropped at the retention
    /// cap and their `evicted` count are still committed together or not at
    /// all. Where the count cannot be written nothing is dropped, and the new
    /// row is filed over the cap until a later delivery enforces it.
    #[tokio::test]
    async fn an_eviction_that_cannot_be_counted_is_not_committed() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        fill_to_the_cap(&mailbox, &["writer_agent"]).await;
        // `FAIL` keeps what the transaction did before it: the new row and
        // the delete of the oldest one.
        let refuse = "CREATE TEMP TRIGGER refuse BEFORE INSERT ON evicted \
                      BEGIN SELECT RAISE(FAIL, 'injected'); END";
        run_sql(&mailbox, refuse).await;

        let err = deliver_event(&mailbox, "$mail").await.unwrap_err();
        assert!(format!("{err:#}").contains("injected"), "{err:#}");
        let peek = mailbox.check("writer_agent", false, Some(1)).await.unwrap();
        assert_eq!(peek[0].event_id, "$seed0");
        assert_eq!(
            (peek.remaining, peek.evicted_unread),
            (MAX_UNCONSUMED_PER_PERSONA, 0)
        );

        run_sql(&mailbox, "DROP TRIGGER refuse").await;
        deliver_event(&mailbox, "$next").await.unwrap();
        let peek = mailbox.check("writer_agent", false, Some(1)).await.unwrap();
        assert_eq!(peek[0].event_id, "$seed2");
        assert_eq!(
            (peek.remaining, peek.evicted_unread),
            (MAX_UNCONSUMED_PER_PERSONA - 1, 2)
        );
        let newest = events_in(&mailbox, "messages").await;
        assert_eq!(newest[newest.len() - 2..], ["$mail", "$next"]);
    }

    /// #538: the `mailbox GC` line reports deletions that are committed. A
    /// cleanup whose deletes ran and whose commit was then refused prints
    /// nothing, and its delivery is kept all the same. Run again in a child
    /// process, whose output can be read.
    #[tokio::test]
    async fn the_gc_line_is_printed_only_for_a_committed_cleanup() {
        const CHILD: &str = "SAFEHOUSED_TEST_GC_LINE_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let mailbox = with_read_mail(Mailbox::open_in_memory().unwrap()).await;
            // A deferred foreign key lets the delete run and fails the commit.
            let pin = "PRAGMA foreign_keys = ON;
                       CREATE TABLE pin (seq INTEGER REFERENCES messages(seq)
                           DEFERRABLE INITIALLY DEFERRED);
                       INSERT INTO pin SELECT seq FROM messages;";
            run_sql(&mailbox, pin).await;
            let err = deliver_event(&mailbox, "$mail").await.unwrap_err();
            assert!(format!("{err:#}").contains("FOREIGN KEY"), "{err:#}");
            assert_eq!(events_in(&mailbox, "messages").await, ["$read", "$mail"]);

            run_sql(&mailbox, "DELETE FROM pin").await;
            deliver_event(&mailbox, "$next").await.unwrap();
            assert_eq!(events_in(&mailbox, "messages").await, ["$mail", "$next"]);
            return;
        }

        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "mailbox::tests::the_gc_line_is_printed_only_for_a_committed_cleanup",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&child.stdout);
        assert!(child.status.success(), "{stdout}");
        assert!(stdout.contains("1 passed"), "{stdout}");
        assert_eq!(stdout.matches("mailbox GC").count(), 1, "{stdout}");
        let line = "mailbox GC for persona \"writer_agent\": dropped 1 consumed row(s), 0 over-cap";
        assert!(stdout.contains(line), "{stdout}");
    }

    // ---- #321: reporting unread rows lost to the retention cap -------------

    /// #321: the ten-message retention fixture, on disk. Ten deliveries, the
    /// backlog capped at three (seven unread rows evicted), and the store
    /// reopened before any check — a returning agent must be told what its
    /// reply no longer contains.
    #[tokio::test]
    async fn check_reports_unread_rows_evicted_by_retention_after_a_reopen() {
        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let db_path = dir.join("mailbox.sqlite3");
        {
            let mailbox = Mailbox::open(&db_path).unwrap();
            for i in 0..10 {
                mailbox
                    .deliver(
                        "writer_agent",
                        "!room:x",
                        &format!("$event{i}"),
                        "@robb:x",
                        &env("@robb:x", "writer_agent", &format!("msg {i}")),
                    )
                    .await
                    .unwrap();
            }
            mailbox.gc_with_cap("writer_agent", 3).await.unwrap();
        }
        let reopened = Mailbox::open(&db_path).unwrap();

        // Two peeks each report the loss; neither acknowledges it.
        for _ in 0..2 {
            let peek = reopened.check("writer_agent", false, None).await.unwrap();
            let bodies: Vec<_> = peek.iter().map(|e| e.envelope.body.clone()).collect();
            assert_eq!(bodies, vec!["msg 7", "msg 8", "msg 9"]);
            assert_eq!(
                peek.evicted_unread, 7,
                "a peek must report the evicted rows"
            );
        }

        // A consuming check reports the loss it is acknowledging.
        let one = reopened.check("writer_agent", true, Some(1)).await.unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].envelope.body, "msg 7");
        assert_eq!(one.remaining, 2);
        assert_eq!(one.evicted_unread, 7);

        // The cursor advanced, so the loss is acknowledged: the next check,
        // peek or consume, has nothing left to report.
        let peek = reopened.check("writer_agent", false, None).await.unwrap();
        assert_eq!(
            peek.evicted_unread, 0,
            "the advancing check cleared the count"
        );
        let rest = reopened.check("writer_agent", true, None).await.unwrap();
        let bodies: Vec<_> = rest.iter().map(|e| e.envelope.body.clone()).collect();
        assert_eq!(bodies, vec!["msg 8", "msg 9"]);
        assert_eq!(rest.evicted_unread, 0);
        assert_eq!(rest.remaining, 0);

        std::fs::remove_dir_all(dir).ok();
    }

    /// #321: the count is per persona — a second persona's own lossless
    /// mailbox neither reports nor clears the first persona's loss.
    #[tokio::test]
    async fn evicted_unread_is_per_persona() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let bodies: Vec<String> = (0..10).map(|i| format!("msg {i}")).collect();
        deliver_bodies(&mailbox, "writer_agent", &bodies).await;
        mailbox.gc_with_cap("writer_agent", 3).await.unwrap();
        mailbox
            .deliver(
                "research_agent",
                "!room:x",
                "$r1",
                "@robb:x",
                &env("@robb:x", "research_agent", "for research"),
            )
            .await
            .unwrap();

        let research = mailbox.check("research_agent", true, None).await.unwrap();
        assert_eq!(research.len(), 1);
        assert_eq!(
            research.evicted_unread, 0,
            "a persona with no evictions reports none"
        );

        let writer = mailbox.check("writer_agent", false, None).await.unwrap();
        assert_eq!(
            writer.evicted_unread, 7,
            "another persona's consuming check must not acknowledge this one's loss"
        );
    }

    /// #321: only the over-cap delete is a loss. Sweeping rows the cursor
    /// already covers, and a `limit` that merely pages a backlog, each
    /// report zero — neither dropped anything the persona had not read.
    #[tokio::test]
    async fn consumed_row_cleanup_and_pagination_report_no_loss() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        deliver_bodies(
            &mailbox,
            "writer_agent",
            &["msg 0".to_owned(), "msg 1".to_owned(), "msg 2".to_owned()],
        )
        .await;
        mailbox.check("writer_agent", true, None).await.unwrap();
        // The next delivery's gc pass sweeps the three now-consumed rows.
        deliver_bodies(&mailbox, "writer_agent", &["msg 3".to_owned()]).await;
        let after_gc = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(after_gc.len(), 1);
        assert_eq!(
            after_gc.evicted_unread, 0,
            "dropping already-consumed rows is not a loss"
        );

        // Paging a backlog by `limit` leaves rows unread, not evicted.
        let bodies: Vec<String> = (0..5).map(|i| format!("paged {i}")).collect();
        deliver_bodies(&mailbox, "writer_agent", &bodies).await;
        let page = mailbox.check("writer_agent", true, Some(2)).await.unwrap();
        assert_eq!(page.len(), 2);
        assert!(page.more_available);
        assert_eq!(page.remaining, 3);
        assert_eq!(
            page.evicted_unread, 0,
            "a limit pages the backlog; it drops nothing"
        );
    }

    /// #321: the count is initialized to zero on upgrade and only future
    /// evictions are counted — a store from before this feature has no
    /// `evicted` table, and whatever the cap dropped before the upgrade is
    /// not reconstructed.
    #[tokio::test]
    async fn upgrade_initializes_the_eviction_count_to_zero_and_counts_only_future_evictions() {
        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let db_path = dir.join("mailbox.sqlite3");
        {
            // The schema exactly as #229 left it — no `evicted` table — with
            // the tail of a backlog whose first seven rows the cap dropped
            // before the upgrade.
            let old = Connection::open(&db_path).unwrap();
            old.execute_batch(
                "CREATE TABLE messages (
                    seq       INTEGER PRIMARY KEY AUTOINCREMENT,
                    persona   TEXT NOT NULL,
                    room_id   TEXT NOT NULL,
                    event_id  TEXT NOT NULL,
                    sender    TEXT NOT NULL,
                    envelope  TEXT NOT NULL,
                    matrix    TEXT,
                    redacts   TEXT
                );
                CREATE INDEX idx_messages_persona_seq ON messages(persona, seq);
                CREATE TABLE cursors (
                    persona TEXT PRIMARY KEY,
                    seq     INTEGER NOT NULL
                );
                CREATE UNIQUE INDEX idx_messages_persona_redaction \
                    ON messages(persona, event_id) WHERE redacts IS NOT NULL;",
            )
            .unwrap();
            for i in 7..10 {
                old.execute(
                    "INSERT INTO messages (persona, room_id, event_id, sender, envelope) \
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        "writer_agent",
                        "!room:x",
                        format!("$event{i}"),
                        "@robb:x",
                        serde_json::to_string(&env("@robb:x", "writer_agent", &format!("msg {i}")))
                            .unwrap()
                    ],
                )
                .unwrap();
            }
        }

        let reopened = Mailbox::open(&db_path).unwrap();
        let peek = reopened.check("writer_agent", false, None).await.unwrap();
        assert_eq!(peek.len(), 3);
        assert_eq!(
            peek.evicted_unread, 0,
            "counting begins at the upgrade; earlier evictions stay unreported"
        );

        // An eviction after the upgrade is counted from there.
        deliver_bodies(
            &reopened,
            "writer_agent",
            &[
                "msg 10".to_owned(),
                "msg 11".to_owned(),
                "msg 12".to_owned(),
                "msg 13".to_owned(),
            ],
        )
        .await;
        reopened.gc_with_cap("writer_agent", 2).await.unwrap();
        let peek = reopened.check("writer_agent", false, None).await.unwrap();
        assert_eq!(peek.len(), 2);
        assert_eq!(peek.evicted_unread, 5);

        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn survives_a_restart_mid_gap() {
        // Simulates the acceptance criterion end-to-end at the durable-store
        // layer: messages arrive, the daemon process "restarts" (the Mailbox
        // handle is dropped and a fresh one opens the same on-disk file), and
        // a persona that only checks in after the restart still gets exactly
        // what it missed.
        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let db_path = dir.join("mailbox.sqlite3");
        {
            let mailbox = Mailbox::open(&db_path).unwrap();
            for i in 0..3 {
                mailbox
                    .deliver(
                        "writer_agent",
                        "!room:x",
                        &format!("$event{i}"),
                        "@robb:x",
                        &env("@robb:x", "writer_agent", &format!("missed {i}")),
                    )
                    .await
                    .unwrap();
            }
            // Persona never checked in before "restart".
        }
        // Fresh Mailbox instance over the same file — this is what a daemon
        // restart looks like from the mailbox's point of view.
        let reopened = Mailbox::open(&db_path).unwrap();
        let unread = reopened.check("writer_agent", true, None).await.unwrap();
        let bodies: Vec<_> = unread.iter().map(|e| e.envelope.body.clone()).collect();
        assert_eq!(bodies, vec!["missed 0", "missed 1", "missed 2"]);

        let second = reopened.check("writer_agent", true, None).await.unwrap();
        assert!(second.is_empty());

        std::fs::remove_dir_all(dir).ok();
    }

    /// #302: the record names, per thread, the latest event that addressed
    /// it and the persona it addressed — and survives a restart, which is
    /// the whole point of keeping it.
    #[tokio::test]
    async fn thread_targets_keep_the_latest_per_thread_across_a_reopen() {
        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let db_path = dir.join("mailbox.sqlite3");
        {
            let mailbox = Mailbox::open(&db_path).unwrap();
            for (room, root, persona, event) in [
                ("!room:x", "$root", "reviewer_agent", "$root"),
                ("!room:x", "$other", "reviewer_agent", "$other"),
                ("!room:x", "$root", "writer_agent", "$reply"),
                ("!elsewhere:x", "$root", "reviewer_agent", "$root"),
            ] {
                mailbox
                    .record_thread_target(room, root, persona, event)
                    .await
                    .unwrap();
            }
        }
        let reopened = Mailbox::open(&db_path).unwrap();
        let target = |root: &str, persona: &str| ThreadTarget {
            persona: persona.to_owned(),
            addressed_root: Some(root.to_owned()),
        };
        assert_eq!(
            reopened.thread_targets("!room:x", vec![]).await.unwrap(),
            std::collections::HashMap::from([
                ("$reply".to_owned(), target("$root", "writer_agent")),
                ("$other".to_owned(), target("$other", "reviewer_agent")),
            ]),
            "`$root`'s own row was replaced when `$reply` re-addressed the thread"
        );
        assert_eq!(
            reopened
                .thread_targets("!elsewhere:x", vec![])
                .await
                .unwrap(),
            std::collections::HashMap::from([(
                "$root".to_owned(),
                target("$root", "reviewer_agent")
            )]),
            "a room's targets are its own"
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn replay_recovers_only_the_recipient_from_retained_deliveries() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        mailbox
            .deliver(
                "writer_agent",
                "!room:x",
                "$event",
                "@human:x",
                &env("@human:x", "*", "hello"),
            )
            .await
            .unwrap();
        let matrix = MatrixMeta {
            thread_root: Some("$event".to_owned()),
            ..Default::default()
        };
        mailbox
            .deliver_with_matrix(
                &["writer_agent"],
                "!room:x",
                "$reply",
                "@human:x",
                &env("@human:x", "writer_agent", "follow up"),
                std::future::ready(matrix.clone()),
            )
            .await
            .unwrap();
        let routes = mailbox
            .thread_targets("!room:x", vec!["$event", "$reply"])
            .await
            .unwrap();
        assert_eq!(routes["$event"].persona, "*");
        assert_eq!(routes["$event"].addressed_root, None);
        assert_eq!(routes["$reply"].persona, "writer_agent");
        assert_eq!(routes["$reply"].addressed_root, None);
        assert!(mailbox
            .thread_targets("!other:x", vec!["$event", "$reply"])
            .await
            .unwrap()
            .is_empty());

        let mail = mailbox.check("writer_agent", false, None).await.unwrap();
        assert_eq!(mail[1].event_id, "$reply");
        assert_eq!(mail[1].matrix.as_ref(), Some(&matrix));
    }

    /// #561: a lookup returns the routes of the events it names and none of
    /// the room's others, however the ids are ordered or repeated. A saved
    /// target still comes before a retained delivery, a retained delivery
    /// still answers for an event with no saved target, and an event with
    /// neither is left out.
    #[tokio::test]
    async fn thread_targets_return_only_the_events_asked_for() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        for (room, root, persona, event) in [
            ("!room:x", "$root", "writer_agent", "$saved"),
            ("!room:x", "$first", "reviewer_agent", "$a"),
            ("!room:x", "$second", "reviewer_agent", "$b"),
            ("!room:x", "$third", "reviewer_agent", "$c"),
            ("!room:x", "$quiet", "editor_agent", "$unasked"),
            ("!elsewhere:x", "$root", "editor_agent", "$saved"),
        ] {
            mailbox
                .record_thread_target(room, root, persona, event)
                .await
                .unwrap();
        }
        // `$saved` is also still on file as mail; only `$broadcast` relies on it.
        for (event, to) in [("$saved", "writer_agent"), ("$broadcast", "*")] {
            mailbox
                .deliver(
                    "writer_agent",
                    "!room:x",
                    event,
                    "@human:x",
                    &env("@human:x", to, "hello"),
                )
                .await
                .unwrap();
        }
        let saved = |root: &str, persona: &str| ThreadTarget {
            persona: persona.to_owned(),
            addressed_root: Some(root.to_owned()),
        };

        // One saved id twice, a retained broadcast and an id never seen.
        assert_eq!(
            mailbox
                .thread_targets(
                    "!room:x",
                    vec!["$saved", "$broadcast", "$saved", "$missing"]
                )
                .await
                .unwrap(),
            std::collections::HashMap::from([
                ("$saved".to_owned(), saved("$root", "writer_agent")),
                (
                    "$broadcast".to_owned(),
                    ThreadTarget {
                        persona: "*".to_owned(),
                        addressed_root: None,
                    }
                ),
            ]),
            "exactly the two events on record, the saved target ahead of the delivery"
        );
        // Ids arrive in room order, which is not the order they sort in.
        assert_eq!(
            mailbox
                .thread_targets("!room:x", vec!["$saved", "$c", "$b", "$a"])
                .await
                .unwrap(),
            std::collections::HashMap::from([
                ("$saved".to_owned(), saved("$root", "writer_agent")),
                ("$a".to_owned(), saved("$first", "reviewer_agent")),
                ("$b".to_owned(), saved("$second", "reviewer_agent")),
                ("$c".to_owned(), saved("$third", "reviewer_agent")),
            ])
        );
        assert_eq!(
            mailbox
                .thread_targets("!elsewhere:x", vec!["$saved", "$a", "$broadcast"])
                .await
                .unwrap(),
            std::collections::HashMap::from([(
                "$saved".to_owned(),
                saved("$root", "editor_agent")
            )]),
            "another room's saved targets and deliveries stay out of the answer"
        );
    }

    /// #561: saved targets are read in place, and one nobody asked about is
    /// still read in full. A row that is not text fails the lookup, as it did
    /// when every row was copied out, instead of dropping out of it unseen.
    #[tokio::test]
    async fn a_thread_target_that_is_not_text_fails_a_lookup_for_another_event() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        mailbox
            .record_thread_target("!room:x", "$root", "writer_agent", "$saved")
            .await
            .unwrap();
        for (room, event_id, thread_root, persona) in [
            ("!event:x", "x'ff'", "'$root'", "'writer_agent'"),
            ("!root:x", "'$event'", "x'ff'", "'writer_agent'"),
            ("!persona:x", "'$event'", "'$root'", "x'ff'"),
        ] {
            mailbox
                .conn
                .lock()
                .await
                .execute(
                    &format!(
                        "INSERT INTO thread_targets (room_id, event_id, thread_root, persona) \
                         VALUES (?1, {event_id}, {thread_root}, {persona})"
                    ),
                    [room],
                )
                .unwrap();
            let err = mailbox
                .thread_targets(room, vec!["$saved"])
                .await
                .unwrap_err();
            assert!(
                format!("{err:#}").contains("reading thread target column"),
                "{room}: {err:#}"
            );
        }
        assert_eq!(
            mailbox
                .thread_targets("!room:x", vec!["$saved"])
                .await
                .unwrap()
                .len(),
            1,
            "a room without such a row is unaffected"
        );
    }

    /// #561: what a lookup asks of the allocator follows the events it names,
    /// not how many targets the room has saved. With the room at its cap, a
    /// saved target costs its key, its root, its persona and the map's table,
    /// and an event the store never saw costs nothing. Each used to copy out
    /// every row of the room: three strings apiece, 1,500 in all.
    #[tokio::test]
    async fn a_lookup_copies_only_the_thread_targets_asked_for() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        for i in 0..MAX_THREAD_TARGETS_PER_ROOM {
            let id = format!("$root{i}");
            mailbox
                .record_thread_target("!room:x", &id, "writer_agent", &id)
                .await
                .unwrap();
        }
        for (event_id, found, allowed) in [("$root7", 1, 4), ("$missing", 0, 0)] {
            let replay_ids = vec![event_id];
            let before = crate::test_support::allocations();
            let routes = mailbox.thread_targets("!room:x", replay_ids).await.unwrap();
            let allocations = crate::test_support::allocations() - before;
            assert_eq!(routes.len(), found, "{event_id}");
            assert!(
                allocations <= allowed,
                "{allocations} allocations looking up {event_id} among {} saved targets",
                MAX_THREAD_TARGETS_PER_ROOM
            );
        }
    }

    #[tokio::test]
    async fn thread_targets_are_capped_per_room_oldest_first() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let cap = MAX_THREAD_TARGETS_PER_ROOM as usize;
        for i in 0..cap + 3 {
            let id = format!("$root{i}");
            mailbox
                .record_thread_target("!room:x", &id, "writer_agent", &id)
                .await
                .unwrap();
        }
        mailbox
            .record_thread_target("!elsewhere:x", "$root0", "writer_agent", "$root0")
            .await
            .unwrap();
        let kept = mailbox.thread_targets("!room:x", vec![]).await.unwrap();
        assert_eq!(kept.len(), cap);
        assert!(!kept.contains_key("$root2"), "the oldest rows are dropped");
        assert!(kept.contains_key("$root3"));
        assert_eq!(
            mailbox
                .thread_targets("!elsewhere:x", vec![])
                .await
                .unwrap()
                .len(),
            1,
            "another room's rows do not count toward the cap"
        );
    }

    /// #434: re-addressing a thread makes it the room's newest, so with the
    /// room at its cap the next new thread displaces the oldest one that was
    /// not refreshed. Another room's rows, older and newer, are untouched.
    #[tokio::test]
    async fn a_refreshed_thread_target_outlives_the_next_one_recorded_at_the_cap() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let cap = MAX_THREAD_TARGETS_PER_ROOM as usize;
        let root = |i: usize| format!("$root{i}");
        let own = |room, id: &str, persona| (room, id.to_owned(), persona, id.to_owned());
        let mut recorded = vec![own("!elsewhere:x", "$early", "writer_agent")];
        recorded.extend((0..cap).map(|i| own("!room:x", &root(i), "writer_agent")));
        recorded.push(own("!elsewhere:x", "$late", "writer_agent"));
        // The room is at its cap: refresh its oldest thread, then add one.
        recorded.push(("!room:x", root(0), "reviewer_agent", "$reply".to_owned()));
        recorded.push(own("!room:x", "$new", "writer_agent"));
        for (room, thread_root, persona, event_id) in &recorded {
            mailbox
                .record_thread_target(room, thread_root, persona, event_id)
                .await
                .unwrap();
        }

        let kept = mailbox.thread_targets("!room:x", vec![]).await.unwrap();
        assert_eq!(kept.len(), cap);
        assert_eq!(
            kept.get("$reply"),
            Some(&ThreadTarget {
                persona: "reviewer_agent".to_owned(),
                addressed_root: Some(root(0)),
            }),
            "the refreshed thread is kept, under the event that refreshed it"
        );
        assert!(!kept.contains_key(&root(0)), "replaced, not kept twice");
        assert!(
            !kept.contains_key(&root(1)),
            "the oldest thread left is dropped"
        );
        assert!(kept.contains_key(&root(2)));
        assert!(kept.contains_key("$new"));

        let elsewhere = mailbox
            .thread_targets("!elsewhere:x", vec![])
            .await
            .unwrap();
        let mut ids: Vec<_> = elsewhere.keys().map(String::as_str).collect();
        ids.sort_unstable();
        assert_eq!(ids, ["$early", "$late"]);
    }

    /// #667: what SQLite plans for [`CAP_THREAD_TARGETS_SQL`] must find the
    /// cutoff by stepping through `idx_thread_targets_room`, which holds a
    /// room's rows in rowid order, and never by sorting the room.
    fn assert_the_thread_target_cap_reads_the_room_index(conn: &Connection) {
        let mut explain = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {CAP_THREAD_TARGETS_SQL}"))
            .unwrap();
        let plan: Vec<String> = explain
            .query_map(params!["!room:x", MAX_THREAD_TARGETS_PER_ROOM], |row| {
                row.get("detail")
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(
            plan.iter().all(|step| !step.contains("TEMP B-TREE")),
            "the cap sorts: {plan:#?}"
        );
        // One read finds the cutoff and one finds the rows at or below it.
        let reads: Vec<_> = plan
            .iter()
            .filter(|step| step.contains("thread_targets"))
            .collect();
        assert_eq!(reads.len(), 2, "{plan:#?}");
        assert!(
            reads
                .iter()
                .all(|step| step.contains("INDEX idx_thread_targets_room (room_id=?")),
            "the cap reads something other than the room index: {plan:#?}"
        );
    }

    /// #667: the cap's own statement, run on a room one row over its cap,
    /// drops exactly the oldest row and sorts nothing to find it.
    #[tokio::test]
    async fn capping_thread_targets_walks_the_room_index_without_sorting() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let cap = MAX_THREAD_TARGETS_PER_ROOM as usize;
        for i in 0..cap {
            let id = format!("$root{i}");
            mailbox
                .record_thread_target("!room:x", &id, "writer_agent", &id)
                .await
                .unwrap();
        }
        let conn = mailbox.conn.lock().await;
        assert_the_thread_target_cap_reads_the_room_index(&conn);

        // Past the cap without the statement that enforces it.
        conn.execute(
            "INSERT INTO thread_targets (room_id, thread_root, persona, event_id) \
             VALUES ('!room:x', '$new', 'writer_agent', '$new')",
            [],
        )
        .unwrap();
        let mut trim = conn.prepare(CAP_THREAD_TARGETS_SQL).unwrap();
        let dropped = trim
            .execute(params!["!room:x", MAX_THREAD_TARGETS_PER_ROOM])
            .unwrap();
        assert_eq!(dropped, 1);
        assert_eq!(
            trim.get_status(rusqlite::StatementStatus::Sort),
            0,
            "finding the cutoff sorted the room"
        );
        let oldest: String = conn
            .query_row(
                "SELECT thread_root FROM thread_targets WHERE room_id = '!room:x' \
                 ORDER BY rowid LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(oldest, "$root1", "only `$root0` was over the cap");
    }

    /// #667: a store written before `idx_thread_targets_room` existed gains
    /// it on its next open, and the cap that index now serves still counts
    /// each room alone and still drops the thread addressed longest ago.
    ///
    /// Three rooms sit at the cap with their rows interleaved, so a rowid
    /// cutoff in one falls among the rows of the other two, and the thread
    /// roots sort in an order that says nothing about their age.
    #[tokio::test]
    async fn an_upgraded_store_caps_thread_targets_per_room_oldest_first_across_reopens() {
        const ROOMS: [&str; 3] = ["!a:x", "!b:x", "!c:x"];
        let cap = MAX_THREAD_TARGETS_PER_ROOM as usize;
        let root = |i: usize| format!("$root{:03}", (i * 127 + 250) % cap);
        let target = |persona: &str, thread_root: String| ThreadTarget {
            persona: persona.to_owned(),
            addressed_root: Some(thread_root),
        };
        let own = |i: usize| (root(i), target("writer_agent", root(i)));
        let dir = Scratch::new("sh-mbx-thread-targets");
        let db_path = dir.join("mailbox.sqlite3");
        {
            // The table as #302 created it: the primary key's index is the
            // only one. That key also rejects a repeated root, so this
            // fixture fails here unless `root` names `cap` distinct threads.
            let old = Connection::open(&db_path).unwrap();
            old.execute_batch(
                "CREATE TABLE thread_targets (
                    room_id     TEXT NOT NULL,
                    thread_root TEXT NOT NULL,
                    persona     TEXT NOT NULL,
                    event_id    TEXT NOT NULL,
                    PRIMARY KEY (room_id, thread_root)
                );
                BEGIN;",
            )
            .unwrap();
            for i in 0..cap {
                for room in ROOMS {
                    old.execute(
                        "INSERT INTO thread_targets (room_id, thread_root, persona, event_id) \
                         VALUES (?1, ?2, 'writer_agent', ?2)",
                        params![room, root(i)],
                    )
                    .unwrap();
                }
            }
            old.execute_batch("COMMIT").unwrap();
        }

        {
            let upgraded = Mailbox::open(&db_path).unwrap();
            assert_the_thread_target_cap_reads_the_room_index(&*upgraded.conn.lock().await);
            // One room's oldest thread is addressed again, which makes it
            // that room's newest and leaves the room at its cap.
            upgraded
                .record_thread_target("!b:x", &root(0), "reviewer_agent", "$reply")
                .await
                .unwrap();
        }
        {
            let reopened = Mailbox::open(&db_path).unwrap();
            let kept = reopened.thread_targets("!b:x", vec![]).await.unwrap();
            assert_eq!(kept.len(), cap, "a refresh at the cap drops nothing");
            reopened
                .record_thread_target("!b:x", "$new", "writer_agent", "$new")
                .await
                .unwrap();
        }

        let reopened = Mailbox::open(&db_path).unwrap();
        assert_the_thread_target_cap_reads_the_room_index(&*reopened.conn.lock().await);
        let untouched: std::collections::HashMap<_, _> = (0..cap).map(own).collect();
        let mut capped: std::collections::HashMap<_, _> = (2..cap).map(own).collect();
        capped.insert("$reply".to_owned(), target("reviewer_agent", root(0)));
        capped.insert("$new".to_owned(), target("writer_agent", "$new".to_owned()));
        for room in ROOMS {
            let kept = reopened.thread_targets(room, vec![]).await.unwrap();
            // The events of the old store that no longer name a thread.
            let gone: Vec<_> = (0..cap)
                .map(root)
                .filter(|event_id| !kept.contains_key(event_id))
                .collect();
            if room == "!b:x" {
                assert_eq!(
                    gone,
                    [root(0), root(1)],
                    "`$reply` replaced the oldest address and only the next-oldest expired"
                );
                assert_eq!(kept, capped);
            } else {
                assert!(gone.is_empty(), "{room} lost {gone:?}");
                assert_eq!(kept, untouched, "{room}");
            }
        }
    }

    /// #323: a handoff's logical `in_reply_to` and a nested extension field
    /// are stored inside the envelope column and survive a store reopen, with
    /// the event's native reply target still riding beside them in `matrix`.
    #[tokio::test]
    async fn check_after_reopen_preserves_envelope_extensions() {
        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let db_path = dir.join("mailbox.sqlite3");
        // Exactly what `on_message` hands the mailbox: the envelope as
        // decoded by `from_event_json`, plus the event's own Matrix metadata.
        let content = serde_json::json!({
            "msgtype": "m.text",
            "body": "x",
            "m.relates_to": {"m.in_reply_to": {"event_id": "$native"}},
            crate::envelope::ENVELOPE_KEY: {
                "v": 1,
                "from": "writer_agent",
                "to": "research_agent",
                "type": "handoff",
                "task_id": "source_check",
                "in_reply_to": "request_7",
                "body": "confirm sources",
                "x_trace": {"parent": {"id": 7}, "tags": ["a", "b"]},
            }
        });
        let crate::envelope::Inbound::Envelope { env, .. } =
            crate::envelope::from_event_json(&content, "@safehoused-hostb:x", &[], None)
        else {
            panic!("expected Envelope");
        };
        let matrix = crate::envelope::matrix_meta_from_content(&content);
        {
            let mailbox = Mailbox::open(&db_path).unwrap();
            mailbox
                .deliver_with_matrix(
                    &["research_agent"],
                    "!room:x",
                    "$1",
                    "@safehoused-hostb:x",
                    &env,
                    std::future::ready(matrix),
                )
                .await
                .unwrap();
        }

        let reopened = Mailbox::open(&db_path).unwrap();
        // Stored at the envelope's top level — no wrapper of the daemon's own.
        let stored: String = {
            let conn = reopened.conn.lock().await;
            conn.query_row("SELECT envelope FROM messages", [], |row| row.get(0))
                .unwrap()
        };
        let stored: serde_json::Value = serde_json::from_str(&stored).unwrap();
        assert_eq!(
            stored,
            serde_json::json!({
                "v": 1,
                "from": "writer_agent",
                "to": "research_agent",
                "type": "handoff",
                "task_id": "source_check",
                "in_reply_to": "request_7",
                "body": "confirm sources",
                "x_trace": {"parent": {"id": 7}, "tags": ["a", "b"]},
            })
        );

        let got = reopened.check("research_agent", true, None).await.unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].envelope.in_reply_to.as_deref(), Some("request_7"));
        assert_eq!(
            got[0].envelope.extra["x_trace"],
            serde_json::json!({"parent": {"id": 7}, "tags": ["a", "b"]})
        );
        assert_eq!(got[0].envelope.kind, "handoff");
        assert_eq!(got[0].envelope.task_id.as_deref(), Some("source_check"));
        assert_eq!(
            got[0]
                .matrix
                .as_ref()
                .and_then(|m| m.in_reply_to.as_deref()),
            Some("$native")
        );

        std::fs::remove_dir_all(dir).ok();
    }

    /// #323: a row written by a daemon older than this change has no
    /// `in_reply_to` and no extension keys. It still decodes, reads back as
    /// the plain envelope it always was, and gains no keys on the way out.
    #[tokio::test]
    async fn check_reads_an_envelope_stored_before_extensions_existed() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let stored = r#"{"v":1,"from":"writer_agent","to":"research_agent","type":"handoff","task_id":"source_check","body":"confirm sources"}"#;
        {
            let conn = mailbox.conn.lock().await;
            conn.execute(
                "INSERT INTO messages (persona, room_id, event_id, sender, envelope) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    "research_agent",
                    "!room:x",
                    "$old",
                    "@safehoused-hostb:x",
                    stored
                ],
            )
            .unwrap();
        }
        let got = mailbox.check("research_agent", true, None).await.unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].event_id, "$old");
        assert_eq!(got[0].envelope.kind, "handoff");
        assert!(got[0].envelope.in_reply_to.is_none());
        assert!(got[0].envelope.extra.is_empty());
        assert_eq!(serde_json::to_string(&got[0].envelope).unwrap(), stored);
    }

    #[tokio::test]
    async fn matrix_metadata_round_trips_and_is_absent_when_empty() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        let meta = MatrixMeta {
            in_reply_to: Some("$e".to_owned()),
            ..Default::default()
        };
        let e = env("@robb:x", "writer_agent", "hi");
        mailbox
            .deliver_with_matrix(
                &["writer_agent"],
                "!r:x",
                "$1",
                "@robb:x",
                &e,
                std::future::ready(meta.clone()),
            )
            .await
            .unwrap();
        mailbox
            .deliver_with_matrix(
                &["writer_agent"],
                "!r:x",
                "$2",
                "@robb:x",
                &e,
                std::future::ready(MatrixMeta::default()),
            )
            .await
            .unwrap();
        let stored_null: bool = mailbox
            .conn
            .lock()
            .await
            .query_row(
                "SELECT matrix IS NULL FROM messages WHERE event_id = '$2'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(stored_null, "empty metadata is stored as NULL");
        let got = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(got[0].matrix.as_ref(), Some(&meta));
        assert!(got[1].matrix.is_none());
    }

    /// #435: a `MailboxEntry` serializes as its `check` reply entry. `matrix`
    /// and `redaction` are keys only when they have something to say: never
    /// `null`, and never a `matrix` of `{}`.
    #[test]
    fn entry_serializes_as_its_check_reply_entry() {
        let plain = MailboxEntry {
            room_id: "!r:x".to_owned(),
            event_id: "$1".to_owned(),
            sender: "@robb:x".to_owned(),
            envelope: env("@robb:x", "writer_agent", "hi"),
            matrix: None,
            redaction: None,
        };
        let four_keys = serde_json::json!({
            "room_id": "!r:x",
            "event_id": "$1",
            "sender": "@robb:x",
            "envelope": {
                "v": 1, "from": "@robb:x", "to": "writer_agent", "type": "chat", "body": "hi",
            },
        });
        assert_eq!(serde_json::to_value(&plain).unwrap(), four_keys);
        let empty_matrix = MailboxEntry {
            matrix: Some(MatrixMeta::default()),
            ..plain.clone()
        };
        assert_eq!(serde_json::to_value(&empty_matrix).unwrap(), four_keys);

        let full = MailboxEntry {
            matrix: Some(MatrixMeta {
                in_reply_to: Some("$e".to_owned()),
                ..Default::default()
            }),
            redaction: Some(RedactionMeta {
                redacts: "$gone".to_owned(),
            }),
            ..plain
        };
        let mut six_keys = four_keys;
        six_keys["matrix"] = serde_json::json!({"in_reply_to": "$e"});
        six_keys["redaction"] = serde_json::json!({"redacts": "$gone"});
        assert_eq!(serde_json::to_value(&full).unwrap(), six_keys);
    }

    // ---- #229: durable redaction notifications ------------------------------

    /// Deliver a redaction notification to one persona.
    async fn deliver_one_redaction(
        mailbox: &Mailbox,
        persona: &str,
        event_id: &str,
        redacts: &str,
    ) -> anyhow::Result<()> {
        mailbox
            .deliver_redaction(
                &[persona.to_owned()],
                "!room:x",
                event_id,
                "@redactor:x",
                redacts,
            )
            .await
    }

    #[tokio::test]
    async fn redaction_notification_round_trips_with_explicit_metadata() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        deliver_one_redaction(&mailbox, "writer_agent", "$redaction1", "$target1")
            .await
            .unwrap();
        let got = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(got.len(), 1);
        let entry = &got[0];
        assert_eq!(entry.room_id, "!room:x");
        assert_eq!(
            entry.event_id, "$redaction1",
            "the entry's event_id is the redaction event's own id"
        );
        assert_eq!(entry.sender, "@redactor:x");
        assert_eq!(
            entry.redaction.as_ref(),
            Some(&RedactionMeta {
                redacts: "$target1".to_owned()
            }),
            "the explicit target rides the row, not just the envelope body"
        );
        // The stored envelope is the daemon-synthesized compatibility shape:
        // plain v1 chat from the reserved safehouse persona, prose body.
        assert_eq!(entry.envelope.from, crate::envelope::DAEMON_PERSONA);
        assert_eq!(entry.envelope.kind, "chat");
        assert_eq!(
            entry.envelope.body,
            "redaction: @redactor:x redacted $target1 in !room:x"
        );
    }

    #[tokio::test]
    async fn re_observed_redaction_files_exactly_one_row() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        for _ in 0..3 {
            deliver_one_redaction(&mailbox, "writer_agent", "$redaction1", "$target1")
                .await
                .unwrap();
        }
        let got = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(
            got.len(),
            1,
            "sync replay overlap must not duplicate a redaction per persona"
        );
    }

    #[tokio::test]
    async fn distinct_redactions_remain_distinct_rows() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        deliver_one_redaction(&mailbox, "writer_agent", "$redaction1", "$target1")
            .await
            .unwrap();
        deliver_one_redaction(&mailbox, "writer_agent", "$redaction2", "$target2")
            .await
            .unwrap();
        // Same target redacted twice (a re-redaction) is still two distinct
        // redaction *events* — the idempotency key is the event id.
        deliver_one_redaction(&mailbox, "writer_agent", "$redaction3", "$target1")
            .await
            .unwrap();
        let got = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(got.len(), 3);
        let targets: Vec<_> = got
            .iter()
            .map(|e| e.redaction.as_ref().unwrap().redacts.clone())
            .collect();
        assert_eq!(targets, vec!["$target1", "$target2", "$target1"]);
    }

    #[tokio::test]
    async fn redactions_interleave_with_messages_in_arrival_order() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        mailbox
            .deliver(
                "writer_agent",
                "!room:x",
                "$msg1",
                "@robb:x",
                &env("@robb:x", "writer_agent", "first"),
            )
            .await
            .unwrap();
        deliver_one_redaction(&mailbox, "writer_agent", "$redaction1", "$msg1")
            .await
            .unwrap();
        mailbox
            .deliver(
                "writer_agent",
                "!room:x",
                "$msg2",
                "@robb:x",
                &env("@robb:x", "writer_agent", "second"),
            )
            .await
            .unwrap();

        // Peek first: the full interleaved backlog, oldest first, idempotent.
        let peek1 = mailbox.check("writer_agent", false, None).await.unwrap();
        let peek2 = mailbox.check("writer_agent", false, None).await.unwrap();
        for got in [&peek1, &peek2] {
            assert_eq!(got.len(), 3);
            assert!(got[0].redaction.is_none(), "an ordinary message row");
            assert_eq!(got[1].redaction.as_ref().unwrap().redacts, "$msg1");
            assert!(got[2].redaction.is_none());
        }

        // Consuming advances past exactly what was returned.
        let consumed = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(consumed.len(), 3);
        let after = mailbox.check("writer_agent", true, None).await.unwrap();
        assert!(after.is_empty());
    }

    #[tokio::test]
    async fn redaction_notification_survives_a_reopen() {
        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let db_path = dir.join("mailbox.sqlite3");
        {
            let mailbox = Mailbox::open(&db_path).unwrap();
            deliver_one_redaction(&mailbox, "writer_agent", "$redaction1", "$target1")
                .await
                .unwrap();
        }
        let reopened = Mailbox::open(&db_path).unwrap();
        let got = reopened.check("writer_agent", true, None).await.unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].event_id, "$redaction1");
        assert_eq!(got[0].redaction.as_ref().unwrap().redacts, "$target1");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn redaction_metadata_counts_toward_the_byte_budget() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        for i in 0..5 {
            deliver_one_redaction(
                &mailbox,
                "writer_agent",
                &format!("$redaction{i}"),
                "$target",
            )
            .await
            .unwrap();
        }
        // A budget that fits only the first row: one row returned, the rest
        // accurately reported as remaining — same accounting as #190.
        let first = mailbox
            .check_bounded("writer_agent", true, None, 1)
            .await
            .unwrap();
        assert_eq!(first.len(), 1, "a zero-ish budget still returns one row");
        assert_eq!(first.remaining, 4);
        assert!(first.more_available);
    }

    #[tokio::test]
    async fn pre_existing_mailbox_db_without_redacts_column_is_upgraded() {
        let dir = Scratch::new("sh-mbx-redacts");
        let path = dir.join("mailbox.db");
        let e = env("@robb:x", "writer_agent", "old row");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE messages (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT, persona TEXT NOT NULL,
                    room_id TEXT NOT NULL, event_id TEXT NOT NULL,
                    sender TEXT NOT NULL, envelope TEXT NOT NULL, matrix TEXT);
                 CREATE TABLE cursors (persona TEXT PRIMARY KEY, seq INTEGER NOT NULL);",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO messages (persona, room_id, event_id, sender, envelope) \
                 VALUES ('writer_agent', '!r:x', '$old', '@robb:x', ?1)",
                params![serde_json::to_string(&e).unwrap()],
            )
            .unwrap();
        }
        // Opening twice also proves the guarded ALTER and index creation are
        // idempotent, and that an existing ordinary row coexists with the new
        // unique index.
        drop(Mailbox::open(&path).unwrap());
        let mailbox = Mailbox::open(&path).unwrap();
        deliver_one_redaction(&mailbox, "writer_agent", "$redaction1", "$old")
            .await
            .unwrap();
        let got = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(got.len(), 2);
        // The pre-existing ordinary row is untouched: no redaction metadata.
        assert!(got[0].redaction.is_none());
        assert_eq!(got[0].envelope.body, "old row");
        // The new redaction row targets it explicitly.
        assert_eq!(got[1].event_id, "$redaction1");
        assert_eq!(got[1].redaction.as_ref().unwrap().redacts, "$old");
    }

    #[tokio::test]
    async fn redaction_notifications_are_independent_per_persona() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        deliver_one_redaction(&mailbox, "writer_agent", "$redaction1", "$target1")
            .await
            .unwrap();
        let writer = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(writer.len(), 1);
        // The other persona's mailbox (and cursor) is its own — the same
        // redaction is deliverable there independently, deduplicated by
        // persona, not globally.
        deliver_one_redaction(&mailbox, "research_agent", "$redaction1", "$target1")
            .await
            .unwrap();
        let research = mailbox.check("research_agent", true, None).await.unwrap();
        assert_eq!(research.len(), 1);
        assert_eq!(research[0].event_id, "$redaction1");
    }

    #[tokio::test]
    async fn pre_existing_mailbox_db_without_matrix_column_is_upgraded() {
        let dir = Scratch::new("sh-mbx");
        let path = dir.join("mailbox.db");
        let e = env("@robb:x", "writer_agent", "old row");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE messages (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT, persona TEXT NOT NULL,
                    room_id TEXT NOT NULL, event_id TEXT NOT NULL,
                    sender TEXT NOT NULL, envelope TEXT NOT NULL);
                 CREATE TABLE cursors (persona TEXT PRIMARY KEY, seq INTEGER NOT NULL);",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO messages (persona, room_id, event_id, sender, envelope) \
                 VALUES ('writer_agent', '!r:x', '$old', '@robb:x', ?1)",
                params![serde_json::to_string(&e).unwrap()],
            )
            .unwrap();
        }
        // Opening twice also proves the guarded ALTER is idempotent.
        drop(Mailbox::open(&path).unwrap());
        let mailbox = Mailbox::open(&path).unwrap();
        mailbox
            .deliver_with_matrix(
                &["writer_agent"],
                "!r:x",
                "$new",
                "@robb:x",
                &e,
                std::future::ready(MatrixMeta {
                    mentions: vec!["@bot:x".to_owned()],
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        let got = mailbox.check("writer_agent", true, None).await.unwrap();
        assert_eq!(got.len(), 2);
        assert!(got[0].matrix.is_none());
        assert_eq!(got[1].matrix.as_ref().unwrap().mentions, vec!["@bot:x"]);
    }

    /// #364: a store written before `evicted.acked` existed keeps its pending
    /// count, and that count can be acknowledged.
    #[tokio::test]
    async fn an_older_evicted_table_gains_the_acknowledged_column() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE evicted (persona TEXT PRIMARY KEY, unread INTEGER NOT NULL);
             INSERT INTO evicted VALUES ('writer_agent', 3);",
        )
        .unwrap();
        let mailbox = Mailbox::from_connection(conn).unwrap();
        mailbox
            .deliver(
                "writer_agent",
                "!room:x",
                "$event",
                "@robb:x",
                &env("@robb:x", "writer_agent", "hi"),
            )
            .await
            .unwrap();
        let reply = mailbox.check("writer_agent", false, None).await.unwrap();
        assert_eq!(reply.evicted_unread, 3);
        mailbox
            .ack("writer_agent", &reply.ack_token.unwrap())
            .await
            .unwrap();
        let reply = mailbox.check("writer_agent", false, None).await.unwrap();
        assert_eq!(reply.evicted_unread, 0);
    }

    /// #462: the queue checks ask whether a room holds more than a number of
    /// events. The answer is per room, counts history rows, is not moved by
    /// queueing an event again, and is the same after a reopen.
    #[tokio::test]
    async fn deferred_exceeds_tracks_each_rooms_depth_across_a_reopen() {
        use crate::deferred::MAX_WAITING_PER_ROOM as LIMIT;

        /// Queue `$e<n>` in `room` for each `n`; the odd ones are history.
        /// One commit for the lot: a sync to disk per event is most of a
        /// minute on a busy host.
        async fn queue(mailbox: &Mailbox, room: &str, events: std::ops::Range<usize>) {
            mailbox.conn.lock().await.execute_batch("BEGIN").unwrap();
            for n in events {
                mailbox
                    .defer(room, &format!("$e{n}"), "{}", n % 2 == 0, None)
                    .await
                    .unwrap();
            }
            mailbox.conn.lock().await.execute_batch("COMMIT").unwrap();
        }

        /// `room` holds exactly `depth` events.
        async fn assert_depth(mailbox: &Mailbox, room: &str, depth: usize) {
            for limit in [0, 1, LIMIT - 1, LIMIT, LIMIT + 1, usize::MAX] {
                assert_eq!(
                    mailbox.deferred_exceeds(room, limit).await.unwrap(),
                    depth > limit,
                    "{room} holding {depth} events, asked about {limit}"
                );
            }
        }

        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let db_path = dir.join("mailbox.sqlite3");
        let (busy, quiet, empty) = ("!busy:x", "!quiet:x", "!empty:x");
        let mut mailbox = Mailbox::open(&db_path).unwrap();
        // The same event ID as the busy room's first: each room's own event.
        queue(&mailbox, quiet, 0..1).await;
        let mut queued = 0;
        for depth in [0, 1, LIMIT, LIMIT + 1] {
            queue(&mailbox, busy, queued..depth).await;
            queued = depth;
            // Queued again: still one event each.
            queue(&mailbox, busy, 0..depth).await;
            queue(&mailbox, quiet, 0..1).await;
            for reopened in [false, true] {
                if reopened {
                    drop(mailbox);
                    mailbox = Mailbox::open(&db_path).unwrap();
                }
                assert_depth(&mailbox, busy, depth).await;
                assert_depth(&mailbox, quiet, 1).await;
                assert_depth(&mailbox, empty, 0).await;
            }
        }

        // Routing the head brings the room back to the limit, not past it.
        let head = mailbox.deferred_head(busy).await.unwrap().unwrap();
        assert_eq!(head.event_id, "$e0");
        mailbox.remove_deferred(busy, head.seq).await.unwrap();
        assert_depth(&mailbox, busy, LIMIT).await;
        assert_depth(&mailbox, quiet, 1).await;
        std::fs::remove_dir_all(dir).ok();
    }

    /// What SQLite does to answer `sql`: the `detail` of each step of its
    /// query plan.
    async fn query_plan(mailbox: &Mailbox, sql: &str) -> Vec<String> {
        let conn = mailbox.conn.lock().await;
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let unbound = vec![rusqlite::types::Null; stmt.parameter_count()];
        let steps = stmt
            .query_map(rusqlite::params_from_iter(unbound), |row| row.get("detail"))
            .unwrap();
        steps.collect::<rusqlite::Result<_>>().unwrap()
    }

    /// #571: each of the two reads made for every queued event goes straight
    /// to its rows, however many events the room has waiting.
    async fn assert_queue_reads_use_their_indexes(mailbox: &Mailbox) {
        // The room's first entry in queue order, with nothing to sort.
        let head = query_plan(mailbox, DEFERRED_HEAD_SQL).await;
        assert!(
            head.iter()
                .any(|step| step.contains("INDEX idx_deferred_room_seq (room_id=?)")),
            "{head:?}"
        );
        assert!(
            !head.iter().any(|step| step.contains("TEMP B-TREE")),
            "{head:?}"
        );
        // Found by room and target together, not by looking through the room.
        let targets = query_plan(mailbox, DEFERRED_TARGETS_SQL).await;
        assert!(
            targets
                .iter()
                .any(|step| step.contains("INDEX idx_deferred_target (room_id=? AND target=?)")),
            "{targets:?}"
        );
    }

    #[tokio::test]
    async fn a_new_queue_answers_its_per_event_reads_from_indexes() {
        let mailbox = Mailbox::open_in_memory().unwrap();
        assert_queue_reads_use_their_indexes(&mailbox).await;
    }

    /// #571: a queue written before its indexes existed gains them when the
    /// store is next opened, and is routed exactly as it would have been.
    #[tokio::test]
    async fn an_older_queue_gains_its_indexes_and_is_routed_in_the_same_order() {
        const A: &str = "!a:x";
        const B: &str = "!b:x";
        // As queued: the rooms interleaved, and no room in event ID order,
        // which is the order of the table's unique key. Each room has its own
        // `$z`, `$note`, `$history` and `$edit`.
        let queued: [(&str, &str, bool, Option<&str>); 11] = [
            (A, "$z", true, None),
            (B, "$z", true, None),
            (A, "$note", true, None),
            // Targets the `$z` of its own room only.
            (B, "$fix", true, Some("$z")),
            (A, "$history", false, None),
            (B, "$note", true, None),
            // Two events target A's `$note`.
            (A, "$edit", true, Some("$note")),
            (A, "$redaction", true, Some("$note")),
            (B, "$history", false, None),
            (B, "$edit", true, Some("$note")),
            (A, "$m", true, None),
        ];

        /// What each event is queued as, so a read shows whose row it found.
        fn body(room: &str, event_id: &str) -> String {
            format!("{room} {event_id}")
        }

        /// Whether something queued in `room` redacts or edits `event_id`.
        async fn superseded(mailbox: &Mailbox, room: &str, event_id: &str) -> bool {
            mailbox.deferred_targets(room, event_id).await.unwrap()
        }

        /// Take the `count` oldest events off `room`'s queue.
        async fn route(mailbox: &Mailbox, room: &str, count: usize) -> Vec<(String, bool)> {
            let mut routed = Vec::new();
            for _ in 0..count {
                let head = mailbox.deferred_head(room).await.unwrap().unwrap();
                assert_eq!(head.event, body(room, &head.event_id));
                mailbox.remove_deferred(room, head.seq).await.unwrap();
                routed.push((head.event_id, head.deliver));
            }
            routed
        }

        fn events(expected: &[(&str, bool)]) -> Vec<(String, bool)> {
            expected
                .iter()
                .map(|(event_id, deliver)| ((*event_id).to_owned(), *deliver))
                .collect()
        }

        let dir = crate::test_support::tempdir("safehoused-mailbox-test");
        let db_path = dir.join("mailbox.sqlite3");
        {
            // The table as every store before #571 has it.
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "BEGIN;
                 CREATE TABLE deferred (
                     seq      INTEGER PRIMARY KEY AUTOINCREMENT,
                     room_id  TEXT NOT NULL,
                     event_id TEXT NOT NULL,
                     event    TEXT NOT NULL,
                     deliver  INTEGER NOT NULL,
                     target   TEXT,
                     UNIQUE (room_id, event_id)
                 );",
            )
            .unwrap();
            for (room, event_id, deliver, target) in queued {
                conn.execute(
                    "INSERT INTO deferred (room_id, event_id, event, deliver, target) \
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![room, event_id, body(room, event_id), deliver, target],
                )
                .unwrap();
            }
            conn.execute_batch("COMMIT").unwrap();
        }

        // Opened twice: the indexes are created once and then left alone.
        drop(Mailbox::open(&db_path).unwrap());
        let mailbox = Mailbox::open(&db_path).unwrap();
        assert_queue_reads_use_their_indexes(&mailbox).await;

        // Queued again, as after a sync overlap: each keeps its place, its
        // body and its target. A new event goes to the back of its room.
        mailbox
            .defer(A, "$note", "again", true, Some("$z"))
            .await
            .unwrap();
        mailbox
            .defer(B, "$fix", "again", false, None)
            .await
            .unwrap();
        mailbox
            .defer(A, "$new", &body(A, "$new"), true, None)
            .await
            .unwrap();
        assert_eq!(mailbox.deferred_rooms().await.unwrap(), [A, B]);

        // B's `$fix` says nothing about the `$z` of A.
        assert!(!superseded(&mailbox, A, "$z").await);
        assert!(superseded(&mailbox, B, "$z").await);
        // Nothing targets A's history row or the event at the back.
        assert!(!superseded(&mailbox, A, "$history").await);
        assert!(!superseded(&mailbox, A, "$m").await);

        assert_eq!(
            route(&mailbox, A, 3).await,
            events(&[("$z", true), ("$note", true), ("$history", false)])
        );
        assert_eq!(route(&mailbox, B, 1).await, events(&[("$z", true)]));
        // Both of A's events that target `$note` are still queued.
        assert!(superseded(&mailbox, A, "$note").await);
        assert_eq!(route(&mailbox, A, 1).await, events(&[("$edit", true)]));
        // One of them has gone; the redaction remains.
        assert!(superseded(&mailbox, A, "$note").await);
        assert_eq!(route(&mailbox, A, 1).await, events(&[("$redaction", true)]));
        // Both have gone. B's edit of its own `$note` is still queued, and
        // counts only there.
        assert!(!superseded(&mailbox, A, "$note").await);
        assert!(superseded(&mailbox, B, "$note").await);

        assert!(superseded(&mailbox, B, "$z").await);
        assert_eq!(route(&mailbox, B, 1).await, events(&[("$fix", true)]));
        assert!(!superseded(&mailbox, B, "$z").await);
        assert_eq!(
            route(&mailbox, B, 3).await,
            events(&[("$note", true), ("$history", false), ("$edit", true)])
        );
        assert!(!superseded(&mailbox, B, "$note").await);
        assert!(mailbox.deferred_head(B).await.unwrap().is_none());
        assert_eq!(mailbox.deferred_rooms().await.unwrap(), [A]);

        assert_eq!(
            route(&mailbox, A, 2).await,
            events(&[("$m", true), ("$new", true)])
        );
        assert!(mailbox.deferred_head(A).await.unwrap().is_none());
        assert!(mailbox.deferred_rooms().await.unwrap().is_empty());
        std::fs::remove_dir_all(dir).ok();
    }

    // ---- #848: the queue's room index names `room_id` alone ------------------

    /// The two definitions `idx_deferred_room_seq` has had. Every store
    /// made before #848 has the first and keeps it; a store made since has
    /// the second.
    const ROOM_SEQ_INDEXES: [&str; 2] = [
        "CREATE INDEX idx_deferred_room_seq ON deferred(room_id, seq)",
        "CREATE INDEX idx_deferred_room_seq ON deferred(room_id)",
    ];

    /// Replace the store's room index with the one a build before #848
    /// makes, which names `seq` as well.
    fn create_room_seq_index_as_before_848(conn: &Connection) {
        conn.execute_batch("DROP INDEX idx_deferred_room_seq")
            .unwrap();
        conn.execute_batch(ROOM_SEQ_INDEXES[0]).unwrap();
    }

    /// How this store defines `idx_deferred_room_seq`, and the columns
    /// SQLite keeps in each of its entries, in order: `None` is the rowid
    /// that ends every entry.
    fn room_seq_index(conn: &Connection) -> (String, Vec<Option<String>>) {
        let sql = conn
            .query_row(
                "SELECT sql FROM sqlite_schema WHERE name = 'idx_deferred_room_seq'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let columns = conn
            .prepare("SELECT name FROM pragma_index_xinfo('idx_deferred_room_seq') ORDER BY seqno")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        (sql, columns)
    }

    /// #848: every statement that reads or changes the queue for a room —
    /// the head, the depth, the rooms in wait order, the event IDs, the
    /// removal and the filings left without a queued event — plans the same
    /// against a room index that names `seq` (a store from before #848) as
    /// against one that leaves it to the rowid, and returns and drops the
    /// same rows either way. The head and depth reads go straight to the
    /// room's entries: nothing sorted, nothing stepped through from end to
    /// end.
    ///
    /// Four rooms' events alternate, so every room's entries in the index
    /// have the other rooms' between them. The sequence starts at one and
    /// above five billion, where it no longer fits in 32 bits.
    #[test]
    fn queue_statements_plan_and_answer_alike_from_either_room_index() {
        const ROOMS: [&str; 4] = ["!a:x", "!b:x", "!c:x", "!d:x"];
        const ROUNDS: i64 = 24;

        /// What SQLite does to answer `sql`: its plan, as one line.
        fn plan(conn: &Connection, sql: &str) -> String {
            let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let unbound = vec![rusqlite::types::Null; stmt.parameter_count()];
            let steps = stmt
                .query_map(rusqlite::params_from_iter(unbound), |row| {
                    row.get::<_, String>("detail")
                })
                .unwrap();
            steps
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
                .join(" | ")
        }

        /// The rooms with queued events, the longest waiting first.
        fn rooms(conn: &Connection) -> Vec<String> {
            conn.prepare(DEFERRED_ROOMS_SQL)
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        }

        /// `room`'s first event in queue order — its `seq`, ID and body —
        /// having sorted nothing and stepped through no table from end to
        /// end.
        fn head(conn: &Connection, room: &str) -> (i64, String, String) {
            let mut stmt = conn.prepare(DEFERRED_HEAD_SQL).unwrap();
            let got = stmt
                .query_row([room], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .unwrap();
            assert_ran_without_sorting_or_scanning(&stmt);
            got
        }

        /// Whether `room` holds more than `limit` events, read the same way.
        fn exceeds(conn: &Connection, room: &str, limit: i64) -> bool {
            let mut stmt = conn.prepare_cached(DEFERRED_EXCEEDS_SQL).unwrap();
            let more = stmt.exists(params![room, limit]).unwrap();
            assert_ran_without_sorting_or_scanning(&stmt);
            more
        }

        /// Every filing, as lines.
        fn filed(conn: &Connection) -> Vec<String> {
            conn.prepare(
                "SELECT format('%s %s %s', room_id, event_id, persona) \
                 FROM filed ORDER BY 1",
            )
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
        }

        let column = |name: &str| Some(name.to_owned());
        for first in [1_i64, 5_000_000_001] {
            let mut outcomes = Vec::new();
            for (index, columns) in ROOM_SEQ_INDEXES.iter().zip([
                vec![column("room_id"), column("seq"), None],
                vec![column("room_id"), None],
            ]) {
                let defined = ((*index).to_owned(), columns);
                let case = format!("{} from seq {first}", defined.0);
                // Made by this build, given the index of the layout under
                // test, and opened by this build once more: its declaration
                // finds the name taken, whichever index that is.
                let made = Mailbox::from_connection(Connection::open_in_memory().unwrap())
                    .unwrap()
                    .conn
                    .into_inner();
                if *index == ROOM_SEQ_INDEXES[0] {
                    create_room_seq_index_as_before_848(&made);
                }
                let conn = Mailbox::from_connection(made).unwrap().conn.into_inner();
                assert_eq!(room_seq_index(&conn), defined, "{case}");

                // The `seq` of room slot `s` in round `r` is `first + 4r + s`.
                let seq_of =
                    |slot: usize, round: i64| first + round * ROOMS.len() as i64 + slot as i64;
                for round in 0..ROUNDS {
                    for (slot, room) in ROOMS.iter().enumerate() {
                        // Every third event targets the one before it in
                        // its own room.
                        let event_id = format!("$e{round}");
                        conn.execute(
                            "INSERT INTO deferred (seq, room_id, event_id, event, deliver, target) \
                             VALUES (?1, ?2, ?3, ?4, 1, ?5)",
                            params![
                                seq_of(slot, round),
                                room,
                                event_id,
                                format!("{room} {event_id}"),
                                (round % 3 == 1).then(|| format!("$e{}", round - 1))
                            ],
                        )
                        .unwrap();
                    }
                }
                // Every queued event is filed for a persona, as a delivery
                // files it, and so is one event per room that never was
                // queued.
                for room in ROOMS {
                    for round in 0..ROUNDS {
                        conn.execute(
                            "INSERT INTO filed (room_id, event_id, persona) \
                             VALUES (?1, ?2, 'writer_agent')",
                            params![room, format!("$e{round}")],
                        )
                        .unwrap();
                    }
                    conn.execute(
                        "INSERT INTO filed (room_id, event_id, persona) \
                         VALUES (?1, '$never', 'writer_agent')",
                        [room],
                    )
                    .unwrap();
                }

                let mut seen = Vec::new();
                seen.push(format!(
                    "rooms: {} = {:?}",
                    plan(&conn, DEFERRED_ROOMS_SQL),
                    rooms(&conn)
                ));
                assert_eq!(rooms(&conn), ROOMS, "{case}");
                for (slot, room) in ROOMS.iter().enumerate() {
                    // The room's first entry in the index, with nothing to sort.
                    let head_plan = plan(&conn, DEFERRED_HEAD_SQL);
                    assert!(
                        head_plan.contains("INDEX idx_deferred_room_seq (room_id=?)"),
                        "{case}: {head_plan}"
                    );
                    assert!(!head_plan.contains("TEMP B-TREE"), "{case}: {head_plan}");
                    let got = head(&conn, room);
                    assert_eq!(
                        got,
                        (seq_of(slot, 0), "$e0".to_owned(), format!("{room} $e0")),
                        "{case}"
                    );
                    seen.push(format!("head {room}: {head_plan} = {got:?}"));
                    for limit in [0_i64, 1, ROUNDS - 1, ROUNDS, ROUNDS + 1, i64::MAX] {
                        let more = exceeds(&conn, room, limit);
                        assert_eq!(more, limit < ROUNDS, "{case}: {room} asked about {limit}");
                        seen.push(format!(
                            "exceeds {room} {limit}: {} = {more}",
                            plan(&conn, DEFERRED_EXCEEDS_SQL)
                        ));
                    }
                    let ids: HashSet<String> = conn
                        .prepare(DEFERRED_EVENT_IDS_SQL)
                        .unwrap()
                        .query_map([room], |row| row.get(0))
                        .unwrap()
                        .collect::<rusqlite::Result<_>>()
                        .unwrap();
                    assert_eq!(
                        ids,
                        (0..ROUNDS).map(|r| format!("$e{r}")).collect(),
                        "{case}"
                    );
                    let mut ids: Vec<String> = ids.into_iter().collect();
                    ids.sort();
                    seen.push(format!(
                        "ids {room}: {} = {ids:?}",
                        plan(&conn, DEFERRED_EVENT_IDS_SQL)
                    ));
                    for event_id in ["$e0", "$e3", "$e1", "$never"] {
                        let mut stmt = conn.prepare_cached(DEFERRED_TARGETS_SQL).unwrap();
                        let found = stmt.exists(params![room, event_id]).unwrap();
                        assert_eq!(found, matches!(event_id, "$e0" | "$e3"), "{case}");
                        seen.push(format!(
                            "targets {room} {event_id}: {} = {found}",
                            plan(&conn, DEFERRED_TARGETS_SQL)
                        ));
                    }
                }

                // The first room in the wait order loses the most and the
                // last none, as routing takes them, so the rooms turn around
                // in that order. Removing any of them again finds nothing.
                let lost = |slot: usize| (ROOMS.len() - 1 - slot) as i64;
                for (slot, room) in ROOMS.iter().enumerate() {
                    for round in 0..lost(slot) {
                        let removed = conn
                            .execute(REMOVE_DEFERRED_SQL, params![room, seq_of(slot, round)])
                            .unwrap();
                        assert_eq!(removed, 1, "{case}");
                    }
                    for round in 0..lost(slot) {
                        let removed = conn
                            .execute(REMOVE_DEFERRED_SQL, params![room, seq_of(slot, round)])
                            .unwrap();
                        assert_eq!(removed, 0, "{case}");
                    }
                    seen.push(format!(
                        "remove {room}: {}",
                        plan(&conn, REMOVE_DEFERRED_SQL)
                    ));
                }
                let order = ["!d:x", "!c:x", "!b:x", "!a:x"];
                seen.push(format!(
                    "rooms: {} = {:?}",
                    plan(&conn, DEFERRED_ROOMS_SQL),
                    rooms(&conn)
                ));
                assert_eq!(rooms(&conn), order, "{case}");
                for (slot, room) in ROOMS.iter().enumerate() {
                    let got = head(&conn, room);
                    assert_eq!(
                        got,
                        (
                            seq_of(slot, lost(slot)),
                            format!("$e{}", lost(slot)),
                            format!("{room} $e{}", lost(slot))
                        ),
                        "{case}"
                    );
                    seen.push(format!("head {room} = {got:?}"));
                    let left = ROUNDS - lost(slot);
                    for limit in [left - 1, left, left + 1] {
                        assert_eq!(
                            exceeds(&conn, room, limit),
                            limit < left,
                            "{case}: {room} asked about {limit}"
                        );
                    }
                    seen.push(format!(
                        "exceeds {room} {left}: {}",
                        exceeds(&conn, room, left)
                    ));
                }

                // Advancing each room's position forgets the filings of the
                // events taken off its queue, and of the one never queued.
                // Every other filing stays.
                for (slot, room) in ROOMS.iter().enumerate() {
                    let forgotten = conn.execute(DROP_UNQUEUED_FILED_SQL, [room]).unwrap();
                    assert_eq!(forgotten as i64, lost(slot) + 1, "{case}: {room}");
                    seen.push(format!(
                        "filed {room}: {} = {forgotten}",
                        plan(&conn, DROP_UNQUEUED_FILED_SQL)
                    ));
                }
                seen.extend(filed(&conn));

                // Queued again, the removed events go to the back of their
                // rooms, and an event still queued keeps its place.
                for (slot, room) in ROOMS.iter().enumerate() {
                    for round in 0..lost(slot) {
                        conn.execute(
                            "INSERT OR IGNORE INTO deferred \
                             (room_id, event_id, event, deliver, target) \
                             VALUES (?1, ?2, ?3, 1, NULL)",
                            params![
                                room,
                                format!("$e{round}"),
                                format!("{room} $e{round} again")
                            ],
                        )
                        .unwrap();
                    }
                    conn.execute(
                        "INSERT OR IGNORE INTO deferred \
                         (room_id, event_id, event, deliver, target) \
                         VALUES (?1, ?2, ?3, 1, NULL)",
                        params![
                            room,
                            format!("$e{}", lost(slot)),
                            format!("{room} $e{} again", lost(slot))
                        ],
                    )
                    .unwrap();
                }
                assert_eq!(rooms(&conn), order, "{case}");
                for (slot, room) in ROOMS.iter().enumerate() {
                    let got = head(&conn, room);
                    assert_eq!(
                        got,
                        (
                            seq_of(slot, lost(slot)),
                            format!("$e{}", lost(slot)),
                            format!("{room} $e{}", lost(slot))
                        ),
                        "{case}"
                    );
                    assert!(exceeds(&conn, room, ROUNDS - 1), "{case}");
                    assert!(!exceeds(&conn, room, ROUNDS), "{case}");
                    seen.push(format!("again {room} = {got:?}"));
                }
                outcomes.push(seen);
            }

            // Line by line, so a difference shows the one plan or row it is in.
            let [wide, narrow] = &outcomes[..] else {
                unreachable!("one outcome for each index")
            };
            assert_eq!(wide.len(), narrow.len());
            for (line, (wide, narrow)) in wide.iter().zip(narrow).enumerate() {
                assert_eq!(wide, narrow, "line {line}");
            }
        }
    }

    /// #848: a queue whose room index names `(room_id, seq)` and one whose
    /// index names `room_id` alone are routed in the same order through the
    /// calls the pump makes — rooms in wait order, heads, depths, targets,
    /// event IDs, position changes and removals, across a reopen — and each
    /// still has the index it began with afterwards: this build narrows no
    /// old index, the declaration a build before #848 runs widens no new
    /// one, and a reopen changes neither.
    ///
    /// Three rooms' events are queued interleaved, none of them in event ID
    /// order, which is the order of the table's unique key, and every event
    /// is filed for a persona as a delivery files it.
    #[tokio::test]
    async fn a_queue_with_either_room_index_is_routed_alike_and_keeps_its_index_when_reopened() {
        const ROOMS: [&str; 3] = ["!a:x", "!b:x", "!c:x"];
        const QUEUED: [(&str, &str, bool, Option<&str>); 15] = [
            ("!a:x", "$z", true, None),
            ("!b:x", "$z", true, None),
            ("!c:x", "$z", true, None),
            ("!a:x", "$note", true, None),
            ("!b:x", "$fix", true, Some("$z")),
            ("!c:x", "$history", false, None),
            ("!b:x", "$note", true, None),
            ("!a:x", "$edit", true, Some("$note")),
            ("!c:x", "$note", true, None),
            ("!a:x", "$redaction", true, Some("$note")),
            ("!b:x", "$history", false, None),
            ("!c:x", "$edit", true, Some("$note")),
            ("!a:x", "$history", false, None),
            ("!b:x", "$edit", true, Some("$note")),
            ("!a:x", "$m", true, None),
        ];

        /// What each event is queued as, so a read shows whose row it found.
        fn body(room: &str, event_id: &str) -> String {
            format!("{room} {event_id}")
        }

        /// The queue as the pump finds it: the rooms in wait order, and for
        /// each its head, how many events it holds and their IDs; then, for
        /// every room, whether its `$z`, `$note` or `$m` is still targeted.
        async fn queue_state(mailbox: &Mailbox) -> Vec<String> {
            let mut lines = Vec::new();
            let rooms = mailbox.deferred_rooms().await.unwrap();
            lines.push(format!("rooms {rooms:?}"));
            for room in &rooms {
                let head = mailbox.deferred_head(room).await.unwrap().unwrap();
                lines.push(format!(
                    "{room} head {} {} {}",
                    head.seq, head.event_id, head.deliver
                ));
                let mut held = 0;
                while mailbox.deferred_exceeds(room, held).await.unwrap() {
                    held += 1;
                }
                lines.push(format!("{room} holds {held}"));
                let mut ids: Vec<String> = mailbox
                    .deferred_event_ids(room)
                    .await
                    .unwrap()
                    .into_iter()
                    .collect();
                ids.sort();
                lines.push(format!("{room} ids {ids:?}"));
            }
            for room in ROOMS {
                for event_id in ["$z", "$note", "$m"] {
                    lines.push(format!(
                        "{room} targets {event_id} {}",
                        mailbox.deferred_targets(room, event_id).await.unwrap()
                    ));
                }
            }
            lines
        }

        /// Every filing, as lines.
        async fn filings(mailbox: &Mailbox) -> Vec<String> {
            let conn = mailbox.conn.lock().await;
            let mut stmt = conn
                .prepare(
                    "SELECT format('%s %s %s', room_id, event_id, persona) FROM filed ORDER BY 1",
                )
                .unwrap();
            let rows = stmt.query_map([], |row| row.get(0)).unwrap();
            rows.map(Result::unwrap).collect()
        }

        /// Route as the pump does, `count` times or until the queue is
        /// empty: the room that has waited longest loses its head.
        async fn pump(mailbox: &Mailbox, mut count: usize) -> Vec<String> {
            let mut lines = Vec::new();
            while let Some(room) = mailbox.deferred_rooms().await.unwrap().first().cloned() {
                if count == 0 {
                    break;
                }
                count -= 1;
                let head = mailbox.deferred_head(&room).await.unwrap().unwrap();
                assert_eq!(head.event, body(&room, &head.event_id));
                assert!(mailbox.deferred_exceeds(&room, 0).await.unwrap(), "{room}");
                mailbox.remove_deferred(&room, head.seq).await.unwrap();
                lines.push(format!(
                    "routed {room} {} {} {}",
                    head.seq, head.event_id, head.deliver
                ));
            }
            lines
        }

        let dir = Scratch::new("safehoused-mailbox-test");
        let column = |name: &str| Some(name.to_owned());
        let mut outcomes = Vec::new();
        for (index, columns) in ROOM_SEQ_INDEXES.iter().zip([
            vec![column("room_id"), column("seq"), None],
            vec![column("room_id"), None],
        ]) {
            let defined = ((*index).to_owned(), columns);
            let db_path = dir.join(format!("{}-columns.sqlite3", defined.1.len()));
            // A store this build makes, as ...
            drop(Mailbox::open(&db_path).unwrap());
            if *index == ROOM_SEQ_INDEXES[0] {
                // ... a build before #848 then left it, or
                create_room_seq_index_as_before_848(&Connection::open(&db_path).unwrap());
            } else {
                // ... opened once more by a build before #848, whose
                // declaration finds the index's name taken.
                Connection::open(&db_path)
                    .unwrap()
                    .execute_batch(
                        "CREATE INDEX IF NOT EXISTS idx_deferred_room_seq \
                         ON deferred(room_id, seq)",
                    )
                    .unwrap();
            }

            let mut seen = Vec::new();
            {
                let mailbox = Mailbox::open(&db_path).unwrap();
                assert_eq!(room_seq_index(&*mailbox.conn.lock().await), defined);
                assert_queue_reads_use_their_indexes(&mailbox).await;
                for (room, event_id, deliver, target) in QUEUED {
                    mailbox
                        .defer(room, event_id, &body(room, event_id), deliver, target)
                        .await
                        .unwrap();
                }
                // Each event filed for a persona, as a delivery files it,
                // and in every room one event that never was queued.
                for room in ROOMS {
                    let filed = QUEUED
                        .iter()
                        .filter(|(queued, ..)| *queued == room)
                        .map(|(_, event_id, ..)| *event_id)
                        .chain(["$gone"]);
                    for event_id in filed {
                        mailbox
                            .deliver(
                                "writer_agent",
                                room,
                                event_id,
                                "@robb:x",
                                &env("@robb:x", "writer_agent", event_id),
                            )
                            .await
                            .unwrap();
                    }
                }
                seen.extend(queue_state(&mailbox).await);
                // Advancing the position forgets only what is not queued.
                for room in ROOMS {
                    mailbox
                        .set_routing_position(room, Some("$position"))
                        .await
                        .unwrap();
                }
                seen.extend(filings(&mailbox).await);
            }

            let reopened = Mailbox::open(&db_path).unwrap();
            assert_eq!(room_seq_index(&*reopened.conn.lock().await), defined);
            assert_queue_reads_use_their_indexes(&reopened).await;
            seen.extend(queue_state(&reopened).await);

            // Queued again, as after a sync overlap: each keeps its place.
            // A new event goes to the back of its room.
            reopened
                .defer("!a:x", "$note", "again", true, Some("$z"))
                .await
                .unwrap();
            reopened
                .defer("!b:x", "$fix", "again", false, None)
                .await
                .unwrap();
            reopened
                .defer("!a:x", "$new", &body("!a:x", "$new"), true, None)
                .await
                .unwrap();
            seen.extend(queue_state(&reopened).await);

            seen.extend(pump(&reopened, 8).await);
            // What has been routed is forgotten on the next position change;
            // what is still queued stays filed.
            for room in ROOMS {
                reopened
                    .set_routing_position(room, Some("$later"))
                    .await
                    .unwrap();
            }
            seen.extend(filings(&reopened).await);
            seen.extend(queue_state(&reopened).await);
            seen.extend(pump(&reopened, usize::MAX).await);
            assert!(reopened.deferred_rooms().await.unwrap().is_empty());
            for room in ROOMS {
                assert!(reopened.deferred_head(room).await.unwrap().is_none());
                assert!(!reopened.deferred_exceeds(room, 0).await.unwrap());
            }
            assert_eq!(room_seq_index(&*reopened.conn.lock().await), defined);
            outcomes.push(seen);
        }

        // Line by line, so a difference shows the one reply or row it is in.
        let [wide, narrow] = &outcomes[..] else {
            unreachable!("one outcome for each index")
        };
        assert_eq!(wide.len(), narrow.len());
        for (line, (wide, narrow)) in wide.iter().zip(narrow).enumerate() {
            assert_eq!(wide, narrow, "line {line}");
        }
    }
}
