//! Unix-socket RPC — the only door agents have into the room.
//!
//! JSON lines, one object per line. Before any op except `status`, send
//! `{"op":"hello","persona":"..."}`. The daemon checks the persona against
//! the configured allowlist and stamps it into every outbound envelope (§6).
//! After hello, the daemon also pushes inbound room events to the connection
//! as `{"event":"message", ...}` lines (no `id`). Another accepted hello
//! replaces the connection's persona. A rejected hello leaves it unchanged.

mod file;
mod socket;

pub(crate) use socket::BoundListener;

use std::{
    collections::{HashMap, HashSet},
    hash::RandomState,
    io::{self, Write as _},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use futures_util::StreamExt;
use hashlink::LinkedHashMap;
use matrix_sdk::{
    attachment::{AttachmentConfig, AttachmentInfo, BaseAudioInfo, BaseImageInfo},
    deserialized_responses::SyncOrStrippedState,
    room::{
        reply::{EnforceThread, Reply},
        IncludeRelations, MessagesOptions, ParentSpace, RelationsOptions,
    },
    ruma::{
        api::client::room::create_room::v3::{CreationContent, Request as CreateRoomRequest},
        api::Direction,
        events::reaction::ReactionEventContent,
        events::relation::{Annotation, RelationType},
        events::room::encryption::RoomEncryptionEventContent,
        events::room::member::MembershipState,
        events::room::message::{AddMentions, TextMessageEventContent},
        events::{
            space::{child::SpaceChildEventContent, parent::SpaceParentEventContent},
            InitialStateEvent, SyncStateEvent,
        },
        room::RoomType,
        serde::Raw,
        OwnedEventId, OwnedServerName, OwnedUserId, RoomId, UInt, UserId,
    },
    Client, Room, RoomMemberships, RoomState,
};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    sync::{mpsc, watch, Mutex},
    time::timeout,
};

/// The running binary's own version, advertised in the `hello` and `status`
/// RPC replies (issue #101, provisioning parity) — same category of silent
/// skew #95's `known_types` advertisement solved for envelope types, but for
/// "is this host on a stale build" instead of "does this build know this
/// envelope type". A local socket affordance only; nothing on the Matrix
/// wire changes.
const DAEMON_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Every op this build answers, advertised as `ops` in the `hello` and
/// `status` replies (#220) — the op-level counterpart of `known_types`. A
/// client probes for an op it needs (`"react" in ops`) instead of sending it
/// and parsing an `unknown op` error; a daemon predating this field simply
/// has no `ops` key, which a client reads as "no `react`/`redact`". Kept in
/// step with `handle_op` by the `advertised_ops_are_all_dispatched` test.
const OPS: &[&str] = &[
    "hello",
    "status",
    "send",
    "send_image",
    "fetch_media",
    "send_file",
    "fetch_file",
    "react",
    "redact",
    "reactions",
    "create_room",
    "invite",
    "leave",
    "add_to_space",
    "list_rooms",
    "members",
    "read",
    "check",
    "ack",
];

/// Adds the capability fields that an accepted `hello` and every `status`
/// reply both carry. Both replies are built through here, so a field added
/// for one cannot be left out of the other:
///
/// - `known_types` (#95): the envelope `type`s this build knows. A caller
///   newer than this daemon can see the skew up front instead of inferring
///   it from a message that came back degraded, or from a log line on
///   someone else's host.
/// - `version` (#101): see [`DAEMON_VERSION`].
/// - `ops` (#220): see [`OPS`].
/// - `max_file_bytes` (#388): see [`file::MAX_FILE_BYTES`].
///
/// They are additions to the *local socket* replies only: the Matrix wire
/// format is untouched, and a caller that ignores them behaves as it did
/// before they existed.
fn with_capabilities(mut reply: Value) -> Value {
    reply["known_types"] = json!(envelope::KNOWN_TYPES);
    reply["version"] = json!(DAEMON_VERSION);
    reply["ops"] = json!(OPS);
    reply["max_file_bytes"] = json!(file::MAX_FILE_BYTES);
    reply
}

/// The longest reaction `key` the `react` op accepts, in UTF-8 bytes (#220):
/// room for a single emoji — including multi-codepoint ones like a flag or a
/// skin-toned hand (8 bytes each) — or a short word, and nothing that could
/// carry a message body through the annotation side door. The limit is the
/// issue's, fixed by the protocol: a long ZWJ sequence such as a family emoji
/// (18 bytes) is over it.
const MAX_REACTION_KEY_BYTES: usize = 16;

/// How many reactions the `reactions` op returns when the request names no
/// `limit`, and the most it ever returns (#252).
const DEFAULT_REACTIONS_LIMIT: u64 = 50;
const MAX_REACTIONS_LIMIT: u64 = 100;

/// The most rows an explicit `check` `limit` ever asks the mailbox for; an
/// unset `limit` is bounded by `mailbox::DEFAULT_CHECK_LIMIT` instead (#188).
const MAX_CHECK_LIMIT: u64 = 1000;

/// Maximum relations API page size and total annotations examined per
/// `reactions` call (#252, #588), independent of the output limit.
const REACTIONS_PAGE: usize = 100;
const MAX_REACTIONS_SCANNED: usize = 1000;

/// The `error` a `redact` gets for any target that is not one of this
/// daemon's own reactions (#220), verbatim: the one error string of the op
/// that clients are expected to match on.
const NOT_OWN_REACTION: &str = "not_own_reaction";

/// The `routing` value on a `read` row for a human's thread reply that names
/// no `@persona` and that no record places (#322). The row is presented as a
/// broadcast, and this key says the daemon does not know that it was one.
/// The only value; absent from every other row. Documented in envelope-v1
/// §7a.
const ROUTING_UNRESOLVED: &str = "unresolved";

use crate::{
    envelope::{self, Envelope},
    json_line,
    mailbox::Mailbox,
    transcribe,
    transcripts::VoiceNotes,
    tts::{self, Synthesizer},
};

pub struct Registry {
    /// One entry per authenticated socket. Only synchronous map operations
    /// and unbounded channel sends run under this lock, so Drop can take it.
    conns: std::sync::Mutex<HashMap<u64, ConnHandle>>,
    next_id: std::sync::atomic::AtomicU64,
    pub personas: Vec<String>,
    /// `(matrix_sender, version)` pairs already surfaced to the human for an
    /// unsupported-version envelope (§7.2). Deduped so a remote daemon sending
    /// a stream of bad-version envelopes surfaces once, not once per event.
    surfaced_unsupported: Mutex<HashSet<(String, u64)>>,
    /// §2/§5.2 thread-relation bookkeeping, populated from the synced event
    /// stream (D6 — one code path) and consulted both when composing outbound
    /// `m.relates_to` and when routing un-tokened human thread replies.
    pub threads: Mutex<ThreadState>,
    /// #299: the sends currently becoming a task's thread root, so a second
    /// send for the same task in the same room waits instead of becoming a
    /// second root. See [`RootClaims`].
    root_claims: RootClaims,
    /// The durable per-persona mailbox (D16/D17) — populated as the room
    /// stream is dispatched (`on_message` files for [`Self::mailbox_recipients`]),
    /// consumed via the `check` op.
    /// Delivery to a live connection above is a low-latency convenience; the
    /// mailbox is what makes receipt independent of being connected at all.
    pub(super) mailbox: Mailbox,
    /// #85 — liveness/staleness observability, exposed via the `status` RPC
    /// op. `Instant`, not wall-clock time: the daemon only ever reports "how
    /// long ago", never an absolute timestamp, which sidesteps clock-skew
    /// concerns and is what an operator diagnosing "is this cut off" actually
    /// wants. Plain `std::sync::Mutex`, not the `tokio::sync::Mutex` used
    /// elsewhere in this struct — every critical section here is a single
    /// field read/write with no `.await` inside it, so a blocking mutex adds
    /// no async-runtime risk and keeps the call sites (an event handler hot
    /// path, a per-sync-response callback) synchronous.
    last_event_received_at: std::sync::Mutex<Option<Instant>>,
    /// The instant the most recently *completed* sync cycle finished (#85) —
    /// tracked separately from `last_event_received_at` so "the room is
    /// quiet" (events stopped, sync still completing) and "sync is not
    /// returning" (nothing completing at all) are distinguishable from each
    /// other, not just from healthy.
    last_sync_completed_at: std::sync::Mutex<Option<Instant>>,
    /// Limited joined-room timelines that could not be recovered since startup.
    unfilled_sync_gaps: std::sync::atomic::AtomicU64,
    /// Events waiting for a room key as of the last sync (#377).
    undecryptable_waiting: std::sync::atomic::AtomicU64,
    /// The in-progress sync retry/backoff attempt, if any (#85) — mirrors the
    /// existing `"sync error (attempt N), retrying in Ms"` log line
    /// (`main.rs`'s `resilient_sync`). Cleared back to `None` the moment
    /// a sync cycle completes successfully, so `status`'s `connected` field
    /// reflects live reality, not a stale in-backoff snapshot.
    retry_state: std::sync::Mutex<Option<RetryState>>,
    /// Stored voice-note transcripts and the backfill queue (#231), set once
    /// at boot when `[transcribe]` is configured. Unset, `read` returns an
    /// `m.audio` row's file name exactly as before.
    voice: std::sync::OnceLock<Arc<VoiceNotes>>,
    /// The text-to-speech runtime (#277), set once at boot when `[tts]` is
    /// configured. Unset, no `send` ever synthesizes; one that asks
    /// (`"speak": true`) still succeeds and reports `audio_error`.
    tts: std::sync::OnceLock<Arc<Synthesizer>>,
}

/// A snapshot of an in-progress sync retry/backoff cycle (#85). See
/// `Registry::retry_state`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryState {
    pub attempt: u32,
    pub backoff_secs: u64,
}

/// How many events per room [`ThreadState`] remembers the destination of, so
/// that a later edit of one can be routed (#308). Twice what a restart
/// replays, so the replayed history is always held whole with as much again
/// for live traffic. An edit of anything older is broadcast (§5.4).
pub const RECIPIENTS_PER_ROOM: usize = 1000;

/// In-memory thread bookkeeping. All state here is derived from observed
/// room events (`ThreadState::observe`, called once per dispatched envelope
/// in `on_message`) — never persisted, since it's rebuildable from room
/// history and the daemon is long-running (D6: the room, not local state, is
/// the source of truth; this is a local index over it, not a second copy).
#[derive(Default)]
pub struct ThreadState {
    /// `room_id` -> (`task_id` -> the event id of that task's thread root in
    /// that room, §2). Recorded the first time a `task_id` is seen *in that
    /// room*; never overwritten, so every message sharing a `task_id` in a
    /// room threads under the same root.
    ///
    /// Keyed by room because a thread root is an event in one room: the same
    /// `task_id` used in two rooms is two threads, and a send must never carry
    /// an `m.thread` relation to an event that doesn't exist in its own room
    /// (clients render that as an orphaned or top-level message).
    ///
    /// Nested (#726) rather than keyed on a `(room_id, task_id)` tuple, so the
    /// room id is stored once per room however many tasks share it, and a
    /// lookup hashes the borrowed `&str`s instead of building two strings to
    /// search.
    task_roots: HashMap<String, HashMap<String, String>>,
    /// thread root event id -> the most recent reply observed in that
    /// thread, for the `m.in_reply_to` rich-reply fallback (§2). A thread
    /// nobody has replied to has no entry: its root is its own fallback
    /// (`ThreadState::latest_in_thread`), so a standalone message costs
    /// nothing here.
    latest_in_thread: HashMap<String, String>,
    /// thread root event id -> the persona most recently addressed within
    /// that thread, so a human's un-tokened in-thread reply (§5.2) still
    /// routes correctly.
    thread_target: HashMap<String, String>,
    /// Roots whose latest inbound message was a voice note, including
    /// main-timeline notes that can receive their first threaded reply.
    thread_voice: HashSet<String>,
    /// #277: `(room_id, Matrix user)` -> whether that user's latest non-own
    /// *main-timeline* message in that room was a voice note — the unthreaded
    /// counterpart, consulted when an agent replies to `@user:server` with no
    /// thread to look in.
    main_voice: HashMap<(String, String), bool>,
    /// #308: `room_id` -> the envelope `to` each recent event in that room
    /// resolved to. A human's edit with no `@persona` of its own goes where
    /// the message it replaces went (§5.4), and nothing else here can say
    /// where that was: `thread_target` holds a thread's *current* agent,
    /// which a later reply may have changed.
    recipients: HashMap<String, RoomRecipients>,
}

/// One room's share of [`ThreadState::recipients`]: event id -> the envelope
/// `to` it resolved to when first observed. At most [`RECIPIENTS_PER_ROOM`]
/// events, oldest forgotten first. Per room, so a busy room cannot push a
/// quiet one's entries out.
///
/// Insertion-ordered, so each event id is stored once and the map's own
/// front is the entry to forget (#581). Hashed with std's `RandomState`, as
/// the `HashMap` this replaces was, rather than hashlink's default: event
/// ids arrive from other servers.
type RoomRecipients = LinkedHashMap<String, String, RandomState>;

impl ThreadState {
    /// The thread root already recorded for `task_id` in `room_id`, if any.
    /// A root seen for the same `task_id` in another room is never returned.
    pub fn root_for_task(&self, room_id: &str, task_id: &str) -> Option<String> {
        // Owned, so the caller can release the thread-state lock before
        // using the root.
        self.task_roots.get(room_id)?.get(task_id).cloned()
    }

    /// The most recent event id observed in the thread rooted at
    /// `root_event_id`: its latest reply, or the root itself while it has
    /// none.
    pub fn latest_in_thread<'a>(&'a self, root_event_id: &'a str) -> &'a str {
        self.latest_in_thread
            .get(root_event_id)
            .map_or(root_event_id, String::as_str)
    }

    /// How many threads have a reply on record.
    #[cfg(test)]
    pub fn threads_with_replies(&self) -> usize {
        self.latest_in_thread.len()
    }

    /// The persona currently addressed within the thread rooted at
    /// `root_event_id` (§5.2), if any.
    pub fn target_for_thread(&self, root_event_id: &str) -> Option<String> {
        self.thread_target.get(root_event_id).cloned()
    }

    /// #308: the envelope `to` that `event_id` in `room_id` resolved to when
    /// it was observed: a persona, `"*"`, or whatever an agent's envelope
    /// said. `None` once the entry has aged out, or if this daemon never
    /// observed the event.
    pub fn recipient_of(&self, room_id: &str, event_id: &str) -> Option<String> {
        // A plain `get`: looking an event up must not refresh its place in
        // the order it will be forgotten in.
        self.recipients.get(room_id)?.get(event_id).cloned()
    }

    /// Preserve a known delivery for later edits without observing the
    /// event's thread, task or media state (e.g. for undecryptable history).
    ///
    /// Records `event_id`'s destination unless one is on record already. An
    /// event is observed more than once (a send and its sync round trip, a
    /// replayed event seen again live); what it resolved to the first time
    /// is where it was delivered, and later thread activity must not move
    /// it.
    pub fn record_recipient(&mut self, room_id: &str, event_id: &str, recipient: &str) {
        let room = self.recipients.entry(room_id.to_owned()).or_default();
        // Not `insert`: on a repeat that would replace the first destination
        // and move the event to the back, past everything observed since.
        if room.contains_key(event_id) {
            return;
        }
        if room.len() >= RECIPIENTS_PER_ROOM {
            room.pop_front();
        }
        room.insert(event_id.to_owned(), recipient.to_owned());
    }

    /// Where a human message that names no `@persona` goes, for
    /// `envelope::from_event_json`: the one answer live delivery and startup
    /// replay use.
    ///
    /// Ordinarily that is the agent of the thread it sits in (§5.2).
    /// `replaces` is `Some` for a human's edit, which instead goes where the
    /// event it replaces went (§5.4), and nowhere in particular when that is
    /// not on record. An edit never takes the thread's current agent: after
    /// a thread changes hands that is a different persona from the one
    /// holding the message being corrected. `read` presents a reply by where
    /// it actually went, as recorded for that event.
    pub fn route_for(
        &self,
        room_id: &str,
        thread_root: &str,
        replaces: Option<&str>,
    ) -> Option<String> {
        match replaces {
            Some(original) => self.recipient_of(room_id, original),
            None => self.target_for_thread(thread_root),
        }
    }

    /// #277: record whether the latest inbound (non-own) message — `sender`'s
    /// `event_id` in `thread_root`, or on the main timeline when
    /// `threaded` is false — was a voice note (`is_audio`). Called for every
    /// non-own `m.room.message` the daemon observes, audio or not, so a
    /// typed message resets its thread (or sender's main-timeline slot) to
    /// "not spoken": the next reply to it stays text-only.
    pub fn observe_inbound_media(
        &mut self,
        room_id: &str,
        thread_root: &str,
        threaded: bool,
        sender: &str,
        is_audio: bool,
    ) {
        // A main-timeline event can become a thread root on the first reply.
        if is_audio {
            self.thread_voice.insert(thread_root.to_owned());
        } else {
            self.thread_voice.remove(thread_root);
        }
        if !threaded {
            self.main_voice
                .insert((room_id.to_owned(), sender.to_owned()), is_audio);
        }
    }

    /// #277: whether the message a `send` answers was a voice note. In a
    /// thread (`thread_root` is `Some`) that is the thread's latest inbound
    /// message; unthreaded, only when `to` names a Matrix user (`@user:server`)
    /// does the question have an answer — that user's latest main-timeline
    /// message in `room_id`. A broadcast, or a reply to another persona,
    /// answers no one's voice note.
    pub fn inbound_was_voice(&self, room_id: &str, thread_root: Option<&str>, to: &str) -> bool {
        match thread_root {
            Some(root) => self.thread_voice.contains(root),
            None if tts::is_matrix_user(to) => self
                .main_voice
                .get(&(room_id.to_owned(), to.to_owned()))
                .copied()
                .unwrap_or(false),
            None => false,
        }
    }

    /// Record that `event_id` in `room_id` (belonging to the thread rooted at
    /// `thread_root`) carried `env`. Called for every dispatched envelope —
    /// own, remote, or human-synthesized — so thread state always reflects
    /// what actually round-tripped through the room (D6).
    ///
    /// Returns whether `env` (re-)addressed the thread: `true` when its `to`
    /// became the thread's §5.2 target.
    pub fn observe(
        &mut self,
        room_id: &str,
        thread_root: &str,
        event_id: &str,
        env: &Envelope,
    ) -> bool {
        self.observe_with_recipient(room_id, thread_root, event_id, env, Some(&env.to))
    }

    /// Replay can resolve an explicit address differently under today's
    /// persona configuration. Keep the original delivery for later edits,
    /// while using the replayed envelope to update the current thread.
    pub fn observe_with_recipient(
        &mut self,
        room_id: &str,
        thread_root: &str,
        event_id: &str,
        env: &Envelope,
        recipient: Option<&str>,
    ) -> bool {
        if let Some(recipient) = recipient {
            self.record_recipient(room_id, event_id, recipient);
        }
        // #436: only a reply is recorded. A root is already its own fallback,
        // and it is observed again after its replies (a send's sync echo, a
        // replay): that is not new thread activity, and must leave the reply
        // on record in place.
        if event_id != thread_root {
            self.latest_in_thread
                .insert(thread_root.to_owned(), event_id.to_owned());
        }
        if let Some(task_id) = &env.task_id {
            self.task_roots
                .entry(room_id.to_owned())
                .or_default()
                .entry(task_id.clone())
                .or_insert_with(|| thread_root.to_owned());
        }
        // Only a persona-shaped `to` (never "*", never a Matrix user id) is
        // useful as a §5.2 routing target.
        let addressed = envelope::valid_persona(&env.to);
        if addressed {
            self.thread_target
                .insert(thread_root.to_owned(), env.to.clone());
        }
        addressed
    }
}

/// The sends that are in the middle of *becoming* a task's thread root
/// (#299).
///
/// §2 makes the first event seen with a `task_id` in a room that task's root.
/// A send that finds no root is about to create one, but the root only exists
/// once Matrix has accepted the event, and the thread-state lock is not held
/// across that request. Two connections sending for a brand-new task at the
/// same moment would each find no root and each post a top-level message,
/// leaving one of them outside the thread for good.
///
/// So a send about to become a root first claims its `(room_id, task_id)`
/// here. A later send for the same pair waits for that claim to be released
/// and then resolves its thread again: under the new root if the first send
/// was accepted, or as the root itself if it failed or was cancelled. Only
/// that pair is held up. Another room, another task, and a send naming an
/// explicit `thread_root` (#194) never wait.
///
/// This covers sends through one daemon. Two daemons starting the same task
/// at once still post two roots; nothing local can see the other's send
/// before Matrix has it.
///
/// A `std::sync::Mutex`, not the `tokio::sync::Mutex` guarding `threads`:
/// every critical section is one map operation with no `.await` inside it,
/// and a claim is released from `Drop`, which cannot await.
#[derive(Default)]
struct RootClaims {
    /// `(room_id, task_id)` -> the far end of the claim held by the send
    /// establishing that root. An entry exists exactly as long as its claim.
    in_flight: std::sync::Mutex<HashMap<(String, String), watch::Receiver<()>>>,
}

impl RootClaims {
    /// Claim the right to establish `task_id`'s root in `room_id`. `Err`
    /// means another send already holds it: wait for
    /// [`RootInFlight::released`], then look the root up again.
    ///
    /// Call this while holding the `threads` lock that just showed no root.
    /// The claimant records its root under that same lock before releasing,
    /// so a send that sees neither a root nor a claim really is the first.
    fn claim(&self, room_id: &str, task_id: &str) -> Result<RootClaim<'_>, RootInFlight> {
        let key = (room_id.to_owned(), task_id.to_owned());
        let mut in_flight = self.lock();
        if let Some(held) = in_flight.get(&key) {
            return Err(RootInFlight(held.clone()));
        }
        let (released, held) = watch::channel(());
        in_flight.insert(key.clone(), held);
        Ok(RootClaim {
            claims: self,
            key,
            _released: released,
        })
    }

    /// The map is consistent after every operation, so a panic elsewhere
    /// while it was locked leaves nothing to distrust.
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<(String, String), watch::Receiver<()>>> {
        self.in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The right to establish one task's thread root in one room (#299), held by
/// the send doing it. Dropping it releases every send waiting on it, whether
/// the send was accepted, failed, or had its handler cancelled mid-request.
struct RootClaim<'a> {
    claims: &'a RootClaims,
    key: (String, String),
    /// Dropped with the claim, which is what wakes the waiting sends.
    _released: watch::Sender<()>,
}

impl Drop for RootClaim<'_> {
    fn drop(&mut self) {
        // The entry goes first and `_released` after this body, so a send
        // woken by the release never finds the finished claim still listed.
        self.claims.lock().remove(&self.key);
    }
}

/// Another send's [`RootClaim`] on the pair this send wants (#299).
struct RootInFlight(watch::Receiver<()>);

impl RootInFlight {
    /// Wait until that claim is released, however its send ended.
    async fn released(mut self) {
        // A claim never publishes a value, so this ends only when the claim
        // is dropped, which `changed` reports as an error.
        while self.0.changed().await.is_ok() {}
    }
}

struct ConnHandle {
    persona: String,
    /// Each queued push is a finished line, newline included, which every
    /// socket it was pushed to shares (#440).
    tx: mpsc::UnboundedSender<Arc<str>>,
}

impl ConnHandle {
    /// Whether this socket is pushed an event `author` wrote: the filter of
    /// [`Registry::dispatch`].
    fn hears(&self, own_event: bool, author: &str) -> bool {
        !(own_event && self.persona == author)
    }
}

/// Held by the connection from its first successful hello until EOF, an
/// I/O error, or cancellation drops the handler.
struct PushRegistration<'a> {
    registry: &'a Registry,
    id: u64,
    persona: &'a str,
}

impl Drop for PushRegistration<'_> {
    fn drop(&mut self) {
        self.registry.lock_conns().remove(&self.id);
    }
}

impl Registry {
    pub fn new(personas: Vec<String>, mailbox: Mailbox) -> Arc<Self> {
        Arc::new(Self {
            conns: std::sync::Mutex::new(HashMap::new()),
            next_id: std::sync::atomic::AtomicU64::new(1),
            personas,
            surfaced_unsupported: Mutex::new(HashSet::new()),
            threads: Mutex::default(),
            root_claims: RootClaims::default(),
            mailbox,
            last_event_received_at: std::sync::Mutex::new(None),
            last_sync_completed_at: std::sync::Mutex::new(None),
            unfilled_sync_gaps: Default::default(),
            undecryptable_waiting: Default::default(),
            retry_state: std::sync::Mutex::new(None),
            voice: std::sync::OnceLock::new(),
            tts: std::sync::OnceLock::new(),
        })
    }

    /// Hand the `read` op the transcript store (#231). Called once at boot.
    pub fn set_voice_notes(&self, voice: Arc<VoiceNotes>) {
        let _ = self.voice.set(voice);
    }

    /// Hand the `send` op the speech synthesizer (#277). Called once at boot.
    pub fn set_tts(&self, tts: Arc<Synthesizer>) {
        let _ = self.tts.set(tts);
    }

    /// Record that a room event (message, invite, redaction, or
    /// undecryptable-event notice) was just received over sync (#85). Called
    /// from every relevant event handler in `main.rs` — not only
    /// `on_message` — since narration chatter, not only agent completions, is
    /// the sensitive liveness signal the issue calls out.
    pub fn record_event_received(&self) {
        *self.last_event_received_at.lock().unwrap() = Some(Instant::now());
    }

    /// Record that a sync cycle just completed successfully (#85), and clear
    /// any in-progress retry/backoff state — a completed cycle is definitive
    /// proof the connection is no longer in backoff.
    pub fn record_sync_completed(&self) {
        *self.last_sync_completed_at.lock().unwrap() = Some(Instant::now());
        *self.retry_state.lock().unwrap() = None;
    }

    pub fn record_unfilled_sync_gap(&self, room: &RoomId, reason: &anyhow::Error) {
        self.unfilled_sync_gaps
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        eprintln!("safehoused: unfilled sync gap in {room}: {reason:#}");
    }

    pub fn record_undecryptable_waiting(&self, count: usize) {
        self.undecryptable_waiting
            .store(count as u64, std::sync::atomic::Ordering::Relaxed);
    }

    /// Record that the sync loop is about to sleep before retry attempt
    /// `attempt`, backing off for `backoff_secs` (#85) — called alongside the
    /// existing `"sync error (attempt N), retrying in Ms"` log line in
    /// `main.rs::resilient_sync`, so the two never drift apart.
    pub fn record_retry_attempt(&self, attempt: u32, backoff_secs: u64) {
        *self.retry_state.lock().unwrap() = Some(RetryState {
            attempt,
            backoff_secs,
        });
    }

    /// The `status` RPC op's payload (#85): how long ago the last room event
    /// and last completed sync cycle were, plus the in-progress retry attempt
    /// if the sync loop is currently backing off. Deliberately reports
    /// elapsed seconds, never an absolute timestamp — an operator
    /// disambiguating "healthy and idle" from "cut off" wants "how long ago",
    /// which sidesteps clock-skew entirely. A field that has never fired
    /// (e.g. no sync has completed yet) is `null`, not a bogus zero.
    pub fn status(&self) -> Value {
        let now = Instant::now();
        let secs_ago = |at: Option<Instant>| at.map(|t| now.saturating_duration_since(t).as_secs());
        let last_event = secs_ago(*self.last_event_received_at.lock().unwrap());
        let last_sync = secs_ago(*self.last_sync_completed_at.lock().unwrap());
        let retry = *self.retry_state.lock().unwrap();
        // The capability fields are the ones an accepted `hello` carries.
        // `status` is the one op that needs no persona, so "connected, but
        // which types does it know?" and "is this host on a stale build?"
        // are answerable by a healthcheck, not only by an agent that has
        // already handshaked.
        with_capabilities(json!({
            "ok": true,
            "connected": retry.is_none(),
            "last_event_received_secs_ago": last_event,
            "last_sync_completed_secs_ago": last_sync,
            "unfilled_sync_gaps": self.unfilled_sync_gaps.load(std::sync::atomic::Ordering::Relaxed),
            "undecryptable_waiting": self.undecryptable_waiting.load(std::sync::atomic::Ordering::Relaxed),
            "retry_attempt": retry.map(|r| r.attempt),
            "retry_backoff_secs": retry.map(|r| r.backoff_secs),
        }))
    }

    /// Record that an unsupported-version envelope from `sender` at `version`
    /// is about to be surfaced, returning `true` only the first time the pair
    /// is seen. Callers surface to the human iff this returns `true`, so a
    /// flood of bad-version events from one sender is logged but surfaced once.
    pub async fn mark_unsupported_surfaced(&self, sender: &str, version: u64) -> bool {
        self.surfaced_unsupported
            .lock()
            .await
            .insert((sender.to_owned(), version))
    }

    fn lock_conns(&self) -> std::sync::MutexGuard<'_, HashMap<u64, ConnHandle>> {
        self.conns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn register_push<'a>(
        &'a self,
        req: &Value,
        tx: &mpsc::UnboundedSender<Arc<str>>,
        registration: &mut Option<PushRegistration<'a>>,
    ) -> Result<()> {
        let name = req
            .get("persona")
            .and_then(Value::as_str)
            .context("hello requires persona")?;
        let persona = self
            .personas
            .iter()
            .find(|p| *p == name && envelope::valid_persona(p))
            .with_context(|| format!("persona {name:?} not in allowlist (config `personas`)"))?;

        let conn = registration.get_or_insert_with(|| PushRegistration {
            registry: self,
            id: self
                .next_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            persona,
        });
        conn.persona = persona;
        self.lock_conns().insert(
            conn.id,
            ConnHandle {
                persona: persona.clone(),
                tx: tx.clone(),
            },
        );
        Ok(())
    }

    /// Deliver an inbound envelope to connected agents. The author persona is
    /// excluded when the event came from this daemon's own Matrix user — that
    /// is the loop-back rule (§7) refined for same-host traffic: local agents
    /// still hear each other; only the author is skipped.
    ///
    /// `event` is rendered at most once, and only when some socket is to get
    /// it (#440): a restart delivers its downtime mail before any socket can
    /// connect. Every eligible socket is queued the same line. Rendering runs
    /// without the registration lock, so the filter is applied again to the
    /// sockets registered once the line exists: a handshake or a disconnect
    /// in between takes effect.
    pub fn dispatch(&self, event: impl FnOnce() -> Value, own_event: bool, author: &str) {
        let wanted = self
            .lock_conns()
            .values()
            .any(|handle| handle.hears(own_event, author));
        if !wanted {
            return;
        }
        let line: Arc<str> = json_line(event()).into();
        for handle in self.lock_conns().values() {
            if handle.hears(own_event, author) {
                let _ = handle.tx.send(line.clone());
            }
        }
    }

    /// The durable mailbox write `on_message` makes for one inbound
    /// envelope — [`Self::mailbox_recipients`] handed to
    /// [`Mailbox::deliver_with_matrix`] — with no Matrix metadata.
    #[cfg(test)]
    pub async fn mailbox_deliver(
        &self,
        own_event: bool,
        room_id: &str,
        event_id: &str,
        sender: &str,
        env: &Envelope,
    ) -> anyhow::Result<()> {
        self.mailbox
            .deliver_with_matrix(
                &self.mailbox_recipients(own_event, env),
                room_id,
                event_id,
                sender,
                env,
                std::future::ready(crate::envelope::MatrixMeta::default()),
            )
            .await
    }

    /// The locally-registered personas that should receive `env` in their
    /// durable mailbox, per envelope-v1 §7's resolution rules — a broadcast
    /// (`to: "*"`) fans out to every registered persona; a direct `to:` lands
    /// only in that persona's mailbox; anything else (a persona hosted
    /// elsewhere, or a Matrix user id) is not ours to keep. Filing for these
    /// is what makes receipt independent of whether any agent is connected
    /// right now (D16/D17) — unlike the live `dispatch` above, `on_message`
    /// resolves this for every event.
    ///
    /// Same-host loop-back rule: when the Matrix sender is this daemon's own
    /// user, the authoring persona is skipped — same nuance as `dispatch`'s
    /// `own_event`/`author` handling.
    pub fn mailbox_recipients(&self, own_event: bool, env: &Envelope) -> Vec<&str> {
        if env.to == "*" {
            self.personas
                .iter()
                .map(String::as_str)
                .filter(|p| !(own_event && *p == env.from))
                .collect()
        } else if own_event && env.to == env.from {
            // Nonsensical (an agent addressing itself) but guard it anyway —
            // never let an event deliver to its own author on same-host loop
            // back.
            Vec::new()
        } else {
            self.personas
                .iter()
                .map(String::as_str)
                .filter(|p| *p == env.to)
                .collect()
        }
    }

    /// Best-effort recovery of saved routes for a page of room history:
    /// those of `replay_ids` and no others (#561).
    pub async fn recorded_thread_targets<'a>(
        &self,
        room_id: &str,
        replay_ids: impl Iterator<Item = &'a str>,
    ) -> HashMap<String, crate::mailbox::ThreadTarget> {
        let replay_ids: Vec<_> = replay_ids.collect();
        // Not passed on: to the mailbox, no ids means the whole room.
        if replay_ids.is_empty() {
            return HashMap::new();
        }
        self.mailbox
            .thread_targets(room_id, replay_ids)
            .await
            .unwrap_or_else(|err| {
                eprintln!("safehoused: reading the recorded routes of {room_id} failed: {err:#}");
                HashMap::new()
            })
    }
}

fn bind_listener(socket_path: &Path, install_report: Option<&Path>) -> Result<BoundListener> {
    let listener = BoundListener::bind(socket_path)
        .with_context(|| format!("binding {}", socket_path.display()))?;
    // The installer needs the complete bound name, including any newlines.
    // A final NUL tells its reader that the report is complete.
    if let Some(report) = install_report {
        let mut file =
            std::fs::File::create_new(report).context("creating installer socket report")?;
        file.write_all(socket_path.as_os_str().as_encoded_bytes())?;
        file.write_all(&[0])?;
    }
    Ok(listener)
}

pub async fn serve(
    client: Client,
    registry: Arc<Registry>,
    socket_path: PathBuf,
    stop: watch::Receiver<()>,
) -> Result<()> {
    let report = std::env::var_os("SAFEHOUSED_INSTALL_SOCKET_REPORT").map(PathBuf::from);
    let listener = bind_listener(&socket_path, report.as_deref())?;
    println!("safehoused: rpc listening on {}", socket_path.display());
    serve_connections(client, registry, stop, async move || {
        listener.accept().await
    })
    .await
}

const ACCEPT_RETRY_DELAY: Duration = Duration::from_secs(1);

/// Retry resource shortages and per-connection errors on the same listener.
/// Unknown errors stay fatal. Descriptor limits have no dedicated ErrorKind.
fn temporary_accept_error(err: &io::Error) -> bool {
    use io::ErrorKind::*;
    matches!(
        err.kind(),
        Interrupted | WouldBlock | ConnectionAborted | ConnectionReset | TimedOut | OutOfMemory
    ) || matches!(
        err.raw_os_error(),
        Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS)
    )
}

async fn serve_connections(
    client: Client,
    registry: Arc<Registry>,
    stop: watch::Receiver<()>,
    mut accept: impl AsyncFnMut() -> io::Result<UnixStream>,
) -> Result<()> {
    loop {
        let stream = match accept().await {
            Ok(stream) => stream,
            Err(err) if temporary_accept_error(&err) => {
                // A full descriptor table can fail immediately on every poll.
                eprintln!(
                    "safehoused: rpc accept error, retrying in {ACCEPT_RETRY_DELAY:?}: {err}"
                );
                tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
                continue;
            }
            Err(err) => return Err(err.into()),
        };
        let client = client.clone();
        let registry = registry.clone();
        let mut stop = stop.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stop.changed() => {}
                result = handle_conn(stream, client, registry) => {
                    if let Err(err) = result {
                        eprintln!("safehoused: rpc connection error: {err:#}");
                    }
                }
            }
        });
    }
}

async fn handle_conn(stream: UnixStream, client: Client, registry: Arc<Registry>) -> Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut lines = BufReader::new(read_half).lines();
    let (tx, mut rx) = mpsc::unbounded_channel::<Arc<str>>();
    let mut registration = None;

    loop {
        tokio::select! {
            pushed = rx.recv() => {
                let Some(pushed) = pushed else { break };
                // A push is queued as its whole line, newline included.
                write_half.write_all(pushed.as_bytes()).await?;
            }
            line = lines.next_line() => {
                let Some(line) = line? else { break };
                if line.trim().is_empty() { continue; }
                let parsed = serde_json::from_str::<Value>(&line);
                // #443: the parsed request owns its strings, so the line is
                // not held while the op runs. For an upload it is the
                // largest buffer there is.
                drop(line);
                let req = match parsed {
                    Ok(v) => v,
                    Err(e) => {
                        let reply = json!({"ok": false, "error": format!("bad json: {e}")});
                        write_half.write_all(json_line(reply).as_bytes()).await?;
                        continue;
                    }
                };
                let id = req.get("id").cloned().unwrap_or(Value::Null);
                let op = req.get("op").and_then(Value::as_str).unwrap_or("");

                let mut reply = if op == "hello" {
                    match registry.register_push(&req, &tx, &mut registration) {
                        Ok(()) => with_capabilities(json!({
                            "ok": true,
                            "user_id": client.user_id().map(|u| u.to_string()),
                            "device_id": client.device_id().map(|d| d.to_string()),
                        })),
                        Err(e) => json!({"ok": false, "error": e.to_string()}),
                    }
                } else if op == "status" {
                    // #85: deliberately queryable *before* `hello` — unlike
                    // every other op, which requires an authenticated persona
                    // (gated below). A wedged daemon is exactly the scenario
                    // where a lower-friction healthcheck matters most, and
                    // `status` carries no persona-specific data to protect —
                    // it's daemon-wide liveness, safe for any local caller
                    // that can open the unix socket at all.
                    //
                    // `rooms` is read from the SDK's local cache only — no
                    // network request, no wait for a sync. The counts are the
                    // SDK's cached values and may be 0 when no room summary
                    // has been populated yet.
                    let mut status = registry.status();
                    status["rooms"] = Value::Array(
                        client
                            .joined_rooms()
                            .iter()
                            .map(|room| {
                                json!({
                                    "room_id": room.room_id().as_str(),
                                    "joined_member_count": room.joined_members_count(),
                                })
                            })
                            .collect(),
                    );
                    status
                } else if let Some(conn) = &registration {
                    match handle_op(req, conn.persona, &client, &registry).await {
                        Ok(v) => v,
                        Err(e) => json!({"ok": false, "error": format!("{e:#}")}),
                    }
                } else {
                    json!({"ok": false, "error": "hello first"})
                };
                if let Some(obj) = reply.as_object_mut() {
                    obj.insert("id".into(), id);
                }
                write_half.write_all(json_line(reply).as_bytes()).await?;
            }
        }
    }
    Ok(())
}

/// One op from a connection past `hello`. It owns the request (#443) so an
/// upload can drop it, and the Base64 payload in it, before waiting on Matrix,
/// and so a `send` can move its strings into the envelope (#572).
async fn handle_op(
    mut req: Value,
    persona: &str,
    client: &Client,
    registry: &Registry,
) -> Result<Value> {
    match req["op"].as_str().unwrap_or("") {
        "send" => {
            let outbound = build_send_envelope(persona, &mut req)?;
            let env = &outbound.env;
            let room = requested_room(client, &req, "room")?;
            // D6, before any root claim, so a refusal holds nothing. Covers
            // the voice reply too.
            ensure_encrypted("send", &room).await?;

            // §2: task/handoff chains sharing a `task_id` thread under that
            // task's root event. If we already know the root (from an
            // earlier send, or from having observed one over sync — D6),
            // attach native `m.thread` threading; otherwise this send
            // *becomes* the root and carries no relation.
            //
            // #194: an explicit `thread_root` (a Matrix event id, e.g. the
            // `matrix.thread_root` from a `check` entry) takes precedence
            // and threads the send under that event regardless of `task_id`,
            // so an agent can answer inside a human-started thread.
            //
            // #299: a send that finds no root for its `task_id` is about to
            // become one, and holds a claim on that until Matrix has answered
            // and the root is recorded. A send that finds the claim taken
            // waits for it and resolves again, so two connections starting a
            // task at the same moment still end up in one thread.
            let room_id = room.room_id().as_str();
            let (known_root, relates_to, should_speak, root_claim) = loop {
                let in_flight = {
                    let threads = registry.threads.lock().await;
                    let (root, relation) = resolve_send_thread(&threads, room_id, &outbound);
                    // No root with a `task_id` means no explicit `thread_root`
                    // either: that would have been the root (#194).
                    let claim = match (&root, &env.task_id) {
                        (None, Some(task_id)) => Some(registry.root_claims.claim(room_id, task_id)),
                        _ => None,
                    };
                    match claim.transpose() {
                        Ok(claim) => {
                            // A new inbound turn can arrive while Matrix is accepting the text.
                            // Decide speech from the same snapshot as the rich-reply fallback.
                            // With no `[tts]`, only an explicit request goes on to
                            // `speak_reply`, which reports that speech is not configured.
                            let when = registry
                                .tts
                                .get()
                                .map_or(tts::SpeakWhen::Explicit, |synth| synth.when());
                            let should_speak =
                                tts::should_speak(when, outbound.speak, env.kind == "chat", || {
                                    threads.inbound_was_voice(room_id, root.as_deref(), &env.to)
                                });
                            break (root, relation, should_speak, claim);
                        }
                        Err(in_flight) => in_flight,
                    }
                };
                // The thread-state lock is released; only this send waits.
                in_flight.released().await;
            };

            let content = envelope::to_event_content(env, relates_to);
            // A failure returns here and drops the claim with it, so a
            // waiting send can become the root instead.
            let response = room
                .send_raw("m.room.message", content)
                .await
                .context("sending to room")?;
            let event_id = response.response.event_id.to_string();

            // Self-register the thread state immediately rather than only
            // relying on this event round-tripping back through sync — that
            // closes the race where two rapid sends for a brand-new
            // `task_id` would each miss the other's root (§2).
            if env.task_id.is_some() {
                let root = known_root.as_deref().unwrap_or(&event_id);
                registry
                    .threads
                    .lock()
                    .await
                    .observe(room_id, root, &event_id, env);
            }
            // #299: the root is on record, so sends waiting on this one can
            // find it. Released before any speech below, which can take a
            // while and has no bearing on the thread.
            drop(root_claim);

            let mut reply = send_reply(
                &event_id,
                room_id,
                &env.kind,
                outbound.degraded_from.as_deref(),
            );
            // #277: the text reply is in the room. Only now is speech
            // attempted, so nothing about it can lose or delay the text.
            if should_speak {
                match speak_reply(
                    registry,
                    &room,
                    known_root.as_deref(),
                    persona,
                    env,
                    &event_id,
                )
                .await
                {
                    Ok(audio_event_id) => reply["audio_event_id"] = json!(audio_event_id),
                    Err(reason) => {
                        eprintln!(
                            "safehoused: voice reply to {event_id} in {room_id} not sent: {reason}"
                        );
                        reply["audio_error"] = json!(reason);
                    }
                }
            }
            Ok(reply)
        }
        "send_image" => {
            let img = parse_send_image(&req)?;
            let room = requested_room(client, &req, "room")?;
            // #443: `img` and `room` are owned, and the request still holds
            // the image as Base64.
            drop(req);
            // D6, before the upload, so a refusal leaves nothing behind.
            ensure_encrypted("send_image", &room).await?;
            let mut config = AttachmentConfig::new().info(AttachmentInfo::Image(BaseImageInfo {
                width: img.width.map(UInt::from),
                height: img.height.map(UInt::from),
                size: UInt::new(img.data.len() as u64),
                ..Default::default()
            }));
            // D4: one Matrix account speaks for every persona, so the caption
            // always names the sender, as send's header does over a body.
            let (plain, html) =
                envelope::render_parts(persona, img.to.as_deref(), "image", img.caption.as_deref());
            config = config.caption(Some(TextMessageEventContent::html(plain, html)));
            if let Some(event_id) = img.reply_to {
                // Follow the original's thread if it had one, as a text reply would.
                config = config.reply(Some(Reply {
                    event_id,
                    enforce_thread: EnforceThread::MaybeThreaded,
                    add_mentions: AddMentions::No,
                }));
            }
            let response = room
                .send_attachment(img.filename, &img.mime, img.data, config)
                .await
                .context("sending image to room")?;
            Ok(json!({
                "ok": true,
                "event_id": response.event_id.to_string(),
                "room_id": room.room_id().as_str(),
            }))
        }
        "fetch_media" => {
            let event_id = parse_event_id("fetch_media", &req)?;
            let room = requested_room(client, &req, "room")?;
            let event = room
                .event(&event_id, None)
                .await
                .context("fetching the event")?;
            // #531: the parsed event is a temporary of this statement, so it
            // is gone before the download; only the short description of the
            // attachment outlives it.
            let attachment = serde_json::from_str::<Value>(event.raw().json().get())
                .context("event json")?
                .get("content")
                .and_then(envelope::attachment_from_content)
                .context("that event carries no image or file")?;
            let advertised = attachment.get("size").and_then(Value::as_u64).unwrap_or(0);
            anyhow::ensure!(
                advertised <= MAX_FETCH_BYTES as u64,
                "attachment is {advertised} bytes; fetch_media returns at most {} MiB",
                MAX_FETCH_BYTES / (1024 * 1024)
            );
            let parsed: matrix_sdk::ruma::events::AnySyncTimelineEvent = event
                .raw()
                .deserialize()
                .context("deserializing the event")?;
            let matrix_sdk::ruma::events::AnySyncTimelineEvent::MessageLike(
                matrix_sdk::ruma::events::AnySyncMessageLikeEvent::RoomMessage(
                    matrix_sdk::ruma::events::room::message::SyncRoomMessageEvent::Original(ev),
                ),
            ) = parsed
            else {
                anyhow::bail!("that event is not a message");
            };
            // `use_cache: false`, as for voice notes: no decrypted copy is
            // left in the media store for a one-shot read.
            let media = client.media();
            use matrix_sdk::ruma::events::room::message::MessageType;
            let data = match &ev.content.msgtype {
                MessageType::Image(c) => media.get_file(c, false).await,
                MessageType::File(c) => media.get_file(c, false).await,
                _ => anyhow::bail!("fetch_media serves images and files only"),
            }
            .context("downloading the attachment")?
            .context("the event carries no media source")?;
            let claimed = attachment
                .get("mimetype")
                .and_then(Value::as_str)
                .unwrap_or("");
            let content_type = fetch_media_type(claimed, &data)?;
            let name = attachment["name"].as_str().unwrap_or("attachment");
            let mut reply = download_reply(event_id.as_str(), name, &data);
            reply["content_type"] = json!(content_type);
            Ok(reply)
        }
        "send_file" => file::send_file(req, persona, client).await,
        "fetch_file" => file::fetch_file(&req, client).await,
        "react" => {
            // #220: an `m.annotation` reaction, sent as the daemon's own
            // account (D4 — one Matrix account speaks for every persona; the
            // persona gate in `handle_conn` is the access check, as for
            // `send`). Reactions are **not** encrypted: matrix-sdk sends
            // `m.reaction` in the clear even in an encrypted room, so the
            // guard below only keeps them out of unencrypted rooms (D6). The
            // request is validated before the room is resolved, so a bad key
            // is reported on its own terms.
            let target = parse_react(&req)?;
            let room = resolve_room(client, Some(required_room("react", &req)?))?;
            ensure_encrypted("react", &room).await?;
            let content = ReactionEventContent::new(Annotation::new(target.event_id, target.key));
            let response = room.send(content).await.context("sending reaction")?;
            Ok(json!({
                "ok": true,
                "event_id": response.response.event_id.to_string(),
                "room_id": room.room_id().as_str(),
            }))
        }
        "redact" => {
            // #220: take back a reaction this daemon put on with `react` —
            // and nothing else. Fetch the target first and refuse unless it
            // is an `m.reaction`, not a state event, sent by our own user id
            // (`ensure_own_reaction`). Sender alone is not enough: the
            // daemon's account also sent the state of every room it built
            // (encryption, name, power levels, space links, its membership),
            // which `GET /event` returns too and a redaction would strip,
            // and — every persona sharing one account (D4) — other personas'
            // messages. Redactions themselves are never encrypted (the spec
            // keeps `m.room.redaction` in the clear), so this works unchanged
            // in an encrypted room; `Room::event` decrypts the target, so an
            // encrypted reaction is checked by its real type, and one it
            // cannot decrypt stays `m.room.encrypted` and is refused.
            let target = parse_redact(&req)?;
            let room = resolve_room(client, Some(required_room("redact", &req)?))?;
            let event = room
                .event(&target.event_id, None)
                .await
                .context("fetching the event")?;
            let fetched: Option<Value> = serde_json::from_str(event.raw().json().get()).ok();
            ensure_own_reaction(fetched.as_ref(), client.user_id())?;
            room.redact(&target.event_id, target.reason.as_deref(), None)
                .await
                .context("redacting the event")?;
            Ok(json!({
                "ok": true,
                "event_id": target.event_id.as_str(),
                "room_id": room.room_id().as_str(),
            }))
        }
        "reactions" => {
            // #252: the reactions on one event, read back so a client that
            // claims a message by reacting to it can see who else did. Read
            // live from the homeserver's relations API (`/relations/{event}/
            // m.annotation`), not the sync cache, and gated like `read` and
            // `members` (`hello` first, any allowlisted persona). Validated
            // before the room is resolved, as `react` is. Rows carry only
            // the annotation (sender, key, time), never a message body.
            //
            // In an encrypted room a reaction is an `m.room.encrypted` event
            // with its `m.relates_to` in the clear, which is how the
            // homeserver files it under the target. `Room::relations`
            // decrypts each one; one that stays encrypted is counted in
            // `undecryptable`, never dropped silently (`ReactionScan`).
            let target = parse_reactions(&req)?;
            let room = resolve_room(client, Some(required_room("reactions", &req)?))?;
            let mut scan = ReactionScan::default();
            let mut remaining = MAX_REACTIONS_SCANNED;
            let mut from = None;
            let unscanned = loop {
                let options = RelationsOptions {
                    from,
                    dir: Direction::Forward,
                    limit: Some(UInt::from(remaining.min(REACTIONS_PAGE) as u32)),
                    include_relations: IncludeRelations::RelationsOfType(RelationType::Annotation),
                    recurse: false,
                };
                let page = room
                    .relations(target.event_id.clone(), options)
                    .await
                    .context("reading the event's reactions")?;
                // Charge every SDK entry before parsing or filtering. A
                // homeserver can return more than the requested limit.
                let fetched = page.chunk.len();
                let count = fetched.min(remaining);
                remaining -= count;
                for event in page.chunk.into_iter().take(count) {
                    if let Ok(parsed) = serde_json::from_str(event.raw().json().get()) {
                        scan.record(parsed, target.event_id.as_str(), target.key.as_deref());
                    }
                }
                from = page.next_batch_token;
                if remaining == 0 {
                    break fetched > count || from.is_some();
                }
                // An empty page with a token would loop. Treat it as the end.
                if fetched == 0 || from.is_none() {
                    break false;
                }
            };
            let found = scan.finish(target.limit, unscanned);
            let mut reply = json!({
                "ok": true,
                "room_id": room.room_id().as_str(),
                "event_id": target.event_id.as_str(),
                "undecryptable": found.undecryptable,
                "truncated": found.truncated,
            });
            // Moved in, not copied: `json!` would serialise the rows again.
            reply["reactions"] = Value::Array(found.rows);
            Ok(reply)
        }
        "create_room" => {
            let name = req
                .get("name")
                .and_then(Value::as_str)
                .context("create_room requires `name`")?;
            // We use Spaces for `m.space.child`/`m.space.parent` links.
            // They carry no messages, so we leave them unencrypted (#27, D6).
            let is_space = optional(&req, "space", "a boolean", Value::as_bool)?.unwrap_or(false);
            let invites = optional(&req, "invite", "an array", Value::as_array)?;
            // Optionally create the room already linked under an existing space,
            // resolved through the same id/name/alias path as everything else.
            let parent = if req["parent"].is_null() {
                None
            } else {
                let parent = requested_room(client, &req, "parent")?;
                // As in `add_to_space`, never write an `m.space.child`
                // into a plain message room.
                anyhow::ensure!(
                    parent.is_space(),
                    "parent room {:?} is not a Space (m.space)",
                    parent.room_id().as_str()
                );
                Some(parent)
            };
            let mut request = CreateRoomRequest::new();
            request.name = Some(name.to_owned());
            if is_space {
                // `m.space` is set via the `m.room.create` content's `type`,
                // carried through `creation_content` (there is no top-level
                // `room_type` on the createRoom request in this ruma version).
                let mut creation = CreationContent::new();
                creation.room_type = Some(RoomType::Space);
                request.creation_content =
                    Some(Raw::new(&creation).context("serializing creation_content")?);
            } else {
                // A separate encryption write can fail after invites go out,
                // leaving an unencrypted room and no room ID in the reply (#521).
                request.initial_state.push(
                    InitialStateEvent::with_empty_state_key(
                        RoomEncryptionEventContent::with_recommended_defaults(),
                    )
                    .to_raw_any(),
                );
            }
            if let Some(invites) = invites {
                for user in invites {
                    let user = user
                        .as_str()
                        .context("invite entries must be user id strings")?;
                    request
                        .invite
                        .push(user.try_into().context("invalid user id in invite")?);
                }
            }
            let room = client.create_room(request).await?;
            let reply = json!({
                "ok": true,
                "room_id": room.room_id(),
                "name": name,
                "type": if is_space { "space" } else { "room" },
                "parent_space": parent.as_ref().map(|p| p.room_id().to_string()),
            });
            if let Some(parent) = &parent {
                // #303: from here the room exists, so a failed link must not
                // answer with a bare error. That reads as "nothing was made",
                // and retrying the create makes a second room with this name.
                if let Err(err) = link_room_to_space(client, parent, &room).await {
                    return Ok(unlinked_room_reply(reply, &err));
                }
            }
            // Read-your-writes (#58): the SDK stores the new room immediately,
            // but its name (`m.room.name`) and room type (`m.room.create`) only
            // land with the next sync — until then `resolve_room` by name and
            // `is_space` cannot see what this op just reported creating, and
            // the natural "create Space, then create child into it by name"
            // sequence fails. Wait (bounded) for the state to arrive before
            // acknowledging, so a follow-up op can address the room by `name`.
            await_room_name_visible(&room, name).await;
            Ok(reply)
        }
        "invite" => {
            // New-host onboarding (issue #39): validate `user` before
            // resolving the room, so a malformed/missing user id is reported
            // on its own terms rather than being masked by room-resolution
            // failure. The daemon on the *receiving* end auto-joins via
            // `on_invite` (main.rs) — this op is only the sending half.
            let user = req
                .get("user")
                .and_then(Value::as_str)
                .context("invite requires `user`")?;
            let user_id: OwnedUserId = user
                .try_into()
                .with_context(|| format!("invalid user id {user:?}"))?;
            let room = requested_room(client, &req, "room").context("resolving `room`")?;
            room.invite_user_by_id(&user_id)
                .await
                .with_context(|| format!("inviting {user} to {}", room.room_id()))?;
            Ok(json!({
                "ok": true,
                "room_id": room.room_id(),
                "user": user,
            }))
        }
        "leave" => {
            // Getting the daemon out of a room (issue #201) without logging
            // into the bot account by hand. Gated exactly like `invite`: by
            // the single persona gate every op but `hello`/`status` passes
            // through (see `handle_conn`) — there is no per-op allowlist in
            // this protocol, and inventing one here would be a second,
            // divergent notion of who may act.
            //
            // Leave *and* forget, via the same path the `leave_when_alone`
            // watcher uses: a left-but-remembered room is the #57 stale-entry
            // hazard — it keeps being thread-replayed at boot and stays
            // addressable over RPC.
            let spec = required_room("leave", &req)?;
            let reason = optional_str(&req, "reason")?;
            let room = resolve_room(client, Some(spec)).context("resolving `room`")?;
            let room_id = room.room_id().to_string();
            println!(
                "safehoused: leaving {room_id} on request from {persona}{}",
                reason.map(|r| format!(" ({r})")).unwrap_or_default()
            );
            crate::leave::leave_and_forget(client, &room, reason).await?;
            Ok(json!({
                "ok": true,
                "room_id": room_id,
                "reason": reason,
                "forgotten": true,
            }))
        }
        "add_to_space" => {
            let space = requested_room(client, &req, "space").context("resolving `space`")?;
            anyhow::ensure!(
                space.is_space(),
                "room {:?} is not a Space (m.space)",
                space.room_id().as_str()
            );
            let room = requested_room(client, &req, "room").context("resolving `room`")?;
            // Idempotent: only skip the write when *both* halves are already
            // present. A half-link (one side written, the other lost to a
            // mid-write crash) reports `false` and is repaired by re-running the
            // overwrite-idempotent link — retrying must never error or duplicate.
            let already = space_child_fully_linked(&space, &room).await?;
            if !already {
                link_room_to_space(client, &space, &room).await?;
            }
            Ok(json!({
                "ok": true,
                "space": space.room_id(),
                "room": room.room_id(),
                "already_linked": already,
            }))
        }
        "list_rooms" => {
            let mut rooms = Vec::new();
            for room in client.joined_rooms() {
                rooms.push(json!({
                    "room_id": room.room_id(),
                    "name": room.name(),
                    "encrypted": room.latest_encryption_state().await.map(|s| s.is_encrypted()).unwrap_or(false),
                    // A client can render/verify the fleet hierarchy from these
                    // two fields: whether this entry is a Space container, and
                    // (for a message room) the id of its confirmed parent Space.
                    "type": if room.is_space() { "space" } else { "room" },
                    "parent_space": reciprocal_parent_space(&room).await,
                }));
            }
            // #484: the rows are finished, so they are moved into the reply.
            // Handed to `json!`, each one would be serialized a second time.
            let mut reply = json!({"ok": true});
            reply["rooms"] = Value::Array(rooms);
            Ok(reply)
        }
        "members" => {
            // Who is in a room (#250): the joined and the invited, which are
            // the two states that can act in or enter it. A caller that treats
            // room membership as its trust boundary (claude-bot's operator-room
            // guard) compares this list against an allowlist before it acts;
            // `list_rooms` carries only a count and `read` only recent senders,
            // neither of which is membership. Read-only, so the sole-joined-room
            // shorthand `resolve_room` offers is fine here (contrast `leave`).
            // Served from the state the sync already holds: no extra CS-API
            // round trip.
            let room = requested_room(client, &req, "room").context("resolving `room`")?;
            let present = room
                .members(RoomMemberships::JOIN | RoomMemberships::INVITE)
                .await
                .with_context(|| format!("reading members of {}", room.room_id()))?;
            // #484: the rows borrow from `present` and are moved into the
            // reply, as `list_rooms` moves its own.
            let rows = present
                .iter()
                .map(|m| (m.user_id().as_str(), m.membership(), m.display_name()));
            let mut reply = json!({"ok": true, "room_id": room.room_id()});
            reply["members"] = Value::Array(members_rows(rows));
            Ok(reply)
        }
        "read" => {
            let limit = optional(&req, "limit", "a non-negative integer", Value::as_u64)?
                .unwrap_or(20)
                .min(100);
            let room = requested_room(client, &req, "room")?;
            let mut options = MessagesOptions::backward();
            options.limit = (limit as u32).into();
            // #582: only the page's events are wanted, and they are owned
            // here, so each one can be let go as it is read.
            let chunk = room.messages(options).await?.chunk;
            let own = client.user_id().map(|u| u.to_string()).unwrap_or_default();
            // `chunk` is newest first; rows are returned oldest first. #582:
            // the SDK's event is dropped as soon as it is parsed, so the page
            // is never held in both forms at once.
            let page = chunk
                .into_iter()
                .rev()
                .filter_map(|event| serde_json::from_str::<Value>(event.raw().json().get()).ok());
            // #252: events that stayed encrypted produce no row; say how
            // many, so a caller that counts rows can tell "nothing was
            // said" from "something was said I can't see". Counted as the
            // page is read, since only its messages are kept.
            let (events, undecryptable) = read_page(page);
            let messages = read_messages(room.room_id().as_str(), events, &own, registry).await?;
            let mut reply = json!({
                "ok": true,
                "room_id": room.room_id(),
                "undecryptable": undecryptable,
            });
            // #465: the finished rows move into the reply. `json!` would
            // serialize them into a second tree.
            reply["messages"] = Value::Array(messages);
            Ok(reply)
        }
        "check" => {
            // Peek mode (no-advance) and `limit`, per the issue spec. Default
            // is to advance the cursor past everything returned. An unset
            // `limit` no longer means unbounded (#188) — `Mailbox::check`
            // applies `DEFAULT_CHECK_LIMIT` itself; an explicit `limit` is
            // still honored, only clamped to a 1000-row ceiling in
            // `parse_check`. Either way `Mailbox::check` also bounds the reply
            // by `DEFAULT_CHECK_BYTE_BUDGET` (#190), so large envelopes may
            // come back in fewer rows than `limit` — reported via
            // `more_available`/`remaining` like any other truncation.
            let check = parse_check(&req)?;
            let result = registry
                .mailbox
                .check(persona, !check.peek, check.limit)
                .await?;
            // #435: the entries serialize into the reply as they are, once.
            // #723: each entry is consumed here, so its decoded body and
            // extensions are released as soon as their JSON exists rather
            // than held beside a JSON copy of the whole page.
            // `MailboxEntry`'s `Serialize` is the entry shape: `room_id`,
            // `event_id`, `sender`, `envelope`, then `matrix` (#194,
            // envelope-v1 §7a) only when the event carried metadata, and
            // `redaction` (#229, §7b) only on a redaction notification —
            // control data the client acts on (remove its archived copy of
            // `(room_id, redaction.redacts)`).
            let mut messages = Vec::with_capacity(result.entries.len());
            for entry in result.entries {
                messages.push(json!(entry));
            }
            let mut reply = json!({
                "ok": true,
                "advanced": !check.peek,
                // #188: tells a context-bounded caller whether a cap (default
                // or explicit `limit`) left unread mail behind, so it can
                // choose to call `check` again rather than assume the
                // mailbox is empty.
                "more_available": result.more_available,
                "remaining": result.remaining,
                // #321: unread mail the retention cap dropped before this
                // check — the one truncation `remaining` cannot describe,
                // since those rows are gone. Nonzero tells the caller its
                // mailbox is incomplete and the room history is the record.
                // A peek leaves the count standing; the advancing check
                // that reports it clears it. Documented in envelope-v1 §7d.
                "evicted_unread": result.evicted_unread,
            });
            // #465: the finished rows move into the reply, as `read`'s do.
            // `json!` would serialize them into a second tree.
            reply["messages"] = Value::Array(messages);
            // #364: what `ack` takes; absent when there are no messages.
            if let Some(token) = result.ack_token {
                reply["ack_token"] = json!(token);
            }
            Ok(reply)
        }
        "ack" => {
            // #364: the second half of a `check` with `peek: true` — sent
            // once the caller has the reply somewhere safe.
            let token = req
                .get("token")
                .and_then(Value::as_str)
                .context("ack `token` must be a string")?;
            let advanced = registry.mailbox.ack(persona, token).await?;
            Ok(json!({"ok": true, "advanced": advanced}))
        }
        other => anyhow::bail!("unknown op {other:?}"),
    }
}

/// The `read` op's rows, from a page's `m.room.message` events in
/// chronological order, as `read_page` returns them. Split out of `handle_op`
/// so it is testable without a joined room.
///
/// #231: an `m.audio` row's envelope gets the body the live path delivered
/// (the stored transcript, or the file name plus the failure note) instead of
/// the bare file name. A voice note with nothing stored is queued for a
/// bounded background backfill and keeps its file name for this read.
///
/// `room_id` is the room the events came from: where an edit's original
/// went (#308), and where a reply without an `@persona` went when the daemon
/// delivered it (#322), are on record per room.
///
/// #465: the events are the caller's own parsed copy, handed over. Each row
/// is built from its event's `content` in place rather than from a copy of
/// it. #582: every event given becomes a row. Nothing is filtered here, so a
/// page goes through `read_page` first. #819: each event is dropped once its
/// row is built, so none is still held while the mailbox is asked. #906: the
/// row takes the event's slot, so the vector given is the one returned.
pub(super) async fn read_messages(
    room_id: &str,
    mut messages: Vec<Value>,
    own: &str,
    registry: &Registry,
) -> Result<Vec<Value>> {
    debug_assert!(
        messages
            .iter()
            .all(|event| event["type"] == "m.room.message"),
        "`read_messages` renders what `read_page` kept"
    );
    // #414: the lookup borrows the page as it is, so a page with no audio on
    // it (most pages) is not copied body by body to find that out. It runs
    // before any content is taken below: a queued job copies what it needs.
    let transcripts = match registry.voice.get() {
        Some(voice) => voice.bodies_for_read(&messages).await,
        None => HashMap::new(),
    };
    let mut missing_recipients = Vec::new();
    for (index, slot) in messages.iter_mut().enumerate() {
        // #906: what the row keeps of its event is moved out of it, null
        // where the event has no such key.
        let mut take = |key: &str| slot.get_mut(key).map(Value::take).unwrap_or_default();
        let mut content = take("content");
        let event_id = take("event_id");
        let ts = take("origin_server_ts");
        let sender = match take("sender") {
            Value::String(sender) => sender,
            _ => String::new(),
        };
        // #308: a human's edit is read as the message it turns its target
        // into, before anything below looks at the body, exactly as live
        // delivery reads it.
        let replaces = envelope::apply_correction(&mut content);
        if let Some(body) = event_id.as_str().and_then(|id| transcripts.get(id)) {
            transcribe::apply_body(&mut content, body);
        }
        let mut obj = serde_json::Map::new();
        obj.insert("own".into(), json!(sender == own));
        obj.insert("ts".into(), ts);
        // Described, never fetched: an agent asks for the bytes with
        // `fetch_media` when it needs them.
        if let Some(a) = envelope::attachment_from_content(&content) {
            obj.insert("attachment".into(), a);
        }
        // #224: a top-level `thread_root` is emitted only when the event
        // carries an `m.thread` relation with a string root id, so a thread
        // root / main-timeline event never looks threaded.
        let relation_root = envelope::thread_root_from_content(&content);
        if let Some(root) = &relation_root {
            obj.insert("thread_root".into(), json!(root));
        }
        // #308: a top-level `replaces` names the event a human's edit
        // replaces, so a client holding that event can supersede its copy.
        // Absent on every other row. The envelope below is addressed from
        // the same record live delivery used, which is why an edit read on
        // a page without its original still names the same recipient.
        if let Some(original) = &replaces {
            obj.insert("replaces".into(), json!(original));
        }
        // §7.2: never hand an agent a guessed envelope for a version we
        // don't support — mark it so the agent can surface, not act.
        match envelope::from_event_json(&content, &sender, &registry.personas, None) {
            envelope::Inbound::Envelope {
                mut env,
                addressing,
                ..
            } => {
                // Live delivery skips synthesized voice copies. They remain
                // readable attachments, but have no human delivery to recover.
                if matches!(addressing, envelope::Addressing::HumanImplicit)
                    && !tts::is_tts_event(&content)
                {
                    // An edit uses its original's recorded route (§5.4).
                    // An ordinary reply uses its own route at delivery (§5.2).
                    let source_id = replaces.as_deref().or(event_id.as_str());
                    let threads = registry.threads.lock().await;
                    if let Some(to) = source_id.and_then(|id| threads.recipient_of(room_id, id)) {
                        env.to = to;
                    } else if replaces.is_none() {
                        missing_recipients.push(index);
                    }
                }
                obj.insert("envelope".into(), serde_json::to_value(env)?);
            }
            envelope::Inbound::UnsupportedVersion(v) => {
                obj.insert("unsupported_version".into(), json!(v));
            }
        }
        // Last, since everything above reads them.
        obj.insert("event_id".into(), event_id);
        obj.insert("sender".into(), Value::String(sender));
        *slot = Value::Object(obj);
    }
    // A repeated event id may need the same transcript again. Once every
    // row owns its body, free the map before the mailbox wait (#855).
    drop(transcripts);

    // Batch cache misses so the mailbox scans the room's saved thread
    // targets once, keeping those of these events, before checking retained
    // deliveries by event id. The ids are read back from the rows (#819); a
    // row whose id is absent or no string has nothing to look up.
    let missing_ids = missing_recipients
        .iter()
        .filter_map(|&index| messages[index]["event_id"].as_str());
    let saved = registry.recorded_thread_targets(room_id, missing_ids).await;
    for index in missing_recipients {
        let row = &mut messages[index];
        let target = row["event_id"].as_str().and_then(|id| saved.get(id));
        if let Some(target) = target {
            row["envelope"]["to"] = json!(target.persona);
        } else if row.get("thread_root").is_some() {
            // No record places this reply. A main-timeline row is already
            // a known broadcast (§5.3).
            row["routing"] = json!(ROUTING_UNRESOLVED);
        }
    }
    Ok(messages)
}

/// What `read` wants from a page of timeline events (#582): the
/// `m.room.message` events, untouched and in the order given, and how many
/// events stayed encrypted (#252). Each event is looked at once and, unless
/// it is a message, dropped before the next is read, so a lazy `events` never
/// has the whole page alive.
///
/// The SDK tries to decrypt every `m.room.encrypted` event in the batch; one
/// it could not is still `m.room.encrypted`, is no `m.room.message`, and
/// would otherwise vanish from the reply without a trace. Two kinds are not
/// counted, because neither could ever have been a row: a redacted event
/// (`unsigned.redacted_because`; deleted, not hidden) and a reaction, whose
/// `m.annotation` relation an encrypted room keeps in the clear.
///
/// Redaction is the marker's presence, whatever its value, and nothing else.
/// `is_redacted` in `main.rs` also takes empty content for one, which here
/// would leave a hidden message uncounted.
fn read_page(events: impl IntoIterator<Item = Value>) -> (Vec<Value>, u64) {
    let mut messages = Vec::new();
    let mut undecryptable = 0;
    for event in events {
        match event.get("type").and_then(Value::as_str) {
            Some("m.room.message") => messages.push(event),
            Some("m.room.encrypted") => {
                let unredacted = !crate::has_redaction_marker(&event);
                let annotation = event
                    .get("content")
                    .and_then(|c| c.get("m.relates_to"))
                    .and_then(|r| r.get("rel_type"))
                    .and_then(Value::as_str)
                    == Some("m.annotation");
                if unredacted && !annotation {
                    undecryptable += 1;
                }
            }
            _ => {}
        }
    }
    (messages, undecryptable)
}

/// Resolve the thread a `send` to `room_id` belongs to: `(root,
/// m.relates_to)`. An explicit `thread_root` wins over `task_id`-based
/// resolution (#194); a `task_id` only resolves to a root recorded in the same
/// room. The `latest` event of the reply chain is whatever the registry has
/// seen for that root, else the root itself.
fn resolve_send_thread(
    threads: &ThreadState,
    room_id: &str,
    outbound: &OutboundSend,
) -> (Option<String>, Option<Value>) {
    let known_root = match (&outbound.thread_root, &outbound.env.task_id) {
        (Some(root), _) => Some(root.clone()),
        (None, Some(task_id)) => threads.root_for_task(room_id, task_id),
        (None, None) => None,
    };
    let relates_to = known_root
        .as_deref()
        .map(|root| envelope::thread_relation(root, threads.latest_in_thread(root)));
    (known_root, relates_to)
}

/// Synthesize and send the audio companion once Matrix accepts the text.
async fn speak_reply(
    registry: &Registry,
    room: &Room,
    known_root: Option<&str>,
    persona: &str,
    env: &Envelope,
    text_event_id: &str,
) -> std::result::Result<String, String> {
    let synth = registry.tts.get().ok_or("tts is not configured")?;
    let spoken = tts::spoken_text(&env.body, synth.max_chars());
    let bytes = synth.synthesize(&spoken).await?;
    let relation = reply_relation(known_root, env.task_id.is_some(), text_event_id);
    timeout(
        Duration::from_secs(synth.timeout_seconds()),
        send_voice_reply(room, synth, persona, text_event_id, relation, bytes),
    )
    .await
    .map_err(|_| {
        format!(
            "uploading the voice reply took longer than the {}s tts.timeout_seconds cap",
            synth.timeout_seconds()
        )
    })?
    .map_err(|err| format!("uploading the voice reply failed: {err:#}"))
}

/// #277: the `m.relates_to` tying a voice reply to its text event. Inside a
/// thread — a known root, or a `task_id` send that just *became* the root —
/// it is a native `m.thread` reply, so the bubble lands where the
/// conversation is; on the main timeline a plain rich reply, so clients show
/// it under the text rather than as an unrelated message.
fn reply_relation(known_root: Option<&str>, starts_thread: bool, text_event_id: &str) -> Value {
    match known_root {
        Some(root) => envelope::thread_relation(root, text_event_id),
        None if starts_thread => envelope::thread_relation(text_event_id, text_event_id),
        None => json!({"m.in_reply_to": {"event_id": text_event_id}}),
    }
}

/// #277: upload `bytes` and post them as an MSC3245 voice message related to
/// `text_event_id`. `AttachmentInfo::Voice` is what makes it a voice message
/// (`msgtype: "m.audio"` plus `org.matrix.msc3245.voice`), and
/// `send_attachment` encrypts the media automatically in an encrypted room.
/// `extra_content` carries the relation and the [`tts::TTS_KEY`] marker
/// without the extra `GET /event` round-trip `AttachmentConfig::reply` would
/// make. Returns the audio event's id.
async fn send_voice_reply(
    room: &Room,
    synth: &Synthesizer,
    persona: &str,
    text_event_id: &str,
    relation: Value,
    bytes: Vec<u8>,
) -> Result<String> {
    // Only Ogg Opus bytes yield a duration; anything else shows no length
    // rather than a wrong one.
    let duration = tts::ogg_opus_duration_ms(&bytes).map(Duration::from_millis);
    let mut extra = serde_json::Map::new();
    extra.insert("m.relates_to".to_owned(), relation);
    extra.insert(
        tts::TTS_KEY.to_owned(),
        json!({"v": 1, "from": persona, "source_event_id": text_event_id}),
    );
    let config = AttachmentConfig::new()
        .info(AttachmentInfo::Voice(BaseAudioInfo {
            duration,
            size: UInt::new(bytes.len() as u64),
            // The SDK emits MSC1767 duration only with a waveform. An empty
            // vector enables the duration block and serializes without samples.
            waveform: Some(Vec::new()),
        }))
        .extra_content(Some(extra));
    let response = room
        .send_attachment(synth.filename(), synth.mime(), bytes, config)
        .await
        .context("sending the voice message")?;
    Ok(response.event_id.to_string())
}

/// Treat omission and JSON null alike. Any other value must have the
/// expected type. `check` rejects explicit nulls to protect its cursor.
fn optional<'a, T>(
    req: &'a Value,
    field: &str,
    kind: &str,
    read: impl FnOnce(&'a Value) -> Option<T>,
) -> Result<Option<T>> {
    match req.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => read(value)
            .map(Some)
            .with_context(|| format!("`{field}` must be {kind}")),
    }
}

fn optional_str<'a>(req: &'a Value, field: &str) -> Result<Option<&'a str>> {
    optional(req, field, "a string", Value::as_str)
}

/// Build the outbound envelope for a `send` request. `persona` comes from the
/// authenticated connection (§6 — the socket connection is the identity), not
/// from `req`; the request is never even inspected for a `from` field, so a
/// client cannot spoof it no matter what it sends.
///
/// #572: move the strings and `meta` out of `req` to reuse their buffers.
/// The caller still resolves `room` from the request.
fn build_send_envelope(persona: &str, req: &mut Value) -> Result<OutboundSend> {
    // Validate before taking the string so a wrong type cannot disappear.
    let mut take_string = |key: &str| -> Result<Option<String>> {
        optional_str(req, key)?;
        Ok(match req.get_mut(key).map(Value::take) {
            Some(Value::String(s)) => Some(s),
            _ => None,
        })
    };
    let to = take_string("to")?.context("send requires `to`")?;
    let body = take_string("body")?.context("send requires `body`")?;
    let task_id = take_string("task_id")?;
    let thread_root = take_string("thread_root")?.filter(|s| !s.is_empty());
    // Validated further down, in the order it always was.
    let meta = req.get_mut("meta").map(Value::take);
    let requested = optional_str(req, "type")?.unwrap_or("chat");
    // §9 (#95): a type this build doesn't know is **degraded to `chat`, not
    // rejected** — on this path too, not just on ingest. New types are additive
    // and don't bump `v`, so the common cause is a caller that is simply newer
    // than this daemon; refusing the send is the one outcome that actually
    // loses the message, since the RPC caller does not retry as `chat` itself.
    // The trade-off is deliberate: an agent that mistypes `type` no longer gets
    // an error. The daemon's warning goes to *its* stderr, which a caller on the
    // far side of the socket never reads, and `known_types` only helps a caller
    // that diffs it up front — so the degrade is also reported back in-band on
    // the `send` reply (see `OutboundSend::degraded_from`).
    let kind = envelope::degrade_unknown_type(requested, "send");
    let degraded_from = (kind != requested).then(|| requested.to_owned());
    if let Some(t) = &task_id {
        anyhow::ensure!(
            t.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
            "task_id must be [A-Za-z0-9_]"
        );
    }
    // Advisory only (D16) — the daemon never acts on this, it just carries it
    // through so a receiver's `check` output preserves the sender's hint.
    let wake = optional(req, "wake", "a boolean", Value::as_bool)?;
    // #277: absent or null follows `tts.when`.
    let speak = optional(req, "speak", "a boolean", Value::as_bool)?;
    // §4a: agent-originated `completion` meta (#30). Unlike ingest — which
    // degrades an invalid completion to `chat` (D18) — an agent's *own* send is
    // rejected outright on bad meta rather than silently downgraded, so the
    // agent learns its completion won't be feed-eligible instead of discovering
    // it vanished. `meta` is only meaningful for `completion`; supplying it on
    // any other type is a request error, and a `completion` without valid
    // `completion-v1` meta is refused here.
    let meta = match meta {
        Some(m) if !m.is_null() => {
            anyhow::ensure!(
                kind == "completion",
                "`meta` is only valid for type \"completion\", not {requested:?}"
            );
            envelope::validate_completion_meta(&m)
                .map_err(|e| anyhow::anyhow!("invalid completion-v1 meta: {e}"))?;
            Some(m)
        }
        _ => {
            anyhow::ensure!(
                kind != "completion",
                "type \"completion\" requires a `meta` object (completion-v1)"
            );
            None
        }
    };
    Ok(OutboundSend {
        env: Envelope {
            v: 1,
            from: persona.to_owned(), // stamped here; never taken from the request
            to,
            kind: kind.to_owned(),
            task_id,
            body,
            wake,
            meta,
            in_reply_to: None,
            extra: serde_json::Map::new(),
        },
        degraded_from,
        thread_root,
        speak,
    })
}

/// Shared success fields after `fetch_media` or `fetch_file` validates the download.
fn download_reply(event_id: &str, name: &str, data: &[u8]) -> Value {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let mut reply = json!({
        "ok": true,
        "event_id": event_id,
        "name": name,
        "size": data.len(),
    });
    // Move the encoded string into the reply. Interpolating it in json! copies it.
    reply["data_base64"] = Value::String(STANDARD.encode(data));
    reply
}

/// Largest attachment `fetch_media` returns. matrix-sdk 0.18 buffers the
/// whole download, so the advertised size is checked before it and the real
/// size after.
const MAX_FETCH_BYTES: usize = 10 * 1024 * 1024;

/// The content type `fetch_media` reports, decided by the bytes where they
/// can say (images, PDF), never by the sender's claim alone. Anything outside
/// these types is refused: an agent gets pictures, documents and text, not
/// executables or archives.
fn fetch_media_type(claimed: &str, data: &[u8]) -> Result<&'static str> {
    anyhow::ensure!(!data.is_empty(), "the attachment is empty");
    anyhow::ensure!(
        data.len() <= MAX_FETCH_BYTES,
        "attachment is {} bytes; fetch_media returns at most {} MiB",
        data.len(),
        MAX_FETCH_BYTES / (1024 * 1024)
    );
    let sniffed = if data.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if data.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if data.starts_with(b"GIF87a") || data.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if data.len() > 12 && &data[..4] == b"RIFF" && &data[8..12] == b"WEBP" {
        Some("image/webp")
    } else if data.starts_with(b"%PDF-") {
        Some("application/pdf")
    } else {
        None
    };
    if let Some(t) = sniffed {
        return Ok(t);
    }
    let textual = matches!(
        claimed,
        "text/plain"
            | "text/csv"
            | "text/markdown"
            | "application/json"
            | "text/x-log"
            | "application/x-ndjson"
            | ""
    ) || claimed.starts_with("text/");
    anyhow::ensure!(
        textual && std::str::from_utf8(data).is_ok(),
        "attachment type {claimed:?} isn't served: images (png/jpeg/gif/webp), PDF and UTF-8 text only"
    );
    Ok("text/plain")
}

/// Largest image `send_image` accepts, decoded. matrix.org's upload limit is
/// larger, but an agent posting a 50 MB "image" is a bug, not a picture.
const MAX_IMAGE_BYTES: usize = 10 * 1024 * 1024;

/// The formats every Matrix client renders inline. Anything else (SVG
/// especially, which is a document that can carry script) is refused.
const IMAGE_TYPES: [&str; 4] = ["image/png", "image/jpeg", "image/webp", "image/gif"];

#[derive(Debug)]
struct SendImage {
    data: Vec<u8>,
    mime: mime::Mime,
    filename: String,
    caption: Option<String>,
    to: Option<String>,
    width: Option<u32>,
    height: Option<u32>,
    reply_to: Option<matrix_sdk::ruma::OwnedEventId>,
}

/// The `filename` of an upload, if it names one: a name, never a path.
fn parse_filename(req: &Value) -> Result<Option<String>> {
    match optional_str(req, "filename")? {
        Some(f) if !f.is_empty() && f.len() <= 255 && !f.contains(['/', '\\']) => {
            Ok(Some(f.to_string()))
        }
        Some(f) => anyhow::bail!("filename {f:?}: 1-255 characters, no path separators"),
        None => Ok(None),
    }
}

fn parse_caption(req: &Value) -> Result<Option<String>> {
    Ok(optional_str(req, "caption")?
        .filter(|c| !c.is_empty())
        .map(str::to_owned))
}

/// The `to` of an upload, which only shapes the header over its caption. A
/// non-string is refused, not ignored; and an @user can't carry a control
/// character, which would forge a second header line in the plain body.
fn parse_caption_to(req: &Value) -> Result<Option<String>> {
    match optional_str(req, "to")? {
        None => Ok(None),
        Some(t)
            if t == "*"
                || envelope::valid_persona(t)
                || (t.starts_with('@') && t.len() <= 255 && !t.chars().any(char::is_control)) =>
        {
            Ok(Some(t.to_owned()))
        }
        Some(t) => anyhow::bail!("to {t:?}: a persona, `*` or an @user:server"),
    }
}

/// `{"op":"send_image","image_base64":..., "content_type":"image/png",
/// "filename"?, "caption"?, "to"?, "width"?, "height"?, "reply_to"?: "$event", "room"?}`.
/// `to` (a persona, `*` or an `@user:server`) only shapes the attribution
/// header over the caption; it addresses nothing.
/// The bytes travel inline, not as a path, so the daemon never opens a file an
/// agent names.
fn parse_send_image(req: &Value) -> Result<SendImage> {
    use base64::Engine as _;
    let b64 = req
        .get("image_base64")
        .and_then(Value::as_str)
        .context("send_image requires `image_base64`")?;
    // Base64 is 4/3 the size: refuse an oversized payload before decoding it.
    anyhow::ensure!(
        b64.len() <= MAX_IMAGE_BYTES / 3 * 4 + 4,
        "image larger than {} MiB",
        MAX_IMAGE_BYTES / (1024 * 1024)
    );
    let data = base64::engine::general_purpose::STANDARD
        .decode(b64.trim())
        .context("`image_base64` is not valid base64")?;
    anyhow::ensure!(!data.is_empty(), "image is empty");
    anyhow::ensure!(
        data.len() <= MAX_IMAGE_BYTES,
        "image larger than {} MiB",
        MAX_IMAGE_BYTES / (1024 * 1024)
    );
    let content_type = req
        .get("content_type")
        .and_then(Value::as_str)
        .context("send_image requires `content_type`")?;
    anyhow::ensure!(
        IMAGE_TYPES.contains(&content_type),
        "content_type {content_type:?} not one of {IMAGE_TYPES:?}"
    );
    let mime: mime::Mime = content_type.parse().context("content_type")?;
    let filename = parse_filename(req)?.unwrap_or_else(|| format!("image.{}", mime.subtype()));
    let caption = parse_caption(req)?;
    let to = parse_caption_to(req)?;
    let dim = |field: &str| {
        optional(req, field, "a positive integer", |v| {
            v.as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .filter(|n| *n > 0)
        })
    };
    let reply_to = match optional_str(req, "reply_to")? {
        Some(e) => Some(
            matrix_sdk::ruma::OwnedEventId::try_from(e)
                .map_err(|_| anyhow::anyhow!("reply_to {e:?} is not an event id"))?,
        ),
        None => None,
    };
    Ok(SendImage {
        data,
        mime,
        filename,
        caption,
        to,
        width: dim("width")?,
        height: dim("height")?,
        reply_to,
    })
}

/// A validated `react` request (#220): the event to annotate and the key.
#[derive(Debug)]
struct ReactRequest {
    event_id: OwnedEventId,
    key: String,
}

/// A validated `redact` request (#220).
#[derive(Debug)]
struct RedactRequest {
    event_id: OwnedEventId,
    reason: Option<String>,
}

fn parse_react(req: &Value) -> Result<ReactRequest> {
    let event_id = parse_event_id("react", req)?;
    let key = req
        .get("key")
        .and_then(Value::as_str)
        .context("react requires `key`")?;
    validate_reaction_key(key)?;
    Ok(ReactRequest {
        event_id,
        key: key.to_owned(),
    })
}

fn parse_redact(req: &Value) -> Result<RedactRequest> {
    let event_id = parse_event_id("redact", req)?;
    let reason = optional_str(req, "reason")?.map(str::to_owned);
    Ok(RedactRequest { event_id, reason })
}

/// A validated `check` request (#313). A supplied `peek` must be a boolean and
/// a supplied `limit` a non-negative integer. Defaults apply only when keys
/// are absent. An omitted `peek` means a consuming read, so confusing an
/// invalid value with an absent key could advance the durable unread cursor.
#[derive(Debug, PartialEq)]
struct CheckRequest {
    peek: bool,
    /// The most rows to return, already clamped to [`MAX_CHECK_LIMIT`].
    limit: Option<u32>,
}

fn parse_check(req: &Value) -> Result<CheckRequest> {
    let peek = match req.get("peek") {
        None => false,
        Some(Value::Bool(peek)) => *peek,
        Some(_) => anyhow::bail!("check `peek` must be a boolean"),
    };
    let limit = match req.get("limit") {
        None => None,
        Some(limit) => Some(
            limit
                .as_u64()
                .context("check `limit` must be a non-negative integer")?
                .min(MAX_CHECK_LIMIT) as u32,
        ),
    };
    Ok(CheckRequest { peek, limit })
}

/// A validated `reactions` request (#252).
#[derive(Debug, PartialEq)]
struct ReactionsRequest {
    event_id: OwnedEventId,
    /// Only reactions with exactly this key, when set.
    key: Option<String>,
    /// The most rows to return, already clamped to [`MAX_REACTIONS_LIMIT`].
    limit: usize,
}

fn parse_reactions(req: &Value) -> Result<ReactionsRequest> {
    let event_id = parse_event_id("reactions", req)?;
    let key = optional_str(req, "key")?;
    if let Some(key) = key {
        // Apply the same rule as `react` and `ReactionScan`.
        validate_reaction_key(key)?;
    }
    let limit = optional(req, "limit", "a non-negative integer", Value::as_u64)?
        .unwrap_or(DEFAULT_REACTIONS_LIMIT)
        .min(MAX_REACTIONS_LIMIT);
    Ok(ReactionsRequest {
        event_id,
        key: key.map(str::to_owned),
        limit: limit as usize,
    })
}

/// The result of one live relations scan.
#[derive(Debug)]
struct FoundReactions {
    rows: Vec<Value>,
    undecryptable: u64,
    truncated: bool,
}

struct Reaction {
    ts: u64,
    sender: String,
    key: String,
}

/// Retain only the first non-redacted occurrence of each id across pages.
/// `None` reserves an id even when the event was filtered out or encrypted.
#[derive(Default)]
struct ReactionScan {
    by_id: HashMap<String, Option<Reaction>>,
    undecryptable: u64,
}

impl ReactionScan {
    fn record(&mut self, mut event: Value, target: &str, key: Option<&str>) {
        fn take_string(object: &mut Value, name: &str) -> Option<String> {
            match object.get_mut(name)?.take() {
                Value::String(s) => Some(s),
                _ => None,
            }
        }

        if crate::has_redaction_marker(&event) {
            return;
        }
        let Some(event_id) = take_string(&mut event, "event_id") else {
            return;
        };
        self.by_id.entry(event_id).or_insert_with(|| {
            match event.get("type")?.as_str()? {
                "m.room.encrypted" => {
                    // The key is unknown, so count this id under any filter.
                    self.undecryptable += 1;
                    return None;
                }
                "m.reaction" => {}
                _ => return None,
            }
            let relation = event.get_mut("content")?.get_mut("m.relates_to")?;
            if relation.get("rel_type")?.as_str()? != "m.annotation"
                || relation.get("event_id")?.as_str()? != target
            {
                return None;
            }
            // Enforce the same key rules as `react` so a row cannot carry long text.
            let found_key = take_string(relation, "key")?;
            if validate_reaction_key(&found_key).is_err() || key.is_some_and(|k| k != found_key) {
                return None;
            }
            Some(Reaction {
                ts: event.get("origin_server_ts")?.as_u64()?,
                sender: take_string(&mut event, "sender")?,
                key: found_key,
            })
        });
    }

    /// A late page can change who claimed first. Sort all matches before
    /// applying even a zero limit, and build JSON only for returning rows (#460).
    fn finish(self, limit: usize, unscanned: bool) -> FoundReactions {
        let mut rows: Vec<_> = self
            .by_id
            .into_iter()
            .filter_map(|(id, row)| row.map(|row| (id, row)))
            .collect();
        rows.sort_unstable_by(|(id_a, a), (id_b, b)| (a.ts, id_a).cmp(&(b.ts, id_b)));
        let truncated = unscanned || rows.len() > limit;
        FoundReactions {
            rows: rows
                .into_iter()
                .take(limit)
                .map(|(id, row)| {
                    Value::from_iter([
                        ("event_id", Value::String(id)),
                        ("sender", Value::String(row.sender)),
                        ("key", Value::String(row.key)),
                        ("ts", Value::from(row.ts)),
                    ])
                })
                .collect(),
            undecryptable: self.undecryptable,
            truncated,
        }
    }
}

/// The `event_id` of a `react`/`redact`/`reactions`/`fetch_media`/`fetch_file`
/// request, parsed as a Matrix event id.
fn parse_event_id(op: &str, req: &Value) -> Result<OwnedEventId> {
    let event_id = req
        .get("event_id")
        .and_then(Value::as_str)
        .with_context(|| format!("{op} requires `event_id`"))?;
    OwnedEventId::try_from(event_id)
        .map_err(|_| anyhow::anyhow!("event_id {event_id:?} is not an event id"))
}

/// `leave` and the reaction ops require an explicit room. An event id only
/// means something inside its room, and guessing is destructive for `leave`
/// and `redact`.
fn required_room<'a>(op: &str, req: &'a Value) -> Result<&'a str> {
    req.get("room")
        .and_then(Value::as_str)
        .with_context(|| format!("`room` required for `{op}`"))
}

/// A reaction key is a single emoji or a short string (#220): non-empty, at
/// most [`MAX_REACTION_KEY_BYTES`] bytes of UTF-8, and free of control
/// characters (newline, tab, NUL, DEL and the rest of C0/C1: `char::is_control`).
fn validate_reaction_key(key: &str) -> Result<()> {
    anyhow::ensure!(!key.is_empty(), "reaction key must not be empty");
    anyhow::ensure!(
        key.len() <= MAX_REACTION_KEY_BYTES,
        "reaction key is {} bytes; at most {MAX_REACTION_KEY_BYTES} allowed",
        key.len()
    );
    anyhow::ensure!(
        !key.chars().any(char::is_control),
        "reaction key must not contain control characters"
    );
    Ok(())
}

/// `redact` only touches the daemon's own reactions (#220): the fetched
/// event must have `type` `m.reaction`, carry no `state_key` at all (a state
/// event is room configuration, never a reaction), and have this daemon's
/// user id as its `sender`. Fails closed: an event that did not parse, a
/// missing or non-string `type`/`sender`, or a client with no user id is not
/// provably one of ours and is refused like anyone else's. The error is
/// exactly [`NOT_OWN_REACTION`] (no context wrapped around it), so the
/// reply's `error` is the bare token a client matches on.
fn ensure_own_reaction(event: Option<&Value>, own: Option<&UserId>) -> Result<()> {
    let Some(event) = event.and_then(Value::as_object) else {
        anyhow::bail!(NOT_OWN_REACTION);
    };
    let is_reaction = event.get("type").and_then(Value::as_str) == Some("m.reaction");
    let is_state = event.contains_key("state_key");
    let is_own = match (event.get("sender").and_then(Value::as_str), own) {
        (Some(sender), Some(own)) => sender == own.as_str(),
        _ => false,
    };
    anyhow::ensure!(is_reaction && !is_state && is_own, NOT_OWN_REACTION);
    Ok(())
}

/// The `"send"` success reply.
///
/// `type` is always present — it is what actually went on the wire, which is
/// not necessarily what the caller asked for (§9 degrade). `degraded_from`
/// appears **only** when the two differ, so an honored send keeps exactly the
/// reply shape it has always had (purely additive `type`), while a degraded one
/// is detectable with a single key lookup instead of by reading the daemon's
/// stderr on another host (#95).
fn send_reply(event_id: &str, room_id: &str, kind: &str, degraded_from: Option<&str>) -> Value {
    let mut reply = json!({
        "ok": true,
        "event_id": event_id,
        "room_id": room_id,
        "type": kind,
    });
    if let Some(requested) = degraded_from {
        reply["degraded_from"] = json!(requested);
    }
    reply
}

/// A validated `send`, including options that stay outside the wire envelope.
#[derive(Debug)]
struct OutboundSend {
    env: Envelope,
    /// #194: an explicit event id overrides the task's thread. Empty means absent.
    thread_root: Option<String>,
    /// `Some(requested)` when the caller named a `type` this build does not
    /// know and it was degraded to `chat` (#95). Without this the reply is
    /// byte-identical to a fully honored send, so a typo'd or newer-than-daemon
    /// `type` is 100% silent from the caller's seat: the once-per-session
    /// warning lands on the daemon's stderr (possibly another host), and the
    /// `known_types` advertisement only helps a caller that actively diffs it.
    degraded_from: Option<String>,
    /// #277: the caller's `speak` override — `Some(true)`/`Some(false)` as
    /// sent, `None` when absent or `null` (follow `tts.when`).
    speak: Option<bool>,
}

/// How long `create_room` waits for the concurrent sync loop to deliver the
/// new room's state before acknowledging anyway (#58). Normally one sync
/// round-trip (well under a second); the ceiling only matters when the
/// homeserver is struggling, where blocking the RPC longer helps nobody.
const CREATE_ROOM_VISIBILITY_TIMEOUT: Duration = Duration::from_secs(10);

/// Wait until the just-created `room` has synced and resolves to `name`, or
/// the bounded wait expires. The SDK announces each change to a room's
/// details, so nothing is polled.
///
/// The SDK reports an empty `m.room.name` as no name at all, so an empty
/// `name` is matched by an unnamed room (#779); compared as given it could
/// never match, and the reply sat out the whole limit. The room must have
/// synced as well, because an unnamed room matches an empty `name` before any
/// state arrives, and `is_space` would not yet see a new Space.
///
/// Timeout is soft: the room exists either way, only by-name addressing lags
/// until the next sync — log it and move on.
async fn await_room_name_visible(room: &Room, name: &str) {
    // Subscribed before the first look, so no change can fall between the two.
    let mut updates = room.subscribe_info();
    let named = async {
        while !(room.is_state_partially_or_fully_synced()
            && room.name().unwrap_or_default() == name)
        {
            // `room` holds what is being watched, so this ends only on a change.
            updates.next().await;
        }
    };
    if timeout(CREATE_ROOM_VISIBILITY_TIMEOUT, named)
        .await
        .is_err()
    {
        eprintln!(
            "safehoused: created room {} still not name-resolvable after \
             {CREATE_ROOM_VISIBILITY_TIMEOUT:?} — by-name addressing lags until the next sync",
            room.room_id()
        );
    }
}

/// The `members` reply rows (#250): `join` and `invite` members only, each as
/// `{user_id, membership, display_name}`, sorted by `user_id` so two readings
/// of the same room compare equal. Any other membership state (left, banned,
/// knocked) is dropped here even if the caller handed it in, so the op's
/// contract does not depend on which states the SDK query was asked for.
/// The rows are borrowed (#484), so each string is copied once, into the row
/// it ends up in, and `membership` is the state's own Matrix name.
/// Pure, so it is tested without a live room.
fn members_rows<'a, I>(rows: I) -> Vec<Value>
where
    I: IntoIterator<Item = (&'a str, &'a MembershipState, Option<&'a str>)>,
{
    let mut kept: Vec<_> = rows
        .into_iter()
        .filter(|(_, membership, _)| {
            matches!(membership, MembershipState::Join | MembershipState::Invite)
        })
        .collect();
    kept.sort_by_key(|&(user_id, ..)| user_id);
    kept.into_iter()
        .map(|(user_id, membership, display_name)| {
            json!({
                "user_id": user_id,
                "membership": membership,
                "display_name": display_name,
            })
        })
        .collect()
}

/// Whether `spec` names `room` — by id, display name, canonical alias, or
/// any alt alias (the accepted address forms).
fn room_matches(room: &Room, spec: &str) -> bool {
    room.room_id().as_str() == spec
        || room.name().as_deref() == Some(spec)
        || room.canonical_alias().is_some_and(|a| a.as_str() == spec)
        || room.alt_aliases().iter().any(|a| a.as_str() == spec)
}

/// Only omission and null may select the sole joined room. Treating a
/// malformed selector as absent could send to the wrong audience (#629).
fn requested_room(client: &Client, req: &Value, field: &str) -> Result<Room> {
    resolve_room(client, optional_str(req, field)?)
}

/// Room by id, name, or alias, or the sole joined room when `spec` is omitted.
///
/// Ambiguity is an **error**, never a silent first-match: once the fleet has
/// several similarly-named rooms, guessing would misroute. So every joined
/// room is checked against the spec and counted once, however many of its
/// fields match — and a spec that looks like a room id gets no shortcut,
/// because another room may carry that id as its name. An omitted spec is
/// only valid when exactly one room is joined, and reads no room fields.
fn resolve_room(client: &Client, spec: Option<&str>) -> Result<Room> {
    let mut rooms = client.joined_rooms();
    rooms.retain(|room| room.state() == RoomState::Joined);
    if let Some(s) = spec {
        rooms.retain(|room| room_matches(room, s));
    }
    match (<[Room; 1]>::try_from(rooms), spec) {
        (Ok([room]), _) => Ok(room),
        (Err(rooms), Some(s)) if rooms.is_empty() => {
            anyhow::bail!("no joined room matching {s:?}")
        }
        (Err(rooms), Some(s)) => anyhow::bail!(
            "ambiguous room spec {s:?}: {} joined rooms match",
            rooms.len()
        ),
        (Err(rooms), None) => anyhow::bail!("`room` required: {} rooms joined", rooms.len()),
    }
}

/// D6: refuse to put anything into an unencrypted room (a Space, or a
/// plaintext room the daemon was invited to), naming the room. Call it before
/// any upload, send or thread-root claim.
async fn ensure_encrypted(op: &str, room: &Room) -> Result<()> {
    anyhow::ensure!(
        room.latest_encryption_state()
            .await
            .context("reading the room's encryption state")?
            .is_encrypted(),
        "{op} refuses unencrypted room {}",
        room.room_id()
    );
    Ok(())
}

/// The server name to advertise in `m.space.child`/`m.space.parent` `via`
/// lists — this daemon's own homeserver, the one guaranteed to be in the room.
fn own_server_name(client: &Client) -> Result<OwnedServerName> {
    Ok(client
        .user_id()
        .context("client has no user id (not logged in?)")?
        .server_name()
        .to_owned())
}

/// Link `child` under `space` by writing both halves of the reciprocal
/// `m.space` relationship (spec §m.space.child / §m.space.parent): the
/// `m.space.child` in the space keyed by the child's id, and the
/// `m.space.parent` in the child keyed by the space's id. State events are
/// keyed by (type, state_key), so re-writing is inherently idempotent — no
/// duplicate rows, just an overwrite with identical content.
async fn link_room_to_space(client: &Client, space: &Room, child: &Room) -> Result<()> {
    let via = vec![own_server_name(client)?];
    space
        .send_state_event_for_key(child.room_id(), SpaceChildEventContent::new(via.clone()))
        .await
        .context("writing m.space.child in the space")?;
    let mut parent = SpaceParentEventContent::new(via);
    parent.canonical = true; // the only parent we set, so it's canonical
    child
        .send_state_event_for_key(space.room_id(), parent)
        .await
        .context("writing m.space.parent in the child room")?;
    Ok(())
}

/// `create_room`'s reply when the room was created and set up but linking it
/// under its parent Space failed (#303): `created` is the reply a clean create
/// would have sent, so the caller still gets `room_id` and `parent_space` (the
/// Space the request resolved to, not yet a confirmed parent).
///
/// It stays `ok: false`, because the caller asked for a linked room and does
/// not have one; `partial` tells it apart from a create that made nothing.
/// `link_error` names the half that failed. The remedy is `add_to_space` with
/// the two ids, which repairs a half-written link (`space_child_fully_linked`)
/// and addresses the room by id, so it needs no sync to have named it first.
fn unlinked_room_reply(mut created: Value, link_error: &anyhow::Error) -> Value {
    let link_error = format!("{link_error:#}");
    let error = format!(
        "room {room} was created, but linking it under Space {space} failed: {link_error}. \
         Do not retry create_room, which would make a second room: \
         retry add_to_space with space={space} and room={room}",
        room = created["room_id"].as_str().unwrap_or_default(),
        space = created["parent_space"].as_str().unwrap_or_default(),
    );
    created["ok"] = json!(false);
    created["partial"] = json!(true);
    created["error"] = json!(error);
    created["link_error"] = json!(link_error);
    created
}

/// Whether `space` and `child` already advertise *both* halves of the
/// reciprocal `m.space` link — the child-side `m.space.child` in the space and
/// the parent-side `m.space.parent` in the child, each with a non-empty `via`.
/// This is the idempotency guard for `add_to_space`: only a *full* link short-
/// circuits the write. A half-link (one side written, the other missing because
/// a crash landed between the two `send_state_event_for_key` calls) reports
/// `false`, so the caller re-runs the overwrite-idempotent link and repairs the
/// missing half rather than skipping it.
async fn space_child_fully_linked(space: &Room, child: &Room) -> Result<bool> {
    let child_side = space
        .get_state_event_static_for_key::<SpaceChildEventContent, _>(child.room_id())
        .await?;
    let has_child_side = matches!(
        child_side.map(|raw| raw.deserialize()),
        Some(Ok(SyncOrStrippedState::Sync(SyncStateEvent::Original(e)))) if !e.content.via.is_empty()
    );
    if !has_child_side {
        return Ok(false);
    }
    let parent_side = child
        .get_state_event_static_for_key::<SpaceParentEventContent, _>(space.room_id())
        .await?;
    Ok(matches!(
        parent_side.map(|raw| raw.deserialize()),
        Some(Ok(SyncOrStrippedState::Sync(SyncStateEvent::Original(e)))) if !e.content.via.is_empty()
    ))
}

/// The room id of `room`'s confirmed parent Space, if any: the first
/// `ParentSpace::Reciprocal` from `room.parent_spaces()`. Only a reciprocal
/// relationship (parent and child both advertise each other) is a *confirmed*
/// parent — `WithPowerlevel`/`Illegitimate`/`Unverifiable` are not presented.
async fn reciprocal_parent_space(room: &Room) -> Option<String> {
    let stream = room.parent_spaces().await.ok()?;
    futures_util::pin_mut!(stream);
    while let Some(parent) = stream.next().await {
        if let Ok(ParentSpace::Reciprocal(space)) = parent {
            return Some(space.room_id().to_string());
        }
    }
    None
}

/// Integration tests for the unix-socket RPC protocol.
///
/// These drive the real `handle_conn` connection loop over a genuine
/// `tokio::net::UnixStream` pair, exactly as `serve()` does per accepted
/// connection — no code path is duplicated for testing. The one piece that
/// would otherwise require a live homeserver, `matrix_sdk::Client`, is built
/// against an unroutable loopback URL: `Client::builder().build()` performs
/// no network I/O by itself (no login, no sync), so this is a genuine
/// no-network mock client, not a live/gated test. The trade-off is that ops
/// requiring a joined room (`send`'s room resolution, `read`) can't complete
/// end-to-end here — those are exercised at the unit level instead
/// (`build_send_envelope` below, and `envelope::from_event_json`'s tests).
#[cfg(test)]
mod tests {
    /// Room the thread-state tests observe in; `OTHER_ROOM` is a second one.
    const TEST_ROOM: &str = "!room:x";
    const OTHER_ROOM: &str = "!other:x";
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use serde_json::json;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::{UnixListener, UnixStream},
    };

    use super::*;
    use crate::test_support::{model_runs, offline_client};

    #[tokio::test]
    async fn installer_report_names_bound_socket_byte_for_byte() {
        // A long TMPDIR can exceed the Unix socket address limit.
        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "rpc");
        let path = dir.join("agent\nrpc.sock\n");
        let report = dir.join("report");
        assert!(bind_listener(&dir.join("missing/agent.sock"), Some(&report)).is_err());
        assert!(!report.exists());

        let _listener = bind_listener(&path, Some(&report)).unwrap();
        let bytes = std::fs::read(&report).unwrap();
        assert_eq!(
            bytes.strip_suffix(&[0]),
            Some(path.as_os_str().as_encoded_bytes())
        );
        UnixStream::connect(&path).await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Spawn `handle_conn` on one end of a socket pair, returning the other
    /// end (split into a writer and a buffered line reader) for the test to
    /// drive, plus the `Registry` so tests can exercise `dispatch` directly.
    async fn spawn_conn(
        personas: Vec<String>,
    ) -> (
        tokio::net::unix::OwnedWriteHalf,
        BufReader<tokio::net::unix::OwnedReadHalf>,
        Arc<Registry>,
    ) {
        let (server, client_side) = UnixStream::pair().expect("socketpair");
        let mailbox = Mailbox::open_in_memory().expect("in-memory mailbox for tests");
        let registry = Registry::new(personas, mailbox);
        let client = offline_client().await;
        let conn_registry = registry.clone();
        tokio::spawn(async move {
            let _ = handle_conn(server, client, conn_registry).await;
        });
        let (read_half, write_half) = client_side.into_split();
        (write_half, BufReader::new(read_half), registry)
    }

    async fn send(write: &mut tokio::net::unix::OwnedWriteHalf, req: Value) {
        let mut line = req.to_string();
        line.push('\n');
        write
            .write_all(line.as_bytes())
            .await
            .expect("write request line");
    }

    async fn recv(read: &mut BufReader<tokio::net::unix::OwnedReadHalf>) -> Value {
        let mut line = String::new();
        read.read_line(&mut line).await.expect("read response line");
        serde_json::from_str(line.trim()).expect("response is valid json")
    }

    #[tokio::test]
    async fn shutdown_closes_established_connections_before_backup() {
        let dir = crate::test_support::tempdir_in(std::path::Path::new("/tmp"), "sh-rpc");
        let path = dir.join("sock");
        let registry = Registry::new(
            vec!["writer_agent".into()],
            Mailbox::open_in_memory().unwrap(),
        );
        let (hs, mut sends) = FakeHomeserver::with_held_text_sends().await;
        let client = hs.logged_in_client().await;
        let start_rpc = |stop| tokio::spawn(serve(client, registry.clone(), path.clone(), stop));
        let (connected, peer) = tokio::sync::oneshot::channel();
        let sync = async {
            let stream = loop {
                match UnixStream::connect(&path).await {
                    Ok(stream) => break stream,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {
                        tokio::task::yield_now().await
                    }
                    Err(err) => panic!("connect: {err}"),
                }
            };
            let (read, mut write) = stream.into_split();
            let mut read = BufReader::new(read);
            send(
                &mut write,
                json!({"op": "hello", "persona": "writer_agent"}),
            )
            .await;
            assert_eq!(recv(&mut read).await["ok"], true);
            send(&mut write, task_send(FAKE_ROOM, "in flight")).await;
            let held = next_held(&mut sends).await;
            let peer = read
                .into_inner()
                .reunite(write)
                .unwrap()
                .into_std()
                .unwrap();
            assert!(connected.send((peer, held)).is_ok());
            anyhow::bail!("sync stopped")
        };
        let flush = async {
            use std::io::Read;
            let (mut peer, _unanswered_send) = peer.await.unwrap();
            assert!(
                registry.lock_conns().is_empty(),
                "cancelled handler still registered"
            );
            assert!(
                registry.root_claims.claim(FAKE_ROOM, NEW_TASK).is_ok(),
                "send still holds the task's root claim"
            );
            assert_eq!(
                peer.read(&mut [0]).expect("client must already be closed"),
                0
            );
            assert!(!path.try_exists().unwrap());
            Ok(())
        };
        let err = timeout(
            Duration::from_secs(5),
            crate::run_until_shutdown(sync, start_rpc, flush),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(err.to_string(), "sync stopped");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn shutdown_preserves_replacement_socket() {
        let dir = crate::test_support::tempdir_in(std::path::Path::new("/tmp"), "sh-rebind");
        let path = dir.join("sock");
        let registry = Registry::new(vec![], Mailbox::open_in_memory().unwrap());
        let client = offline_client().await;
        let start_rpc = |stop| tokio::spawn(serve(client, registry, path.clone(), stop));
        let (replaced, replacement) = tokio::sync::oneshot::channel();
        let sync = async {
            while !path.try_exists().unwrap() {
                tokio::task::yield_now().await;
            }
            std::fs::remove_file(&path).unwrap();
            replaced.send(UnixListener::bind(&path).unwrap()).unwrap();
            anyhow::bail!("sync stopped")
        };
        let flush = async {
            let listener = replacement.await.unwrap();
            let (_client, _peer) =
                tokio::try_join!(UnixStream::connect(&path), listener.accept()).unwrap();
            Ok(())
        };
        let err = timeout(
            Duration::from_secs(5),
            crate::run_until_shutdown(sync, start_rpc, flush),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(err.to_string(), "sync stopped");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn failed_bind_preserves_existing_file_through_backup() {
        let dir = crate::test_support::tempdir_in(std::path::Path::new("/tmp"), "sh-bind");
        let path = dir.join("sock");
        std::fs::write(&path, "existing file").unwrap();
        let registry = Registry::new(vec![], Mailbox::open_in_memory().unwrap());
        let client = offline_client().await;
        let start_rpc = |stop| tokio::spawn(serve(client, registry, path.clone(), stop));
        let flush = async {
            assert_eq!(std::fs::read_to_string(&path).unwrap(), "existing file");
            Ok(())
        };
        let err = timeout(
            Duration::from_secs(5),
            crate::run_until_shutdown(std::future::pending(), start_rpc, flush),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(format!("{err:#}").contains("binding"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn accept_error_classification() {
        for code in [
            libc::EMFILE,
            libc::ENFILE,
            libc::ENOBUFS,
            libc::ENOMEM,
            libc::EINTR,
            libc::EAGAIN,
            libc::ECONNABORTED,
            libc::ECONNRESET,
            libc::ETIMEDOUT,
        ] {
            let err = io::Error::from_raw_os_error(code);
            assert!(temporary_accept_error(&err), "{err}");
        }
        for code in [libc::EBADF, libc::EINVAL, libc::ENOTSOCK, libc::EACCES] {
            let err = io::Error::from_raw_os_error(code);
            assert!(!temporary_accept_error(&err), "{err}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn accept_retries_with_a_delay_then_serves_a_client() {
        let registry = Registry::new(
            vec!["writer_agent".into()],
            Mailbox::open_in_memory().unwrap(),
        );
        let (server, peer) = UnixStream::pair().unwrap();
        let (read, mut write) = peer.into_split();
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;

        let mut attempts = [
            Err(io::Error::from_raw_os_error(libc::EMFILE)),
            Err(io::Error::from_raw_os_error(libc::ENFILE)),
            Ok(server),
        ]
        .into_iter();
        let mut times = Vec::new();
        let (_stop, connections) = watch::channel(());
        let serve = serve_connections(offline_client().await, registry, connections, async || {
            times.push(tokio::time::Instant::now());
            match attempts.next() {
                Some(result) => result,
                None => std::future::pending().await,
            }
        });
        let mut read = BufReader::new(read);
        tokio::select! {
            result = serve => panic!("server stopped: {result:?}"),
            reply = recv(&mut read) => assert_eq!(reply["ok"], true),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("no reply"),
        }
        assert!(times[1] - times[0] >= ACCEPT_RETRY_DELAY);
        assert!(times[2] - times[1] >= ACCEPT_RETRY_DELAY);
    }

    #[tokio::test]
    async fn accept_stops_on_a_permanent_error() {
        let registry = Registry::new(vec![], Mailbox::open_in_memory().unwrap());
        let mut calls = 0;
        let (_stop, connections) = watch::channel(());
        let err = serve_connections(offline_client().await, registry, connections, async || {
            calls += 1;
            assert_eq!(calls, 1, "retried a broken listener");
            Err(io::Error::from_raw_os_error(libc::EBADF))
        })
        .await
        .unwrap_err();
        assert_eq!(
            err.downcast_ref::<io::Error>().unwrap().raw_os_error(),
            Some(libc::EBADF)
        );
    }

    #[tokio::test]
    async fn hello_accepts_allowlisted_persona() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], true);
    }

    #[tokio::test]
    async fn hello_rejects_persona_not_in_allowlist() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "research_agent"}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert!(reply["error"]
            .as_str()
            .unwrap()
            .contains("not in allowlist"));
        assert!(registry.lock_conns().is_empty());
    }

    #[tokio::test]
    async fn hello_rejects_syntactically_invalid_persona_even_if_configured() {
        // A misconfigured allowlist entry (uppercase/hyphenated) must never
        // let a connection through: `valid_persona` is enforced independently
        // of whatever the operator put in `personas`.
        let (mut write, mut read, _registry) = spawn_conn(vec!["Bad-Name".to_owned()]).await;
        send(&mut write, json!({"op": "hello", "persona": "Bad-Name"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
    }

    #[tokio::test]
    async fn hello_requires_persona_field() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(&mut write, json!({"op": "hello"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert!(reply["error"]
            .as_str()
            .unwrap()
            .contains("requires persona"));
    }

    /// `status`, asked before any `hello` so that a healthcheck can read it,
    /// and an accepted `hello` advertise the same capabilities: the envelope
    /// type vocabulary (#95), the running binary's version (#101), every op
    /// this build answers (#220) and the file size limit (#388). Each is
    /// compared whole, so one reply cannot lose an entry the other keeps.
    #[tokio::test]
    async fn status_and_hello_advertise_the_same_capabilities() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        let status = call(&mut write, &mut read, json!({"op": "status"})).await;
        let handshake = json!({"op": "hello", "persona": "writer_agent"});
        let hello = call(&mut write, &mut read, handshake).await;

        assert_eq!(DAEMON_VERSION, env!("CARGO_PKG_VERSION"));
        for (op, reply) in [("status", &status), ("hello", &hello)] {
            assert_eq!(reply["ok"], true, "{op}: {reply}");
            assert_eq!(
                reply["known_types"],
                json!(envelope::KNOWN_TYPES),
                "{op}: {reply}"
            );
            assert_eq!(reply["version"], json!(DAEMON_VERSION), "{op}: {reply}");
            // The whole list in its order, not a sample of it.
            assert_eq!(reply["ops"], json!(OPS), "{op}: {reply}");
            assert_eq!(
                reply["max_file_bytes"],
                json!(file::MAX_FILE_BYTES),
                "{op}: {reply}"
            );

            let types = reply["known_types"].as_array().unwrap();
            assert!(types.contains(&json!("digest")), "{op}: {types:?}");
            let ops = reply["ops"].as_array().unwrap();
            for name in ["send", "react", "redact", "reactions"] {
                assert!(ops.contains(&json!(name)), "{op} lacks {name}: {ops:?}");
            }
        }

        // Beyond `ok` and the echoed `id`, the capabilities are all that the
        // two replies share. Identity stays with the handshake and health
        // stays with `status`.
        let mut shared: Vec<&str> = status
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .filter(|key| !["ok", "id"].contains(key) && hello.get(key).is_some())
            .collect();
        shared.sort_unstable();
        assert_eq!(shared, ["known_types", "max_file_bytes", "ops", "version"]);
        for key in ["user_id", "device_id"] {
            assert!(hello.get(key).is_some(), "hello lacks {key}: {hello}");
        }
        for key in ["connected", "rooms"] {
            assert!(status.get(key).is_some(), "status lacks {key}: {status}");
        }
    }

    // ---- `status` op (#85) — liveness/staleness observability -------------

    #[tokio::test]
    async fn status_is_queryable_before_hello() {
        // Deliberate design choice: unlike every other op, `status` needs no
        // authenticated persona — a wedged daemon reachable enough to accept
        // a connection but never getting to persona auth is exactly the case
        // liveness checking needs to survive.
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(&mut write, json!({"op": "status"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], true);
        assert!(registry.lock_conns().is_empty());
    }

    #[tokio::test]
    async fn status_before_hello_keeps_existing_fields_and_has_empty_rooms() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(&mut write, json!({"op": "status"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], true);
        for k in [
            "connected",
            "last_event_received_secs_ago",
            "last_sync_completed_secs_ago",
            "retry_attempt",
            "retry_backoff_secs",
            "known_types",
            "version",
            "ops",
        ] {
            assert!(reply.get(k).is_some(), "missing existing key {k}");
        }
        assert_eq!(reply["rooms"], json!([]));
    }

    #[tokio::test]
    async fn status_reports_each_joined_room_with_its_cached_member_count() {
        // The fake sync summarises `FAKE_OTHER_ROOM` as three joined members
        // and sends no summary for `FAKE_ROOM`, whose count stays zero.
        let hs = FakeHomeserver::serving(&[FAKE_ROOM, FAKE_OTHER_ROOM], None, None, None).await;
        let client = hs.logged_in_client().await;
        // The SDK's own startup requests are over, so any request from here
        // on would be one `status` made.
        client
            .encryption()
            .wait_for_e2ee_initialization_tasks()
            .await;
        let requests_before = hs.requests.lock().unwrap().len();
        let registry = Registry::new(
            vec!["writer_agent".to_owned()],
            Mailbox::open_in_memory().expect("in-memory mailbox for tests"),
        );
        let (server, client_side) = UnixStream::pair().expect("socketpair");
        tokio::spawn(async move {
            let _ = handle_conn(server, client, registry).await;
        });
        let (read_half, mut write) = client_side.into_split();
        let mut read = BufReader::new(read_half);

        // Asked before `hello`, as the health check does.
        send(&mut write, json!({"op": "status"})).await;
        let before_hello = recv(&mut read).await;
        assert_eq!(before_hello["ok"], true, "{before_hello}");
        let mut rooms = before_hello["rooms"]
            .as_array()
            .expect("rooms array")
            .clone();
        rooms.sort_by_key(|room| room["room_id"].as_str().map(str::to_owned));
        assert_eq!(
            rooms,
            [
                json!({"room_id": FAKE_OTHER_ROOM, "joined_member_count": 3}),
                json!({"room_id": FAKE_ROOM, "joined_member_count": 0}),
            ]
        );

        // The handshake changes nothing about it.
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        assert_eq!(recv(&mut read).await["ok"], true);
        send(&mut write, json!({"op": "status"})).await;
        assert_eq!(recv(&mut read).await["rooms"], before_hello["rooms"]);

        assert_eq!(hs.requests.lock().unwrap().len(), requests_before);
    }

    #[tokio::test]
    async fn status_reports_null_fields_before_anything_has_happened() {
        // Edge case from the issue's test plan: a daemon that has never
        // completed a sync (or seen an event) reports absent fields, not a
        // bogus zero timestamp.
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(&mut write, json!({"op": "status"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["connected"], true);
        assert!(reply["last_event_received_secs_ago"].is_null());
        assert!(reply["last_sync_completed_secs_ago"].is_null());
        assert!(reply["retry_attempt"].is_null());
        assert!(reply["retry_backoff_secs"].is_null());
    }

    #[tokio::test]
    async fn status_reflects_recorded_event_and_sync_timestamps() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        registry.record_event_received();
        registry.record_sync_completed();

        send(&mut write, json!({"op": "status"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["connected"], true);
        assert_eq!(reply["last_event_received_secs_ago"], 0);
        assert_eq!(reply["last_sync_completed_secs_ago"], 0);
    }

    #[tokio::test]
    async fn status_surfaces_an_in_progress_retry_attempt() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        registry.record_retry_attempt(3, 8);

        send(&mut write, json!({"op": "status"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(
            reply["connected"], false,
            "an in-progress retry means not currently connected"
        );
        assert_eq!(reply["retry_attempt"], 3);
        assert_eq!(reply["retry_backoff_secs"], 8);
    }

    #[tokio::test]
    async fn status_a_completed_sync_clears_a_stale_retry_state() {
        // A sync succeeding after a retry must clear the retry snapshot —
        // otherwise `status` would keep reporting a stale in-backoff state
        // after the connection actually recovered.
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        registry.record_retry_attempt(2, 4);
        registry.record_sync_completed();

        send(&mut write, json!({"op": "status"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["connected"], true);
        assert!(reply["retry_attempt"].is_null());
        assert!(reply["retry_backoff_secs"].is_null());
    }

    #[tokio::test]
    async fn ops_before_hello_are_rejected() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(&mut write, json!({"op": "list_rooms"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["error"], "hello first");
    }

    #[tokio::test]
    async fn bad_json_line_gets_an_error_reply_and_the_connection_survives() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        write
            .write_all(b"not json\n")
            .await
            .expect("write raw line");
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert!(reply["error"].as_str().unwrap().contains("bad json"));

        // The connection is still alive: a well-formed hello afterward
        // succeeds.
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], true);
    }

    #[tokio::test]
    async fn unknown_op_after_hello_returns_an_error() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;
        send(&mut write, json!({"op": "not_a_real_op"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert!(reply["error"].as_str().unwrap().contains("unknown op"));
    }

    // ---- `invite` op request-parsing (issue #39) --------------------------
    //
    // `resolve_room` needs a live homeserver's joined rooms, which the
    // offline test client never has (see `test_support::offline_client`) —
    // so these exercise the parts of the op that fail *before* room
    // resolution (missing/malformed `user`) plus the room-resolution failure
    // itself (unknown room), matching the issue's test plan.

    #[tokio::test]
    async fn invite_requires_user_field() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        send(&mut write, json!({"op": "invite", "room": "!x:y"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert!(reply["error"].as_str().unwrap().contains("requires `user`"));
    }

    #[tokio::test]
    async fn invite_rejects_malformed_user_id() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        send(
            &mut write,
            json!({"op": "invite", "room": "!x:y", "user": "not-a-user-id"}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert!(reply["error"].as_str().unwrap().contains("invalid user id"));
    }

    #[tokio::test]
    async fn invite_reports_unknown_room() {
        // A well-formed `user` clears the parsing check above, so this
        // exercises `resolve_room`'s failure path: the offline test client
        // has no joined rooms at all.
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        send(
            &mut write,
            json!({"op": "invite", "room": "!nope:x", "user": "@new-bot:example.org"}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert!(reply["error"]
            .as_str()
            .unwrap()
            .contains("no joined room matching"));
    }

    // ---- `leave` op request-parsing (issue #201) --------------------------
    //
    // Same constraint as `invite` above: `resolve_room` needs a live
    // homeserver's joined rooms, so these cover the paths that resolve (and
    // fail) *before* any leave request would go out. The leave/forget decision
    // logic itself is unit-tested in `leave.rs`.

    #[tokio::test]
    async fn leave_reports_unknown_room() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        send(&mut write, json!({"op": "leave", "room": "!nope:x"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert!(reply["error"]
            .as_str()
            .unwrap()
            .contains("no joined room matching"));
    }

    #[tokio::test]
    async fn leave_without_a_room_field_is_rejected_rather_than_guessing() {
        // `leave` is destructive, so the `room`-optional shorthand the other
        // ops accept ("the sole joined room") must never resolve to a guess.
        // The op rejects a missing `room` *before* consulting the joined-room
        // list at all, so this holds however many rooms the daemon is in —
        // including the one-room case the shorthand would otherwise match.
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        send(&mut write, json!({"op": "leave"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        // The leave-specific message, not `resolve_room`'s "`room`
        // required: N rooms joined" — the distinction is the point. This test
        // runs with no joined rooms, where the shorthand would have errored
        // anyway, so asserting the generic text would pass even if the
        // explicit check were removed.
        assert!(
            reply["error"]
                .as_str()
                .unwrap()
                .contains("`room` required for `leave`"),
            "{reply}"
        );
    }

    // --- #250: `members` --------------------------------------------------

    #[test]
    fn members_rows_keeps_join_and_invite_sorted_and_drops_the_rest() {
        // #484: a state outside the spec is dropped like the named ones,
        // now that `membership` is the state's own serialization.
        let custom = MembershipState::from("org.example.custom");
        let rows = members_rows([
            ("@zed:x", &MembershipState::Join, Some("Zed")),
            ("@gone:x", &MembershipState::Leave, None),
            ("@banned:x", &MembershipState::Ban, None),
            ("@knock:x", &MembershipState::Knock, None),
            ("@custom:x", &custom, Some("Custom")),
            ("@amy:x", &MembershipState::Invite, None),
        ]);
        assert_eq!(
            rows,
            vec![
                json!({"user_id": "@amy:x", "membership": "invite", "display_name": null}),
                json!({"user_id": "@zed:x", "membership": "join", "display_name": "Zed"}),
            ]
        );
    }

    #[tokio::test]
    async fn members_reports_unknown_room() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        send(&mut write, json!({"op": "members", "room": "!nope:x"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert!(
            reply["error"]
                .as_str()
                .unwrap()
                .contains("no joined room matching"),
            "{reply}"
        );
    }

    #[tokio::test]
    async fn members_requires_hello_first() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(&mut write, json!({"op": "members", "room": "!x:y"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["error"], "hello first");
    }

    #[tokio::test]
    async fn leave_requires_hello_first() {
        // The gate the issue means by "gated like `invite`": the single
        // persona check in `handle_conn`, not a per-op allowlist.
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(&mut write, json!({"op": "leave", "room": "!x:y"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["error"], "hello first");
    }

    #[tokio::test]
    async fn reply_echoes_the_request_id() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent", "id": 42}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["id"], 42);
    }

    #[tokio::test]
    async fn dispatch_skips_only_the_authoring_persona_on_own_events() {
        // §7 refined: own-host events still dispatch to local agents; only
        // the authoring persona is skipped, so same-host agent-to-agent
        // traffic still flows.
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        registry.dispatch(|| json!({"event":"from-self"}), true, "writer_agent");
        let nothing = tokio::time::timeout(Duration::from_millis(200), recv(&mut read)).await;
        assert!(
            nothing.is_err(),
            "the authoring persona must not hear its own event"
        );

        registry.dispatch(|| json!({"event":"from-other"}), true, "research_agent");
        let pushed = tokio::time::timeout(Duration::from_millis(200), recv(&mut read))
            .await
            .expect("a different author's own-event should still be delivered");
        assert_eq!(pushed["event"], "from-other");
        assert!(pushed.get("id").is_none(), "pushed events carry no `id`");
    }

    #[tokio::test]
    async fn repeated_hello_keeps_one_push_per_socket_until_eof() {
        within_ten_seconds(async {
            let client = offline_client().await;
            let registry = Registry::new(
                vec!["writer_agent".into()],
                Mailbox::open_in_memory().unwrap(),
            );
            let mut first = AgentConn::open(&client, &registry, "writer_agent").await;
            let mut second = AgentConn::open(&client, &registry, "writer_agent").await;
            first
                .send(json!({"op": "hello", "persona": "writer_agent", "id": 7}))
                .await;
            let reply = first.reply().await;
            assert_eq!(reply["ok"], true);
            assert_eq!(reply["id"], 7);

            // A second distinct event exposes duplicate pushes without a sleep.
            registry.dispatch(|| json!({"event":"one"}), false, "writer_agent");
            registry.dispatch(|| json!({"event":"two"}), false, "writer_agent");
            for conn in [&mut first, &mut second] {
                assert_eq!(conn.reply().await, json!({"event":"one"}));
                assert_eq!(conn.reply().await, json!({"event":"two"}));
            }
            first.write.shutdown().await.unwrap();
            first.handler.await.unwrap().unwrap();
            assert_eq!(registry.lock_conns().len(), 1);
            registry.dispatch(|| json!({"event":"three"}), false, "writer_agent");
            assert_eq!(second.reply().await, json!({"event":"three"}));
            second.write.shutdown().await.unwrap();
            second.handler.await.unwrap().unwrap();
            assert!(registry.lock_conns().is_empty());
        })
        .await;
    }

    #[tokio::test]
    async fn only_an_accepted_hello_changes_push_filter_and_mailbox() {
        within_ten_seconds(async {
            let registry = Registry::new(
                vec!["writer_agent".into(), "research_agent".into()],
                Mailbox::open_in_memory().unwrap(),
            );
            let mut agent =
                AgentConn::open(&offline_client().await, &registry, "writer_agent").await;
            agent
                .send(json!({"op": "hello", "persona": "research_agent"}))
                .await;
            assert_eq!(agent.reply().await["ok"], true);
            agent
                .send(json!({"op": "hello", "persona": "unknown"}))
                .await;
            assert_eq!(agent.reply().await["ok"], false);

            deliver(&registry, "research_agent", "$research").await;
            agent.send(json!({"op": "check", "peek": true})).await;
            assert_eq!(event_ids(&agent.reply().await), ["$research"]);
            registry.dispatch(|| json!({"event":"self"}), true, "research_agent");
            registry.dispatch(|| json!({"event":"other"}), true, "writer_agent");
            assert_eq!(agent.reply().await, json!({"event":"other"}));
            assert_eq!(registry.lock_conns().len(), 1);
        })
        .await;
    }

    // --- #440: one rendered push line, shared by the sockets that get it ---

    /// A socket's push registration without the socket: the test keeps the
    /// receiving end, so it holds the very lines `dispatch` queued.
    struct PushListener<'a> {
        registry: &'a Registry,
        tx: mpsc::UnboundedSender<Arc<str>>,
        queued: mpsc::UnboundedReceiver<Arc<str>>,
        registration: Option<PushRegistration<'a>>,
    }

    impl<'a> PushListener<'a> {
        fn hello(registry: &'a Registry, persona: &str) -> Self {
            let (tx, queued) = mpsc::unbounded_channel();
            let mut listener = PushListener {
                registry,
                tx,
                queued,
                registration: None,
            };
            listener.hello_again(persona);
            listener
        }

        /// Another accepted `hello` on the same socket.
        fn hello_again(&mut self, persona: &str) {
            self.registry
                .register_push(
                    &json!({"persona": persona}),
                    &self.tx,
                    &mut self.registration,
                )
                .expect("an allowlisted persona");
        }

        /// What EOF does to the socket's registration.
        fn disconnect(&mut self) {
            self.registration = None;
        }

        /// The next line queued for this socket, if there is one.
        fn next(&mut self) -> Option<Arc<str>> {
            self.queued.try_recv().ok()
        }
    }

    fn push_registry() -> Arc<Registry> {
        Registry::new(
            vec!["writer_agent".into(), "research_agent".into()],
            Mailbox::open_in_memory().unwrap(),
        )
    }

    /// `event` as [`Registry::dispatch`] takes it, counting each rendering.
    fn counted(rendered: &std::cell::Cell<usize>, event: Value) -> impl FnOnce() -> Value + '_ {
        move || {
            rendered.set(rendered.get() + 1);
            event
        }
    }

    #[test]
    fn dispatch_renders_no_push_when_no_socket_is_eligible() {
        let registry = push_registry();
        let rendered = std::cell::Cell::new(0);
        let event = || counted(&rendered, json!({"event": "message"}));

        // No socket at all, as when a restart delivers its downtime mail.
        registry.dispatch(event(), false, "research_agent");
        registry.dispatch(event(), true, "research_agent");
        // Only the author's own sockets, however many of them.
        let mut author = PushListener::hello(&registry, "research_agent");
        let mut same_persona = PushListener::hello(&registry, "research_agent");
        registry.dispatch(event(), true, "research_agent");
        assert_eq!(rendered.get(), 0);
        assert_eq!(author.next(), None);
        assert_eq!(same_persona.next(), None);

        // The same sockets do hear another host's agent of that name.
        registry.dispatch(event(), false, "research_agent");
        assert_eq!(rendered.get(), 1);
        assert!(author.next().is_some());
        assert!(same_persona.next().is_some());
    }

    #[test]
    fn dispatch_renders_once_and_queues_every_eligible_socket_the_same_line() {
        let registry = push_registry();
        let mut writer = PushListener::hello(&registry, "writer_agent");
        let mut same_persona = PushListener::hello(&registry, "writer_agent");
        let mut author = PushListener::hello(&registry, "research_agent");
        let rendered = std::cell::Cell::new(0);
        // Newlines inside the event are escaped: only the framing one is raw.
        let event = json!({"event": "message", "envelope": {"body": "two\nlines\n"}});

        registry.dispatch(counted(&rendered, event.clone()), true, "research_agent");

        assert_eq!(rendered.get(), 1);
        let first = writer.next().expect("an eligible socket");
        let second = same_persona.next().expect("an eligible socket");
        assert!(
            Arc::ptr_eq(&first, &second),
            "each socket was queued its own copy of the line"
        );
        assert_eq!(&*first, format!("{event}\n"));
        assert_eq!(first.matches('\n').count(), 1);
        assert_eq!(writer.next(), None);
        assert_eq!(same_persona.next(), None);
        assert_eq!(author.next(), None);
    }

    #[test]
    fn dispatch_filters_the_sockets_registered_once_the_push_is_rendered() {
        let registry = push_registry();
        let mut disconnects = PushListener::hello(&registry, "writer_agent");
        let mut becomes_author = PushListener::hello(&registry, "writer_agent");
        let mut was_author = PushListener::hello(&registry, "research_agent");
        let mut connects = None;

        registry.dispatch(
            || {
                // Every step below takes the registration lock.
                assert!(
                    registry.conns.try_lock().is_ok(),
                    "the push is rendered under the registration lock"
                );
                disconnects.disconnect();
                becomes_author.hello_again("research_agent");
                was_author.hello_again("writer_agent");
                connects = Some(PushListener::hello(&registry, "writer_agent"));
                json!({"event": "message"})
            },
            true,
            "research_agent",
        );

        assert_eq!(disconnects.next(), None);
        assert_eq!(becomes_author.next(), None);
        let switched = was_author.next().expect("no longer the author's socket");
        let connected = connects
            .expect("the push was rendered")
            .next()
            .expect("a socket that said hello during rendering");
        assert!(Arc::ptr_eq(&switched, &connected));
    }

    #[tokio::test]
    async fn pushes_reach_the_socket_one_line_each_and_replies_keep_their_framing() {
        use tokio::io::AsyncReadExt as _;

        within_ten_seconds(async {
            let registry = push_registry();
            let mut agent =
                AgentConn::open(&offline_client().await, &registry, "writer_agent").await;
            registry.dispatch(|| json!({"event": "one"}), false, "research_agent");
            registry.dispatch(|| json!({"event": "two"}), false, "research_agent");
            let pushes = "{\"event\":\"one\"}\n{\"event\":\"two\"}\n";
            let mut written = vec![0; pushes.len()];
            agent.read.read_exact(&mut written).await.unwrap();
            assert_eq!(String::from_utf8(written).unwrap(), pushes);

            // What follows the pushes is the next reply, not a blank line.
            agent
                .send(json!({"op": "hello", "persona": "writer_agent", "id": 7}))
                .await;
            let mut reply = String::new();
            agent.read.read_line(&mut reply).await.unwrap();
            assert_eq!(reply.matches('\n').count(), 1, "{reply:?}");
            let reply: Value = serde_json::from_str(reply.trim_end_matches('\n')).unwrap();
            assert_eq!(reply["id"], 7);
            assert_eq!(reply["ok"], true);

            // #505: a line that is not JSON is answered without an id, and
            // the requests after it with their own. A newline inside an id
            // stays escaped, so each reply is one line with none between.
            let malformed = "{\"op\":";
            let parse_error = serde_json::from_str::<Value>(malformed).unwrap_err();
            let line = format!("{malformed}\n");
            agent.write.write_all(line.as_bytes()).await.unwrap();
            agent.send(json!({"op": "list_rooms", "id": "a\nb"})).await;
            agent.send(json!({"op": "list_rooms", "id": 8})).await;
            for expected in [
                format!(r#"{{"error":"bad json: {parse_error}","ok":false}}"#),
                r#"{"id":"a\nb","ok":true,"rooms":[]}"#.to_owned(),
                r#"{"id":8,"ok":true,"rooms":[]}"#.to_owned(),
            ] {
                let mut reply = String::new();
                agent.read.read_line(&mut reply).await.unwrap();
                assert_eq!(reply, format!("{expected}\n"));
            }
        })
        .await;
    }

    #[tokio::test]
    async fn failed_reply_after_client_disconnect_unregisters_socket() {
        within_ten_seconds(async {
            let (hs, mut sends) = FakeHomeserver::with_held_text_sends().await;
            let client = hs.logged_in_client().await;
            let registry = Registry::new(
                vec!["writer_agent".into()],
                Mailbox::open_in_memory().unwrap(),
            );
            let mut agent = AgentConn::open(&client, &registry, "writer_agent").await;
            agent.send(task_send(FAKE_ROOM, "in flight")).await;
            let held = next_held(&mut sends).await;
            // Disconnect before the reply, even if another test has forked
            // a child that briefly holds a copy of the descriptor.
            let peer = agent.read.into_inner().reunite(agent.write).unwrap();
            peer.into_std()
                .unwrap()
                .shutdown(std::net::Shutdown::Both)
                .unwrap();
            held.accept("$accepted");
            let err = agent.handler.await.unwrap().unwrap_err();
            assert!(err.is::<io::Error>(), "{err:#}");
            assert!(registry.lock_conns().is_empty());
        })
        .await;
    }

    // ---- build_send_envelope — `from` stamping (§6) -----------------------

    #[test]
    fn build_send_envelope_stamps_from_the_authenticated_persona() {
        let mut req = json!({"to": "research_agent", "body": "hi"});
        let env = build_send_envelope("writer_agent", &mut req).unwrap().env;
        assert_eq!(env.from, "writer_agent");
        assert_eq!(env.to, "research_agent");
        assert_eq!(env.kind, "chat");
        assert_eq!(env.body, "hi");
    }

    #[test]
    fn build_send_envelope_ignores_a_spoofed_from_field() {
        // The request is never even read for `from` — an agent claiming to
        // be someone else has no effect at all.
        let mut req = json!({"to": "research_agent", "body": "hi", "from": "admin"});
        let env = build_send_envelope("writer_agent", &mut req).unwrap().env;
        assert_eq!(env.from, "writer_agent");
    }

    #[test]
    fn build_send_envelope_requires_to_and_body() {
        assert!(build_send_envelope("writer_agent", &mut json!({"body": "hi"})).is_err());
        assert!(build_send_envelope("writer_agent", &mut json!({"to": "research_agent"})).is_err());
    }

    /// #95 (was `..._rejects_unknown_type`): an unrecognized `type` on an
    /// agent's own send is a version skew, not a fatal request error — it
    /// degrades to `chat` and the send proceeds, matching the ingest path.
    #[test]
    fn build_send_envelope_degrades_unknown_type_to_chat() {
        let mut req = json!({"to": "research_agent", "body": "hi", "type": "smoke_signal"});
        let env = build_send_envelope("writer_agent", &mut req).unwrap().env;
        assert_eq!(env.kind, "chat");
        assert_eq!(env.body, "hi");
        assert_eq!(env.to, "research_agent");
    }

    // ---- the degrade is visible to the caller (#95 review) ----------------

    /// A degraded send reports what the caller *asked* for. Without this the
    /// daemon's only signal is its own stderr, which the RPC caller on the far
    /// side of the socket never sees.
    #[test]
    fn build_send_envelope_reports_the_degraded_from_type() {
        let mut req = json!({"to": "research_agent", "body": "hi", "type": "smoke_signal"});
        let built = build_send_envelope("writer_agent", &mut req).unwrap();
        assert_eq!(built.env.kind, "chat");
        assert_eq!(built.degraded_from.as_deref(), Some("smoke_signal"));
    }

    /// An honored send carries no degrade signal — the field must not fire on
    /// the ordinary path, explicit type or defaulted.
    #[test]
    fn build_send_envelope_reports_no_degrade_for_a_known_type() {
        for mut req in [
            json!({"to": "research_agent", "body": "hi", "type": "digest"}),
            json!({"to": "research_agent", "body": "hi", "type": "chat"}),
            json!({"to": "research_agent", "body": "hi"}),
        ] {
            let built = build_send_envelope("writer_agent", &mut req).unwrap();
            assert_eq!(built.degraded_from, None, "req {req} must not degrade");
        }
    }

    /// The `send` reply always names the type that actually went on the wire,
    /// and adds `degraded_from` only when it differs from what was requested —
    /// so a caller can detect a silent degrade with one key lookup.
    #[test]
    fn send_reply_surfaces_a_degrade_to_the_caller() {
        let honored = send_reply("$evt", "!room:h", "digest", None);
        assert_eq!(honored["ok"], json!(true));
        assert_eq!(honored["event_id"], json!("$evt"));
        assert_eq!(honored["room_id"], json!("!room:h"));
        assert_eq!(honored["type"], json!("digest"));
        assert!(
            honored.get("degraded_from").is_none(),
            "an honored send must not claim a degrade"
        );

        let degraded = send_reply("$evt", "!room:h", "chat", Some("smoke_signal"));
        assert_eq!(degraded["type"], json!("chat"));
        assert_eq!(degraded["degraded_from"], json!("smoke_signal"));
        // Still a success: degrade-don't-drop, the message did go out (D19).
        assert_eq!(degraded["ok"], json!(true));
        assert_eq!(degraded["event_id"], json!("$evt"));
    }

    /// #95: `digest` is a known type now, so it is sent as itself rather than
    /// being either rejected or degraded.
    #[test]
    fn build_send_envelope_accepts_digest() {
        let mut req = json!({"to": "*", "body": "3 PRs merged, 1 blocked.", "type": "digest"});
        let env = build_send_envelope("writer_agent", &mut req).unwrap().env;
        assert_eq!(env.kind, "digest");
        assert_eq!(env.from, "writer_agent");
    }

    /// The one send-side rejection that survives the #95 degrade: `meta` is
    /// still refused for anything but `completion`, and the error names the
    /// type the caller actually asked for rather than the degraded one.
    #[test]
    fn build_send_envelope_rejects_meta_on_an_unknown_type() {
        let mut req = json!({
            "to": "*",
            "body": "hi",
            "type": "smoke_signal",
            "meta": {"schema": "smoke-v1"},
        });
        let err = build_send_envelope("writer_agent", &mut req).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("only valid for type"), "was {msg:?}");
        assert!(msg.contains("smoke_signal"), "was {msg:?}");
    }

    #[test]
    fn build_send_envelope_defaults_type_to_chat() {
        let env = build_send_envelope(
            "writer_agent",
            &mut json!({"to": "research_agent", "body": "hi"}),
        )
        .unwrap()
        .env;
        assert_eq!(env.kind, "chat");
    }

    #[test]
    fn build_send_envelope_rejects_malformed_task_id() {
        let mut req = json!({"to": "research_agent", "body": "hi", "task_id": "not-valid!"});
        assert!(build_send_envelope("writer_agent", &mut req).is_err());
    }

    #[test]
    fn build_send_envelope_carries_the_wake_hint_through() {
        // Advisory only (D16) — the daemon never acts on it, it's just
        // preserved for optional external wakers to read later via `check`.
        let mut req = json!({"to": "research_agent", "body": "hi", "wake": true});
        let env = build_send_envelope("writer_agent", &mut req).unwrap().env;
        assert_eq!(env.wake, Some(true));
    }

    #[test]
    fn build_send_envelope_defaults_wake_to_none_when_absent() {
        let env = build_send_envelope(
            "writer_agent",
            &mut json!({"to": "research_agent", "body": "hi"}),
        )
        .unwrap()
        .env;
        assert_eq!(env.wake, None);
    }

    #[test]
    fn build_send_envelope_accepts_well_formed_task_id() {
        let mut req = json!({"to": "research_agent", "body": "hi", "task_id": "source_check_1"});
        let env = build_send_envelope("writer_agent", &mut req).unwrap().env;
        assert_eq!(env.task_id.as_deref(), Some("source_check_1"));
    }

    // ---- build_send_envelope — completion meta wiring (#30) ----------------

    #[test]
    fn build_send_envelope_carries_valid_completion_meta_intact() {
        let mut req = json!({
            "to": "*",
            "body": "shipped it",
            "type": "completion",
            "meta": crate::test_support::completion_meta(),
        });
        let env = build_send_envelope("writer_agent", &mut req).unwrap().env;
        assert_eq!(env.kind, "completion");
        assert_eq!(env.meta.as_ref().unwrap()["schema"], "completion-v1");
        assert_eq!(env.meta.as_ref().unwrap()["repo"], "rjwalters/safehouse");
    }

    #[test]
    fn build_send_envelope_rejects_completion_without_meta() {
        let mut req = json!({"to": "*", "body": "shipped it", "type": "completion"});
        let err = build_send_envelope("writer_agent", &mut req).unwrap_err();
        assert!(err.to_string().contains("requires a `meta`"));
    }

    #[test]
    fn build_send_envelope_rejects_completion_with_invalid_meta() {
        let mut meta = crate::test_support::completion_meta();
        meta["schema"] = json!("wrong-schema");
        let mut req = json!({"to": "*", "body": "shipped it", "type": "completion", "meta": meta});
        let err = build_send_envelope("writer_agent", &mut req).unwrap_err();
        assert!(err.to_string().contains("invalid completion-v1 meta"));
    }

    /// #479: a send validates `meta` without taking a copy of it first. The
    /// envelope still carries every field the agent supplied, and a `meta`
    /// serde refuses still fails the send with the reason spelled out.
    ///
    /// #572: nor is `meta` or `body` copied afterwards. The envelope holds the
    /// buffers the request was parsed into, which is checked by address: a
    /// copy made while the request is alive can never share one.
    #[test]
    fn build_send_envelope_validates_meta_and_sends_it_whole() {
        let mut meta = crate::test_support::completion_meta();
        meta["visibility"] = json!("public");
        meta["x_trace"] = json!({"parent": {"id": 7}, "tags": ["a", "b"]});
        let mut req = json!({"to": "*", "body": "shipped it", "type": "completion", "meta": meta});
        let body_buffer = req["body"].as_str().unwrap().as_ptr();
        let tag_buffer = req["meta"]["x_trace"]["tags"][1].as_str().unwrap().as_ptr();
        let env = build_send_envelope("writer_agent", &mut req).unwrap().env;
        assert_eq!(env.kind, "completion");
        assert_eq!(env.meta.as_ref(), Some(&meta));
        assert_eq!(env.body, "shipped it");
        assert_eq!(env.body.as_ptr(), body_buffer, "`body` was copied");
        let tag = env.meta.as_ref().unwrap()["x_trace"]["tags"][1]
            .as_str()
            .unwrap();
        assert_eq!(tag.as_ptr(), tag_buffer, "`meta` was cloned");

        meta["result"] = json!("maybe");
        let mut req = json!({"to": "*", "body": "shipped it", "type": "completion", "meta": meta});
        let err = build_send_envelope("writer_agent", &mut req).unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid completion-v1 meta: not a valid completion-v1 object: \
             unknown variant `maybe`, expected `success` or `failure`"
        );
    }

    /// #572, #646: the build moves the explicit thread root alongside the
    /// envelope and leaves the room selector for `handle_op`.
    #[test]
    fn build_send_envelope_preserves_routing_without_copying_strings() {
        let mut req = json!({
            "op": "send",
            "room": "fleet-lounge",
            "thread_root": "$humanroot",
            "to": "research_agent",
            "body": "hi",
            "task_id": "source_check_1",
        });
        let to_buffer = req["to"].as_str().unwrap().as_ptr();
        let task_buffer = req["task_id"].as_str().unwrap().as_ptr();
        let root_buffer = req["thread_root"].as_str().unwrap().as_ptr();
        let outbound = build_send_envelope("writer_agent", &mut req).unwrap();
        let env = &outbound.env;
        assert_eq!(env.to, "research_agent");
        assert_eq!(env.to.as_ptr(), to_buffer, "`to` was copied");
        assert_eq!(env.task_id.as_deref(), Some("source_check_1"));
        assert_eq!(
            env.task_id.as_ref().unwrap().as_ptr(),
            task_buffer,
            "`task_id` was copied"
        );

        assert_eq!(req["op"], "send");
        assert_eq!(req["room"], "fleet-lounge");
        assert_eq!(outbound.thread_root.as_deref(), Some("$humanroot"));
        assert_eq!(outbound.thread_root.as_ref().unwrap().as_ptr(), root_buffer);
        let threads = ThreadState::default();
        let (root, relates) = resolve_send_thread(&threads, TEST_ROOM, &outbound);
        assert_eq!(root.as_deref(), Some("$humanroot"));
        assert_eq!(relates.unwrap()["event_id"], "$humanroot");
    }

    #[test]
    fn build_send_envelope_rejects_meta_on_non_completion_type() {
        let mut req = json!({
            "to": "research_agent",
            "body": "hi",
            "type": "chat",
            "meta": crate::test_support::completion_meta(),
        });
        let err = build_send_envelope("writer_agent", &mut req).unwrap_err();
        assert!(err.to_string().contains("only valid for type"));
    }

    #[test]
    fn build_send_envelope_non_completion_without_meta_is_unaffected() {
        // Regression: the common chat/task path never sets meta and never errors.
        let env = build_send_envelope(
            "writer_agent",
            &mut json!({"to": "research_agent", "body": "hi"}),
        )
        .unwrap()
        .env;
        assert!(env.meta.is_none());
    }

    // ---- room resolution: id/name/alias matching + ambiguity (AC #3) ------
    //
    // `resolve_room` filters the client's own joined `Room`s, and a
    // `matrix_sdk::Room` can't be constructed offline — so each test syncs a
    // client against a loopback `FakeHomeserver` holding the rooms it needs.
    // That also covers how the SDK reads each address form out of room state
    // (`m.room.name`, `m.room.canonical_alias`), not just the match rule.

    /// A joined room to seed: `(id, name, canonical alias, alt aliases)`.
    type SeedRoom<'a> = (&'a str, Option<&'a str>, Option<&'a str>, &'a [&'a str]);

    /// A client that has joined exactly `rooms`.
    async fn client_joined_to(rooms: &[SeedRoom<'_>]) -> Client {
        let mut state = FakeSpaceState::default();
        for &(id, name, canonical, alt) in rooms {
            state.put(id, "m.room.member", FAKE_BOT, json!({"membership": "join"}));
            if let Some(name) = name {
                state.put(id, "m.room.name", "", json!({"name": name}));
            }
            if canonical.is_some() || !alt.is_empty() {
                let mut aliases = json!({"alt_aliases": alt});
                if let Some(canonical) = canonical {
                    aliases["alias"] = json!(canonical);
                }
                state.put(id, "m.room.canonical_alias", "", aliases);
            }
        }
        FakeHomeserver::with_space(state)
            .await
            .logged_in_client()
            .await
    }

    /// The id `spec` resolves to, or the error text it fails with.
    fn resolved(client: &Client, spec: Option<&str>) -> Result<String, String> {
        resolve_room(client, spec)
            .map(|room| room.room_id().to_string())
            .map_err(|e| e.to_string())
    }

    #[tokio::test]
    async fn resolve_room_ambiguous_name_errors_instead_of_first_match() {
        // The latent bug this fixes: two joined rooms sharing a display name
        // must error, not silently route to whichever one happens to be first.
        let client = client_joined_to(&[
            ("!a:x", Some("fleet"), None, &[]),
            ("!b:x", Some("fleet"), None, &[]),
        ])
        .await;
        assert_eq!(
            resolved(&client, Some("fleet")),
            Err("ambiguous room spec \"fleet\": 2 joined rooms match".to_owned())
        );
    }

    #[tokio::test]
    async fn resolve_room_by_canonical_alias() {
        let client = client_joined_to(&[
            ("!a:x", Some("General"), Some("#fleet-vibesql:x"), &[]),
            ("!b:x", Some("Other"), Some("#other:x"), &[]),
        ])
        .await;
        assert_eq!(
            resolved(&client, Some("#fleet-vibesql:x")),
            Ok("!a:x".to_owned())
        );
    }

    #[tokio::test]
    async fn resolve_room_by_alt_alias() {
        let client = client_joined_to(&[
            ("!a:x", Some("General"), Some("#canon:x"), &["#alt-fleet:x"]),
            ("!b:x", Some("Other"), None, &[]),
        ])
        .await;
        assert_eq!(
            resolved(&client, Some("#alt-fleet:x")),
            Ok("!a:x".to_owned())
        );
    }

    #[tokio::test]
    async fn resolve_room_by_id_and_name_unchanged() {
        // Regression: the existing id/name paths still resolve as before.
        let client = client_joined_to(&[
            ("!a:x", Some("writer"), None, &[]),
            ("!b:x", Some("research"), None, &[]),
        ])
        .await;
        assert_eq!(resolved(&client, Some("!b:x")), Ok("!b:x".to_owned()));
        assert_eq!(resolved(&client, Some("research")), Ok("!b:x".to_owned()));
    }

    #[tokio::test]
    async fn resolve_room_unknown_spec_errors() {
        let client = client_joined_to(&[("!a:x", Some("writer"), None, &[])]).await;
        assert_eq!(
            resolved(&client, Some("nope")),
            Err("no joined room matching \"nope\"".to_owned())
        );
    }

    #[tokio::test]
    async fn resolve_room_none_spec_defaults_only_when_single_room() {
        let one = client_joined_to(&[("!a:x", Some("writer"), None, &[])]).await;
        assert_eq!(resolved(&one, None), Ok("!a:x".to_owned()));

        let two = client_joined_to(&[
            ("!a:x", Some("writer"), None, &[]),
            ("!b:x", Some("research"), None, &[]),
        ])
        .await;
        assert_eq!(
            resolved(&two, None),
            Err("`room` required: 2 rooms joined".to_owned())
        );

        let none = client_joined_to(&[]).await;
        assert_eq!(
            resolved(&none, None),
            Err("`room` required: 0 rooms joined".to_owned())
        );
    }

    #[tokio::test]
    async fn resolve_room_counts_a_room_matching_by_name_and_alias_once() {
        // One room reachable through three of its own fields is still one
        // room: unambiguous, even with a second room joined.
        let client = client_joined_to(&[
            ("!a:x", Some("#fleet:x"), Some("#fleet:x"), &["#fleet:x"]),
            ("!b:x", Some("Other"), None, &[]),
        ])
        .await;
        assert_eq!(resolved(&client, Some("#fleet:x")), Ok("!a:x".to_owned()));
    }

    #[tokio::test]
    async fn resolve_room_id_matching_another_rooms_name_is_ambiguous() {
        // A room id gets no shortcut past the other rooms: a second room
        // named after it makes the spec ambiguous, so a `send` or `leave`
        // addressed that way fails instead of picking one.
        let client = client_joined_to(&[
            ("!a:x", Some("writer"), None, &[]),
            ("!b:x", Some("!a:x"), None, &[]),
        ])
        .await;
        assert_eq!(
            resolved(&client, Some("!a:x")),
            Err("ambiguous room spec \"!a:x\": 2 joined rooms match".to_owned())
        );
    }

    // ---- unsupported-version surfacing dedup (§7.2, §9) --------------------

    #[tokio::test]
    async fn unsupported_surface_dedups_per_sender_and_version() {
        let registry = Registry::new(vec![], Mailbox::open_in_memory().unwrap());
        // First sighting of a (sender, version) pair surfaces.
        assert!(registry.mark_unsupported_surfaced("@evil:remote", 2).await);
        // Repeats from the same sender at the same version are suppressed —
        // a flood of bad-version events surfaces once, not once per event.
        assert!(!registry.mark_unsupported_surfaced("@evil:remote", 2).await);
        assert!(!registry.mark_unsupported_surfaced("@evil:remote", 2).await);
        // A different version from the same sender is meaningfully new.
        assert!(registry.mark_unsupported_surfaced("@evil:remote", 3).await);
        // A different sender at a seen version is also new.
        assert!(registry.mark_unsupported_surfaced("@other:remote", 2).await);
    }

    // ---- ThreadState — §2 task threading / §5.2 thread-reply routing -------

    fn thread_env(to: &str, task_id: Option<&str>) -> Envelope {
        Envelope {
            task_id: task_id.map(str::to_owned),
            ..crate::test_support::envelope("writer_agent", to, "task", "go")
        }
    }

    // ---- mailbox routing (D16/D17 §7 addressing) --------------------------

    fn env_to(from: &str, to: &str) -> Envelope {
        crate::test_support::envelope(from, to, "chat", "hi")
    }

    #[test]
    fn thread_state_records_root_the_first_time_a_task_id_is_seen() {
        let mut threads = ThreadState::default();
        assert!(threads.root_for_task(TEST_ROOM, "source_check").is_none());

        threads.observe(
            TEST_ROOM,
            "$root",
            "$root",
            &thread_env("research_agent", Some("source_check")),
        );
        assert_eq!(
            threads.root_for_task(TEST_ROOM, "source_check").as_deref(),
            Some("$root")
        );
    }

    #[tokio::test]
    async fn mailbox_deliver_routes_direct_address_to_only_that_persona() {
        let registry = Registry::new(
            vec!["writer_agent".to_owned(), "research_agent".to_owned()],
            Mailbox::open_in_memory().unwrap(),
        );
        registry
            .mailbox_deliver(
                false,
                "!room:x",
                "$1",
                "@robb:x",
                &env_to("@robb:x", "research_agent"),
            )
            .await
            .unwrap();
        assert_eq!(
            registry
                .mailbox
                .check("research_agent", true, None)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(registry
            .mailbox
            .check("writer_agent", true, None)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn mailbox_deliver_broadcast_reaches_every_local_persona() {
        let registry = Registry::new(
            vec!["writer_agent".to_owned(), "research_agent".to_owned()],
            Mailbox::open_in_memory().unwrap(),
        );
        registry
            .mailbox_deliver(false, "!room:x", "$1", "@robb:x", &env_to("@robb:x", "*"))
            .await
            .unwrap();
        assert_eq!(
            registry
                .mailbox
                .check("writer_agent", true, None)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            registry
                .mailbox
                .check("research_agent", true, None)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    /// A `task_id` is per room: the same id seen in two rooms gets two roots,
    /// each first-seen-wins within its own room, and a lookup in a third room
    /// finds neither.
    ///
    /// #726: the task index is also independent of the per-room recipient
    /// cache (#581): enough later tasks to forget a root's recipient leave
    /// its task root in place, in both rooms.
    #[test]
    fn thread_state_same_task_id_in_two_rooms_has_two_roots() {
        let mut threads = ThreadState::default();
        let env = thread_env("research_agent", Some("source_check"));
        threads.observe(TEST_ROOM, "$rootA", "$rootA", &env);
        assert!(
            threads.root_for_task(OTHER_ROOM, "source_check").is_none(),
            "a root in one room must not resolve for another"
        );
        threads.observe(OTHER_ROOM, "$rootB", "$rootB", &env);
        // A later event in room A does not displace room A's first root.
        threads.observe(TEST_ROOM, "$later", "$later", &env);
        assert_eq!(
            threads.root_for_task(TEST_ROOM, "source_check").as_deref(),
            Some("$rootA")
        );
        assert_eq!(
            threads.root_for_task(OTHER_ROOM, "source_check").as_deref(),
            Some("$rootB")
        );
        assert!(threads.root_for_task("!third:x", "source_check").is_none());

        // Enough further tasks in room A to forget `$rootA`'s recipient. Only
        // room A's cache is affected, and the task index not at all.
        for i in 0..RECIPIENTS_PER_ROOM {
            let filler = thread_env("research_agent", Some(&format!("filler_{i}")));
            let root = format!("$filler{i}");
            threads.observe(TEST_ROOM, &root, &root, &filler);
        }
        assert!(threads.recipient_of(TEST_ROOM, "$rootA").is_none());
        assert_eq!(
            threads.recipient_of(OTHER_ROOM, "$rootB").as_deref(),
            Some("research_agent")
        );
        assert_eq!(
            threads.root_for_task(TEST_ROOM, "filler_0").as_deref(),
            Some("$filler0")
        );
        assert!(threads.root_for_task(OTHER_ROOM, "filler_0").is_none());

        // Seen again under a different root: first-seen still wins in both rooms.
        threads.observe(TEST_ROOM, "$again", "$again", &env);
        threads.observe(OTHER_ROOM, "$againB", "$againB", &env);
        assert_eq!(
            threads.root_for_task(TEST_ROOM, "source_check").as_deref(),
            Some("$rootA")
        );
        assert_eq!(
            threads.root_for_task(OTHER_ROOM, "source_check").as_deref(),
            Some("$rootB")
        );
    }

    /// The send path: a `task_id` known only in room A must not thread a send
    /// to room B (that root doesn't exist there — the message would render
    /// orphaned); the send becomes room B's root instead.
    #[test]
    fn send_task_id_threads_only_under_a_root_in_the_same_room() {
        let mut threads = ThreadState::default();
        let mut req =
            json!({"to": "research_agent", "body": "hi", "task_id": "t", "thread_root": ""});
        let outbound = build_send_envelope("writer_agent", &mut req).unwrap();
        assert!(outbound.thread_root.is_none());
        threads.observe(TEST_ROOM, "$rootA", "$rootA", &outbound.env);

        let (root, relates) = resolve_send_thread(&threads, TEST_ROOM, &outbound);
        assert_eq!(root.as_deref(), Some("$rootA"));
        assert_eq!(relates.unwrap()["event_id"], "$rootA");

        let (root, relates) = resolve_send_thread(&threads, OTHER_ROOM, &outbound);
        assert!(root.is_none() && relates.is_none(), "no cross-room thread");
    }

    #[test]
    fn thread_state_never_overwrites_an_established_root() {
        // Every subsequent event for the same task_id must thread under the
        // *original* root, even if it arrives with a different root (which
        // shouldn't happen in practice, but the map must not drift).
        let mut threads = ThreadState::default();
        threads.observe(
            TEST_ROOM,
            "$root",
            "$root",
            &thread_env("research_agent", Some("source_check")),
        );
        threads.observe(
            TEST_ROOM,
            "$root",
            "$reply1",
            &thread_env("writer_agent", Some("source_check")),
        );
        assert_eq!(
            threads.root_for_task(TEST_ROOM, "source_check").as_deref(),
            Some("$root")
        );
    }

    #[test]
    fn thread_state_tracks_latest_event_in_thread() {
        let mut threads = ThreadState::default();
        threads.observe(
            TEST_ROOM,
            "$root",
            "$root",
            &thread_env("research_agent", Some("t")),
        );
        assert_eq!(threads.latest_in_thread("$root"), "$root");

        threads.observe(
            TEST_ROOM,
            "$root",
            "$reply1",
            &thread_env("writer_agent", Some("t")),
        );
        assert_eq!(threads.latest_in_thread("$root"), "$reply1");
    }

    /// #436: a standalone event is its own thread root and its own fallback,
    /// so observing it records no reply. A thread holds one entry however
    /// many replies it has, and seeing its root again is not one of them.
    #[test]
    fn thread_state_records_replies_only_and_one_per_thread() {
        let mut threads = ThreadState::default();
        for n in 0..300 {
            let (id, task) = (format!("${n}"), format!("task_{n}"));
            // Broadcasts, addressed messages and new tasks alike.
            let env = match n % 3 {
                0 => thread_env("*", None),
                1 => thread_env("research_agent", None),
                _ => thread_env("research_agent", Some(&task)),
            };
            threads.observe(TEST_ROOM, &id, &id, &env);
            assert_eq!(threads.latest_in_thread(&id), id);
        }
        assert_eq!(threads.threads_with_replies(), 0);
        // Everything else an observation records is still there.
        assert_eq!(threads.recipient_of(TEST_ROOM, "$0").as_deref(), Some("*"));
        assert_eq!(
            threads.target_for_thread("$1").as_deref(),
            Some("research_agent")
        );
        assert_eq!(
            threads.root_for_task(TEST_ROOM, "task_2").as_deref(),
            Some("$2")
        );

        let env = thread_env("writer_agent", Some("task_2"));
        for reply in ["$reply1", "$reply2", "$reply3"] {
            threads.observe(TEST_ROOM, "$2", reply, &env);
            assert_eq!(threads.latest_in_thread("$2"), reply);
            assert_eq!(threads.threads_with_replies(), 1);
        }
        // The root comes round again (a send's sync echo, a replay).
        threads.observe(TEST_ROOM, "$2", "$2", &env);
        assert_eq!(threads.latest_in_thread("$2"), "$reply3");
        assert_eq!(threads.threads_with_replies(), 1);
    }

    #[test]
    fn thread_state_tracks_last_addressed_persona_for_thread_replies() {
        // §5.2: whoever was last addressed within a thread is who an
        // un-tokened human reply should route to.
        let mut threads = ThreadState::default();
        threads.observe(
            TEST_ROOM,
            "$root",
            "$root",
            &thread_env("research_agent", Some("t")),
        );
        assert_eq!(
            threads.target_for_thread("$root").as_deref(),
            Some("research_agent")
        );

        threads.observe(
            TEST_ROOM,
            "$root",
            "$reply1",
            &thread_env("writer_agent", Some("t")),
        );
        assert_eq!(
            threads.target_for_thread("$root").as_deref(),
            Some("writer_agent")
        );
    }

    #[test]
    fn thread_state_ignores_broadcast_and_matrix_user_targets() {
        // "*" and a Matrix user id are not persona-shaped — never useful as
        // a §5.2 routing target.
        let mut threads = ThreadState::default();
        threads.observe(TEST_ROOM, "$root", "$root", &thread_env("*", None));
        assert!(threads.target_for_thread("$root").is_none());

        threads.observe(
            TEST_ROOM,
            "$root",
            "$root",
            &thread_env("@robb:safehouse.local", None),
        );
        assert!(threads.target_for_thread("$root").is_none());
    }

    // ---- #308: where each event went, for routing a later edit of it -------

    #[test]
    fn thread_state_keeps_where_an_event_went_after_its_thread_moves_on() {
        let mut threads = ThreadState::default();
        let research = thread_env("research_agent", None);
        threads.observe(TEST_ROOM, "$root", "$root", &research);
        threads.observe(TEST_ROOM, "$root", "$early", &research);
        threads.observe(
            TEST_ROOM,
            "$root",
            "$later",
            &thread_env("writer_agent", None),
        );
        // The thread now answers to writer_agent...
        assert_eq!(
            threads.route_for(TEST_ROOM, "$root", None).as_deref(),
            Some("writer_agent")
        );
        // ...and an edit of the earlier reply still goes where that reply went.
        assert_eq!(
            threads.recipient_of(TEST_ROOM, "$early").as_deref(),
            Some("research_agent")
        );
        assert_eq!(
            threads
                .route_for(TEST_ROOM, "$edit", Some("$early"))
                .as_deref(),
            Some("research_agent")
        );
        // An edit of an event with nothing on record resolves no route. It
        // never borrows a thread's current agent.
        assert!(threads
            .route_for(TEST_ROOM, "$root", Some("$unseen"))
            .is_none());
    }

    #[test]
    fn thread_state_recipients_are_per_room_and_first_observation_wins() {
        let mut threads = ThreadState::default();
        threads.observe(TEST_ROOM, "$b", "$b", &thread_env("*", None));
        // A broadcast is a destination too: its correction is a broadcast.
        assert_eq!(threads.recipient_of(TEST_ROOM, "$b").as_deref(), Some("*"));
        assert!(threads.recipient_of(OTHER_ROOM, "$b").is_none());
        // Seen again (a send's sync round trip, a replayed event): what it
        // resolved to the first time stands.
        threads.observe(TEST_ROOM, "$b", "$b", &thread_env("writer_agent", None));
        assert_eq!(threads.recipient_of(TEST_ROOM, "$b").as_deref(), Some("*"));
    }

    #[test]
    fn thread_state_bounds_the_recipients_it_keeps_per_room() {
        let mut threads = ThreadState::default();
        let env = thread_env("research_agent", None);
        threads.observe(OTHER_ROOM, "$quiet", "$quiet", &env);
        for n in 0..=RECIPIENTS_PER_ROOM {
            let id = format!("${n}");
            // Twice, as a send and its sync round trip are: a repeat must
            // not take a second slot.
            threads.observe(TEST_ROOM, &id, &id, &env);
            threads.observe(TEST_ROOM, &id, &id, &env);
        }
        // One event past the bound: exactly the oldest is forgotten.
        assert!(threads.recipient_of(TEST_ROOM, "$0").is_none());
        assert!(threads.recipient_of(TEST_ROOM, "$1").is_some());
        let newest = format!("${RECIPIENTS_PER_ROOM}");
        assert!(threads.recipient_of(TEST_ROOM, &newest).is_some());
        // A busy room never costs a quiet one its entries.
        assert!(threads.recipient_of(OTHER_ROOM, "$quiet").is_some());
    }

    #[test]
    fn thread_state_forgets_recipients_in_the_order_they_were_first_seen() {
        let mut threads = ThreadState::default();
        let research = thread_env("research_agent", None);
        // The oldest event in the busy room is a broadcast, and a quiet room
        // holds an event of the same id.
        threads.observe(TEST_ROOM, "$0", "$0", &thread_env("*", None));
        threads.observe(OTHER_ROOM, "$0", "$0", &research);
        for n in 1..RECIPIENTS_PER_ROOM {
            let id = format!("${n}");
            threads.observe(TEST_ROOM, &id, &id, &research);
        }

        // At the bound, with nothing forgotten yet: the oldest is replayed
        // resolving to someone else, and the next-oldest is looked up. The
        // replay changes nothing, and neither one is any newer for it.
        threads.observe(TEST_ROOM, "$0", "$0", &thread_env("writer_agent", None));
        assert_eq!(threads.recipient_of(TEST_ROOM, "$0").as_deref(), Some("*"));
        assert_eq!(
            threads.recipient_of(TEST_ROOM, "$1").as_deref(),
            Some("research_agent")
        );

        // So the next two events forget those two, oldest first.
        threads.observe(TEST_ROOM, "$new-a", "$new-a", &research);
        assert!(threads.recipient_of(TEST_ROOM, "$0").is_none());
        assert!(threads.recipient_of(TEST_ROOM, "$1").is_some());
        threads.observe(TEST_ROOM, "$new-b", "$new-b", &research);
        assert!(threads.recipient_of(TEST_ROOM, "$1").is_none());
        assert!(threads.recipient_of(TEST_ROOM, "$2").is_some());
        assert!(threads.recipient_of(TEST_ROOM, "$new-a").is_some());
        assert!(threads.recipient_of(TEST_ROOM, "$new-b").is_some());

        // The quiet room's event of the same id was never the busy room's to
        // forget.
        assert_eq!(
            threads.recipient_of(OTHER_ROOM, "$0").as_deref(),
            Some("research_agent")
        );
    }

    #[tokio::test]
    async fn mailbox_deliver_broadcast_skips_only_the_authoring_persona_on_own_events() {
        let registry = Registry::new(
            vec!["writer_agent".to_owned(), "research_agent".to_owned()],
            Mailbox::open_in_memory().unwrap(),
        );
        registry
            .mailbox_deliver(
                true,
                "!room:x",
                "$1",
                "@safehoused:x",
                &env_to("writer_agent", "*"),
            )
            .await
            .unwrap();
        assert!(registry
            .mailbox
            .check("writer_agent", true, None)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            registry
                .mailbox
                .check("research_agent", true, None)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn mailbox_deliver_ignores_a_persona_not_hosted_locally() {
        let registry = Registry::new(
            vec!["writer_agent".to_owned()],
            Mailbox::open_in_memory().unwrap(),
        );
        registry
            .mailbox_deliver(
                false,
                "!room:x",
                "$1",
                "@safehoused-hostb:x",
                &env_to("remote_agent", "not_a_local_persona"),
            )
            .await
            .unwrap();
        assert!(registry
            .mailbox
            .check("writer_agent", true, None)
            .await
            .unwrap()
            .is_empty());
    }

    #[test]
    fn send_thread_root_threads_independent_of_task_id() {
        let threads = ThreadState::default();
        let mut req = json!({"to": "*", "body": "hi", "thread_root": "$humanroot"});
        let outbound = build_send_envelope("writer_agent", &mut req).unwrap();
        assert!(outbound.env.task_id.is_none());
        let (root, relates) = resolve_send_thread(&threads, TEST_ROOM, &outbound);
        assert_eq!(root.as_deref(), Some("$humanroot"));
        let relates = relates.unwrap();
        assert_eq!(relates["rel_type"], "m.thread");
        assert_eq!(relates["event_id"], "$humanroot");
        // No thread_root and no task_id: no relation.
        let mut req = json!({"to": "*", "body": "hi"});
        let outbound = build_send_envelope("writer_agent", &mut req).unwrap();
        let (root, relates) = resolve_send_thread(&threads, TEST_ROOM, &outbound);
        assert!(root.is_none() && relates.is_none());
    }

    /// The single `read` row for one raw event, or `None` if it is skipped.
    /// Through `read_page`, as `read` itself goes, which does the skipping.
    async fn read_row(registry: &Registry, ev: &Value, own: &str) -> Option<Value> {
        let (events, _) = read_page([ev.clone()]);
        read_messages(TEST_ROOM, events, own, registry)
            .await
            .unwrap()
            .into_iter()
            .next()
    }

    #[tokio::test]
    async fn read_row_thread_root_only_for_thread_relations() {
        let (_w, _r, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        let own = "@bot:x";
        let row = |ev: Value| {
            let registry = &registry;
            async move { read_row(registry, &ev, own).await.unwrap() }
        };
        let ev = |id: &str, content: Value| {
            json!({"type": "m.room.message", "event_id": id, "sender": "@h:x",
                   "origin_server_ts": 5, "content": content})
        };
        let thread = |root: Value, fallback: bool| {
            json!({"rel_type": "m.thread", "event_id": root, "is_falling_back": fallback,
                   "m.in_reply_to": {"event_id": "$prev"}})
        };

        // Threaded human message (fallback reply pointer included).
        let r = row(ev(
            "$h1",
            json!({"msgtype": "m.text", "body": "yes",
                   "m.relates_to": thread(json!("$root"), true)}),
        ))
        .await;
        assert_eq!(r["thread_root"], "$root");
        assert_eq!(r["event_id"], "$h1");
        assert_eq!(r["sender"], "@h:x");
        assert_eq!(r["own"], false);
        assert_eq!(r["ts"], 5);
        assert_eq!(r["envelope"]["body"], "yes");

        // Threaded native envelope.
        let r = row(ev(
            "$n1",
            json!({"msgtype": "m.text", "body": "x",
                   "m.relates_to": thread(json!("$root2"), false),
                   envelope::ENVELOPE_KEY: {"v": 1, "from": "writer_agent", "to": "*",
                                            "type": "chat", "body": "hello"}}),
        ))
        .await;
        assert_eq!(r["thread_root"], "$root2");
        assert_eq!(r["envelope"]["body"], "hello");

        // Threaded attachment and unsupported envelope version keep the key.
        let r = row(ev(
            "$a1",
            json!({"msgtype": "m.file", "body": "f.txt",
                   "m.relates_to": thread(json!("$root"), false)}),
        ))
        .await;
        assert_eq!(r["thread_root"], "$root");
        assert_eq!(r["attachment"]["name"], "f.txt");
        let r = row(ev(
            "$u1",
            json!({"msgtype": "m.text", "body": "x",
                   "m.relates_to": thread(json!("$root"), false),
                   envelope::ENVELOPE_KEY: {"v": 99}}),
        ))
        .await;
        assert_eq!(r["thread_root"], "$root");
        assert_eq!(r["unsupported_version"], 99);

        // Negatives: key absent entirely.
        let plain = json!({"msgtype": "m.text", "body": "hi"});
        let reply = json!({"msgtype": "m.text", "body": "hi",
            "m.relates_to": {"m.in_reply_to": {"event_id": "$p"}}});
        let other_rel = json!({"msgtype": "m.text", "body": "hi",
            "m.relates_to": {"rel_type": "m.annotation", "event_id": "$p"}});
        let no_id = json!({"msgtype": "m.text", "body": "hi",
            "m.relates_to": {"rel_type": "m.thread"}});
        let bad_id = json!({"msgtype": "m.text", "body": "hi",
            "m.relates_to": thread(json!(42), false)});
        for (i, c) in [plain, reply, other_rel, no_id, bad_id]
            .into_iter()
            .enumerate()
        {
            let r = row(ev(&format!("$neg{i}"), c)).await;
            assert!(r.get("thread_root").is_none(), "case {i}: {r}");
        }
    }

    /// #323: a history `read` row carries §3's logical `in_reply_to` and a
    /// nested extension inside `envelope`, while the version gate and the
    /// §9 type degrade keep their meaning.
    #[tokio::test]
    async fn read_row_preserves_envelope_extensions() {
        let (_w, _r, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        let row = |id: &'static str, env: Value, relates: Option<Value>| {
            let registry = &registry;
            async move {
                let mut content =
                    json!({"msgtype": "m.text", "body": "x", envelope::ENVELOPE_KEY: env});
                if let Some(relates) = relates {
                    content["m.relates_to"] = relates;
                }
                let ev = json!({"type": "m.room.message", "event_id": id,
                                "sender": "@safehoused-hostb:x", "origin_server_ts": 5,
                                "content": content});
                read_row(registry, &ev, "@bot:x").await.unwrap()
            }
        };
        let x_trace = json!({"parent": {"id": 7}, "tags": ["a", "b"]});

        // A plain Matrix reply, not a thread: the native pointer is not a
        // `thread_root`, and the logical target is the envelope's own.
        let r = row(
            "$h",
            json!({"v": 1, "from": "writer_agent", "to": "research_agent", "type": "handoff",
                   "task_id": "source_check", "in_reply_to": "request_7",
                   "body": "confirm sources", "x_trace": x_trace}),
            Some(json!({"m.in_reply_to": {"event_id": "$native"}})),
        )
        .await;
        assert!(r.get("thread_root").is_none());
        assert_eq!(r["envelope"]["type"], "handoff");
        assert_eq!(r["envelope"]["task_id"], "source_check");
        assert_eq!(r["envelope"]["in_reply_to"], "request_7");
        assert_eq!(r["envelope"]["x_trace"], x_trace);

        // An unsupported version has no envelope or route to recover.
        let r = row(
            "$u",
            json!({"v": 2, "from": "writer_agent", "to": "*", "type": "chat",
                   "body": "x", "in_reply_to": "request_7", "x_trace": x_trace}),
            Some(json!({"rel_type": "m.thread", "event_id": "$root"})),
        )
        .await;
        assert_eq!(r["unsupported_version"], 2);
        assert!(r.get("envelope").is_none());
        assert!(r.get("routing").is_none());

        // Unknown type: degraded to `chat` with `meta` dropped, extensions kept.
        let r = row(
            "$d",
            json!({"v": 1, "from": "writer_agent", "to": "*", "type": "ext_read_probe",
                   "body": "x", "in_reply_to": "request_7",
                   "meta": crate::test_support::completion_meta(), "x_trace": x_trace}),
            None,
        )
        .await;
        assert_eq!(r["envelope"]["type"], "chat");
        assert!(r["envelope"].get("meta").is_none());
        assert_eq!(r["envelope"]["in_reply_to"], "request_7");
        assert_eq!(r["envelope"]["x_trace"], x_trace);
    }

    /// A raw human message event: `root: None` is main-timeline, `Some(root)`
    /// threads it under `root`.
    fn human_message(event_id: &str, root: Option<&str>, body: &str) -> Value {
        let mut content = json!({"msgtype": "m.text", "body": body});
        if let Some(root) = root {
            content["m.relates_to"] = envelope::thread_relation(root, root);
        }
        json!({"type": "m.room.message", "event_id": event_id, "sender": "@h:x",
            "origin_server_ts": 5, "content": content})
    }

    /// #322: history is read event by event. A thread's current agent routes
    /// a *new* reply, so after a handoff it is the wrong recipient for an
    /// earlier one: the row names the agent that held the thread when the
    /// reply arrived, as the recipient's mailbox entry does.
    #[tokio::test]
    async fn read_row_keeps_the_recipient_a_reply_had_before_a_handoff() {
        let (_w, _r, registry) =
            spawn_conn(vec!["writer_agent".to_owned(), "research_agent".to_owned()]).await;
        // What each event's live delivery leaves behind.
        let delivered = |event_id: &'static str, to: &'static str| {
            let registry = &registry;
            async move {
                registry.threads.lock().await.observe(
                    TEST_ROOM,
                    "$root",
                    event_id,
                    &env_to("@h:x", to),
                );
            }
        };
        // The thread opens addressed to research_agent, which receives an
        // un-tokened reply; a later reply hands it to writer_agent.
        delivered("$root", "research_agent").await;
        delivered("$early", "research_agent").await;
        delivered("$later", "writer_agent").await;
        assert_eq!(
            registry
                .threads
                .lock()
                .await
                .target_for_thread("$root")
                .as_deref(),
            Some("writer_agent")
        );

        // The root event itself says where it went, and has no thread_root
        // key.
        let r = read_row(
            &registry,
            &human_message("$root", None, "@research-agent check the sources"),
            "@bot:x",
        )
        .await
        .unwrap();
        assert!(r.get("thread_root").is_none());
        assert_eq!(r["envelope"]["to"], "research_agent");
        assert_eq!(r["envelope"]["body"], "check the sources");

        // A page holding only the middle reply, without the root or the
        // handoff that followed it.
        let r = read_row(
            &registry,
            &human_message("$early", Some("$root"), "yes"),
            "@bot:x",
        )
        .await
        .unwrap();
        assert_eq!(r["event_id"], "$early");
        assert_eq!(r["thread_root"], "$root");
        assert_eq!(r["envelope"]["to"], "research_agent");
        assert!(r.get("routing").is_none(), "{r}");

        // A reply that arrives after the handoff went to the new holder.
        delivered("$after", "writer_agent").await;
        let r = read_row(
            &registry,
            &human_message("$after", Some("$root"), "and this"),
            "@bot:x",
        )
        .await
        .unwrap();
        assert_eq!(r["envelope"]["to"], "writer_agent");
        assert!(r.get("routing").is_none(), "{r}");

        // Non-message events are skipped.
        let ev = json!({"type": "m.reaction", "event_id": "$z", "content": {}});
        assert!(read_row(&registry, &ev, "@bot:x").await.is_none());
    }

    /// #322: an event that says where it went needs no record — an explicit
    /// `@persona`, a carried envelope — and neither does an unaddressed
    /// main-timeline message, which §5.3 makes a broadcast wherever it sits.
    /// A thread reply that names nobody and has no record is the one case
    /// the daemon cannot place: a broadcast on its face, marked unresolved.
    #[tokio::test]
    async fn read_row_marks_only_an_unplaced_thread_reply_unresolved() {
        let (_w, _r, registry) =
            spawn_conn(vec!["writer_agent".to_owned(), "research_agent".to_owned()]).await;
        // A later reply addressed the thread to writer_agent, which is no
        // evidence of where anything earlier went — not even for the root,
        // an unaddressed main-timeline message (§5.3) that became one.
        registry.threads.lock().await.observe(
            TEST_ROOM,
            "$root",
            "$reply",
            &thread_env("writer_agent", None),
        );

        let r = read_row(
            &registry,
            &human_message("$root", None, "hmm, the timeline looks off"),
            "@bot:x",
        )
        .await
        .unwrap();
        assert!(r.get("thread_root").is_none());
        assert_eq!(r["envelope"]["to"], "*");
        assert!(r.get("routing").is_none(), "{r}");

        let r = read_row(
            &registry,
            &human_message("$addressed", Some("$root"), "@research-agent look"),
            "@bot:x",
        )
        .await
        .unwrap();
        assert_eq!(r["envelope"]["to"], "research_agent");
        assert_eq!(r["envelope"]["body"], "look");
        assert!(r.get("routing").is_none(), "{r}");

        // A typo'd address was a broadcast when it was delivered, ack and all.
        let r = read_row(
            &registry,
            &human_message("$typo", Some("$root"), "@reserch-agent look"),
            "@bot:x",
        )
        .await
        .unwrap();
        assert_eq!(r["envelope"]["to"], "*");
        assert!(r.get("routing").is_none(), "{r}");

        let mut carried = human_message("$agent", Some("$root"), "rendered text");
        carried["content"][envelope::ENVELOPE_KEY] =
            json!(env_to("writer_agent", "research_agent"));
        let r = read_row(&registry, &carried, "@bot:x").await.unwrap();
        assert_eq!(r["envelope"]["to"], "research_agent");
        assert!(r.get("routing").is_none(), "{r}");

        let r = read_row(
            &registry,
            &human_message("$unplaced", Some("$root"), "yes"),
            "@bot:x",
        )
        .await
        .unwrap();
        assert_eq!(r["envelope"]["to"], "*");
        assert_eq!(r["envelope"]["body"], "yes");
        assert_eq!(r["routing"], "unresolved");
        // The reply that did the addressing is placed by its own record.
        let r = read_row(
            &registry,
            &human_message("$reply", Some("$root"), "yes"),
            "@bot:x",
        )
        .await
        .unwrap();
        assert_eq!(r["envelope"]["to"], "writer_agent");
        assert!(r.get("routing").is_none(), "{r}");
    }

    /// #322: outside the in-memory record, a delivery the mailbox still
    /// holds for the reply places it. Once that is collected the recipient
    /// is no longer established, and the row says so rather than naming
    /// whoever the thread answers to now.
    #[tokio::test]
    async fn read_row_recovers_a_reply_recipient_while_its_delivery_is_retained() {
        let registry = Registry::new(
            vec!["writer_agent".to_owned(), "research_agent".to_owned()],
            Mailbox::open_in_memory().unwrap(),
        );
        // After a restart the thread answers to writer_agent; the reply's
        // delivery to research_agent is still on file.
        registry.threads.lock().await.observe(
            TEST_ROOM,
            "$root",
            "$root",
            &thread_env("writer_agent", None),
        );
        registry
            .mailbox_deliver(
                false,
                TEST_ROOM,
                "$early",
                "@h:x",
                &env_to("@h:x", "research_agent"),
            )
            .await
            .unwrap();
        let early = human_message("$early", Some("$root"), "use the 2024 figures");
        let missing = human_message("$missing", Some("$root"), "what about 2023?");
        // #819: a reply whose id is absent or no string gives the lookup no
        // key. It is still unplaced, and must not shift its neighbours.
        let mut no_id = human_message("$gone", Some("$root"), "and 2022?");
        no_id.as_object_mut().unwrap().remove("event_id");
        let mut odd_id = human_message("$gone", Some("$root"), "and 2021?");
        odd_id["event_id"] = json!(7);
        let page = vec![missing, no_id, odd_id, early.clone()];
        let rows = read_messages(TEST_ROOM, page, "@bot:x", &registry)
            .await
            .unwrap();
        assert_eq!(rows.len(), 4);
        for (row, id) in rows.iter().zip([json!("$missing"), Value::Null, json!(7)]) {
            assert_eq!(row.get("event_id"), Some(&id));
            assert_eq!(row["envelope"]["to"], "*");
            assert_eq!(row["routing"], "unresolved");
        }
        assert_eq!(rows[3]["event_id"], "$early");
        assert_eq!(rows[3]["envelope"]["to"], "research_agent");
        assert!(rows[3].get("routing").is_none(), "{}", rows[3]);
        assert!(
            registry
                .threads
                .lock()
                .await
                .recipient_of(TEST_ROOM, "$early")
                .is_none(),
            "a read must not write the record back"
        );

        // The recipient consumes the reply, and its next delivery collects
        // the row: nothing on record places the reply any more.
        registry
            .mailbox
            .check("research_agent", true, None)
            .await
            .unwrap();
        registry
            .mailbox_deliver(
                false,
                TEST_ROOM,
                "$next",
                "@h:x",
                &env_to("@h:x", "research_agent"),
            )
            .await
            .unwrap();
        let r = read_row(&registry, &early, "@bot:x").await.unwrap();
        assert_eq!(r["envelope"]["to"], "*");
        assert_eq!(r["routing"], "unresolved");
    }

    /// #906: each row takes its event's slot in the page's own vector, and
    /// the event's id, sender and timestamp move into it. What they were is
    /// what they stay: only a sender that is no string becomes the empty one.
    #[tokio::test]
    async fn read_messages_reuses_the_page_and_moves_its_metadata() {
        let registry = Registry::new(vec![], Mailbox::open_in_memory().unwrap());
        let content = json!({"msgtype": "m.text", "body": "hi"});
        let whole = json!({"type": "m.room.message", "content": content, "event_id": "$whole",
            "sender": "@a:example.org", "origin_server_ts": 1_700_000_000_000_u64});
        let absent = json!({"type": "m.room.message", "content": content});
        let null = json!({"type": "m.room.message", "content": content, "event_id": null,
            "sender": null, "origin_server_ts": null});
        let odd = json!({"type": "m.room.message", "content": content, "event_id": {"n": [7]},
            "sender": 7, "origin_server_ts": "late"});
        let page = vec![whole, absent, null, odd];

        let text_at = |rows: &[Value], key: &str| rows[0][key].as_str().unwrap().as_ptr();
        let (slots, id, sender) = (
            page.as_ptr(),
            text_at(&page, "event_id"),
            text_at(&page, "sender"),
        );
        let rows = read_messages(TEST_ROOM, page, "@a:example.org", &registry)
            .await
            .unwrap();
        assert_eq!(rows.as_ptr(), slots, "the page's vector is the reply's");
        assert_eq!(text_at(&rows, "event_id"), id, "the id is moved");
        assert_eq!(text_at(&rows, "sender"), sender, "the sender is moved");

        let row = |id: Value, sender: &str, own: bool, ts: Value| {
            json!({"event_id": id, "sender": sender, "own": own, "ts": ts,
                "envelope": {"v": 1, "from": sender, "to": "*", "type": "chat", "body": "hi"}})
        };
        assert_eq!(
            rows,
            [
                row(
                    json!("$whole"),
                    "@a:example.org",
                    true,
                    json!(1_700_000_000_000_u64)
                ),
                row(Value::Null, "", false, Value::Null),
                row(Value::Null, "", false, Value::Null),
                row(json!({"n": [7]}), "", false, json!("late")),
            ]
        );
    }

    /// #561: the saved routes handed back are those of the events named.
    /// With no events there is nothing to recover: the mailbox is not asked,
    /// because to it an empty list means every saved route of the room.
    #[tokio::test]
    async fn recorded_thread_targets_are_those_asked_for_and_none_for_no_events() {
        let registry = Registry::new(vec![], Mailbox::open_in_memory().unwrap());
        for (root, event_id) in [("$root", "$saved"), ("$quiet", "$unasked")] {
            registry
                .mailbox
                .record_thread_target(TEST_ROOM, root, "writer_agent", event_id)
                .await
                .unwrap();
        }
        assert!(registry
            .recorded_thread_targets(TEST_ROOM, std::iter::empty())
            .await
            .is_empty());
        let recorded = registry
            .recorded_thread_targets(TEST_ROOM, ["$missing", "$saved"].into_iter())
            .await;
        assert_eq!(recorded.keys().collect::<Vec<_>>(), ["$saved"]);
        assert_eq!(
            registry
                .mailbox
                .thread_targets(TEST_ROOM, vec![])
                .await
                .unwrap()
                .len(),
            2,
            "both routes are on file for the room"
        );
    }

    #[tokio::test]
    async fn check_surfaces_matrix_metadata_only_when_present() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        let meta = crate::envelope::MatrixMeta {
            mentions: vec!["@bot:x".to_owned()],
            thread_root: Some("$root".to_owned()),
            joined_members: Some(2),
            ..Default::default()
        };
        let env = env_to("@robb:x", "*");
        registry
            .mailbox
            .deliver_with_matrix(
                &registry.mailbox_recipients(false, &env),
                "!room:x",
                "$1",
                "@robb:x",
                &env,
                std::future::ready(meta),
            )
            .await
            .unwrap();
        registry
            .mailbox_deliver(false, "!room:x", "$2", "@robb:x", &env_to("@robb:x", "*"))
            .await
            .unwrap();
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;
        send(&mut write, json!({"op": "check"})).await;
        let reply = recv(&mut read).await;
        let msgs = reply["messages"].as_array().unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(
            msgs[0]["matrix"],
            json!({"mentions": ["@bot:x"], "thread_root": "$root", "joined_members": 2})
        );
        assert!(msgs[1].as_object().unwrap().get("matrix").is_none());
    }

    /// #435: a `check` entry is `MailboxEntry` serialized as it is, so that
    /// struct's fields are what every agent receives. An entry with nothing
    /// more to report has exactly `room_id`, `event_id`, `sender` and
    /// `envelope`. That includes a row whose stored `matrix` decodes to a
    /// value with no field set (`{}`, or only keys this build does not
    /// know) and one whose blob does not decode. A field added to the
    /// struct later fails here instead of reaching agents unannounced.
    #[tokio::test]
    async fn check_entry_with_nothing_more_to_report_has_exactly_four_keys() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        let rows = [
            ("$null", None),
            ("$empty", Some("{}")),
            ("$unknown", Some(r#"{"x_future": {"a": 1}}"#)),
            ("$corrupt", Some("not json")),
        ];
        for (event_id, matrix) in rows {
            registry
                .mailbox_deliver(
                    false,
                    "!room:x",
                    event_id,
                    "@robb:x",
                    &env_to("@robb:x", "writer_agent"),
                )
                .await
                .unwrap();
            if let Some(matrix) = matrix {
                registry
                    .mailbox
                    .set_stored_matrix("writer_agent", event_id, matrix)
                    .await
                    .unwrap();
            }
        }
        // What the reply is built from: the two blobs that decode come back
        // as metadata with no field set, not as `None`.
        let stored = registry
            .mailbox
            .check("writer_agent", false, None)
            .await
            .unwrap();
        let empty = Some(crate::envelope::MatrixMeta::default());
        assert_eq!(
            stored.iter().map(|e| &e.matrix).collect::<Vec<_>>(),
            [&None, &empty, &empty, &None]
        );

        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;
        send(&mut write, json!({"op": "check"})).await;
        let reply = recv(&mut read).await;
        let expected: Vec<Value> = rows
            .iter()
            .map(|(event_id, _)| {
                json!({
                    "room_id": "!room:x",
                    "event_id": event_id,
                    "sender": "@robb:x",
                    "envelope": {
                        "v": 1, "from": "@robb:x", "to": "writer_agent", "type": "chat",
                        "body": "hi",
                    },
                })
            })
            .collect();
        assert_eq!(reply["messages"], json!(expected));
    }

    /// #323: over the socket, a `check` entry keeps `in_reply_to` and a
    /// nested extension inside `envelope`, and the event's native reply
    /// target stays where it was — `matrix.in_reply_to`, an event id.
    #[tokio::test]
    async fn check_keeps_envelope_extensions_and_the_native_reply_apart() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        let content = json!({
            "msgtype": "m.text",
            "body": "x",
            "m.relates_to": {"m.in_reply_to": {"event_id": "$native"}},
            envelope::ENVELOPE_KEY: {
                "v": 1, "from": "research_agent", "to": "writer_agent", "type": "handoff",
                "task_id": "source_check", "in_reply_to": "request_7",
                "body": "confirm sources", "x_trace": {"parent": {"id": 7}, "tags": ["a", "b"]},
            }
        });
        let envelope::Inbound::Envelope { env, .. } =
            envelope::from_event_json(&content, "@safehoused-hostb:x", &[], None)
        else {
            panic!("expected Envelope");
        };
        registry
            .mailbox
            .deliver_with_matrix(
                &registry.mailbox_recipients(false, &env),
                "!room:x",
                "$1",
                "@safehoused-hostb:x",
                &env,
                std::future::ready(envelope::matrix_meta_from_content(&content)),
            )
            .await
            .unwrap();
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;
        send(&mut write, json!({"op": "check"})).await;
        let reply = recv(&mut read).await;
        let msgs = reply["messages"].as_array().unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0]["envelope"]["type"], "handoff");
        assert_eq!(msgs[0]["envelope"]["task_id"], "source_check");
        assert_eq!(msgs[0]["envelope"]["in_reply_to"], "request_7");
        assert_eq!(
            msgs[0]["envelope"]["x_trace"],
            json!({"parent": {"id": 7}, "tags": ["a", "b"]})
        );
        assert_eq!(msgs[0]["matrix"]["in_reply_to"], "$native");
    }

    /// #723: the handler builds each row from a consumed `MailboxEntry` and
    /// moves the finished rows into the reply, so no decoded body outlives
    /// its own JSON. The reply is still the object it was: every key in
    /// place, the rows in mailbox order whatever their shape, and the facts
    /// around `messages` read off the same `check` result.
    #[tokio::test]
    async fn check_reply_keeps_its_shape_when_each_entry_is_released_as_serialized() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        deliver(&registry, "writer_agent", "$plain").await;
        let env = env_to("@robb:x", "writer_agent");
        registry
            .mailbox
            .deliver_with_matrix(
                &registry.mailbox_recipients(false, &env),
                "!room:x",
                "$meta",
                "@robb:x",
                &env,
                std::future::ready(crate::envelope::MatrixMeta {
                    thread_root: Some("$root".to_owned()),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        for event_id in ["$last", "$beyond"] {
            deliver(&registry, "writer_agent", event_id).await;
        }
        call(
            &mut write,
            &mut read,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;

        // A peeked page of three, oldest first, with a fourth left behind.
        let reply = call(
            &mut write,
            &mut read,
            json!({"op": "check", "peek": true, "limit": 3}),
        )
        .await;
        let token = reply["ack_token"].clone();
        assert!(token.is_string(), "{reply}");
        let entry = |event_id: &str, matrix: Option<Value>| {
            let mut entry = json!({
                "room_id": "!room:x",
                "event_id": event_id,
                "sender": "@robb:x",
                "envelope": {
                    "v": 1, "from": "@robb:x", "to": "writer_agent", "type": "chat",
                    "body": "hi",
                },
            });
            if let Some(matrix) = matrix {
                entry["matrix"] = matrix;
            }
            entry
        };
        let mut expected = json!({
            "ok": true,
            "id": null,
            "advanced": false,
            "messages": [
                entry("$plain", None),
                entry("$meta", Some(json!({"thread_root": "$root"}))),
                entry("$last", None),
            ],
            "more_available": true,
            "remaining": 1,
            "evicted_unread": 0,
        });
        expected["ack_token"] = token;
        assert_eq!(reply, expected);

        // The consuming check takes the whole backlog, and the page after it
        // is the same object with no rows and no token.
        let reply = call(&mut write, &mut read, json!({"op": "check"})).await;
        assert_eq!(event_ids(&reply), ["$plain", "$meta", "$last", "$beyond"]);
        let reply = call(&mut write, &mut read, json!({"op": "check"})).await;
        assert_eq!(
            reply,
            json!({
                "ok": true,
                "id": null,
                "advanced": true,
                "messages": [],
                "more_available": false,
                "remaining": 0,
                "evicted_unread": 0,
            })
        );
    }

    // ---- #229: redaction notifications through check ------------------------

    #[tokio::test]
    async fn redaction_notification_reaches_every_local_persona() {
        // Including when the redactor is this daemon's own Matrix account —
        // the dedicated delivery path has no own-author suppression to skip.
        let registry = Registry::new(
            vec!["writer_agent".to_owned(), "research_agent".to_owned()],
            Mailbox::open_in_memory().unwrap(),
        );
        registry
            .mailbox
            .deliver_redaction(
                &registry.personas,
                "!room:x",
                "$redaction1",
                "@safehoused:x",
                "$target1",
            )
            .await
            .unwrap();
        for persona in ["writer_agent", "research_agent"] {
            let got = registry.mailbox.check(persona, true, None).await.unwrap();
            assert_eq!(got.len(), 1, "{persona} must be notified");
            assert_eq!(got[0].event_id, "$redaction1");
            assert_eq!(got[0].sender, "@safehoused:x");
            assert_eq!(got[0].redaction.as_ref().unwrap().redacts, "$target1");
        }
    }

    #[tokio::test]
    async fn repeated_redaction_delivery_through_the_registry_deduplicates() {
        let registry = Registry::new(
            vec!["writer_agent".to_owned()],
            Mailbox::open_in_memory().unwrap(),
        );
        for _ in 0..2 {
            registry
                .mailbox
                .deliver_redaction(
                    &registry.personas,
                    "!room:x",
                    "$redaction1",
                    "@robb:x",
                    "$target1",
                )
                .await
                .unwrap();
        }
        let got = registry
            .mailbox
            .check("writer_agent", true, None)
            .await
            .unwrap();
        assert_eq!(got.len(), 1);
    }

    /// The exact JSON a `check` consumer sees (envelope-v1 §7b): an ordinary
    /// entry keeps its prior shape, the redaction entry adds `redaction`.
    #[tokio::test]
    async fn check_entries_expose_the_documented_redaction_shape() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        registry
            .mailbox_deliver(
                false,
                "!room:x",
                "$msg1",
                "@robb:x",
                &env_to("@robb:x", "*"),
            )
            .await
            .unwrap();
        registry
            .mailbox
            .deliver_redaction(
                &registry.personas,
                "!room:x",
                "$redaction1",
                "@robb:x",
                "$msg1",
            )
            .await
            .unwrap();
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        send(&mut write, json!({"op": "check"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], true);
        let msgs = reply["messages"].as_array().unwrap();
        assert_eq!(msgs.len(), 2, "oldest first: message, then its redaction");
        // Ordinary entry: byte-for-byte the pre-#229 shape — no redaction key.
        assert_eq!(msgs[0]["event_id"], json!("$msg1"));
        assert!(msgs[0].as_object().unwrap().get("redaction").is_none());
        // Redaction entry: the redaction event's own facts plus the explicit
        // target, exactly as documented.
        assert_eq!(msgs[1]["room_id"], json!("!room:x"));
        assert_eq!(msgs[1]["event_id"], json!("$redaction1"));
        assert_eq!(msgs[1]["sender"], json!("@robb:x"));
        assert_eq!(msgs[1]["redaction"], json!({"redacts": "$msg1"}));
        assert_eq!(msgs[1]["envelope"]["from"], json!("safehouse"));
        assert_eq!(msgs[1]["envelope"]["type"], json!("chat"));
        assert_eq!(
            msgs[1]["envelope"]["body"],
            json!("redaction: @robb:x redacted $msg1 in !room:x")
        );
    }

    // ---- `check` op end-to-end over the socket (acceptance criteria) ------

    #[tokio::test]
    async fn check_delivers_exactly_what_was_missed_while_disconnected() {
        // The persona was never connected while N messages arrived — they
        // land straight in the mailbox via `mailbox_deliver`, exactly as
        // `on_message` does on every inbound event.
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        for i in 0..3 {
            registry
                .mailbox_deliver(
                    false,
                    "!room:x",
                    &format!("$event{i}"),
                    "@robb:x",
                    &env_to("@robb:x", "writer_agent"),
                )
                .await
                .unwrap();
        }

        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        send(&mut write, json!({"op": "check"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["messages"].as_array().unwrap().len(), 3);

        // A second immediate check returns nothing — the cursor advanced.
        send(&mut write, json!({"op": "check"})).await;
        let reply = recv(&mut read).await;
        assert!(reply["messages"].as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn check_peek_mode_does_not_advance_the_cursor() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        registry
            .mailbox_deliver(
                false,
                "!room:x",
                "$1",
                "@robb:x",
                &env_to("@robb:x", "writer_agent"),
            )
            .await
            .unwrap();
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        send(&mut write, json!({"op": "check", "peek": true})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["messages"].as_array().unwrap().len(), 1);
        assert_eq!(reply["advanced"], false);

        send(&mut write, json!({"op": "check", "peek": true})).await;
        let reply = recv(&mut read).await;
        assert_eq!(
            reply["messages"].as_array().unwrap().len(),
            1,
            "a repeated peek must be idempotent"
        );

        send(&mut write, json!({"op": "check"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["messages"].as_array().unwrap().len(), 1);
        assert_eq!(reply["advanced"], true);
    }

    #[tokio::test]
    async fn check_respects_limit() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        for i in 0..3 {
            registry
                .mailbox_deliver(
                    false,
                    "!room:x",
                    &format!("$event{i}"),
                    "@robb:x",
                    &env_to("@robb:x", "writer_agent"),
                )
                .await
                .unwrap();
        }
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        send(&mut write, json!({"op": "check", "limit": 2})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["messages"].as_array().unwrap().len(), 2);
        assert_eq!(
            reply["more_available"], true,
            "#188: one row remains unread beyond the explicit limit of 2"
        );
        assert_eq!(reply["remaining"], 1);
        assert_eq!(
            reply["evicted_unread"], 0,
            "#321: a limit pages the backlog; it reports no loss"
        );

        send(&mut write, json!({"op": "check"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(
            reply["messages"].as_array().unwrap().len(),
            1,
            "the remaining unread message must still be there"
        );
        assert_eq!(reply["more_available"], false);
        assert_eq!(reply["remaining"], 0);
    }

    /// #188: an unset `limit` over the socket must not dump an unbounded
    /// backlog — the daemon applies `DEFAULT_CHECK_LIMIT` and reports
    /// `more_available`/`remaining` so the caller knows to check again.
    #[tokio::test]
    async fn check_with_no_limit_applies_the_default_cap_over_the_socket() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        let total = crate::mailbox::DEFAULT_CHECK_LIMIT as usize + 10;
        for i in 0..total {
            registry
                .mailbox_deliver(
                    false,
                    "!room:x",
                    &format!("$event{i}"),
                    "@robb:x",
                    &env_to("@robb:x", "writer_agent"),
                )
                .await
                .unwrap();
        }
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        send(&mut write, json!({"op": "check"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(
            reply["messages"].as_array().unwrap().len(),
            crate::mailbox::DEFAULT_CHECK_LIMIT as usize,
            "an unset limit must be capped, not unbounded"
        );
        assert_eq!(reply["more_available"], true);
        assert_eq!(reply["remaining"], 10);

        // A follow-up check drains the rest and reports nothing left.
        send(&mut write, json!({"op": "check"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["messages"].as_array().unwrap().len(), 10);
        assert_eq!(reply["more_available"], false);
        assert_eq!(reply["remaining"], 0);
    }

    fn event_ids(reply: &Value) -> Vec<&str> {
        reply["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["event_id"].as_str().unwrap())
            .collect()
    }

    /// #313: a mistyped `peek` or `limit` must be refused, never read as
    /// "omitted". The default for an omitted `peek` is a *consuming* read, so
    /// a `"peek": "true"` taken as omitted would advance the durable unread
    /// cursor and the agent would miss its handoff on the next valid check.
    /// After each refusal the same two events must still be unread, a valid
    /// peek must return them in order, and a valid consuming call must advance
    /// by exactly the requested amount.
    #[tokio::test]
    async fn check_refuses_malformed_peek_and_limit_without_advancing_the_cursor() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        for id in ["$first", "$second"] {
            registry
                .mailbox_deliver(
                    false,
                    "!room:x",
                    id,
                    "@robb:x",
                    &env_to("@robb:x", "writer_agent"),
                )
                .await
                .unwrap();
        }
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        for (request, expected) in [
            (
                json!({"op": "check", "peek": "true"}),
                "check `peek` must be a boolean",
            ),
            (
                json!({"op": "check", "limit": "1"}),
                "check `limit` must be a non-negative integer",
            ),
            (
                json!({"op": "check", "peek": null}),
                "check `peek` must be a boolean",
            ),
            (
                json!({"op": "check", "limit": null}),
                "check `limit` must be a non-negative integer",
            ),
        ] {
            send(&mut write, request.clone()).await;
            let reply = recv(&mut read).await;
            assert_eq!(reply["ok"], false, "{request}: {reply}");
            assert!(
                reply["error"].as_str().unwrap().contains(expected),
                "{request}: {reply}"
            );

            send(&mut write, json!({"op": "check", "peek": true})).await;
            let reply = recv(&mut read).await;
            assert_eq!(event_ids(&reply), ["$first", "$second"], "{request}");
            assert_eq!(reply["advanced"], false);
        }

        // A well-formed limit of one consumes exactly one.
        send(&mut write, json!({"op": "check", "limit": 1})).await;
        let reply = recv(&mut read).await;
        assert_eq!(event_ids(&reply), ["$first"]);
        assert_eq!(reply["advanced"], true);

        send(&mut write, json!({"op": "check", "peek": true})).await;
        let reply = recv(&mut read).await;
        assert_eq!(event_ids(&reply), ["$second"]);
    }

    /// #321: a `check` reply reports, beside `remaining`, how many unread
    /// rows the retention cap evicted before this check — on a peek (which
    /// never acknowledges it) and on the consuming check that does.
    #[tokio::test]
    async fn check_reports_unread_rows_evicted_by_retention_over_the_socket() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        for i in 0..10 {
            registry
                .mailbox_deliver(
                    false,
                    "!room:x",
                    &format!("$event{i}"),
                    "@robb:x",
                    &env_to("@robb:x", "writer_agent"),
                )
                .await
                .unwrap();
        }
        registry
            .mailbox
            .gc_with_cap("writer_agent", 3)
            .await
            .unwrap();
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;

        send(&mut write, json!({"op": "check", "peek": true})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["messages"].as_array().unwrap().len(), 3);
        assert_eq!(reply["remaining"], 0);
        assert_eq!(
            reply["evicted_unread"], 7,
            "a peek reports the rows the cap dropped before it"
        );

        send(&mut write, json!({"op": "check"})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["messages"].as_array().unwrap().len(), 3);
        assert_eq!(
            reply["evicted_unread"], 7,
            "the consuming check reports the loss it acknowledges"
        );

        send(&mut write, json!({"op": "check"})).await;
        let reply = recv(&mut read).await;
        assert!(reply["messages"].as_array().unwrap().is_empty());
        assert_eq!(
            reply["evicted_unread"], 0,
            "an acknowledged loss is not re-reported"
        );
    }

    // ---- ack (#364) ----

    async fn deliver(registry: &Registry, persona: &str, event_id: &str) {
        registry
            .mailbox_deliver(
                false,
                "!room:x",
                event_id,
                "@robb:x",
                &env_to("@robb:x", persona),
            )
            .await
            .unwrap();
    }

    async fn call(
        write: &mut tokio::net::unix::OwnedWriteHalf,
        read: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
        req: Value,
    ) -> Value {
        send(write, req).await;
        recv(read).await
    }

    /// A client that goes away between the read and the `ack` loses nothing.
    #[tokio::test]
    async fn a_read_that_is_never_acknowledged_is_returned_again() {
        let (mut write, mut read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        deliver(&registry, "writer_agent", "$first").await;
        let hello = json!({"op": "hello", "persona": "writer_agent"});
        let reply = call(&mut write, &mut read, hello).await;
        assert!(reply["ops"].as_array().unwrap().contains(&json!("ack")));

        let peek = json!({"op": "check", "peek": true});
        let reply = call(&mut write, &mut read, peek.clone()).await;
        assert_eq!(event_ids(&reply), ["$first"]);
        let token = reply["ack_token"].clone();
        let reply = call(&mut write, &mut read, peek).await;
        assert_eq!(event_ids(&reply), ["$first"]);

        // Mail that arrives between the read and the `ack` stays unread.
        deliver(&registry, "writer_agent", "$second").await;
        let ack = json!({"op": "ack", "token": token});
        let reply = call(&mut write, &mut read, ack.clone()).await;
        assert_eq!(reply["advanced"], true, "{reply}");
        let reply = call(&mut write, &mut read, ack).await;
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["advanced"], false, "{reply}");

        let reply = call(&mut write, &mut read, json!({"op": "check"})).await;
        assert_eq!(event_ids(&reply), ["$second"]);
        let reply = call(&mut write, &mut read, json!({"op": "check"})).await;
        assert!(event_ids(&reply).is_empty());
        assert!(reply.get("ack_token").is_none(), "{reply}");
    }

    #[tokio::test]
    async fn ack_never_moves_back_and_refuses_bad_or_foreign_tokens() {
        let personas = vec!["writer_agent".to_owned(), "research_agent".to_owned()];
        let (mut write, mut read, registry) = spawn_conn(personas).await;
        deliver(&registry, "writer_agent", "$w1").await;
        deliver(&registry, "writer_agent", "$w2").await;
        let older = registry
            .mailbox
            .check("writer_agent", false, Some(1))
            .await
            .unwrap()
            .ack_token
            .unwrap();
        let newer = registry
            .mailbox
            .check("writer_agent", false, None)
            .await
            .unwrap()
            .ack_token
            .unwrap();
        deliver(&registry, "research_agent", "$r1").await;

        // Another persona cannot use it, on either persona's mailbox.
        let hello = json!({"op": "hello", "persona": "research_agent"});
        call(&mut write, &mut read, hello).await;
        let reply = call(&mut write, &mut read, json!({"op": "ack", "token": newer})).await;
        assert_eq!(reply["ok"], false, "{reply}");
        for persona in ["writer_agent", "research_agent"] {
            let unread = registry.mailbox.check(persona, false, None).await.unwrap();
            assert!(!unread.entries.is_empty(), "{persona}");
        }

        let foreign_store = {
            let mut parts: Vec<&str> = newer.split('.').collect();
            parts[1] = "0000";
            parts.join(".")
        };
        for token in [
            json!(null),
            json!(7),
            json!(""),
            json!("nonsense"),
            json!("v1.a.b.c.writer_agent"),
            json!(newer.replacen("v1", "v2", 1)),
            json!(foreign_store),
        ] {
            let err = match token.as_str() {
                Some(t) => registry.mailbox.ack("writer_agent", t).await.is_err(),
                None => {
                    let req = json!({"op": "ack", "token": token});
                    call(&mut write, &mut read, req).await["ok"] == false
                }
            };
            assert!(err, "{token} must be refused");
        }
        let unread = registry
            .mailbox
            .check("writer_agent", false, None)
            .await
            .unwrap();
        assert_eq!(unread.entries.len(), 2);

        assert!(registry.mailbox.ack("writer_agent", &newer).await.unwrap());
        assert!(!registry.mailbox.ack("writer_agent", &older).await.unwrap());
        let unread = registry
            .mailbox
            .check("writer_agent", false, None)
            .await
            .unwrap();
        assert!(unread.entries.is_empty());
    }

    /// `ack` clears only the evictions its reply reported, and only once.
    #[tokio::test]
    async fn ack_leaves_evictions_newer_than_its_reply() {
        let (_write, _read, registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        let pending = || async {
            registry
                .mailbox
                .check("writer_agent", false, None)
                .await
                .unwrap()
                .evicted_unread
        };
        for i in 0..5 {
            deliver(&registry, "writer_agent", &format!("$a{i}")).await;
        }
        let gc = || registry.mailbox.gc_with_cap("writer_agent", 3);
        gc().await.unwrap();
        let reply = registry
            .mailbox
            .check("writer_agent", false, None)
            .await
            .unwrap();
        assert_eq!(reply.evicted_unread, 2);
        let token = reply.ack_token.unwrap();

        for i in 0..2 {
            deliver(&registry, "writer_agent", &format!("$b{i}")).await;
        }
        gc().await.unwrap();
        assert_eq!(pending().await, 4);

        registry.mailbox.ack("writer_agent", &token).await.unwrap();
        assert_eq!(pending().await, 2);
        registry.mailbox.ack("writer_agent", &token).await.unwrap();
        assert_eq!(pending().await, 2);

        // The consuming check still clears what it reports.
        let reply = registry
            .mailbox
            .check("writer_agent", true, None)
            .await
            .unwrap();
        assert_eq!(reply.evicted_unread, 2);
        assert_eq!(pending().await, 0);
    }

    /// #601: a consuming `check` that fails replies `ok: false` and has
    /// marked nothing read. A client shows no mail for that reply, so a
    /// cursor that had already moved would cost it the page, and the count
    /// of what the retention cap dropped along with it.
    #[tokio::test]
    async fn a_failed_consuming_check_leaves_its_mail_for_the_next_check() {
        let dir = crate::test_support::Scratch::new("sh-rpc-store-id");
        let db_path = dir.join("mailbox.sqlite3");
        let registry = Registry::new(
            vec!["writer_agent".to_owned()],
            Mailbox::open(&db_path).unwrap(),
        );
        let (server, client_side) = UnixStream::pair().expect("socketpair");
        let client = offline_client().await;
        let conn_registry = registry.clone();
        tokio::spawn(async move {
            let _ = handle_conn(server, client, conn_registry).await;
        });
        let (read_half, mut write) = client_side.into_split();
        let mut read = BufReader::new(read_half);
        let hello = json!({"op": "hello", "persona": "writer_agent"});
        call(&mut write, &mut read, hello).await;
        for i in 0..5 {
            deliver(&registry, "writer_agent", &format!("$e{i}")).await;
        }
        let gc = registry.mailbox.gc_with_cap("writer_agent", 3);
        gc.await.unwrap();

        // A reply with mail carries a token built from the store id. Make
        // the id unreadable, as it is in a damaged store, from outside the
        // daemon's own connection.
        let store = rusqlite::Connection::open(&db_path).unwrap();
        let id: String = store
            .query_row("SELECT value FROM store_identity", [], |row| row.get(0))
            .unwrap();
        store
            .execute("UPDATE store_identity SET value = x'00'", [])
            .unwrap();
        // Three unread rows, one to a page: a cursor that moved with each
        // failure would leave the fourth check an empty mailbox to report.
        for attempt in 1..=4 {
            let check = json!({"op": "check", "limit": 1});
            let reply = call(&mut write, &mut read, check).await;
            assert_eq!(reply["ok"], false, "attempt {attempt}: {reply}");
            assert!(
                reply["error"]
                    .as_str()
                    .unwrap()
                    .contains("reading mailbox store identity"),
                "attempt {attempt}: {reply}"
            );
        }
        store
            .execute("UPDATE store_identity SET value = ?1", [id])
            .unwrap();

        let reply = call(&mut write, &mut read, json!({"op": "check"})).await;
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(event_ids(&reply), ["$e2", "$e3", "$e4"]);
        assert_eq!(reply["evicted_unread"], 2, "{reply}");
    }

    /// #582: one pass gives `read` both answers. The rows are the page's
    /// messages, whole and in the order they came; the count is of the
    /// sealed events that could have been one.
    #[test]
    fn read_page_keeps_every_message_and_counts_only_hidden_ones() {
        let sealed = |id: &str| {
            json!({"type": "m.room.encrypted", "event_id": id, "sender": "@a:example.org",
                   "content": {"algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "x"}})
        };
        let annotation = json!({"rel_type": "m.annotation", "event_id": "$root"});
        let mut sealed_reply = sealed("$reply");
        sealed_reply["content"]["m.relates_to"] =
            json!({"rel_type": "m.thread", "event_id": "$root"});
        let mut sealed_reaction = sealed("$reaction");
        sealed_reaction["content"]["m.relates_to"] = annotation.clone();
        let mut redacted = sealed("$gone");
        redacted["content"] = json!({});
        redacted["unsigned"] = json!({"redacted_because": {"type": "m.room.redaction"}});
        // The marker's presence is the redaction, a null one included: the
        // content is all still there and the event is not counted.
        let mut null_marker = sealed("$null-marker");
        null_marker["unsigned"] = json!({"age": 5, "redacted_because": null});
        // Empty content alone is not one. Still sealed, so still counted.
        let mut emptied = sealed("$emptied");
        emptied["content"] = json!({});
        emptied["unsigned"] = json!({"age": 5});

        // A message is a row whatever else is true of it.
        let plain = message_event("$plain", json!({"msgtype": "m.text", "body": "hi"}));
        let mut marked = message_event("$marked", json!({"msgtype": "m.text", "body": "kept"}));
        marked["unsigned"] = json!({"redacted_because": null});
        let bare = message_event("$bare", json!({}));
        let related = message_event(
            "$related",
            json!({"msgtype": "m.text", "body": "+1", "m.relates_to": annotation}),
        );

        let events = vec![
            plain.clone(),
            sealed("$hidden"),
            sealed_reply,
            marked.clone(),
            sealed_reaction,
            redacted,
            null_marker,
            bare.clone(),
            emptied,
            json!({"type": "m.room.member", "event_id": "$join", "state_key": "@a:example.org",
                   "content": {"membership": "join"}}),
            json!({"type": "m.reaction", "event_id": "$plus", "content": {}}),
            json!({"type": 7, "event_id": "$odd", "content": {}}),
            json!({"event_id": "$untyped", "content": {}}),
            related.clone(),
        ];
        let (messages, undecryptable) = read_page(events.clone());
        assert_eq!(messages, [plain.clone(), marked, bare, related]);
        // `$hidden`, `$reply` and `$emptied`.
        assert_eq!(undecryptable, 3);

        let (messages, undecryptable) = read_page(events[..1].to_vec());
        assert_eq!((messages, undecryptable), (vec![plain], 0));
        assert_eq!(read_page(Vec::new()), (Vec::new(), 0));
    }

    // ---- check argument validation (#313) ----

    #[test]
    fn parse_check_defaults_and_clamps() {
        let req = parse_check(&json!({})).unwrap();
        assert_eq!(
            req,
            CheckRequest {
                peek: false,
                limit: None
            }
        );
        let req = parse_check(&json!({"peek": true, "limit": 0})).unwrap();
        assert_eq!(
            req,
            CheckRequest {
                peek: true,
                limit: Some(0)
            }
        );
        let req = parse_check(&json!({"peek": false, "limit": 7})).unwrap();
        assert_eq!(
            req,
            CheckRequest {
                peek: false,
                limit: Some(7)
            }
        );
        let req = parse_check(&json!({"limit": MAX_CHECK_LIMIT})).unwrap();
        assert_eq!(req.limit, Some(1000));
        let req = parse_check(&json!({"limit": u64::MAX})).unwrap();
        assert_eq!(
            req.limit,
            Some(1000),
            "an oversized limit is clamped, not refused"
        );
    }

    #[test]
    fn parse_check_refuses_malformed_fields() {
        for (req, expected) in [
            (json!({"peek": null}), "check `peek` must be a boolean"),
            (json!({"peek": "true"}), "check `peek` must be a boolean"),
            (json!({"peek": "false"}), "check `peek` must be a boolean"),
            (json!({"peek": 1}), "check `peek` must be a boolean"),
            (json!({"peek": []}), "check `peek` must be a boolean"),
            (
                json!({"limit": null}),
                "check `limit` must be a non-negative integer",
            ),
            (
                json!({"limit": "1"}),
                "check `limit` must be a non-negative integer",
            ),
            (
                json!({"limit": -1}),
                "check `limit` must be a non-negative integer",
            ),
            (
                json!({"limit": 1.5}),
                "check `limit` must be a non-negative integer",
            ),
            (
                json!({"limit": true}),
                "check `limit` must be a non-negative integer",
            ),
        ] {
            let err = format!("{:#}", parse_check(&req).unwrap_err());
            assert!(err.contains(expected), "{req}: {err}");
        }
    }

    // ---- reactions (#252) ----

    #[test]
    fn parse_reactions_defaults_and_clamps() {
        let req =
            parse_reactions(&json!({"op": "reactions", "room": "!r:x", "event_id": "$e"})).unwrap();
        assert_eq!(req.event_id.as_str(), "$e");
        assert_eq!((req.key, req.limit), (None, 50));
        let req =
            parse_reactions(&json!({"room": "!r:x", "event_id": "$e", "key": "🤖", "limit": 1000}))
                .unwrap();
        assert_eq!((req.key.as_deref(), req.limit), (Some("🤖"), 100));
        let req = parse_reactions(&json!({"event_id": "$e", "key": null, "limit": 0})).unwrap();
        assert_eq!((req.key, req.limit), (None, 0));
    }

    #[test]
    fn parse_reactions_refuses_bad_fields() {
        for (req, expected) in [
            (json!({}), "reactions requires `event_id`"),
            (json!({"event_id": "nope"}), "is not an event id"),
            (
                json!({"event_id": "$e", "limit": -1}),
                "non-negative integer",
            ),
            (
                json!({"event_id": "$e", "limit": 2.5}),
                "non-negative integer",
            ),
            (json!({"event_id": "$e", "key": ["🤖"]}), "must be a string"),
            (
                json!({"event_id": "$e", "key": "a\n"}),
                "control characters",
            ),
        ] {
            let err = format!("{:#}", parse_reactions(&req).unwrap_err());
            assert!(err.contains(expected), "{req}: {err}");
        }
    }

    fn reaction(event_id: &str, target: &str, key: &str, ts: u64) -> Value {
        json!({
            "type": "m.reaction", "sender": "@a:example.org", "event_id": event_id,
            "origin_server_ts": ts,
            "content": {"m.relates_to": {"rel_type": "m.annotation", "event_id": target, "key": key}},
        })
    }

    fn scan_reactions(events: impl IntoIterator<Item = Value>, key: Option<&str>) -> ReactionScan {
        let mut scan = ReactionScan::default();
        for event in events {
            scan.record(event, "$t", key);
        }
        scan
    }

    #[test]
    fn reaction_rows_keeps_only_live_annotations_of_the_target() {
        let mut redacted = reaction("$redacted", "$t", "🤖", 1);
        redacted["unsigned"] = json!({"redacted_because": {}});
        let mut not_annotation = reaction("$ref", "$t", "🤖", 1);
        not_annotation["content"]["m.relates_to"]["rel_type"] = json!("m.reference");
        let mut message = reaction("$msg", "$t", "🤖", 1);
        message["type"] = json!("m.room.message");
        message["content"]["body"] = json!("a message body");
        let mut no_ts = reaction("$no-ts", "$t", "🤖", 1);
        no_ts.as_object_mut().unwrap().remove("origin_server_ts");
        let events = [
            reaction("$late", "$t", "🤖", 30),
            reaction("$b", "$t", "👍", 10),
            reaction("$a", "$t", "🤖", 10),
            reaction("$a", "$t", "🤖", 10),
            reaction("$elsewhere", "$other", "🤖", 1),
            reaction("$long", "$t", "a key far longer than sixteen bytes", 1),
            redacted,
            not_annotation,
            message,
            no_ts,
            json!({"type": "m.room.encrypted", "event_id": "$sealed1", "content": {}}),
            json!({"type": "m.room.encrypted", "event_id": "$sealed2", "content": {}}),
            json!({"type": "m.room.encrypted", "event_id": "$sealed2", "content": {}}),
        ];
        let found = scan_reactions(events, None).finish(50, false);
        let ids: Vec<&str> = found
            .rows
            .iter()
            .map(|r| r["event_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["$a", "$b", "$late"]);
        assert_eq!(
            found.rows[0],
            json!({"event_id": "$a", "sender": "@a:example.org", "key": "🤖", "ts": 10})
        );
        assert_eq!(found.undecryptable, 2);
        assert!(!found.truncated);
        assert!(!serde_json::to_string(&found.rows).unwrap().contains("body"));
    }

    #[test]
    fn reaction_rows_first_non_redacted_occurrence_wins() {
        let mut redacted = reaction("$live", "$t", "🤖", 1);
        redacted["unsigned"] = json!({"redacted_because": {}});
        let sealed = |id: &str| json!({"type": "m.room.encrypted", "event_id": id});
        let events = [
            redacted,
            reaction("$live", "$t", "🤖", 20),
            reaction("$live", "$t", "🤖", 10),
            sealed("$live"),
            reaction("$filtered", "$t", "👍", 1),
            reaction("$filtered", "$t", "🤖", 2),
            sealed("$filtered"),
            sealed("$sealed"),
            sealed("$sealed"),
            reaction("$sealed", "$t", "🤖", 1),
        ];
        let found = scan_reactions(events, Some("🤖")).finish(50, false);
        assert_eq!(found.rows.len(), 1);
        assert_eq!(found.rows[0]["event_id"], "$live");
        assert_eq!(found.rows[0]["ts"], 20);
        assert_eq!(found.undecryptable, 1);
        assert!(!found.truncated);
    }

    #[test]
    fn reaction_rows_filters_by_key_and_truncates() {
        let events = [
            reaction("$c", "$t", "🤖", 3),
            reaction("$x", "$t", "👍", 1),
            reaction("$b", "$t", "🤖", 2),
            reaction("$a", "$t", "🤖", 2),
        ];
        let scan = || scan_reactions(events.clone(), Some("🤖"));
        let found = scan().finish(2, false);
        let ids: Vec<&str> = found
            .rows
            .iter()
            .map(|r| r["event_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["$a", "$b"]);
        assert!(found.truncated);
        let all = scan().finish(3, false);
        assert_eq!((all.rows.len(), all.truncated), (3, false));
        // A scan that stopped before the relations ran out is truncated even
        // when every row it found fits.
        assert!(scan().finish(3, true).truncated);
        let none = scan().finish(0, false);
        assert!(none.rows.is_empty() && none.truncated);
    }

    // ---- send_image payload parsing ----

    fn png_b64() -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(b"\x89PNG\r\n\x1a\nfake")
    }

    #[test]
    fn send_image_parses_a_full_request() {
        let img = super::parse_send_image(&json!({
            "image_base64": png_b64(), "content_type": "image/png", "filename": "cat.png",
            "caption": "a cat", "width": 1024, "height": 768, "reply_to": "$abc:example.org",
        }))
        .unwrap();
        assert_eq!(img.data, b"\x89PNG\r\n\x1a\nfake");
        assert_eq!(img.mime.essence_str(), "image/png");
        assert_eq!(img.filename, "cat.png");
        assert_eq!(img.caption.as_deref(), Some("a cat"));
        assert_eq!((img.width, img.height), (Some(1024), Some(768)));
        assert_eq!(img.reply_to.unwrap().as_str(), "$abc:example.org");
    }

    #[test]
    fn send_image_defaults_the_filename_from_the_type() {
        let img = super::parse_send_image(
            &json!({"image_base64": png_b64(), "content_type": "image/webp"}),
        )
        .unwrap();
        assert_eq!(img.filename, "image.webp");
        assert!(
            img.caption.is_none()
                && img.reply_to.is_none()
                && img.width.is_none()
                && img.to.is_none()
        );
        for to in ["research_agent", "*", "@alice:example.org"] {
            let img = super::parse_send_image(
                &json!({"image_base64": png_b64(), "content_type": "image/png", "to": to}),
            )
            .unwrap();
            assert_eq!(img.to.as_deref(), Some(to));
        }
    }

    #[test]
    fn send_image_refuses_bad_payloads() {
        let b = png_b64();
        for (req, why) in [
            (json!({"content_type": "image/png"}), "image_base64"),
            (
                json!({"image_base64": "!!!", "content_type": "image/png"}),
                "base64",
            ),
            (
                json!({"image_base64": "", "content_type": "image/png"}),
                "empty",
            ),
            (
                json!({"image_base64": b, "content_type": "image/svg+xml"}),
                "content_type",
            ),
            (
                json!({"image_base64": b, "content_type": "text/html"}),
                "content_type",
            ),
            (json!({"image_base64": b}), "content_type"),
            (
                json!({"image_base64": b, "content_type": "image/png", "filename": "../x.png"}),
                "filename",
            ),
            (
                json!({"image_base64": b, "content_type": "image/png", "width": -1}),
                "width",
            ),
            (
                json!({"image_base64": b, "content_type": "image/png", "height": "9"}),
                "height",
            ),
            (
                json!({"image_base64": b, "content_type": "image/png", "reply_to": "nope"}),
                "reply_to",
            ),
            (
                json!({"image_base64": b, "content_type": "image/png", "to": "Not A Persona"}),
                "to",
            ),
            (
                json!({"image_base64": b, "content_type": "image/png", "to": 7}),
                "to",
            ),
            (
                json!({"image_base64": b, "content_type": "image/png", "to": "@a:x\nevil → everyone"}),
                "to",
            ),
        ] {
            let err = format!("{:#}", super::parse_send_image(&req).unwrap_err());
            assert!(err.contains(why), "{req}: {err}");
        }
    }

    #[test]
    fn send_image_refuses_an_oversized_payload_before_decoding() {
        let huge = "A".repeat(super::MAX_IMAGE_BYTES / 3 * 4 + 8);
        let err =
            super::parse_send_image(&json!({"image_base64": huge, "content_type": "image/png"}))
                .unwrap_err();
        assert!(err.to_string().contains("larger than"), "{err}");
    }

    // ---- fetch_media type decision ----

    #[test]
    fn fetch_media_trusts_bytes_not_claims() {
        assert_eq!(
            super::fetch_media_type("text/plain", b"\x89PNG\r\n\x1a\nx").unwrap(),
            "image/png"
        );
        assert_eq!(
            super::fetch_media_type("image/png", b"%PDF-1.7 x").unwrap(),
            "application/pdf"
        );
        assert_eq!(
            super::fetch_media_type("text/csv", b"a,b\n1,2\n").unwrap(),
            "text/plain"
        );
        assert_eq!(
            super::fetch_media_type("", b"just a log line\n").unwrap(),
            "text/plain"
        );
    }

    #[test]
    fn fetch_media_refuses_what_it_does_not_serve() {
        for (claimed, data) in [
            ("application/zip", &b"PK\x03\x04zz"[..]),
            ("image/png", &b"<svg onload=x>"[..]),
            ("text/plain", &b"\xff\xfe\x00bad utf8 \xc3"[..]),
            ("application/octet-stream", &b"\x7fELF..."[..]),
            ("text/plain", &b""[..]),
        ] {
            assert!(
                super::fetch_media_type(claimed, data).is_err(),
                "{claimed} {data:?}"
            );
        }
        let big = vec![b'a'; super::MAX_FETCH_BYTES + 1];
        assert!(super::fetch_media_type("text/plain", &big).is_err());
    }

    // ---- `react` / `redact` (issue #220) ----------------------------------
    //
    // Parsing, key validation and the own-event rule are pure and tested
    // directly. The ops themselves are driven over the socket exactly like
    // `send`'s neighbors above, first against the offline client (failures
    // that happen before any Matrix request), then against `FakeHomeserver`
    // below: a logged-in client with one joined room, so the full path —
    // gating, resolution, the matrix-sdk call, the reply — runs for real.

    #[test]
    fn reaction_key_accepts_emoji_and_short_strings() {
        for key in ["🤖", "👍🏽", "🇺🇸", "❤️", "busy", "ok!", "x"] {
            validate_reaction_key(key).unwrap_or_else(|e| panic!("{key:?}: {e:#}"));
        }
        // Exactly at the limit is fine.
        validate_reaction_key(&"a".repeat(MAX_REACTION_KEY_BYTES)).unwrap();
    }

    #[test]
    fn reaction_key_refuses_empty_long_and_control_characters() {
        assert!(validate_reaction_key("").is_err());
        // 17 bytes of ASCII, and a 20-byte emoji sequence that is only a few
        // visible characters: the limit is bytes, not chars.
        assert!(validate_reaction_key(&"a".repeat(MAX_REACTION_KEY_BYTES + 1)).is_err());
        assert!(validate_reaction_key("🤖🤖🤖🤖🤖").is_err());
        assert!(validate_reaction_key("👨\u{200d}👩\u{200d}👧").is_err());
        for key in ["a\nb", "\t", "a\0", "\u{7f}", "\u{85}x", "\u{1b}[31m"] {
            let err = validate_reaction_key(key).unwrap_err();
            assert!(format!("{err:#}").contains("control"), "{key:?}: {err:#}");
        }
    }

    #[test]
    fn parse_react_reads_event_id_and_key() {
        let r =
            parse_react(&json!({"op": "react", "room": "!r:x", "event_id": "$abc", "key": "🤖"}))
                .unwrap();
        assert_eq!(r.event_id.as_str(), "$abc");
        assert_eq!(r.key, "🤖");
    }

    #[test]
    fn parse_react_refuses_missing_or_bad_fields() {
        let err = |req: Value| format!("{:#}", parse_react(&req).unwrap_err());
        assert!(err(json!({"key": "🤖"})).contains("requires `event_id`"));
        assert!(err(json!({"event_id": "abc", "key": "🤖"})).contains("not an event id"));
        assert!(err(json!({"event_id": "$abc"})).contains("requires `key`"));
        assert!(err(json!({"event_id": "$abc", "key": 7})).contains("requires `key`"));
        assert!(err(json!({"event_id": "$abc", "key": "a\nb"})).contains("control"));
    }

    #[test]
    fn parse_redact_reads_an_optional_reason() {
        let r = parse_redact(&json!({"event_id": "$abc"})).unwrap();
        assert_eq!(r.event_id.as_str(), "$abc");
        assert_eq!(r.reason, None);
        let r = parse_redact(&json!({"event_id": "$abc", "reason": null})).unwrap();
        assert_eq!(r.reason, None);
        let r = parse_redact(&json!({"event_id": "$abc", "reason": "done"})).unwrap();
        assert_eq!(r.reason.as_deref(), Some("done"));
        assert!(parse_redact(&json!({"event_id": "$abc", "reason": 1})).is_err());
        assert!(parse_redact(&json!({})).is_err());
    }

    #[test]
    fn ensure_own_reaction_accepts_only_the_daemons_own_reactions() {
        let own = matrix_sdk::ruma::user_id!("@bot:example.org");
        let reaction = |sender: &str| {
            json!({
                "type": "m.reaction", "sender": sender, "event_id": "$r",
                "content": {"m.relates_to": {
                    "rel_type": "m.annotation", "event_id": "$t", "key": "🤖",
                }},
            })
        };
        assert!(ensure_own_reaction(Some(&reaction("@bot:example.org")), Some(own)).is_ok());

        let mut own_state_reaction = reaction("@bot:example.org");
        own_state_reaction["state_key"] = json!("");
        let mut null_state_key = reaction("@bot:example.org");
        null_state_key["state_key"] = Value::Null;
        let mut untyped = reaction("@bot:example.org");
        untyped.as_object_mut().unwrap().remove("type");
        let mut unsent = reaction("@bot:example.org");
        unsent.as_object_mut().unwrap().remove("sender");
        let refused = [
            (
                Some(reaction("@alice:example.org")),
                Some(own),
                "another sender",
            ),
            // Same localpart, other server: not us.
            (
                Some(reaction("@bot:evil.example")),
                Some(own),
                "lookalike sender",
            ),
            (
                Some(
                    json!({"type": "m.room.message", "sender": "@bot:example.org",
                    "content": {"msgtype": "m.text", "body": "hi"}}),
                ),
                Some(own),
                "own message",
            ),
            (
                Some(
                    json!({"type": "m.room.name", "state_key": "", "sender": "@bot:example.org",
                    "content": {"name": "fleet"}}),
                ),
                Some(own),
                "own state event",
            ),
            (
                Some(
                    json!({"type": "m.room.encrypted", "sender": "@bot:example.org",
                    "content": {"algorithm": "m.megolm.v1.aes-sha2"}}),
                ),
                Some(own),
                "undecryptable own event",
            ),
            (
                Some(own_state_reaction),
                Some(own),
                "reaction type with a state_key",
            ),
            (Some(null_state_key), Some(own), "null state_key"),
            (Some(untyped), Some(own), "no type"),
            (Some(unsent), Some(own), "no sender"),
            (Some(json!("not an object")), Some(own), "not an object"),
            (None, Some(own), "unparseable event"),
            (Some(reaction("@bot:example.org")), None, "no own user id"),
        ];
        for (event, me, why) in refused {
            let err = ensure_own_reaction(event.as_ref(), me).unwrap_err();
            assert_eq!(format!("{err:#}"), NOT_OWN_REACTION, "{why}");
        }
    }

    #[tokio::test]
    async fn react_and_redact_require_hello_first() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        for op in ["react", "redact"] {
            send(
                &mut write,
                json!({"op": op, "room": "!r:x", "event_id": "$e", "key": "🤖"}),
            )
            .await;
            let reply = recv(&mut read).await;
            assert_eq!(reply["ok"], false);
            assert_eq!(reply["error"], "hello first");
        }
    }

    #[tokio::test]
    async fn react_and_redact_validate_before_resolving_the_room() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;
        for (req, expected) in [
            (
                json!({"op": "react", "room": "!nope:x", "event_id": "$e", "key": "way too long a key"}),
                "at most 16",
            ),
            (
                json!({"op": "react", "event_id": "$e", "key": "🤖"}),
                "`room` required for `react`",
            ),
            (
                json!({"op": "redact", "event_id": "$e"}),
                "`room` required for `redact`",
            ),
            (
                json!({"op": "redact", "room": "!nope:x"}),
                "redact requires `event_id`",
            ),
        ] {
            send(&mut write, req.clone()).await;
            let reply = recv(&mut read).await;
            assert_eq!(reply["ok"], false, "{req}");
            assert!(
                reply["error"].as_str().unwrap().contains(expected),
                "{req}: {reply}"
            );
        }
    }

    #[tokio::test]
    async fn react_and_redact_report_an_unknown_room() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;
        for req in [
            json!({"op": "react", "room": "!nope:x", "event_id": "$e", "key": "🤖"}),
            json!({"op": "redact", "room": "!nope:x", "event_id": "$e"}),
        ] {
            send(&mut write, req.clone()).await;
            let reply = recv(&mut read).await;
            assert_eq!(reply["ok"], false, "{req}");
            assert!(
                reply["error"]
                    .as_str()
                    .unwrap()
                    .contains("no joined room matching"),
                "{req}: {reply}"
            );
        }
    }

    #[tokio::test]
    async fn reactions_requires_hello_first() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "reactions", "room": "!r:x", "event_id": "$e"}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["error"], "hello first");
    }

    #[tokio::test]
    async fn reactions_validates_before_resolving_the_room() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        recv(&mut read).await;
        for (req, expected) in [
            (
                json!({"op": "reactions", "room": "!nope:x"}),
                "reactions requires `event_id`",
            ),
            (
                json!({"op": "reactions", "event_id": "$e"}),
                "`room` required for `reactions`",
            ),
            (
                json!({"op": "reactions", "room": "!nope:x", "event_id": "$e", "limit": "5"}),
                "`limit` must be a non-negative integer",
            ),
            (
                json!({"op": "reactions", "room": "!nope:x", "event_id": "$e", "key": 1}),
                "`key` must be a string",
            ),
            (
                json!({"op": "reactions", "room": "!nope:x", "event_id": "$e", "key": ""}),
                "must not be empty",
            ),
            (
                json!({"op": "reactions", "room": "!nope:x", "event_id": "$e"}),
                "no joined room matching",
            ),
        ] {
            send(&mut write, req.clone()).await;
            let reply = recv(&mut read).await;
            assert_eq!(reply["ok"], false, "{req}");
            assert!(
                reply["error"].as_str().unwrap().contains(expected),
                "{req}: {reply}"
            );
        }
    }

    /// A minimal stand-in for a homeserver: plain HTTP/1.1 on a loopback
    /// port (this is the daemon's *outbound* Matrix client talking to its
    /// homeserver — the agent socket stays AF_UNIX, D8), one request per
    /// connection, canned client-server API answers for the handful of
    /// endpoints `react`/`redact` touch, and a log of every request so a
    /// test can assert what actually went over the wire.
    #[derive(Clone)]
    struct FakeHomeserver {
        url: String,
        requests: Arc<std::sync::Mutex<Vec<FakeRequest>>>,
        /// When set, /sync and /messages each serve this one event in FAKE_ROOM.
        latest_event: Arc<std::sync::Mutex<Option<Value>>>,
        /// #303: the room state a `with_space` homeserver keeps; `None` for
        /// every other test, which gets the canned `fake_route` answers only.
        space: Option<Arc<std::sync::Mutex<FakeSpaceState>>>,
        /// #388: set by `with_files`; `None` for every other test.
        files: Arc<std::sync::Mutex<Option<FakeFiles>>>,
        /// #396: rooms are encrypted unless a test clears this before
        /// `logged_in_client`. (`with_space` rooms follow their own state.)
        encrypted: Arc<AtomicBool>,
        /// #396: the daemon's client, which holds the megolm keys needed to
        /// read back what it sent.
        client: Arc<std::sync::Mutex<Option<Client>>>,
    }

    /// #388: what a homeserver keeps for `send_file`/`fetch_file`: the
    /// uploaded media and the events sent, so both can be read back.
    #[derive(Default)]
    struct FakeFiles {
        media: Vec<Vec<u8>>,
        /// `(event id, type, content)`, oldest first.
        events: Vec<(String, String, Value)>,
    }

    impl FakeFiles {
        fn event(id: &str, kind: &str, content: &Value) -> Value {
            json!({
                "type": kind, "room_id": FAKE_ROOM, "sender": FAKE_BOT,
                "event_id": id, "origin_server_ts": 10, "content": content,
            })
        }

        /// The answer, as raw bytes, for the endpoints this state backs.
        fn route(&mut self, method: &str, path: &str, raw: &[u8]) -> Option<(u16, Vec<u8>)> {
            let ok = |v: Value| Some((200, v.to_string().into_bytes()));
            if method == "POST" && path == "/_matrix/media/v3/upload" {
                self.media.push(raw.to_vec());
                let n = self.media.len() - 1;
                return ok(json!({"content_uri": format!("mxc://example.org/{n}")}));
            }
            let download = "/_matrix/client/v1/media/download/example.org/";
            if let Some(n) = path.strip_prefix(download) {
                return Some((200, self.media.get(n.parse::<usize>().ok()?)?.clone()));
            }
            if path == "/_matrix/client/v3/keys/claim" {
                return ok(json!({"one_time_keys": {}}));
            }
            if path.starts_with("/_matrix/client/v3/sendToDevice/") {
                return ok(json!({}));
            }
            let rest = path.strip_prefix(&format!("/_matrix/client/v3/rooms/{FAKE_ROOM}/"))?;
            if let Some(send) = rest.strip_prefix("send/") {
                let kind = send.split('/').next()?.to_owned();
                let id = format!("$sent-{}", self.events.len());
                let content = serde_json::from_slice(raw).ok()?;
                self.events.push((id.clone(), kind, content));
                return ok(json!({"event_id": id}));
            }
            if rest == "messages" {
                let chunk: Vec<Value> = self
                    .events
                    .iter()
                    .rev()
                    .map(|(id, kind, content)| Self::event(id, kind, content))
                    .collect();
                return ok(json!({"start": "t1", "chunk": chunk}));
            }
            let id = rest.strip_prefix("event/")?;
            let (id, kind, content) = self.events.iter().find(|e| e.0 == id)?;
            ok(Self::event(id, kind, content))
        }
    }

    #[derive(Clone, Debug)]
    struct FakeRequest {
        method: String,
        /// Percent-decoded, without the query string.
        path: String,
        /// The raw query string, without the `?`.
        query: String,
        body: Value,
        /// #396: it arrived as `m.room.encrypted`; `path` and `body` hold
        /// the decrypted event type and content.
        encrypted: bool,
    }

    /// #299: a text send the homeserver has received and not yet answered.
    /// The test holding it decides when the daemon hears back, and what.
    struct HeldSend {
        request: FakeRequest,
        answer: tokio::sync::oneshot::Sender<(u16, Value)>,
    }

    impl HeldSend {
        /// Accept the event as `event_id`; returns what the daemon submitted.
        fn accept(self, event_id: &str) -> FakeRequest {
            let _ = self.answer.send((200, json!({"event_id": event_id})));
            self.request
        }

        /// Refuse the event; returns what the daemon submitted.
        fn refuse(self) -> FakeRequest {
            let refusal = json!({"errcode": "M_FORBIDDEN", "error": "not allowed"});
            let _ = self.answer.send((403, refusal));
            self.request
        }
    }

    const FAKE_ROOM: &str = "!room:example.org";
    /// #299: a second joined room, for a homeserver started with
    /// `FakeHomeserver::with_held_text_sends`.
    const FAKE_OTHER_ROOM: &str = "!other:example.org";
    const FAKE_BOT: &str = "@bot:example.org";
    /// Events `GET /event` knows, by who sent them and what they are — see
    /// `fake_event`.
    const FAKE_OWN_REACTION: &str = "$own-reaction";
    const FAKE_OTHER_REACTION: &str = "$alice-reaction";
    const FAKE_OWN_MESSAGE: &str = "$own-message";
    const FAKE_OTHER_EVENT: &str = "$alice-message";
    const FAKE_OWN_STATE: &str = "$own-room-name";

    /// The event `GET /event/{event_id}` answers with, if any.
    fn fake_event(event_id: &str) -> Option<Value> {
        let reaction = json!({"m.relates_to": {
            "rel_type": "m.annotation", "event_id": FAKE_OTHER_EVENT, "key": "🤖",
        }});
        let message = json!({"msgtype": "m.text", "body": "hi"});
        let (kind, sender, state_key, content) = match event_id {
            FAKE_OWN_REACTION => ("m.reaction", FAKE_BOT, None, reaction),
            FAKE_OTHER_REACTION => ("m.reaction", "@alice:example.org", None, reaction),
            FAKE_OWN_MESSAGE => ("m.room.message", FAKE_BOT, None, message),
            FAKE_OTHER_EVENT => ("m.room.message", "@alice:example.org", None, message),
            FAKE_OWN_STATE => ("m.room.name", FAKE_BOT, Some(""), json!({"name": "fleet"})),
            _ => return None,
        };
        let mut event = json!({
            "type": kind, "room_id": FAKE_ROOM, "sender": sender,
            "event_id": event_id, "origin_server_ts": 3, "content": content,
        });
        if let Some(state_key) = state_key {
            event["state_key"] = json!(state_key);
        }
        Some(event)
    }
    const FAKE_REACTION_ID: &str = "$new-reaction";
    /// #277: what `PUT /send/m.room.message/` answers for the text event and
    /// for the voice reply after it, and the media URI `POST /upload` returns.
    const FAKE_TEXT_ID: &str = "$text-message";
    const FAKE_AUDIO_ID: &str = "$audio-message";
    const FAKE_MXC: &str = "mxc://example.org/tts-audio";

    /// A later message in `fake_messages`, from someone else.
    const FAKE_LATER_EVENT: &str = "$bob-message";

    /// The room's recent history as `/messages` returns it, newest first
    /// (#252, #465): two readable messages, and between them a message and a
    /// reaction nobody shared the key for.
    fn fake_messages() -> Value {
        let sealed = json!({
            "algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "AwgAEhAAAAAAAAAAAA",
            "session_id": "unknown-session", "sender_key": "unknown-key",
            "device_id": "FRANKDEVICE",
        });
        let mut sealed_reaction = sealed.clone();
        sealed_reaction["m.relates_to"] =
            json!({"rel_type": "m.annotation", "event_id": FAKE_OTHER_EVENT});
        json!({
            "start": "t2", "end": "t0",
            "chunk": [
                {
                    "type": "m.room.message", "room_id": FAKE_ROOM,
                    "sender": "@bob:example.org", "event_id": FAKE_LATER_EVENT,
                    "origin_server_ts": 8,
                    "content": {"msgtype": "m.text", "body": "hello back"},
                },
                {
                    "type": "m.room.encrypted", "room_id": FAKE_ROOM,
                    "sender": "@frank:example.org", "event_id": "$sealed-reaction",
                    "origin_server_ts": 7, "content": sealed_reaction,
                },
                {
                    "type": "m.room.encrypted", "room_id": FAKE_ROOM,
                    "sender": "@frank:example.org", "event_id": "$sealed-message",
                    "origin_server_ts": 6, "content": sealed,
                },
                {
                    "type": "m.room.message", "room_id": FAKE_ROOM,
                    "sender": "@alice:example.org", "event_id": FAKE_OTHER_EVENT,
                    "origin_server_ts": 5, "content": {"msgtype": "m.text", "body": "hi"},
                },
            ],
        })
    }

    /// An annotation of `FAKE_OTHER_EVENT` as the relations API returns it.
    fn annotation(event_id: &str, sender: &str, key: &str, ts: u64) -> Value {
        json!({
            "type": "m.reaction", "room_id": FAKE_ROOM, "sender": sender,
            "event_id": event_id, "origin_server_ts": ts,
            "content": {"m.relates_to": {
                "rel_type": "m.annotation", "event_id": FAKE_OTHER_EVENT, "key": key,
            }},
        })
    }

    /// The relations API's two pages of annotations on `FAKE_OTHER_EVENT`
    /// (#252): the first holds plain reactions, a redacted one and an encrypted
    /// one nobody shared the key for; the second, behind `from=page2`, holds
    /// one more reaction and a repeat of one from the first page.
    fn fake_annotations(query: &str) -> Value {
        if query.split('&').any(|kv| kv == "from=page2") {
            return json!({"chunk": [
                annotation("$dave-claim", "@dave:example.org", "🤖", 10),
                annotation("$alice-claim", "@alice:example.org", "🤖", 20),
            ]});
        }
        let mut redacted = annotation("$gone", "@erin:example.org", "🤖", 5);
        redacted["content"] = json!({});
        redacted["unsigned"] = json!({"redacted_because": {"type": "m.room.redaction"}});
        let encrypted = json!({
            "type": "m.room.encrypted", "room_id": FAKE_ROOM, "sender": "@frank:example.org",
            "event_id": "$sealed", "origin_server_ts": 1,
            "content": {
                "algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "AwgAEhAAAAAAAAAAAA",
                "session_id": "unknown-session", "sender_key": "unknown-key",
                "device_id": "FRANKDEVICE",
                "m.relates_to": {"rel_type": "m.annotation", "event_id": FAKE_OTHER_EVENT},
            },
        });
        json!({
            "chunk": [
                annotation("$alice-claim", "@alice:example.org", "🤖", 20),
                annotation("$bob-claim", "@bob:example.org", "🤖", 10),
                annotation("$carol-ack", "@carol:example.org", "👍", 15),
                redacted,
                encrypted,
            ],
            "next_batch": "page2",
        })
    }

    /// Ten 99-entry pages leave room for ten more annotations. The only
    /// claims are #1000 and (if present) #1001, which would sort first.
    fn many_annotations(target: &str, query: &str) -> Value {
        let number = |prefix: &str| {
            query
                .split('&')
                .find_map(|kv| kv.strip_prefix(prefix))?
                .parse::<usize>()
                .ok()
        };
        let start = number("from=").unwrap_or(0);
        let total = if target == "$exact" { 1000 } else { 1001 };
        let count = if target == "$oversized" {
            99 // Ignore the requested limit, even on the last page.
        } else {
            number("limit=").unwrap().min(99)
        };
        let end = (start + count).min(total);
        let chunk: Vec<_> = (start + 1..=end)
            .map(|n| {
                let (key, ts) = match n {
                    1000 => ("🤖", 20),
                    1001 => ("🤖", 10),
                    _ => ("👍", 1),
                };
                let mut event = reaction(&format!("$r{n}"), target, key, ts);
                event["room_id"] = json!(FAKE_ROOM);
                event
            })
            .collect();
        let mut page = json!({"chunk": chunk});
        if end < total {
            page["next_batch"] = json!(end.to_string());
        }
        page
    }

    fn percent_decode(s: &str) -> String {
        let bytes = s.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' && i + 2 < bytes.len() {
                if let Ok(b) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                    out.push(b);
                    i += 3;
                    continue;
                }
            }
            out.push(bytes[i]);
            i += 1;
        }
        String::from_utf8(out).expect("utf-8 path")
    }

    /// The canned answer to one request. `rooms` are the rooms the daemon has
    /// joined: `/sync` reports each, and each answers the per-room endpoints.
    fn fake_route(
        rooms: &[&str],
        method: &str,
        path: &str,
        query: &str,
        body: &Value,
        latest_event: Option<&Value>,
        encrypted: bool,
    ) -> (u16, Value) {
        let not_found = json!({"errcode": "M_NOT_FOUND", "error": "not found"});
        let room_prefix = rooms
            .iter()
            .map(|room| format!("/_matrix/client/v3/rooms/{room}/"))
            .find(|prefix| path.starts_with(prefix))
            .unwrap_or_default();
        let target = path
            .strip_prefix(&format!("/_matrix/client/v1/rooms/{FAKE_ROOM}/relations/"))
            .and_then(|rest| rest.strip_suffix("/m.annotation"));
        match (method, target) {
            ("GET", Some(FAKE_OTHER_EVENT)) => return (200, fake_annotations(query)),
            ("GET", Some(id @ ("$more" | "$exact" | "$oversized"))) => {
                return (200, many_annotations(id, query));
            }
            _ => {}
        }
        match (method, path) {
            ("GET", "/_matrix/client/versions") => (
                200,
                json!({"versions": ["v1.1", "v1.11"], "unstable_features": {}}),
            ),
            ("POST", "/_matrix/client/v3/keys/upload") => (
                200,
                json!({"one_time_key_counts": {"signed_curve25519": 50}}),
            ),
            // The bot is named (with no devices), or matrix-sdk waits seconds
            // for its keys before every encrypted send.
            ("POST", "/_matrix/client/v3/keys/query") => {
                (200, json!({"device_keys": {(FAKE_BOT): {}}}))
            }
            // What sharing a megolm key with a one-member room touches.
            ("POST", "/_matrix/client/v3/keys/claim") => (200, json!({"one_time_keys": {}})),
            ("PUT", p) if p.starts_with("/_matrix/client/v3/sendToDevice/") => (200, json!({})),
            // #277: a TTS voice reply is uploaded before it is sent, and
            // matrix-sdk asks the server's upload limit first.
            ("GET", "/_matrix/client/v1/media/config") => {
                (200, json!({"m.upload.size": 50 * 1024 * 1024}))
            }
            ("POST", "/_matrix/media/v3/upload") => (200, json!({"content_uri": FAKE_MXC})),
            ("GET", "/_matrix/client/v3/sync") => {
                let mut join = serde_json::Map::new();
                for (n, room) in rooms.iter().enumerate() {
                    // Event ids are unique across rooms; the first room keeps
                    // the bare ones.
                    let suffix = if n == 0 {
                        String::new()
                    } else {
                        format!("-{n}")
                    };
                    let mut entry = json!({
                            "state": {"events": [
                                {
                                    "type": "m.room.create", "state_key": "",
                                    "sender": FAKE_BOT, "event_id": format!("$create{suffix}"),
                                    "origin_server_ts": 1,
                                    "content": {"room_version": "10", "creator": FAKE_BOT},
                                },
                                {
                                    "type": "m.room.member", "state_key": FAKE_BOT,
                                    "sender": FAKE_BOT, "event_id": format!("$join{suffix}"),
                                    "origin_server_ts": 2,
                                    "content": {"membership": "join"},
                                },
                            ]},
                            "timeline": {"events": [], "limited": false},
                    });
                    if encrypted {
                        entry["state"]["events"]
                            .as_array_mut()
                            .expect("events array")
                            .push(json!({
                                "type": "m.room.encryption", "state_key": "",
                                "sender": FAKE_BOT, "event_id": format!("$encryption{suffix}"),
                                "origin_server_ts": 2,
                                "content": {"algorithm": "m.megolm.v1.aes-sha2"},
                            }));
                    }
                    // #524: only this room gets a summary, so `status` has one
                    // cached member count to report and one room without any.
                    if *room == FAKE_OTHER_ROOM {
                        entry["summary"] = json!({"m.joined_member_count": 3});
                    }
                    join.insert((*room).to_owned(), entry);
                }
                let mut sync = json!({"next_batch": "s1", "rooms": {"join": join}});
                if let Some(event) = latest_event {
                    sync["rooms"]["join"][FAKE_ROOM]["timeline"]["events"] = json!([event]);
                    sync["next_batch"] = event["event_id"].clone();
                }
                (200, sync)
            }
            (m, p) if !room_prefix.is_empty() && p.starts_with(&room_prefix) => {
                let rest = &p[room_prefix.len()..];
                if m == "GET" && rest.starts_with("state/m.room.encryption") && encrypted {
                    (200, json!({"algorithm": "m.megolm.v1.aes-sha2"}))
                } else if m == "GET" && rest == "members" {
                    let room = &room_prefix["/_matrix/client/v3/rooms/".len()..];
                    (
                        200,
                        json!({"chunk": [{
                            "type": "m.room.member", "state_key": FAKE_BOT, "sender": FAKE_BOT,
                            "room_id": room.trim_end_matches('/'), "event_id": "$join",
                            "origin_server_ts": 2, "content": {"membership": "join"},
                        }]}),
                    )
                } else if m == "PUT" && rest.starts_with("send/m.reaction/") {
                    (200, json!({"event_id": FAKE_REACTION_ID}))
                } else if m == "PUT" && rest.starts_with("send/m.room.message/") {
                    // #277: a voice reply (an `m.audio` with the TTS marker)
                    // and the text event before it get distinct ids.
                    if body["msgtype"] == "m.audio" {
                        (200, json!({"event_id": FAKE_AUDIO_ID}))
                    } else {
                        (200, json!({"event_id": FAKE_TEXT_ID}))
                    }
                } else if m == "PUT" && rest.starts_with("redact/") {
                    (200, json!({"event_id": "$redaction"}))
                } else if m == "GET" && rest == "messages" {
                    if let Some(event) = latest_event
                        .filter(|_| p == format!("/_matrix/client/v3/rooms/{FAKE_ROOM}/messages"))
                    {
                        (200, json!({"start": "t1", "chunk": [event]}))
                    } else {
                        (200, fake_messages())
                    }
                } else if m == "GET" && rest.starts_with("event/") {
                    match fake_event(&rest["event/".len()..]) {
                        Some(event) => (200, event),
                        None => (404, not_found),
                    }
                } else {
                    (404, not_found)
                }
            }
            _ => (
                404,
                json!({"errcode": "M_UNRECOGNIZED", "error": "unrecognized"}),
            ),
        }
    }

    /// #303: the Space a `with_space` homeserver starts joined to, and the id
    /// it gives the one room `createRoom` makes.
    const FAKE_SPACE: &str = "!space:example.org";
    const FAKE_CHILD: &str = "!child:example.org";

    /// What a homeserver has to remember for `create_room` with a `parent`
    /// (#303): the state it accepted, so a later sync hands it back and a
    /// test can assert which half of a Space link exists, plus the failures a
    /// test asks for.
    #[derive(Default)]
    struct FakeSpaceState {
        /// Refuse `createRoom` itself.
        fail_create: bool,
        /// How many `m.space.parent` writes (the second half of a link) to
        /// refuse before accepting one.
        fail_parent_writes: usize,
        /// #779: how many syncs hand out the room `createRoom` makes before
        /// one carries its `m.room.name`. `usize::MAX` never sends the name.
        unnamed_syncs: usize,
        /// How many syncs have handed that room out without its name so far.
        unnamed_syncs_served: usize,
        /// Accepted state: `(room, type, state_key)` to `(event id, content)`.
        state: std::collections::BTreeMap<(String, String, String), (String, Value)>,
        next_event: usize,
    }

    impl FakeSpaceState {
        /// Joined to `FAKE_SPACE` and nothing else.
        fn new() -> Self {
            let mut this = Self::default();
            this.put(
                FAKE_SPACE,
                "m.room.create",
                "",
                json!({"room_version": "10", "creator": FAKE_BOT, "type": "m.space"}),
            );
            this.put(
                FAKE_SPACE,
                "m.room.member",
                FAKE_BOT,
                json!({"membership": "join"}),
            );
            this
        }

        fn put(&mut self, room: &str, kind: &str, key: &str, content: Value) -> String {
            self.next_event += 1;
            let event_id = format!("$state-{}", self.next_event);
            self.state.insert(
                (room.to_owned(), kind.to_owned(), key.to_owned()),
                (event_id.clone(), content),
            );
            event_id
        }

        fn content(&self, room: &str, kind: &str, key: &str) -> Option<&Value> {
            self.state
                .get(&(room.to_owned(), kind.to_owned(), key.to_owned()))
                .map(|(_, content)| content)
        }

        /// Every joined room with all of its state, as a sync returns it,
        /// less the new room's name while `unnamed_syncs` holds it back.
        /// `next_batch` moves whenever the state does, and with each sync
        /// that holds the name back: the SDK discards a response whose token
        /// it has already seen.
        fn sync(&mut self) -> Value {
            let unnamed = self.content(FAKE_CHILD, "m.room.create", "").is_some()
                && self.unnamed_syncs_served < self.unnamed_syncs;
            let next_batch = format!("s{}-{}", self.next_event, self.unnamed_syncs_served);
            self.unnamed_syncs_served += usize::from(unnamed);
            let mut join = serde_json::Map::new();
            for ((room, kind, key), (event_id, content)) in &self.state {
                if unnamed && room == FAKE_CHILD && kind == "m.room.name" {
                    continue;
                }
                let entry = join.entry(room.clone()).or_insert_with(|| {
                    json!({
                        "state": {"events": []},
                        "timeline": {"events": [], "limited": false},
                    })
                });
                entry["state"]["events"]
                    .as_array_mut()
                    .expect("events array")
                    .push(json!({
                        "type": kind, "state_key": key, "sender": FAKE_BOT,
                        "event_id": event_id, "origin_server_ts": 1, "content": content,
                    }));
            }
            json!({
                "next_batch": next_batch,
                "rooms": {"join": join},
            })
        }

        /// The answer for the endpoints this state backs (`createRoom`,
        /// `sync`, and reading or writing one state event); `None` leaves the
        /// request to `fake_route`.
        fn route(&mut self, method: &str, path: &str, body: &Value) -> Option<(u16, Value)> {
            const ROOMS: &str = "/_matrix/client/v3/rooms/";
            let refused = |what: &str| {
                Some((
                    500,
                    json!({"errcode": "M_UNKNOWN", "error": format!("{what} refused")}),
                ))
            };
            match (method, path) {
                ("GET", "/_matrix/client/v3/sync") => Some((200, self.sync())),
                ("POST", "/_matrix/client/v3/createRoom") => {
                    if self.fail_create {
                        return refused("createRoom");
                    }
                    let mut create = json!({"room_version": "10", "creator": FAKE_BOT});
                    if let Some(room_type) = body.pointer("/creation_content/type") {
                        create["type"] = room_type.clone();
                    }
                    self.put(FAKE_CHILD, "m.room.create", "", create);
                    self.put(
                        FAKE_CHILD,
                        "m.room.member",
                        FAKE_BOT,
                        json!({"membership": "join"}),
                    );
                    if let Some(events) = body["initial_state"].as_array() {
                        for event in events {
                            self.put(
                                FAKE_CHILD,
                                event["type"].as_str().expect("initial state event type"),
                                event["state_key"].as_str().unwrap_or_default(),
                                event["content"].clone(),
                            );
                        }
                    }
                    self.put(FAKE_CHILD, "m.room.name", "", json!({"name": body["name"]}));
                    Some((200, json!({"room_id": FAKE_CHILD})))
                }
                (_, p) if p.starts_with(ROOMS) => {
                    let (room, rest) = p[ROOMS.len()..].split_once('/')?;
                    match (method, rest) {
                        ("GET", "members") => return Some((200, json!({"chunk": []}))),
                        ("POST", "invite" | "leave" | "forget") => return Some((200, json!({}))),
                        _ => {}
                    }
                    let state = rest.strip_prefix("state/")?;
                    let (kind, key) = state.split_once('/').unwrap_or((state, ""));
                    match method {
                        "GET" => Some(match self.content(room, kind, key) {
                            Some(content) => (200, content.clone()),
                            None => (404, json!({"errcode": "M_NOT_FOUND", "error": "not found"})),
                        }),
                        "PUT" if kind == "m.space.parent" && self.fail_parent_writes > 0 => {
                            self.fail_parent_writes -= 1;
                            refused("m.space.parent")
                        }
                        "PUT" => {
                            let event_id = self.put(room, kind, key, body.clone());
                            Some((200, json!({"event_id": event_id})))
                        }
                        _ => None,
                    }
                }
                _ => None,
            }
        }
    }

    impl FakeHomeserver {
        async fn start() -> Self {
            Self::with_text_send_barrier(None).await
        }

        async fn with_text_send_barrier(barrier: Option<Arc<tokio::sync::Barrier>>) -> Self {
            Self::serving(&[FAKE_ROOM], barrier, None, None).await
        }

        /// #303: a homeserver that keeps room state (`FakeSpaceState`), so
        /// `create_room` and `add_to_space` run against it end to end.
        async fn with_space(state: FakeSpaceState) -> Self {
            let space = Arc::new(std::sync::Mutex::new(state));
            Self::serving(&[FAKE_ROOM], None, None, Some(space)).await
        }

        /// #299: a homeserver that answers no text send by itself. Each one
        /// arrives on the returned channel as a [`HeldSend`] and stays open
        /// until the test answers it, so a test can keep one send in flight
        /// while it starts another. The daemon has joined `FAKE_ROOM` and
        /// `FAKE_OTHER_ROOM`.
        async fn with_held_text_sends() -> (Self, mpsc::UnboundedReceiver<HeldSend>) {
            let (held, sends) = mpsc::unbounded_channel();
            let hs = Self::serving(&[FAKE_ROOM, FAKE_OTHER_ROOM], None, Some(held), None).await;
            (hs, sends)
        }

        async fn serving(
            rooms: &'static [&'static str],
            barrier: Option<Arc<tokio::sync::Barrier>>,
            held: Option<mpsc::UnboundedSender<HeldSend>>,
            space: Option<Arc<std::sync::Mutex<FakeSpaceState>>>,
        ) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind loopback");
            let url = format!("http://{}", listener.local_addr().unwrap());
            let hs = Self {
                url,
                requests: Default::default(),
                latest_event: Default::default(),
                space,
                files: Default::default(),
                encrypted: Arc::new(AtomicBool::new(true)),
                client: Default::default(),
            };
            let server = hs.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let server = server.clone();
                    let barrier = barrier.clone();
                    let held = held.clone();
                    tokio::spawn(async move {
                        let _ = server.serve_one(stream, rooms, barrier, held).await;
                    });
                }
            });
            hs
        }

        /// #396: a homeserver whose rooms are not encrypted.
        async fn unencrypted() -> Self {
            let hs = Self::start().await;
            hs.encrypted.store(false, Ordering::SeqCst);
            hs
        }

        /// #388: a homeserver that stores media and sent events.
        async fn with_files() -> Self {
            let hs = Self::start().await;
            *hs.files.lock().unwrap() = Some(FakeFiles::default());
            hs
        }

        /// #396: the type and content of an `m.room.encrypted` send, read
        /// with the daemon's own keys, so tests can assert on what was said.
        async fn decrypt_send(&self, path: &str, content: &Value) -> Option<(String, Value)> {
            let (room, _) = path
                .strip_prefix("/_matrix/client/v3/rooms/")?
                .split_once("/send/m.room.encrypted/")?;
            let client = self.client.lock().unwrap().clone()?;
            let room = client.get_room(<&RoomId>::try_from(room).ok()?)?;
            let event = serde_json::from_value(json!({
                "type": "m.room.encrypted", "sender": FAKE_BOT, "event_id": "$wire",
                "origin_server_ts": 10, "content": content,
            }))
            .expect("encrypted event");
            let decrypted = room.decrypt_event(&event, None).await.expect("decrypt");
            let plain: Value =
                serde_json::from_str(decrypted.raw().json().get()).expect("event json");
            Some((plain["type"].as_str()?.to_owned(), plain["content"].clone()))
        }

        /// The content of one state event a `with_space` homeserver accepted.
        fn space_state(&self, room: &str, kind: &str, key: &str) -> Option<Value> {
            let space = self.space.as_ref().expect("a `with_space` homeserver");
            space.lock().unwrap().content(room, kind, key).cloned()
        }

        /// #779: how many syncs a `with_space` homeserver has answered with
        /// the new room but not its name.
        fn unnamed_syncs_served(&self) -> usize {
            let space = self.space.as_ref().expect("a `with_space` homeserver");
            space.lock().unwrap().unnamed_syncs_served
        }

        /// The new room as the daemon's own client holds it.
        fn daemon_child_room(&self) -> Room {
            let client = self.client.lock().unwrap().clone().expect("a client");
            let child = <&RoomId>::try_from(FAKE_CHILD).expect("room id");
            client.get_room(child).expect("the daemon knows the room")
        }

        async fn serve_one(
            &self,
            stream: tokio::net::TcpStream,
            rooms: &[&str],
            barrier: Option<Arc<tokio::sync::Barrier>>,
            held: Option<mpsc::UnboundedSender<HeldSend>>,
        ) -> std::io::Result<()> {
            use tokio::io::AsyncReadExt;
            let mut stream = BufReader::new(stream);
            let mut request_line = String::new();
            stream.read_line(&mut request_line).await?;
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or("").to_owned();
            let target = parts.next().unwrap_or("");
            let (path, query) = target.split_once('?').unwrap_or((target, ""));
            let path = percent_decode(path);
            let query = query.to_owned();
            let mut content_length = 0usize;
            loop {
                let mut header = String::new();
                stream.read_line(&mut header).await?;
                let header = header.trim_end();
                if header.is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        content_length = value.trim().parse().unwrap_or(0);
                    }
                }
            }
            let mut body = vec![0; content_length];
            stream.read_exact(&mut body).await?;
            let filed = self
                .files
                .lock()
                .unwrap()
                .as_mut()
                .and_then(|files| files.route(&method, &path, &body));
            let mut path = path;
            let mut body_json = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let mut encrypted = false;
            if let Some((kind, content)) = self.decrypt_send(&path, &body_json).await {
                path = path.replace("/send/m.room.encrypted/", &format!("/send/{kind}/"));
                body_json = content;
                encrypted = true;
            }
            if let Some((status, reply)) = filed {
                self.requests.lock().unwrap().push(FakeRequest {
                    method,
                    path,
                    query,
                    body: body_json,
                    encrypted,
                });
                let head = format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n",
                    reply.len()
                );
                stream.get_mut().write_all(head.as_bytes()).await?;
                stream.get_mut().write_all(&reply).await?;
                return stream.get_mut().shutdown().await;
            }
            let body = body_json;
            let stateful = match &self.space {
                Some(space) => space.lock().unwrap().route(&method, &path, &body),
                None => None,
            };
            let (mut status, mut reply) = stateful.unwrap_or_else(|| {
                fake_route(
                    rooms,
                    &method,
                    &path,
                    &query,
                    &body,
                    self.latest_event.lock().unwrap().as_ref(),
                    self.encrypted.load(Ordering::SeqCst),
                )
            });
            let request = FakeRequest {
                method,
                path,
                query,
                body,
                encrypted,
            };
            self.requests.lock().unwrap().push(request.clone());
            if let Some(barrier) = barrier {
                if reply["event_id"] == FAKE_TEXT_ID {
                    barrier.wait().await; // The text request has arrived.
                    barrier.wait().await; // The test has recorded the next inbound turn.
                }
            }
            if let Some(held) = held {
                if reply["event_id"] == FAKE_TEXT_ID {
                    let (answer, answered) = tokio::sync::oneshot::channel();
                    let _ = held.send(HeldSend { request, answer });
                    // A test that drops the send unanswered gets the canned reply.
                    if let Ok(chosen) = answered.await {
                        (status, reply) = chosen;
                    }
                }
            }
            let reply = reply.to_string();
            let response = format!(
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            stream.get_mut().write_all(response.as_bytes()).await?;
            stream.get_mut().shutdown().await
        }

        /// A client logged in as `FAKE_BOT` that has synced once, so
        /// `FAKE_ROOM` is a joined room `resolve_room` can find.
        ///
        /// Against a `with_space` homeserver (#303) the joined room is
        /// `FAKE_SPACE` instead, and the client keeps syncing in the
        /// background as the daemon's sync loop does. `create_room` waits
        /// for the new room's name to arrive via sync (#58).
        async fn logged_in_client(&self) -> Client {
            let client = Client::builder()
                .homeserver_url(&self.url)
                .request_config(matrix_sdk::config::RequestConfig::new().disable_retry())
                .build()
                .await
                .expect("client");
            let session: matrix_sdk::authentication::matrix::MatrixSession =
                serde_json::from_value(json!({
                    "user_id": FAKE_BOT,
                    "device_id": "BOTDEVICE",
                    "access_token": "token",
                }))
                .expect("session json");
            client.restore_session(session).await.expect("restore");
            client
                .sync_once(matrix_sdk::config::SyncSettings::default())
                .await
                .expect("sync once");
            *self.client.lock().unwrap() = Some(client.clone());
            if self.space.is_some() {
                let syncing = client.clone();
                tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        let _ = syncing
                            .sync_once(matrix_sdk::config::SyncSettings::default())
                            .await;
                    }
                });
            }
            client
        }

        fn requests_matching(&self, method: &str, path_contains: &str) -> Vec<FakeRequest> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|r| r.method == method && r.path.contains(path_contains))
                .cloned()
                .collect()
        }
    }

    /// `spawn_conn` against a `FakeHomeserver`-backed client, already past
    /// `hello` as `writer_agent`.
    async fn spawn_live_conn(
        hs: &FakeHomeserver,
    ) -> (
        tokio::net::unix::OwnedWriteHalf,
        BufReader<tokio::net::unix::OwnedReadHalf>,
    ) {
        spawn_live_conn_with(
            hs,
            Registry::new(
                vec!["writer_agent".to_owned()],
                Mailbox::open_in_memory().expect("in-memory mailbox for tests"),
            ),
        )
        .await
    }

    /// [`spawn_live_conn`] with a caller-built `Registry`, for tests that
    /// need a registry carrying something set after construction (the
    /// synthesizer, #277).
    async fn spawn_live_conn_with(
        hs: &FakeHomeserver,
        registry: Arc<Registry>,
    ) -> (
        tokio::net::unix::OwnedWriteHalf,
        BufReader<tokio::net::unix::OwnedReadHalf>,
    ) {
        let (server, client_side) = UnixStream::pair().expect("socketpair");
        let client = hs.logged_in_client().await;
        tokio::spawn(async move {
            let _ = handle_conn(server, client, registry).await;
        });
        let (read_half, mut write) = client_side.into_split();
        let mut read = BufReader::new(read_half);
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        let hello = recv(&mut read).await;
        assert_eq!(hello["ok"], true, "{hello}");
        assert_eq!(hello["user_id"], FAKE_BOT);
        (write, read)
    }

    /// #629, #646: malformed fields must fail before any room lookup on
    /// the homeserver, attachment upload, or Space change.
    fn assert_no_room_requests(hs: &FakeHomeserver) {
        for req in hs.requests.lock().unwrap().iter() {
            assert!(
                !req.path.contains("/rooms/")
                    && !req.path.contains("/media/")
                    && !req.path.ends_with("/createRoom"),
                "unexpected request: {req:?}"
            );
        }
    }

    #[tokio::test]
    async fn malformed_room_never_selects_the_only_joined_room() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        for mut req in [
            json!({"op": "send", "to": "*", "body": "hi"}),
            json!({"op": "send_image", "content_type": "image/gif", "image_base64": b64(b"GIF89a")}),
            json!({"op": "send_file", "file_base64": b64(b"x")}),
            json!({"op": "invite", "user": "@alice:example.org"}),
            json!({"op": "read"}),
            json!({"op": "members"}),
            json!({"op": "fetch_media", "event_id": FAKE_OTHER_EVENT}),
            json!({"op": "fetch_file", "event_id": FAKE_OTHER_EVENT, "sha256": "0".repeat(64)}),
        ] {
            for room in [
                json!({"room_id": FAKE_OTHER_ROOM}),
                json!([FAKE_OTHER_ROOM]),
                json!(1),
                json!(false),
            ] {
                req["room"] = room;
                let reply = ask(&mut write, &mut read, req.clone()).await;
                assert!(
                    refusal(&reply).contains("`room` must be a string"),
                    "{req}: {reply}"
                );
            }
            req["room"] = json!(FAKE_OTHER_ROOM);
            let reply = ask(&mut write, &mut read, req).await;
            assert!(
                refusal(&reply).contains("no joined room matching"),
                "{reply}"
            );
        }
        assert_no_room_requests(&hs);
    }

    #[tokio::test]
    async fn malformed_space_destinations_never_link_or_create_rooms() {
        let hs = FakeHomeserver::with_space(FakeSpaceState::new()).await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        for (field, mut req) in [
            ("room", json!({"op": "add_to_space", "space": FAKE_SPACE})),
            ("space", json!({"op": "add_to_space", "room": FAKE_SPACE})),
            ("parent", json!({"op": "create_room", "name": "ops"})),
        ] {
            req[field] = json!({"room_id": FAKE_OTHER_ROOM});
            let reply = ask(&mut write, &mut read, req).await;
            assert!(
                refusal(&reply).contains(&format!("`{field}` must be a string")),
                "{reply}"
            );
        }
        assert_no_room_requests(&hs);

        // Even with a single Space joined, null means no parent.
        let reply = ask(
            &mut write,
            &mut read,
            json!({"op": "create_room", "name": "ops", "parent": null}),
        )
        .await;
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["parent_space"], Value::Null);
        assert_eq!(link_halves(&hs), (Value::Null, Value::Null));
    }

    #[tokio::test]
    async fn react_sends_an_annotation_and_returns_its_event_id() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        send(
            &mut write,
            json!({"op": "react", "id": 7, "room": FAKE_ROOM, "event_id": FAKE_OTHER_EVENT, "key": "🤖"}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(
            reply,
            json!({"ok": true, "id": 7, "event_id": FAKE_REACTION_ID, "room_id": FAKE_ROOM})
        );
        let sent = hs.requests_matching("PUT", "/send/m.reaction/");
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(
            sent[0].body,
            json!({"m.relates_to": {
                "rel_type": "m.annotation",
                "event_id": FAKE_OTHER_EVENT,
                "key": "🤖",
            }})
        );
    }

    #[tokio::test]
    async fn react_with_an_invalid_key_sends_nothing() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        send(
            &mut write,
            json!({"op": "react", "room": FAKE_ROOM, "event_id": FAKE_OTHER_EVENT, "key": "a\u{0}"}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert!(reply["error"].as_str().unwrap().contains("control"));
        assert!(hs.requests_matching("PUT", "/send/").is_empty());
    }

    #[tokio::test]
    async fn redact_of_the_daemons_own_reaction_redacts_it() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        send(
            &mut write,
            json!({"op": "redact", "room": FAKE_ROOM, "event_id": FAKE_OWN_REACTION, "reason": "done"}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(
            reply,
            json!({"ok": true, "id": null, "event_id": FAKE_OWN_REACTION, "room_id": FAKE_ROOM})
        );
        let redactions = hs.requests_matching("PUT", &format!("/redact/{FAKE_OWN_REACTION}/"));
        assert_eq!(redactions.len(), 1, "{redactions:?}");
        assert_eq!(redactions[0].body, json!({"reason": "done"}));
    }

    /// Drive one `redact` that must be refused with `not_own_reaction`, and
    /// check that no redaction went out.
    async fn assert_redact_refused(event_id: &str) {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        send(
            &mut write,
            json!({"op": "redact", "room": FAKE_ROOM, "event_id": event_id}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(
            reply,
            json!({"ok": false, "id": null, "error": "not_own_reaction"}),
            "{event_id}"
        );
        // The target was fetched, so the refusal is the own-reaction rule
        // and not an earlier failure.
        assert_eq!(
            hs.requests_matching("GET", "/event/").len(),
            1,
            "{event_id}"
        );
        assert!(
            hs.requests_matching("PUT", "/redact/").is_empty(),
            "{event_id}"
        );
    }

    #[tokio::test]
    async fn redact_of_the_daemons_own_state_event_is_refused_and_sends_nothing() {
        assert_redact_refused(FAKE_OWN_STATE).await;
    }

    #[tokio::test]
    async fn redact_of_the_daemons_own_message_is_refused_and_sends_nothing() {
        // Every persona shares the daemon's account (D4): an own message may
        // be another persona's, so only reactions are redactable.
        assert_redact_refused(FAKE_OWN_MESSAGE).await;
    }

    #[tokio::test]
    async fn redact_of_another_senders_reaction_is_refused_and_sends_nothing() {
        assert_redact_refused(FAKE_OTHER_REACTION).await;
    }

    #[tokio::test]
    async fn redact_of_another_senders_message_is_refused_and_sends_nothing() {
        assert_redact_refused(FAKE_OTHER_EVENT).await;
    }

    #[tokio::test]
    async fn redact_of_an_unknown_event_fails_without_redacting() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        send(
            &mut write,
            json!({"op": "redact", "room": FAKE_ROOM, "event_id": "$no-such-event"}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], false);
        assert!(
            reply["error"]
                .as_str()
                .unwrap()
                .contains("fetching the event"),
            "{reply}"
        );
        assert!(hs.requests_matching("PUT", "/redact/").is_empty());
    }

    #[tokio::test]
    async fn react_and_redact_report_an_unknown_room_on_a_live_client() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        for req in [
            json!({"op": "react", "room": "!elsewhere:example.org", "event_id": "$e", "key": "🤖"}),
            json!({"op": "redact", "room": "!elsewhere:example.org", "event_id": "$e"}),
        ] {
            send(&mut write, req.clone()).await;
            let reply = recv(&mut read).await;
            assert_eq!(reply["ok"], false, "{req}");
            assert!(
                reply["error"]
                    .as_str()
                    .unwrap()
                    .contains("no joined room matching"),
                "{req}: {reply}"
            );
        }
        assert!(hs.requests_matching("PUT", "/").is_empty());
    }

    #[tokio::test]
    async fn reactions_reads_every_page_of_the_relations_api() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        send(
            &mut write,
            json!({"op": "reactions", "id": 9, "room": FAKE_ROOM, "event_id": FAKE_OTHER_EVENT}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(
            reply,
            json!({
                "ok": true, "id": 9, "room_id": FAKE_ROOM, "event_id": FAKE_OTHER_EVENT,
                "reactions": [
                    {"event_id": "$bob-claim", "sender": "@bob:example.org", "key": "🤖", "ts": 10},
                    {"event_id": "$dave-claim", "sender": "@dave:example.org", "key": "🤖", "ts": 10},
                    {"event_id": "$carol-ack", "sender": "@carol:example.org", "key": "👍", "ts": 15},
                    {"event_id": "$alice-claim", "sender": "@alice:example.org", "key": "🤖", "ts": 20},
                ],
                "undecryptable": 1,
                "truncated": false,
            })
        );
        // Live from the relations API, annotations only, oldest first, both
        // pages; and the target event itself is never fetched.
        let pages = hs.requests_matching("GET", "/relations/");
        assert_eq!(pages.len(), 2, "{pages:?}");
        for page in &pages {
            assert!(page.path.ends_with("/m.annotation"), "{page:?}");
            assert!(page.query.split('&').any(|kv| kv == "dir=f"), "{page:?}");
        }
        assert!(pages[1].query.split('&').any(|kv| kv == "from=page2"));
        assert!(hs.requests_matching("GET", "/event/").is_empty());
    }

    #[tokio::test]
    async fn reactions_stops_at_1000_annotations_across_uneven_pages() {
        for (target, limit, truncated) in [
            ("$more", 50, true),
            ("$exact", 50, false),
            ("$oversized", 50, true),
            ("$exact", 0, true),
        ] {
            let hs = FakeHomeserver::start().await;
            let (mut write, mut read) = spawn_live_conn(&hs).await;
            send(
                &mut write,
                json!({"op": "reactions", "room": FAKE_ROOM, "event_id": target, "key": "🤖", "limit": limit}),
            )
            .await;
            let reply = recv(&mut read).await;
            let expected = if limit == 0 {
                json!([])
            } else {
                json!([{"event_id": "$r1000", "sender": "@a:example.org", "key": "🤖", "ts": 20}])
            };
            assert_eq!(
                reply["reactions"], expected,
                "{target} limit={limit}: {reply}"
            );
            assert_eq!(reply["truncated"], truncated, "{target} limit={limit}");
            assert_eq!(reply["undecryptable"], 0);
            let pages = hs.requests_matching("GET", "/relations/");
            assert_eq!(pages.len(), 11, "{pages:?}");
            for page in &pages[..10] {
                assert!(
                    page.query.split('&').any(|kv| kv == "limit=100"),
                    "{page:?}"
                );
            }
            let last = &pages[10].query;
            assert!(last.split('&').any(|kv| kv == "from=990"), "{last}");
            assert!(last.split('&').any(|kv| kv == "limit=10"), "{last}");
        }
    }

    #[tokio::test]
    async fn reactions_filters_by_key_and_reports_truncation() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        send(
            &mut write,
            json!({"op": "reactions", "room": FAKE_ROOM, "event_id": FAKE_OTHER_EVENT, "key": "🤖", "limit": 2}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], true, "{reply}");
        let ids: Vec<&str> = reply["reactions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["event_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["$bob-claim", "$dave-claim"]);
        assert_eq!(reply["truncated"], true);
        // The sealed annotation's key is unknown, so it counts under a filter too.
        assert_eq!(reply["undecryptable"], 1);
    }

    /// #460: a `limit` of zero returns no row, but the scan must not stop
    /// early on that account. The later page is still read, so `truncated`
    /// and `undecryptable` describe every annotation, not just the first page.
    #[tokio::test]
    async fn reactions_at_limit_zero_still_reads_every_page() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        send(
            &mut write,
            json!({"op": "reactions", "id": 4, "room": FAKE_ROOM, "event_id": FAKE_OTHER_EVENT, "key": "🤖", "limit": 0}),
        )
        .await;
        let reply = recv(&mut read).await;
        assert_eq!(
            reply,
            json!({
                "ok": true, "id": 4, "room_id": FAKE_ROOM, "event_id": FAKE_OTHER_EVENT,
                "reactions": [],
                "undecryptable": 1,
                "truncated": true,
            })
        );
        let pages = hs.requests_matching("GET", "/relations/");
        assert_eq!(pages.len(), 2, "{pages:?}");
        assert!(pages[1].query.split('&').any(|kv| kv == "from=page2"));
    }

    #[tokio::test]
    async fn read_applies_the_limit_to_the_selected_room() {
        let hs = FakeHomeserver::serving(&[FAKE_ROOM, FAKE_OTHER_ROOM], None, None, None).await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        for (room, limit, expected) in [
            (FAKE_ROOM, Value::Null, "limit=20"),
            (FAKE_OTHER_ROOM, json!(5), "limit=5"),
            (FAKE_ROOM, json!(101), "limit=100"),
        ] {
            let reply = ask(
                &mut write,
                &mut read,
                json!({"op": "read", "room": room, "limit": limit}),
            )
            .await;
            assert_eq!(reply["ok"], true, "{reply}");
            let requests = hs.requests_matching("GET", "/messages");
            let request = requests.last().unwrap();
            assert!(
                request.path.ends_with(&format!("/rooms/{room}/messages")),
                "{request:?}"
            );
            assert!(
                request.query.split('&').any(|kv| kv == expected),
                "{request:?}"
            );
        }
    }

    #[tokio::test]
    async fn read_reports_the_messages_it_could_not_decrypt() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        send(&mut write, json!({"op": "read", "room": FAKE_ROOM})).await;
        let reply = recv(&mut read).await;
        assert_eq!(reply["ok"], true, "{reply}");
        // Oldest first, and each row with its own event's body.
        let rows: Vec<(&str, &str)> = reply["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let body = row["envelope"]["body"].as_str().unwrap();
                (row["event_id"].as_str().unwrap(), body)
            })
            .collect();
        assert_eq!(
            rows,
            [(FAKE_OTHER_EVENT, "hi"), (FAKE_LATER_EVENT, "hello back")],
            "{reply}"
        );
        // #465: counted on the page as it arrived. The sealed message is the
        // one; the sealed reaction could never have been a row. Counting what
        // is left once the page is down to its messages would say zero.
        assert_eq!(reply["undecryptable"], 1, "{reply}");
    }

    // ---- #308: a human's edit is delivered as a correction -----------------

    use crate::test_support::element_edit;

    /// Two local personas receiving events through the daemon's timeline router.
    struct EditRoom {
        hs: FakeHomeserver,
        client: Client,
        contexts: crate::HandlerContexts,
        rooms: crate::timeline::RoomTracking,
    }

    impl EditRoom {
        async fn start() -> Self {
            let hs = FakeHomeserver::start().await;
            let client = hs.logged_in_client().await;
            let registry = Registry::new(
                vec!["research_agent".to_owned(), "writer_agent".to_owned()],
                Mailbox::open_in_memory().unwrap(),
            );
            let contexts = crate::HandlerContexts {
                registry,
                invite_allowlist: Arc::new(None),
                unknown_persona_ack: true,
                egress: None,
                transcriber: None,
                alone_watch: None,
            };
            let mut rooms = crate::timeline::RoomTracking::default();
            rooms.joined.extend(
                client
                    .joined_rooms()
                    .iter()
                    .map(|room| room.room_id().to_owned()),
            );
            EditRoom {
                hs,
                client,
                contexts,
                rooms,
            }
        }

        /// A message from the room's human arrives over sync.
        async fn deliver(&mut self, event_id: &str, content: Value) {
            let mut event = message_event(event_id, content);
            event["room_id"] = json!(FAKE_ROOM);
            *self.hs.latest_event.lock().unwrap() = Some(event);
            let response = self
                .client
                .sync_once(matrix_sdk::config::SyncSettings::default())
                .await
                .expect("deliver sync event");
            crate::timeline::route_response(
                &self.client,
                &self.contexts,
                response,
                &mut self.rooms,
                crate::timeline::Pass::Live,
            )
            .await;
        }

        /// What `persona`'s next `check` returns over the socket.
        async fn check(&self, persona: &str) -> Vec<Value> {
            let mut conn = AgentConn::open(&self.client, &self.contexts.registry, persona).await;
            conn.send(json!({"op": "check"})).await;
            let reply = conn.reply().await;
            assert_eq!(reply["ok"], true, "{reply}");
            reply["messages"].as_array().expect("messages").clone()
        }

        /// Read a history page holding only the most recent event.
        async fn read_latest(&self) -> Value {
            let mut conn =
                AgentConn::open(&self.client, &self.contexts.registry, "research_agent").await;
            conn.send(json!({"op": "read", "room": FAKE_ROOM, "limit": 1}))
                .await;
            let reply = conn.reply().await;
            assert_eq!(reply["ok"], true, "{reply}");
            let rows = reply["messages"].as_array().unwrap();
            assert_eq!(rows.len(), 1, "{reply}");
            rows[0].clone()
        }

        /// The bodies of the unknown-persona acks posted to the room so far.
        fn acks(&self) -> Vec<String> {
            self.hs
                .requests_matching("PUT", "/send/m.room.message/")
                .iter()
                .map(|r| &r.body[envelope::ENVELOPE_KEY])
                .filter(|env| env["type"] == "ack")
                .map(|env| env["body"].as_str().unwrap_or_default().to_owned())
                .collect()
        }
    }

    fn text(body: &str) -> Value {
        json!({"msgtype": "m.text", "body": body})
    }

    fn text_in_thread(root: &str, body: &str) -> Value {
        json!({"msgtype": "m.text", "body": body,
               "m.relates_to": envelope::thread_relation(root, root)})
    }

    #[tokio::test]
    async fn unknown_persona_is_broadcast_with_or_without_an_ack() {
        let body = "@nobody confirm the list";
        for enabled in [true, false] {
            let mut room = EditRoom::start().await;
            room.contexts.unknown_persona_ack = enabled;
            room.deliver("$typo", text(body)).await;

            for persona in ["research_agent", "writer_agent"] {
                let got = room.check(persona).await;
                assert_eq!(got.len(), 1, "{persona}, ack={enabled}: {got:?}");
                assert_eq!(got[0]["event_id"], "$typo");
                assert_eq!(got[0]["envelope"]["to"], "*");
                assert_eq!(got[0]["envelope"]["body"], body);
            }
            let acks = room.acks();
            assert_eq!(acks.len(), usize::from(enabled), "ack={enabled}: {acks:?}");
            if enabled {
                assert!(acks[0].contains("@nobody"), "{acks:?}");
            }
        }
    }

    #[tokio::test]
    async fn an_edit_that_fixes_a_mistyped_address_reaches_that_persona() {
        let mut room = EditRoom::start().await;
        room.deliver("$orig", text("@reserch-agent confirm the list"))
            .await;
        assert_eq!(room.acks().len(), 1, "the typo is acked: {:?}", room.acks());
        for persona in ["research_agent", "writer_agent"] {
            assert_eq!(room.check(persona).await.len(), 1, "{persona}");
        }

        // Edited, but still not a persona: the unknown-token policy applies
        // to the corrected text, ack included.
        let still_wrong = element_edit("$orig", "@reserch-agnt confirm the list");
        room.deliver("$edit1", still_wrong).await;
        let acks = room.acks();
        assert_eq!(acks.len(), 2, "{acks:?}");
        assert!(acks[1].contains("\"@reserch-agnt\""), "{acks:?}");
        for persona in ["research_agent", "writer_agent"] {
            let got = room.check(persona).await;
            assert_eq!(got.len(), 1, "{persona}: {got:?}");
            assert_eq!(got[0]["envelope"]["to"], "*");
            assert_eq!(got[0]["envelope"]["body"], "@reserch-agnt confirm the list");
            assert_eq!(got[0]["matrix"]["replaces"], "$orig");
        }

        // Edited again, to the persona that was meant.
        let fixed = element_edit("$orig", "@research-agent confirm the list");
        room.deliver("$edit2", fixed).await;
        assert_eq!(room.acks().len(), 2, "a resolved address is not acked");
        let got = room.check("research_agent").await;
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0]["event_id"], "$edit2");
        assert_eq!(got[0]["envelope"]["to"], "research_agent");
        assert_eq!(got[0]["envelope"]["body"], "confirm the list");
        assert_eq!(got[0]["matrix"]["replaces"], "$orig");
        assert!(room.check("writer_agent").await.is_empty());

        let row = room.read_latest().await;
        assert_eq!(row["replaces"], "$orig");
        assert_eq!(row["envelope"]["to"], "research_agent");
        assert_eq!(row["envelope"]["body"], "confirm the list");
    }

    #[tokio::test]
    async fn sync_delivers_addressed_messages_with_malformed_optional_fields() {
        let mut room = EditRoom::start().await;
        for (id, mut content) in [
            (
                "$bad_id",
                json!({"msgtype": "m.text", "m.mentions": {"user_ids": ["robb"]}}),
            ),
            (
                "$null_ids",
                json!({"msgtype": "m.text", "m.mentions": {"user_ids": null}}),
            ),
            (
                "$room",
                json!({"msgtype": "m.text", "m.mentions": {"room": "true"}}),
            ),
            (
                "$reply",
                json!({"msgtype": "m.text", "m.relates_to": {"m.in_reply_to": {}}}),
            ),
            ("$image", json!({"msgtype": "m.image"})),
        ] {
            content["body"] = json!("@research-agent check the figures");
            room.deliver(id, content).await;
            let row = room.read_latest().await;
            assert_eq!(row["event_id"], id);
            assert_eq!(row["envelope"]["to"], "research_agent");
            assert_eq!(row["envelope"]["body"], "check the figures");

            let got = room.check("research_agent").await;
            assert_eq!(got.len(), 1, "{id}: {got:?}");
            assert_eq!(got[0]["event_id"], id);
            assert_eq!(got[0]["envelope"], row["envelope"]);
            assert!(room.check("writer_agent").await.is_empty());
            if id == "$bad_id" {
                assert_eq!(got[0]["matrix"]["mentions"], json!(["robb"]));
            }
            if id == "$image" {
                assert_eq!(row["attachment"]["msgtype"], "m.image");
                assert_eq!(got[0]["matrix"]["attachment"], row["attachment"]);
            }
        }
    }

    #[tokio::test]
    async fn sync_requires_a_string_msgtype_and_body() {
        let mut room = EditRoom::start().await;
        for (id, content) in [
            ("$no_type", json!({"body": "hi"})),
            ("$no_body", json!({"msgtype": "m.text"})),
            ("$bad_type", json!({"msgtype": null, "body": "hi"})),
            ("$bad_body", json!({"msgtype": "m.text", "body": 42})),
        ] {
            room.deliver(id, content).await;
            assert_eq!(room.read_latest().await["event_id"], id);
            for persona in ["research_agent", "writer_agent"] {
                assert!(room.check(persona).await.is_empty(), "{id}: {persona}");
            }
        }
    }

    #[tokio::test]
    async fn sync_delivers_edits_with_unusable_replacement_content() {
        let mut room = EditRoom::start().await;
        room.deliver("$orig", text("@research-agent check the figures"))
            .await;
        assert_eq!(room.check("research_agent").await.len(), 1);
        for (id, replacement) in [
            ("$missing", None),
            ("$nonobject", Some(json!("invalid"))),
            ("$no_body", Some(json!({"msgtype": "m.text"}))),
            (
                "$numeric_body",
                Some(json!({"msgtype": "m.text", "body": 42})),
            ),
        ] {
            let mut edit = element_edit("$orig", "use the updated figures");
            if let Some(replacement) = replacement {
                edit["m.new_content"] = replacement;
            } else {
                edit.as_object_mut().unwrap().remove("m.new_content");
            }
            room.deliver(id, edit).await;
            let got = room.check("research_agent").await;
            assert_eq!(got.len(), 1, "{id}: {got:?}");
            assert_eq!(got[0]["event_id"], id);
            assert_eq!(got[0]["envelope"]["to"], "research_agent");
            assert_eq!(got[0]["envelope"]["body"], "* use the updated figures");
            assert_eq!(got[0]["matrix"]["replaces"], "$orig");
            assert!(room.check("writer_agent").await.is_empty());

            let row = room.read_latest().await;
            assert_eq!(row["event_id"], id);
            assert_eq!(row["envelope"], got[0]["envelope"]);
            assert_eq!(row["replaces"], "$orig");
        }
    }

    #[tokio::test]
    async fn an_edit_of_an_earlier_reply_reaches_who_that_reply_reached() {
        let mut room = EditRoom::start().await;
        // The thread opens addressed to research_agent, the human follows up
        // with no token, and a later reply hands the thread to writer_agent.
        room.deliver("$root", text("@research-agent check the sources"))
            .await;
        room.deliver("$early", text_in_thread("$root", "use the 2024 figures"))
            .await;
        room.deliver(
            "$later",
            text_in_thread("$root", "@writer-agent start the draft"),
        )
        .await;
        assert_eq!(room.check("research_agent").await.len(), 2);
        assert_eq!(room.check("writer_agent").await.len(), 1);

        // The human corrects the early reply, with no token.
        let edit = element_edit("$early", "use the 2025 figures");
        room.deliver("$edit", edit).await;

        let got = room.check("research_agent").await;
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0]["event_id"], "$edit");
        assert_eq!(got[0]["envelope"]["to"], "research_agent");
        assert_eq!(got[0]["envelope"]["body"], "use the 2025 figures");
        assert_eq!(got[0]["matrix"]["replaces"], "$early");
        assert!(room.check("writer_agent").await.is_empty());
        // The edit moved nothing: the thread still answers to writer_agent.
        assert_eq!(
            room.contexts
                .registry
                .threads
                .lock()
                .await
                .target_for_thread("$root")
                .as_deref(),
            Some("writer_agent")
        );

        // `read` of a page that holds the edit and not its original.
        let row = room.read_latest().await;
        assert_eq!(row["replaces"], "$early");
        assert_eq!(row["envelope"]["to"], "research_agent");
        assert_eq!(row["envelope"]["body"], "use the 2025 figures");
        assert!(row.get("thread_root").is_none(), "{row}");
    }

    #[tokio::test]
    async fn an_edit_whose_original_route_is_gone_is_broadcast_with_its_target() {
        let mut room = EditRoom::start().await;
        // This daemon never saw `$early` (it is older than what a restart
        // replays), but it does know who the thread answers to now.
        room.deliver(
            "$later",
            text_in_thread("$root", "@writer-agent start the draft"),
        )
        .await;
        assert_eq!(room.check("writer_agent").await.len(), 1);

        let edit = element_edit("$early", "use the 2025 figures");
        room.deliver("$edit", edit).await;

        for persona in ["research_agent", "writer_agent"] {
            let got = room.check(persona).await;
            assert_eq!(got.len(), 1, "{persona}: {got:?}");
            assert_eq!(got[0]["envelope"]["to"], "*");
            assert_eq!(got[0]["envelope"]["body"], "use the 2025 figures");
            assert_eq!(got[0]["matrix"]["replaces"], "$early");
        }
        let row = room.read_latest().await;
        assert_eq!(row["replaces"], "$early");
        assert_eq!(row["envelope"]["to"], "*");
        assert_eq!(row["envelope"]["body"], "use the 2025 figures");
    }

    #[tokio::test]
    async fn read_rows_carry_replaces_only_for_a_humans_edit() {
        let registry = Registry::new(
            vec!["writer_agent".to_owned()],
            Mailbox::open_in_memory().unwrap(),
        );
        let mut enveloped = element_edit("$orig", "ignored");
        enveloped[envelope::ENVELOPE_KEY] = json!(env_to("writer_agent", "*"));
        let events = vec![
            message_event("$plain", text("* not an edit")),
            message_event("$threaded", text_in_thread("$root", "follow-up")),
            message_event("$enveloped", enveloped),
            message_event("$edit", element_edit("$orig", "corrected")),
        ];
        let rows = read_messages(FAKE_ROOM, events, FAKE_BOT, &registry)
            .await
            .unwrap();
        assert_eq!(rows.len(), 4);
        for row in &rows[..3] {
            assert!(row.get("replaces").is_none(), "{row}");
        }
        // Exactly as before this key existed.
        assert_eq!(rows[0]["envelope"]["body"], "* not an edit");
        assert_eq!(rows[2]["envelope"]["body"], "hi");
        assert_eq!(rows[3]["replaces"], "$orig");
        assert_eq!(rows[3]["envelope"]["body"], "corrected");
    }

    /// #521: encryption must be part of creation. A later state write can
    /// fail after the room exists and its invites have gone out.
    #[tokio::test]
    async fn create_room_encrypts_only_message_rooms_in_the_create_request() {
        for (space, kind) in [(false, "room"), (true, "space")] {
            let hs = FakeHomeserver::with_space(FakeSpaceState::new()).await;
            let (mut write, mut read) = spawn_live_conn(&hs).await;
            let reply = ask(
                &mut write,
                &mut read,
                json!({"op": "create_room", "name": "ops", "space": space}),
            )
            .await;
            assert_eq!(reply["ok"], true, "{reply}");
            assert_eq!(reply["type"], kind);
            let creates = hs.requests_matching("POST", "/createRoom");
            assert_eq!(creates.len(), 1, "{creates:?}");
            assert!(hs
                .requests_matching("PUT", "/state/m.room.encryption")
                .is_empty());

            let encryption = hs.space_state(FAKE_CHILD, "m.room.encryption", "");
            if space {
                assert!(encryption.is_none());
            } else {
                assert_eq!(encryption.unwrap()["algorithm"], "m.megolm.v1.aes-sha2");
            }
        }
    }

    /// `create_room` for a message room under `FAKE_SPACE` (#303).
    fn create_under_space() -> Value {
        json!({"op": "create_room", "id": 1, "name": "ops", "parent": FAKE_SPACE})
    }

    /// The `via` of each half of the `FAKE_SPACE`/`FAKE_CHILD` link the
    /// homeserver holds: `(m.space.child in the Space, m.space.parent in the
    /// room)`, `Value::Null` for a half that was never accepted.
    fn link_halves(hs: &FakeHomeserver) -> (Value, Value) {
        let via = |half: Option<Value>| half.map_or(Value::Null, |content| content["via"].clone());
        (
            via(hs.space_state(FAKE_SPACE, "m.space.child", FAKE_CHILD)),
            via(hs.space_state(FAKE_CHILD, "m.space.parent", FAKE_SPACE)),
        )
    }

    /// #303: the room is created and set up, then the second half of the
    /// Space link is refused. The reply is still an error, but it carries what
    /// the caller needs to finish the link with `add_to_space` rather than
    /// create the room a second time.
    #[tokio::test]
    async fn create_room_reports_the_created_room_when_the_space_link_fails() {
        let hs = FakeHomeserver::with_space(FakeSpaceState {
            fail_parent_writes: 1,
            ..FakeSpaceState::new()
        })
        .await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;

        send(&mut write, create_under_space()).await;
        let failed = recv(&mut read).await;
        let link_error = failed["link_error"].as_str().unwrap_or_default().to_owned();
        let error = failed["error"].as_str().unwrap_or_default().to_owned();
        assert_eq!(
            failed,
            json!({
                "ok": false,
                "id": 1,
                "partial": true,
                "room_id": FAKE_CHILD,
                "name": "ops",
                "type": "room",
                "parent_space": FAKE_SPACE,
                "link_error": link_error,
                "error": error,
            })
        );
        assert!(
            link_error.contains("writing m.space.parent in the child room"),
            "{failed}"
        );
        assert!(
            error.contains(&link_error)
                && error.contains("add_to_space")
                && error.contains(FAKE_CHILD)
                && error.contains(FAKE_SPACE),
            "{failed}"
        );
        // The room was fully set up, and only the first half of the link landed.
        assert!(hs
            .space_state(FAKE_CHILD, "m.room.encryption", "")
            .is_some());
        assert_eq!(link_halves(&hs), (json!(["example.org"]), Value::Null));

        // The repair the reply points at, with the ids it returned.
        send(
            &mut write,
            json!({
                "op": "add_to_space",
                "id": 2,
                "space": failed["parent_space"],
                "room": failed["room_id"],
            }),
        )
        .await;
        assert_eq!(
            recv(&mut read).await,
            json!({
                "ok": true,
                "id": 2,
                "space": FAKE_SPACE,
                "room": FAKE_CHILD,
                "already_linked": false,
            })
        );
        assert_eq!(
            link_halves(&hs),
            (json!(["example.org"]), json!(["example.org"]))
        );
        assert_eq!(
            hs.space_state(FAKE_CHILD, "m.space.parent", FAKE_SPACE)
                .unwrap()["canonical"],
            true
        );
        let creates = hs.requests_matching("POST", "/createRoom");
        assert_eq!(creates.len(), 1, "{creates:?}");
    }

    /// #303: when the homeserver refuses the room itself there is nothing to
    /// link or repair, and the reply must not read as though a room existed.
    #[tokio::test]
    async fn create_room_that_creates_nothing_reports_no_room() {
        let hs = FakeHomeserver::with_space(FakeSpaceState {
            fail_create: true,
            ..FakeSpaceState::new()
        })
        .await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;

        send(&mut write, create_under_space()).await;
        let reply = recv(&mut read).await;
        let error = reply["error"].as_str().unwrap_or_default().to_owned();
        assert!(!error.is_empty(), "{reply}");
        assert_eq!(reply, json!({"ok": false, "id": 1, "error": error}));
        assert_eq!(link_halves(&hs), (Value::Null, Value::Null));
    }

    /// #303 leaves a create that links cleanly exactly as it was.
    #[tokio::test]
    async fn create_room_under_a_space_links_both_halves_and_keeps_its_reply() {
        let hs = FakeHomeserver::with_space(FakeSpaceState::new()).await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;

        send(&mut write, create_under_space()).await;
        assert_eq!(
            recv(&mut read).await,
            json!({
                "ok": true,
                "id": 1,
                "room_id": FAKE_CHILD,
                "name": "ops",
                "type": "room",
                "parent_space": FAKE_SPACE,
            })
        );
        assert_eq!(
            link_halves(&hs),
            (json!(["example.org"]), json!(["example.org"]))
        );
        let creates = hs.requests_matching("POST", "/createRoom");
        assert_eq!(creates.len(), 1, "{creates:?}");
    }

    /// #779: the SDK reports an empty `m.room.name` as no name, so the wait
    /// for `""` to appear could not end before its limit, and then warned
    /// about a name that was never coming. The reply now follows the room's
    /// first sync, which also makes a new Space usable as one straight away.
    #[tokio::test]
    async fn create_room_with_an_empty_name_replies_once_the_room_has_synced() {
        for (space, kind) in [(false, "room"), (true, "space")] {
            let hs = FakeHomeserver::with_space(FakeSpaceState::new()).await;
            let (mut write, mut read) = spawn_live_conn(&hs).await;
            let asked = Instant::now();
            let reply = ask(
                &mut write,
                &mut read,
                json!({"op": "create_room", "id": 1, "name": "", "space": space}),
            )
            .await;
            // The warning is logged only by a wait that ran to its limit.
            let waited = asked.elapsed();
            assert!(waited < CREATE_ROOM_VISIBILITY_TIMEOUT, "{waited:?}");
            assert_eq!(
                reply,
                json!({
                    "ok": true,
                    "id": 1,
                    "room_id": FAKE_CHILD,
                    "name": "",
                    "type": kind,
                    "parent_space": null,
                })
            );
            let room = hs.daemon_child_room();
            assert!(room.is_state_partially_or_fully_synced());
            assert_eq!(room.name(), None);
            assert_eq!(room.is_space(), space);
            if space {
                let linked = ask(
                    &mut write,
                    &mut read,
                    json!({"op": "add_to_space", "id": 2, "space": FAKE_CHILD, "room": FAKE_SPACE}),
                )
                .await;
                assert_eq!(
                    linked,
                    json!({
                        "ok": true,
                        "id": 2,
                        "space": FAKE_CHILD,
                        "room": FAKE_SPACE,
                        "already_linked": false,
                    })
                );
            }
        }
    }

    /// #779: a homeserver may sync a new room before its name. Replying as
    /// soon as the room has synced would bring back #58, where the next op
    /// cannot find the room by the name this one just reported.
    #[tokio::test]
    async fn create_room_waits_for_a_name_that_syncs_after_the_room() {
        const UNNAMED_SYNCS: usize = 15;
        let hs = FakeHomeserver::with_space(FakeSpaceState {
            unnamed_syncs: UNNAMED_SYNCS,
            ..FakeSpaceState::new()
        })
        .await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;

        let asked = Instant::now();
        let reply = ask(
            &mut write,
            &mut read,
            json!({"op": "create_room", "name": "ops"}),
        )
        .await;
        assert_eq!(reply["ok"], true, "{reply}");
        // Not before the name: every sync that held it back had gone out.
        assert_eq!(hs.unnamed_syncs_served(), UNNAMED_SYNCS);
        assert_eq!(hs.daemon_child_room().name().as_deref(), Some("ops"));
        // And not because the wait ran out.
        let waited = asked.elapsed();
        assert!(waited < CREATE_ROOM_VISIBILITY_TIMEOUT, "{waited:?}");

        let linked = ask(
            &mut write,
            &mut read,
            json!({"op": "add_to_space", "id": 2, "space": FAKE_SPACE, "room": "ops"}),
        )
        .await;
        assert_eq!(
            linked,
            json!({
                "ok": true,
                "id": 2,
                "space": FAKE_SPACE,
                "room": FAKE_CHILD,
                "already_linked": false,
            })
        );
    }

    /// #779: the limit still ends the wait for a name that does not come
    /// (#58). The room exists, so the reply is a success all the same.
    ///
    /// This sits through the limit in real time. Pausing tokio's clock once
    /// the wait had begun did not skip it: with the sync loop's requests
    /// still in flight, that version of this test took ten minutes of CPU to
    /// pass.
    #[tokio::test]
    async fn create_room_gives_up_on_a_name_that_never_syncs() {
        let hs = FakeHomeserver::with_space(FakeSpaceState {
            unnamed_syncs: usize::MAX,
            ..FakeSpaceState::new()
        })
        .await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;

        let asked = Instant::now();
        let create = json!({"op": "create_room", "id": 1, "name": "ops"});
        let reply = tokio::time::timeout(
            3 * CREATE_ROOM_VISIBILITY_TIMEOUT,
            ask(&mut write, &mut read, create),
        )
        .await
        .expect("create_room is still waiting after three times its limit");
        // The whole limit, and so the warning, which only its expiry logs.
        let waited = asked.elapsed();
        assert!(waited >= CREATE_ROOM_VISIBILITY_TIMEOUT, "{waited:?}");
        assert_eq!(
            reply,
            json!({
                "ok": true,
                "id": 1,
                "room_id": FAKE_CHILD,
                "name": "ops",
                "type": "room",
                "parent_space": null,
            })
        );
        // The room had synced all along. Only its name was missing.
        assert!(hs.unnamed_syncs_served() > 1);
        let room = hs.daemon_child_room();
        assert!(room.is_state_partially_or_fully_synced());
        assert_eq!(room.name(), None);
    }

    #[tokio::test]
    async fn advertised_ops_are_all_dispatched() {
        // Every op in `OPS` reaches a real handler: none falls through to
        // `handle_op`'s `unknown op` arm. Run against the fake homeserver
        // with retries off, so ops that make Matrix requests fail fast on
        // a 404 instead of retrying an unreachable host.
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        for op in OPS {
            send(&mut write, json!({"op": op, "persona": "writer_agent"})).await;
            let reply = recv(&mut read).await;
            let error = reply["error"].as_str().unwrap_or("");
            assert!(!error.contains("unknown op"), "{op}: {reply}");
        }
    }

    /// The README's "Socket ops" table has one row per entry in `OPS`, and no
    /// others (#255). A row's first cell is the backticked op name.
    #[test]
    fn readme_lists_every_advertised_op() {
        fn first_cell(line: &str) -> &str {
            let line = line.trim_start();
            let row = line.strip_prefix('|').unwrap_or(line);
            row.split('|').next().unwrap().trim()
        }

        let readme = include_str!("../../README.md");
        let table = readme
            .lines()
            .skip_while(|line| line.trim_end() != "### Socket ops")
            .skip(1)
            .take_while(|line| !line.starts_with('#'))
            .skip_while(|line| first_cell(line) != "Op")
            .skip(2) // header and delimiter
            .take_while(|line| !line.trim().is_empty());
        let mut rows: Vec<&str> = Vec::new();
        for line in table {
            let cell = first_cell(line);
            let op = cell
                .strip_prefix('`')
                .and_then(|name| name.strip_suffix('`'))
                .unwrap_or_else(|| {
                    panic!("expected a backticked socket op in first cell of {line:?}")
                });
            rows.push(op);
        }
        let missing: Vec<&str> = OPS.iter().copied().filter(|o| !rows.contains(o)).collect();
        let extra: Vec<&str> = rows.iter().copied().filter(|r| !OPS.contains(r)).collect();
        assert!(
            missing.is_empty() && extra.is_empty(),
            "README `### Socket ops` table out of step with OPS: missing rows for {missing:?}, rows not in OPS: {extra:?}"
        );
        let mut seen = rows.clone();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), rows.len(), "duplicate op rows: {rows:?}");
    }

    // --- #388: `send_file` and `fetch_file` --------------------------------

    fn b64(data: &[u8]) -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(data)
    }

    /// Bytes no two runs share and no text decoder accepts.
    fn random_bytes(len: usize) -> Vec<u8> {
        use std::hash::{BuildHasher, Hasher};
        let seed = std::collections::hash_map::RandomState::new();
        let mut out = vec![0xff, 0x00];
        out.extend((0..len as u64).flat_map(|i| {
            let mut hasher = seed.build_hasher();
            hasher.write_u64(i);
            hasher.finish().to_le_bytes()
        }));
        out.truncate(len);
        out
    }

    async fn ask(
        write: &mut tokio::net::unix::OwnedWriteHalf,
        read: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
        req: Value,
    ) -> Value {
        send(write, req).await;
        recv(read).await
    }

    fn refusal(reply: &Value) -> &str {
        assert_eq!(reply["ok"], false, "{reply}");
        assert!(reply.get("data_base64").is_none(), "{reply}");
        reply["error"].as_str().unwrap()
    }

    #[tokio::test]
    async fn a_file_and_an_image_round_trip_encrypted() {
        let hs = FakeHomeserver::with_files().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        for data in [random_bytes(4096), Vec::new()] {
            let sent = ask(
                &mut write,
                &mut read,
                json!({"op": "send_file", "file_base64": b64(&data), "filename": "s.tar"}),
            )
            .await;
            assert_eq!(sent["ok"], true, "{sent}");
            assert_eq!(sent["size"], data.len());
            let sha = sent["sha256"].as_str().unwrap().to_owned();
            assert_eq!(sha.len(), 64);
            // What the homeserver holds is ciphertext of the event and bytes.
            {
                let files = hs.files.lock().unwrap();
                let files = files.as_ref().unwrap();
                assert_eq!(files.events.last().unwrap().1, "m.room.encrypted");
                if !data.is_empty() {
                    assert_ne!(files.media.last().unwrap(), &data);
                }
            }
            let got = ask(
                &mut write,
                &mut read,
                json!({"op": "fetch_file", "room": FAKE_ROOM,
                       "event_id": sent["event_id"], "sha256": sha.to_ascii_uppercase()}),
            )
            .await;
            assert_eq!(got["ok"], true, "{got}");
            assert_eq!(got["data_base64"], b64(&data));
            assert_eq!(got["size"], data.len());
            assert_eq!(got["sha256"], sha);
            assert_eq!(got["name"], "s.tar");
            assert_eq!(got["mimetype"], "application/octet-stream");
        }

        // #443: an image, on the connection that has already carried the
        // uploads above.
        let mut image = b"\x89PNG\r\n\x1a\n".to_vec();
        image.extend(random_bytes(4096));
        let sent = ask(
            &mut write,
            &mut read,
            json!({"op": "send_image", "id": 9, "content_type": "image/png",
                   "image_base64": b64(&image), "filename": "s.png"}),
        )
        .await;
        assert_eq!(sent["ok"], true, "{sent}");
        assert_eq!(sent["id"], 9);
        {
            let files = hs.files.lock().unwrap();
            let files = files.as_ref().unwrap();
            assert_eq!(files.events.last().unwrap().1, "m.room.encrypted");
            assert_ne!(files.media.last().unwrap(), &image);
        }
        let got = ask(
            &mut write,
            &mut read,
            json!({"op": "fetch_media", "room": FAKE_ROOM, "event_id": sent["event_id"]}),
        )
        .await;
        assert_eq!(got["ok"], true, "{got}");
        assert_eq!(got["data_base64"], b64(&image));
        assert_eq!(got["size"], image.len());
        assert_eq!(got["content_type"], "image/png");
        assert_eq!(got["name"], "s.png");

        // #533: the caption is the sender's header, with the caption under it
        // when there is one. `""` is no caption; whitespace is one.
        let colored = "<span data-mx-color=\"#21918c\">●</span> [log](javascript:alert(1))";
        for (kind, msgtype, filename, upload) in [
            (
                "file",
                "m.file",
                "s.tar",
                json!({"op": "send_file", "file_base64": b64(b"x"), "filename": "s.tar"}),
            ),
            (
                "image",
                "m.image",
                "s.png",
                json!({"op": "send_image", "content_type": "image/png",
                       "image_base64": b64(b"\x89PNG\r\n\x1a\nx"), "filename": "s.png"}),
            ),
        ] {
            // (request fields, `to` as shown, plain and HTML after the header)
            for (fields, to, plain, html) in [
                (json!({}), "everyone", "", ""),
                (json!({"caption": ""}), "everyone", "", ""),
                (json!({"caption": " "}), "everyone", "\n ", "<br/>"),
                (
                    json!({"caption": "**done**", "to": "research_agent"}),
                    "research-agent",
                    "\n**done**",
                    "<br/><p><strong>done</strong></p>",
                ),
                (
                    json!({"caption": colored, "to": "@alice:example.org"}),
                    "@alice:example.org",
                    "\n● [log](javascript:alert(1))",
                    "<br/><p><span data-mx-color=\"#21918c\">●</span> log</p>",
                ),
            ] {
                let mut req = upload.clone();
                let fields = fields.as_object().unwrap().clone();
                req.as_object_mut().unwrap().extend(fields);
                let sent = ask(&mut write, &mut read, req.clone()).await;
                assert_eq!(sent["ok"], true, "{sent}");
                let events = hs.requests_matching("PUT", "/send/m.room.message/");
                let event = events.last().expect("the upload's event");
                assert!(event.encrypted, "{event:?}");
                assert_eq!(
                    event.body["body"],
                    format!("writer-agent → {to} · {kind}{plain}"),
                    "{req}"
                );
                assert_eq!(
                    event.body["formatted_body"],
                    format!("<b>writer-agent → {to}</b> · <i>{kind}</i>{html}"),
                    "{req}"
                );
                assert_eq!(event.body["format"], "org.matrix.custom.html");
                assert_eq!(event.body["msgtype"], msgtype);
                assert_eq!(event.body["filename"], filename);
            }
        }
    }

    /// One reply line, read the way a stalled client reads it: one byte,
    /// nothing for a moment, then the rest. The reply has to be larger than
    /// the socket holds, so that the daemon is left waiting to write it.
    async fn reply_after_a_pause(read: &mut BufReader<tokio::net::unix::OwnedReadHalf>) -> String {
        use tokio::io::AsyncReadExt as _;

        let mut line = vec![read.read_u8().await.expect("the reply's first byte")];
        tokio::time::sleep(Duration::from_millis(60)).await;
        // Take what the socket accepted meanwhile. The test runtime has one
        // thread, so the daemon cannot write more until the next await.
        let buffered = read.buffer().len();
        line.extend_from_slice(read.buffer());
        read.consume(buffered);
        let mut chunk = vec![0; 64 * 1024];
        while let Ok(n @ 1..) = read.get_ref().try_read(&mut chunk) {
            line.extend_from_slice(&chunk[..n]);
        }
        assert!(
            !line.contains(&b'\n'),
            "all {} bytes of the reply fit in the socket, so the daemon never waited",
            line.len()
        );
        read.read_until(b'\n', &mut line)
            .await
            .expect("the rest of the reply");
        String::from_utf8(line).expect("a reply is UTF-8")
    }

    /// #505: a client that stops reading partway through a download. The
    /// daemon is left waiting on the socket with most of the reply unwritten;
    /// the reply still arrives as one line, byte for byte, and the connection
    /// goes on to serve the next request.
    #[tokio::test]
    async fn a_download_reaches_a_client_that_pauses_partway_through_the_reply() {
        // Encoded, several times what a socket buffers (about 200 KiB on
        // Linux, less on macOS). The 10 MiB limit would leave the daemon
        // waiting just the same, for ten times the encryption.
        const LEN: usize = 1024 * 1024;
        let hs = FakeHomeserver::with_files().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        let data = random_bytes(LEN);
        let mut image = b"\x89PNG\r\n\x1a\n".to_vec();
        image.extend(random_bytes(LEN));

        let file = ask(
            &mut write,
            &mut read,
            json!({"op": "send_file", "file_base64": b64(&data), "filename": "s.tar"}),
        )
        .await;
        assert_eq!(file["ok"], true, "{file}");
        let picture = ask(
            &mut write,
            &mut read,
            json!({"op": "send_image", "content_type": "image/png",
                   "image_base64": b64(&image), "filename": "s.png"}),
        )
        .await;
        assert_eq!(picture["ok"], true, "{picture}");

        let downloads = [
            (
                json!({"op": "fetch_file", "id": "file", "event_id": file["event_id"],
                       "sha256": file["sha256"]}),
                json!({"ok": true, "id": "file", "event_id": file["event_id"],
                       "name": "s.tar", "mimetype": "application/octet-stream",
                       "size": data.len(), "sha256": file["sha256"],
                       "data_base64": b64(&data)}),
            ),
            (
                json!({"op": "fetch_media", "id": "image", "event_id": picture["event_id"]}),
                json!({"ok": true, "id": "image", "event_id": picture["event_id"],
                       "name": "s.png", "content_type": "image/png",
                       "size": image.len(), "data_base64": b64(&image)}),
            ),
        ];
        for (request, expected) in downloads {
            send(&mut write, request).await;
            let reply = reply_after_a_pause(&mut read).await;
            // Not `assert_eq!`: a failure would print megabytes of base64.
            assert!(
                reply == format!("{expected}\n"),
                "the {} reply is not the line expected ({} bytes)",
                expected["id"],
                reply.len()
            );
        }

        let after = ask(&mut write, &mut read, json!({"op": "list_rooms", "id": 3})).await;
        assert_eq!(after["ok"], true, "{after}");
        assert_eq!(after["id"], 3);
    }

    #[tokio::test]
    async fn fetch_media_round_trips_an_image() {
        let hs = FakeHomeserver::with_files().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        let data = b"\x89PNG\r\n\x1a\n\xff\xff";
        let encoded = b64(data);
        // Put a multibyte character at the 200-character media name limit.
        let name = format!("{}é", "a".repeat(199));
        let sent = ask(
            &mut write,
            &mut read,
            json!({"op": "send_image", "content_type": "image/png",
                   "image_base64": encoded, "filename": format!("{name}.png")}),
        )
        .await;
        assert_eq!(sent["ok"], true, "{sent}");
        let got = ask(
            &mut write,
            &mut read,
            json!({"op": "fetch_media", "id": 7, "event_id": sent["event_id"]}),
        )
        .await;
        assert_eq!(
            got,
            json!({
                "ok": true, "id": 7, "event_id": sent["event_id"],
                "content_type": "image/png", "name": name,
                "size": data.len(), "data_base64": encoded,
            })
        );
        assert_eq!(hs.requests_matching("GET", "/download/").len(), 1);
    }

    /// #531: what `fetch_media` refuses from the request alone, and from the
    /// event's own description of its attachment.
    #[tokio::test]
    async fn fetch_media_refuses_a_bad_id_and_an_oversized_attachment_undownloaded() {
        let hs = FakeHomeserver::with_files().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        for (req, error) in [
            (
                json!({"op": "fetch_media", "id": 1}),
                "fetch_media requires `event_id`",
            ),
            (
                json!({"op": "fetch_media", "id": 1, "event_id": 7}),
                "fetch_media requires `event_id`",
            ),
            (
                json!({"op": "fetch_media", "id": 1, "event_id": "nope"}),
                "event_id \"nope\" is not an event id",
            ),
        ] {
            let reply = ask(&mut write, &mut read, req).await;
            assert_eq!(reply, json!({"ok": false, "id": 1, "error": error}));
        }
        assert!(hs.requests_matching("GET", "/event/").is_empty());

        // Neither `m.file` has the `body` the typed event requires, so which
        // error comes back shows which check ran first.
        let file = |size: usize| {
            json!({"msgtype": "m.file", "filename": "big.bin",
                   "url": "mxc://example.org/0", "info": {"size": size}})
        };
        hs.files.lock().unwrap().as_mut().unwrap().events.extend([
            (
                "$over".to_owned(),
                "m.room.message".to_owned(),
                file(super::MAX_FETCH_BYTES + 1),
            ),
            (
                "$within".to_owned(),
                "m.room.message".to_owned(),
                file(super::MAX_FETCH_BYTES),
            ),
            (
                "$text".to_owned(),
                "m.room.message".to_owned(),
                json!({"msgtype": "m.text", "body": "hi"}),
            ),
        ]);
        let reply = ask(
            &mut write,
            &mut read,
            json!({"op": "fetch_media", "id": 2, "event_id": "$over"}),
        )
        .await;
        assert_eq!(
            reply,
            json!({
                "ok": false, "id": 2,
                "error": "attachment is 10485761 bytes; fetch_media returns at most 10 MiB",
            })
        );
        let reply = ask(
            &mut write,
            &mut read,
            json!({"op": "fetch_media", "event_id": "$within"}),
        )
        .await;
        assert!(
            refusal(&reply).starts_with("deserializing the event"),
            "{reply}"
        );
        let reply = ask(
            &mut write,
            &mut read,
            json!({"op": "fetch_media", "event_id": "$text"}),
        )
        .await;
        assert_eq!(refusal(&reply), "that event carries no image or file");
        assert_eq!(hs.requests_matching("GET", "/event/").len(), 3);
        assert!(hs.requests_matching("GET", "/download/").is_empty());
    }

    #[tokio::test]
    async fn fetch_file_refuses_a_wrong_hash_and_a_wrong_event() {
        let hs = FakeHomeserver::with_files().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        let file = ask(
            &mut write,
            &mut read,
            json!({"op": "send_file", "file_base64": b64(b"payload")}),
        )
        .await;
        let text = ask(
            &mut write,
            &mut read,
            json!({"op": "send", "to": "*", "body": "hi"}),
        )
        .await;
        let image = ask(
            &mut write,
            &mut read,
            json!({"op": "send_image", "content_type": "image/png",
                   "image_base64": b64(b"\x89PNG\r\n\x1a\nx")}),
        )
        .await;
        let zero = "0".repeat(64);
        for (event_id, sha, expected) in [
            (&file["event_id"], zero.as_str(), "sha256 mismatch"),
            (&file["event_id"], "abc", "64 hex"),
            (&text["event_id"], zero.as_str(), "`m.file` events only"),
            (&image["event_id"], zero.as_str(), "`m.file` events only"),
        ] {
            let reply = ask(
                &mut write,
                &mut read,
                json!({"op": "fetch_file", "event_id": event_id, "sha256": sha}),
            )
            .await;
            assert!(refusal(&reply).contains(expected), "{reply}");
        }
        // A reaction, and a plaintext event slipped into the encrypted room.
        hs.files.lock().unwrap().as_mut().unwrap().events.extend([
            (
                "$react".to_owned(),
                "m.reaction".to_owned(),
                json!({"m.relates_to": {"rel_type": "m.annotation", "event_id": "$e", "key": "x"}}),
            ),
            (
                "$plain".to_owned(),
                "m.room.message".to_owned(),
                json!({"msgtype": "m.file", "body": "a", "url": "mxc://example.org/0",
                       "info": {"size": 7}}),
            ),
        ]);
        for (event_id, expected) in [
            ("$react", "not a readable message"),
            ("$plain", "not sent encrypted"),
        ] {
            let reply = ask(
                &mut write,
                &mut read,
                json!({"op": "fetch_file", "event_id": event_id, "sha256": zero}),
            )
            .await;
            assert!(refusal(&reply).contains(expected), "{reply}");
        }
    }

    #[tokio::test]
    async fn file_ops_refuse_an_unencrypted_or_unknown_room() {
        let hs = FakeHomeserver::unencrypted().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        let sha = "0".repeat(64);
        for (room, expected) in [
            (FAKE_ROOM, "refuses unencrypted room"),
            ("!nope:x", "no joined room matching"),
        ] {
            for req in [
                json!({"op": "send_file", "room": room, "file_base64": b64(b"x")}),
                json!({"op": "fetch_file", "room": room, "event_id": "$e", "sha256": sha}),
            ] {
                let reply = ask(&mut write, &mut read, req).await;
                assert!(refusal(&reply).contains(expected), "{reply}");
            }
        }
        assert!(hs.requests_matching("POST", "/media/v3/upload").is_empty());
        assert!(hs.requests_matching("PUT", "/send/").is_empty());
    }

    // --- #396: nothing is sent into an unencrypted room (D6) ----------------

    /// Every op that puts content into a room is refused for `room`, naming
    /// it, with nothing uploaded or sent and no thread-root claim left held.
    async fn assert_sends_refused(hs: &FakeHomeserver, room: &str) {
        let registry = tts_registry("cat", tts::SpeakWhen::Always, 10);
        let (mut write, mut read) = spawn_live_conn_with(hs, registry.clone()).await;
        let send_req = |speak: bool| {
            json!({"op": "send", "room": room, "to": "*", "type": "handoff",
                   "task_id": NEW_TASK, "body": "hi", "speak": speak})
        };
        for (op, req) in [
            ("send", send_req(false)),
            ("send", send_req(true)),
            (
                "send",
                json!({"op": "send", "room": room, "to": "*", "body": "hi"}),
            ),
            (
                "send_image",
                json!({"op": "send_image", "room": room, "content_type": "image/png",
                       "image_base64": b64(b"\x89PNG\r\n\x1a\nx")}),
            ),
            (
                "react",
                json!({"op": "react", "room": room, "event_id": FAKE_OTHER_EVENT, "key": "x"}),
            ),
        ] {
            let reply = ask(&mut write, &mut read, req).await;
            assert_eq!(
                refusal(&reply),
                format!("{op} refuses unencrypted room {room}")
            );
        }
        assert!(hs.requests_matching("POST", "/media/v3/upload").is_empty());
        assert!(hs.requests_matching("PUT", "/send/").is_empty());
        assert!(registry.root_claims.claim(room, NEW_TASK).is_ok());
    }

    #[tokio::test]
    async fn send_ops_refuse_an_unencrypted_room() {
        assert_sends_refused(&FakeHomeserver::unencrypted().await, FAKE_ROOM).await;
    }

    #[tokio::test]
    async fn send_ops_refuse_a_space_which_stays_manageable() {
        let hs = FakeHomeserver::with_space(FakeSpaceState::new()).await;
        assert_sends_refused(&hs, FAKE_SPACE).await;

        // Space management still works on the same unencrypted Space.
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        // #484: the two listings are checked whole, arrays included.
        assert_eq!(
            ask(&mut write, &mut read, json!({"op": "list_rooms"})).await,
            json!({
                "ok": true,
                "id": null,
                "rooms": [{
                    "room_id": FAKE_SPACE,
                    "name": null,
                    "encrypted": false,
                    "type": "space",
                    "parent_space": null,
                }],
            })
        );
        for req in [
            json!({"op": "members", "room": FAKE_SPACE}),
            // No `room`: the Space is the sole joined room.
            json!({"op": "members"}),
        ] {
            assert_eq!(
                ask(&mut write, &mut read, req).await,
                json!({
                    "ok": true,
                    "id": null,
                    "room_id": FAKE_SPACE,
                    "members": [
                        {"user_id": FAKE_BOT, "membership": "join", "display_name": null},
                    ],
                })
            );
        }
        for req in [
            json!({"op": "status"}),
            json!({"op": "invite", "room": FAKE_SPACE, "user": "@alice:example.org"}),
            json!({"op": "create_room", "name": "child", "parent": FAKE_SPACE}),
            json!({"op": "add_to_space", "space": FAKE_SPACE, "room": FAKE_CHILD}),
        ] {
            let reply = ask(&mut write, &mut read, req).await;
            assert_eq!(reply["ok"], true, "{reply}");
        }
        // The linked room is listed after its Space, and names it as parent
        // once a sync has brought both halves of the link back.
        let listed = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let reply = ask(&mut write, &mut read, json!({"op": "list_rooms"})).await;
                if !reply["rooms"][1]["parent_space"].is_null() {
                    break reply;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the Space link is synced");
        assert_eq!(
            listed,
            json!({
                "ok": true,
                "id": null,
                "rooms": [
                    {
                        "room_id": FAKE_SPACE,
                        "name": null,
                        "encrypted": false,
                        "type": "space",
                        "parent_space": null,
                    },
                    {
                        "room_id": FAKE_CHILD,
                        "name": "child",
                        "encrypted": true,
                        "type": "room",
                        "parent_space": FAKE_SPACE,
                    },
                ],
            })
        );
        let reply = ask(
            &mut write,
            &mut read,
            json!({"op": "leave", "room": FAKE_SPACE}),
        )
        .await;
        assert_eq!(reply["ok"], true, "{reply}");
    }

    #[tokio::test]
    async fn send_ops_succeed_in_an_encrypted_room() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        for req in [
            json!({"op": "send", "to": "*", "body": "hi"}),
            json!({"op": "send", "room": null, "to": "*", "body": "hi"}),
            json!({"op": "send", "room": FAKE_ROOM, "to": "*", "body": "hi"}),
            json!({"op": "react", "room": FAKE_ROOM, "event_id": FAKE_OTHER_EVENT, "key": "x"}),
        ] {
            let reply = ask(&mut write, &mut read, req).await;
            assert_eq!(reply["ok"], true, "{reply}");
            assert_eq!(reply["room_id"], FAKE_ROOM, "{reply}");
        }
        let messages = hs.requests_matching("PUT", "/send/m.room.message/");
        assert_eq!(messages.len(), 3);
        assert!(messages.iter().all(|message| message.encrypted));
        // Reactions are never encrypted by matrix-sdk, even here.
        assert!(!hs.requests_matching("PUT", "/send/m.reaction/")[0].encrypted);
    }

    /// #646: each request would succeed if the daemon ignored the bad field.
    #[tokio::test]
    async fn wrong_optional_types_fail_before_sending_uploading_or_reading() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        let text = json!({"op": "send", "to": "*", "body": "hi"});
        let image =
            json!({"op": "send_image", "image_base64": png_b64(), "content_type": "image/png"});
        let file = json!({"op": "send_file", "file_base64": b64(b"x")});
        for (base, field, bad) in [
            (&text, "task_id", json!(629)),
            (&text, "thread_root", json!({})),
            (&text, "type", json!(["task"])),
            (&text, "wake", json!("true")),
            (&image, "caption", json!(1)),
            (&image, "filename", json!([])),
            (&image, "reply_to", json!({})),
            (&file, "filename", json!(1)),
            (&file, "caption", json!([])),
            (&json!({"op": "read"}), "limit", json!("5")),
        ] {
            let mut req = base.clone();
            req[field] = bad;
            let reply = ask(&mut write, &mut read, req).await;
            assert!(
                refusal(&reply).starts_with(&format!("`{field}` must be ")),
                "{base} {field}: {reply}"
            );
        }
        assert_no_room_requests(&hs);
    }

    #[tokio::test]
    async fn wrong_optional_types_fail_before_creating_or_leaving_rooms() {
        let hs = FakeHomeserver::with_space(FakeSpaceState::new()).await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        for (field, req) in [
            (
                "invite",
                json!({"op": "create_room", "name": "ops", "invite": "@alice:example.org"}),
            ),
            (
                "space",
                json!({"op": "create_room", "name": "ops", "space": "true"}),
            ),
            (
                "reason",
                json!({"op": "leave", "room": FAKE_SPACE, "reason": {}}),
            ),
        ] {
            let reply = ask(&mut write, &mut read, req).await;
            assert!(
                refusal(&reply).starts_with(&format!("`{field}` must be ")),
                "{field}: {reply}"
            );
        }
        assert_no_room_requests(&hs);
    }

    #[tokio::test]
    async fn send_accepts_null_and_valid_optional_fields() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        let reply = ask(
            &mut write,
            &mut read,
            json!({"op": "send", "to": "*", "body": "hi", "type": null,
                   "task_id": null, "thread_root": null, "wake": null, "speak": null}),
        )
        .await;
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["type"], "chat");
        assert!(reply.get("degraded_from").is_none());

        let reply = ask(
            &mut write,
            &mut read,
            json!({"op": "send", "to": "*", "body": "next", "type": "task",
                   "task_id": "629", "thread_root": "$root", "wake": true, "speak": false}),
        )
        .await;
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["type"], "task");
        let sent = hs.requests_matching("PUT", "/send/m.room.message/");
        assert_eq!(sent.len(), 2);
        let first = &sent[0].body;
        assert!(first.get("m.relates_to").is_none());
        assert!(first[envelope::ENVELOPE_KEY].get("task_id").is_none());
        assert!(first[envelope::ENVELOPE_KEY].get("wake").is_none());
        let next = &sent[1].body;
        assert_eq!(next["m.relates_to"]["event_id"], "$root");
        assert_eq!(next[envelope::ENVELOPE_KEY]["task_id"], "629");
        assert_eq!(next[envelope::ENVELOPE_KEY]["wake"], true);
    }

    #[tokio::test]
    async fn create_room_accepts_null_and_valid_optional_fields() {
        for (space, invite, kind) in [
            (Value::Null, Value::Null, "room"),
            (json!(true), json!(["@alice:example.org"]), "space"),
        ] {
            let hs = FakeHomeserver::with_space(FakeSpaceState::new()).await;
            let (mut write, mut read) = spawn_live_conn(&hs).await;
            let reply = ask(
                &mut write,
                &mut read,
                json!({"op": "create_room", "name": "ops", "space": space, "invite": invite}),
            )
            .await;
            assert_eq!(reply["ok"], true, "{reply}");
            assert_eq!(reply["type"], kind);
            let creates = hs.requests_matching("POST", "/createRoom");
            assert_eq!(creates.len(), 1);
            assert_eq!(creates[0].body["invite"], invite);
        }
    }

    /// #572: `send` moves `to`, `body`, `task_id` and `meta` out of the parsed
    /// request instead of copying them. This reads back what the homeserver
    /// was sent: the envelope is whole, down to the `meta` fields validation
    /// never looks at, and `from` is the connection's persona whatever the
    /// request claims.
    #[tokio::test]
    async fn a_completion_sent_over_the_socket_reaches_the_room_whole() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        let mut meta = crate::test_support::completion_meta();
        meta["visibility"] = json!("public");
        meta["x_trace"] = json!({"parent": {"id": 7}, "tags": ["a", "b"]});
        let reply = ask(
            &mut write,
            &mut read,
            json!({"op": "send", "room": FAKE_ROOM, "from": "admin", "to": "research_agent",
                   "type": "completion", "task_id": "refactor_17", "body": "shipped it",
                   "meta": meta}),
        )
        .await;
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["type"], "completion", "{reply}");
        assert_eq!(reply["room_id"], FAKE_ROOM, "{reply}");

        let sent = hs.requests_matching("PUT", "/send/m.room.message/");
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert!(sent[0].encrypted, "{sent:?}");
        assert_eq!(
            sent[0].body[envelope::ENVELOPE_KEY],
            json!({"v": 1, "from": "writer_agent", "to": "research_agent",
                   "type": "completion", "task_id": "refactor_17", "body": "shipped it",
                   "meta": meta})
        );
        let plain = sent[0].body["body"].as_str().expect("a plain-text body");
        assert!(plain.contains("shipped it"), "{plain}");
        // The first send for a task is its thread root and relates to nothing.
        assert!(sent[0].body.get("m.relates_to").is_none(), "{sent:?}");
    }

    #[tokio::test]
    async fn an_oversized_file_is_refused_and_not_uploaded() {
        let hs = FakeHomeserver::with_files().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        let data = vec![0u8; file::MAX_FILE_BYTES + 1];
        let reply = ask(
            &mut write,
            &mut read,
            json!({"op": "send_file", "file_base64": b64(&data)}),
        )
        .await;
        assert!(refusal(&reply).contains("larger than"), "{reply}");
        assert!(hs.requests_matching("POST", "/media/v3/upload").is_empty());
    }

    /// A client that knows neither op: the file it did not send shows up in
    /// `read` and `check` as metadata, and `fetch_media` will not open it,
    /// even when it is an archive that is valid UTF-8.
    #[tokio::test]
    async fn a_received_file_is_metadata_only_to_the_existing_ops() {
        let hs = FakeHomeserver::with_files().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        for data in [
            b"\x7fELF\x02\x01\x01\x00".to_vec(),
            b"ustar all-ascii archive".to_vec(),
        ] {
            let sent = ask(
                &mut write,
                &mut read,
                json!({"op": "send_file", "file_base64": b64(&data), "filename": "a.tar"}),
            )
            .await;
            let reply = ask(
                &mut write,
                &mut read,
                json!({"op": "fetch_media", "event_id": sent["event_id"]}),
            )
            .await;
            assert!(refusal(&reply).contains("isn't served"), "{reply}");

            let history = ask(&mut write, &mut read, json!({"op": "read"})).await;
            let row = history["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["event_id"] == sent["event_id"])
                .unwrap_or_else(|| panic!("{history}"));
            let attachment = json!({"msgtype": "m.file", "name": "a.tar",
                "mimetype": "application/octet-stream", "size": data.len()});
            assert_eq!(row["attachment"], attachment);
            assert!(!history.to_string().contains(&b64(&data)));
            // `check` entries take their `matrix.attachment` from this.
            let content = json!({"msgtype": "m.file", "body": "h", "filename": "a.tar",
                "info": {"mimetype": "application/octet-stream", "size": data.len()},
                "file": {"url": "mxc://example.org/0"}});
            let meta = envelope::matrix_meta_from_content(&content);
            assert_eq!(meta.attachment, Some(attachment));
        }
    }

    // --- #277: speech on `send` ----------------------------------------------

    /// A registry with `[tts]` configured around `script` — a `/bin/sh -c`
    /// body with the spoken text on stdin — under the given policy.
    fn tts_registry(script: &str, when: tts::SpeakWhen, timeout_seconds: u64) -> Arc<Registry> {
        let synth = tts::Synthesizer::open(tts::TtsConfig {
            command: vec!["/bin/sh".into(), "-c".into(), script.to_owned()],
            when,
            max_chars: tts::DEFAULT_MAX_CHARS,
            timeout_seconds,
            max_bytes: tts::DEFAULT_MAX_BYTES,
            content_type: tts::DEFAULT_CONTENT_TYPE.to_owned(),
        })
        .unwrap();
        let registry = Registry::new(
            vec!["writer_agent".into()],
            Mailbox::open_in_memory().unwrap(),
        );
        registry.set_tts(synth);
        registry
    }

    /// The human's latest inbound message in `FAKE_ROOM` was a voice note
    /// (`audio`) or was not — what `on_message` records for `voice_reply`.
    async fn human_sent(registry: &Registry, audio: bool) {
        registry.threads.lock().await.observe_inbound_media(
            FAKE_ROOM,
            if audio { "$voice" } else { "$typed" },
            false,
            "@alice:example.org",
            audio,
        );
    }

    async fn send_and_recv(
        write: &mut tokio::net::unix::OwnedWriteHalf,
        read: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
        req: Value,
    ) -> Value {
        send(write, req).await;
        recv(read).await
    }

    /// The order of the Matrix requests a speaking send makes, by kind.
    fn send_order(hs: &FakeHomeserver) -> Vec<&'static str> {
        hs.requests
            .lock()
            .unwrap()
            .iter()
            .filter_map(|r| match (r.method.as_str(), r.path.as_str()) {
                ("PUT", p) if p.contains("/send/m.room.message/") => {
                    Some(if r.body["msgtype"] == "m.audio" {
                        "audio"
                    } else {
                        "text"
                    })
                }
                ("POST", "/_matrix/media/v3/upload") => Some("upload"),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn replying_to_a_voice_note_posts_the_text_first_then_a_voice_message() {
        let hs = FakeHomeserver::start().await;
        // /bin/cat "speaks" its stdin verbatim.
        let registry = tts_registry("cat", tts::SpeakWhen::VoiceReply, 10);
        human_sent(&registry, true).await;
        let (mut write, mut read) = spawn_live_conn_with(&hs, registry).await;
        let reply = send_and_recv(
            &mut write,
            &mut read,
            json!({
                "op": "send", "id": 5, "room": FAKE_ROOM, "to": "@alice:example.org",
                "body": "**Done.** It works.",
            }),
        )
        .await;
        assert_eq!(reply["ok"], json!(true), "{reply}");
        assert_eq!(reply["event_id"], json!(FAKE_TEXT_ID));
        assert_eq!(reply["audio_event_id"], json!(FAKE_AUDIO_ID));
        assert!(reply.get("audio_error").is_none(), "{reply}");

        // Text first, then the upload, then the audio — the text is in the
        // room before any synthesis is even attempted.
        assert_eq!(send_order(&hs), ["text", "upload", "audio"]);

        let sent = hs.requests_matching("PUT", "/send/m.room.message/");
        // #396: both events went out encrypted; what follows is their content.
        assert!(sent.iter().all(|r| r.encrypted), "{sent:?}");
        // The text event is the ordinary envelope, with the full body
        // exactly as the agent wrote it (Markdown included).
        assert_eq!(
            sent[0].body["org.safehouse.envelope"]["body"],
            "**Done.** It works."
        );
        // The audio is an MSC3245 voice message related to the text, marked
        // as daemon output, and carrying no envelope of its own.
        let audio = &sent[1].body;
        assert_eq!(audio["msgtype"], "m.audio");
        assert_eq!(audio["org.matrix.msc3245.voice"], json!({}));
        assert_eq!(audio["body"], "voice-reply.ogg");
        assert_eq!(audio["info"]["mimetype"], "audio/ogg");
        assert_eq!(audio["file"]["url"], FAKE_MXC);
        assert!(audio.get("url").is_none(), "{audio}");
        assert_eq!(
            audio["m.relates_to"],
            json!({"m.in_reply_to": {"event_id": FAKE_TEXT_ID}})
        );
        assert_eq!(
            audio[tts::TTS_KEY],
            json!({"v": 1, "from": "writer_agent", "source_event_id": FAKE_TEXT_ID})
        );
        assert!(audio.get("org.safehouse.envelope").is_none(), "{audio}");
        // Only the spoken words were handed to the engine, and the advertised
        // size is the real one.
        let spoken = tts::spoken_text("**Done.** It works.", 2000);
        assert_eq!(spoken, "Done. It works.");
        assert_eq!(audio["info"]["size"], json!(spoken.len()));
    }

    #[tokio::test]
    async fn a_typed_message_before_the_reply_keeps_it_text_only() {
        let hs = FakeHomeserver::start().await;
        let registry = tts_registry("cat", tts::SpeakWhen::VoiceReply, 10);
        human_sent(&registry, false).await;
        let (mut write, mut read) = spawn_live_conn_with(&hs, registry).await;
        let reply = send_and_recv(
            &mut write,
            &mut read,
            json!({"op": "send", "room": FAKE_ROOM, "to": "@alice:example.org", "body": "ok"}),
        )
        .await;
        assert_eq!(reply["ok"], json!(true), "{reply}");
        assert_eq!(reply["event_id"], json!(FAKE_TEXT_ID));
        assert!(reply.get("audio_event_id").is_none(), "{reply}");
        assert!(reply.get("audio_error").is_none(), "{reply}");
        assert_eq!(send_order(&hs), ["text"]);
    }

    #[tokio::test]
    async fn speech_follows_the_addressed_turn_while_text_delivery_is_in_flight() {
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let hs = FakeHomeserver::with_text_send_barrier(Some(barrier.clone())).await;
        let registry = tts_registry("cat", tts::SpeakWhen::VoiceReply, 10);
        let (mut write, mut read) = spawn_live_conn_with(&hs, registry.clone()).await;
        timeout(Duration::from_secs(10), async {
            for was_audio in [true, false] {
                human_sent(&registry, was_audio).await;
                let req = json!({"op": "send", "room": FAKE_ROOM, "to": "@alice:example.org", "body": "ok"});
                send(&mut write, req).await;
                barrier.wait().await;
                human_sent(&registry, !was_audio).await;
                barrier.wait().await;
                let reply = recv(&mut read).await;
                assert_eq!(reply["event_id"], FAKE_TEXT_ID, "{reply}");
                assert_eq!(
                    reply.get("audio_event_id").and_then(Value::as_str),
                    was_audio.then_some(FAKE_AUDIO_ID),
                    "{reply}"
                );
                assert!(reply.get("audio_error").is_none(), "{reply}");
            }
        })
        .await
        .expect("inbound observations and text sends must both make progress");
        assert_eq!(send_order(&hs), ["text", "upload", "audio", "text"]);
    }

    #[tokio::test]
    async fn a_failing_synthesizer_keeps_the_text_and_names_the_failure() {
        let hs = FakeHomeserver::start().await;
        let registry = tts_registry(
            "cat >/dev/null; echo 'model not found' >&2; exit 2",
            tts::SpeakWhen::VoiceReply,
            10,
        );
        human_sent(&registry, true).await;
        let (mut write, mut read) = spawn_live_conn_with(&hs, registry).await;
        let reply = send_and_recv(
            &mut write,
            &mut read,
            json!({"op": "send", "room": FAKE_ROOM, "to": "@alice:example.org", "body": "ok"}),
        )
        .await;
        // The send succeeded: the text is in the room. Only the audio failed.
        assert_eq!(reply["ok"], json!(true), "{reply}");
        assert_eq!(reply["event_id"], json!(FAKE_TEXT_ID));
        assert!(reply.get("audio_event_id").is_none(), "{reply}");
        let err = reply["audio_error"].as_str().unwrap();
        assert!(err.contains("exited with exit status: 2"), "{err}");
        assert!(err.contains("model not found"), "{err}");
        assert_eq!(send_order(&hs), ["text"]);
    }

    #[tokio::test]
    async fn a_hung_synthesizer_is_cut_off_and_the_text_stays() {
        let hs = FakeHomeserver::start().await;
        let registry = tts_registry("cat >/dev/null; sleep 30", tts::SpeakWhen::Always, 1);
        let (mut write, mut read) = spawn_live_conn_with(&hs, registry).await;
        let begun = Instant::now();
        let reply = send_and_recv(
            &mut write,
            &mut read,
            json!({"op": "send", "room": FAKE_ROOM, "to": "@alice:example.org", "body": "ok"}),
        )
        .await;
        assert_eq!(reply["ok"], json!(true), "{reply}");
        assert_eq!(reply["event_id"], json!(FAKE_TEXT_ID));
        let err = reply["audio_error"].as_str().unwrap();
        assert!(err.contains("tts.timeout_seconds"), "{err}");
        assert!(
            begun.elapsed() < Duration::from_secs(10),
            "{:?}",
            begun.elapsed()
        );
        assert_eq!(send_order(&hs), ["text"]);
    }

    #[tokio::test]
    async fn an_oversized_synthesis_is_not_uploaded_and_the_text_stays() {
        let hs = FakeHomeserver::start().await;
        let synth = tts::Synthesizer::open(tts::TtsConfig {
            command: vec![
                "/bin/sh".into(),
                "-c".into(),
                "head -c 100000 /dev/zero".into(),
            ],
            when: tts::SpeakWhen::Always,
            max_chars: tts::DEFAULT_MAX_CHARS,
            timeout_seconds: 10,
            max_bytes: 1024,
            content_type: tts::DEFAULT_CONTENT_TYPE.to_owned(),
        })
        .unwrap();
        let registry = Registry::new(
            vec!["writer_agent".into()],
            Mailbox::open_in_memory().unwrap(),
        );
        registry.set_tts(synth);
        let (mut write, mut read) = spawn_live_conn_with(&hs, registry).await;
        let reply = send_and_recv(
            &mut write,
            &mut read,
            json!({"op": "send", "room": FAKE_ROOM, "to": "@alice:example.org", "body": "ok"}),
        )
        .await;
        assert_eq!(reply["ok"], json!(true), "{reply}");
        assert!(
            reply["audio_error"]
                .as_str()
                .unwrap()
                .contains("tts.max_bytes"),
            "{reply}"
        );
        assert!(hs
            .requests_matching("POST", "/_matrix/media/v3/upload")
            .is_empty());
        assert_eq!(send_order(&hs), ["text"]);
    }

    #[tokio::test]
    async fn an_explicit_speak_without_tts_configured_still_sends_the_text() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        let reply = send_and_recv(
            &mut write,
            &mut read,
            json!({"op": "send", "room": FAKE_ROOM, "to": "@alice:example.org", "body": "ok", "speak": true}),
        )
        .await;
        assert_eq!(reply["ok"], json!(true), "{reply}");
        assert_eq!(reply["event_id"], json!(FAKE_TEXT_ID));
        assert_eq!(reply["audio_error"], json!("tts is not configured"));
        assert_eq!(send_order(&hs), ["text"]);
    }

    #[tokio::test]
    async fn without_a_speak_request_an_unconfigured_daemon_adds_nothing() {
        let hs = FakeHomeserver::start().await;
        let (mut write, mut read) = spawn_live_conn(&hs).await;
        let reply = send_and_recv(
            &mut write,
            &mut read,
            json!({"op": "send", "room": FAKE_ROOM, "to": "@alice:example.org", "body": "ok"}),
        )
        .await;
        assert_eq!(reply["ok"], json!(true), "{reply}");
        // The reply is byte-for-byte what a daemon without #277 returned.
        assert!(reply.get("audio_event_id").is_none(), "{reply}");
        assert!(reply.get("audio_error").is_none(), "{reply}");
    }

    #[tokio::test]
    async fn speak_overrides_the_policy_both_ways_and_for_any_type() {
        // `explicit` never speaks on its own, but `speak: true` speaks —
        // even for a non-chat type and with no voice note answered.
        let hs = FakeHomeserver::start().await;
        let registry = tts_registry("cat", tts::SpeakWhen::Explicit, 10);
        let (mut write, mut read) = spawn_live_conn_with(&hs, registry).await;
        let reply = send_and_recv(
            &mut write,
            &mut read,
            json!({"op": "send", "room": FAKE_ROOM, "to": "@alice:example.org", "body": "do it",
                   "type": "task", "task_id": "t1", "speak": true}),
        )
        .await;
        assert_eq!(reply["audio_event_id"], json!(FAKE_AUDIO_ID), "{reply}");
        // A `task_id` send with no known root becomes the thread root, so
        // its voice reply threads under the text event itself.
        let audio = &hs.requests_matching("PUT", "/send/m.room.message/")[1].body;
        assert_eq!(
            audio["m.relates_to"],
            envelope::thread_relation(FAKE_TEXT_ID, FAKE_TEXT_ID)
        );

        // `voice_reply` after a voice note would speak, but `speak: false` declines.
        let hs = FakeHomeserver::start().await;
        let registry = tts_registry("cat", tts::SpeakWhen::VoiceReply, 10);
        human_sent(&registry, true).await;
        let (mut write, mut read) = spawn_live_conn_with(&hs, registry).await;
        let reply = send_and_recv(
            &mut write,
            &mut read,
            json!({"op": "send", "room": FAKE_ROOM, "to": "@alice:example.org", "body": "ok", "speak": false}),
        )
        .await;
        assert_eq!(reply["ok"], json!(true), "{reply}");
        assert!(
            reply.get("audio_event_id").is_none() && reply.get("audio_error").is_none(),
            "{reply}"
        );
        assert_eq!(send_order(&hs), ["text"]);
    }

    #[tokio::test]
    async fn always_speaks_for_chat_only() {
        let hs = FakeHomeserver::start().await;
        let registry = tts_registry("cat", tts::SpeakWhen::Always, 10);
        let (mut write, mut read) = spawn_live_conn_with(&hs, registry).await;
        let reply = send_and_recv(
            &mut write,
            &mut read,
            json!({"op": "send", "room": FAKE_ROOM, "to": "@alice:example.org", "body": "hi"}),
        )
        .await;
        assert_eq!(reply["audio_event_id"], json!(FAKE_AUDIO_ID), "{reply}");
        let reply = send_and_recv(
            &mut write,
            &mut read,
            json!({"op": "send", "room": FAKE_ROOM, "to": "@alice:example.org", "body": "do it",
                   "type": "task", "task_id": "t2"}),
        )
        .await;
        assert_eq!(reply["ok"], json!(true), "{reply}");
        assert!(
            reply.get("audio_event_id").is_none() && reply.get("audio_error").is_none(),
            "{reply}"
        );
        assert_eq!(send_order(&hs), ["text", "upload", "audio", "text"]);
    }

    #[tokio::test]
    async fn first_threaded_reply_to_a_main_timeline_voice_note_speaks() {
        let hs = FakeHomeserver::start().await;
        // 100 ms of mono silence encoded with FFmpeg's libopus encoder.
        let registry = tts_registry(
            "cat tests/fixtures/silence-100ms.ogg",
            tts::SpeakWhen::VoiceReply,
            10,
        );
        registry.threads.lock().await.observe_inbound_media(
            FAKE_ROOM,
            "$root",
            false,
            "@alice:example.org",
            true,
        );
        let (mut write, mut read) = spawn_live_conn_with(&hs, registry).await;
        let reply = send_and_recv(
            &mut write,
            &mut read,
            json!({"op": "send", "room": FAKE_ROOM, "to": "@alice:example.org", "body": "ok",
                   "thread_root": "$root"}),
        )
        .await;
        assert_eq!(reply["audio_event_id"], json!(FAKE_AUDIO_ID), "{reply}");
        let sent = hs.requests_matching("PUT", "/send/m.room.message/");
        assert_eq!(
            sent[0].body["m.relates_to"],
            envelope::thread_relation("$root", "$root")
        );
        assert_eq!(
            sent[1].body["org.matrix.msc1767.audio"],
            json!({"duration": 100})
        );
        // The bubble lands in the thread, right under the text reply.
        assert_eq!(
            sent[1].body["m.relates_to"],
            envelope::thread_relation("$root", FAKE_TEXT_ID)
        );
    }

    #[test]
    fn a_broadcast_or_a_persona_reply_never_answers_a_voice_note() {
        // `to: "*"` and `to: <persona>` name no one whose voice note could be
        // answered, so `voice_reply` has nothing to go on — even right after
        // a voice note from alice.
        let mut threads = ThreadState::default();
        threads.observe_inbound_media(FAKE_ROOM, "$human", false, "@alice:example.org", true);
        assert!(threads.inbound_was_voice(FAKE_ROOM, None, "@alice:example.org"));
        assert!(!threads.inbound_was_voice(FAKE_ROOM, None, "*"));
        assert!(!threads.inbound_was_voice(FAKE_ROOM, None, "writer_agent"));
        assert!(!threads.inbound_was_voice("!elsewhere:example.org", None, "@alice:example.org"));
        // A voice note in a thread is tracked by thread, not by sender.
        threads.observe_inbound_media(FAKE_ROOM, "$t", true, "@bob:example.org", true);
        assert!(threads.inbound_was_voice(FAKE_ROOM, Some("$t"), "*"));
        assert!(!threads.inbound_was_voice(FAKE_ROOM, Some("$other"), "@bob:example.org"));
        // A typed message resets the slot; an own reply is never recorded here.
        threads.observe_inbound_media(FAKE_ROOM, "$t", true, "@bob:example.org", false);
        assert!(!threads.inbound_was_voice(FAKE_ROOM, Some("$t"), "*"));
    }

    #[tokio::test]
    async fn a_non_boolean_speak_is_a_request_error_before_anything_is_sent() {
        let (mut write, mut read, _registry) = spawn_conn(vec!["writer_agent".to_owned()]).await;
        send(
            &mut write,
            json!({"op": "hello", "persona": "writer_agent"}),
        )
        .await;
        assert_eq!(recv(&mut read).await["ok"], json!(true));
        for bad in [json!("yes"), json!(1), json!([true])] {
            send(
                &mut write,
                json!({"op": "send", "to": "research_agent", "body": "hi", "speak": bad}),
            )
            .await;
            let reply = recv(&mut read).await;
            assert_eq!(reply["ok"], json!(false), "{reply}");
            assert!(
                reply["error"]
                    .as_str()
                    .unwrap()
                    .contains("`speak` must be a boolean"),
                "{reply}"
            );
        }
        // `null` is "unsaid", not an error.
        let built = build_send_envelope(
            "writer_agent",
            &mut json!({"to": "x", "body": "hi", "speak": null}),
        );
        assert_eq!(built.unwrap().speak, None);
        let built = build_send_envelope(
            "writer_agent",
            &mut json!({"to": "x", "body": "hi", "speak": true}),
        );
        assert_eq!(built.unwrap().speak, Some(true));
        assert_eq!(
            build_send_envelope("writer_agent", &mut json!({"to": "x", "body": "hi"}))
                .unwrap()
                .speak,
            None
        );
    }

    #[tokio::test]
    async fn the_voice_relation_threads_or_replies() {
        assert_eq!(
            reply_relation(Some("$root"), true, "$text"),
            envelope::thread_relation("$root", "$text")
        );
        assert_eq!(
            reply_relation(None, true, "$text"),
            envelope::thread_relation("$text", "$text")
        );
        assert_eq!(
            reply_relation(None, false, "$text"),
            json!({"m.in_reply_to": {"event_id": "$text"}})
        );
    }

    #[tokio::test]
    async fn read_does_not_queue_a_tts_voice_reply_for_transcription() {
        // The loop-back half: a voice reply reaching `read` (this daemon's
        // own after a restart, or a peer's) must not be handed to the
        // transcriber as if a human had spoken it.
        let (registry, _voice, mut rx) = voice_registry(None).await;
        let mut reply = voice_event("$reply");
        reply["content"][tts::TTS_KEY] =
            json!({"v": 1, "from": "writer_agent", "source_event_id": "$text"});
        let mut threaded = reply.clone();
        threaded["event_id"] = json!("$threaded");
        threaded["content"]["m.relates_to"] = reply_relation(Some("$root"), true, "$text");
        let rows = read_messages(TEST_ROOM, vec![reply, threaded], FAKE_BOT, &registry)
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1]["thread_root"], "$root");
        assert_eq!(rows[1]["attachment"]["msgtype"], "m.audio");
        assert!(
            rows.iter().all(|row| row.get("routing").is_none()),
            "{rows:?}"
        );
        assert!(
            rx.try_recv().is_err(),
            "a TTS voice reply was queued for transcription"
        );
        // The same event without the marker is a human's voice note, and is.
        let mut human = voice_event("$human");
        human["content"]["m.relates_to"] = reply_relation(Some("$root"), true, "$text");
        let rows = read_messages(TEST_ROOM, vec![human], FAKE_BOT, &registry)
            .await
            .unwrap();
        assert_eq!(rows[0]["routing"], "unresolved");
        assert_eq!(rx.try_recv().unwrap().event_id, "$human");
    }

    // --- #231: voice-note transcripts in `read` ----------------------------

    /// A registry whose `read` sees a transcript store and a transcriber that
    /// echoes stdin, queueing at most two notes per read
    /// (`test_support::read_voice_notes`). Given `runs`, the transcriber logs
    /// each model run there, one line per run, for `model_runs` to count.
    async fn voice_registry(
        runs: Option<&std::path::Path>,
    ) -> (
        Arc<Registry>,
        Arc<VoiceNotes>,
        tokio::sync::mpsc::Receiver<crate::transcripts::BackfillJob>,
    ) {
        let (voice, rx) = crate::test_support::read_voice_notes(runs).await;
        let registry = Registry::new(vec!["writer".into()], Mailbox::open_in_memory().unwrap());
        registry.set_voice_notes(voice.clone());
        (registry, voice, rx)
    }

    fn message_event(event_id: &str, content: Value) -> Value {
        json!({
            "type": "m.room.message",
            "event_id": event_id,
            "sender": "@alice:example.org",
            "origin_server_ts": 1,
            "content": content,
        })
    }

    fn voice_event(event_id: &str) -> Value {
        message_event(
            event_id,
            json!({
                "msgtype": "m.audio",
                "body": "voice-message-recording.ogg",
                "url": "mxc://example.org/abc",
                "info": { "duration": 41_500, "mimetype": "audio/ogg" },
                "org.matrix.msc3245.voice": {},
            }),
        )
    }

    fn body_of(row: &Value) -> &str {
        row["envelope"]["body"]
            .as_str()
            .expect("row has an envelope body")
    }

    #[tokio::test]
    async fn read_returns_the_live_transcript_for_an_audio_row() {
        let (registry, voice, mut rx) = voice_registry(None).await;
        // What `on_message` stores after a live transcription.
        voice
            .persist(
                "$live",
                &crate::transcribe::Transcription::Transcribed {
                    body: "🎙 (voice note, 0:42) ship it".into(),
                    transcript: "ship it".into(),
                },
            )
            .await;
        let rows = read_messages(
            TEST_ROOM,
            vec![voice_event("$live")],
            "@bot:example.org",
            &registry,
        )
        .await
        .unwrap();
        assert_eq!(body_of(&rows[0]), "🎙 (voice note, 0:42) ship it");
        // The attachment is still described from the original event.
        assert_eq!(rows[0]["attachment"]["name"], "voice-message-recording.ogg");
        assert!(rx.try_recv().is_err(), "a stored note is not queued");
    }

    #[tokio::test]
    async fn read_threaded_voice_note_gets_transcript_and_thread_root() {
        let (registry, voice, _rx) = voice_registry(None).await;
        voice
            .persist(
                "$tv",
                &crate::transcribe::Transcription::Transcribed {
                    body: "🎙 (voice note, 0:42) ship it".into(),
                    transcript: "ship it".into(),
                },
            )
            .await;
        let mut ev = voice_event("$tv");
        ev["content"]["m.relates_to"] = json!({"rel_type": "m.thread", "event_id": "$root",
            "is_falling_back": true, "m.in_reply_to": {"event_id": "$prev"}});
        let page = vec![ev.clone(), voice_event("$plain"), ev];
        let rows = read_messages(TEST_ROOM, page, "", &registry).await.unwrap();
        // #232 transcript and #224 thread_root on the same threaded row.
        assert_eq!(body_of(&rows[0]), "🎙 (voice note, 0:42) ship it");
        assert_eq!(rows[0]["thread_root"], "$root");
        assert!(rows[0].get("attachment").is_some(), "{}", rows[0]);
        // A main-timeline voice note has no thread_root key at all.
        assert!(rows[1].get("thread_root").is_none(), "{}", rows[1]);
        assert_eq!(rows[2], rows[0], "same transcript on a repeated id");
    }

    #[tokio::test]
    async fn read_returns_the_stored_final_failure_note() {
        let (registry, voice, _rx) = voice_registry(None).await;
        let body = "🎙 (voice note, 0:42 — transcription failed: x) voice-message-recording.ogg";
        voice
            .persist(
                "$failed",
                &crate::transcribe::Transcription::Fallback {
                    body: body.into(),
                    reason: "transcription failed: x".into(),
                    kind: crate::transcribe::FailureKind::Undecodable,
                },
            )
            .await;
        let rows = read_messages(TEST_ROOM, vec![voice_event("$failed")], "", &registry)
            .await
            .unwrap();
        assert_eq!(body_of(&rows[0]), body);
    }

    #[tokio::test]
    async fn read_backfills_old_notes_bounded_then_never_again() {
        let dir = crate::test_support::tempdir("safehoused-read-voice");
        let runs = dir.join("runs");
        let (registry, voice, mut rx) = voice_registry(Some(&runs)).await;
        let events: Vec<Value> = (0..5).map(|i| voice_event(&format!("$old{i}"))).collect();

        // First read: every row keeps its file name, and only the two newest
        // are queued. Nothing ran inline.
        let rows = read_messages(TEST_ROOM, events.clone(), "", &registry)
            .await
            .unwrap();
        assert!(rows
            .iter()
            .all(|r| body_of(r) == "voice-message-recording.ogg"));
        assert_eq!(model_runs(&runs), 0);
        let queued: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(
            queued
                .iter()
                .map(|j| j.event_id.as_str())
                .collect::<Vec<_>>(),
            vec!["$old4", "$old3"]
        );

        // The worker transcribes them one at a time.
        for job in queued {
            voice
                .backfill_one(job, |_| async { Ok(b"from the archive".to_vec()) })
                .await;
        }
        assert_eq!(model_runs(&runs), 2);

        // Re-read: the two have transcripts, the next two are queued.
        let rows = read_messages(TEST_ROOM, events.clone(), "", &registry)
            .await
            .unwrap();
        assert_eq!(body_of(&rows[4]), "🎙 (voice note, 0:42) from the archive");
        assert_eq!(body_of(&rows[3]), "🎙 (voice note, 0:42) from the archive");
        assert_eq!(body_of(&rows[2]), "voice-message-recording.ogg");
        let queued: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(
            queued
                .iter()
                .map(|j| j.event_id.as_str())
                .collect::<Vec<_>>(),
            vec!["$old2", "$old1"]
        );
        for job in queued {
            voice
                .backfill_one(job, |_| async { Ok(b"later".to_vec()) })
                .await;
        }
        assert_eq!(model_runs(&runs), 4);

        // Re-reading transcribed notes runs no model a second time.
        let _ = read_messages(TEST_ROOM, events.clone(), "", &registry)
            .await
            .unwrap();
        let queued: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(
            queued
                .iter()
                .map(|j| j.event_id.as_str())
                .collect::<Vec<_>>(),
            vec!["$old0"]
        );
        for job in queued {
            voice
                .backfill_one(job, |_| async { Ok(b"last".to_vec()) })
                .await;
        }
        let rows = read_messages(TEST_ROOM, events, "", &registry)
            .await
            .unwrap();
        assert!(rows
            .iter()
            .all(|r| body_of(r).starts_with("🎙 (voice note, 0:42) ")));
        assert!(rx.try_recv().is_err());
        assert_eq!(model_runs(&runs), 5, "each note transcribed exactly once");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn read_leaves_non_audio_rows_unchanged() {
        let (registry, _voice, mut rx) = voice_registry(None).await;
        let text = message_event("$t", json!({ "msgtype": "m.text", "body": "hello" }));
        let with_voice = read_messages(TEST_ROOM, vec![text.clone()], "", &registry)
            .await
            .unwrap();
        let plain = Registry::new(vec!["writer".into()], Mailbox::open_in_memory().unwrap());
        let without_voice = read_messages(TEST_ROOM, vec![text], "", &plain)
            .await
            .unwrap();
        assert_eq!(with_voice, without_voice);
        assert_eq!(body_of(&with_voice[0]), "hello");
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn read_without_transcription_returns_the_filename() {
        let plain = Registry::new(vec!["writer".into()], Mailbox::open_in_memory().unwrap());
        let rows = read_messages(TEST_ROOM, vec![voice_event("$v")], "", &plain)
            .await
            .unwrap();
        assert_eq!(body_of(&rows[0]), "voice-message-recording.ogg");
    }

    // --- #299: overlapping first sends for one task --------------------------

    #[test]
    fn a_root_claim_is_exclusive_to_its_room_and_task_until_released() {
        use futures_util::FutureExt;

        let claims = RootClaims::default();
        let Ok(first) = claims.claim(TEST_ROOM, "t") else {
            panic!("nothing else is establishing this root");
        };
        let Err(second) = claims.claim(TEST_ROOM, "t") else {
            panic!("the pair is already claimed");
        };
        // Another room and another task are separate roots.
        let other_room = claims.claim(OTHER_ROOM, "t");
        let other_task = claims.claim(TEST_ROOM, "u");
        assert!(other_room.is_ok() && other_task.is_ok());

        let mut released = Box::pin(second.released());
        assert!(
            released.as_mut().now_or_never().is_none(),
            "a send waits for as long as the claim is held"
        );
        // Success, failure and cancellation all end the same way: the send
        // establishing the root drops its claim.
        drop(first);
        assert!(released.now_or_never().is_some());
        assert!(
            claims.claim(TEST_ROOM, "t").is_ok(),
            "once released, the pair can be claimed again"
        );

        drop((other_room, other_task));
        assert!(claims.lock().is_empty(), "a released claim leaves no entry");
    }

    /// The task these tests send for. Nothing has recorded a root for it.
    const NEW_TASK: &str = "chapter_3";

    /// How long a send that must wait is given to reach the homeserver
    /// anyway. It bounds only how quickly a regression is noticed: a send
    /// that is correctly waiting never arrives, however long this is.
    const QUIET: Duration = Duration::from_millis(300);

    /// One agent's connection to the daemon, and the handler serving it.
    struct AgentConn {
        write: tokio::net::unix::OwnedWriteHalf,
        read: BufReader<tokio::net::unix::OwnedReadHalf>,
        handler: tokio::task::JoinHandle<Result<()>>,
    }

    impl AgentConn {
        /// Connect as `persona`, the way `serve` accepts a connection: the
        /// handler gets a clone of the daemon's one `Client` and `Registry`.
        async fn open(client: &Client, registry: &Arc<Registry>, persona: &str) -> Self {
            let (server, client_side) = UnixStream::pair().expect("socketpair");
            let handler = tokio::spawn(handle_conn(server, client.clone(), registry.clone()));
            let (read_half, mut write) = client_side.into_split();
            let mut read = BufReader::new(read_half);
            send(&mut write, json!({"op": "hello", "persona": persona})).await;
            let hello = recv(&mut read).await;
            assert_eq!(hello["ok"], true, "{hello}");
            AgentConn {
                write,
                read,
                handler,
            }
        }

        async fn send(&mut self, req: Value) {
            send(&mut self.write, req).await;
        }

        async fn reply(&mut self) -> Value {
            recv(&mut self.read).await
        }
    }

    /// Two agents connected to one daemon whose homeserver holds every text
    /// send for the test to answer.
    async fn two_agents_and_held_sends() -> (
        AgentConn,
        AgentConn,
        mpsc::UnboundedReceiver<HeldSend>,
        FakeHomeserver,
    ) {
        let (hs, sends) = FakeHomeserver::with_held_text_sends().await;
        let client = hs.logged_in_client().await;
        let registry = Registry::new(
            vec!["writer_agent".to_owned(), "research_agent".to_owned()],
            Mailbox::open_in_memory().unwrap(),
        );
        let writer = AgentConn::open(&client, &registry, "writer_agent").await;
        let researcher = AgentConn::open(&client, &registry, "research_agent").await;
        (writer, researcher, sends, hs)
    }

    /// A `send` for `NEW_TASK` in `room` that names no `thread_root`.
    fn task_send(room: &str, body: &str) -> Value {
        json!({
            "op": "send", "room": room, "to": "*", "type": "handoff",
            "task_id": NEW_TASK, "body": body,
        })
    }

    /// The next text send to reach the homeserver, still unanswered.
    async fn next_held(sends: &mut mpsc::UnboundedReceiver<HeldSend>) -> HeldSend {
        sends.recv().await.expect("the fake homeserver is running")
    }

    /// The send just issued waits for the one in flight instead of posting.
    async fn assert_waits_for_the_send_in_flight(sends: &mut mpsc::UnboundedReceiver<HeldSend>) {
        if let Ok(Some(early)) = timeout(QUIET, sends.recv()).await {
            panic!(
                "a second send for the task reached the homeserver while the first was \
                 still becoming its root: {}",
                early.request.body
            );
        }
    }

    /// Run a scenario, failing it instead of hanging if a send never arrives.
    async fn within_ten_seconds<F: std::future::Future>(scenario: F) -> F::Output {
        timeout(Duration::from_secs(10), scenario)
            .await
            .expect("every send must be answered")
    }

    #[tokio::test]
    async fn overlapping_first_sends_for_a_task_share_one_thread() {
        within_ten_seconds(async {
            let (mut writer, mut researcher, mut sends, hs) = two_agents_and_held_sends().await;

            writer.send(task_send(FAKE_ROOM, "first")).await;
            let first = next_held(&mut sends).await;
            // The first send is at the homeserver, unanswered, when the
            // second agent starts the same task.
            researcher.send(task_send(FAKE_ROOM, "second")).await;
            assert_waits_for_the_send_in_flight(&mut sends).await;

            let first = first.accept("$first");
            let second = next_held(&mut sends).await.accept("$second");
            let (first_reply, second_reply) = (writer.reply().await, researcher.reply().await);
            assert_eq!(first_reply["event_id"], "$first", "{first_reply}");
            assert_eq!(second_reply["event_id"], "$second", "{second_reply}");

            // Exactly one of the two is top-level; the other is in its thread.
            assert_eq!(first.body["org.safehouse.envelope"]["body"], "first");
            assert_eq!(first.body.get("m.relates_to"), None);
            assert_eq!(second.body["org.safehouse.envelope"]["body"], "second");
            assert_eq!(
                second.body["m.relates_to"],
                envelope::thread_relation("$first", "$first")
            );
            assert_eq!(
                hs.requests_matching("PUT", "/send/m.room.message/").len(),
                2
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_failed_first_send_lets_the_waiting_send_become_the_root() {
        within_ten_seconds(async {
            let (mut writer, mut researcher, mut sends, _hs) = two_agents_and_held_sends().await;

            writer.send(task_send(FAKE_ROOM, "first")).await;
            let first = next_held(&mut sends).await;
            researcher.send(task_send(FAKE_ROOM, "second")).await;
            assert_waits_for_the_send_in_flight(&mut sends).await;

            first.refuse();
            let failed = writer.reply().await;
            assert_eq!(failed["ok"], false, "{failed}");
            assert!(
                failed["error"]
                    .as_str()
                    .unwrap()
                    .contains("sending to room"),
                "{failed}"
            );

            // The refused send left no root, so the waiting one becomes it.
            let second = next_held(&mut sends).await.accept("$second");
            assert_eq!(second.body.get("m.relates_to"), None);
            let second_reply = researcher.reply().await;
            assert_eq!(second_reply["event_id"], "$second", "{second_reply}");

            // And it is the root every later send for the task threads under.
            writer.send(task_send(FAKE_ROOM, "third")).await;
            let third = next_held(&mut sends).await.accept("$third");
            assert_eq!(
                third.body["m.relates_to"],
                envelope::thread_relation("$second", "$second")
            );
            assert_eq!(writer.reply().await["event_id"], "$third");
        })
        .await;
    }

    #[tokio::test]
    async fn a_cancelled_first_send_lets_the_waiting_send_become_the_root() {
        within_ten_seconds(async {
            let (mut writer, mut researcher, mut sends, _hs) = two_agents_and_held_sends().await;

            writer.send(task_send(FAKE_ROOM, "first")).await;
            let first = next_held(&mut sends).await;
            researcher.send(task_send(FAKE_ROOM, "second")).await;
            assert_waits_for_the_send_in_flight(&mut sends).await;

            // The first handler goes away mid-send; Matrix never answers it.
            writer.handler.abort();
            assert!(writer.handler.await.unwrap_err().is_cancelled());

            let second = next_held(&mut sends).await.accept("$second");
            assert_eq!(second.body.get("m.relates_to"), None);
            let second_reply = researcher.reply().await;
            assert_eq!(second_reply["event_id"], "$second", "{second_reply}");
            drop(first);
        })
        .await;
    }

    #[tokio::test]
    async fn a_first_send_holds_up_only_its_own_room_and_task() {
        within_ten_seconds(async {
            let (mut writer, mut researcher, mut sends, _hs) = two_agents_and_held_sends().await;

            writer.send(task_send(FAKE_ROOM, "first")).await;
            let first = next_held(&mut sends).await;

            // The same task id in another room is another thread (§2): it is
            // sent, and answered, while the first is still held.
            researcher
                .send(task_send(FAKE_OTHER_ROOM, "elsewhere"))
                .await;
            let elsewhere = next_held(&mut sends).await.accept("$elsewhere");
            assert!(elsewhere.path.contains(FAKE_OTHER_ROOM), "{elsewhere:?}");
            assert_eq!(elsewhere.body.get("m.relates_to"), None);
            let reply = researcher.reply().await;
            assert_eq!(reply["event_id"], "$elsewhere", "{reply}");
            assert_eq!(reply["room_id"], FAKE_OTHER_ROOM, "{reply}");

            // So is another task in the same room.
            let mut other_task = task_send(FAKE_ROOM, "unrelated");
            other_task["task_id"] = json!("chapter_4");
            researcher.send(other_task).await;
            let unrelated = next_held(&mut sends).await.accept("$unrelated");
            assert_eq!(unrelated.body.get("m.relates_to"), None);
            assert_eq!(researcher.reply().await["event_id"], "$unrelated");

            // The first is still in flight, and still becomes its task's root.
            let first = first.accept("$first");
            assert_eq!(first.body.get("m.relates_to"), None);
            assert_eq!(writer.reply().await["event_id"], "$first");

            // Before either root echoes back over sync, a follow-up for the
            // same task must already resolve to the root accepted in its room.
            for (room, root, event) in [
                (FAKE_ROOM, "$first", "$reply"),
                (FAKE_OTHER_ROOM, "$elsewhere", "$other-reply"),
            ] {
                writer.send(task_send(room, "follow-up")).await;
                let sent = next_held(&mut sends).await.accept(event);
                assert_eq!(
                    sent.body["m.relates_to"],
                    envelope::thread_relation(root, root)
                );
                assert_eq!(writer.reply().await["event_id"], event);
            }
        })
        .await;
    }

    #[tokio::test]
    async fn an_explicit_thread_root_does_not_wait_for_a_first_send() {
        within_ten_seconds(async {
            let (mut writer, mut researcher, mut sends, _hs) = two_agents_and_held_sends().await;

            writer.send(task_send(FAKE_ROOM, "first")).await;
            let first = next_held(&mut sends).await;

            // #194: the caller named the thread, so there is no root to wait
            // for — the send goes out under that event at once.
            let mut explicit = task_send(FAKE_ROOM, "in the human's thread");
            explicit["thread_root"] = json!("$human-thread");
            researcher.send(explicit).await;
            let threaded = next_held(&mut sends).await.accept("$threaded");
            assert_eq!(
                threaded.body["m.relates_to"],
                envelope::thread_relation("$human-thread", "$human-thread")
            );
            assert_eq!(researcher.reply().await["event_id"], "$threaded");

            first.accept("$first");
            assert_eq!(writer.reply().await["event_id"], "$first");
        })
        .await;
    }

    /// #436: a send records its own event at once, and sync hands the same
    /// event back later. By then the task's root can have a reply, and the
    /// root coming round again is not a newer event: the next send still
    /// falls back to the reply (§2), before that reply's own echo arrives.
    #[tokio::test]
    async fn a_root_echo_leaves_the_newer_reply_as_the_thread_fallback() {
        within_ten_seconds(async {
            let (hs, mut sends) = FakeHomeserver::with_held_text_sends().await;
            let client = hs.logged_in_client().await;
            let registry = Registry::new(
                vec!["writer_agent".to_owned(), "research_agent".to_owned()],
                Mailbox::open_in_memory().unwrap(),
            );
            let mut writer = AgentConn::open(&client, &registry, "writer_agent").await;
            let mut researcher = AgentConn::open(&client, &registry, "research_agent").await;

            writer.send(task_send(FAKE_ROOM, "first")).await;
            let root = next_held(&mut sends).await.accept("$root");
            assert_eq!(root.body.get("m.relates_to"), None);
            assert_eq!(writer.reply().await["event_id"], "$root");

            researcher.send(task_send(FAKE_ROOM, "second")).await;
            let reply = next_held(&mut sends).await.accept("$reply");
            assert_eq!(
                reply.body["m.relates_to"],
                json!({
                    "rel_type": "m.thread",
                    "event_id": "$root",
                    "is_falling_back": true,
                    "m.in_reply_to": {"event_id": "$root"},
                })
            );
            assert_eq!(researcher.reply().await["event_id"], "$reply");

            // Sync delivers the root, exactly as the homeserver accepted it.
            // The reply's echo is still to come.
            let echo = serde_json::from_value(json!({
                "type": "m.room.message", "event_id": "$root", "sender": FAKE_BOT,
                "origin_server_ts": 1, "content": root.body,
            }))
            .expect("raw event");
            let contexts = crate::HandlerContexts {
                registry,
                invite_allowlist: Arc::new(None),
                unknown_persona_ack: true,
                egress: None,
                transcriber: None,
                alone_watch: None,
            };
            let room = client
                .get_room(<&RoomId>::try_from(FAKE_ROOM).unwrap())
                .expect("joined room");
            crate::route_timeline_event(&client, &room, &contexts, &echo, crate::Turn::default())
                .await;
            // It was routed as the daemon's own event: the other agent hears it.
            let heard = researcher.reply().await;
            assert_eq!(heard["event"], "message", "{heard}");
            assert_eq!(heard["event_id"], "$root", "{heard}");

            writer.send(task_send(FAKE_ROOM, "third")).await;
            let third = next_held(&mut sends).await.accept("$third");
            assert_eq!(
                third.body["m.relates_to"],
                json!({
                    "rel_type": "m.thread",
                    "event_id": "$root",
                    "is_falling_back": true,
                    "m.in_reply_to": {"event_id": "$reply"},
                })
            );
            assert_eq!(writer.reply().await["event_id"], "$third");
        })
        .await;
    }

    /// #436: a `thread_root` the daemon has never observed is its own
    /// fallback. #194: it wins over the root its `task_id` already has, and
    /// that task keeps its root and its latest reply.
    #[tokio::test]
    async fn an_unseen_explicit_thread_root_leaves_an_established_task_thread_alone() {
        within_ten_seconds(async {
            let (mut writer, mut researcher, mut sends, _hs) = two_agents_and_held_sends().await;

            writer.send(task_send(FAKE_ROOM, "first")).await;
            next_held(&mut sends).await.accept("$root");
            assert_eq!(writer.reply().await["event_id"], "$root");
            researcher.send(task_send(FAKE_ROOM, "second")).await;
            next_held(&mut sends).await.accept("$reply");
            assert_eq!(researcher.reply().await["event_id"], "$reply");

            let mut explicit = task_send(FAKE_ROOM, "in the human's thread");
            explicit["thread_root"] = json!("$human-thread");
            researcher.send(explicit).await;
            let threaded = next_held(&mut sends).await.accept("$threaded");
            assert_eq!(
                threaded.body["m.relates_to"],
                json!({
                    "rel_type": "m.thread",
                    "event_id": "$human-thread",
                    "is_falling_back": true,
                    "m.in_reply_to": {"event_id": "$human-thread"},
                })
            );
            assert_eq!(researcher.reply().await["event_id"], "$threaded");

            // The task's own thread is where it was.
            writer.send(task_send(FAKE_ROOM, "third")).await;
            let third = next_held(&mut sends).await.accept("$third");
            assert_eq!(
                third.body["m.relates_to"],
                envelope::thread_relation("$root", "$reply")
            );
            assert_eq!(writer.reply().await["event_id"], "$third");
        })
        .await;
    }
}
