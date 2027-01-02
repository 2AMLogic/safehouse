//! Egress publisher core (#30) — the trust-boundary filter that decides what,
//! if anything, leaves safehouse for the public feed, and when.
//!
//! This is the single most security-sensitive component in the daemon: it is
//! the one code path that copies content *out* of an end-to-end-encrypted room
//! toward an external sink. Every design choice here is fail-safe:
//!
//! - **Off by default.** With no `egress` block in config the daemon behaves
//!   exactly as before — nothing here runs (see [`Config`](crate::Config)).
//! - **Explicit per-room opt-in.** Only rooms whose id appears in
//!   `egress.rooms` are ever considered; everything else is ignored.
//! - **Allowlist by type + strict re-validation.** Only a well-formed
//!   `completion` envelope (§4a `completion-v1`) is ever eligible — see
//!   [`is_allowlisted`], which re-runs [`validate_completion_meta`] as
//!   defense-in-depth even though ingest already degraded invalid completions
//!   to `chat` (envelope-v1.md §4a / D18).
//! - **Mandatory redaction.** Configured deny patterns are stripped from every
//!   string in the payload *before* it is queued ([`redact`]).
//! - **Delay buffer with retraction.** A completion is not published
//!   immediately; it sits in a durable buffer for `delay_seconds`, during which
//!   a native Matrix edit (`m.replace`) or redaction (`m.room.redaction`) of the
//!   source event suppresses it entirely ([`Egress::retract`]).
//!
//! ## Transport (#31)
//!
//! The sink is one of two mutually-exclusive targets, chosen at boot from
//! [`EgressConfig`] (`sink_url` wins if both are set): a local JSON-lines file
//! (`sink_path`, the #30 default, kept for backward compatibility) or an
//! outbound HTTP `POST` (`sink_url`) — e.g. a Workers/Pages endpoint or an
//! R2-backed feed. **The HTTP sink only ever originates outbound connections;
//! it never binds a listening socket** (D8 — see `docs/design.md` §4.1.2).
//!
//! The network POST never runs while holding the delay-buffer's sqlite
//! [`Mutex`]: [`Egress::publish_due`] selects one due row under the lock,
//! releases it, publishes the row (the only part that may block on the network),
//! and re-acquires the lock just to record the outcome. This keeps a slow or
//! unreachable sink from stalling `consider`/`retract`, which run on the live
//! sync-event path.
//!
//! Retry fits the existing 1s poll loop rather than an in-line sleep: a
//! transient failure (network error or `5xx`) bumps `publish_after` into the
//! future by an exponential backoff and increments `attempts`; after
//! [`MAX_PUBLISH_ATTEMPTS`] the row is marked `failed` for operator inspection
//! (`failed` rows are never auto-retried again). A `4xx` is treated as a
//! config/schema problem, not a transient fault, and is marked `failed`
//! immediately without consuming retry attempts — the operator needs to look
//! at it, not have the daemon hammer a broken endpoint.
//!
//! **Redirects are never followed** (#633): a `3xx` from the sink is the same
//! kind of config problem and is marked `failed` the same way, so `sink_url`
//! must be the sink's final address. Following one could mark a row published
//! on the `200` of a page that never received it (a `301`/`302`/`303` turns
//! the `POST` into a bodiless `GET`), deliver the completion to a host the
//! operator never configured (`307`/`308`), and hand `sink_url`'s query
//! string — ingest secret included — to that host as `Referer`.
//!
//! **At-least-once delivery.** A crash between a successful sink write and the
//! `published = 1` update re-emits that row on restart. The wrapper object
//! POSTed (`{"room_id", "event_id", "payload"}`) carries the natural dedup key
//! `(room_id, event_id)` — receivers MUST tolerate the same pair arriving more
//! than once.

use std::{
    collections::HashSet,
    fs::OpenOptions,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Mutex;

use crate::{
    config_secrets,
    envelope::{validate_completion_meta, Envelope},
    sqlite::add_column_if_missing,
};

/// How often the background publisher wakes to flush rows whose delay has
/// elapsed. The delay itself is per-completion (`delay_seconds`); this is just
/// the polling granularity, kept short so the buffer feels near-real-time.
const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// How long the HTTP sink waits for a response before treating the attempt as
/// a (retryable) network failure. Bounded so an unreachable sink can never
/// hang the flush loop indefinitely.
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

/// How many total attempts a row gets against a transiently-failing sink
/// before it is given up on and marked `failed`. Chosen to bound backoff to a
/// few minutes rather than retry forever against a sink that is down for an
/// extended outage — an operator can requeue a `failed` row manually once the
/// sink is back (out of scope here; see the design-doc note on `failed`).
const MAX_PUBLISH_ATTEMPTS: i64 = 5;

/// The optional egress block on the daemon [`Config`](crate::Config). Absent =
/// the whole egress subsystem is disabled (zero behavior change). Matches the
/// repo's flat, explicit-config style (`#[serde(deny_unknown_fields)]`).
///
/// `Debug` is implemented by hand (below) rather than derived: `sink_url`
/// usually carries an ingest secret in its query string (#215), and a derived
/// `Debug` would print it verbatim.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EgressConfig {
    /// Room-id allowlist — only completions observed in one of these rooms are
    /// ever eligible for the feed. Empty = nothing is ever published (the whole
    /// block is effectively inert), which is the safe default.
    #[serde(default)]
    pub rooms: Vec<String>,
    /// Mandatory deny-pattern list (literal substrings, see [`redact`]) applied
    /// to every string in a completion payload before it is queued. Required to
    /// be non-empty whenever `rooms` is non-empty — the daemon refuses to boot
    /// otherwise ([`validate_egress_config`]).
    #[serde(default)]
    pub deny_patterns: Vec<String>,
    /// How long a completion sits in the delay buffer before it is published,
    /// during which an edit/redaction of the source event suppresses it.
    #[serde(default)]
    pub delay_seconds: u64,
    /// The #30 local JSON-lines sink file. Optional as of #31 — kept only for
    /// backward compatibility with existing configs; a config written from
    /// scratch should prefer `sink_url`. Ignored when `sink_url` is set.
    #[serde(default)]
    pub sink_path: Option<PathBuf>,
    /// The #31 outbound HTTP sink: every published record is `POST`ed here as
    /// `{"room_id", "event_id", "payload"}` JSON. Takes priority over
    /// `sink_path` when both are configured. Strictly outbound — the daemon
    /// never listens on this or any address (D8).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink_url: Option<String>,
    /// A path to a file holding the `sink_url` (#215), as an alternative to the
    /// literal — the URL usually embeds an ingest secret. Mutually exclusive
    /// with `sink_url`; read once at boot by [`resolve_sink_url`] (one trailing
    /// newline stripped, must not be group/world-accessible).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink_url_file: Option<PathBuf>,
}

impl std::fmt::Debug for EgressConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EgressConfig")
            .field("rooms", &self.rooms)
            .field("deny_patterns", &self.deny_patterns)
            .field("delay_seconds", &self.delay_seconds)
            .field("sink_path", &self.sink_path)
            .field(
                "sink_url",
                &self.sink_url.as_deref().map(config_secrets::redact_url),
            )
            .field("sink_url_file", &self.sink_url_file)
            .finish()
    }
}

/// Resolve `sink_url_file` into `sink_url` (#215), once, before boot. Both set
/// is an error naming the fields (never the value); neither is fine here —
/// `sink_path` may be the sink, and [`validate_egress_config`] still requires
/// at least one target. A relative path resolves against `config_dir`.
pub fn resolve_sink_url(
    mut cfg: EgressConfig,
    config_dir: &Path,
) -> std::result::Result<EgressConfig, String> {
    let resolved = config_secrets::resolve_secret(
        "egress.sink_url",
        cfg.sink_url.as_deref(),
        cfg.sink_url_file.as_deref(),
        config_dir,
    )?;
    cfg.sink_url = resolved;
    cfg.sink_url_file = None;
    Ok(cfg)
}

/// Boot-time fail-safe guards.
///
/// - (from #28's acceptance sketch) if the operator opted any room into
///   egress, they MUST also supply a non-empty deny-pattern list. A
///   configured-but-unfiltered egress room is the exact
///   leak-everything-by-omission footgun this refuses.
/// - (#31) an egress block MUST configure at least one sink target
///   (`sink_path` and/or `sink_url`) — an egress block with no publish target
///   is either a config mistake or a copy-paste leftover, and the daemon
///   refuses to boot silently-inert rather than guess.
pub fn validate_egress_config(cfg: &EgressConfig) -> std::result::Result<(), String> {
    if !cfg.rooms.is_empty() && cfg.deny_patterns.is_empty() {
        return Err(
            "egress.rooms is non-empty but egress.deny_patterns is empty — refusing to \
             publish unredacted content (add at least one deny pattern)"
                .to_owned(),
        );
    }
    if cfg.sink_url.is_some() && cfg.sink_url_file.is_some() {
        return Err(
            "both `egress.sink_url` and `egress.sink_url_file` are set — set exactly one of them"
                .to_owned(),
        );
    }
    if cfg.sink_path.is_none() && cfg.sink_url.is_none() && cfg.sink_url_file.is_none() {
        return Err(
            "egress is configured but neither sink_path nor sink_url (or sink_url_file) is \
             set — configure at least one publish target"
                .to_owned(),
        );
    }
    Ok(())
}

/// **The** security-critical gate. A payload is feed-eligible **iff** it is a
/// `completion` envelope carrying a `meta` that strictly validates as
/// `completion-v1`. Everything else — `chat`, `task`, `handoff`, `ack`, or a
/// `completion` whose `meta` is missing/malformed — returns `false`,
/// unconditionally.
///
/// Re-validating via [`validate_completion_meta`] here is deliberate
/// defense-in-depth, not redundancy: ingest already degrades an invalid
/// completion to `chat` (envelope-v1.md §4a / D18), so by the time egress sees
/// it `meta` has validated once — this makes the egress path correct in
/// isolation regardless of what the ingest path did.
pub fn is_allowlisted(env: &Envelope) -> bool {
    env.kind == "completion"
        && env
            .meta
            .as_ref()
            .is_some_and(|m| validate_completion_meta(m).is_ok())
}

/// Whether a feed-eligible `meta` is also **publish**-eligible: the second,
/// independent gate this issue adds on top of [`is_allowlisted`].
///
/// Fails closed: only the exact JSON string `"public"` for `meta.visibility`
/// returns `true`. Every other shape — the key absent, `null`, a non-string
/// value, or any other string (including `"private"`) — returns `false`.
/// Absence must never be treated as public: an older producer that predates
/// this field, or one that could not determine visibility, must never leak a
/// private repo's completion onto the public feed by omission.
///
/// This is deliberately a separate check from `is_allowlisted` rather than
/// folded into it, so the two failure modes stay distinguishable at the
/// [`Egress::consider`] call site: "not feed-eligible at all" (wrong room,
/// wrong type, malformed `completion-v1` meta — silent today) vs. "eligible
/// but withheld for visibility" (worth its own log line — see `consider`).
pub fn is_public_visibility(meta: &Value) -> bool {
    meta.get("visibility") == Some(&Value::String("public".to_owned()))
}

/// Apply the deny-pattern list to every string value in `meta`, recursively.
///
/// Each pattern matches literal, case-sensitive substrings of the original
/// text. Literal matching avoids regex dependencies and metacharacters.
/// Overlapping matches share one `[REDACTED]` marker regardless of list order.
/// Empty patterns are ignored and object keys are preserved.
pub fn redact(meta: &Value, deny_patterns: &[String]) -> Value {
    match meta {
        Value::String(s) => Value::String(redact_string(s, deny_patterns)),
        Value::Array(items) => items
            .iter()
            .map(|item| redact(item, deny_patterns))
            .collect(),
        Value::Object(map) => map
            .iter()
            .map(|(key, value)| (key.clone(), redact(value, deny_patterns)))
            .collect(),
        other => other.clone(),
    }
}

fn redact_string(text: &str, deny_patterns: &[String]) -> String {
    let mut out = String::with_capacity(text.len());
    let mut redacted_until = 0;
    // A match starting inside a redacted span can extend past its end,
    // so check every character boundary even inside an earlier match.
    for (start, _) in text.char_indices() {
        for pattern in deny_patterns {
            if pattern.is_empty() || !text[start..].starts_with(pattern) {
                continue;
            }
            if start >= redacted_until {
                out.push_str(&text[redacted_until..start]);
                out.push_str("[REDACTED]");
            }
            redacted_until = redacted_until.max(start + pattern.len());
        }
    }
    out.push_str(&text[redacted_until..]);
    out
}

/// If `content` is a native Matrix edit (`m.relates_to.rel_type == "m.replace"`),
/// the event id of the *source* event it replaces. Used to suppress a pending
/// completion whose source message a human/agent edited inside the delay window
/// — the same "undo" Element already gives them, reused rather than inventing a
/// bespoke retract envelope.
pub fn edit_target(content: &Value) -> Option<String> {
    let relates_to = content.get("m.relates_to")?;
    if relates_to.get("rel_type").and_then(Value::as_str) != Some("m.replace") {
        return None;
    }
    relates_to
        .get("event_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// One row that cleared the delay buffer and was published to the sink.
///
/// Only the `(room_id, event_id)` key, which is all the publisher's log line
/// reads. The redacted payload is moved into the outbound body and freed when
/// its own send finishes (`publish_to_sink`), so a large poll never holds
/// every decoded payload until its last send is done.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedRecord {
    pub room_id: String,
    pub event_id: String,
}

/// Where a published record actually goes. Chosen once at construction from
/// [`EgressConfig`]; `sink_url` wins if both are configured.
enum Sink {
    /// The #30 local JSON-lines file.
    File(PathBuf),
    /// The #31 outbound HTTP POST target. `client` is a single shared
    /// `reqwest::Client` (connection pooling, one place to bound the
    /// request timeout) — never used to accept a connection, only to
    /// originate one, and only ever to `url` itself: it does not follow
    /// redirects.
    Http {
        url: String,
        client: reqwest::Client,
    },
}

/// Why a publish attempt to the sink failed, distinguishing whether a retry is
/// warranted.
enum SinkError {
    /// Network error or `5xx` — may well succeed on a later attempt.
    Retryable(String),
    /// `4xx`, a redirect (never followed), or a local file-sink error (bad
    /// path/permissions) — retrying without operator intervention won't help;
    /// surface it instead.
    Terminal(String),
}

impl std::fmt::Display for SinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SinkError::Retryable(msg) | SinkError::Terminal(msg) => write!(f, "{msg}"),
        }
    }
}

/// The egress runtime: allowlist config + a durable delay buffer + the sink.
/// Constructed only when `egress` is present in config; cloned into both the
/// event-dispatch path (`consider`/`retract`) and the background flush task
/// (`run`).
pub struct Egress {
    rooms: HashSet<String>,
    deny_patterns: Vec<String>,
    delay_seconds: u64,
    sink: Sink,
    /// Durable delay buffer, mirroring `mailbox.rs`'s rusqlite-behind-a-Mutex
    /// shape. Keyed by `(room_id, event_id)` so an edit/redaction of the source
    /// event can find and suppress the pending row before it publishes.
    ///
    /// **Never held across a sink publish.** The network POST (the only part
    /// of this subsystem that can block on something outside our control) runs
    /// with this lock released — see [`Egress::publish_due`].
    conn: Mutex<Connection>,
}

impl Egress {
    /// Open the egress subsystem: validate config, open (creating if needed) the
    /// durable delay-buffer store at `db_path`.
    ///
    /// The daemon has already run [`validate_egress_config`] on `config` by
    /// the time it gets here: `run()` makes that check before it logs in
    /// (#687), while this has to wait for the state lock, because it writes
    /// to the state directory. The check is repeated here so that no caller
    /// can open a feed the guard refuses.
    pub fn open(config: EgressConfig, db_path: &Path) -> Result<Arc<Self>> {
        validate_egress_config(&config)
            .map_err(|e| anyhow::anyhow!("invalid egress config: {e}"))?;
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating {}", parent.display()))?;
        }
        let conn = Connection::open(db_path)
            .with_context(|| format!("opening egress store {}", db_path.display()))?;
        Self::from_connection(config, conn)
    }

    #[cfg(test)]
    fn open_in_memory(config: EgressConfig) -> Result<Arc<Self>> {
        let conn = Connection::open_in_memory().context("opening in-memory egress store")?;
        Self::from_connection(config, conn)
    }

    fn from_connection(config: EgressConfig, conn: Connection) -> Result<Arc<Self>> {
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS pending_publish (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                room_id       TEXT NOT NULL,
                event_id      TEXT NOT NULL,
                publish_after INTEGER NOT NULL,
                payload_json  TEXT NOT NULL,
                retracted     INTEGER NOT NULL DEFAULT 0,
                published     INTEGER NOT NULL DEFAULT 0
            );
            CREATE UNIQUE INDEX IF NOT EXISTS idx_pending_room_event
                ON pending_publish(room_id, event_id);
            ",
        )
        .context("creating egress schema")?;
        // #31: guarded migration for `egress.sqlite3` files written by #30,
        // which predates the `attempts`/`failed` columns. `CREATE TABLE IF NOT
        // EXISTS` above is a no-op against an existing file, so these columns
        // must be added out-of-band rather than folded into the CREATE.
        add_column_if_missing(
            &conn,
            "pending_publish",
            "attempts",
            "INTEGER NOT NULL DEFAULT 0",
        )?;
        add_column_if_missing(
            &conn,
            "pending_publish",
            "failed",
            "INTEGER NOT NULL DEFAULT 0",
        )?;

        // `resolve_sink_url` turns a `sink_url_file` into `sink_url` before the
        // daemon gets here; an unresolved one must not silently fall back to
        // `sink_path`.
        anyhow::ensure!(
            config.sink_url_file.is_none(),
            "egress.sink_url_file was not resolved before opening egress (resolve_sink_url)"
        );
        let sink = match config.sink_url {
            Some(url) => Sink::Http {
                url,
                client: reqwest::Client::builder()
                    .timeout(HTTP_TIMEOUT)
                    // Never follow a redirect (#633); reqwest's default
                    // follows up to 10. Only `sink_url` itself may accept a
                    // record: a followed `301`/`302`/`303` becomes a bodiless
                    // `GET` whose `200` would mark the row published with
                    // nothing delivered, a followed `307`/`308` re-POSTs the
                    // completion to a host the operator never configured, and
                    // either one can send `sink_url`'s query string — ingest
                    // secret included — to that host as `Referer`. The `3xx`
                    // comes back to `publish_to_sink` instead, which fails
                    // the row.
                    .redirect(reqwest::redirect::Policy::none())
                    .build()
                    .context("building egress HTTP client")?,
            },
            None => Sink::File(
                config
                    .sink_path
                    .context("egress config has neither sink_url nor sink_path (validate_egress_config should have caught this)")?,
            ),
        };

        Ok(Arc::new(Self {
            rooms: config.rooms.into_iter().collect(),
            deny_patterns: config.deny_patterns,
            delay_seconds: config.delay_seconds,
            sink,
            conn: Mutex::new(conn),
        }))
    }

    /// Consider one observed envelope for the feed. Returns `Ok(true)` when the
    /// envelope was redacted and enqueued into the delay buffer, `Ok(false)`
    /// when it was ignored (wrong room, wrong type, not feed-eligible, or
    /// withheld for visibility).
    ///
    /// This is where allowlist, visibility, and redaction compose: the room
    /// must be opted in, [`is_allowlisted`] must pass, **and**
    /// [`is_public_visibility`] must pass; only then is the payload redacted
    /// and buffered. The room/type/meta checks fail silently (as before); a
    /// visibility withholding gets its own log line, since — unlike the
    /// others — it is not a malformed/unexpected input, but an
    /// otherwise-valid completion that this repo's owner has asked not to
    /// leave the private signal room (fail-closed: this is the security
    /// boundary this whole gate exists for). Duplicate `(room_id, event_id)`
    /// enqueues are ignored, so a re-observed event never double-publishes.
    pub async fn consider(&self, room_id: &str, event_id: &str, env: &Envelope) -> Result<bool> {
        if !self.rooms.contains(room_id) || !is_allowlisted(env) {
            return Ok(false);
        }
        // `is_allowlisted` guarantees `meta` is present and valid.
        let meta = env
            .meta
            .as_ref()
            .expect("is_allowlisted guarantees meta is present");
        if !is_public_visibility(meta) {
            // Withheld for visibility, not ignored outright: the envelope is
            // still delivered to / stored in the (private) signal room
            // exactly as today (this function only governs the public-feed
            // sink) — only the egress publish is suppressed.
            eprintln!(
                "safehoused: egress withheld completion {event_id} in {room_id} \
                 (meta.visibility is not \"public\")"
            );
            return Ok(false);
        }
        let redacted = redact(meta, &self.deny_patterns);
        let publish_after = unix_now() + self.delay_seconds as i64;
        self.enqueue(room_id, event_id, publish_after, &redacted)
            .await?;
        Ok(true)
    }

    /// Enqueue a redacted payload into the delay buffer. Split out from
    /// [`consider`](Self::consider) so tests can drive the store with explicit
    /// `publish_after` timestamps.
    async fn enqueue(
        &self,
        room_id: &str,
        event_id: &str,
        publish_after: i64,
        payload: &Value,
    ) -> Result<()> {
        let payload_json = serde_json::to_string(payload).context("serializing egress payload")?;
        let conn = self.conn.lock().await;
        // INSERT OR IGNORE against the unique (room_id, event_id) index: a row
        // already buffered for this source event is authoritative — never
        // clobber its `retracted`/`published` state with a re-observation.
        conn.execute(
            "INSERT OR IGNORE INTO pending_publish \
             (room_id, event_id, publish_after, payload_json) VALUES (?1, ?2, ?3, ?4)",
            params![room_id, event_id, publish_after, payload_json],
        )
        .context("inserting pending_publish row")?;
        Ok(())
    }

    /// Suppress a pending completion whose source event was edited or redacted
    /// inside the delay window (retraction). No-op if there is no matching
    /// un-published row — a redaction of some unrelated event, or one that
    /// arrives after the completion already published, changes nothing.
    ///
    /// Callers must not check the room against `[egress].rooms` first (#535).
    /// That list decides what may be queued; a row queued before its room was
    /// taken off it is still pending, and `publish_due` will still send it.
    pub async fn retract(&self, room_id: &str, event_id: &str) -> Result<()> {
        let conn = self.conn.lock().await;
        conn.execute(
            "UPDATE pending_publish SET retracted = 1 \
             WHERE room_id = ?1 AND event_id = ?2 AND published = 0",
            params![room_id, event_id],
        )
        .context("marking pending_publish row retracted")?;
        Ok(())
    }

    /// Flush every row whose delay has elapsed (`publish_after <= now`), was
    /// neither retracted, already published, nor given up on (`failed`):
    /// publish each to the sink and mark the outcome. Returns the key of each
    /// row actually published, in publish order. Idempotent across calls — a
    /// published row is never re-emitted.
    ///
    /// Select one due row at a time so a retraction during a send can still
    /// suppress a later row in the same poll. Release the lock before each
    /// send and take it again to record the outcome, so a slow HTTP sink
    /// cannot stall `consider` or `retract` on the live sync-event path.
    pub async fn publish_due(&self, now: i64) -> Result<Vec<PublishedRecord>> {
        let mut published = Vec::new();
        let mut last_id = 0;
        loop {
            let next = {
                let conn = self.conn.lock().await;
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT id, room_id, event_id, payload_json, attempts FROM pending_publish \
                         WHERE id > ?1 AND publish_after <= ?2 AND retracted = 0 \
                         AND published = 0 AND failed = 0 ORDER BY id ASC LIMIT 1",
                    )
                    .context("preparing pending_publish query")?;
                stmt.query_row(params![last_id, now], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, i64>(4)?,
                    ))
                })
                .optional()
                .context("reading next pending_publish row")?
            };
            let Some((id, room_id, event_id, payload_json, attempts)) = next else {
                break;
            };
            last_id = id;

            let payload: Value =
                serde_json::from_str(&payload_json).context("decoding buffered egress payload")?;
            match self.publish_to_sink(&room_id, &event_id, payload).await {
                Ok(()) => {
                    let conn = self.conn.lock().await;
                    conn.execute(
                        "UPDATE pending_publish SET published = 1 WHERE id = ?1",
                        params![id],
                    )
                    .context("marking pending_publish row published")?;
                    published.push(PublishedRecord { room_id, event_id });
                }
                Err(SinkError::Terminal(msg)) => {
                    eprintln!(
                        "safehoused: egress publish for {event_id} in {room_id} failed \
                         permanently (non-retryable): {msg}"
                    );
                    let conn = self.conn.lock().await;
                    conn.execute(
                        "UPDATE pending_publish SET failed = 1 WHERE id = ?1",
                        params![id],
                    )
                    .context("marking pending_publish row failed")?;
                }
                Err(SinkError::Retryable(msg)) => {
                    let next_attempts = attempts + 1;
                    let conn = self.conn.lock().await;
                    if next_attempts >= MAX_PUBLISH_ATTEMPTS {
                        eprintln!(
                            "safehoused: egress publish for {event_id} in {room_id} failed \
                             permanently after {next_attempts} attempts: {msg}"
                        );
                        conn.execute(
                            "UPDATE pending_publish SET failed = 1, attempts = ?2 WHERE id = ?1",
                            params![id, next_attempts],
                        )
                        .context("marking pending_publish row failed after max attempts")?;
                    } else {
                        let backoff =
                            crate::backoff::exponential_backoff_secs(next_attempts as u32) as i64;
                        eprintln!(
                            "safehoused: egress publish for {event_id} in {room_id} failed \
                             (attempt {next_attempts}/{MAX_PUBLISH_ATTEMPTS}), retrying in \
                             {backoff}s: {msg}"
                        );
                        conn.execute(
                            "UPDATE pending_publish SET attempts = ?2, publish_after = ?3 \
                             WHERE id = ?1",
                            params![id, next_attempts, now + backoff],
                        )
                        .context("scheduling pending_publish retry")?;
                    }
                }
            }
        }
        Ok(published)
    }

    /// Publish one record to the configured sink. Never holds `self.conn`'s
    /// lock — callers (`publish_due`) must have already released it before
    /// calling this.
    ///
    /// Takes `payload` by value: it becomes part of the one body either sink
    /// emits and is freed when this returns, whatever the outcome.
    async fn publish_to_sink(
        &self,
        room_id: &str,
        event_id: &str,
        payload: Value,
    ) -> std::result::Result<(), SinkError> {
        // Built once, before the sink choice, so the file line and the HTTP
        // body cannot drift apart. The payload is assigned rather than named
        // inside `json!`, which would serialize it into a second tree.
        let mut body = json!({ "room_id": room_id, "event_id": event_id });
        body["payload"] = payload;
        match &self.sink {
            Sink::File(path) => {
                Self::write_to_file_sink(path, body).map_err(|e| SinkError::Terminal(e.to_string()))
            }
            Sink::Http { url, client } => {
                let response = client.post(url).json(&body).send().await;
                match response {
                    Ok(resp) => {
                        let status = resp.status();
                        if status.is_success() {
                            Ok(())
                        } else if status.is_server_error() {
                            // 5xx: the sink is having a bad time, not a bad
                            // request — worth retrying.
                            Err(SinkError::Retryable(format!(
                                "sink returned {status} (transient)"
                            )))
                        } else if status.is_redirection() {
                            // 3xx: the client never follows a redirect, so
                            // nothing has accepted this record. Only the
                            // operator can fix that, by pointing `sink_url`
                            // at the final address. The `Location` value is
                            // left out of the message on purpose: the server
                            // chose it, and it may carry a secret of its own.
                            Err(SinkError::Terminal(format!(
                                "sink returned {status}; redirects are not followed, so \
                                 sink_url must be the final address (not retrying)"
                            )))
                        } else {
                            // 4xx and anything else unexpected: our request
                            // was rejected on its merits — a config/schema
                            // problem to surface, not a fault to retry away.
                            Err(SinkError::Terminal(format!(
                                "sink returned {status} (not retrying)"
                            )))
                        }
                    }
                    // A transport-level failure (DNS, connection refused,
                    // timeout, TLS handshake failure, ...) is always treated
                    // as transient — the operator's network/sink may recover.
                    //
                    // `without_url()`: reqwest's error Display appends
                    // ` for url (<the full URL>)`, which would write the
                    // sink's query-string secret into the log (#215). The
                    // redacted form keeps the host/path for diagnosis.
                    Err(err) => Err(SinkError::Retryable(format!(
                        "{} (sink {})",
                        err.without_url(),
                        config_secrets::redact_url(url)
                    ))),
                }
            }
        }
    }

    /// Append one published record to the local JSON-lines sink (the #30
    /// default, kept for `sink_path`-only configs).
    ///
    /// Takes `body` by value: [`append_record`] turns it into the one line
    /// that is written, and nothing here needs it afterwards.
    fn write_to_file_sink(sink_path: &Path, body: Value) -> Result<()> {
        if let Some(parent) = sink_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .with_context(|| format!("creating sink dir {}", parent.display()))?;
            }
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(sink_path)
            .with_context(|| format!("opening sink {}", sink_path.display()))?;
        append_record(&mut file, body)
            .with_context(|| format!("writing to sink {}", sink_path.display()))?;
        Ok(())
    }

    /// Background flush loop: every [`POLL_INTERVAL`] publish whatever is due.
    /// Errors are logged, never fatal — a transient sink failure must not take
    /// the daemon down.
    pub async fn run(self: Arc<Self>) {
        loop {
            tokio::time::sleep(POLL_INTERVAL).await;
            match self.publish_due(unix_now()).await {
                Ok(records) => {
                    for record in records {
                        println!(
                            "safehoused: egress published completion {} from {}",
                            record.event_id, record.room_id
                        );
                    }
                }
                Err(err) => {
                    eprintln!("safehoused: egress publish poll failed: {err:#}");
                }
            }
        }
    }
}

/// Hand one record to `out` as a single buffer: the JSON and the newline that
/// frames it, formatted before the first write.
///
/// #640: the sink is an unbuffered append handle, and formatting the value
/// straight into it issued one `write` per fragment of JSON — 122 of them for
/// a 399-byte completion record — so another appender to the same file could
/// land between two fragments of one record. Formatted first, a record
/// normally reaches the file in one `write`. That is not an atomicity
/// guarantee: `write_all` issues another `write` after a short one.
fn append_record(out: &mut impl Write, body: Value) -> std::io::Result<()> {
    out.write_all(crate::json_line(body).as_bytes())
}

/// Current wall-clock time in whole seconds since the Unix epoch.
fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        sync::Mutex as TokioMutex,
    };

    /// [`crate::test_support::completion_meta`] plus `visibility: "public"` —
    /// the shape needed to clear both `is_allowlisted` and the new
    /// [`is_public_visibility`] gate, for tests that only care about
    /// exercising the rest of `consider`/`publish_due` and would otherwise be
    /// withheld by the visibility gate this issue adds.
    fn public_completion_meta() -> Value {
        let mut meta = crate::test_support::completion_meta();
        meta["visibility"] = json!("public");
        meta
    }

    fn env(kind: &str, meta: Option<Value>) -> Envelope {
        Envelope {
            meta,
            ..crate::test_support::envelope("writer_agent", "*", kind, "done")
        }
    }

    fn config(rooms: &[&str], deny: &[&str], delay_seconds: u64, sink: PathBuf) -> EgressConfig {
        EgressConfig {
            rooms: rooms.iter().map(|s| (*s).to_owned()).collect(),
            deny_patterns: deny.iter().map(|s| (*s).to_owned()).collect(),
            delay_seconds,
            sink_path: Some(sink),
            sink_url: None,
            sink_url_file: None,
        }
    }

    fn http_config(rooms: &[&str], deny: &[&str], delay_seconds: u64, url: String) -> EgressConfig {
        EgressConfig {
            rooms: rooms.iter().map(|s| (*s).to_owned()).collect(),
            deny_patterns: deny.iter().map(|s| (*s).to_owned()).collect(),
            delay_seconds,
            sink_path: None,
            sink_url: Some(url),
            sink_url_file: None,
        }
    }

    /// A minimal single-purpose HTTP/1.1 server for tests — deliberately not a
    /// crate dependency (`wiremock`/`httpmock`): a bare `TcpListener` plus the
    /// hand-rolled request line/header/body reader every homeserver fixture
    /// shares (`crate::test_support::read_http_request`, #825) is enough to
    /// assert what this feature needs (received JSON bodies, controllable
    /// status codes) without adding a new dev-dependency for it. Purely
    /// test-scope; this process still never listens as part of the shipped
    /// daemon (D8).
    ///
    /// Returns the sink URL and a handle to the JSON bodies POSTed to it, in
    /// arrival order. `statuses` is consumed one response per accepted
    /// connection; once exhausted, the last status repeats.
    async fn spawn_mock_sink(statuses: Vec<u16>) -> (String, Arc<TokioMutex<Vec<Value>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let received: Arc<TokioMutex<Vec<Value>>> = Arc::new(TokioMutex::new(Vec::new()));
        let received_task = received.clone();
        tokio::spawn(serve_mock_sink(listener, statuses, async move |body| {
            received_task.lock().await.push(body);
        }));
        (format!("http://{addr}"), received)
    }

    async fn serve_mock_sink(
        listener: TcpListener,
        statuses: Vec<u16>,
        mut on_request: impl AsyncFnMut(Value),
    ) {
        let mut idx = 0usize;
        while let Ok((mut stream, _)) = listener.accept().await {
            let status = statuses
                .get(idx)
                .or_else(|| statuses.last())
                .copied()
                .unwrap_or(200);
            idx += 1;
            handle_mock_conn(&mut stream, status, &mut on_request).await;
        }
    }

    async fn handle_mock_conn(
        stream: &mut tokio::net::TcpStream,
        status: u16,
        on_request: impl AsyncFnOnce(Value),
    ) {
        let (read_half, mut write_half) = stream.split();
        let Some((_head, body)) =
            crate::test_support::read_http_request(&mut BufReader::new(read_half)).await
        else {
            return;
        };
        if let Ok(json) = serde_json::from_slice::<Value>(&body) {
            on_request(json).await;
        }
        write_mock_response(&mut write_half, status, None).await;
    }

    /// Answer a request with `status`, an empty body and, if given, a
    /// `Location` header — what makes a `3xx` a redirect a client can follow.
    async fn write_mock_response(
        mut write_half: impl tokio::io::AsyncWrite + Unpin,
        status: u16,
        location: Option<&str>,
    ) {
        let reason = match status {
            200 => "OK",
            400 => "Bad Request",
            500 => "Internal Server Error",
            _ => "Status",
        };
        let location = location.map_or(String::new(), |l| format!("location: {l}\r\n"));
        let response = format!(
            "HTTP/1.1 {status} {reason}\r\n{location}content-length: 0\r\nconnection: close\r\n\r\n"
        );
        let _ = write_half.write_all(response.as_bytes()).await;
        let _ = write_half.flush().await;
    }

    /// A mock server for the redirect tests (#633), which need two things
    /// [`spawn_mock_sink`] does not give: a `Location` header on the reply,
    /// and a record of *every* connection — a followed `301`/`302`/`303`
    /// arrives as a bodiless `GET`, which a log of JSON bodies never shows.
    ///
    /// Answers each request with `status`, plus `Location: <location>` when
    /// one is given. Returns its URL and one entry per accepted connection, in
    /// arrival order: the head of the request it carried.
    async fn spawn_recording_server(
        status: u16,
        location: Option<String>,
    ) -> (String, Arc<TokioMutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen: Arc<TokioMutex<Vec<String>>> = Arc::new(TokioMutex::new(Vec::new()));
        let seen_task = seen.clone();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let (read_half, mut write_half) = stream.split();
                let Some((head, _body)) =
                    crate::test_support::read_http_request(&mut BufReader::new(read_half)).await
                else {
                    // Still a connection this server was not meant to get.
                    seen_task
                        .lock()
                        .await
                        .push("<closed before a full request>".to_owned());
                    continue;
                };
                seen_task.lock().await.push(head);
                write_mock_response(&mut write_half, status, location.as_deref()).await;
            }
        });
        (format!("http://{addr}"), seen)
    }

    /// A local address nothing is listening on — connecting to it fails fast
    /// (connection refused) rather than hanging, so the "unreachable sink"
    /// test doesn't have to wait out a full timeout.
    fn unreachable_addr() -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        format!("http://{addr}")
    }

    // ---- is_allowlisted — the security-critical gate (heaviest coverage) ---

    #[test]
    fn is_allowlisted_accepts_well_formed_completion() {
        assert!(is_allowlisted(&env(
            "completion",
            Some(crate::test_support::completion_meta())
        )));
    }

    #[test]
    fn is_allowlisted_rejects_completion_with_no_meta() {
        assert!(!is_allowlisted(&env("completion", None)));
    }

    #[test]
    fn is_allowlisted_rejects_completion_with_malformed_meta() {
        let mut meta = crate::test_support::completion_meta();
        meta["schema"] = json!("something-else");
        assert!(!is_allowlisted(&env("completion", Some(meta))));

        let mut missing = crate::test_support::completion_meta();
        missing.as_object_mut().unwrap().remove("repo");
        assert!(!is_allowlisted(&env("completion", Some(missing))));

        let mut bad_ts = crate::test_support::completion_meta();
        bad_ts["started_at"] = json!("last tuesday");
        assert!(!is_allowlisted(&env("completion", Some(bad_ts))));
    }

    #[test]
    fn is_allowlisted_rejects_every_non_completion_type() {
        // Even carrying a valid completion meta, a non-`completion` type is
        // never feed-eligible — the type is the gate, not the payload.
        for kind in ["chat", "task", "handoff", "ack"] {
            assert!(
                !is_allowlisted(&env(kind, Some(crate::test_support::completion_meta()))),
                "type {kind:?} must never be allowlisted"
            );
            assert!(!is_allowlisted(&env(kind, None)));
        }
    }

    // ---- is_public_visibility — the fail-closed visibility gate ------------

    #[test]
    fn is_public_visibility_accepts_exact_public_string() {
        let mut meta = crate::test_support::completion_meta();
        meta["visibility"] = json!("public");
        assert!(is_public_visibility(&meta));
    }

    #[test]
    fn is_public_visibility_rejects_private_string() {
        let mut meta = crate::test_support::completion_meta();
        meta["visibility"] = json!("private");
        assert!(!is_public_visibility(&meta));
    }

    #[test]
    fn is_public_visibility_rejects_absent_key() {
        // No `visibility` key at all (the fixture's default shape) must fail
        // closed — absence must never be treated as public.
        let meta = crate::test_support::completion_meta();
        assert!(!is_public_visibility(&meta));
    }

    #[test]
    fn is_public_visibility_rejects_non_string_values() {
        for value in [json!(null), json!(123), json!(true), json!(["public"])] {
            let mut meta = crate::test_support::completion_meta();
            meta["visibility"] = value.clone();
            assert!(
                !is_public_visibility(&meta),
                "non-string visibility {value:?} must be withheld"
            );
        }
    }

    #[test]
    fn is_public_visibility_rejects_unrecognized_strings() {
        let mut meta = crate::test_support::completion_meta();
        meta["visibility"] = json!("internal");
        assert!(!is_public_visibility(&meta));
    }

    // ---- redact ------------------------------------------------------------

    #[test]
    fn redact_strips_matches_from_every_string_field() {
        let meta = json!({
            "schema": "completion-v1",
            "agent": "secret_agent",
            "repo": "acme/secret-repo",
            "ref": "https://internal.acme.example/pr/1",
            "nested": { "note": "contains secret token here" },
            "list": ["secret", "clean"],
        });
        let out = redact(&meta, &["secret".to_owned(), "acme".to_owned()]);
        assert_eq!(out["agent"], "[REDACTED]_agent");
        assert_eq!(out["repo"], "[REDACTED]/[REDACTED]-repo");
        assert_eq!(out["ref"], "https://internal.[REDACTED].example/pr/1");
        assert_eq!(out["nested"]["note"], "contains [REDACTED] token here");
        assert_eq!(out["list"][0], "[REDACTED]");
        assert_eq!(out["list"][1], "clean");
        // Non-string values are untouched.
        assert_eq!(out["schema"], "completion-v1");
    }

    #[test]
    fn redact_covers_overlapping_matches_in_either_order() {
        for ([a, b], input, expected) in [
            (
                ["example.com", "git.example.com"],
                "git.example.com/x",
                "[REDACTED]/x",
            ),
            (
                ["acme", "acme-payments"],
                "acme-payments/ledger",
                "[REDACTED]/ledger",
            ),
            (["foo-bar", "bar-baz"], "foo-bar-baz", "[REDACTED]"),
        ] {
            for patterns in [[a, b], [b, a]] {
                let deny = patterns.map(str::to_owned);
                assert_eq!(redact(&json!(input), &deny), expected, "{patterns:?}");
            }
        }
    }

    #[test]
    fn redact_matches_only_original_string_values() {
        let deny = ["secret", "RED", "éé", "a.b"].map(str::to_owned);
        let meta = json!({ "secret": ["secretRED", "xéééé!", "a.b axb A.B", 7, false, null] });
        assert_eq!(
            redact(&meta, &deny),
            json!({ "secret": [
                "[REDACTED][REDACTED]", "x[REDACTED]!", "[REDACTED] axb A.B", 7, false, null
            ] })
        );
    }

    #[test]
    fn redact_with_no_patterns_is_identity() {
        let meta = crate::test_support::completion_meta();
        assert_eq!(redact(&meta, &[]), meta);
    }

    #[test]
    fn redact_ignores_empty_patterns() {
        let meta = json!({ "agent": "writer" });
        // An empty pattern must not "match everywhere" and blow the string away.
        assert_eq!(redact(&meta, &[String::new()]), meta);
    }

    // ---- validate_egress_config — boot guard -------------------------------

    #[test]
    fn config_guard_rejects_rooms_without_deny_patterns() {
        let cfg = config(&["!room:x"], &[], 0, PathBuf::from("/tmp/sink.jsonl"));
        assert!(validate_egress_config(&cfg).is_err());
    }

    #[test]
    fn config_guard_accepts_rooms_with_deny_patterns() {
        let cfg = config(
            &["!room:x"],
            &["secret"],
            0,
            PathBuf::from("/tmp/sink.jsonl"),
        );
        assert!(validate_egress_config(&cfg).is_ok());
    }

    #[test]
    fn config_guard_accepts_empty_rooms_even_without_deny_patterns() {
        // An empty allowlist can never publish, so an empty deny list is moot.
        let cfg = config(&[], &[], 0, PathBuf::from("/tmp/sink.jsonl"));
        assert!(validate_egress_config(&cfg).is_ok());
    }

    #[test]
    fn config_guard_rejects_no_sink_configured() {
        let cfg = EgressConfig {
            rooms: vec![],
            deny_patterns: vec![],
            delay_seconds: 0,
            sink_path: None,
            sink_url: None,
            sink_url_file: None,
        };
        assert!(validate_egress_config(&cfg).is_err());
    }

    #[tokio::test]
    async fn a_transport_error_does_not_log_the_sink_url_secret() {
        // #215: reqwest's error Display appends the full request URL, and the
        // sink URL usually carries an ingest secret as `?key=`. Point the sink
        // at a port nothing listens on so the POST fails at the transport.
        let port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let url = format!("http://127.0.0.1:{port}/ingest?key=transport-secret&x=1");
        let egress = Egress::open_in_memory(http_config(&["!r:x"], &["nothing"], 0, url)).unwrap();
        let Err(err) = egress.publish_to_sink("!r:x", "$e", json!({})).await else {
            panic!("nothing listens there, the POST must fail");
        };
        let msg = err.to_string();
        assert!(!msg.contains("transport-secret"), "{msg}");
        assert!(msg.contains("/ingest?key=REDACTED&x=1"), "{msg}");
    }

    #[test]
    fn config_guard_accepts_sink_url_alone() {
        let cfg = http_config(&[], &[], 0, "https://example.com/feed".to_owned());
        assert!(validate_egress_config(&cfg).is_ok());
    }

    // ---- edit_target -------------------------------------------------------

    #[test]
    fn edit_target_extracts_replace_relation() {
        let content = json!({
            "body": "* edited",
            "m.relates_to": { "rel_type": "m.replace", "event_id": "$orig" },
        });
        assert_eq!(edit_target(&content).as_deref(), Some("$orig"));
    }

    #[test]
    fn edit_target_ignores_non_replace_relations() {
        let thread = json!({
            "m.relates_to": { "rel_type": "m.thread", "event_id": "$root" },
        });
        assert!(edit_target(&thread).is_none());
        assert!(edit_target(&json!({ "body": "no relation" })).is_none());
    }

    // ---- delay buffer: timing + retraction (the core behavior) -------------

    #[tokio::test]
    async fn consider_ignores_rooms_not_in_the_allowlist() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let egress = Egress::open_in_memory(config(
            &["!allowed:x"],
            &["secret"],
            0,
            dir.join("sink.jsonl"),
        ))
        .unwrap();
        let queued = egress
            .consider(
                "!other:x",
                "$1",
                &env("completion", Some(crate::test_support::completion_meta())),
            )
            .await
            .unwrap();
        assert!(!queued, "a room outside the allowlist must never queue");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn consider_ignores_non_feed_eligible_envelopes() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["secret"], 0, dir.join("sink.jsonl")))
                .unwrap();
        assert!(!egress
            .consider("!r:x", "$1", &env("chat", None))
            .await
            .unwrap());
        assert!(!egress
            .consider("!r:x", "$2", &env("completion", None))
            .await
            .unwrap());
        std::fs::remove_dir_all(dir).ok();
    }

    /// How many rows (of any state) exist in the delay buffer — used to
    /// assert a withheld/ignored `consider` left nothing queued at all,
    /// not merely nothing *due*.
    async fn pending_publish_row_count(egress: &Egress) -> i64 {
        let conn = egress.conn.lock().await;
        conn.query_row("SELECT COUNT(*) FROM pending_publish", [], |row| row.get(0))
            .unwrap()
    }

    /// The `payload_json` buffered for one source event, exactly as stored —
    /// what is at rest in the delay buffer, whether or not it has published.
    async fn queued_payload_json(egress: &Egress, room_id: &str, event_id: &str) -> String {
        let conn = egress.conn.lock().await;
        conn.query_row(
            "SELECT payload_json FROM pending_publish WHERE room_id = ?1 AND event_id = ?2",
            params![room_id, event_id],
            |row| row.get(0),
        )
        .unwrap()
    }

    /// `(event_id, published, failed, attempts)` for every buffered row, in
    /// queue order.
    async fn row_outcomes(egress: &Egress) -> Vec<(String, bool, bool, i64)> {
        let conn = egress.conn.lock().await;
        let mut stmt = conn
            .prepare(
                "SELECT event_id, published, failed, attempts FROM pending_publish ORDER BY id",
            )
            .unwrap();
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        rows
    }

    #[tokio::test]
    async fn consider_publishes_when_visibility_is_public() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["secret"], 0, dir.join("sink.jsonl")))
                .unwrap();
        let mut meta = crate::test_support::completion_meta();
        meta["visibility"] = json!("public");
        let queued = egress
            .consider("!r:x", "$1", &env("completion", Some(meta)))
            .await
            .unwrap();
        assert!(queued, "visibility: \"public\" must be publish-eligible");
        assert_eq!(pending_publish_row_count(&egress).await, 1);
        std::fs::remove_dir_all(dir).ok();
    }

    /// Mixed daemon versions share signal rooms: older ones send envelopes as
    /// `m.text`, newer ones as `m.notice`. Egress gates on the parsed envelope,
    /// never on msgtype, so a public completion must queue for publication
    /// from the full ingest path (`from_event_json` -> `consider`) under
    /// either msgtype — including content built by this daemon's own
    /// `to_event_content`.
    #[tokio::test]
    async fn consider_publishes_completions_sent_as_notice_or_text() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["secret"], 0, dir.join("sink.jsonl")))
                .unwrap();
        let mut meta = crate::test_support::completion_meta();
        meta["visibility"] = json!("public");
        let completion = env("completion", Some(meta));
        let own = crate::envelope::to_event_content(&completion, None);
        assert_eq!(own["msgtype"], "m.notice");
        let mut legacy = own.clone();
        legacy["msgtype"] = json!("m.text");

        for (i, content) in [own, legacy].iter().enumerate() {
            let parsed = match crate::envelope::from_event_json(
                content,
                "@safehoused:x",
                &["builder_agent".to_owned()],
                None,
            ) {
                crate::envelope::Inbound::Envelope(e, _) => e,
                other => panic!("expected Envelope, got {other:?}"),
            };
            let queued = egress
                .consider("!r:x", &format!("${i}"), &parsed)
                .await
                .unwrap();
            assert!(
                queued,
                "{} completion must be publish-eligible",
                content["msgtype"]
            );
        }
        assert_eq!(pending_publish_row_count(&egress).await, 2);
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn consider_withholds_when_visibility_is_private() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["secret"], 0, dir.join("sink.jsonl")))
                .unwrap();
        let mut meta = crate::test_support::completion_meta();
        meta["visibility"] = json!("private");
        let queued = egress
            .consider("!r:x", "$1", &env("completion", Some(meta)))
            .await
            .unwrap();
        assert!(!queued, "visibility: \"private\" must never publish");
        assert_eq!(
            pending_publish_row_count(&egress).await,
            0,
            "a withheld completion must leave nothing queued, not merely nothing due"
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn consider_withholds_when_visibility_is_absent() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["secret"], 0, dir.join("sink.jsonl")))
                .unwrap();
        // The default fixture carries no `visibility` key at all — absence
        // must fail closed, matching an older producer that predates the
        // field, not be treated as implicitly public.
        let meta = crate::test_support::completion_meta();
        let queued = egress
            .consider("!r:x", "$1", &env("completion", Some(meta)))
            .await
            .unwrap();
        assert!(!queued, "an absent visibility key must never publish");
        assert_eq!(pending_publish_row_count(&egress).await, 0);
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn consider_withholds_when_visibility_is_non_string() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["secret"], 0, dir.join("sink.jsonl")))
                .unwrap();
        for (idx, value) in [json!(123), json!(true), json!(null)]
            .into_iter()
            .enumerate()
        {
            let mut meta = crate::test_support::completion_meta();
            meta["visibility"] = value.clone();
            let queued = egress
                .consider(
                    "!r:x",
                    &format!("$non-string-{idx}"),
                    &env("completion", Some(meta)),
                )
                .await
                .unwrap();
            assert!(
                !queued,
                "non-string visibility {value:?} must never publish"
            );
        }
        assert_eq!(pending_publish_row_count(&egress).await, 0);
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn consider_withholds_unrecognized_visibility_strings() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["secret"], 0, dir.join("sink.jsonl")))
                .unwrap();
        let mut meta = crate::test_support::completion_meta();
        meta["visibility"] = json!("internal");
        let queued = egress
            .consider("!r:x", "$1", &env("completion", Some(meta)))
            .await
            .unwrap();
        assert!(
            !queued,
            "an unrecognized visibility string must never publish"
        );
        assert_eq!(pending_publish_row_count(&egress).await, 0);
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn publish_only_after_delay_elapses() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let sink = dir.join("sink.jsonl");
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["nothing"], 0, sink.clone())).unwrap();
        // Enqueue with an explicit future publish_after so timing is deterministic.
        let payload = redact(
            &crate::test_support::completion_meta(),
            &egress.deny_patterns,
        );
        egress.enqueue("!r:x", "$1", 1_000, &payload).await.unwrap();

        // Before the delay elapses: nothing publishes, sink stays absent.
        let early = egress.publish_due(999).await.unwrap();
        assert!(early.is_empty(), "must not publish before publish_after");
        assert!(!sink.exists(), "sink must not be written before the delay");

        // At/after publish_after: exactly one record, written to the sink.
        let due = egress.publish_due(1_000).await.unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].event_id, "$1");
        let sink_body = std::fs::read_to_string(&sink).unwrap();
        assert_eq!(sink_body.lines().count(), 1);
        let line: Value = serde_json::from_str(sink_body.lines().next().unwrap()).unwrap();
        assert_eq!(line["room_id"], "!r:x");
        assert_eq!(line["event_id"], "$1");
        assert_eq!(line["payload"]["schema"], "completion-v1");

        // Idempotent: a later poll does not re-publish the same row.
        let again = egress.publish_due(2_000).await.unwrap();
        assert!(again.is_empty(), "a published row must never re-emit");
        assert_eq!(std::fs::read_to_string(&sink).unwrap().lines().count(), 1);
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn retraction_inside_the_window_suppresses_publish() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let sink = dir.join("sink.jsonl");
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["nothing"], 0, sink.clone())).unwrap();
        let payload = redact(
            &crate::test_support::completion_meta(),
            &egress.deny_patterns,
        );
        egress
            .enqueue("!r:x", "$src", 1_000, &payload)
            .await
            .unwrap();

        // Source event edited/redacted before publish_after -> retracted.
        egress.retract("!r:x", "$src").await.unwrap();

        let due = egress.publish_due(5_000).await.unwrap();
        assert!(due.is_empty(), "a retracted completion must never publish");
        assert!(!sink.exists(), "the sink must stay empty for a retraction");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn retraction_of_unrelated_event_does_not_suppress() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let sink = dir.join("sink.jsonl");
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["nothing"], 0, sink.clone())).unwrap();
        let payload = redact(
            &crate::test_support::completion_meta(),
            &egress.deny_patterns,
        );
        egress
            .enqueue("!r:x", "$src", 1_000, &payload)
            .await
            .unwrap();

        // A redaction of some *other* event must not touch this pending row.
        egress.retract("!r:x", "$unrelated").await.unwrap();

        let due = egress.publish_due(5_000).await.unwrap();
        assert_eq!(due.len(), 1, "unrelated retraction must not suppress");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn consider_redacts_before_queuing() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let sink = dir.join("sink.jsonl");
        // Deny the repo owner substring; it must be gone from the queued payload.
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["rjwalters"], 0, sink.clone())).unwrap();
        assert!(egress
            .consider(
                "!r:x",
                "$1",
                &env("completion", Some(public_completion_meta()))
            )
            .await
            .unwrap());

        // At rest, before anything publishes: the buffered row is already clean.
        let queued_json = queued_payload_json(&egress, "!r:x", "$1").await;
        assert!(!queued_json.contains("rjwalters"), "{queued_json}");
        let queued: Value = serde_json::from_str(&queued_json).unwrap();
        assert_eq!(queued["repo"], "[REDACTED]/safehouse");
        assert!(!queued["ref"].as_str().unwrap().contains("rjwalters"));
        assert!(!sink.exists(), "nothing may be delivered before the poll");

        // At delivery: the sink receives exactly that queued payload.
        let due = egress.publish_due(unix_now() + 10).await.unwrap();
        assert_eq!(due.len(), 1);
        let sink_body = std::fs::read_to_string(&sink).unwrap();
        assert!(!sink_body.contains("rjwalters"), "{sink_body}");
        assert_eq!(sink_body.lines().count(), 1);
        let line: Value = serde_json::from_str(sink_body.lines().next().unwrap()).unwrap();
        assert_eq!(line["payload"], queued);
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn overlapping_patterns_are_redacted_in_the_queue_and_file_sink_in_either_order() {
        let mut meta = public_completion_meta();
        meta["repo"] = json!("acme-payments/ledger");
        meta["ref"] = json!("https://git.example.com/acme-payments/ledger/pull/7");
        meta["detail"] = json!(["foo-bar-baz"]);
        let completion = env("completion", Some(meta));

        let mut expected = public_completion_meta();
        expected["repo"] = json!("[REDACTED]/ledger");
        expected["ref"] = json!("https://[REDACTED]/[REDACTED]/ledger/pull/7");
        expected["detail"] = json!(["[REDACTED]"]);

        let patterns = [
            "example.com",
            "git.example.com",
            "acme",
            "acme-payments",
            "foo-bar",
            "bar-baz",
        ];
        let mut reversed = patterns;
        reversed.reverse();
        for deny in [patterns, reversed] {
            let dir = crate::test_support::Scratch::new("safehoused-egress-test");
            let sink = dir.join("sink.jsonl");
            let egress = Egress::open_in_memory(config(&["!r:x"], &deny, 0, sink.clone())).unwrap();
            assert!(egress.consider("!r:x", "$1", &completion).await.unwrap());
            let queued: Value =
                serde_json::from_str(&queued_payload_json(&egress, "!r:x", "$1").await).unwrap();

            assert_eq!(egress.publish_due(unix_now() + 10).await.unwrap().len(), 1);
            let line: Value = serde_json::from_slice(&std::fs::read(&sink).unwrap()).unwrap();
            assert_eq!(line["payload"], expected, "{deny:?}");
            assert_eq!(queued, expected, "{deny:?}");
        }
    }

    #[tokio::test]
    async fn buffer_is_durable_across_reopen() {
        // Mirrors mailbox.rs's restart test: a completion queued before a
        // "restart" (fresh handle over the same file) still publishes after.
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let db = dir.join("egress.sqlite3");
        let sink = dir.join("sink.jsonl");
        {
            let egress =
                Egress::open(config(&["!r:x"], &["nothing"], 0, sink.clone()), &db).unwrap();
            let payload = redact(
                &crate::test_support::completion_meta(),
                &["nothing".to_owned()],
            );
            egress.enqueue("!r:x", "$1", 1_000, &payload).await.unwrap();
        }
        let reopened = Egress::open(config(&["!r:x"], &["nothing"], 0, sink.clone()), &db).unwrap();
        let due = reopened.publish_due(2_000).await.unwrap();
        assert_eq!(due.len(), 1, "a buffered row must survive a restart");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn duplicate_enqueue_is_ignored() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["nothing"], 0, dir.join("sink.jsonl")))
                .unwrap();
        let payload = redact(
            &crate::test_support::completion_meta(),
            &["nothing".to_owned()],
        );
        egress.enqueue("!r:x", "$1", 1_000, &payload).await.unwrap();
        egress.enqueue("!r:x", "$1", 1_000, &payload).await.unwrap();
        let due = egress.publish_due(2_000).await.unwrap();
        assert_eq!(
            due.len(),
            1,
            "the same source event must queue at most once"
        );
        std::fs::remove_dir_all(dir).ok();
    }

    // ---- pre-existing `egress.sqlite3` migration (attempts/failed) ---------

    #[tokio::test]
    async fn opening_a_pre_31_store_adds_attempts_and_failed_columns() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let db = dir.join("egress.sqlite3");
        let sink = dir.join("sink.jsonl");
        let cfg = config(&["!r:x"], &["nothing"], 0, sink.clone());
        let old_payload = json!({"schema": "completion-v1", "ref": "before"});
        let new_payload = json!({"schema": "completion-v1", "ref": "after"});
        {
            // Simulate a #30-vintage store: the base table, no attempts/failed.
            let conn = Connection::open(&db).unwrap();
            conn.execute_batch(
                "CREATE TABLE pending_publish (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    room_id TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    publish_after INTEGER NOT NULL,
                    payload_json TEXT NOT NULL,
                    retracted INTEGER NOT NULL DEFAULT 0,
                    published INTEGER NOT NULL DEFAULT 0
                );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO pending_publish (room_id, event_id, publish_after, payload_json) \
                 VALUES ('!r:x', '$old', 0, ?1)",
                [old_payload.to_string()],
            )
            .unwrap();
        }
        // The retry defaults must work for rows queued on either side of the upgrade.
        let egress = Egress::open(cfg.clone(), &db).unwrap();
        egress
            .enqueue("!r:x", "$new", 0, &new_payload)
            .await
            .unwrap();
        let due = egress.publish_due(0).await.unwrap();
        assert_eq!(due.len(), 2);
        assert_eq!(due[0].event_id, "$old");
        assert_eq!(due[1].event_id, "$new");
        drop(egress);

        let reopened = Egress::open(cfg, &db).unwrap();
        assert!(reopened.publish_due(0).await.unwrap().is_empty());

        // After both polls, the sink must contain each row's original payload exactly once.
        let delivered: Vec<Value> = std::fs::read_to_string(sink)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            delivered,
            [
                json!({"room_id": "!r:x", "event_id": "$old", "payload": old_payload}),
                json!({"room_id": "!r:x", "event_id": "$new", "payload": new_payload}),
            ]
        );
        std::fs::remove_dir_all(dir).ok();
    }

    // ---- HTTP sink (#31) ----------------------------------------------------

    #[tokio::test]
    async fn http_sink_posts_expected_payload_only_after_delay() {
        let (url, received) = spawn_mock_sink(vec![200]).await;
        let egress = Egress::open_in_memory(http_config(&["!r:x"], &["nothing"], 0, url)).unwrap();
        let payload = redact(
            &crate::test_support::completion_meta(),
            &["nothing".to_owned()],
        );
        egress.enqueue("!r:x", "$1", 1_000, &payload).await.unwrap();

        // Before the delay elapses: no request at all.
        let early = egress.publish_due(999).await.unwrap();
        assert!(early.is_empty());
        assert!(received.lock().await.is_empty(), "must not POST early");

        // At/after publish_after: exactly one POST, with the redacted payload
        // wrapped in the (room_id, event_id, payload) dedup envelope.
        let due = egress.publish_due(1_000).await.unwrap();
        assert_eq!(due.len(), 1);
        let bodies = received.lock().await;
        assert_eq!(bodies.len(), 1);
        assert_eq!(bodies[0]["room_id"], "!r:x");
        assert_eq!(bodies[0]["event_id"], "$1");
        assert_eq!(bodies[0]["payload"]["schema"], "completion-v1");
    }

    #[tokio::test]
    async fn http_sink_5xx_triggers_bounded_retry_then_succeeds() {
        let (url, received) = spawn_mock_sink(vec![500, 500, 200]).await;
        let egress = Egress::open_in_memory(http_config(&["!r:x"], &["nothing"], 0, url)).unwrap();
        let payload = redact(
            &crate::test_support::completion_meta(),
            &["nothing".to_owned()],
        );
        egress.enqueue("!r:x", "$1", 1_000, &payload).await.unwrap();

        // Attempt 1: 500 -> retryable, row rescheduled (not published, not failed).
        let due = egress.publish_due(1_000).await.unwrap();
        assert!(due.is_empty());
        // A big future `now` clears whatever backoff was applied, so the next
        // poll retries immediately without the test needing to know the exact
        // backoff duration.
        let due = egress.publish_due(1_000_000).await.unwrap();
        assert!(due.is_empty(), "attempt 2 (still 500) must not publish");
        let due = egress.publish_due(2_000_000).await.unwrap();
        assert_eq!(due.len(), 1, "attempt 3 (200) must publish");
        assert_eq!(received.lock().await.len(), 3, "exactly 3 POSTs total");
    }

    #[tokio::test]
    async fn http_sink_4xx_does_not_retry() {
        let (url, received) = spawn_mock_sink(vec![400]).await;
        let egress = Egress::open_in_memory(http_config(&["!r:x"], &["nothing"], 0, url)).unwrap();
        let payload = redact(
            &crate::test_support::completion_meta(),
            &["nothing".to_owned()],
        );
        egress.enqueue("!r:x", "$1", 1_000, &payload).await.unwrap();

        let due = egress.publish_due(1_000).await.unwrap();
        assert!(due.is_empty(), "a 4xx must not count as published");
        assert_eq!(received.lock().await.len(), 1, "exactly one attempt made");

        // A much later poll must not retry a 4xx-failed row at all.
        let due = egress.publish_due(1_000_000).await.unwrap();
        assert!(due.is_empty());
        assert_eq!(
            received.lock().await.len(),
            1,
            "a 4xx row must never be retried, even much later"
        );
    }

    /// The statuses reqwest's default redirect policy would follow.
    const REDIRECT_STATUSES: [u16; 5] = [301, 302, 303, 307, 308];

    #[tokio::test]
    async fn http_sink_redirect_is_not_followed_and_fails_the_row() {
        // #633: a second server that answers 200 to anything stands in for
        // wherever the redirect points — a login page, a moved host. Followed,
        // a 301/302/303 reaches it as a bodiless GET and a 307/308 as a re-POST
        // of the completion; either way its 200 would mark the row published.
        for status in REDIRECT_STATUSES {
            let (target_url, target_seen) = spawn_recording_server(200, None).await;
            let (sink_url, sink_seen) =
                spawn_recording_server(status, Some(format!("{target_url}/landing"))).await;
            let egress = Egress::open_in_memory(http_config(
                &["!r:x"],
                &["nothing"],
                0,
                format!("{sink_url}/ingest?key=probe-secret"),
            ))
            .unwrap();
            let payload = redact(
                &crate::test_support::completion_meta(),
                &["nothing".to_owned()],
            );
            egress.enqueue("!r:x", "$1", 1_000, &payload).await.unwrap();

            let due = egress.publish_due(1_000).await.unwrap();
            assert_eq!(
                *target_seen.lock().await,
                Vec::<String>::new(),
                "a {status} must not be followed to the server it points at"
            );
            assert!(due.is_empty(), "a {status} must not count as published");
            assert_eq!(
                row_outcomes(&egress).await,
                [("$1".to_owned(), false, true, 0)],
                "a {status} must leave the row failed and unpublished, with no retry spent"
            );

            // A much later poll must not retry the row, nor follow the
            // redirect then.
            let due = egress.publish_due(1_000_000).await.unwrap();
            assert!(due.is_empty());
            let sink_seen = sink_seen.lock().await;
            assert_eq!(
                sink_seen.len(),
                1,
                "a {status} row gets exactly one attempt, ever: {sink_seen:?}"
            );
            assert!(
                sink_seen[0].starts_with("POST /ingest?key=probe-secret "),
                "{status}: {sink_seen:?}"
            );
            assert_eq!(
                *target_seen.lock().await,
                Vec::<String>::new(),
                "a {status} must not be followed on a later poll either"
            );
        }
    }

    #[tokio::test]
    async fn a_redirect_error_says_what_to_fix_without_the_url_secret_or_the_target() {
        // The `Location` points at a port nothing listens on, so a client that
        // did follow it would fail at the transport rather than reach anyone.
        let location = format!("{}/landing?token=location-secret", unreachable_addr());
        for status in REDIRECT_STATUSES {
            let (sink_url, _sink_seen) =
                spawn_recording_server(status, Some(location.clone())).await;
            let egress = Egress::open_in_memory(http_config(
                &["!r:x"],
                &["nothing"],
                0,
                format!("{sink_url}/ingest?key=probe-secret"),
            ))
            .unwrap();
            let Err(err) = egress.publish_to_sink("!r:x", "$e", json!({})).await else {
                panic!("a {status} must not count as delivered");
            };
            let msg = err.to_string();
            assert!(
                matches!(err, SinkError::Terminal(_)),
                "a {status} is the operator's to fix, not a fault to retry: {msg}"
            );
            assert!(msg.contains(&format!("sink returned {status} ")), "{msg}");
            assert!(msg.contains("sink_url must be the final address"), "{msg}");
            assert!(!msg.contains("probe-secret"), "{msg}");
            assert!(
                !msg.contains("location-secret") && !msg.contains("/landing"),
                "{msg}"
            );
        }
    }

    #[tokio::test]
    async fn recording_server_records_a_bodiless_get_and_a_connection_closed_mid_request() {
        let (url, seen) = spawn_recording_server(200, None).await;
        let addr = url.trim_start_matches("http://");

        let mut get = tokio::net::TcpStream::connect(addr).await.unwrap();
        get.write_all(b"GET /landing HTTP/1.1\r\nhost: target\r\n\r\n")
            .await
            .unwrap();
        let mut reply = String::new();
        get.read_to_string(&mut reply).await.unwrap();
        assert!(reply.starts_with("HTTP/1.1 200 OK\r\n"), "{reply}");

        let mut closed = tokio::net::TcpStream::connect(addr).await.unwrap();
        closed
            .write_all(b"GET /landing HTTP/1.1\r\nhost: target\r\n\r")
            .await
            .unwrap();
        closed.shutdown().await.unwrap();
        reply.clear();
        tokio::time::timeout(Duration::from_secs(5), closed.read_to_string(&mut reply))
            .await
            .expect("the server closes the incomplete connection")
            .unwrap();
        assert!(reply.is_empty(), "{reply}");
        assert_eq!(
            *seen.lock().await,
            [
                "GET /landing HTTP/1.1\r\nhost: target\r\n",
                "<closed before a full request>",
            ]
        );
    }

    #[tokio::test]
    async fn http_sink_gives_up_after_max_attempts_on_repeated_5xx() {
        let (url, received) = spawn_mock_sink(vec![500]).await;
        let egress = Egress::open_in_memory(http_config(&["!r:x"], &["nothing"], 0, url)).unwrap();
        let payload = redact(
            &crate::test_support::completion_meta(),
            &["nothing".to_owned()],
        );
        egress.enqueue("!r:x", "$1", 1_000, &payload).await.unwrap();

        let mut now = 1_000i64;
        for _ in 0..MAX_PUBLISH_ATTEMPTS {
            let due = egress.publish_due(now).await.unwrap();
            assert!(due.is_empty());
            now += 1_000_000; // clear backoff unconditionally between polls
        }
        let attempts_made = received.lock().await.len();
        assert_eq!(
            attempts_made as i64, MAX_PUBLISH_ATTEMPTS,
            "must stop at the attempt cap"
        );

        // One more poll: the row is `failed` now, so no further request fires.
        let due = egress.publish_due(now).await.unwrap();
        assert!(due.is_empty());
        assert_eq!(
            received.lock().await.len(),
            attempts_made,
            "a failed row must never be retried again"
        );
    }

    #[tokio::test]
    async fn http_sink_unreachable_does_not_hang_or_crash() {
        let egress =
            Egress::open_in_memory(http_config(&["!r:x"], &["nothing"], 0, unreachable_addr()))
                .unwrap();
        let payload = redact(
            &crate::test_support::completion_meta(),
            &["nothing".to_owned()],
        );
        egress.enqueue("!r:x", "$1", 1_000, &payload).await.unwrap();

        // Bounded by the test harness itself: if this hangs, the test times
        // out rather than the process. A connection-refused failure returns
        // near-instantly, well inside HTTP_TIMEOUT.
        let due = tokio::time::timeout(Duration::from_secs(5), egress.publish_due(1_000))
            .await
            .expect("publish_due must not hang against an unreachable sink")
            .unwrap();
        assert!(
            due.is_empty(),
            "an unreachable sink must not count as published"
        );
    }

    #[tokio::test]
    async fn http_sink_failure_does_not_block_consider_on_other_rooms() {
        // The core "must not stall the sync loop" property: even mid-retry
        // against a bad sink, `consider`/`retract` (the live event-dispatch
        // path, sharing the same connection) keep working.
        let (url, _received) = spawn_mock_sink(vec![500]).await;
        let egress = Egress::open_in_memory(http_config(&["!r:x"], &["nothing"], 0, url)).unwrap();
        let payload = redact(
            &crate::test_support::completion_meta(),
            &["nothing".to_owned()],
        );
        egress
            .enqueue("!r:x", "$stuck", 1_000, &payload)
            .await
            .unwrap();
        let _ = egress.publish_due(1_000).await.unwrap();

        // consider() must still work immediately after a publish attempt.
        let queued = egress
            .consider(
                "!r:x",
                "$new",
                &env("completion", Some(public_completion_meta())),
            )
            .await
            .unwrap();
        assert!(queued);
    }

    // ---- one body for either sink (#439) -----------------------------------

    /// [`public_completion_meta`] plus extra nested fields that all carry the
    /// `rjwalters` substring, so a deny pattern has to reach every depth of
    /// what is delivered, not only the top-level strings.
    fn nested_public_completion_meta() -> Value {
        let mut meta = public_completion_meta();
        meta["detail"] = json!({
            "reviewers": ["rjwalters", "someone-else"],
            "links": { "fork": "https://github.com/rjwalters/fork" },
        });
        meta
    }

    /// [`public_completion_meta`] plus strings that JSON has to escape — a line
    /// feed, a CRLF, a tab, quotes, a backslash — beside text that is written
    /// as is. A raw newline reaching the sink would split the record in two.
    fn escaped_public_completion_meta() -> Value {
        let mut meta = public_completion_meta();
        meta["detail"] = json!({
            "note": "first line\nsecond \"quoted\" line\r\n\tby rjwalters \\ café ✓",
            "reviewers": ["a \"b\"\nc"],
        });
        meta
    }

    #[tokio::test]
    async fn file_and_http_sinks_publish_the_same_redacted_body() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let sink = dir.join("sink.jsonl");
        let (url, received) = spawn_mock_sink(vec![200]).await;
        let to_file =
            Egress::open_in_memory(config(&["!r:x"], &["rjwalters"], 0, sink.clone())).unwrap();
        let to_http =
            Egress::open_in_memory(http_config(&["!r:x"], &["rjwalters"], 0, url)).unwrap();
        // Two records, each published by its own poll: the second is appended
        // to a file that already holds the first (#640).
        let completions = [
            (
                "$1",
                env("completion", Some(nested_public_completion_meta())),
            ),
            (
                "$2",
                env("completion", Some(escaped_public_completion_meta())),
            ),
        ];
        for (event_id, completion) in &completions {
            for egress in [&to_file, &to_http] {
                assert!(egress.consider("!r:x", event_id, completion).await.unwrap());
                let due = egress.publish_due(unix_now() + 10).await.unwrap();
                assert_eq!(
                    due,
                    [PublishedRecord {
                        room_id: "!r:x".to_owned(),
                        event_id: (*event_id).to_owned(),
                    }]
                );
            }
        }

        // Redaction reached the nested fields of the buffered payload...
        let queued: Value =
            serde_json::from_str(&queued_payload_json(&to_file, "!r:x", "$1").await).unwrap();
        assert_eq!(
            queued["detail"],
            json!({
                "reviewers": ["[REDACTED]", "someone-else"],
                "links": { "fork": "https://github.com/[REDACTED]/fork" },
            })
        );
        // ...and left every other character of the escaped strings alone.
        let queued_escaped: Value =
            serde_json::from_str(&queued_payload_json(&to_file, "!r:x", "$2").await).unwrap();
        assert_eq!(
            queued_escaped["detail"],
            json!({
                "note": "first line\nsecond \"quoted\" line\r\n\tby [REDACTED] \\ café ✓",
                "reviewers": ["a \"b\"\nc"],
            })
        );
        // Each file line is that payload wrapped with both ids, nothing more...
        let expected = [
            json!({ "room_id": "!r:x", "event_id": "$1", "payload": queued }),
            json!({ "room_id": "!r:x", "event_id": "$2", "payload": queued_escaped }),
        ];
        let sink_bytes = std::fs::read(&sink).unwrap();
        let sink_body = std::str::from_utf8(&sink_bytes).unwrap();
        assert!(!sink_body.contains("rjwalters"), "{sink_body}");
        // ...byte for byte: the compact JSON, then one newline, per record.
        assert_eq!(
            sink_body,
            format!("{}\n{}\n", expected[0], expected[1]),
            "the sink file is not exactly two framed records"
        );
        // The only raw newlines are the two that end a record: the embedded
        // line breaks and quotes are on disk in their escaped form.
        assert_eq!(sink_bytes.iter().filter(|b| **b == b'\n').count(), 2);
        assert!(!sink_bytes.contains(&b'\r'), "{sink_body}");
        assert!(!sink_bytes.contains(&b'\t'), "{sink_body}");
        assert!(
            sink_body.contains(
                r#""note":"first line\nsecond \"quoted\" line\r\n\tby [REDACTED] \\ café ✓""#
            ),
            "{sink_body}"
        );
        assert!(
            sink_body.contains(r#""reviewers":["a \"b\"\nc"]"#),
            "{sink_body}"
        );
        let lines: Vec<Value> = sink_body
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines, expected);
        // ...and the HTTP sink POSTs the same two bodies.
        assert_eq!(*received.lock().await, lines);
        std::fs::remove_dir_all(dir).ok();
    }

    // ---- one write per file-sink record (#640) -----------------------------

    /// Records each `write` call it is handed, and accepts at most `limit`
    /// bytes of it — `usize::MAX` for a writer that never writes short.
    struct WriteLog {
        writes: Vec<Vec<u8>>,
        limit: usize,
    }

    impl Write for WriteLog {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let taken = buf.len().min(self.limit);
            self.writes.push(buf[..taken].to_vec());
            Ok(taken)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn nested_record() -> Value {
        json!({
            "room_id": "!r:x",
            "event_id": "$1",
            "payload": nested_public_completion_meta(),
        })
    }

    #[test]
    fn a_file_sink_record_reaches_its_writer_in_one_write() {
        let record = nested_record();
        let line = format!("{record}\n");
        let mut out = WriteLog {
            writes: Vec::new(),
            limit: usize::MAX,
        };
        append_record(&mut out, record).unwrap();
        // The whole record and its newline, in a single call: nothing another
        // appender to the same file could land in the middle of. Formatting
        // the value straight into the handle made it one call per fragment.
        assert_eq!(out.writes, [line.into_bytes()]);
    }

    #[test]
    fn a_short_write_still_delivers_the_whole_file_sink_record() {
        let record = nested_record();
        let line = format!("{record}\n");
        let mut out = WriteLog {
            writes: Vec::new(),
            limit: 64,
        };
        append_record(&mut out, record).unwrap();
        // One write per record is the normal case, not a guarantee: a writer
        // that takes 64 bytes at a time is offered the rest again, in order,
        // until the record is complete.
        assert_eq!(out.writes.len(), line.len().div_ceil(64));
        assert_eq!(out.writes.concat(), line.into_bytes());
    }

    /// `/dev/full` opens for append and refuses every write with `ENOSPC` —
    /// a sink whose disk has filled up.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_file_sink_write_failure_fails_the_row_without_retrying() {
        let full = PathBuf::from("/dev/full");
        let err = Egress::write_to_file_sink(&full, nested_record()).unwrap_err();
        assert_eq!(err.to_string(), "writing to sink /dev/full");
        let source = err
            .downcast_ref::<std::io::Error>()
            .expect("the write error is kept as the source");
        assert_eq!(source.kind(), std::io::ErrorKind::StorageFull, "{err:#}");

        let egress = Egress::open_in_memory(config(&["!r:x"], &["nothing"], 0, full)).unwrap();
        let payload = redact(&nested_public_completion_meta(), &["nothing".to_owned()]);
        egress.enqueue("!r:x", "$1", 1_000, &payload).await.unwrap();

        let due = egress.publish_due(1_000).await.unwrap();
        assert!(due.is_empty(), "a failed write must not count as published");
        let failed = [("$1".to_owned(), false, true, 0)];
        assert_eq!(row_outcomes(&egress).await, failed);

        // A local write error is terminal: a much later poll leaves the row
        // exactly as it was, with no retry counted.
        let due = egress.publish_due(1_000_000).await.unwrap();
        assert!(due.is_empty());
        assert_eq!(row_outcomes(&egress).await, failed);
    }

    #[tokio::test]
    async fn with_both_sinks_configured_only_the_http_sink_is_written() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let sink = dir.join("sink.jsonl");
        let (url, received) = spawn_mock_sink(vec![200]).await;
        let mut both = http_config(&["!r:x"], &["rjwalters"], 0, url);
        both.sink_path = Some(sink.clone());
        let egress = Egress::open_in_memory(both).unwrap();
        let completion = env("completion", Some(nested_public_completion_meta()));
        assert!(egress.consider("!r:x", "$1", &completion).await.unwrap());

        let due = egress.publish_due(unix_now() + 10).await.unwrap();
        assert_eq!(
            due,
            [PublishedRecord {
                room_id: "!r:x".to_owned(),
                event_id: "$1".to_owned(),
            }]
        );
        // `sink_url` wins: one POST carries the record, and the file sink is
        // not so much as created.
        let queued: Value =
            serde_json::from_str(&queued_payload_json(&egress, "!r:x", "$1").await).unwrap();
        assert_eq!(
            *received.lock().await,
            [json!({ "room_id": "!r:x", "event_id": "$1", "payload": queued })]
        );
        assert!(!sink.exists(), "the file sink was written as well");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn mixed_sink_responses_in_one_poll_keep_published_ids_in_order() {
        // One response per row, in queue order; the last status repeats.
        let (url, received) = spawn_mock_sink(vec![200, 500, 400, 200]).await;
        let egress =
            Egress::open_in_memory(http_config(&["!r:x"], &["rjwalters"], 0, url)).unwrap();
        let completion = env("completion", Some(nested_public_completion_meta()));
        for n in 0..5 {
            assert!(egress
                .consider("!r:x", &format!("${n}"), &completion)
                .await
                .unwrap());
        }
        let event_ids = |due: &[PublishedRecord]| -> Vec<String> {
            due.iter().map(|r| r.event_id.clone()).collect()
        };

        let now = unix_now() + 10;
        let due = egress.publish_due(now).await.unwrap();
        assert_eq!(event_ids(&due), ["$0", "$3", "$4"]);
        assert_eq!(
            row_outcomes(&egress).await,
            [
                ("$0".to_owned(), true, false, 0),
                ("$1".to_owned(), false, false, 1), // 500: rescheduled
                ("$2".to_owned(), false, true, 0),  // 400: terminal
                ("$3".to_owned(), true, false, 0),
                ("$4".to_owned(), true, false, 0),
            ]
        );
        // Every row was attempted once, each with its own three-field body.
        let mut expected = Vec::new();
        for n in 0..5 {
            let event_id = format!("${n}");
            let queued: Value =
                serde_json::from_str(&queued_payload_json(&egress, "!r:x", &event_id).await)
                    .unwrap();
            assert!(!queued.to_string().contains("rjwalters"), "{queued}");
            expected.push(json!({ "room_id": "!r:x", "event_id": event_id, "payload": queued }));
        }
        assert_eq!(*received.lock().await, expected);

        // A later poll (past any backoff) retries only the 500, which now lands.
        let due = egress.publish_due(now + 1_000_000).await.unwrap();
        assert_eq!(event_ids(&due), ["$1"]);
        let outcomes = row_outcomes(&egress).await;
        assert_eq!(outcomes[1], ("$1".to_owned(), true, false, 1));
        assert_eq!(outcomes[2], ("$2".to_owned(), false, true, 0));
        let bodies = received.lock().await;
        assert_eq!(bodies.len(), 6, "the 400 row must not be attempted again");
        assert_eq!(bodies[5], expected[1]);
    }

    #[tokio::test]
    async fn retraction_during_a_send_skips_a_later_row_in_the_same_poll() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let egress = Egress::open_in_memory(http_config(&["!r:x"], &["nothing"], 0, url)).unwrap();
        for event_id in ["$0", "$1", "$2"] {
            egress
                .enqueue("!r:x", event_id, 1_000, &json!({}))
                .await
                .unwrap();
        }

        // Retract $1 after receiving $0 but before replying to it, so the
        // publisher is still awaiting the first POST when the row changes.
        let mut received = Vec::new();
        let sink = serve_mock_sink(listener, vec![200], async |body| {
            if body["event_id"] == "$0" {
                egress.retract("!r:x", "$1").await.unwrap();
            }
            received.push(body["event_id"].as_str().unwrap().to_owned());
        });
        let due = tokio::select! {
            result = egress.publish_due(1_000) => result.unwrap(),
            () = sink => panic!("mock sink stopped before the poll finished"),
        };
        assert_eq!(received, ["$0", "$2"]);
        assert_eq!(
            due.iter().map(|r| r.event_id.as_str()).collect::<Vec<_>>(),
            ["$0", "$2"]
        );
        let state: (bool, bool) = egress
            .conn
            .lock()
            .await
            .query_row(
                "SELECT retracted, published FROM pending_publish WHERE event_id = '$1'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, (true, false));
    }

    #[tokio::test]
    async fn an_undecodable_row_fails_the_poll_after_earlier_rows_are_recorded() {
        let dir = crate::test_support::tempdir("safehoused-egress-test");
        let sink = dir.join("sink.jsonl");
        let egress =
            Egress::open_in_memory(config(&["!r:x"], &["nothing"], 0, sink.clone())).unwrap();
        let payload = redact(
            &crate::test_support::completion_meta(),
            &egress.deny_patterns,
        );
        egress
            .enqueue("!r:x", "$good", 1_000, &payload)
            .await
            .unwrap();
        egress
            .conn
            .lock()
            .await
            .execute(
                "INSERT INTO pending_publish (room_id, event_id, publish_after, payload_json) \
                 VALUES ('!r:x', '$bad', 1000, 'not json')",
                [],
            )
            .unwrap();

        // The poll reports the failure instead of a record list, so `run` logs
        // the error and no per-record line — but the row ahead of the bad one
        // was already delivered and marked, and is never sent twice.
        for _ in 0..2 {
            let err = egress.publish_due(1_000).await.unwrap_err();
            assert!(
                format!("{err:#}").contains("decoding buffered egress payload"),
                "{err:#}"
            );
            let sink_body = std::fs::read_to_string(&sink).unwrap();
            assert_eq!(sink_body.lines().count(), 1, "{sink_body}");
            let line: Value = serde_json::from_str(sink_body.lines().next().unwrap()).unwrap();
            assert_eq!(line["event_id"], "$good");
            assert_eq!(
                row_outcomes(&egress).await,
                [
                    ("$good".to_owned(), true, false, 0),
                    ("$bad".to_owned(), false, false, 0),
                ]
            );
        }
        std::fs::remove_dir_all(dir).ok();
    }
}
