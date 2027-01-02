//! Local voice-note transcription (#200) — the opt-in step that turns an
//! `m.audio` event into text an agent can act on.
//!
//! Without this, an agent behind safehoused receives the voice note's *file
//! name* ("Voice message.ogg") as the envelope body, because envelope
//! synthesis (§5) reads the Matrix `body` field and for a media event that is
//! all the sender's client puts there. safehoused is the only component that
//! can do better: it holds the room keys, so it is the only one that can
//! download and decrypt the attachment.
//!
//! Every design choice here is fail-safe, mirroring `egress.rs`:
//!
//! - **Off by default.** With no `[transcribe]` block in config nothing in
//!   this module ever runs and the daemon behaves byte-for-byte as before
//!   (see [`Config`](crate::Config)).
//! - **Local subprocess only.** The configured `command` is executed as a
//!   local process with the decrypted audio on **stdin**; this module never
//!   opens a network connection of its own. That is load-bearing, not
//!   stylistic: the audio arrived end-to-end encrypted, and handing it to a
//!   hosted transcription API would undo that. A hosted backend is therefore
//!   something an operator must build deliberately (by pointing `command` at
//!   their own wrapper), never something the daemon does implicitly. The
//!   recommended transcriber is whisper.cpp on the host.
//! - **Bounded, four ways — with one caveat.** A size cap (`max_bytes`), a
//!   duration cap (`max_seconds`), a wall-clock cap (`timeout_seconds`), and
//!   a single-flight slot so a burst of voice notes can never fan out into N
//!   concurrent transcriber processes on a 2-vCPU host. `timeout_seconds` is
//!   applied to three *sequential* stages — download, slot wait, subprocess —
//!   so one note can take up to ~3x that. Only its own room waits for it
//!   (`deferred.rs`); the other rooms are delivered meanwhile. Live notes are
//!   transcribed one at a time, and the `read` backfill (#231) never makes one
//!   wait: a backfill run starts only while no live note is waiting and is
//!   cancelled (its transcriber killed) the moment one arrives
//!   ([`Transcriber::transcribe_backfill`]). The caveat:
//!   - *`max_bytes` is not a pre-download memory ceiling.* The pre-download
//!     check uses the sender-controlled `info.size` and only fires when that
//!     is present; a sender can omit or understate it. matrix-sdk 0.18's
//!     `Media::get_file` has no streaming or size-capped variant, so the whole
//!     attachment is buffered before the post-download `max_bytes` check can
//!     reject it. The real memory bound in that case is the homeserver's own
//!     media-upload size limit.
//! - **Never a silent drop.** Every failure path — download/decrypt error,
//!   missing binary, non-zero exit, timeout, empty output, over-cap audio —
//!   falls back to today's behaviour (the file name) **plus a visible note
//!   saying transcription did not happen and why ([`fallback_body`]). The
//!   message itself is always delivered.
//!
//! ## What the configured command receives
//!
//! argv exactly as configured (with the optional `{max_seconds}` /
//! `{max_millis}` placeholders substituted, see [`render_command`]), the raw
//! decrypted media bytes on stdin, and nothing else. Whatever it writes to
//! stdout is the transcript; stderr is used only to explain a non-zero exit.
//! Only the first 1 MiB of stdout is kept (the transcript is then cut to
//! [`MAX_TRANSCRIPT_CHARS`]); the rest is read and discarded, so a command
//! that writes more still runs to its own exit.
//! Exit status 65 ([`EXIT_UNDECODABLE`], sysexits' `EX_DATAERR`) means "this
//! audio cannot be decoded" and is stored as the note's final outcome (#231);
//! any other failure is taken to be about the host and is retried by a later
//! `read` (see [`FailureKind::is_final`]).
//! Container/codec handling is the command's business — a voice note is
//! typically Opus-in-Ogg, which `whisper-cli` cannot read directly, so in
//! practice `command` points at a small wrapper that pipes stdin through
//! `ffmpeg` into whisper.cpp.
//!
//! The command runs as the leader of its own process group, and it is
//! stopped as a group (see [`Running`]): when it is cut short — the
//! `timeout_seconds` cap, or a backfill run cancelled for a live note — the
//! whole group gets SIGTERM, then SIGKILL after a 2s grace. So a wrapper's
//! `ffmpeg`/`whisper-cli` children stop with it, as long as they stay in its
//! group (a wrapper must not `setsid`/`setpgid` them away). A wrapper that
//! keeps decrypted audio in temporary files should delete them on SIGTERM;
//! SIGKILL gives it no chance to.
//!
//! ## The duration cap, honestly
//!
//! Trimming an encoded Opus/Ogg stream is a container-aware operation this
//! daemon deliberately does not attempt. So the `max_seconds` cap is applied
//! one of two ways, and the resulting body always says which:
//!
//! - if `command` contains a `{max_seconds}` / `{max_millis}` placeholder, it
//!   is substituted and the transcriber does the trimming (whisper.cpp's
//!   `-d <ms>`), and the body says `first 10:00 transcribed`;
//! - otherwise over-long audio is **not** transcribed at all and the body
//!   says so. Silently transcribing an hour of audio because the config could
//!   not express a limit is exactly the unbounded work the cap exists to
//!   prevent.
//!
//! The cap is compared with the event's `info.duration` to the millisecond
//! ([`Transcriber::plan`]): a note 250 ms over it is over it. Only what is
//! shown is rounded to the second. Both placeholders stand for the configured
//! cap whatever the note, so they are substituted once, at boot, and every
//! run gets the same argv.

use std::{
    future::Future,
    process::{Output, Stdio},
    sync::Arc,
    time::Duration,
};

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _},
    process::{Child, Command},
    sync::{watch, Mutex, OwnedMutexGuard},
    time::timeout,
};

/// How long a transcriber's process group has, after SIGTERM, to exit (and a
/// wrapper to delete its temporary files) before the group is SIGKILLed.
/// The single-flight slot stays held until then, so at most this long is
/// added to a live note that preempted a backfill run.
const TERM_GRACE: Duration = Duration::from_secs(2);

/// Hard ceiling on the transcript length folded into an envelope body. A
/// mis-configured command (`cat` on a 20 MiB file, a transcriber echoing its
/// own debug log) must not be able to push an arbitrarily large body into
/// every connected agent's mailbox.
pub const MAX_TRANSCRIPT_CHARS: usize = 16_000;

/// How much of a transcriber's stdout is kept (#739); the rest is read and
/// discarded ([`StdoutLimit::Drain`]). [`MAX_TRANSCRIPT_CHARS`] is applied to
/// what was collected, so alone it bounds the mailbox but not the daemon's
/// memory. 16,000 characters are at most 64,000 bytes, so the transcript only
/// differs from an unbounded read when whitespace fills nearly all of the
/// first 1 MiB: leading, and the text starts too late to fit; or trailing,
/// and text after the padding is dropped without the truncation marker.
const MAX_STDOUT_BYTES: u64 = 1024 * 1024;

/// Default download cap: 25 MiB, comfortably above any plausible voice note
/// (minutes of Opus) and well below "someone dropped an album in the room".
pub const DEFAULT_MAX_BYTES: u64 = 25 * 1024 * 1024;

fn default_max_seconds() -> u64 {
    600
}

fn default_timeout_seconds() -> u64 {
    120
}

fn default_max_bytes() -> u64 {
    DEFAULT_MAX_BYTES
}

/// Default for [`TranscribeConfig::backfill_per_read`]: at most two old voice
/// notes queued for transcription per `read` (#231).
pub const DEFAULT_BACKFILL_PER_READ: usize = 2;

fn default_backfill_per_read() -> usize {
    DEFAULT_BACKFILL_PER_READ
}

/// The optional `[transcribe]` block on the daemon [`Config`](crate::Config).
/// Absent = the whole subsystem is disabled (zero behavior change). Same flat,
/// explicit, `deny_unknown_fields` style as [`EgressConfig`](crate::egress::EgressConfig).
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TranscribeConfig {
    /// argv of the local transcriber. `command[0]` must be an **absolute
    /// path** — a PATH-resolved name is refused at boot so what runs against
    /// decrypted audio can never depend on the daemon's ambient environment.
    /// Receives the media bytes on stdin and writes the transcript to stdout.
    pub command: Vec<String>,
    /// Duration cap. Audio longer than this is either trimmed by the command
    /// (when `command` carries a `{max_seconds}`/`{max_millis}` placeholder)
    /// or not transcribed at all — see the module docs. Never silently
    /// partial. Exact: `info.duration` is compared in milliseconds.
    #[serde(default = "default_max_seconds")]
    pub max_seconds: u64,
    /// Wall-clock cap on the transcriber subprocess, and on the media
    /// download, and on how long a queued voice note waits for the
    /// single-flight slot. A transcriber that exceeds it is killed.
    ///
    /// These are three *sequential* bounds, so the worst-case delay to one
    /// voice note, and to what follows it in its room, is up to ~3x this
    /// value. A live note never waits for the slot behind the `read`
    /// backfill, which yields to it.
    #[serde(default = "default_timeout_seconds")]
    pub timeout_seconds: u64,
    /// Size cap, checked against the event's advertised `info.size` *before*
    /// downloading (only when the sender included it) and against the real
    /// byte count after. `info.size` is sender-controlled and can be omitted
    /// or understated, in which case the whole attachment is buffered in
    /// memory first (matrix-sdk 0.18 has no streaming/size-capped download);
    /// the real memory bound is then the homeserver's upload limit, so this is
    /// not a hard pre-download memory ceiling.
    #[serde(default = "default_max_bytes")]
    pub max_bytes: u64,
    /// Also post the transcript back into the room as a threaded notice under
    /// the voice note, so the humans see what the agents saw. Off by default.
    #[serde(default)]
    pub post_transcript: bool,
    /// How many never-transcribed `m.audio` events one `read` may queue for
    /// transcription (#231): voice notes from before transcription was on,
    /// or from before the daemon joined. The queue is worked one note at a
    /// time in the background, at a lower priority than live notes (a live
    /// note cancels a backfill run in progress); the `read` itself never
    /// waits and returns the file name until the transcript is stored. Only
    /// a transcript or a final failure (over a cap, undecodable) is stored; a
    /// note whose run failed for a passing reason is queued again by a later
    /// `read`. `0` turns the backfill off (a `read` still
    /// returns any transcript already stored). Defaults to 2.
    #[serde(default = "default_backfill_per_read")]
    pub backfill_per_read: usize,
}

/// Boot-time fail-safe guards, mirroring
/// [`validate_egress_config`](crate::egress::validate_egress_config): a
/// `[transcribe]` block that cannot possibly work must fail the boot rather
/// than leave the daemon running a silently-broken feature that only shows up
/// as a "transcription failed" note on every voice note.
pub fn validate_transcribe_config(cfg: &TranscribeConfig) -> std::result::Result<(), String> {
    let Some(program) = cfg.command.first() else {
        return Err(
            "transcribe.command is empty — configure the transcriber argv \
                    (e.g. [\"/usr/local/bin/whisper-wrapper\"])"
                .to_owned(),
        );
    };
    if !program.starts_with('/') {
        return Err(format!(
            "transcribe.command[0] ({program:?}) is not an absolute path — refusing to resolve \
             the transcriber through PATH, since it is handed decrypted end-to-end-encrypted audio"
        ));
    }
    if cfg.timeout_seconds == 0 {
        return Err(
            "transcribe.timeout_seconds is 0 — a transcription with no time bound \
                    could hang a voice note's delivery indefinitely"
                .to_owned(),
        );
    }
    if cfg.max_seconds == 0 {
        return Err(
            "transcribe.max_seconds is 0 — no audio would ever be eligible; omit the \
             [transcribe] block instead to disable transcription"
                .to_owned(),
        );
    }
    if cfg.max_bytes == 0 {
        return Err(
            "transcribe.max_bytes is 0 — no audio would ever be eligible; omit the \
             [transcribe] block instead to disable transcription"
                .to_owned(),
        );
    }
    Ok(())
}

/// What this daemon needs to know about an `m.audio` event, read straight from
/// the raw decrypted event `content` rather than via ruma's typed
/// `AudioMessageEventContent`: the MSC3245 voice marker lives behind an
/// unstable cargo feature there, and the rest (file name, duration, size) is
/// plain JSON. Keeps the parsing pure and unit-testable, the same way
/// `envelope.rs` works over `Value`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AudioNote {
    /// The Matrix `body` — for a media event, the file name. This is exactly
    /// what an agent sees today, and what the fallback body preserves.
    pub filename: String,
    /// `info.duration`, in milliseconds. Absent on clients that omit it.
    pub duration_ms: Option<u64>,
    /// `info.size`, in bytes, as advertised by the sender.
    pub size_bytes: Option<u64>,
    /// Whether the event carries MSC3245's `org.matrix.msc3245.voice` marker
    /// — i.e. it is a voice note rather than an attached audio file. Only
    /// affects wording.
    pub is_voice: bool,
}

impl AudioNote {
    /// `"voice note"` / `"audio"` — the noun used in the synthesized body.
    fn label(&self) -> &'static str {
        if self.is_voice {
            "voice note"
        } else {
            "audio"
        }
    }

    fn duration_secs(&self) -> Option<u64> {
        // Round to the nearest second for display; a 41_500 ms note reads
        // "0:42", not "0:41". For display only: the duration cap is applied
        // to the milliseconds ([`Transcriber::plan`]).
        self.duration_ms.map(round_to_seconds)
    }
}

/// Milliseconds to the nearest second. `info.duration` is the sender's to
/// choose, so this must hold for every `u64`: no `ms + 500`.
fn round_to_seconds(ms: u64) -> u64 {
    ms / 1000 + u64::from(ms % 1000 >= 500)
}

/// `Some` iff `content` is an `m.audio` message. Never looks at anything else:
/// an `m.text`/`m.image`/envelope-carrying event returns `None` and the
/// caller's behavior is unchanged.
pub fn audio_note_from_content(content: &Value) -> Option<AudioNote> {
    if content.get("msgtype").and_then(Value::as_str) != Some("m.audio") {
        return None;
    }
    let info = content.get("info");
    Some(AudioNote {
        filename: content
            .get("body")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        duration_ms: info.and_then(|i| i.get("duration")).and_then(Value::as_u64),
        size_bytes: info.and_then(|i| i.get("size")).and_then(Value::as_u64),
        is_voice: content.get("org.matrix.msc3245.voice").is_some(),
    })
}

/// What to do with an `m.audio` event, decided **before** anything is
/// downloaded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Plan {
    /// Download and transcribe. `truncate_to_seconds` is `Some` when the
    /// note is over the duration cap and the configured command, handed the
    /// cap through a placeholder, trims it — the body then says the
    /// transcript is partial.
    Run { truncate_to_seconds: Option<u64> },
    /// Do not download at all; deliver the fallback body carrying this
    /// reason. Always a final outcome (an over-cap note stays over-cap).
    Skip(FailureKind, String),
}

/// An over-cap note's duration as the skip reason shows it: to the second
/// like everywhere else, unless that reads the same as the cap it is over (a
/// note 1–499 ms past it). "10:00 is longer than the 10:00 cap" explains
/// nothing, so then the milliseconds are shown: `10:00.250`.
fn format_over_cap(duration_ms: u64, max_seconds: u64) -> String {
    let rounded = round_to_seconds(duration_ms);
    if rounded == max_seconds {
        format!(
            "{}.{:03}",
            format_duration(duration_ms / 1000),
            duration_ms % 1000
        )
    } else {
        format_duration(rounded)
    }
}

/// `0:42`, `10:00`, `1:02:03`.
pub fn format_duration(total_seconds: u64) -> String {
    let (h, m, s) = (
        total_seconds / 3600,
        (total_seconds % 3600) / 60,
        total_seconds % 60,
    );
    if h > 0 {
        format!("{h}:{m:02}:{s:02}")
    } else {
        format!("{m}:{s:02}")
    }
}

/// The success body: `🎙 (voice note, 0:42) <transcript>`, per the issue's
/// sketch. A truncated transcript says so; an unknown duration just omits it.
pub fn transcript_body(
    note: &AudioNote,
    transcript: &str,
    truncated_to_seconds: Option<u64>,
) -> String {
    let mut parts = vec![note.label().to_owned()];
    if let Some(secs) = note.duration_secs() {
        parts.push(format_duration(secs));
    }
    if let Some(limit) = truncated_to_seconds {
        parts.push(format!("first {} transcribed", format_duration(limit)));
    }
    format!("🎙 ({}) {}", parts.join(", "), transcript.trim())
}

/// The fallback body: today's behavior (the file name) **plus** a visible note
/// that transcription did not happen, and why. Never a silent drop.
pub fn fallback_body(note: &AudioNote, reason: &str) -> String {
    let mut head = note.label().to_owned();
    if let Some(secs) = note.duration_secs() {
        head.push_str(&format!(", {}", format_duration(secs)));
    }
    format!("🎙 ({head} — {reason}) {}", note.filename)
}

/// Why a voice note was not transcribed. Every failure path in
/// [`Transcriber`] names one, and [`FailureKind::is_final`] is the single
/// place that decides whether that outcome is a fact about the note (stored,
/// #231) or about the moment (delivered with its note, never stored, so a
/// later `read` can backfill it).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureKind {
    /// Over `max_bytes`, by the advertised `info.size` or the downloaded size.
    OverSizeCap,
    /// Over `max_seconds`, and the command has no placeholder to trim with.
    OverDurationCap,
    /// The decrypted audio was zero bytes.
    EmptyAudio,
    /// The transcriber exited 0 and wrote nothing.
    NoText,
    /// The transcriber exited with [`EXIT_UNDECODABLE`]: it cannot read this
    /// audio (unsupported codec, corrupt stream).
    Undecodable,
    /// The media download or decryption failed (homeserver, network, token).
    Fetch,
    /// The media download ran past `timeout_seconds`.
    FetchTimeout,
    /// The single-flight slot was still held after `timeout_seconds`.
    SlotTimeout,
    /// A backfill run was cancelled (its transcriber killed) because a live
    /// voice note arrived.
    Preempted,
    /// The transcriber could not be started, or its pipes failed.
    Spawn,
    /// The transcriber ran past `timeout_seconds` and was killed.
    Killed,
    /// The transcriber exited non-zero (other than [`EXIT_UNDECODABLE`]) or
    /// died on a signal: an OOM kill, a binary mid-upgrade, a missing model.
    Crashed,
    /// Too much mail was waiting behind a live note, or its task failed.
    Abandoned,
}

impl FailureKind {
    /// Whether retrying the same note can never change the outcome. Only these
    /// are stored; everything else might succeed on a later `read`.
    pub fn is_final(self) -> bool {
        match self {
            FailureKind::OverSizeCap
            | FailureKind::OverDurationCap
            | FailureKind::EmptyAudio
            | FailureKind::NoText
            | FailureKind::Undecodable => true,
            FailureKind::Fetch
            | FailureKind::FetchTimeout
            | FailureKind::SlotTimeout
            | FailureKind::Preempted
            | FailureKind::Spawn
            | FailureKind::Killed
            | FailureKind::Crashed
            | FailureKind::Abandoned => false,
        }
    }
}

/// Exit status by which a transcriber says "this audio cannot be decoded"
/// (sysexits' `EX_DATAERR`). Treated as a final outcome; any other non-zero
/// exit is assumed to be about the host, not the note, and is retried by a
/// later `read`.
pub const EXIT_UNDECODABLE: i32 = 65;

/// The outcome of one voice note. Either way a body is produced and the
/// message is delivered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Transcription {
    /// Transcription succeeded; `body` replaces the Matrix `body` for
    /// envelope synthesis and `transcript` is the bare text (used for the
    /// optional `post_transcript` notice).
    Transcribed { body: String, transcript: String },
    /// Transcription was skipped or failed; `body` is the file name plus a
    /// visible note. `reason` is also logged; `kind` says whether to store it.
    Fallback {
        body: String,
        reason: String,
        kind: FailureKind,
    },
}

impl Transcription {
    /// The body to synthesize the envelope from, whichever outcome this is.
    pub fn body(&self) -> &str {
        match self {
            Transcription::Transcribed { body, .. } | Transcription::Fallback { body, .. } => body,
        }
    }

    /// Whether this outcome is definitive and may be stored (#231): a
    /// transcript, or a failure that [`FailureKind::is_final`].
    pub fn is_final(&self) -> bool {
        match self {
            Transcription::Transcribed { .. } => true,
            Transcription::Fallback { kind, .. } => kind.is_final(),
        }
    }

    /// A live note delivered without its transcriber having finished (#389).
    /// Not stored, so a later `read` backfills it.
    pub fn abandoned(note: &AudioNote, reason: String) -> Self {
        Self::fallback(note, FailureKind::Abandoned, reason)
    }

    fn fallback(note: &AudioNote, kind: FailureKind, reason: String) -> Self {
        Transcription::Fallback {
            body: fallback_body(note, &reason),
            reason,
            kind,
        }
    }
}

/// Apply a fresh or stored transcription outcome to the local copy of an
/// audio event. Without an explicit `filename`, the sender's `body` names the
/// attachment. Keep that name for both `check` and `read` (#643), and drop
/// the old HTML caption so it cannot contradict the new envelope body.
pub fn apply_body(content: &mut Value, body: &str) {
    let Some(map) = content.as_object_mut() else {
        return;
    };
    let original = map.insert("body".to_owned(), Value::String(body.to_owned()));
    map.entry("filename")
        .or_insert(original.unwrap_or_default());
    map.remove("formatted_body");
    map.remove("format");
}

impl TranscribeConfig {
    /// One-line boot summary for the startup log. It shows `command` as the
    /// operator wrote it, so take it before [`Transcriber::open`], which
    /// keeps only the expanded command.
    pub fn describe(&self) -> String {
        format!(
            "{} (max {}, timeout {}s, max {} bytes, backfill {} per read{})",
            self.command.join(" "),
            format_duration(self.max_seconds),
            self.timeout_seconds,
            self.max_bytes,
            self.backfill_per_read,
            if self.post_transcript {
                ", posting transcripts to the room"
            } else {
                ""
            }
        )
    }
}

/// Substitute the duration-cap placeholders into argv. Both stand for the
/// configured cap whatever the note (there is no per-note limit), so a
/// command written with `-t {max_seconds}` is run the same way on short and
/// on over-long audio, and [`Transcriber::open`] does this once.
pub fn render_command(cfg: &TranscribeConfig) -> Vec<String> {
    let seconds = cfg.max_seconds.to_string();
    // Saturating: a cap too large to count in milliseconds is longer than
    // any `info.duration`, itself a `u64` of milliseconds, in any case.
    let millis = cfg.max_seconds.saturating_mul(1000).to_string();
    cfg.command
        .iter()
        .map(|arg| {
            arg.replace("{max_seconds}", &seconds)
                .replace("{max_millis}", &millis)
        })
        .collect()
}

/// The transcript left over when the cut falls inside the text.
const TRUNCATED: &str = "… (transcript truncated)";

/// Trim and bound a transcriber's stdout (#778). The result is what trimming
/// the whole [`String::from_utf8_lossy`] decode would give, but a long buffer
/// is never decoded into a second one first: one bad byte at the end of the
/// kept MiB used to cost a 3 MiB copy before the cut. At most
/// [`MAX_TRANSCRIPT_CHARS`] bytes are at most that many characters, so they
/// are simply decoded; longer buffers are walked as they are decoded.
fn clamp_transcript(raw: &[u8]) -> String {
    if raw.len() <= MAX_TRANSCRIPT_CHARS {
        return String::from_utf8_lossy(raw).trim().to_owned();
    }
    let mut chars = decoded(raw).peekable();
    while matches!(chars.peek(), Some(c) if c.is_whitespace()) {
        chars.next();
    }
    // Nothing left but whitespace: no text, and nothing kept.
    let Some(first) = chars.next() else {
        return String::new();
    };
    let mut kept = String::with_capacity(MAX_TRANSCRIPT_CHARS + TRUNCATED.len());
    kept.push(first);
    // Where the text ends: trailing whitespace is dropped unless the cut
    // follows it, as `str::trim` followed by a character cut would.
    let mut text_len = kept.len();
    for c in chars.by_ref().take(MAX_TRANSCRIPT_CHARS - 1) {
        kept.push(c);
        if !c.is_whitespace() {
            text_len = kept.len();
        }
    }
    if chars.any(|c| !c.is_whitespace()) {
        kept.push_str(TRUNCATED);
    } else {
        kept.truncate(text_len);
    }
    kept
}

/// The characters of a lossy UTF-8 decode of `raw`, without the string: each
/// valid span's, then one U+FFFD per nonempty invalid span.
fn decoded(raw: &[u8]) -> impl Iterator<Item = char> + '_ {
    raw.utf8_chunks().flat_map(|chunk| {
        let damaged = (!chunk.invalid().is_empty()).then_some(char::REPLACEMENT_CHARACTER);
        chunk.valid().chars().chain(damaged)
    })
}

/// The transcription runtime: config plus the single-flight slot. Constructed
/// only when `[transcribe]` is present in config, and cloned into the
/// event-dispatch path as an `Option<Arc<_>>` so the disabled case stays a
/// pure no-op.
pub struct Transcriber {
    /// As configured, except that `config.command` is what runs: its
    /// duration-cap placeholders are already expanded ([`render_command`]).
    config: TranscribeConfig,
    /// Whether the command was handed the cap, and so trims over-long audio
    /// itself. Such a note is transcribed in part; without this it is not
    /// transcribed at all ([`Self::plan`]).
    command_trims: bool,
    /// Single-flight slot. One transcriber process at a time, daemon-wide —
    /// the acceptance criterion, and the reason a burst of voice notes cannot
    /// swamp a small host. Waiting for it is bounded by `timeout_seconds`.
    /// Shared (`Arc`) so a stopped transcriber's group can keep holding it
    /// until every process in the group is gone ([`Running`]).
    slot: Arc<Mutex<()>>,
    /// How many live transcriptions ([`Self::transcribe`]) are in flight
    /// (#231). A backfill run ([`Self::transcribe_backfill`]) starts only at
    /// zero and is cancelled the moment it rises, so a live note, which holds
    /// up its room while it waits, never waits behind a backfill.
    live: watch::Sender<usize>,
}

/// Counts one live transcription, or notes waiting for one, while held.
pub struct LiveGuard(watch::Sender<usize>);

impl LiveGuard {
    fn enter(live: &watch::Sender<usize>) -> Self {
        live.send_modify(|n| *n += 1);
        Self(live.clone())
    }
}

impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

impl Transcriber {
    /// Validate config and build the runtime. Fails the boot on a config that
    /// cannot work (`Egress::open`'s precedent).
    ///
    /// Touches neither the disk nor the homeserver, and must stay that way:
    /// `run()` calls it before the state lock and `boot()`, so that a bad
    /// `[transcribe]` block is refused before the daemon logs in (#687).
    pub fn open(mut config: TranscribeConfig) -> Result<Arc<Self>> {
        validate_transcribe_config(&config)
            .map_err(|e| anyhow::anyhow!("invalid transcribe config: {e}"))?;
        let command = render_command(&config);
        // A placeholder expands to digits, never to itself, so the result
        // differs from the template exactly when the template has one.
        let command_trims = command != config.command;
        config.command = command;
        Ok(Arc::new(Self {
            config,
            command_trims,
            slot: Arc::new(Mutex::new(())),
            live: watch::Sender::new(0),
        }))
    }

    /// Whether to echo the transcript back into the room (config
    /// `post_transcript`).
    pub fn post_transcript(&self) -> bool {
        self.config.post_transcript
    }

    /// The `read` backfill bound (config `backfill_per_read`, #231).
    pub fn backfill_per_read(&self) -> usize {
        self.config.backfill_per_read
    }

    /// Apply the pre-download caps. Unknown duration/size are *not* treated
    /// as over-cap: the sender simply omitted the field, and the
    /// post-download byte check still bounds the real work.
    ///
    /// The duration cap is exact (#707): the event's milliseconds against
    /// `max_seconds`. Rounded to the second first, a note up to 499 ms over
    /// the cap would pass for one within it, and be transcribed whole, or
    /// trimmed by the command with no word of it in the body.
    pub fn plan(&self, note: &AudioNote) -> Plan {
        let cfg = &self.config;
        if let Some(size) = note.size_bytes {
            if size > cfg.max_bytes {
                return Plan::Skip(
                    FailureKind::OverSizeCap,
                    format!(
                        "not transcribed: {size} bytes exceeds the {} byte \
                         transcribe.max_bytes cap",
                        cfg.max_bytes
                    ),
                );
            }
        }
        if let Some(ms) = note.duration_ms {
            if Duration::from_millis(ms) > Duration::from_secs(cfg.max_seconds) {
                if self.command_trims {
                    return Plan::Run {
                        truncate_to_seconds: Some(cfg.max_seconds),
                    };
                }
                return Plan::Skip(
                    FailureKind::OverDurationCap,
                    format!(
                        "not transcribed: {} is longer than the {} transcribe.max_seconds cap, \
                         and transcribe.command has no {{max_seconds}}/{{max_millis}} \
                         placeholder to trim with",
                        format_over_cap(ms, cfg.max_seconds),
                        format_duration(cfg.max_seconds)
                    ),
                );
            }
        }
        Plan::Run {
            truncate_to_seconds: None,
        }
    }

    /// Keep backfill waiting until the live outcome is stored (#678) and
    /// across the gap between queued live notes (#389).
    pub fn hold_backfill(&self) -> LiveGuard {
        LiveGuard::enter(&self.live)
    }

    /// How many backfill runs ([`Self::transcribe_backfill`]) are waiting for
    /// the live notes to finish, or running: each watches the live count for
    /// as long as it lasts.
    #[cfg(test)]
    pub fn backfill_runs(&self) -> usize {
        self.live.receiver_count()
    }

    /// The whole pipeline for one live `m.audio` event: caps, download (via
    /// the caller's `fetch`, which is where matrix-sdk's media API lives —
    /// kept out of this module so the pipeline is testable without a
    /// homeserver), post-download size check, then the single-flight
    /// subprocess.
    ///
    /// Takes priority over the backfill: while this runs, any backfill run is
    /// cancelled and no new one starts, so the slot is free for it at once.
    ///
    /// Infallible by construction: every error becomes a
    /// [`Transcription::Fallback`] carrying a deliverable body.
    pub async fn transcribe<F, Fut>(&self, note: &AudioNote, fetch: F) -> Transcription
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = std::result::Result<Vec<u8>, String>>,
    {
        let _live = LiveGuard::enter(&self.live);
        self.pipeline(note, fetch).await
    }

    /// [`Self::transcribe`] for a `read` backfill (#231), at the lowest
    /// priority: waits until no live transcription is in flight, and gives up
    /// as soon as one starts (dropping the run, which kills the transcriber
    /// and frees the slot). A cancelled run returns a
    /// [`FailureKind::Preempted`] fallback, which is not stored.
    ///
    /// `wanted` is asked once that wait is over, as the first step of the
    /// run, and `false` ends it with `None` before anything is downloaded.
    /// The live note waited for may be this very note, and then its outcome,
    /// the one the mailbox got, is the one to keep (#678): an answer taken
    /// before the wait would be out of date by the time it is acted on.
    pub async fn transcribe_backfill<W, F, Fut>(
        &self,
        note: &AudioNote,
        wanted: W,
        fetch: F,
    ) -> Option<Transcription>
    where
        W: Future<Output = bool>,
        F: FnOnce() -> Fut,
        Fut: Future<Output = std::result::Result<Vec<u8>, String>>,
    {
        let mut live = self.live.subscribe();
        // The sender lives in `self`, so these never see a closed channel.
        let _ = live.wait_for(|n| *n == 0).await;
        tokio::select! {
            biased;
            _ = live.wait_for(|n| *n > 0) => Some(Transcription::fallback(
                note,
                FailureKind::Preempted,
                "transcription postponed: a live voice note took priority".to_owned(),
            )),
            outcome = async {
                if wanted.await {
                    Some(self.pipeline(note, fetch).await)
                } else {
                    None
                }
            } => outcome,
        }
    }

    async fn pipeline<F, Fut>(&self, note: &AudioNote, fetch: F) -> Transcription
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = std::result::Result<Vec<u8>, String>>,
    {
        let truncate_to_seconds = match self.plan(note) {
            Plan::Skip(kind, reason) => return Transcription::fallback(note, kind, reason),
            Plan::Run {
                truncate_to_seconds,
            } => truncate_to_seconds,
        };

        let bound = Duration::from_secs(self.config.timeout_seconds);
        let audio = match timeout(bound, fetch()).await {
            Err(_) => {
                return Transcription::fallback(
                    note,
                    FailureKind::FetchTimeout,
                    format!(
                        "transcription failed: downloading the audio took longer than {}s",
                        self.config.timeout_seconds
                    ),
                )
            }
            Ok(Err(err)) => {
                return Transcription::fallback(
                    note,
                    FailureKind::Fetch,
                    format!("transcription failed: could not fetch/decrypt the audio: {err}"),
                )
            }
            Ok(Ok(bytes)) => bytes,
        };

        if audio.is_empty() {
            return Transcription::fallback(
                note,
                FailureKind::EmptyAudio,
                "transcription failed: the decrypted audio was empty".to_owned(),
            );
        }
        if audio.len() as u64 > self.config.max_bytes {
            return Transcription::fallback(
                note,
                FailureKind::OverSizeCap,
                format!(
                    "not transcribed: downloaded {} bytes, over the {} byte \
                     transcribe.max_bytes cap",
                    audio.len(),
                    self.config.max_bytes
                ),
            );
        }

        match self.run_command(audio).await {
            Ok(transcript) if !transcript.is_empty() => Transcription::Transcribed {
                body: transcript_body(note, &transcript, truncate_to_seconds),
                transcript,
            },
            Ok(_) => Transcription::fallback(
                note,
                FailureKind::NoText,
                "transcription failed: the transcriber produced no text".to_owned(),
            ),
            Err((kind, err)) => {
                Transcription::fallback(note, kind, format!("transcription failed: {err}"))
            }
        }
    }

    /// Run the configured command with `audio` on stdin, one at a time,
    /// under the wall-clock bound. Returns the trimmed, length-clamped
    /// stdout, or the failure's kind and description.
    async fn run_command(
        &self,
        audio: Vec<u8>,
    ) -> std::result::Result<String, (FailureKind, String)> {
        let (program, args) = self
            .config
            .command
            .split_first()
            .ok_or_else(|| (FailureKind::Spawn, "transcribe.command is empty".to_owned()))?;
        let seconds = self.config.timeout_seconds;
        let stdout = StdoutLimit::Drain(MAX_STDOUT_BYTES);
        let output = run_subprocess(program, args, audio, seconds, &self.slot, stdout)
            .await
            .map_err(|err| match err {
                RunError::SlotTimeout => (
                    FailureKind::SlotTimeout,
                    format!(
                        "another transcription still held the single-flight slot after {seconds}s"
                    ),
                ),
                RunError::TimedOut => (
                    FailureKind::Killed,
                    format!(
                        "{program} exceeded the {seconds}s transcribe.timeout_seconds cap (killed)"
                    ),
                ),
                RunError::Failed(message) => (FailureKind::Spawn, message),
            })?;

        if !output.status.success() {
            let kind = if output.status.code() == Some(EXIT_UNDECODABLE) {
                FailureKind::Undecodable
            } else {
                FailureKind::Crashed
            };
            return Err((kind, exit_message(program, &output)));
        }
        Ok(clamp_transcript(&output.stdout))
    }
}

pub(crate) enum RunError {
    SlotTimeout,
    TimedOut,
    /// Spawn, pipe or wait failure, with the program name in the message.
    Failed(String),
}

/// How much of a command's stdout [`run_subprocess`] keeps, and what happens
/// to a command that writes more. Every caller picks one: there is no
/// unlimited read.
pub(crate) enum StdoutLimit {
    /// Close the pipe after this many bytes. A command still writing gets
    /// SIGPIPE, which stops it early.
    Close(u64),
    /// Keep this many bytes, then read and discard the rest. The command
    /// runs to its own exit (a wrapper deletes its temporary files) and its
    /// status and the timeout still decide the outcome.
    Drain(u64),
}

/// Run one local speech command. The slot wait and the process each get the
/// full timeout. Dropping this future stops the stdin write, frees `input`
/// and stops the process group.
pub(crate) async fn run_subprocess(
    program: &str,
    args: &[String],
    input: impl AsRef<[u8]>,
    timeout_seconds: u64,
    slot: &Arc<Mutex<()>>,
    stdout_limit: StdoutLimit,
) -> Result<Output, RunError> {
    let bound = Duration::from_secs(timeout_seconds);
    let slot = timeout(bound, Arc::clone(slot).lock_owned())
        .await
        .map_err(|_| RunError::SlotTimeout)?;
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // Running stops the whole group. kill_on_drop backs it up for the leader.
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| RunError::Failed(format!("could not run {program}: {e}")))?;
    let pgid = child
        .id()
        .and_then(|id| libc::pid_t::try_from(id).ok())
        .ok_or_else(|| RunError::Failed(format!("{program} has no pid")))?;
    let (stdin, stdout, stderr) = (child.stdin.take(), child.stdout.take(), child.stderr.take());
    let mut running = Running::new(child, pgid, slot);
    let (Some(mut stdin), Some(stdout), Some(stderr)) = (stdin, stdout, stderr) else {
        return Err(RunError::Failed(format!("{program} has no stdio pipes")));
    };

    // Feed stdin concurrently with the readers. A command can close stdin early:
    // its exit status and stdout still decide the outcome.
    let feed = async move {
        let _ = stdin.write_all(input.as_ref()).await;
        let _ = stdin.shutdown().await;
    };
    let read_stdout = async {
        match stdout_limit {
            StdoutLimit::Close(limit) => read_capped(stdout, limit).await,
            StdoutLimit::Drain(keep) => read_prefix(stdout, keep).await,
        }
    };
    let collect = async {
        let (status, stdout, stderr) = tokio::join!(
            running.child_mut().wait(),
            read_stdout,
            read_prefix(stderr, DIAGNOSTIC_BYTES)
        );
        Ok::<_, std::io::Error>(Output {
            status: status?,
            stdout: stdout?,
            stderr: stderr?,
        })
    };
    // The status and outputs end the run, not the write: a descendant that
    // still holds stdin open must not keep a finished command waiting.
    let run = async {
        tokio::pin!(collect);
        tokio::select! {
            output = &mut collect => output,
            () = feed => collect.await,
        }
    };
    let output = timeout(bound, run)
        .await
        .map_err(|_| RunError::TimedOut)?
        .map_err(|e| RunError::Failed(format!("{program} failed: {e}")))?;
    running.exited();
    Ok(output)
}

pub(crate) fn exit_message(program: &str, output: &Output) -> String {
    let stderr = String::from_utf8_lossy(&output.stderr);
    let detail = stderr.lines().next().unwrap_or("").trim();
    let status = output.status;
    if detail.is_empty() {
        format!("{program} exited with {status}")
    } else {
        format!("{program} exited with {status}: {detail}")
    }
}

/// Read a child's pipe to the end, but no more than `cap` bytes.
async fn read_capped(pipe: impl AsyncRead + Unpin, cap: u64) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    pipe.take(cap).read_to_end(&mut buf).await?;
    Ok(buf)
}

// A broken engine can write diagnostics faster than the timeout can stop it.
// Keep a prefix for the error reply and drain the rest so the child can exit.
pub(crate) const DIAGNOSTIC_BYTES: u64 = 1024;

/// Keep the first `keep` bytes of a child's pipe, then read and discard the
/// rest, so a child that writes more is not blocked and can still exit.
async fn read_prefix(mut pipe: impl AsyncRead + Unpin, keep: u64) -> std::io::Result<Vec<u8>> {
    let prefix = read_capped(&mut pipe, keep).await?;
    tokio::io::copy(&mut pipe, &mut tokio::io::sink()).await?;
    Ok(prefix)
}

/// Send `signal` to every process in group `pgid`. A group that is already
/// gone (`ESRCH`) is the outcome we want, so the result is ignored.
pub(crate) fn signal_group(pgid: libc::pid_t, signal: libc::c_int) {
    // SAFETY: `killpg` takes plain integers and has no memory-safety
    // preconditions.
    unsafe {
        libc::killpg(pgid, signal);
    }
}

/// A running transcriber, the leader of its own process group, and the
/// single-flight slot it holds (#231).
///
/// The configured command is usually a wrapper that runs `ffmpeg` and then
/// `whisper-cli`, so killing only the direct child would leave those running
/// (re-parented to init, still holding the cores beside the next
/// transcription) and leave the wrapper's decrypted-audio temp files behind.
/// So when this is dropped before the transcriber was seen to exit by itself
/// — a timeout, an early return, a preempted backfill run — it stops the
/// whole group: SIGTERM at once (a wrapper's chance to delete its temp
/// files), then, once the leader exits or [`TERM_GRACE`] passes, SIGKILL for
/// anything left, then reaps the leader. The slot is released only after
/// that, so single-flight still holds while the old group winds down.
///
/// The leader stays unreaped (a zombie at worst) until the SIGKILL unless it
/// exits on its own first, and then the SIGKILL follows immediately, so the
/// group id cannot have been reused by an unrelated process.
///
/// Shared with the text-to-speech synthesizer (#277, `tts.rs`), whose
/// `piper | ffmpeg` wrapper pipeline has the same orphaned-children hazard.
struct Running {
    child: Option<Child>,
    pgid: libc::pid_t,
    slot: Option<OwnedMutexGuard<()>>,
}

impl Running {
    /// A just-spawned leader (`child`, leading group `pgid`) holding `slot`.
    fn new(child: Child, pgid: libc::pid_t, slot: OwnedMutexGuard<()>) -> Self {
        Self {
            child: Some(child),
            pgid,
            slot: Some(slot),
        }
    }

    /// The still-running child, to wait on.
    fn child_mut(&mut self) -> &mut Child {
        self.child
            .as_mut()
            .expect("set in Running::new until exited()")
    }

    /// The transcriber exited by itself and was reaped: nothing to stop.
    fn exited(&mut self) {
        self.child = None;
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        let pgid = self.pgid;
        let slot = self.slot.take();
        signal_group(pgid, libc::SIGTERM);
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move {
                    let _ = timeout(TERM_GRACE, child.wait()).await;
                    signal_group(pgid, libc::SIGKILL);
                    let _ = child.wait().await;
                    drop(slot);
                });
            }
            // No runtime to wait on (shutdown): kill the group outright;
            // dropping `child` hands the leader to tokio's orphan reaping.
            Err(_) => signal_group(pgid, libc::SIGKILL),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use futures_util::FutureExt;
    use serde_json::json;

    use super::*;
    use crate::test_support::Scratch;

    fn cfg(command: &[&str]) -> TranscribeConfig {
        TranscribeConfig {
            command: command.iter().map(|s| (*s).to_owned()).collect(),
            max_seconds: 600,
            timeout_seconds: 10,
            max_bytes: DEFAULT_MAX_BYTES,
            post_transcript: false,
            backfill_per_read: DEFAULT_BACKFILL_PER_READ,
        }
    }

    fn voice_note(duration_ms: Option<u64>, size: Option<u64>) -> AudioNote {
        AudioNote {
            filename: "Voice message.ogg".to_owned(),
            duration_ms,
            size_bytes: size,
            is_voice: true,
        }
    }

    /// What a daemon booted with `config` plans for `note`.
    fn plan(config: &TranscribeConfig, note: &AudioNote) -> Plan {
        Transcriber::open(config.clone()).unwrap().plan(note)
    }

    // --- config validation (boot-time fail-safe) ------------------------

    #[test]
    fn empty_command_is_a_boot_error() {
        assert!(validate_transcribe_config(&cfg(&[])).is_err());
    }

    #[test]
    fn path_resolved_command_is_a_boot_error() {
        // The command is handed decrypted E2EE audio; it must not be
        // whatever PATH happens to resolve "whisper-cli" to.
        assert!(validate_transcribe_config(&cfg(&["whisper-cli", "-f", "-"])).is_err());
        assert!(
            validate_transcribe_config(&cfg(&["/usr/local/bin/whisper-cli", "-f", "-"])).is_ok()
        );
    }

    #[test]
    fn zero_bounds_are_boot_errors() {
        for mutate in [
            |c: &mut TranscribeConfig| c.timeout_seconds = 0,
            |c: &mut TranscribeConfig| c.max_seconds = 0,
            |c: &mut TranscribeConfig| c.max_bytes = 0,
        ] {
            let mut config = cfg(&["/bin/cat"]);
            mutate(&mut config);
            assert!(
                validate_transcribe_config(&config).is_err(),
                "an unbounded transcription must not boot"
            );
        }
    }

    // --- m.audio detection ----------------------------------------------

    #[test]
    fn non_audio_content_is_ignored() {
        // The regression that keeps every other message path untouched.
        assert!(audio_note_from_content(&json!({ "msgtype": "m.text", "body": "hi" })).is_none());
        assert!(audio_note_from_content(&json!({ "body": "no msgtype" })).is_none());
        assert!(
            audio_note_from_content(&json!({ "msgtype": "m.image", "body": "a.png" })).is_none()
        );
    }

    #[test]
    fn voice_note_content_is_parsed() {
        let note = audio_note_from_content(&json!({
            "msgtype": "m.audio",
            "body": "Voice message.ogg",
            "info": { "duration": 41_500, "size": 12_345, "mimetype": "audio/ogg" },
            "org.matrix.msc3245.voice": {},
        }))
        .expect("m.audio is recognized");
        assert_eq!(note.filename, "Voice message.ogg");
        assert_eq!(note.duration_ms, Some(41_500));
        assert_eq!(note.size_bytes, Some(12_345));
        assert!(note.is_voice);
    }

    #[test]
    fn plain_audio_attachment_is_parsed_without_the_voice_marker() {
        let note = audio_note_from_content(&json!({
            "msgtype": "m.audio",
            "body": "interview.m4a",
        }))
        .expect("m.audio without info is still recognized");
        assert!(!note.is_voice);
        assert_eq!(note.duration_ms, None);
        assert_eq!(note.size_bytes, None);
    }

    // --- caps (decided before any download) -----------------------------

    #[test]
    fn oversized_audio_is_skipped_before_download() {
        let plan = plan(
            &cfg(&["/bin/cat"]),
            &voice_note(Some(1_000), Some(99_999_999)),
        );
        match plan {
            Plan::Skip(kind, reason) => {
                assert_eq!(kind, FailureKind::OverSizeCap);
                assert!(reason.contains("max_bytes"), "{reason}");
            }
            other => panic!("expected a skip, got {other:?}"),
        }
    }

    #[test]
    fn overlong_audio_truncates_when_the_command_takes_a_placeholder() {
        let mut config = cfg(&["/bin/whisper", "-d", "{max_millis}"]);
        config.max_seconds = 60;
        assert_eq!(
            plan(&config, &voice_note(Some(600_000), None)),
            Plan::Run {
                truncate_to_seconds: Some(60)
            }
        );
        // ...and the placeholder is substituted with that cap.
        assert_eq!(
            render_command(&config),
            vec![
                "/bin/whisper".to_owned(),
                "-d".to_owned(),
                "60000".to_owned()
            ]
        );
    }

    #[test]
    fn overlong_audio_without_a_placeholder_is_skipped_not_silently_partial() {
        let mut config = cfg(&["/bin/whisper", "-f", "-"]);
        config.max_seconds = 60;
        match plan(&config, &voice_note(Some(600_000), None)) {
            Plan::Skip(kind, reason) => {
                assert_eq!(kind, FailureKind::OverDurationCap);
                assert!(reason.contains("10:00"), "{reason}");
                assert!(reason.contains("1:00"), "{reason}");
            }
            other => panic!("expected a skip, got {other:?}"),
        }
    }

    #[test]
    fn unknown_duration_and_size_still_run() {
        assert_eq!(
            plan(&cfg(&["/bin/cat"]), &voice_note(None, None)),
            Plan::Run {
                truncate_to_seconds: None
            }
        );
    }

    #[test]
    fn the_size_cap_is_checked_before_the_duration_cap() {
        // Over both: the size is what the reason names, as it always was.
        let note = voice_note(Some(600_001), Some(99_999_999));
        for command in [&["/bin/cat"][..], &["/bin/whisper", "{max_seconds}"][..]] {
            match plan(&cfg(command), &note) {
                Plan::Skip(kind, _) => assert_eq!(kind, FailureKind::OverSizeCap),
                other => panic!("expected a skip, got {other:?}"),
            }
        }
    }

    #[test]
    fn placeholders_are_expanded_once_at_boot_wherever_they_appear() {
        // Alone, embedded, repeated and side by side. Near misses are text.
        let mut config = cfg(&[
            "/bin/whisper",
            "-t",
            "{max_seconds}",
            "--duration={max_millis}ms",
            "{max_seconds}:{max_seconds}:{max_millis}{max_millis}",
            "{max_second}",
            "max_millis",
        ]);
        config.max_seconds = 90;
        // The startup log shows the command as the operator wrote it.
        assert_eq!(
            config.describe(),
            format!(
                "/bin/whisper -t {{max_seconds}} --duration={{max_millis}}ms \
                 {{max_seconds}}:{{max_seconds}}:{{max_millis}}{{max_millis}} \
                 {{max_second}} max_millis \
                 (max 1:30, timeout 10s, max {DEFAULT_MAX_BYTES} bytes, \
                 backfill {DEFAULT_BACKFILL_PER_READ} per read)"
            )
        );
        let t = Transcriber::open(config).unwrap();
        assert_eq!(
            t.config.command,
            [
                "/bin/whisper",
                "-t",
                "90",
                "--duration=90000ms",
                "90:90:9000090000",
                "{max_second}",
                "max_millis",
            ]
        );
        assert!(t.command_trims);

        // Nothing to expand: the command stays the template, and it cannot trim.
        let mut config = cfg(&["/bin/whisper", "-f", "-", "{max_second}", "max_millis"]);
        config.post_transcript = true;
        assert_eq!(
            config.describe(),
            format!(
                "/bin/whisper -f - {{max_second}} max_millis \
                 (max 10:00, timeout 10s, max {DEFAULT_MAX_BYTES} bytes, \
                 backfill {DEFAULT_BACKFILL_PER_READ} per read, \
                 posting transcripts to the room)"
            )
        );
        let t = Transcriber::open(config.clone()).unwrap();
        assert_eq!(t.config.command, config.command);
        assert!(!t.command_trims);
    }

    #[test]
    fn a_cap_too_large_for_milliseconds_still_boots() {
        let mut config = cfg(&["/bin/whisper", "{max_seconds}", "{max_millis}"]);
        config.max_seconds = u64::MAX;
        let t = Transcriber::open(config).unwrap();
        let max = u64::MAX.to_string();
        assert_eq!(
            t.config.command,
            ["/bin/whisper", max.as_str(), max.as_str()]
        );
        // No `info.duration` is over it.
        assert_eq!(
            t.plan(&voice_note(Some(u64::MAX), None)),
            Plan::Run {
                truncate_to_seconds: None
            }
        );
    }

    #[test]
    fn an_absurd_advertised_duration_is_over_the_cap() {
        // `info.duration` is the sender's to choose. Rounding `u64::MAX` ms
        // overflowed: a panic in a debug build, "0:00" and a full run in a
        // release one.
        let note = voice_note(Some(u64::MAX), None);
        match plan(&cfg(&["/bin/cat"]), &note) {
            Plan::Skip(kind, reason) => {
                assert_eq!(kind, FailureKind::OverDurationCap);
                assert!(reason.contains("5124095576030:25:52 is longer"), "{reason}");
            }
            other => panic!("expected a skip, got {other:?}"),
        }
        assert_eq!(
            plan(&cfg(&["/bin/whisper", "{max_millis}"]), &note),
            Plan::Run {
                truncate_to_seconds: Some(600)
            }
        );
    }

    // --- body formatting -------------------------------------------------

    #[test]
    fn durations_render_as_clock_time() {
        assert_eq!(format_duration(42), "0:42");
        assert_eq!(format_duration(600), "10:00");
        assert_eq!(format_duration(3_723), "1:02:03");
    }

    #[test]
    fn an_over_cap_duration_shows_milliseconds_only_when_it_would_read_as_the_cap() {
        assert_eq!(format_over_cap(600_001, 600), "10:00.001");
        assert_eq!(format_over_cap(600_250, 600), "10:00.250");
        assert_eq!(format_over_cap(600_499, 600), "10:00.499");
        // From here the rounded duration already differs from the cap.
        assert_eq!(format_over_cap(600_500, 600), "10:01");
        assert_eq!(format_over_cap(1_200_000, 600), "20:00");
        assert_eq!(format_over_cap(3_600_040, 3_600), "1:00:00.040");
    }

    #[test]
    fn transcript_body_matches_the_issues_sketch() {
        assert_eq!(
            transcript_body(&voice_note(Some(41_500), None), "  ship it  ", None),
            "🎙 (voice note, 0:42) ship it"
        );
    }

    #[test]
    fn truncated_transcript_body_says_so() {
        let body = transcript_body(&voice_note(Some(900_000), None), "part one", Some(600));
        assert!(body.contains("first 10:00 transcribed"), "{body}");
    }

    #[test]
    fn fallback_body_keeps_the_filename_and_names_the_failure() {
        let body = fallback_body(
            &voice_note(Some(41_500), None),
            "transcription failed: /bin/whisper exited with exit status: 1",
        );
        // Today's behavior (the filename) is preserved...
        assert!(body.contains("Voice message.ogg"), "{body}");
        // ...plus a visible marker that transcription did not happen.
        assert!(body.contains("transcription failed"), "{body}");
    }

    // --- the pipeline ----------------------------------------------------

    async fn fetch_ok(bytes: &'static [u8]) -> std::result::Result<Vec<u8>, String> {
        Ok(bytes.to_vec())
    }

    #[tokio::test]
    async fn successful_transcription_replaces_the_body() {
        // /bin/cat is a transcriber that "transcribes" stdin verbatim.
        let t = Transcriber::open(cfg(&["/bin/cat"])).unwrap();
        let out = t
            .transcribe(&voice_note(Some(41_500), None), || {
                fetch_ok(b"ship the thing")
            })
            .await;
        assert_eq!(
            out,
            Transcription::Transcribed {
                body: "🎙 (voice note, 0:42) ship the thing".to_owned(),
                transcript: "ship the thing".to_owned(),
            }
        );
    }

    /// A transcriber that answers with its last argument: the cap as the
    /// command was handed it when `limit` is a placeholder, and `limit`
    /// itself for a command that cannot trim.
    fn cap_echo(limit: &str) -> TranscribeConfig {
        let script = "cat >/dev/null; echo \"heard $1\"";
        cfg(&["/bin/sh", "-c", script, "sh", limit])
    }

    #[tokio::test]
    async fn the_duration_cap_is_exact_to_the_millisecond() {
        // At the default ten-minute cap, then 1, 499 and 500 ms over it.
        // Rounded to the second the first three all read 10:00, and the two
        // over the cap used to be planned as if they were within it (#707).
        // Each: the duration the body shows, and the one a skip reason shows.
        const NOTES: [(u64, &str, Option<&str>); 4] = [
            (600_000, "10:00", None),
            (600_001, "10:00", Some("10:00.001")),
            (600_499, "10:00", Some("10:00.499")),
            (600_500, "10:01", Some("10:01")),
        ];
        // The command's last argument, and what it is expanded to if at all.
        const COMMANDS: [(&str, Option<&str>); 3] = [
            ("{max_seconds}", Some("600")),
            ("{max_millis}", Some("600000")),
            ("untrimmed", None),
        ];
        for (limit, expanded) in COMMANDS {
            let t = Transcriber::open(cap_echo(limit)).unwrap();
            let transcript = format!("heard {}", expanded.unwrap_or(limit));
            // A live note and the `read` backfill decide alike.
            for (ms, shown, over) in NOTES {
                for backfill in [false, true] {
                    let case = format!("{ms} ms, {limit}, backfill: {backfill}");
                    let note = voice_note(Some(ms), None);
                    let mut fetches = 0;
                    let fetch = || {
                        fetches += 1;
                        fetch_ok(b"audio")
                    };
                    let out = if backfill {
                        t.transcribe_backfill(&note, async { true }, fetch)
                            .await
                            .expect("a requested backfill must produce an outcome")
                    } else {
                        t.transcribe(&note, fetch).await
                    };

                    let expected = match (over, expanded) {
                        // Within the cap: the whole note, and no warning.
                        (None, _) => Transcription::Transcribed {
                            body: format!("🎙 (voice note, {shown}) {transcript}"),
                            transcript: transcript.clone(),
                        },
                        // Over it, and the command trims: labelled partial.
                        (Some(_), Some(_)) => Transcription::Transcribed {
                            body: format!(
                                "🎙 (voice note, {shown}, first 10:00 transcribed) {transcript}"
                            ),
                            transcript: transcript.clone(),
                        },
                        // Over it, and nothing trims: not downloaded at all.
                        (Some(over), None) => {
                            let reason = format!(
                                "not transcribed: {over} is longer than the 10:00 \
                                 transcribe.max_seconds cap, and transcribe.command has no \
                                 {{max_seconds}}/{{max_millis}} placeholder to trim with"
                            );
                            Transcription::Fallback {
                                body: format!(
                                    "🎙 (voice note, {shown} — {reason}) Voice message.ogg"
                                ),
                                reason,
                                kind: FailureKind::OverDurationCap,
                            }
                        }
                    };
                    assert_eq!(out, expected, "{case}");
                    let skipped = over.is_some() && expanded.is_none();
                    assert_eq!(fetches, usize::from(!skipped), "{case}");
                    assert!(out.is_final(), "{case}");
                }
            }
        }
    }

    #[tokio::test]
    async fn a_download_failure_falls_back_to_the_filename() {
        let t = Transcriber::open(cfg(&["/bin/cat"])).unwrap();
        let out = t
            .transcribe(&voice_note(Some(41_500), None), || async {
                Err("M_NOT_FOUND".to_owned())
            })
            .await;
        assert!(out.body().contains("Voice message.ogg"), "{out:?}");
        assert!(out.body().contains("M_NOT_FOUND"), "{out:?}");
    }

    #[tokio::test]
    async fn a_missing_transcriber_binary_falls_back_to_the_filename() {
        let t = Transcriber::open(cfg(&["/nonexistent/whisper-cli"])).unwrap();
        let out = t
            .transcribe(&voice_note(Some(41_500), None), || fetch_ok(b"audio"))
            .await;
        match out {
            Transcription::Fallback { body, reason, kind } => {
                assert!(body.contains("Voice message.ogg"), "{body}");
                assert!(reason.contains("transcription failed"), "{reason}");
                // Operator-fixable, not a fact about the note: retried.
                assert_eq!(kind, FailureKind::Spawn);
            }
            other => panic!("expected a fallback, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_failing_transcriber_falls_back_with_its_stderr() {
        let t = Transcriber::open(cfg(&[
            "/bin/sh",
            "-c",
            "cat >/dev/null; echo 'model not found' >&2; exit 2",
        ]))
        .unwrap();
        let out = t
            .transcribe(&voice_note(Some(41_500), None), || fetch_ok(b"audio"))
            .await;
        assert!(out.body().contains("model not found"), "{out:?}");
        assert!(out.body().contains("Voice message.ogg"), "{out:?}");
        assert_eq!(kind_of(&out), Some(FailureKind::Crashed));
    }

    #[tokio::test]
    async fn noisy_transcriber_is_drained_and_its_fallback_diagnostic_is_bounded() {
        // Exit 9 only if the whole diagnostic was written, even past the pipe capacity.
        let t = Transcriber::open(cfg(&[
            "/bin/sh",
            "-c",
            "head -c 1048576 /dev/zero >&2 && exit 9",
        ]))
        .unwrap();
        let note = voice_note(Some(1_000), None);
        let out = t.transcribe(&note, || fetch_ok(b"audio")).await;
        let Transcription::Fallback { body, reason, kind } = out else {
            panic!("expected a fallback");
        };
        assert_eq!(kind, FailureKind::Crashed);
        let detail = reason
            .strip_prefix("transcription failed: /bin/sh exited with exit status: 9: ")
            .unwrap();
        assert_eq!(detail.len(), DIAGNOSTIC_BYTES as usize);
        assert_eq!(body, fallback_body(&note, &reason));
    }

    #[tokio::test]
    async fn exit_65_means_the_audio_is_undecodable() {
        let t = Transcriber::open(cfg(&[
            "/bin/sh",
            "-c",
            "cat >/dev/null; echo 'invalid data' >&2; exit 65",
        ]))
        .unwrap();
        let out = t
            .transcribe(&voice_note(Some(41_500), None), || fetch_ok(b"audio"))
            .await;
        assert_eq!(kind_of(&out), Some(FailureKind::Undecodable));
        assert!(out.is_final());
    }

    #[tokio::test]
    async fn an_empty_transcript_is_a_fallback_not_an_empty_body() {
        let t = Transcriber::open(cfg(&["/bin/sh", "-c", "cat >/dev/null"])).unwrap();
        let out = t
            .transcribe(&voice_note(Some(41_500), None), || fetch_ok(b"audio"))
            .await;
        assert!(out.body().contains("produced no text"), "{out:?}");
        assert_eq!(kind_of(&out), Some(FailureKind::NoText));
    }

    #[tokio::test]
    async fn a_transcript_over_the_kept_stdout_is_still_delivered_clamped() {
        // 3 MiB of text, three times what is kept. The body is the one an
        // unbounded read gave, and `tr` exits 0 only because it was not cut
        // off: a non-zero exit here would be a fallback instead.
        let script = "cat >/dev/null; head -c 3145728 /dev/zero | tr '\\000' x";
        let t = Transcriber::open(cfg(&["/bin/sh", "-c", script])).unwrap();
        let out = t
            .transcribe(&voice_note(Some(41_500), None), || fetch_ok(b"audio"))
            .await;
        let transcript = format!(
            "{}… (transcript truncated)",
            "x".repeat(MAX_TRANSCRIPT_CHARS)
        );
        assert_eq!(
            out,
            Transcription::Transcribed {
                body: format!("🎙 (voice note, 0:42) {transcript}"),
                transcript,
            }
        );
    }

    #[tokio::test]
    async fn text_after_the_kept_stdout_is_not_read_into_the_transcript() {
        // The cost of the bound (#739): padding fills everything that is
        // kept, so the text after it is never seen.
        let script = "cat >/dev/null; head -c 3145728 /dev/zero | tr '\\000' ' '; echo text";
        let t = Transcriber::open(cfg(&["/bin/sh", "-c", script])).unwrap();
        let out = t
            .transcribe(&voice_note(Some(41_500), None), || fetch_ok(b"audio"))
            .await;
        assert!(out.body().contains("produced no text"), "{out:?}");
        assert_eq!(kind_of(&out), Some(FailureKind::NoText));
    }

    #[tokio::test]
    async fn a_hung_transcriber_is_killed_at_the_timeout() {
        let mut config = cfg(&["/bin/sleep", "30"]);
        config.timeout_seconds = 1;
        let t = Transcriber::open(config).unwrap();
        let out = t
            .transcribe(&voice_note(Some(41_500), None), || fetch_ok(b"audio"))
            .await;
        assert!(out.body().contains("timeout_seconds"), "{out:?}");
        assert!(out.body().contains("Voice message.ogg"), "{out:?}");
        assert_eq!(kind_of(&out), Some(FailureKind::Killed));
    }

    #[tokio::test]
    async fn transcriptions_are_serialized_never_concurrent() {
        // The single-flight criterion: two voice notes arriving together must
        // not put two transcriber processes on the host at once. The fake
        // transcriber brackets its run in a shared log, so interleaving would
        // show up as "start,start,end,end". The log is the script's `$1`.
        let scratch = Scratch::new("safehoused-transcribe-single-flight");
        let log = scratch.join("log");
        let script = "cat >/dev/null; echo start >>\"$1\"; sleep 0.3; echo end >>\"$1\"; echo ok";
        let t = Transcriber::open(cfg(&["/bin/sh", "-c", script, "sh", log.to_str().unwrap()]))
            .unwrap();

        let note = voice_note(Some(1_000), None);
        let (a, b) = tokio::join!(
            t.transcribe(&note, || fetch_ok(b"one")),
            t.transcribe(&note, || fetch_ok(b"two"))
        );
        assert!(matches!(a, Transcription::Transcribed { .. }), "{a:?}");
        assert!(matches!(b, Transcription::Transcribed { .. }), "{b:?}");

        let observed = std::fs::read_to_string(&log).unwrap();
        assert_eq!(
            observed.split_whitespace().collect::<Vec<_>>(),
            vec!["start", "end", "start", "end"],
            "the two transcriptions overlapped"
        );
    }

    #[tokio::test]
    async fn an_oversized_download_is_rejected_after_the_fact_too() {
        // `info.size` is sender-advertised and may lie or be absent; the real
        // byte count is checked as well.
        let mut config = cfg(&["/bin/cat"]);
        config.max_bytes = 4;
        let t = Transcriber::open(config).unwrap();
        let out = t
            .transcribe(&voice_note(Some(1_000), None), || {
                fetch_ok(b"much larger than four bytes")
            })
            .await;
        assert!(out.body().contains("max_bytes"), "{out:?}");
        assert_eq!(kind_of(&out), Some(FailureKind::OverSizeCap));
    }

    // --- the runner feeds stdin itself (#481) ------------------------------

    /// Run `script` under `/bin/sh` with `input` on stdin and a free slot,
    /// keeping the first `keep` bytes of its stdout.
    async fn run_sh(
        script: &str,
        input: impl AsRef<[u8]>,
        timeout_seconds: u64,
        keep: u64,
    ) -> std::result::Result<Output, String> {
        let args = ["-c".to_owned(), script.to_owned()];
        let slot = Arc::new(Mutex::new(()));
        let stdout = StdoutLimit::Drain(keep);
        run_subprocess("/bin/sh", &args, input, timeout_seconds, &slot, stdout)
            .await
            .map_err(|err| match err {
                RunError::SlotTimeout => "slot timeout".to_owned(),
                RunError::TimedOut => "timed out".to_owned(),
                RunError::Failed(message) => message,
            })
    }

    #[tokio::test]
    async fn both_outputs_are_drained_while_stdin_is_still_being_written() {
        // The command fills each output far past a pipe's capacity before it
        // reads a byte, then echoes stdin. Writing all of stdin first, or
        // reading the outputs to the end first, would each stall until the
        // timeout.
        const CHUNK: usize = 2 * 1024 * 1024;
        let script = format!("head -c {CHUNK} /dev/zero; head -c {CHUNK} /dev/zero >&2; cat");
        let output = run_sh(&script, vec![b'a'; CHUNK], 10, u64::MAX)
            .await
            .unwrap();
        assert!(output.status.success(), "{}", output.status);
        assert_eq!(output.stdout.len(), 2 * CHUNK);
        let (zeros, echoed) = output.stdout.split_at(CHUNK);
        assert!(zeros.iter().all(|byte| *byte == 0));
        assert!(echoed.iter().all(|byte| *byte == b'a'));
        assert_eq!(output.stderr.len(), DIAGNOSTIC_BYTES as usize);
    }

    #[tokio::test]
    async fn stdout_past_the_kept_bytes_is_drained_so_the_command_finishes() {
        // Exit 9 only if head wrote all 8 MiB: a pipe closed at the limit
        // makes head fail before the final command.
        let script = "head -c 8388608 /dev/zero && exit 9";
        let output = run_sh(script, b"", 10, MAX_STDOUT_BYTES).await.unwrap();
        assert_eq!(output.status.code(), Some(9), "{}", output.status);
        assert_eq!(output.stdout.len() as u64, MAX_STDOUT_BYTES);
    }

    #[tokio::test]
    async fn a_finished_command_does_not_wait_for_a_descendant_holding_stdin_open() {
        // The leader exits successfully at once without reading stdin. Its
        // descendant outlives the timeout holding only the stdin pipe, which
        // it never reads, so a write this far over a pipe's capacity can
        // never finish.
        let script = "exec 3<&0; sleep 30 <&3 3<&- >/dev/null 2>&1 & echo $!";
        let input = vec![b'a'; 1024 * 1024];
        let output = run_sh(script, input.as_slice(), 2, u64::MAX).await.unwrap();
        let descendant: libc::pid_t = String::from_utf8_lossy(&output.stdout)
            .trim()
            .parse()
            .unwrap();
        assert!(descendant > 1, "not one process's id: {descendant}");
        // SAFETY: `kill` takes plain integers; signal 0 only checks that the
        // target exists, and the SIGKILL keeps the sleep from outliving the
        // test.
        let held_open = unsafe {
            let alive = libc::kill(descendant, 0) == 0;
            libc::kill(descendant, libc::SIGKILL);
            alive
        };
        assert!(output.status.success(), "{}", output.status);
        assert!(held_open, "the descendant was gone before the run returned");
    }

    // --- final vs. transient (#231) ---------------------------------------

    fn kind_of(out: &Transcription) -> Option<FailureKind> {
        match out {
            Transcription::Fallback { kind, .. } => Some(*kind),
            Transcription::Transcribed { .. } => None,
        }
    }

    #[test]
    fn only_failures_about_the_note_itself_are_final() {
        use FailureKind::*;
        for kind in [
            OverSizeCap,
            OverDurationCap,
            EmptyAudio,
            NoText,
            Undecodable,
        ] {
            assert!(kind.is_final(), "{kind:?} would not change on retry");
        }
        for kind in [
            Fetch,
            FetchTimeout,
            SlotTimeout,
            Preempted,
            Spawn,
            Killed,
            Crashed,
        ] {
            assert!(!kind.is_final(), "{kind:?} might succeed on retry");
        }
        assert!(Transcription::Transcribed {
            body: String::new(),
            transcript: String::new()
        }
        .is_final());
    }

    #[tokio::test]
    async fn download_failures_are_transient() {
        let mut config = cfg(&["/bin/cat"]);
        config.timeout_seconds = 1;
        let t = Transcriber::open(config).unwrap();
        let note = voice_note(Some(1_000), None);
        let out = t
            .transcribe(&note, || async { Err("M_UNKNOWN".to_owned()) })
            .await;
        assert_eq!(kind_of(&out), Some(FailureKind::Fetch));
        let out = t
            .transcribe(&note, || async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                Ok(b"late".to_vec())
            })
            .await;
        assert_eq!(kind_of(&out), Some(FailureKind::FetchTimeout));
        assert!(!out.is_final());
    }

    #[tokio::test]
    async fn over_the_duration_cap_is_final() {
        let mut config = cfg(&["/bin/cat"]);
        config.max_seconds = 60;
        let t = Transcriber::open(config).unwrap();
        let out = t
            .transcribe(&voice_note(Some(600_000), None), || fetch_ok(b"audio"))
            .await;
        assert_eq!(kind_of(&out), Some(FailureKind::OverDurationCap));
        assert!(out.is_final());
    }

    // --- stopping a transcriber stops its whole process group (#231) -------

    /// A fake wrapper in a fresh scratch dir. Fed `slow` on stdin it does
    /// what the real wrapper does while it works: writes a temp file it
    /// deletes on SIGTERM, and waits on a child — here one that ignores
    /// SIGTERM, so only the SIGKILL escalation can stop it. It records its
    /// group id (`$$`: it leads its own group) and the child's pid, then
    /// creates `started`. Fed anything else it prints `live text`.
    struct FakeWrapper {
        dir: Scratch,
    }

    impl FakeWrapper {
        /// The scratch dir is the script's `$1`, never spliced into its text.
        const SCRIPT: &'static str = "if [ \"$(cat)\" = slow ]; then \
               trap 'rm -f \"$1/audio.tmp\"; exit 143' TERM; \
               echo $$ >\"$1/pgid\"; touch \"$1/audio.tmp\"; \
               (trap '' TERM; exec sleep 30) & echo $! >\"$1/child\"; \
               touch \"$1/started\"; wait; \
             fi; echo live text";

        fn new(name: &str) -> Self {
            Self {
                dir: Scratch::new(&format!("safehoused-transcribe-{name}")),
            }
        }

        /// A config that runs the wrapper: `sh -c SCRIPT sh <scratch dir>`.
        fn cfg(&self) -> TranscribeConfig {
            cfg(&[
                "/bin/sh",
                "-c",
                Self::SCRIPT,
                "sh",
                self.dir.path().to_str().unwrap(),
            ])
        }

        fn path(&self, name: &str) -> std::path::PathBuf {
            self.dir.join(name)
        }

        /// Wait, bounded, until the slow run is under way.
        async fn wait_started(&self) {
            let started = self.path("started");
            timeout(Duration::from_secs(10), async {
                while !started.exists() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the fake transcriber never started");
        }

        fn pid(&self, name: &str) -> libc::pid_t {
            std::fs::read_to_string(self.path(name))
                .unwrap()
                .trim()
                .parse()
                .unwrap()
        }

        /// Within a bound, every process in the group is gone (including the
        /// SIGTERM-ignoring grandchild) and the temp file was cleaned up.
        /// Probes only the recorded ids: no pattern-based process search.
        async fn assert_stopped(&self) {
            let pgid = self.pid("pgid");
            let grandchild = self.pid("child");
            // SAFETY: signal 0 only checks that the target exists.
            let alive = || unsafe { libc::killpg(pgid, 0) == 0 || libc::kill(grandchild, 0) == 0 };
            let gone = timeout(Duration::from_secs(5), async {
                while alive() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await;
            if gone.is_err() {
                // Don't leak it past a failed assertion.
                signal_group(pgid, libc::SIGKILL);
                panic!("transcriber process group {pgid} (grandchild {grandchild}) survived");
            }
            assert!(
                !self.path("audio.tmp").exists(),
                "SIGTERM came too late or never: the wrapper left its temp file"
            );
        }
    }

    #[tokio::test]
    async fn a_timed_out_transcriber_is_stopped_with_its_whole_process_group() {
        let fake = FakeWrapper::new("timeout-group");
        let mut config = fake.cfg();
        config.timeout_seconds = 1;
        let t = Transcriber::open(config).unwrap();
        let out = t
            .transcribe(&voice_note(Some(1_000), None), || fetch_ok(b"slow"))
            .await;
        assert_eq!(kind_of(&out), Some(FailureKind::Killed), "{out:?}");
        fake.assert_stopped().await;
    }

    // --- live notes before backfill (#231) ----------------------------------

    #[tokio::test]
    async fn a_live_note_cancels_a_running_backfill_and_takes_the_slot() {
        // The backfill's transcriber would hold the slot for 30s; the live
        // note must not wait for it (timeout 5s, which a wait would exceed).
        // Stopping it stops its whole process group, not just the shell.
        let fake = FakeWrapper::new("preempt");
        let mut config = fake.cfg();
        config.timeout_seconds = 5;
        let t = Transcriber::open(config).unwrap();
        let note = voice_note(Some(1_000), None);

        let backfill = {
            let t = t.clone();
            let note = note.clone();
            tokio::spawn(async move {
                t.transcribe_backfill(&note, async { true }, || fetch_ok(b"slow"))
                    .await
                    .expect("a wanted run has an outcome")
            })
        };
        // Wait until the backfill's transcriber is running and holds the slot.
        fake.wait_started().await;

        let begun = std::time::Instant::now();
        let live = t.transcribe(&note, || fetch_ok(b"fast")).await;
        assert!(
            matches!(&live, Transcription::Transcribed { transcript, .. } if transcript == "live text"),
            "{live:?}"
        );
        assert!(
            begun.elapsed() < Duration::from_secs(3),
            "the live note waited {:?} behind the backfill",
            begun.elapsed()
        );
        let backfilled = backfill.await.unwrap();
        assert_eq!(kind_of(&backfilled), Some(FailureKind::Preempted));
        assert!(!backfilled.is_final(), "a preempted run is not stored");
        fake.assert_stopped().await;
    }

    #[tokio::test]
    async fn a_backfill_waits_while_a_live_note_is_in_flight() {
        let t = Transcriber::open(cfg(&["/bin/cat"])).unwrap();
        let note = voice_note(Some(1_000), None);
        let guard = t.hold_backfill();
        let mut backfill = Box::pin(t.transcribe_backfill(&note, async { true }, || async {
            assert_eq!(
                *t.live.borrow(),
                0,
                "the backfill began its download beside a live note"
            );
            fetch_ok(b"old").await
        }));
        assert!(
            backfill.as_mut().now_or_never().is_none(),
            "the backfill ran beside a live note"
        );
        drop(guard);
        let out = backfill.await;
        assert!(
            matches!(out, Some(Transcription::Transcribed { .. })),
            "{out:?}"
        );
    }

    #[tokio::test]
    async fn a_backfill_asks_whether_it_is_wanted_only_once_the_live_note_is_done() {
        // #678: what the live note stores while the backfill waits for it is
        // what decides, so the question is not put before the wait is over.
        // An unwanted run ends there, with nothing downloaded.
        let t = Transcriber::open(cfg(&["/bin/cat"])).unwrap();
        let note = voice_note(Some(1_000), None);
        let guard = t.hold_backfill();
        let asked = Cell::new(false);
        let wanted = async {
            asked.set(true);
            false
        };
        let mut backfill = Box::pin(t.transcribe_backfill(&note, wanted, || async {
            panic!("an unwanted run downloaded the audio")
        }));
        assert!(backfill.as_mut().now_or_never().is_none());
        assert!(
            !asked.get(),
            "asked while the live note was still in flight"
        );
        drop(guard);
        assert_eq!(backfill.await, None);
        assert!(asked.get());
    }

    #[tokio::test]
    async fn a_live_note_cancels_a_backfill_that_is_still_asking() {
        // The question is part of the run: a live note does not wait for it.
        let t = Transcriber::open(cfg(&["/bin/cat"])).unwrap();
        let note = voice_note(Some(1_000), None);
        let asked = Cell::new(false);
        let wanted = async {
            asked.set(true);
            std::future::pending::<bool>().await
        };
        let mut backfill = Box::pin(t.transcribe_backfill(&note, wanted, || fetch_ok(b"old")));
        assert!(backfill.as_mut().now_or_never().is_none());
        assert!(asked.get());
        let _live = t.hold_backfill();
        let out = backfill
            .now_or_never()
            .expect("the live note waited behind the backfill's question");
        assert_eq!(
            out.as_ref().and_then(kind_of),
            Some(FailureKind::Preempted),
            "{out:?}"
        );
    }

    // --- folding the outcome back into the event content ------------------

    fn audio_content() -> Value {
        json!({
            "msgtype": "m.audio",
            "body": "Voice message.ogg",
            "formatted_body": "<a href=\"mxc://x/y\">Voice message.ogg</a>",
            "format": "org.matrix.custom.html",
            "url": "mxc://example.com/abc",
            "info": { "duration": 41_500, "size": 12_345 },
        })
    }

    #[tokio::test]
    async fn a_successful_transcription_rewrites_the_body_in_the_event_content() {
        let t = Transcriber::open(cfg(&["/bin/cat"])).unwrap();
        let outcome = t
            .transcribe(&voice_note(Some(41_500), None), || {
                fetch_ok(b"ship the thing")
            })
            .await;
        let mut content = audio_content();
        apply_body(&mut content, outcome.body());

        assert_eq!(content["body"], "🎙 (voice note, 0:42) ship the thing");
        assert_eq!(content["filename"], "Voice message.ogg");
        // The file's HTML caption must not survive — it would contradict the
        // body agents were handed (#194's matrix meta reads it).
        assert!(content.get("formatted_body").is_none());
        assert!(content.get("format").is_none());
        // Everything else the sender wrote is left alone.
        assert_eq!(content["url"], "mxc://example.com/abc");
        assert_eq!(content["msgtype"], "m.audio");
        assert_eq!(content["info"]["duration"], 41_500);
    }

    #[tokio::test]
    async fn a_failed_transcription_leaves_the_filename_in_the_event_content() {
        // The load-bearing fallback: the message is still delivered, the file
        // name is still there, and the body says transcription failed.
        let t = Transcriber::open(cfg(&["/nonexistent/whisper-cli"])).unwrap();
        let outcome = t
            .transcribe(&voice_note(Some(41_500), None), || fetch_ok(b"audio"))
            .await;
        let mut content = audio_content();
        apply_body(&mut content, outcome.body());

        assert_eq!(content["filename"], "Voice message.ogg");
        let body = content["body"].as_str().unwrap();
        assert!(body.contains("Voice message.ogg"), "{body}");
        assert!(body.contains("transcription failed"), "{body}");
    }

    #[test]
    fn apply_body_preserves_filename_precedence_and_the_unicode_name_limit() {
        let mut content = audio_content();
        content["body"] = json!("🎵".repeat(201));
        let mut named = content.clone();
        named["filename"] = json!("recording.ogg");

        let capped = "🎵".repeat(200);
        for (mut audio, expected) in [(content, capped.as_str()), (named, "recording.ogg")] {
            apply_body(&mut audio, "🎙 (audio) words");
            let attachment = crate::envelope::attachment_from_content(&audio).unwrap();
            assert_eq!(attachment["name"], expected);
        }
    }

    #[test]
    fn an_absurd_transcript_is_length_clamped() {
        let huge = vec![b'x'; MAX_TRANSCRIPT_CHARS + 500];
        let clamped = clamp_transcript(&huge);
        assert_eq!(
            clamped,
            format!("{}{TRUNCATED}", "x".repeat(MAX_TRANSCRIPT_CHARS))
        );
    }

    // --- the clamp decodes only what it keeps (#778) -----------------------

    /// The clamp before #778, on the whole decoded buffer: the oracle for
    /// the streaming one.
    fn legacy_clamp(raw: &[u8]) -> String {
        let decoded = String::from_utf8_lossy(raw);
        let trimmed = decoded.trim();
        if trimmed.chars().count() <= MAX_TRANSCRIPT_CHARS {
            return trimmed.to_owned();
        }
        let kept: String = trimmed.chars().take(MAX_TRANSCRIPT_CHARS).collect();
        format!("{kept}{TRUNCATED}")
    }

    #[test]
    fn the_clamp_matches_decoding_the_whole_buffer_first() {
        const CUT: usize = MAX_TRANSCRIPT_CHARS;
        let fillers = ["x", "語", "é", "\u{3000}", " ", "\n\t"];
        let edges = ["", " ", "\n", "\u{a0}\u{2028}", " \u{3000} "];
        let tails = ["", " ", " \n", "\t y", "\u{3000}\u{fffd}"];
        let mut compared = 0;
        for filler in fillers {
            for lead in edges {
                for tail in tails {
                    for n in [CUT - 2, CUT - 1, CUT, CUT + 1, CUT + 2] {
                        let short = format!("{lead}{}{tail}", filler.repeat(n));
                        // Padding past the simple-decode path: trailing, it is
                        // trimmed away; with text after it, it is kept and the
                        // marker follows.
                        let padded = format!("{short}{}", " \n".repeat(CUT / 2 + 1));
                        let resumed = format!("{padded}y");
                        for raw in [short, padded, resumed] {
                            assert_eq!(
                                clamp_transcript(raw.as_bytes()),
                                legacy_clamp(raw.as_bytes()),
                                "{raw:?}"
                            );
                            compared += 1;
                        }
                    }
                }
            }
        }
        assert_eq!(compared, 6 * 5 * 5 * 5 * 3);
    }

    #[test]
    fn malformed_bytes_read_as_the_lossy_decode_wherever_they_fall() {
        // A bad byte as the 16,000th character is kept, not skipped over.
        let mut raw = vec![b'x'; MAX_TRANSCRIPT_CHARS - 1];
        raw.extend_from_slice(b"\xff trailing text");
        assert_eq!(
            clamp_transcript(&raw),
            format!(
                "{}\u{fffd}{TRUNCATED}",
                "x".repeat(MAX_TRANSCRIPT_CHARS - 1)
            )
        );
        // A scalar split by the kept-MiB boundary is one U+FFFD after the
        // padding that is skipped, with nothing left to mark.
        let mut raw = vec![b' '; MAX_STDOUT_BYTES as usize - 3];
        raw.extend_from_slice(b"x\xe8\xaa");
        assert_eq!(clamp_transcript(&raw), "x\u{fffd}");
        // Every malformed sequence, at each end and across the cut.
        let bad: [&[u8]; 6] = [
            b"\xff",
            b"\xc3\x28",
            b"\xe8\xaa",
            b"\xed\xa0\x80",
            b"\xf4\x90\x80\x80",
            b"\xff\xfe\xfd",
        ];
        let n = MAX_TRANSCRIPT_CHARS;
        for bad in bad {
            let mut lead = vec![b' '; n + 1];
            lead.extend_from_slice(bad);
            let mut cut = vec![b'x'; n - 1];
            cut.extend_from_slice(bad);
            cut.extend_from_slice(b" tail");
            let mut across = vec![b'x'; n - 3];
            across.extend_from_slice(bad);
            across.extend_from_slice(bad);
            across.extend_from_slice(&vec![b'y'; n]);
            for raw in [bad.to_vec(), lead, cut, across] {
                assert_eq!(
                    clamp_transcript(&raw),
                    legacy_clamp(&raw),
                    "{bad:?}: {raw:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_malformed_megabyte_through_cat_is_clamped_live_and_on_backfill() {
        // `cat` echoes the audio, so the kept MiB is malformed: ending in a
        // bad byte past the cut, or ending in a scalar the boundary splits,
        // after padding. Either way the transcript is cut from the bytes.
        let mut bad_tail = vec![b'x'; MAX_STDOUT_BYTES as usize - 1];
        bad_tail.push(0xff);
        let mut split = vec![b' '; MAX_STDOUT_BYTES as usize - 2];
        split.extend_from_slice(b"x\xe8\xaa\x9e");
        let t = Transcriber::open(cfg(&["/bin/cat"])).unwrap();
        let note = voice_note(Some(41_500), None);
        for (audio, transcript) in [
            (
                bad_tail,
                format!("{}{TRUNCATED}", "x".repeat(MAX_TRANSCRIPT_CHARS)),
            ),
            (split, "x\u{fffd}".to_owned()),
        ] {
            let live = t
                .transcribe(&note, || {
                    let audio = audio.clone();
                    async move { Ok::<_, String>(audio) }
                })
                .await;
            let backfill = t
                .transcribe_backfill(&note, async { true }, || {
                    let audio = audio.clone();
                    async move { Ok::<_, String>(audio) }
                })
                .await;
            let expected = Transcription::Transcribed {
                body: format!("🎙 (voice note, 0:42) {transcript}"),
                transcript,
            };
            assert_eq!(live, expected);
            assert_eq!(backfill, Some(expected));
        }
    }
}
