//! Local text-to-speech (#277) — the opt-in step that turns an agent's text
//! reply into a voice message, so a human who spoke to an agent by voice note
//! gets a spoken answer back and the exchange can run as a conversation.
//!
//! The mirror image of `transcribe.rs` (#200): that one turns an inbound
//! `m.audio` event into text an agent can act on; this one turns an outbound
//! text reply into an `m.audio` event (an MSC3245 voice message,
//! `AttachmentInfo::Voice` in matrix-sdk), synthesized by a local subprocess
//! the daemon pipes the plain spoken text into. Every design choice mirrors
//! the transcriber's, because every hazard does too:
//!
//! - **Off by default.** With no `[tts]` block in config nothing in this
//!   module ever runs. A `send` that asks for speech (`"speak": true`) still
//!   succeeds and reports why there is no audio as `audio_error`.
//! - **Local subprocess only.** The configured `command` is executed as a
//!   local process with the text on **stdin**; this module never opens a
//!   network connection of its own. Load-bearing, not stylistic: the reply
//!   is end-to-end encrypted on the wire, and handing it to a hosted speech
//!   API would undo that. The recommended engine is `piper` on the host.
//! - **Text first, always.** `handle_op("send")` posts the text envelope
//!   *before* synthesis starts, so no TTS failure — missing binary, non-zero
//!   exit, empty or oversized output, slot/process/upload timeout, upload
//!   error — can lose the text reply or hold it up. Every failure is logged
//!   to stderr and reported in band as `audio_error` on an `ok: true` reply.
//! - **Bounded, four ways.** `max_chars` on the text handed to the engine
//!   (Markdown stripped, cut on a UTF-8 char/whitespace boundary — the room's
//!   text event keeps the full body); `timeout_seconds` on each of three
//!   *sequential* stages (single-flight slot wait, subprocess, attachment
//!   upload); a daemon-wide single-flight slot so a burst of replies cannot
//!   fan out into N engines on a small host; and `max_bytes` on the output,
//!   enforced while reading (`take(max_bytes + 1)`) so runaway output never
//!   buffers unboundedly before it is rejected.
//! - **Never its own input.** Every voice reply this module produces carries
//!   [`TTS_KEY`] (`org.safehouse.tts`), and `on_message` skips any event that
//!   carries it — so neither this daemon nor a peer safehoused sharing the
//!   room transcribes it back into a "message" or files it into a mailbox a
//!   second time.
//!
//! ## What the configured command receives
//!
//! argv exactly as configured, the plain spoken text (UTF-8) on stdin, and
//! nothing else. Whatever it writes to stdout is the audio, in
//! `content_type`'s format; stderr is used only to explain a non-zero exit.
//! Container/codec handling is the command's business — in practice
//! `command` points at a small wrapper that pipes `piper`'s raw WAV into
//! `ffmpeg` to produce Opus-in-Ogg, what a Matrix voice note is.
//!
//! The command runs as the leader of its own process group and is stopped as
//! a group, exactly like the transcriber (see `transcribe::Running`): on the
//! `timeout_seconds` cap the whole group gets SIGTERM, then SIGKILL after a
//! 2s grace, so a wrapper's `piper`/`ffmpeg` children stop with it and no
//! engine keeps a core busy beside the next synthesis.

use std::sync::Arc;

use anyhow::Result;
use pulldown_cmark::{Event, Options, Parser, TagEnd};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;

use crate::transcribe::{exit_message, run_subprocess, RunError, StdoutLimit};

/// The content key every daemon-synthesized voice message carries, so every
/// safehoused that sees it knows it is output, not input. See the module
/// docs ("never its own input").
pub const TTS_KEY: &str = "org.safehouse.tts";

/// Default for [`TtsConfig::max_chars`]: enough for a few paragraphs of
/// speech, well under what a listener wants read aloud.
pub const DEFAULT_MAX_CHARS: usize = 2000;

/// Default for [`TtsConfig::timeout_seconds`]. Far shorter than the
/// transcriber's 120: synthesis is awaited on the `send` RPC path, so this
/// is how long a caller can wait on its reply, up to ~3x sequentially.
pub const DEFAULT_TIMEOUT_SECONDS: u64 = 30;

/// Default for [`TtsConfig::max_bytes`]: 10 MiB, many minutes of Opus at
/// voice-note bitrates, and the same ceiling `fetch_media` enforces.
pub const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024;

/// Default for [`TtsConfig::content_type`]: Opus-in-Ogg, the Matrix voice
/// note format.
pub const DEFAULT_CONTENT_TYPE: &str = "audio/ogg";

/// Each supported voice format pairs its MIME type with the filename Matrix
/// uses as the message `body`. Clients must be able to play each format as a
/// voice message. Only Ogg Opus yields a duration (see [`ogg_opus_duration_ms`]).
const VOICE_FORMATS: [(&str, &str); 5] = [
    ("audio/ogg", "voice-reply.ogg"),
    ("audio/mpeg", "voice-reply.mp3"),
    ("audio/mp4", "voice-reply.m4a"),
    ("audio/wav", "voice-reply.wav"),
    ("audio/webm", "voice-reply.webm"),
];

fn default_max_chars() -> usize {
    DEFAULT_MAX_CHARS
}

fn default_timeout_seconds() -> u64 {
    DEFAULT_TIMEOUT_SECONDS
}

fn default_max_bytes() -> u64 {
    DEFAULT_MAX_BYTES
}

fn default_content_type() -> String {
    DEFAULT_CONTENT_TYPE.to_owned()
}

/// When an agent's reply is spoken, absent a per-send `speak` override.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SpeakWhen {
    /// Only when the message being answered was a voice note — the message
    /// the agent is replying to was an `m.audio` event. The default: a
    /// voice note gets a spoken answer, a typed message stays text-only.
    #[default]
    VoiceReply,
    /// Never unless the send itself asks (`"speak": true`).
    Explicit,
    /// Every `chat` reply.
    Always,
}

/// The optional `[tts]` block on the daemon [`Config`](crate::Config).
/// Absent = the whole subsystem is disabled (zero behavior change). Same
/// flat, explicit, `deny_unknown_fields` style as
/// [`TranscribeConfig`](crate::transcribe::TranscribeConfig).
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TtsConfig {
    /// argv of the local synthesizer. `command[0]` must be an **absolute
    /// path** — a PATH-resolved name is refused at boot so what runs against
    /// an end-to-end-encrypted reply can never depend on the daemon's
    /// ambient environment. Receives the spoken text on stdin and writes the
    /// audio (`content_type`'s format) to stdout.
    pub command: Vec<String>,
    /// Which replies are spoken when the send does not say. See
    /// [`SpeakWhen`].
    #[serde(default)]
    pub when: SpeakWhen,
    /// Cap on the spoken text, in characters, after Markdown is stripped.
    /// A longer reply is cut on a character/whitespace boundary for the
    /// engine; the text event in the room always keeps the full body.
    #[serde(default = "default_max_chars")]
    pub max_chars: usize,
    /// Wall-clock cap on each of the three sequential stages: waiting for the
    /// single-flight slot, the synthesizer subprocess (killed on expiry),
    /// and the attachment upload. A `send` that speaks can therefore take up
    /// to ~3x this before it answers — after the text reply is already in
    /// the room.
    #[serde(default = "default_timeout_seconds")]
    pub timeout_seconds: u64,
    /// Size cap on the synthesized audio, enforced while the subprocess's
    /// stdout is read, so runaway output never buffers in memory first.
    #[serde(default = "default_max_bytes")]
    pub max_bytes: u64,
    /// The audio's MIME type must match an entry in [`VOICE_FORMATS`] exactly
    /// and describe what `command` writes.
    #[serde(default = "default_content_type")]
    pub content_type: String,
}

/// Boot-time fail-safe guards, mirroring
/// [`validate_transcribe_config`](crate::transcribe::validate_transcribe_config):
/// a `[tts]` block that cannot possibly work must fail the boot rather than
/// leave every spoken reply silently failing with `audio_error`. Returns
/// the attachment filename for the validated MIME type.
pub fn validate_tts_config(cfg: &TtsConfig) -> std::result::Result<&'static str, String> {
    let Some(program) = cfg.command.first() else {
        return Err("tts.command is empty — configure the synthesizer argv \
             (e.g. [\"/usr/local/bin/piper-wrapper\"])"
            .to_owned());
    };
    if !program.starts_with('/') {
        return Err(format!(
            "tts.command[0] ({program:?}) is not an absolute path — refusing to resolve \
             the synthesizer through PATH, since it is handed end-to-end-encrypted reply text"
        ));
    }
    if cfg.max_chars == 0 {
        return Err(
            "tts.max_chars is 0 — nothing would ever be spoken; omit the [tts] block \
             instead to disable speech"
                .to_owned(),
        );
    }
    if cfg.timeout_seconds == 0 {
        return Err(
            "tts.timeout_seconds is 0 — a synthesis with no time bound could hold a \
             send's reply indefinitely"
                .to_owned(),
        );
    }
    if cfg.max_bytes == 0 {
        return Err(
            "tts.max_bytes is 0 — no audio could ever be sent; omit the [tts] block \
             instead to disable speech"
                .to_owned(),
        );
    }
    for (content_type, filename) in VOICE_FORMATS {
        if cfg.content_type == content_type {
            return Ok(filename);
        }
    }
    let allowed = VOICE_FORMATS.map(|(content_type, _)| content_type);
    Err(format!(
        "tts.content_type {:?} is not one of {allowed:?}",
        cfg.content_type
    ))
}

/// Whether `speak` on a `send` resolves to speech. `speak` is the per-send
/// override (`Some(true)`/`Some(false)`); `None` follows `when`. Only a
/// `chat` reply is ever spoken by policy — an explicit `speak: true` is
/// honored for any type.
///
/// `answers_voice` looks up whether the send answers a voice note. It is
/// called only when the answer decides the outcome: a `chat` with no override
/// under [`SpeakWhen::VoiceReply`].
pub fn should_speak(
    when: SpeakWhen,
    speak: Option<bool>,
    is_chat: bool,
    answers_voice: impl FnOnce() -> bool,
) -> bool {
    match speak {
        Some(explicit) => explicit,
        None => match when {
            SpeakWhen::Explicit => false,
            SpeakWhen::Always => is_chat,
            SpeakWhen::VoiceReply => is_chat && answers_voice(),
        },
    }
}

/// Whether `to` names a Matrix user (`@user:server`) rather than a persona.
/// Only a Matrix user's main-timeline messages are tracked for
/// `SpeakWhen::VoiceReply` — a persona's replies are agent traffic, and a
/// broadcast (`*`) answers no one in particular.
pub fn is_matrix_user(s: &str) -> bool {
    s.starts_with('@') && s[1..].contains(':') && !s.contains(char::is_whitespace)
}

/// Whether an event `content` is a daemon-synthesized voice reply — the one
/// check every ingest path (`on_message`, the thread replay, `read`'s
/// transcript backfill) makes to keep this daemon's own output from coming
/// back in as input. See the module docs ("never its own input").
pub fn is_tts_event(content: &Value) -> bool {
    content.get(TTS_KEY).is_some()
}

/// Strip Markdown and collapse whitespace for speech. If the result is too
/// long, cut at the last space in the first `max_chars` characters, or at
/// the character limit if that prefix contains no spaces.
///
/// Pass `envelope.body` without the rendered `<from> → <to>` header.
pub fn spoken_text(body: &str, max_chars: usize) -> String {
    let parser = Parser::new_ext(
        body,
        Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TABLES | Options::ENABLE_TASKLISTS,
    );
    let mut out = String::new();
    for event in parser {
        match event {
            Event::Text(t) | Event::Code(t) => out.push_str(&t),
            // Inline elements that are not words but do separate them: a
            // line break, a raw `<br>`/`<hr>` tag, a task checkbox, a
            // footnote marker, a math span.
            Event::SoftBreak
            | Event::HardBreak
            | Event::InlineHtml(_)
            | Event::Html(_)
            | Event::TaskListMarker(_)
            | Event::FootnoteReference(_)
            | Event::InlineMath(_)
            | Event::DisplayMath(_) => out.push(' '),
            Event::Rule => sentence_break(&mut out),
            Event::End(
                TagEnd::Paragraph
                | TagEnd::Heading(_)
                | TagEnd::Item
                | TagEnd::BlockQuote(_)
                | TagEnd::List(_),
            ) => sentence_break(&mut out),
            Event::End(
                TagEnd::CodeBlock
                | TagEnd::TableCell
                | TagEnd::TableRow
                | TagEnd::Table
                | TagEnd::FootnoteDefinition,
            ) => out.push(' '),
            // Emphasis, links, images and their ends: nothing to say. An
            // image contributes its alt text (a `Text` event); a link, its
            // label.
            _ => {}
        }
    }

    // Put a single space before each word and skip the leading one.
    let mut chars = out
        .split_whitespace()
        .flat_map(|word| std::iter::once(' ').chain(word.chars()))
        .skip(1);
    let mut spoken = String::with_capacity(max_chars.min(out.len()));
    spoken.extend(chars.by_ref().take(max_chars));
    // Only back up to the last space if the text exceeds the cap.
    if chars.next().is_some() {
        if let Some(at) = spoken.rfind(' ') {
            spoken.truncate(at);
        }
    }
    spoken
}

/// End the current sentence: a full stop unless the text already ends in
/// punctuation, then a space. A paragraph, heading or list item boundary is
/// a pause to a reader even when the author left no period.
fn sentence_break(out: &mut String) {
    let trimmed = out.trim_end();
    if trimmed.is_empty() {
        return;
    }
    let punctuated = trimmed.ends_with(['.', '!', '?', ':', ';', ',']);
    out.truncate(trimmed.len());
    if !punctuated {
        out.push('.');
    }
    out.push(' ');
}

/// Duration in milliseconds of an Opus-in-Ogg stream, from the last page's
/// granule position less the `OpusHead` pre-skip (both at 48 kHz, Opus's
/// internal rate). `None` for anything that does not parse as Ogg Opus —
/// a truncated file, another container, a chained stream after its first
/// link — so the voice bubble simply shows no length rather than a wrong
/// one.
pub fn ogg_opus_duration_ms(bytes: &[u8]) -> Option<u64> {
    let mut pos = 0usize;
    let mut serial: Option<u32> = None;
    let mut pre_skip: Option<i64> = None;
    let mut last_granule: Option<i64> = None;
    while pos + 27 <= bytes.len() {
        let page = &bytes[pos..];
        // The capture pattern, and stream structure version 0.
        if !(page.starts_with(b"OggS") && page[4] == 0) {
            return None;
        }
        let granule = i64::from_le_bytes(page[6..14].try_into().ok()?);
        let page_serial = u32::from_le_bytes(page[14..18].try_into().ok()?);
        let segments = usize::from(page[26]);
        let table_end = pos + 27 + segments;
        if table_end > bytes.len() {
            return None;
        }
        let body_len: usize = bytes[pos + 27..table_end]
            .iter()
            .map(|&l| usize::from(l))
            .sum();
        let body_start = table_end;
        let body_end = body_start + body_len;
        if body_end > bytes.len() {
            return None;
        }
        match serial {
            None => {
                // The first page must open an Opus stream.
                if body_len < 19 || !bytes[body_start..].starts_with(b"OpusHead") {
                    return None;
                }
                serial = Some(page_serial);
                pre_skip = Some(i64::from(u16::from_le_bytes(
                    bytes[body_start + 10..body_start + 12].try_into().ok()?,
                )));
            }
            Some(s) if s == page_serial => {}
            // A chained bitstream: rather than report the length of only its
            // first link, report none.
            Some(_) => return None,
        }
        // -1 (all bits set) marks a page on which no packet ends.
        if granule >= 0 {
            last_granule = Some(granule);
        }
        pos = body_end;
    }
    let samples = last_granule?.checked_sub(pre_skip?)?;
    (samples > 0).then_some(samples as u64 / 48)
}

/// The speech runtime: config plus the single-flight slot. Constructed only
/// when `[tts]` is present in config and handed to the `Registry`, so the
/// disabled case is a pure no-op (`Registry::tts` stays unset).
pub struct Synthesizer {
    config: TtsConfig,
    mime: mime::Mime,
    filename: &'static str,
    /// Single-flight slot. One synthesizer process at a time, daemon-wide —
    /// a burst of replies cannot swamp a small host. Waiting is bounded by
    /// `timeout_seconds`. Shared (`Arc`) so a stopped synthesizer's group
    /// keeps holding it until every process in it is gone (`Running`).
    slot: Arc<Mutex<()>>,
}

impl Synthesizer {
    /// Validate config and build the runtime. Fails the boot on a config that
    /// cannot work (`Transcriber::open`'s precedent).
    ///
    /// Touches neither the disk nor the homeserver, and must stay that way:
    /// `run()` calls it before the state lock and `boot()`, so that a bad
    /// `[tts]` block is refused before the daemon logs in (#687).
    pub fn open(config: TtsConfig) -> Result<Arc<Self>> {
        let filename =
            validate_tts_config(&config).map_err(|e| anyhow::anyhow!("invalid tts config: {e}"))?;
        let mime = config.content_type.parse().map_err(|e| {
            anyhow::anyhow!("invalid tts.content_type {:?}: {e}", config.content_type)
        })?;
        Ok(Arc::new(Self {
            config,
            mime,
            filename,
            slot: Arc::new(Mutex::new(())),
        }))
    }

    pub fn when(&self) -> SpeakWhen {
        self.config.when
    }

    pub fn max_chars(&self) -> usize {
        self.config.max_chars
    }

    pub fn timeout_seconds(&self) -> u64 {
        self.config.timeout_seconds
    }

    pub fn mime(&self) -> &mime::Mime {
        &self.mime
    }

    pub fn filename(&self) -> &'static str {
        self.filename
    }

    /// One-line boot summary for the startup log.
    pub fn describe(&self) -> String {
        format!(
            "{} (when {:?}, max {} chars, timeout {}s, max {} bytes, {})",
            self.config.command.join(" "),
            self.config.when,
            self.config.max_chars,
            self.config.timeout_seconds,
            self.config.max_bytes,
            self.config.content_type
        )
    }

    /// Run the configured command with `text` on stdin, one at a time, and
    /// return the audio it wrote to stdout. Every failure — slot timeout,
    /// spawn failure, process timeout, non-zero exit, empty or oversized
    /// output — is a `String` naming the cause, for the daemon's log and the
    /// send's `audio_error`.
    pub async fn synthesize(&self, text: &str) -> std::result::Result<Vec<u8>, String> {
        if text.is_empty() {
            return Err("nothing to speak: the body has no text".to_owned());
        }
        let (program, args) = self
            .config
            .command
            .split_first()
            .ok_or_else(|| "tts.command is empty".to_owned())?;
        let seconds = self.config.timeout_seconds;
        // Read one byte past max_bytes to distinguish an exact fit from overflow.
        let limit = StdoutLimit::Close(self.config.max_bytes.saturating_add(1));
        let output = run_subprocess(program, args, text.as_bytes(), seconds, &self.slot, limit)
            .await
            .map_err(|err| match err {
                RunError::SlotTimeout => {
                    format!("another synthesis still held the single-flight slot after {seconds}s")
                }
                RunError::TimedOut => {
                    format!("{program} exceeded the {seconds}s tts.timeout_seconds cap (killed)")
                }
                RunError::Failed(message) => message,
            })?;

        // The size is checked before the exit status: a writer cut off at the
        // cap dies of SIGPIPE, and the size is the real reason.
        if output.stdout.len() as u64 > self.config.max_bytes {
            return Err(format!(
                "{program} produced {} bytes, over the {} byte tts.max_bytes cap",
                output.stdout.len(),
                self.config.max_bytes
            ));
        }
        if !output.status.success() {
            return Err(exit_message(program, &output));
        }
        if output.stdout.is_empty() {
            return Err(format!("{program} produced no audio"));
        }
        Ok(output.stdout)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;
    use tokio::{sync::OwnedMutexGuard, time::timeout};

    use super::*;
    use crate::test_support::Scratch;
    use crate::transcribe::DIAGNOSTIC_BYTES;

    fn cfg(command: &[&str]) -> TtsConfig {
        TtsConfig {
            command: command.iter().map(|s| (*s).to_owned()).collect(),
            when: SpeakWhen::VoiceReply,
            max_chars: DEFAULT_MAX_CHARS,
            timeout_seconds: 10,
            max_bytes: DEFAULT_MAX_BYTES,
            content_type: DEFAULT_CONTENT_TYPE.to_owned(),
        }
    }

    // --- config validation (boot-time fail-safe) ------------------------

    #[test]
    fn empty_command_is_a_boot_error() {
        assert!(validate_tts_config(&cfg(&[])).is_err());
    }

    #[test]
    fn path_resolved_command_is_a_boot_error() {
        // The command is handed E2EE reply text; it must not be whatever
        // PATH happens to resolve "piper" to.
        assert!(validate_tts_config(&cfg(&["piper", "-m", "en_US"])).is_err());
        assert!(validate_tts_config(&cfg(&["/usr/local/bin/piper", "-m", "en_US"])).is_ok());
    }

    #[test]
    fn zero_bounds_are_boot_errors() {
        for mutate in [
            |c: &mut TtsConfig| c.max_chars = 0,
            |c: &mut TtsConfig| c.timeout_seconds = 0,
            |c: &mut TtsConfig| c.max_bytes = 0,
        ] {
            let mut config = cfg(&["/bin/cat"]);
            mutate(&mut config);
            assert!(
                validate_tts_config(&config).is_err(),
                "an unbounded synthesis must not boot"
            );
        }
    }

    #[test]
    fn only_supported_content_types_get_a_voice_filename() {
        let expected = [
            ("audio/ogg", "voice-reply.ogg"),
            ("audio/mpeg", "voice-reply.mp3"),
            ("audio/mp4", "voice-reply.m4a"),
            ("audio/wav", "voice-reply.wav"),
            ("audio/webm", "voice-reply.webm"),
        ];
        let allowed = expected.map(|(content_type, _)| content_type);
        for bad in [
            "Audio/Ogg",
            "audio/ogg; codecs=opus",
            "application/octet-stream",
            "image/png",
            "",
        ] {
            let mut config = cfg(&["/bin/cat"]);
            config.content_type = bad.to_owned();
            let err = validate_tts_config(&config).unwrap_err();
            assert_eq!(
                err,
                format!("tts.content_type {bad:?} is not one of {allowed:?}")
            );
        }
        for (content_type, filename) in expected {
            let mut config = cfg(&["/bin/cat"]);
            config.content_type = content_type.to_owned();
            let synth = Synthesizer::open(config).unwrap();
            assert_eq!(synth.mime().as_ref(), content_type);
            assert_eq!(synth.filename(), filename, "{content_type}");
        }
    }

    #[test]
    fn a_tts_block_defaults_its_bounds_and_rejects_unknown_keys() {
        let parsed: TtsConfig =
            toml::from_str("command = [\"/usr/local/bin/piper-wrapper\"]\n").unwrap();
        assert_eq!(parsed.when, SpeakWhen::VoiceReply);
        assert_eq!(parsed.max_chars, 2000);
        assert_eq!(parsed.timeout_seconds, 30);
        assert_eq!(parsed.max_bytes, 10_485_760);
        assert_eq!(parsed.content_type, "audio/ogg");
        assert!(toml::from_str::<TtsConfig>(
            "command = [\"/bin/true\"]\nwhen = \"always\"\nvoice = \"en_US\"\n",
        )
        .is_err());
        // A typo'd `when` is a deserialize error, never a silent default.
        assert!(
            toml::from_str::<TtsConfig>("command = [\"/bin/true\"]\nwhen = \"alway\"\n",).is_err()
        );
        assert_eq!(
            toml::from_str::<TtsConfig>("command = [\"/bin/true\"]\nwhen = \"explicit\"\n")
                .unwrap()
                .when,
            SpeakWhen::Explicit
        );
    }

    // --- when to speak -----------------------------------------------------

    #[test]
    fn voice_reply_speaks_only_for_a_chat_answering_a_voice_note() {
        use SpeakWhen::*;
        assert!(should_speak(VoiceReply, None, true, || true));
        assert!(!should_speak(VoiceReply, None, true, || false));
        assert!(!should_speak(VoiceReply, None, false, || true));
    }

    #[test]
    fn always_and_explicit_are_scoped_to_chat_unless_the_send_says_otherwise() {
        use SpeakWhen::*;
        assert!(should_speak(Always, None, true, || false));
        assert!(!should_speak(Always, None, false, || false));
        assert!(!should_speak(Explicit, None, true, || true));
        // The per-send override wins over the policy, both ways, for any type.
        assert!(should_speak(Explicit, Some(true), false, || false));
        assert!(!should_speak(Always, Some(false), true, || true));
        assert!(!should_speak(VoiceReply, Some(false), true, || true));
    }

    #[test]
    fn voice_history_is_looked_up_only_when_it_decides_the_outcome() {
        use SpeakWhen::*;
        for when in [VoiceReply, Explicit, Always] {
            for speak in [None, Some(true), Some(false)] {
                for is_chat in [true, false] {
                    for answers_voice in [true, false] {
                        let mut lookups = 0;
                        let spoken = should_speak(when, speak, is_chat, || {
                            lookups += 1;
                            answers_voice
                        });
                        let case = format!("{when:?} {speak:?} {is_chat} {answers_voice}");
                        let eligible = when == VoiceReply && speak.is_none() && is_chat;
                        assert_eq!(lookups, usize::from(eligible), "{case}");
                        if eligible {
                            assert_eq!(spoken, answers_voice, "{case}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn matrix_user_ids_are_recognized() {
        assert!(is_matrix_user("@alice:example.org"));
        assert!(!is_matrix_user("*"));
        assert!(!is_matrix_user("writer_agent"));
        assert!(!is_matrix_user("@alice example.org"));
        assert!(!is_matrix_user("@no-server"));
    }

    // --- spoken text -------------------------------------------------------

    #[test]
    fn markdown_is_stripped_to_the_words() {
        assert_eq!(
            spoken_text(
                "**Ship it** — see [the plan](https://x.test/p) and `cargo test`.",
                500
            ),
            "Ship it — see the plan and cargo test."
        );
        // Lists and headings become sentence breaks; emphasis, inline HTML
        // and task markers vanish; an image leaves its alt text.
        assert_eq!(
            spoken_text(
                "## Status\n\n- deploy\n- verify\n\n- [x] done\n\n![chart](mxc://a/b)",
                500
            ),
            "Status. deploy. verify. done. chart."
        );
        assert_eq!(
            spoken_text("<b>hi</b> there<br>friend", 500),
            "hi there friend."
        );
    }

    #[test]
    fn paragraphs_end_in_a_full_stop_once() {
        assert_eq!(spoken_text("Done.\n\nNext", 500), "Done. Next.");
        assert_eq!(spoken_text("Why?\n\nBecause", 500), "Why? Because.");
    }

    #[test]
    fn only_overflow_cuts_back_to_a_space_inside_the_prefix() {
        assert_eq!(spoken_text("one two!", 8), "one two!");
        assert_eq!(spoken_text("one two! three", 8), "one");
    }

    #[test]
    fn unicode_whitespace_collapses_before_counting_characters() {
        assert_eq!(spoken_text("café\u{2003}\u{a0}au!", 8), "café au!");
    }

    #[test]
    fn long_text_is_cut_at_a_word_boundary_within_max_chars() {
        let body = "word ".repeat(100);
        let spoken = spoken_text(&body, 20);
        // "word word word word" is 19 chars; the next word would exceed 20.
        assert_eq!(spoken, "word word word word");
        assert!(spoken.chars().count() <= 20);
        // One long word is cut on a character boundary, never mid-byte.
        let spoken = spoken_text(&"é".repeat(50), 7);
        assert_eq!(spoken.chars().count(), 7);
        // Within the cap: untouched, bar the sentence-ending full stop a
        // paragraph boundary gets.
        assert_eq!(spoken_text(" short ", 500), "short.");
    }

    #[test]
    fn a_body_with_no_words_has_no_spoken_text() {
        assert_eq!(spoken_text("![](mxc://a/b)", 500), "");
        assert_eq!(spoken_text("", 500), "");
        assert_eq!(spoken_text("<hr>\n<br>", 500), "");
        // A task list contributes its items, not its checkboxes.
        assert_eq!(spoken_text("- [ ] todo\n- [x] done", 500), "todo. done.");
    }

    // --- Ogg Opus duration -------------------------------------------------

    fn ogg_page(serial: u32, granule: i64, payload: &[u8]) -> Vec<u8> {
        let mut page = vec![b'O', b'g', b'g', b'S', 0, 0];
        page.extend_from_slice(&granule.to_le_bytes());
        page.extend_from_slice(&serial.to_le_bytes());
        page.extend_from_slice(&0u32.to_le_bytes());
        page.extend_from_slice(&0u32.to_le_bytes());
        page.push(1);
        page.push(payload.len() as u8);
        page.extend_from_slice(payload);
        page
    }

    fn opus_head(pre_skip: u16) -> Vec<u8> {
        let mut head = b"OpusHead".to_vec();
        head.extend_from_slice(&[1, 1]);
        head.extend_from_slice(&pre_skip.to_le_bytes());
        head.extend_from_slice(&48_000u32.to_le_bytes());
        head.extend_from_slice(&0i16.to_le_bytes());
        head.push(0);
        head
    }

    #[test]
    fn ogg_opus_duration_comes_from_the_last_granule_minus_pre_skip() {
        let pre_skip = 312;
        let mut bytes = ogg_page(7, 0, &opus_head(pre_skip));
        bytes.extend(ogg_page(7, pre_skip as i64 + 48_000, &[0u8; 200]));
        // -1: a page on which no packet ends, so no new granule.
        bytes.extend(ogg_page(7, -1, &[0u8; 10]));
        assert_eq!(ogg_opus_duration_ms(&bytes), Some(1000));
    }

    #[test]
    fn non_ogg_or_non_opus_bytes_have_no_duration() {
        assert_eq!(ogg_opus_duration_ms(b""), None);
        assert_eq!(ogg_opus_duration_ms(b"RIFF....WAVE"), None);
        // Ogg, but not Opus.
        let mut vorbis = ogg_page(7, 0, b"\x01vorbis");
        vorbis.extend(ogg_page(7, 48_000, &[0u8; 10]));
        assert_eq!(ogg_opus_duration_ms(&vorbis), None);
        // A page table that runs past the end of the buffer.
        let mut truncated = ogg_page(7, 0, &opus_head(312));
        truncated.extend_from_slice(&[
            b'O', b'g', b'g', b'S', 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 200, 1,
        ]);
        assert_eq!(ogg_opus_duration_ms(&truncated), None);
        // A chained bitstream (a second Opus link under another serial): its
        // first link's length would understate the whole.
        let mut chained = ogg_page(7, 0, &opus_head(312));
        chained.extend(ogg_page(7, 312 + 48_000, &[0u8; 10]));
        chained.extend(ogg_page(9, 0, &opus_head(312)));
        chained.extend(ogg_page(9, 312 + 48_000, &[0u8; 10]));
        assert_eq!(ogg_opus_duration_ms(&chained), None);
        // Only a header with no audio yet: no positive length to report.
        assert_eq!(ogg_opus_duration_ms(&ogg_page(7, 0, &opus_head(312))), None);
    }

    // --- the synthesizer ---------------------------------------------------

    #[tokio::test]
    async fn a_successful_synthesis_returns_the_stdout_bytes() {
        // /bin/cat is a synthesizer that "speaks" stdin verbatim.
        let s = Synthesizer::open(cfg(&["/bin/cat"])).unwrap();
        let out = s.synthesize("hello there").await.unwrap();
        assert_eq!(out, b"hello there");
        assert_eq!(s.filename(), "voice-reply.ogg");
        assert_eq!(s.mime().essence_str(), "audio/ogg");
    }

    #[tokio::test]
    async fn a_missing_synthesizer_binary_is_an_error() {
        let s = Synthesizer::open(cfg(&["/nonexistent/piper"])).unwrap();
        let err = s.synthesize("hi").await.unwrap_err();
        assert!(err.contains("could not run /nonexistent/piper"), "{err}");
    }

    #[tokio::test]
    async fn a_failing_synthesizer_reports_its_stderr() {
        let s = Synthesizer::open(cfg(&[
            "/bin/sh",
            "-c",
            "cat >/dev/null; echo 'model not found' >&2; exit 2",
        ]))
        .unwrap();
        let err = s.synthesize("hi").await.unwrap_err();
        assert!(err.contains("exited with exit status: 2"), "{err}");
        assert!(err.contains("model not found"), "{err}");
    }

    #[tokio::test]
    async fn noisy_synthesizer_is_drained_and_its_diagnostic_is_bounded() {
        // More than a pipe buffer, with no newline to bound the first line.
        // A closed stderr pipe also makes head fail before the final command.
        let noise = "head -c 1048576 /dev/zero >&2";
        for (finish, success) in [("printf audio", true), ("exit 9", false)] {
            let script = format!("{noise} && {finish}");
            let s = Synthesizer::open(cfg(&["/bin/sh", "-c", &script])).unwrap();
            let result = s.synthesize("hi").await;
            if success {
                assert_eq!(result.unwrap(), b"audio");
            } else {
                let error = result.unwrap_err();
                let detail = error
                    .strip_prefix("/bin/sh exited with exit status: 9: ")
                    .unwrap();
                assert_eq!(detail.len(), DIAGNOSTIC_BYTES as usize);
            }
        }
    }

    #[tokio::test]
    async fn example_wrapper_fails_if_piper_is_missing_and_encoder_succeeds() {
        let example = include_str!("../example-config.toml")
            .lines()
            .skip_while(|line| *line != "# [tts]")
            .skip_while(|line| !line.starts_with("#   #!"))
            .map_while(|line| line.strip_prefix("#   "))
            .collect::<Vec<_>>()
            .join("\n");
        // Hand the documented script to its own interpreter as an argument, so
        // no file has to be executable: the temp dir may be mounted noexec.
        let (interpreter, body) = example.split_once('\n').unwrap();
        let shell = interpreter.strip_prefix("#!").unwrap();
        // An empty environment and a PATH that resolves nothing leave the
        // script only the commands defined ahead of it: no installed piper or
        // ffmpeg, no inherited shell function. The encoder successfully emits
        // container headers even when stdin is empty.
        let synthesize = |piper: &str| {
            let script = format!("{piper}ffmpeg() {{ printf OggS; }}\n{body}");
            let command = ["/usr/bin/env", "-i", "PATH=/dev/null", shell, "-c", &script];
            let s = Synthesizer::open(cfg(&command)).unwrap();
            async move { s.synthesize("hi").await }
        };
        // Control: with a piper the script succeeds, so neither the shell nor
        // the encoder accounts for the failure below.
        assert_eq!(synthesize("piper() { :; }\n").await.unwrap(), b"OggS");
        let err = synthesize("").await.unwrap_err();
        assert!(
            err.contains("exit status: 127") && err.contains("piper"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn empty_output_is_an_error() {
        let s = Synthesizer::open(cfg(&["/bin/sh", "-c", "cat >/dev/null"])).unwrap();
        let err = s.synthesize("hi").await.unwrap_err();
        assert!(err.contains("produced no audio"), "{err}");
    }

    #[tokio::test]
    async fn nothing_to_speak_never_runs_the_engine() {
        let s = Synthesizer::open(cfg(&["/bin/cat"])).unwrap();
        assert!(s
            .synthesize("")
            .await
            .unwrap_err()
            .contains("nothing to speak"));
    }

    #[tokio::test]
    async fn output_over_max_bytes_is_rejected_without_buffering_it_all() {
        let mut config = cfg(&["/bin/sh", "-c", "head -c 100000 /dev/zero"]);
        config.max_bytes = 1024;
        let s = Synthesizer::open(config).unwrap();
        let err = s.synthesize("hi").await.unwrap_err();
        assert!(err.contains("tts.max_bytes"), "{err}");
        // The slot is free again after a rejected run.
        assert!(s.synthesize("hi").await.is_err());
    }

    #[tokio::test]
    async fn a_hung_synthesizer_is_killed_at_the_timeout() {
        let mut config = cfg(&["/bin/sleep", "30"]);
        config.timeout_seconds = 1;
        let s = Synthesizer::open(config).unwrap();
        let begun = std::time::Instant::now();
        let err = s.synthesize("hi").await.unwrap_err();
        assert!(err.contains("tts.timeout_seconds"), "{err}");
        assert!(begun.elapsed() < Duration::from_secs(10));
    }

    #[tokio::test]
    async fn a_timed_out_synthesizer_is_stopped_with_its_whole_process_group() {
        // `sh -c 'sleep 60 &'` returns at once and leaves the sleep behind
        // unless the group is signalled; a wrapper that *hangs* while
        // holding a child must have that child stopped too. The script
        // records the group leader's pid, spawns a sleep in the group, and
        // then hangs itself so the timeout fires. The scratch dir is its `$1`.
        let dir = Scratch::new("safehoused-tts-group");
        let script = "echo $$ >\"$1/pgid\"; (exec sleep 60) & echo $! >\"$1/child\"; \
                      touch \"$1/started\"; wait";
        let mut config = cfg(&["/bin/sh", "-c", script, "sh", dir.path().to_str().unwrap()]);
        config.timeout_seconds = 1;
        let s = Synthesizer::open(config).unwrap();
        let err = s.synthesize("hi").await.unwrap_err();
        assert!(err.contains("tts.timeout_seconds"), "{err}");

        let read_pid = |name: &str| -> libc::pid_t {
            std::fs::read_to_string(dir.join(name))
                .unwrap()
                .trim()
                .parse()
                .unwrap()
        };
        let (pgid, child) = (read_pid("pgid"), read_pid("child"));
        // SAFETY: signal 0 only checks that the target exists.
        let alive = || unsafe { libc::killpg(pgid, 0) == 0 || libc::kill(child, 0) == 0 };
        let gone = timeout(Duration::from_secs(5), async {
            while alive() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if gone.is_err() {
            // Don't leak it past a failed assertion.
            crate::transcribe::signal_group(pgid, libc::SIGKILL);
            panic!("synthesizer process group {pgid} (child {child}) survived");
        }
    }

    #[tokio::test]
    async fn syntheses_are_serialized_never_concurrent() {
        // The single-flight criterion: two replies arriving together must not
        // put two engines on the host at once. The fake synthesizer brackets
        // its run in a shared log, so interleaving would show up as
        // "start,start,end,end". The log is the script's `$1`.
        let scratch = Scratch::new("safehoused-tts-single-flight");
        let log = scratch.join("log");
        let script = "cat >/dev/null; echo start >>\"$1\"; sleep 0.3; echo end >>\"$1\"; echo ok";
        let s = Synthesizer::open(cfg(&["/bin/sh", "-c", script, "sh", log.to_str().unwrap()]))
            .unwrap();
        let (a, b) = tokio::join!(s.synthesize("one"), s.synthesize("two"));
        assert_eq!(a.unwrap(), b"ok\n");
        assert_eq!(b.unwrap(), b"ok\n");
        let observed = std::fs::read_to_string(&log).unwrap();
        assert_eq!(
            observed.split_whitespace().collect::<Vec<_>>(),
            vec!["start", "end", "start", "end"],
            "the two syntheses overlapped"
        );
    }

    #[tokio::test]
    async fn a_slot_wait_is_bounded_by_the_timeout() {
        // Hold the slot by hand; a synthesis that cannot get it in time must
        // give up rather than queue for ever.
        let mut config = cfg(&["/bin/cat"]);
        config.timeout_seconds = 1;
        let s = Synthesizer::open(config).unwrap();
        let held: OwnedMutexGuard<()> = s.slot.clone().lock_owned().await;
        let begun = std::time::Instant::now();
        let err = s.synthesize("hi").await.unwrap_err();
        assert!(err.contains("single-flight slot"), "{err}");
        assert!(begun.elapsed() < Duration::from_secs(5));
        drop(held);
        assert_eq!(s.synthesize("hi").await.unwrap(), b"hi");
    }

    #[test]
    fn describe_names_the_engine_and_bounds() {
        let s = Synthesizer::open(cfg(&["/usr/local/bin/piper-wrapper"])).unwrap();
        let line = s.describe();
        assert!(line.starts_with("/usr/local/bin/piper-wrapper"), "{line}");
        assert!(line.contains("VoiceReply"), "{line}");
        assert!(line.contains("timeout 10s"), "{line}");
    }

    #[test]
    fn only_an_event_carrying_the_marker_is_a_tts_event() {
        let mut voice_reply = json!({
            "msgtype": "m.audio", "body": "voice-reply.ogg",
            TTS_KEY: {"v": 1, "from": "writer_agent", "source_event_id": "$text"},
        });
        assert!(is_tts_event(&voice_reply));
        // A human's voice note, a text message, and malformed content are
        // not — the ingest paths treat them exactly as before #277.
        voice_reply.as_object_mut().unwrap().remove(TTS_KEY);
        voice_reply["org.matrix.msc3245.voice"] = json!({});
        assert!(!is_tts_event(&voice_reply));
        assert!(!is_tts_event(
            &json!({"msgtype": "m.text", "body": TTS_KEY})
        ));
        assert!(!is_tts_event(&Value::Null));
        assert!(!is_tts_event(&json!("not an object")));
        assert_eq!(TTS_KEY, "org.safehouse.tts");
    }
}
