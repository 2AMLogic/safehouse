//! Envelope v1 — wire format per docs/protocol/envelope-v1.md.
//!
//! The daemon is the only writer of `from` (§6) and the only place rendering
//! happens (§8). Agents never see Matrix event JSON; they see envelopes.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::{Mutex, OnceLock};

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

pub const ENVELOPE_KEY: &str = "org.safehouse.envelope";
/// Every `type` this daemon understands (§4). Additive — a new type does not
/// bump `v` (§9), which is exactly why an unrecognized type must degrade to
/// `chat` rather than be refused: see [`degrade_unknown_type`].
///
/// `digest` (#95) is a best-effort side-channel signal — periodic narration a
/// sender emits whether or not anyone is listening. Like every other type the
/// daemon files it into the mailbox unconditionally (D17) and takes no action
/// on it (D16); its only type-specific behavior is the §8 header suffix and
/// the advisory "suggested `wake`: no" classification in the protocol table.
pub const KNOWN_TYPES: [&str; 6] = ["chat", "task", "handoff", "ack", "completion", "digest"];

/// The one `meta.schema` value a `completion` envelope's `meta` must carry
/// (envelope-v1.md §4a). Anything else is not `completion-v1` and is never
/// feed-eligible (#30).
pub const COMPLETION_SCHEMA: &str = "completion-v1";

/// The daemon's own persona for system-generated messages, e.g. §5.1's
/// unknown-persona ack. Distinct from any configured agent persona — the
/// daemon is speaking as itself, not on behalf of an agent.
pub const DAEMON_PERSONA: &str = "safehouse";

/// The single envelope version this daemon understands (§9). Receivers MUST
/// ignore envelopes with any other `v` rather than guessing (§7.2).
pub const SUPPORTED_VERSION: u32 = 1;

/// The result of interpreting an inbound room event (§7 dispatch).
///
/// `Envelope` is large next to `UnsupportedVersion` — it carries the whole
/// decoded message, extension fields included — but the value is moved once
/// per event and immediately matched, so boxing it would only add an
/// allocation to the hot ingest path.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
pub enum Inbound {
    /// A supported envelope or one synthesized for a human message (§5).
    /// Safe to dispatch to local agents.
    Envelope {
        env: Envelope,
        /// The raw token for the §5.1 ack when a human's leading `@token`
        /// failed to resolve to a local persona (e.g. `Some("typo-agent")`).
        unknown_persona: Option<String>,
        addressing: Addressing,
    },
    /// The event carried an `org.safehouse.envelope` whose `v` this daemon does
    /// not support (§7.2, §9). The receiver MUST NOT dispatch or guess-parse
    /// it; the caller logs it and surfaces it to the human instead. Carries the
    /// raw version seen, purely for the surfaced notice.
    UnsupportedVersion(u64),
}

/// How the recipient was determined, for startup replay and history reads.
#[derive(Clone, Debug)]
pub(crate) enum Addressing {
    Carried,
    HumanExplicit,
    HumanImplicit,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Envelope {
    pub v: u32,
    pub from: String,
    pub to: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    pub body: String,
    /// Advisory only (protocol §3/§7): a hint for optional external wakers.
    /// The daemon never acts on it (D16) — it's carried through unchanged so
    /// it survives into `safehouse_check` output (D17).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake: Option<bool>,
    /// Structured metadata, present **only** for `type == "completion"`
    /// (envelope-v1.md §4a). Its contents are the `completion-v1` public-feed
    /// payload — see [`CompletionMeta`] / [`validate_completion_meta`]. Carried
    /// as raw [`Value`] so a malformed `meta` never fails envelope parsing
    /// (§9 forward-compat); strict validation is a separate, downstream gate.
    /// `body` stays required human-legible prose regardless (§8).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
    /// §3: the `task_id`-scoped **logical** reply target — a sender-chosen
    /// string, opaque to the daemon. Distinct from Matrix's native reply
    /// pointer, which is an event id and rides outside the envelope (see
    /// [`MatrixMeta::in_reply_to`]). Routes nothing here; carried through
    /// untouched so an agent can match a handoff to the request it answers
    /// (#323).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<String>,
    /// §9: every field the envelope carried that this build does not
    /// recognize. A peer on a newer build may add fields without a `v` bump;
    /// they are kept here verbatim and re-emitted at the envelope's top level
    /// on every agent-facing surface, so an agent receives the shape the
    /// sender wrote (#323). Populated only by decoding an inbound envelope —
    /// a key naming a recognized field never lands here, so an extension can
    /// never override the daemon's own stamping and normalization of
    /// `from`/`type`/`meta`.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Envelope {
    /// Build a human message or daemon notice with only the required fields.
    /// Agent sends in `rpc.rs` set every field explicitly, including the stamped sender.
    pub fn new(
        from: impl Into<String>,
        to: impl Into<String>,
        kind: impl Into<String>,
        body: impl Into<String>,
    ) -> Self {
        Self {
            v: SUPPORTED_VERSION,
            from: from.into(),
            to: to.into(),
            kind: kind.into(),
            task_id: None,
            body: body.into(),
            wake: None,
            meta: None,
            in_reply_to: None,
            extra: Map::new(),
        }
    }
}

/// The strict `completion-v1` payload carried in [`Envelope::meta`] when
/// `type == "completion"` (envelope-v1.md §4a). This is the public-feed shape
/// #30 will publish; a `meta` that does not parse against it is never
/// feed-eligible. Field names are `[A-Za-z0-9_]`-safe per §1.3 (`ref` is a
/// JSON key, not a Rust identifier — hence the `serde(rename)`).
///
/// The strings borrow from the `meta` they were read from (#862). They are
/// `Cow` rather than `&str` so that serde still says "expected a string" when
/// a field is not one: an agent reads that in the reply to its `send`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompletionMeta<'a> {
    /// Schema discriminator — MUST equal [`COMPLETION_SCHEMA`].
    #[serde(borrow)]
    pub schema: Cow<'a, str>,
    /// The persona that performed the work (mirrors the envelope `from`).
    #[serde(borrow)]
    pub agent: Cow<'a, str>,
    /// Repository the work happened in, e.g. `rjwalters/safehouse`.
    #[serde(borrow)]
    pub repo: Cow<'a, str>,
    /// PR/issue URL or number the completion refers to. `ref` in JSON.
    #[serde(rename = "ref", borrow)]
    pub reference: Cow<'a, str>,
    /// Terminal outcome.
    pub result: CompletionResult,
    /// RFC3339 timestamp the work started.
    #[serde(borrow)]
    pub started_at: Cow<'a, str>,
    /// RFC3339 timestamp the work completed.
    #[serde(borrow)]
    pub completed_at: Cow<'a, str>,
}

/// The terminal outcome of a `completion` event. Serializes lowercase
/// (`"success"` / `"failure"`) to match the wire schema.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CompletionResult {
    Success,
    Failure,
}

/// Strictly validate a `meta` value against `completion-v1` (envelope-v1.md
/// §4a). Returns the typed payload on success, or a human-readable reason on
/// failure. **Never panics.** Callers on the egress path (#30) MUST treat any
/// `Err` — and a `completion` envelope with no `meta` at all — as
/// non-feed-eligible and never publish it.
pub fn validate_completion_meta(meta: &Value) -> Result<CompletionMeta<'_>, String> {
    // Read `meta` where it is (#479). The typed payload borrows its strings
    // from it, and whatever else `meta` carries (`visibility`, extension
    // fields) is skipped.
    let parsed = CompletionMeta::deserialize(meta)
        .map_err(|e| format!("not a valid completion-v1 object: {e}"))?;
    if parsed.schema != COMPLETION_SCHEMA {
        return Err(format!(
            "meta.schema must be \"{COMPLETION_SCHEMA}\", got \"{}\"",
            parsed.schema
        ));
    }
    if parsed.agent.is_empty() {
        return Err("meta.agent must be non-empty".to_owned());
    }
    if parsed.repo.is_empty() {
        return Err("meta.repo must be non-empty".to_owned());
    }
    if parsed.reference.is_empty() {
        return Err("meta.ref must be non-empty".to_owned());
    }
    if !is_rfc3339(&parsed.started_at) {
        return Err(format!(
            "meta.started_at is not an RFC3339 timestamp: \"{}\"",
            parsed.started_at
        ));
    }
    if !is_rfc3339(&parsed.completed_at) {
        return Err(format!(
            "meta.completed_at is not an RFC3339 timestamp: \"{}\"",
            parsed.completed_at
        ));
    }
    Ok(parsed)
}

/// Lightweight RFC3339 date-time sanity check — enough to reject free-form
/// prose without pulling in a date library (which envelope schema validation
/// doesn't otherwise need). Verifies the `YYYY-MM-DDTHH:MM:SS` skeleton with an
/// optional fractional part and a required `Z`/`±HH:MM` offset; it does **not**
/// range-check calendar validity (e.g. month 13). #30 may tighten this.
fn is_rfc3339(s: &str) -> bool {
    let b = s.as_bytes();
    // "YYYY-MM-DDTHH:MM:SS" is the minimum 19-char prefix.
    if b.len() < 20 {
        return false;
    }
    let digit = |i: usize| b.get(i).is_some_and(u8::is_ascii_digit);
    let at = |i: usize, c: u8| b.get(i) == Some(&c);
    if !(digit(0) && digit(1) && digit(2) && digit(3) && at(4, b'-'))
        || !(digit(5) && digit(6) && at(7, b'-'))
        || !(digit(8) && digit(9))
        || !(at(10, b'T') || at(10, b't'))
        || !(digit(11) && digit(12) && at(13, b':'))
        || !(digit(14) && digit(15) && at(16, b':'))
        || !(digit(17) && digit(18))
    {
        return false;
    }
    // Optional fractional seconds: a dot followed by ≥1 digit.
    let mut i = 19;
    if at(i, b'.') {
        i += 1;
        let start = i;
        while digit(i) {
            i += 1;
        }
        if i == start {
            return false; // dot with no digits
        }
    }
    // Required offset: 'Z' | 'z' | ±HH:MM.
    match b.get(i) {
        Some(&c) if c == b'Z' || c == b'z' => i + 1 == b.len(),
        Some(&c) if c == b'+' || c == b'-' => {
            digit(i + 1)
                && digit(i + 2)
                && at(i + 3, b':')
                && digit(i + 4)
                && digit(i + 5)
                && i + 6 == b.len()
        }
        _ => false,
    }
}

/// The most distinct unknown `type` values one process will ever remember, and
/// the most bytes of any single one it will keep or print.
///
/// Both caps exist because `type` is **untrusted, unvalidated remote input**:
/// it arrives verbatim inside an `m.room.message` from any room member and,
/// unlike `from` ([`valid_persona`] — charset plus a 64-byte cap) or `task_id`
/// (`[A-Za-z0-9_]`), §4 puts no charset or length bound on it. Uncapped, a
/// peer that varies `type` per message — maliciously, or benignly by
/// interpolating a UUID or a build stamp — grows this set for the life of the
/// process (one retained `String` each, up to Matrix's ~64 KiB event-body
/// limit) *and* defeats the once-per-type gate, turning the anti-flood
/// mechanism into the flood it exists to prevent.
///
/// 64 distinct unknown types is far more skew than any real deployment
/// produces (a build trails its peers by a handful of types, not dozens), and
/// 64 bytes is the same bound [`valid_persona`] already applies, so no
/// plausible real type name is ever truncated. Together they bound the tracker
/// at ~4 KiB for the process lifetime and bound a warning line at a readable
/// length.
const MAX_UNKNOWN_TYPES_TRACKED: usize = 64;
const MAX_TRACKED_TYPE_LEN: usize = 64;

/// `kind` clamped to [`MAX_TRACKED_TYPE_LEN`] bytes on a char boundary — the
/// form that is stored in the tracker and echoed into the log. Two over-long
/// types sharing a prefix collapse to one entry, which errs in the safe
/// direction: fewer entries and fewer log lines, never more.
fn truncate_type(kind: &str) -> &str {
    if kind.len() <= MAX_TRACKED_TYPE_LEN {
        return kind;
    }
    let mut end = MAX_TRACKED_TYPE_LEN;
    while !kind.is_char_boundary(end) {
        end -= 1;
    }
    &kind[..end]
}

/// Unknown envelope `type`s already reported this session, so the §9 degrade
/// is diagnosable without being a per-message log flood (#95). Process-global
/// on purpose: skew is a property of the *pair of builds*, not of a room, a
/// peer, or a connection — hearing about `"digest"` once tells the operator
/// everything a thousand repeats would. Bounded in both cardinality and entry
/// size — see [`MAX_UNKNOWN_TYPES_TRACKED`].
static UNKNOWN_TYPES_SEEN: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// The tracker decision for one unknown `kind`, over an explicit set.
///
/// Factored out of [`note_unknown_type`] so the cap can be exercised on a local
/// set: the real tracker is process-global and shared across every test in the
/// binary, so a test that saturated it would break every other test that
/// depends on a fresh type being newly noted.
///
/// Returns the number of types tracked *after* inserting `kind`, or `None` if
/// nothing was inserted. Each count is therefore returned at most once per set.
fn note_unknown_type_in(seen: &mut BTreeSet<String>, kind: &str) -> Option<usize> {
    let key = truncate_type(kind);
    if seen.contains(key) {
        return None;
    }
    // Saturated: stay silent rather than evict. Eviction would let a peer that
    // cycles `type` values re-report the same type forever, which is exactly
    // the flood the cap is here to stop — the first 64 types seen are the ones
    // most likely to be the genuine skew.
    if seen.len() >= MAX_UNKNOWN_TYPES_TRACKED {
        return None;
    }
    seen.insert(key.to_owned());
    Some(seen.len())
}

/// Record `kind` as an unknown type seen this session; `Some(count)` the first
/// time this process sees it, `None` for every repeat **and** for every new
/// type once the tracker is full ([`MAX_UNKNOWN_TYPES_TRACKED`]).
///
/// `count` is the number of distinct types tracked including this one, read
/// under the same lock as the insertion, so exactly one caller per process can
/// ever see it reach the cap.
///
/// Never panics: a poisoned lock is recovered rather than propagated, since
/// the worst case is warning about the same type twice — not a reason to take
/// the daemon down mid-dispatch.
pub fn note_unknown_type(kind: &str) -> Option<usize> {
    let mut seen = UNKNOWN_TYPES_SEEN
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    note_unknown_type_in(&mut seen, kind)
}

/// The §9 forward-compatibility rule, applied to `kind`: an unrecognized type
/// is **degraded to `chat`, never rejected**. A new `type` is an additive
/// change that does not bump `v`, so a peer (or a local agent) running a newer
/// build can legitimately name a type this daemon has never heard of. Losing
/// fidelity is the intended failure mode; losing the message is not.
///
/// Returns the type to actually use — `kind` itself when known, `"chat"`
/// otherwise — and warns once per unknown type per session (`context` names
/// the path that saw it, e.g. `"received"` / `"send"`) so version skew shows
/// up in the log without drowning it.
pub fn degrade_unknown_type<'a>(kind: &'a str, context: &str) -> &'a str {
    if KNOWN_TYPES.contains(&kind) {
        return kind;
    }
    if let Some(tracked) = note_unknown_type(kind) {
        // Never echo the raw `kind`: it is unvalidated remote input and can be
        // as long as a Matrix event body. One log line stays one log line.
        let shown = truncate_type(kind);
        let elided = if shown.len() < kind.len() {
            format!(" (truncated from {} bytes)", kind.len())
        } else {
            String::new()
        };
        eprintln!(
            "safehoused: warning: unknown envelope type {shown:?}{elided} ({context}) \
             — degrading to \"chat\" (v1 types: {KNOWN_TYPES:?}). \
             This host is likely older than its peer; further {shown:?} \
             envelopes are degraded silently."
        );
        // Exactly once per process: `tracked` was counted under the lock that
        // inserted this type, so only the last note ever accepted can equal the
        // cap. Re-reading the count here would let concurrent notes both see it.
        if tracked == MAX_UNKNOWN_TYPES_TRACKED {
            eprintln!(
                "safehoused: warning: unknown-envelope-type tracker is full \
                 ({MAX_UNKNOWN_TYPES_TRACKED} distinct types this session) — further \
                 unrecognized types are still degraded to \"chat\", but are no longer \
                 reported. A peer varying `type` per message is the likely cause; \
                 `type` is remote input and carries no length or charset bound."
            );
        }
    }
    "chat"
}

pub fn valid_persona(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// §8: `<from> → <to> · <type>` over the body, as (plain, HTML). Personas
/// render hyphenated; the wire form stays underscored. `chat` omits the type
/// suffix.
pub fn render(env: &Envelope) -> (String, String) {
    render_parts(&env.from, Some(&env.to), &env.kind, Some(&env.body))
}

/// [`render`] over borrowed parts, for a caller that has no [`Envelope`].
///
/// That is an upload's caption (D4): a `send_image` or `send_file` event
/// carries no envelope, so its caption carries the header [`render`] puts
/// over a text body, with `kind` `image` or `file`, letting a human or agent
/// in the room tell which persona posted it.
///
/// A missing `to` is the broadcast `*`. A missing `body` is the header alone,
/// with nothing after it; a present one, empty included, follows the header's
/// newline (plain) and `<br/>` (HTML).
pub fn render_parts(
    from: &str,
    to: Option<&str>,
    kind: &str,
    body: Option<&str>,
) -> (String, String) {
    let display = |s: &str| {
        if s == "*" {
            "everyone".to_owned()
        } else if s.starts_with('@') {
            s.to_owned()
        } else {
            s.replace('_', "-")
        }
    };
    let (from, to) = (display(from), display(to.unwrap_or("*")));
    let mut plain = format!("{from} → {to}");
    let mut html = String::with_capacity(plain.len() + "<b></b>".len());
    html.push_str("<b>");
    push_html_escaped(&from, &mut html);
    html.push_str(" → ");
    push_html_escaped(&to, &mut html);
    html.push_str("</b>");
    if kind != "chat" {
        plain.push_str(" · ");
        plain.push_str(kind);
        html.push_str(" · <i>");
        push_html_escaped(kind, &mut html);
        html.push_str("</i>");
    }
    let Some(body) = body else {
        return (plain, html);
    };
    plain.push('\n');
    html.push_str("<br/>");
    push_body(body, &mut plain, &mut html);
    (plain, html)
}

/// Appends the body to the header [`render_parts`] has written into `plain`
/// and `html`: agents (and people) write Markdown, and a plain-escaped body
/// loses every line break and shows `**bold**` literally.
/// Raw HTML in the body is escaped rather than passed through. A body can
/// carry text an agent read from anywhere, so it must never inject markup into
/// the room.
///
/// The one exception (#227) is a Matrix colour wrapper — a paired
/// `<span data-mx-color="#rrggbb">…</span>` (or legacy `<font …>`), validated
/// by [`parse_color_tag`] and paired by [`pair_color_tags`]. Accepted wrappers
/// are *reconstructed* from the parsed colour, never forwarded as the
/// original fragment. Everything else — unpaired or malformed wrappers
/// included — stays escaped exactly as before.
///
/// The plain half is the Markdown source verbatim, minus only the source text
/// of the accepted colour wrappers (their content stays). Other raw tags and
/// Markdown syntax keep their literal representation.
///
/// Markdown links and images are **not** passed through unconditionally
/// (#212): `[a](javascript:alert(1))` or `![](https://tracker.example/p.gif)`
/// would otherwise become a live `<a href="javascript:...">` / `<img src=…>`
/// built from a URL that can carry anything an agent read from anywhere.
/// Matrix clients are expected to sanitize `formatted_body` against an
/// allowed-scheme list, but the daemon must not depend on every client doing
/// that — [`sanitize_link_event`] applies the same allowlist here, at the
/// only place that renders.
///
/// Only collect events when the body could contain a colour opener. Accepting
/// one requires looking ahead for its closer ([`pair_color_tags`]).
fn push_body(body: &str, plain: &mut String, html: &mut String) {
    use pulldown_cmark::{html::push_html, CowStr, Event, Options, Parser};
    use std::ops::Range;

    let parsed = Parser::new_ext(body, Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TABLES)
        .into_offset_iter();
    let mut copied_to = 0;
    let mut open_links = Vec::new();
    let render = |((event, Range { start, end }), color)| match (event, color) {
        (Event::InlineHtml(_), Some(markup)) => {
            // Validated colour wrapper: drop its source from the plain
            // fallback, and emit the freshly built markup for the HTML.
            if copied_to == 0 {
                plain.reserve(body.len());
            }
            plain.push_str(&body[copied_to..start]);
            copied_to = end;
            Some(Event::InlineHtml(CowStr::from(markup)))
        }
        (Event::Html(raw) | Event::InlineHtml(raw), _) => Some(Event::Text(raw)),
        (other, _) => sanitize_link_event(&mut open_links, other),
    };
    let body_start = html.len();
    if body.contains(COLOR_ATTRIBUTE_PREFIX) {
        let parsed: Vec<_> = parsed.collect();
        let colors = pair_color_tags(&parsed);
        push_html(html, parsed.into_iter().zip(colors).filter_map(render));
    } else {
        push_html(html, parsed.map(|item| (item, None)).filter_map(render));
    }
    // Append the tail after the writer has pulled every event. With no accepted
    // tags, this copies the entire body once the parser has been dropped.
    plain.push_str(&body[copied_to..]);
    // The writer ends its last block with a newline. Trim the body alone: the
    // header before it is not this function's to shorten.
    let body_end = body_start + html[body_start..].trim_end().len();
    html.truncate(body_end);
}

/// The two tag names a colour wrapper may use. Matrix v1.16 prefers `span`
/// for new messages; `font` is accepted as legacy compatibility.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ColorTagName {
    Span,
    Font,
}

impl ColorTagName {
    fn parse(name: &str) -> Option<Self> {
        [Self::Span, Self::Font]
            .into_iter()
            .find(|tag| name.eq_ignore_ascii_case(tag.as_str()))
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Span => "span",
            Self::Font => "font",
        }
    }
}

/// A span or font tag that participates in inline nesting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ColorTag<'a> {
    /// A literal opener still needs to consume its own closing tag.
    Open(ColorTagName, Option<&'a str>),
    Close {
        name: ColorTagName,
        allowed: bool,
    },
}

/// Pulldown-cmark has already recognized an inline HTML tag. Match its name
/// case-insensitively for nesting. Only the lowercase allowlisted spelling
/// and syntax are eligible to emit markup.
fn parse_color_tag(raw: &str) -> Option<ColorTag<'_>> {
    let inner = raw.strip_prefix('<')?.strip_suffix('>')?;
    if inner.ends_with('/') {
        return None;
    }
    let tag = inner.strip_prefix('/').unwrap_or(inner);
    let name_end = tag
        .find(|c: char| c.is_ascii_whitespace())
        .unwrap_or(tag.len());
    let (spelling, rest) = tag.split_at(name_end);
    let name = ColorTagName::parse(spelling)?;
    let lowercase = spelling == name.as_str();
    if inner.starts_with('/') {
        return Some(ColorTag::Close {
            name,
            allowed: lowercase && rest.trim_matches([' ', '\t']).is_empty(),
        });
    }
    let color = if lowercase {
        parse_color_attribute(rest)
    } else {
        None
    };
    Some(ColorTag::Open(name, color))
}

const COLOR_ATTRIBUTE_PREFIX: &str = "data-mx-color=";

/// Exactly one quoted hex colour, with only spaces or tabs around the attribute.
fn parse_color_attribute(rest: &str) -> Option<&str> {
    let rest = rest
        .trim_start_matches([' ', '\t'])
        .strip_prefix(COLOR_ATTRIBUTE_PREFIX)?;
    let quote = match rest.as_bytes().first()? {
        b'"' => '"',
        b'\'' => '\'',
        _ => return None,
    };
    let rest = &rest[1..];
    let value_end = rest.find(quote)?;
    let (value, tail) = (&rest[..value_end], &rest[value_end + 1..]);
    if !tail.trim_matches([' ', '\t']).is_empty() || !is_hex_color(value) {
        return None;
    }
    Some(value)
}

/// `#` followed by exactly six ASCII hex digits — the Matrix spec's colour form.
fn is_hex_color(value: &str) -> bool {
    value
        .strip_prefix('#')
        .is_some_and(|hex| hex.len() == 6 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// For each event, `Some(markup)` when it is an
/// inline-HTML colour wrapper tag that has a matching partner, `None`
/// otherwise (and for every non-HTML event).
///
/// Pairing is a stack match: a closer pairs only with the innermost still-open
/// wrapper, and only when that wrapper has the same tag name *and* was opened
/// inside the same Markdown container (paragraph, emphasis, link, list item,
/// table cell, …). An opener left open when its container ends is discarded.
/// A closer that does not match is left unpaired (escaped) without disturbing
/// the stack. So every accepted wrapper encloses only content of its own
/// container, the emitted HTML stays well-formed, and colour can never bleed
/// into following text or out of the body.
///
/// Block-level HTML (`Event::Html`) is never considered: a wrapper must sit
/// inline, within text. Code spans and code blocks never produce
/// `InlineHtml`, so tags quoted inside them stay literal.
fn pair_color_tags(
    events: &[(pulldown_cmark::Event<'_>, std::ops::Range<usize>)],
) -> Vec<Option<String>> {
    use pulldown_cmark::Event;

    let mut paired: Vec<Option<String>> = vec![None; events.len()];
    let mut depth = 0usize;
    // (event index, tag name, validated colour if any, Markdown container depth)
    let mut open: Vec<(usize, ColorTagName, Option<&str>, usize)> = Vec::new();
    for (i, (event, _)) in events.iter().enumerate() {
        match event {
            Event::Start(_) => depth += 1,
            Event::End(_) => {
                depth = depth.saturating_sub(1);
                while open.last().is_some_and(|&(_, _, _, d)| d > depth) {
                    open.pop();
                }
            }
            Event::InlineHtml(raw) => match parse_color_tag(raw) {
                Some(ColorTag::Open(name, color)) => open.push((i, name, color, depth)),
                Some(ColorTag::Close { name, allowed }) => {
                    let Some(&(j, open_name, color, d)) = open.last() else {
                        continue;
                    };
                    if name != open_name || d != depth {
                        continue;
                    }
                    open.pop();
                    if let (Some(color), true) = (color, allowed) {
                        let name = name.as_str();
                        paired[j] = Some(format!("<{name} data-mx-color=\"{color}\">"));
                        paired[i] = Some(format!("</{name}>"));
                    }
                }
                None => {}
            },
            _ => {}
        }
    }
    paired
}

/// The URL schemes a rendered `<a href>` / image-turned-link may carry
/// (case-insensitive). Deny-by-default: anything not on this list is dropped
/// to plain text by [`sanitize_link_event`] rather than guessed at — the
/// safe failure mode for untrusted, agent-sourced URLs.
///
/// `matrix` covers the `matrix:` URI scheme (MSC2312); ordinary
/// `https://matrix.to/#/<mxid>` pills are already covered by `https` and need
/// no special case.
///
/// Every entry is spelled in lowercase and is itself a valid scheme (RFC 3986
/// §3.1: `ALPHA (ALPHA / DIGIT / "+" / "-" / ".")*`). [`scheme_allowed`]
/// relies on both, and a test holds the list to them.
const ALLOWED_URL_SCHEMES: [&str; 4] = ["http", "https", "mailto", "matrix"];

/// Whether `url` may be rendered as a live link/image source: whether its
/// scheme — the text before its first `:` — is on [`ALLOWED_URL_SCHEMES`],
/// ignoring ASCII case. A URL with no scheme (relative, or protocol-relative
/// `//host`) is not.
///
/// Mirrors the WHATWG URL parser's leniency deliberately: it ignores ASCII
/// tab/newline *anywhere* in the scheme and skips leading C0 controls, DEL
/// and space before it, so a trick like `"java\tscript:alert(1)"` or
/// `"\u{0}javascript:alert(1)"` — built to dodge a naive
/// `url.starts_with("javascript:")` check — is still recognized for what it
/// is. Nothing else is ignored: a space before the colon, or any other stray
/// character, makes the prefix a different scheme or none.
///
/// The prefix is compared where it lies, so a link costs no allocation here
/// however long its URL is, and nothing rewrites or re-encodes the URL
/// itself. There is no separate syntax check either: a prefix that equals an
/// allowlist entry is a valid scheme because the entry is one, and every
/// other prefix is refused whether or not it is well formed.
fn scheme_allowed(url: &str) -> bool {
    let Some((prefix, _)) = url.split_once(':') else {
        return false;
    };
    let scheme = prefix
        .trim_start_matches(|c: char| c.is_ascii_control() || c == ' ')
        .bytes()
        .filter(|b| !matches!(b, b'\t' | b'\n' | b'\r'))
        .map(|b| b.to_ascii_lowercase());
    ALLOWED_URL_SCHEMES
        .iter()
        .any(|allowed| scheme.clone().eq(allowed.bytes()))
}

/// Filter one Markdown event so a `Tag::Link` / `Tag::Image` only becomes
/// live markup when its destination URL's scheme is on
/// [`ALLOWED_URL_SCHEMES`]. Otherwise the tag is dropped (`None`) and its
/// inner content (link text, or an image's alt text) passes through as plain
/// text. An image with an allowed scheme is rendered as `<a href="url">alt</a>`
/// rather than `<img>` (#212's "turn image tags into a link, or into their
/// alt text").
///
/// An email autolink (`<user@example.com>`, `LinkType::Email`) is always
/// kept: pulldown-cmark's own grammar already restricts its `dest_url` to a
/// bare address (no scheme prefix at all — it's `html::push_html` that
/// prepends `mailto:` at render time, see its `Tag::Link` match arm), so
/// there is no attacker-controlled scheme to judge.
///
/// `open` holds one entry per link or image that is still open: whether its
/// `Start` was emitted as a link. `Start`/`End` pairs are balanced per
/// pulldown-cmark's grammar (a proper tree), so each `End` pops the entry its
/// own `Start` pushed, and a kept link and a converted image both close with
/// `TagEnd::Link`. A dropped tag pushes an entry too. Without it, the `End`
/// of a dropped image inside a link's label would close the outer link.
fn sanitize_link_event<'a>(
    open: &mut Vec<bool>,
    event: pulldown_cmark::Event<'a>,
) -> Option<pulldown_cmark::Event<'a>> {
    use pulldown_cmark::{Event, LinkType, Tag, TagEnd};

    match event {
        Event::Start(Tag::Link {
            link_type,
            dest_url,
            title,
            id,
        }) => {
            let emit = link_type == LinkType::Email || scheme_allowed(&dest_url);
            open.push(emit);
            emit.then_some(Event::Start(Tag::Link {
                link_type,
                dest_url,
                title,
                id,
            }))
        }
        Event::Start(Tag::Image {
            link_type,
            dest_url,
            title,
            id,
        }) => {
            let emit = scheme_allowed(&dest_url);
            open.push(emit);
            emit.then_some(Event::Start(Tag::Link {
                link_type,
                dest_url,
                title,
                id,
            }))
        }
        Event::End(TagEnd::Link | TagEnd::Image) => open
            .pop()
            .unwrap_or(false)
            .then_some(Event::End(TagEnd::Link)),
        other => Some(other),
    }
}

/// Which `msgtype` the daemon puts on the envelope events it sends (§2).
///
/// The default is [`EnvelopeMsgtype::Notice`]: `m.notice` is the Matrix
/// convention for automated output, and the spec's default push rule
/// `.m.rule.suppress_notices` keeps clients from notifying every member for
/// every daemon message — which `m.text` did, making an agent room as loud as
/// a group chat. `text` is the operator opt-out (`envelope_msgtype = "text"`)
/// for a room that wants every envelope to notify, as before.
///
/// Receivers never filter on `msgtype` — the envelope key, not the msgtype, is
/// what makes an event a safehouse message (§2) — so daemons sending either
/// value interoperate, and egress publishes a completion sent as either.
///
/// An enum rather than a bare `String` for the same reason as
/// `HomeserverMode`: a typo'd value is a config parse error, never a silent
/// fallback.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum EnvelopeMsgtype {
    /// `m.notice` for bot narration; `m.text` only for an envelope addressed
    /// to a Matrix user (see [`msgtype_for`]).
    #[default]
    Notice,
    /// `m.text` for every envelope — the pre-notice behaviour.
    Text,
}

/// The process-wide [`EnvelopeMsgtype`], set once at boot from config by
/// [`set_envelope_msgtype`]. Unset (tests, or before boot finishes) reads as
/// the default.
static ENVELOPE_MSGTYPE: OnceLock<EnvelopeMsgtype> = OnceLock::new();

/// Install the configured [`EnvelopeMsgtype`]. Only the first call takes
/// effect; the daemon calls it exactly once, at boot, before any send.
pub fn set_envelope_msgtype(policy: EnvelopeMsgtype) {
    let _ = ENVELOPE_MSGTYPE.set(policy);
}

fn envelope_msgtype() -> EnvelopeMsgtype {
    ENVELOPE_MSGTYPE.get().copied().unwrap_or_default()
}

/// The `msgtype` an outgoing `env` is sent with under `policy`.
///
/// Under [`EnvelopeMsgtype::Notice`], an envelope whose `to` is a Matrix user
/// id (`@user:server`) stays `m.text`: it is the one kind of daemon message
/// written *for a person*, and `.m.rule.suppress_notices` outranks the mention
/// rules, so as a notice it would never notify the human it is addressed to.
/// Persona and broadcast (`*`) traffic — the narration — is `m.notice`.
pub fn msgtype_for(env: &Envelope, policy: EnvelopeMsgtype) -> &'static str {
    match policy {
        EnvelopeMsgtype::Text => "m.text",
        EnvelopeMsgtype::Notice if env.to.starts_with('@') => "m.text",
        EnvelopeMsgtype::Notice => "m.notice",
    }
}

/// Full `m.room.message` content carrying the envelope. `relates_to`, when
/// present, is native Matrix `m.thread` threading (§2) — see
/// [`thread_relation`]. Callers that never thread (daemon-generated notices)
/// pass `None`. The `msgtype` follows the boot-configured
/// [`EnvelopeMsgtype`] — see [`msgtype_for`].
pub fn to_event_content(env: &Envelope, relates_to: Option<Value>) -> Value {
    let (plain, html) = render(env);
    let mut content = json!({
        "msgtype": msgtype_for(env, envelope_msgtype()),
        "format": "org.matrix.custom.html",
        ENVELOPE_KEY: env,
    });
    // Move the rendered strings into the event. Interpolating them in json!
    // copies each one.
    content["body"] = Value::String(plain);
    content["formatted_body"] = Value::String(html);
    if let Some(relates_to) = relates_to {
        content["m.relates_to"] = relates_to;
    }
    content
}

/// If `content` carries an `m.relates_to` with `rel_type: m.thread`, return
/// the referenced thread-root event id. `None` means this event either isn't
/// part of a thread, or — per §2 — is itself the first message of one (its
/// own event id becomes the root once observed). The id is borrowed from
/// `content`.
pub fn thread_root_from_content(content: &Value) -> Option<&str> {
    relation_target(content, "m.thread")
}

/// The event `content`'s `m.relates_to` names, when its `rel_type` is
/// `rel_type`.
fn relation_target<'a>(content: &'a Value, rel_type: &str) -> Option<&'a str> {
    let relates_to = content.get("m.relates_to")?;
    if relates_to.get("rel_type").and_then(Value::as_str) != Some(rel_type) {
        return None;
    }
    relates_to.get("event_id").and_then(Value::as_str)
}

/// The event a native Matrix edit (`m.relates_to.rel_type == "m.replace"`)
/// names as the one it replaces, whatever else the edit carries. Used to
/// suppress a pending completion whose source message a human/agent edited
/// inside the delay window — the same "undo" Element already gives them,
/// reused rather than inventing a bespoke retract envelope.
///
/// The id is the edit sender's claim. Matrix honours an edit only from the
/// sender of the original; nothing here checks that.
pub fn edit_target(content: &Value) -> Option<String> {
    relation_target(content, "m.replace").map(str::to_owned)
}

/// The event a human's native Matrix edit replaces (§5.4): the target of an
/// `m.replace` relation on an event that carries no envelope. `None` for
/// every other event, an edit that does carry an envelope included: no
/// socket op creates one, and it is dispatched as its envelope says.
///
/// The id is the edit sender's claim. Matrix honours an edit only from the
/// sender of the original; nothing here checks that.
pub fn correction_target(content: &Value) -> Option<String> {
    if content.get(ENVELOPE_KEY).is_some() {
        return None;
    }
    edit_target(content)
}

/// Read a human's edit as the message it turns its target into (§5.4), in
/// place, and return the id of the event it replaces. `None`, with `content`
/// untouched, for anything [`correction_target`] does not call an edit.
///
/// An edit's top-level `body` is fallback text for clients that do not
/// understand edits: the new text behind a `* ` prefix. The replacement
/// itself is `m.new_content`. Synthesizing from the fallback would run §5 on
/// `* @persona ...`, which addresses nobody. So `body` is taken from
/// `m.new_content`, and with it the keys that describe that text: `format`,
/// `formatted_body` and `m.mentions`. Left as the fallback's they would
/// contradict the body an agent is given (markup with the `* ` prefix, and
/// only the mentions the edit added). A key the replacement lacks is removed.
/// Call this before anything reads `body`: [`from_event_json`] and
/// [`matrix_meta_from_content`] then need no notion of an edit's two bodies.
///
/// An edit whose `m.new_content` has no string `body` keeps its fallback
/// content whole. It is still an edit, and its target is still returned.
///
/// `m.new_content` itself stays in `content` as it was sent, and only those
/// four values are copied out of it. An edited voice note keeps its outer
/// message type and media source.
pub fn apply_correction(content: &mut Value) -> Option<String> {
    let target = correction_target(content)?;
    if replacement(content, "body").is_some_and(Value::is_string) {
        for key in ["body", "format", "formatted_body", "m.mentions"] {
            let value = replacement(content, key).cloned();
            if let Some(map) = content.as_object_mut() {
                match value {
                    Some(value) => map.insert(key.to_owned(), value),
                    None => map.remove(key),
                };
            }
        }
    }
    Some(target)
}

/// `key` of an edit's replacement, its `m.new_content`, when it has one.
fn replacement<'a>(content: &'a Value, key: &str) -> Option<&'a Value> {
    content.get("m.new_content")?.get(key)
}

/// Daemon-observed Matrix addressing metadata for one event (#194). Not part
/// of the wire envelope (so `v` is unaffected): it is surfaced only on `check`
/// results, alongside `room_id`/`event_id`/`sender`/`envelope`. Every field is
/// optional and absent from the serialized JSON when the event doesn't carry
/// it, so agents that ignore `matrix` see no change.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatrixMeta {
    /// `m.mentions.user_ids` — Element X's mention mechanism.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mentions: Vec<String>,
    /// The event's `formatted_body` (HTML; carries matrix.to pill links) when
    /// `format == "org.matrix.custom.html"`. Omitted for events that embed a
    /// safehouse envelope, whose `formatted_body` is just a rendering of it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub formatted_body: Option<String>,
    /// `m.relates_to.m.in_reply_to.event_id` for a genuine reply. The
    /// `is_falling_back: true` reply pointer clients attach to thread
    /// messages is not a reply and is omitted (see `thread_root`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<String>,
    /// Thread root event id, set on every event inside an `m.thread`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root: Option<String>,
    /// The event a human's edit replaces (§5.4), as the edit claims: see
    /// [`correction_target`]. Absent on anything that is not such an edit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaces: Option<String>,
    /// Sender's display name in the room, when resolvable from local state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_display_name: Option<String>,
    /// Room joined-member count as of the last processed sync (cached room
    /// summary, not a live homeserver query).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub joined_members: Option<u64>,
    /// An image/file/video/audio event's attachment, described (never its
    /// bytes): `{msgtype, name, mimetype?, size?}`. An agent that needs the
    /// content asks for it with the `fetch_media` socket op.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachment: Option<Value>,
}

impl MatrixMeta {
    /// True when no field is set — such a value is never surfaced.
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// The attachment of an `m.image`/`m.file`/`m.video`/`m.audio` event, as
/// metadata only: `{msgtype, name, mimetype, size}` (mimetype and size when the
/// sender gave them). None for any other event.
pub fn attachment_from_content(content: &Value) -> Option<Value> {
    let msgtype = content.get("msgtype").and_then(Value::as_str)?;
    if !matches!(msgtype, "m.image" | "m.file" | "m.video" | "m.audio") {
        return None;
    }
    let info = content.get("info");
    let mut a = serde_json::Map::new();
    a.insert("msgtype".into(), json!(msgtype));
    let name = content
        .get("filename")
        .or_else(|| content.get("body"))
        .and_then(Value::as_str)
        .unwrap_or("attachment");
    a.insert(
        "name".into(),
        json!(name.chars().take(200).collect::<String>()),
    );
    if let Some(m) = info.and_then(|i| i.get("mimetype")).and_then(Value::as_str) {
        a.insert("mimetype".into(), json!(m));
    }
    if let Some(n) = info.and_then(|i| i.get("size")).and_then(Value::as_u64) {
        a.insert("size".into(), json!(n));
    }
    Some(Value::Object(a))
}

/// Extract the content-derived part of [`MatrixMeta`] (mentions,
/// formatted_body, in_reply_to, thread_root, replaces) from raw event
/// `content`. The caller fills in `sender_display_name`/`joined_members`
/// from room state.
pub fn matrix_meta_from_content(content: &Value) -> MatrixMeta {
    let mentions = content
        .get("m.mentions")
        .and_then(|m| m.get("user_ids"))
        .and_then(Value::as_array)
        .map(|ids| {
            ids.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let formatted_body = if content.get(ENVELOPE_KEY).is_none()
        && content.get("format").and_then(Value::as_str) == Some("org.matrix.custom.html")
    {
        content
            .get("formatted_body")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    } else {
        None
    };
    let in_reply_to = content
        .get("m.relates_to")
        .filter(|r| r.get("is_falling_back").and_then(Value::as_bool) != Some(true))
        .and_then(|r| r.get("m.in_reply_to"))
        .and_then(|r| r.get("event_id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    MatrixMeta {
        mentions,
        formatted_body,
        in_reply_to,
        thread_root: thread_root_from_content(content).map(str::to_owned),
        replaces: correction_target(content),
        sender_display_name: None,
        joined_members: None,
        attachment: attachment_from_content(content),
    }
}

/// Build the `m.relates_to` value for §2's native `m.thread` relation:
/// `root_event_id` is the task's thread root, `latest_event_id` is the most
/// recent event in that thread (used for the `is_falling_back` rich-reply
/// fallback so non-threading clients still see a sane reply chain).
pub fn thread_relation(root_event_id: &str, latest_event_id: &str) -> Value {
    json!({
        "rel_type": "m.thread",
        "event_id": root_event_id,
        "is_falling_back": true,
        "m.in_reply_to": { "event_id": latest_event_id },
    })
}

/// Extract an envelope from decrypted event JSON, or synthesize one for a
/// human message (§5). `personas` is the local allowlist used to resolve a
/// leading `@persona` token (§5.1).
///
/// Version is gated **explicitly** (§7.2, §9): when the event carries an
/// envelope whose `v` is not [`SUPPORTED_VERSION`], this returns
/// [`Inbound::UnsupportedVersion`] rather than guess-parsing it or falling back
/// to human-message synthesis. Guessing would let a future `v: 2` envelope be
/// dispatched as though the daemon user were a human speaker.
///
/// [`Inbound::Envelope`] records how the recipient was determined. Only human
/// messages can also yield an unknown persona token for the visible §5.1 ack.
///
/// `thread_agent` is the persona the caller has already resolved (from its
/// own thread-tracking state) as "the agent for the thread this event
/// belongs to" — `None` when the event isn't part of any tracked thread.
/// Only consulted for human-message synthesis (§5.2); ignored for events that
/// already carry an envelope. For a human's edit (§5.4) the caller passes
/// where the event it replaces went instead (`"*"` for a broadcast): a
/// correction is addressed like the message it corrects, not by whichever
/// agent the thread answers to now.
pub fn from_event_json(
    content: &Value,
    sender: &str,
    personas: &[String],
    thread_agent: Option<&str>,
) -> Inbound {
    if let Some(raw) = content.get(ENVELOPE_KEY) {
        // Read `v` before attempting to interpret the rest. An envelope with a
        // present-but-unsupported integer `v` is never guess-parsed and never
        // treated as a human message — the envelope key can only come from
        // another daemon, never from Element (§5).
        if let Some(v) = raw.get("v").and_then(Value::as_u64) {
            if v != u64::from(SUPPORTED_VERSION) {
                return Inbound::UnsupportedVersion(v);
            }
        }
        // Supported version (or a malformed envelope with no integer `v`):
        // best-effort parse. A well-formed v1 envelope returns here; anything
        // else falls through to human synthesis, preserving prior behavior.
        // Read from `raw` where it is (#479): the envelope owns everything
        // it keeps, so a clone of the tree would only be made to be consumed.
        if let Ok(mut env) = Envelope::deserialize(raw) {
            // §9: a `type` this build doesn't know is a version skew, not a
            // protocol violation — degrade it to `chat` (#95) so the message
            // still reaches the mailbox. `meta` goes with it: `meta` is only
            // ever defined for `completion` (§4a), so whatever it carried
            // belonged to the type just discarded and must not be handed
            // downstream under `chat`.
            if degrade_unknown_type(&env.kind, "received") != env.kind {
                env.kind = "chat".to_owned();
                env.meta = None;
            }
            // §4a: a `completion` envelope whose `meta` is absent or fails
            // strict `completion-v1` validation is **degraded to `chat`** (the
            // §9 unknown-type rule) so it can never be mistaken for a
            // feed-eligible completion downstream (#30). The prose `body` is
            // untouched, so the human still reads exactly what was sent.
            if env.kind == "completion" {
                let valid = env
                    .meta
                    .as_ref()
                    .is_some_and(|m| validate_completion_meta(m).is_ok());
                if !valid {
                    env.kind = "chat".to_owned();
                    env.meta = None;
                }
            }
            return Inbound::Envelope {
                env,
                unknown_persona: None,
                addressing: Addressing::Carried,
            };
        }
    }
    let body = content
        .get("body")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let (env, unknown_persona, addressing) =
        synthesize_for_human(sender, body, personas, thread_agent);
    Inbound::Envelope {
        env,
        unknown_persona,
        addressing,
    }
}

/// §5 synthesis, in priority order: §5.1 explicit `@token` address, §5.2
/// thread reply (routes to `thread_agent` with no token needed), §5.3
/// unaddressed broadcast.
fn synthesize_for_human(
    sender: &str,
    body: &str,
    personas: &[String],
    thread_agent: Option<&str>,
) -> (Envelope, Option<String>, Addressing) {
    if let Some(rest) = body.strip_prefix('@') {
        let token: String = rest
            .chars()
            .take_while(|c| !c.is_whitespace() && *c != ':' && *c != ',')
            .collect();
        if !token.is_empty() {
            let normalized = token.replace('-', "_");
            if personas.iter().any(|p| p == &normalized) {
                let stripped = rest[token.len()..].trim_start_matches([':', ',']).trim();
                return (
                    Envelope::new(sender, normalized, "chat", stripped),
                    None,
                    Addressing::HumanExplicit,
                );
            }
            // §5.1: "a typo addresses nobody" — falls through to the §5.3
            // broadcast below, but the caller must be told so it can post
            // the visible ack the spec mandates instead of misdelivering
            // silently.
            return (
                broadcast(sender, body),
                Some(token),
                Addressing::HumanExplicit,
            );
        }
    }
    // §5.2 — no explicit token, but the message is inside a thread the
    // caller has already resolved to an agent: route there, no token
    // required. This is the majority of follow-up traffic — the whole point
    // is the token only has to be typed once per task.
    if let Some(agent) = thread_agent {
        return (
            Envelope::new(sender, agent, "chat", body),
            None,
            Addressing::HumanImplicit,
        );
    }
    // §5.3 — unaddressed human message: broadcast, wakes no one.
    (broadcast(sender, body), None, Addressing::HumanImplicit)
}

fn broadcast(sender: &str, body: &str) -> Envelope {
    Envelope::new(sender, "*", "chat", body)
}

/// §5.1: the visible ack the daemon posts when a human's leading `@token`
/// didn't resolve to any locally-known persona — naming the typo'd token and
/// listing the known personas, so the misdirected message is never silent.
pub fn unknown_persona_ack(to: &str, token: &str, personas: &[String]) -> Envelope {
    let known = if personas.is_empty() {
        "(none configured)".to_owned()
    } else {
        personas
            .iter()
            .map(|p| p.replace('_', "-"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    Envelope::new(
        DAEMON_PERSONA,
        to,
        "ack",
        format!("Unknown persona \"@{token}\" — known personas: {known}"),
    )
}

/// Appends `s` to `html` as the content of a text node. Quotes stay literal,
/// so this must not be used for an attribute value.
fn push_html_escaped(s: &str, html: &mut String) {
    let mut rest = s;
    while let Some(at) = rest.find(['&', '<', '>']) {
        html.push_str(&rest[..at]);
        html.push_str(match rest.as_bytes()[at] {
            b'&' => "&amp;",
            b'<' => "&lt;",
            _ => "&gt;",
        });
        rest = &rest[at + 1..];
    }
    html.push_str(rest);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{element_edit, envelope as env};

    fn personas() -> Vec<String> {
        vec!["research_agent".to_owned(), "writer_agent".to_owned()]
    }

    fn envelope_content(v: u64) -> Value {
        json!({
            "msgtype": "m.text",
            "body": "writer-agent → research-agent · handoff\nconfirm sources",
            ENVELOPE_KEY: {
                "v": v,
                "from": "writer_agent",
                "to": "research_agent",
                "type": "handoff",
                "body": "confirm sources",
            }
        })
    }

    #[test]
    fn supported_version_parses_to_envelope() {
        let content = envelope_content(u64::from(SUPPORTED_VERSION));
        match from_event_json(&content, "@robb:safehouse.local", &personas(), None) {
            Inbound::Envelope {
                env,
                unknown_persona,
                addressing: Addressing::Carried,
            } => {
                assert_eq!(env.v, SUPPORTED_VERSION);
                assert_eq!(env.from, "writer_agent");
                assert_eq!(env.to, "research_agent");
                assert_eq!(env.kind, "handoff");
                assert_eq!(env.body, "confirm sources");
                assert!(unknown_persona.is_none());
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    #[test]
    fn future_version_is_not_dispatched() {
        // Regression for #6: a well-formed-but-future envelope must NOT be
        // guess-parsed or synthesized as a human message — it is gated on `v`.
        let content = envelope_content(2);
        match from_event_json(&content, "@robb:safehouse.local", &personas(), None) {
            Inbound::UnsupportedVersion(v) => assert_eq!(v, 2),
            other => panic!("expected UnsupportedVersion(2), got {other:?}"),
        }
    }

    #[test]
    fn large_future_version_preserved_without_truncation() {
        let big = u64::from(u32::MAX) + 5;
        let content = envelope_content(big);
        match from_event_json(&content, "@robb:safehouse.local", &personas(), None) {
            Inbound::UnsupportedVersion(v) => assert_eq!(v, big),
            other => panic!("expected UnsupportedVersion({big}), got {other:?}"),
        }
    }

    #[test]
    fn addressed_human_message_synthesizes_envelope() {
        let content =
            json!({ "msgtype": "m.text", "body": "@research-agent confirm the source list" });
        match from_event_json(&content, "@robb:safehouse.local", &personas(), None) {
            Inbound::Envelope {
                env,
                unknown_persona,
                addressing: Addressing::HumanExplicit,
            } => {
                assert_eq!(env.v, SUPPORTED_VERSION);
                assert_eq!(env.from, "@robb:safehouse.local");
                assert_eq!(env.to, "research_agent");
                assert_eq!(env.kind, "chat");
                assert_eq!(env.body, "confirm the source list");
                assert!(unknown_persona.is_none());
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    #[test]
    fn unaddressed_human_message_broadcasts() {
        let content = json!({ "msgtype": "m.text", "body": "hmm, the timeline looks off" });
        match from_event_json(&content, "@robb:safehouse.local", &personas(), None) {
            Inbound::Envelope {
                env,
                unknown_persona,
                addressing: Addressing::HumanImplicit,
            } => {
                assert_eq!(env.to, "*");
                assert_eq!(env.kind, "chat");
                assert_eq!(env.body, "hmm, the timeline looks off");
                assert!(unknown_persona.is_none());
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    // ---- valid_persona -------------------------------------------------

    #[test]
    fn valid_persona_accepts_lowercase_digits_underscore() {
        assert!(valid_persona("writer_agent"));
        assert!(valid_persona("agent1"));
        assert!(valid_persona("a"));
        assert!(valid_persona("a_b_c_123"));
    }

    #[test]
    fn valid_persona_rejects_empty() {
        assert!(!valid_persona(""));
    }

    #[test]
    fn valid_persona_rejects_too_long() {
        let ok = "a".repeat(64);
        let too_long = "a".repeat(65);
        assert!(valid_persona(&ok));
        assert!(!valid_persona(&too_long));
    }

    #[test]
    fn valid_persona_rejects_uppercase() {
        assert!(!valid_persona("Writer_Agent"));
    }

    #[test]
    fn valid_persona_rejects_hyphen() {
        // Hyphens are only a rendering convenience (§8); the wire form is
        // always underscored, so a hyphenated persona is invalid.
        assert!(!valid_persona("writer-agent"));
    }

    #[test]
    fn valid_persona_rejects_whitespace_and_symbols() {
        assert!(!valid_persona("writer agent"));
        assert!(!valid_persona("writer.agent"));
        assert!(!valid_persona("@writer_agent"));
    }

    // ---- render ----------------------------------------------------------

    #[test]
    fn render_chat_omits_type_suffix() {
        let (plain, html) = render(&env("writer_agent", "research_agent", "chat", "hi"));
        assert_eq!(plain, "writer-agent → research-agent\nhi");
        assert_eq!(html, "<b>writer-agent → research-agent</b><br/><p>hi</p>");
    }

    #[test]
    fn render_non_chat_includes_type_suffix() {
        let (plain, html) = render(&env("writer_agent", "research_agent", "handoff", "go"));
        assert_eq!(plain, "writer-agent → research-agent · handoff\ngo");
        assert_eq!(
            html,
            "<b>writer-agent → research-agent</b> · <i>handoff</i><br/><p>go</p>"
        );
    }

    #[test]
    fn render_body_markdown_to_html() {
        // Agents answer in Markdown; escaping it flat lost every line break
        // and showed **bold** literally in Element.
        let body = "Hi **there**.\n\n- one\n- two\n\nSee `safehoused`.";
        let (plain, html) = render(&env("bot", "@a:x", "chat", body));
        assert!(
            plain.ends_with(body),
            "plain body stays the Markdown source"
        );
        assert!(html.contains("<strong>there</strong>"), "{html}");
        assert!(
            html.contains("<ul>\n<li>one</li>\n<li>two</li>\n</ul>"),
            "{html}"
        );
        assert!(html.contains("<code>safehoused</code>"), "{html}");
    }

    #[test]
    fn render_never_passes_raw_html_through() {
        // A body can carry text an agent read from anywhere: markup in it must
        // reach the room escaped, never live.
        let body = "<script>alert(1)</script> and <a href=\"https://evil\">x</a>";
        let (_, html) = render(&env("bot", "@a:x", "chat", body));
        assert!(!html.contains("<script>"), "{html}");
        assert!(!html.contains("<a href"), "{html}");
        assert!(html.contains("&lt;script&gt;"), "{html}");
    }

    // ---- #227 — data-mx-color wrappers ------------------------------------

    /// (plain body without the header line, html body without the header).
    fn render_colored(body: &str) -> (String, String) {
        let (plain, html) = render(&env("bot", "@a:x", "chat", body));
        let plain = plain.split_once('\n').expect("header line").1.to_owned();
        let html = html
            .strip_prefix("<b>bot → @a:x</b><br/>")
            .expect("header")
            .to_owned();
        (plain, html)
    }

    #[test]
    fn color_font_wrapper_passes_through() {
        let (plain, html) = render_colored("<font data-mx-color=\"#21918c\">●</font> building");
        assert_eq!(
            html,
            "<p><font data-mx-color=\"#21918c\">●</font> building</p>"
        );
        assert_eq!(plain, "● building");
    }

    #[test]
    fn color_span_wrapper_passes_through() {
        let (plain, html) = render_colored("<span data-mx-color=\"#21918c\">●</span> building");
        assert_eq!(
            html,
            "<p><span data-mx-color=\"#21918c\">●</span> building</p>"
        );
        assert_eq!(plain, "● building");
    }

    #[test]
    fn color_accepts_mixed_case_hex_single_quotes_and_spacing() {
        for (body, want) in [
            (
                "<span data-mx-color=\"#AbCdEf\">x</span>",
                "<p><span data-mx-color=\"#AbCdEf\">x</span></p>",
            ),
            // Single quotes and extra whitespace are normalized away by
            // reconstruction.
            (
                "<span data-mx-color='#abcdef'>x</span>",
                "<p><span data-mx-color=\"#abcdef\">x</span></p>",
            ),
            (
                "<span  \tdata-mx-color=\"#ABCDEF\" \t>x</span \t>",
                "<p><span data-mx-color=\"#ABCDEF\">x</span></p>",
            ),
        ] {
            let (plain, html) = render_colored(body);
            assert_eq!(html, want, "{body}");
            assert_eq!(plain, "x", "{body}");
        }
    }

    #[test]
    fn color_adjacent_wrappers() {
        let body =
            "<span data-mx-color=\"#440154\">●</span><font data-mx-color=\"#fde725\">●</font>";
        let (plain, html) = render_colored(body);
        assert_eq!(
            html,
            "<p><span data-mx-color=\"#440154\">●</span><font data-mx-color=\"#fde725\">●</font></p>"
        );
        assert_eq!(plain, "●●");
    }

    #[test]
    fn color_nested_wrappers_keep_their_nesting() {
        let body =
            "<span data-mx-color=\"#111111\">a <span data-mx-color=\"#222222\">b</span> c</span>";
        let (plain, html) = render_colored(body);
        assert_eq!(
            html,
            "<p><span data-mx-color=\"#111111\">a <span data-mx-color=\"#222222\">b</span> c</span></p>"
        );
        assert_eq!(plain, "a b c");
    }

    #[test]
    fn color_wrapper_preserves_literal_inner_tags() {
        for name in ["span", "font"] {
            let outer = format!("<{name} data-mx-color=\"#21918c\">");
            let uppercase = name.to_ascii_uppercase();
            let with_attr = format!("{name} class=note");
            let with_color = format!("{name} data-mx-color='#123456'");
            for (inner, closer) in [
                (name, name),
                (with_attr.as_str(), name),
                (uppercase.as_str(), name),
                (name, uppercase.as_str()),
                (with_color.as_str(), uppercase.as_str()),
            ] {
                let body = format!("{outer}A<{inner}>B</{closer}>C</{name}>");
                let (plain, html) = render_colored(&body);
                assert_eq!(plain, format!("A<{inner}>B</{closer}>C"), "{body}");
                assert_eq!(
                    html,
                    format!("<p>{outer}A&lt;{inner}&gt;B&lt;/{closer}&gt;C</{name}></p>"),
                    "{body}"
                );
            }

            let (plain, html) = render_colored(&format!("{outer}A<{name}/>B</{name}>"));
            assert_eq!(plain, format!("A<{name}/>B"));
            assert_eq!(html, format!("<p>{outer}A&lt;{name}/&gt;B</{name}></p>"));
        }
    }

    #[test]
    fn color_rejects_other_or_extra_attributes() {
        for body in [
            "<span style=\"color:red\">x</span>",
            "<span onclick=\"alert(1)\">x</span>",
            "<span href=\"https://evil\">x</span>",
            "<span data-mx-color=\"#21918c\" style=\"color:red\">x</span>",
            "<span style=\"color:red\" data-mx-color=\"#21918c\">x</span>",
            "<span data-mx-color=\"#21918c\" onclick=\"alert(1)\">x</span>",
            "<span data-mx-color=\"#21918c\" data-mx-color=\"#000000\">x</span>",
            "<span data-mx-bg-color=\"#21918c\">x</span>",
            "<span DATA-MX-COLOR=\"#21918c\">x</span>",
            "<span>x</span>",
        ] {
            let (plain, html) = render_colored(body);
            assert!(!html.contains("<span"), "{body} -> {html}");
            assert!(!html.contains("</span>"), "{body} -> {html}");
            assert!(html.contains("&lt;span"), "{body} -> {html}");
            assert!(html.contains("&lt;/span&gt;"), "{body} -> {html}");
            assert_eq!(plain, body, "plain keeps the literal source");
        }
    }

    #[test]
    fn color_rejects_bad_values() {
        for value in [
            "\"#21918\"",        // short
            "\"#21918cc\"",      // long
            "\"#21918g\"",       // non-hex
            "\"21918c\"",        // no '#'
            "\"red\"",           // named colour
            "\"#abc\"",          // CSS shorthand
            "\"&#35;21918c\"",   // entity-encoded '#'
            "\"#21918c&quot;\"", // entity-encoded quote trick
            "\"#21918c\"\"",     // stray quote
            "#21918c",           // unquoted
            "\"#21918c'",        // mismatched quotes
            "\" #21918c\"",      // padded value
            "\"#21918c\"/",      // self-closing
        ] {
            let body = format!("<font data-mx-color={value}>x</font> after");
            let (plain, html) = render_colored(&body);
            assert!(!html.contains("<font"), "{body} -> {html}");
            assert!(!html.contains("</font>"), "{body} -> {html}");
            assert_eq!(plain, body);
        }
    }

    #[test]
    fn color_other_raw_tags_still_escaped() {
        let body = "<b>x</b> <div data-mx-color=\"#21918c\">y</div> <img src=x onerror=alert(1)>";
        let (plain, html) = render_colored(body);
        assert!(!html.contains("<b>"), "{html}");
        assert!(!html.contains("<div"), "{html}");
        assert!(!html.contains("<img"), "{html}");
        assert_eq!(plain, body);
    }

    #[test]
    fn color_unclosed_tag_stays_escaped_and_does_not_bleed() {
        let body = "<span data-mx-color=\"#21918c\">teal forever";
        let (plain, html) = render_colored(body);
        assert_eq!(
            html,
            "<p>&lt;span data-mx-color=\"#21918c\"&gt;teal forever</p>"
        );
        assert_eq!(plain, body);
    }

    #[test]
    fn color_stray_closer_stays_escaped() {
        let (plain, html) = render_colored("x</span>");
        assert_eq!(html, "<p>x&lt;/span&gt;</p>");
        assert_eq!(plain, "x</span>");
    }

    #[test]
    fn color_mismatched_closer_stays_escaped() {
        // `</font>` cannot close a `span`; the span is left unclosed, so
        // both stay literal.
        let body = "<span data-mx-color=\"#21918c\">x</font> y";
        let (plain, html) = render_colored(body);
        assert!(!html.contains("<span"), "{html}");
        assert!(!html.contains("</font>"), "{html}");
        assert_eq!(plain, body);

        // A mismatched closer inside a valid pair stays literal; the pair
        // itself is still accepted.
        let body = "<span data-mx-color=\"#21918c\">x</font>y</span>";
        let (plain, html) = render_colored(body);
        assert_eq!(
            html,
            "<p><span data-mx-color=\"#21918c\">x&lt;/font&gt;y</span></p>"
        );
        assert_eq!(plain, "x</font>y");
    }

    #[test]
    fn color_crossed_wrappers_never_produce_misnested_html() {
        let body =
            "<span data-mx-color=\"#111111\"><font data-mx-color=\"#222222\">x</span></font>";
        let (_, html) = render_colored(body);
        // Only the inner font pairs; the span and its closer stay literal.
        assert_eq!(
            html,
            "<p>&lt;span data-mx-color=\"#111111\"&gt;<font data-mx-color=\"#222222\">x&lt;/span&gt;</font></p>"
        );
    }

    #[test]
    fn color_does_not_pair_across_markdown_containers() {
        // Opener inside **bold**, closer outside: pairing would mis-nest
        // `<strong><span></strong></span>`, so both stay literal.
        let body = "**<span data-mx-color=\"#21918c\">a** b</span>";
        let (_, html) = render_colored(body);
        assert!(!html.contains("<span"), "{html}");
        assert!(!html.contains("</span>"), "{html}");

        // Across paragraphs: neither leaks colour into the next block.
        let body = "<span data-mx-color=\"#21918c\">a\n\nb</span>";
        let (_, html) = render_colored(body);
        assert!(!html.contains("<span"), "{html}");
        assert!(!html.contains("</span>"), "{html}");
    }

    #[test]
    fn color_block_level_html_stays_escaped() {
        // The tag starts an HTML block at the beginning of the body.
        let body = "<span data-mx-color=\"#21918c\">\nx\n</span>";
        let (plain, html) = render_colored(body);
        assert!(!html.contains("<span"), "{html}");
        assert!(!html.contains("</span>"), "{html}");
        assert_eq!(plain, body);
    }

    #[test]
    fn color_tag_on_its_own_line_in_a_paragraph_is_inline() {
        let body = "intro\n<span data-mx-color=\"#21918c\">\nx\n</span>";
        let (plain, html) = render_colored(body);
        assert_eq!(plain, "intro\n\nx\n");
        assert_eq!(html, format!("<p>{body}</p>"));
    }

    #[test]
    fn color_wrapper_around_markdown_inside_container() {
        let body =
            "- <span data-mx-color=\"#21918c\">**building**</span> [#1](https://x.example/1)";
        let (plain, html) = render_colored(body);
        assert!(
            html.contains(
                "<li><span data-mx-color=\"#21918c\"><strong>building</strong></span> <a href=\"https://x.example/1\">#1</a></li>"
            ),
            "{html}"
        );
        assert_eq!(plain, "- **building** [#1](https://x.example/1)");
    }

    #[test]
    fn color_tags_in_code_stay_literal() {
        let body = "`<span data-mx-color=\"#21918c\">x</span>`\n\n```\n<font data-mx-color=\"#21918c\">y</font>\n```";
        let (plain, html) = render_colored(body);
        assert!(!html.contains("<span"), "{html}");
        assert!(!html.contains("<font"), "{html}");
        assert!(
            html.contains("<code>&lt;span data-mx-color=\"#21918c\"&gt;x&lt;/span&gt;</code>"),
            "{html}"
        );
        assert!(
            html.contains("&lt;font data-mx-color=\"#21918c\"&gt;y&lt;/font&gt;"),
            "{html}"
        );
        assert_eq!(plain, body);
    }

    #[test]
    fn color_does_not_touch_header_or_envelope_body() {
        let body = "<span data-mx-color=\"#21918c\">●</span> ok";
        let e = env("writer_agent", "research_agent", "status", body);
        let (plain, html) = render(&e);
        assert_eq!(plain, "writer-agent → research-agent · status\n● ok");
        assert!(
            html.starts_with("<b>writer-agent → research-agent</b> · <i>status</i><br/><p><span"),
            "{html}"
        );
        // The structured payload keeps the original source, tags included.
        let content = to_event_content(&e, None);
        assert_eq!(content["org.safehouse.envelope"]["body"], body);
        assert_eq!(content["body"], plain);
        assert_eq!(content["formatted_body"], html);
    }

    #[test]
    fn color_in_send_image_caption() {
        let (plain, html) = render_parts(
            "writer_agent",
            Some("@alice:x"),
            "image",
            Some("<span data-mx-color=\"#21918c\">●</span> <span style=\"x\">no</span>"),
        );
        assert!(
            html.ends_with(
                "<p><span data-mx-color=\"#21918c\">●</span> &lt;span style=\"x\"&gt;no&lt;/span&gt;</p>"
            ),
            "{html}"
        );
        assert!(
            plain.ends_with("\n● <span style=\"x\">no</span>"),
            "{plain}"
        );
    }

    #[test]
    fn parse_color_tag_unit() {
        use ColorTagName::*;
        assert_eq!(
            parse_color_tag("<span data-mx-color=\"#00ff00\">"),
            Some(ColorTag::Open(Span, Some("#00ff00")))
        );
        assert_eq!(
            parse_color_tag("</font>"),
            Some(ColorTag::Close {
                name: Font,
                allowed: true
            })
        );
        assert_eq!(
            parse_color_tag("<SPAN data-mx-color=\"#00ff00\">"),
            Some(ColorTag::Open(Span, None))
        );
        assert_eq!(parse_color_tag("</ span>"), None);
        assert_eq!(parse_color_tag("<span data-mx-color=\"#00ff00\"/>"), None);
        assert_eq!(
            parse_color_tag("<span data-mx-color = \"#00ff00\">"),
            Some(ColorTag::Open(Span, None))
        );
        assert_eq!(parse_color_tag("<spanx data-mx-color=\"#00ff00\">"), None);
    }

    // ---- #212 — Markdown link/image URL-scheme allowlist ------------------

    #[test]
    fn render_strips_javascript_link_to_text() {
        let body = "[a](javascript:alert(1))";
        let (_, html) = render(&env("bot", "@a:x", "chat", body));
        assert!(!html.contains("<a "), "{html}");
        assert!(!html.contains("javascript:"), "{html}");
        assert!(html.contains(">a<") || html.contains("<p>a</p>"), "{html}");
    }

    #[test]
    fn render_strips_image_tracker_to_alt_text() {
        let body = "![](https://tracker.example/p.gif)";
        let (_, html) = render(&env("bot", "@a:x", "chat", body));
        assert!(!html.contains("<img"), "{html}");
    }

    #[test]
    fn render_image_with_allowed_scheme_becomes_link_not_img() {
        let body = "![a cat](https://example.com/cat.png)";
        let (_, html) = render(&env("bot", "@a:x", "chat", body));
        assert!(!html.contains("<img"), "{html}");
        assert!(
            html.contains("<a href=\"https://example.com/cat.png\">a cat</a>"),
            "{html}"
        );
    }

    #[test]
    fn render_image_with_disallowed_scheme_becomes_alt_text() {
        let body = "![tracked](javascript:alert(1))";
        let (_, html) = render(&env("bot", "@a:x", "chat", body));
        assert!(!html.contains("<img"), "{html}");
        assert!(!html.contains("<a "), "{html}");
        assert!(!html.contains("javascript:"), "{html}");
        assert!(html.contains("tracked"), "{html}");
    }

    #[test]
    fn render_keeps_https_http_mailto_links() {
        for (body, want_href) in [
            (
                "[x](https://example.com/a)",
                "<a href=\"https://example.com/a\">x</a>",
            ),
            (
                "[x](http://example.com/a)",
                "<a href=\"http://example.com/a\">x</a>",
            ),
            (
                "[x](mailto:a@example.com)",
                "<a href=\"mailto:a@example.com\">x</a>",
            ),
        ] {
            let (_, html) = render(&env("bot", "@a:x", "chat", body));
            assert!(html.contains(want_href), "{body} -> {html}");
        }
    }

    #[test]
    fn render_keeps_matrix_scheme_link() {
        let body = "[room](matrix:r/room:example.org)";
        let (_, html) = render(&env("bot", "@a:x", "chat", body));
        assert!(
            html.contains("<a href=\"matrix:r/room:example.org\">room</a>"),
            "{html}"
        );
    }

    #[test]
    fn render_keeps_email_autolink() {
        let body = "<a@example.com>";
        let (_, html) = render(&env("bot", "@a:x", "chat", body));
        assert!(html.contains("<a href=\"mailto:a@example.com\">"), "{html}");
    }

    #[test]
    fn render_strips_protocol_relative_link() {
        // No scheme at all (protocol-relative) — deny by default, same as any
        // other unrecognized/missing scheme.
        let body = "[x](//evil.example/a)";
        let (_, html) = render(&env("bot", "@a:x", "chat", body));
        assert!(!html.contains("<a "), "{html}");
        assert!(html.contains('x'), "{html}");
    }

    #[test]
    fn render_strips_link_with_control_char_obfuscated_scheme() {
        // "ja\tvascript:" with an embedded tab is still recognized as the
        // `javascript` scheme and stripped, mirroring browser URL-parser
        // leniency.
        let body = "[a](ja\tvascript:alert(1))";
        let (_, html) = render(&env("bot", "@a:x", "chat", body));
        assert!(!html.contains("<a "), "{html}");
    }

    #[test]
    fn render_scheme_match_is_case_insensitive() {
        let body = "[a](JavaScript:alert(1))";
        let (_, html) = render(&env("bot", "@a:x", "chat", body));
        assert!(!html.contains("<a "), "{html}");

        let body_ok = "[a](HTTPS://example.com)";
        let (_, html_ok) = render(&env("bot", "@a:x", "chat", body_ok));
        assert!(
            html_ok.contains("<a href=\"HTTPS://example.com\">a</a>"),
            "{html_ok}"
        );
    }

    #[test]
    fn render_judges_the_scheme_of_a_bracketed_destination_as_written() {
        // A `<…>` destination may hold a space or a tab, which a bare one
        // cannot, so the scheme check sees them. A kept link keeps the
        // destination it was written with: the check rewrites nothing.
        for (body, html_body) in [
            ("[a](<ja\tvascript:alert(1)>)", "<p>a</p>"),
            ("[a](< JaVaScRiPt:alert(1)>)", "<p>a</p>"),
            ("[a](<https ://example.org/>)", "<p>a</p>"),
            (
                "[a](< Ht\ttPs://example.org/>)",
                "<p><a href=\"%20Ht%09tPs://example.org/\">a</a></p>",
            ),
        ] {
            let (_, html) = render(&env("bot", "@a:x", "chat", body));
            assert_eq!(
                html,
                format!("<b>bot → @a:x</b><br/>{html_body}"),
                "{body:?}"
            );
        }
    }

    #[test]
    fn scheme_allowed_judges_the_prefix_before_the_first_colon() {
        // #573: the scheme is compared in place, with no copy of the URL.
        for url in [
            "http:x",
            "https://example.org/",
            "mailto:a@example.org",
            "matrix:r/room:example.org",
            // Case, leading C0 controls, DEL and space, and a tab or line
            // break anywhere in the scheme are all ignored. What follows the
            // colon is never looked at.
            "\u{7f} \tHt\rt\nPs://example.org/α",
            "\u{0}\u{1f} MATRIX:u/a:example.org",
            "https:",
            "https:x \u{7f}",
        ] {
            assert!(scheme_allowed(url), "{url:?}");
        }
        for url in [
            "",
            ":",
            ":x",
            // No colon, so no scheme.
            "https",
            "//example.org/https:",
            // A space before the colon is part of the prefix, not padding.
            "https :x",
            "ht tps:x",
            // An allowed name is not a prefix match.
            "https2:x",
            "xhttps:x",
            "x:https:",
            // Only tab and line breaks are ignored inside a scheme.
            "http\u{0}s:x",
            "https\u{7f}:x",
            // Only ASCII is trimmed or case-folded: U+00A0 is not padding and
            // U+017F is not an `s`.
            "\u{a0}https:x",
            "http\u{17f}:x",
            "javascript:alert(1)",
            "java\tscript:alert(1)",
            "\u{0}javascript:alert(1)",
        ] {
            assert!(!scheme_allowed(url), "{url:?}");
        }
    }

    #[test]
    fn scheme_allowed_ignores_only_padding_and_line_breaks_around_a_scheme() {
        // One ASCII character inserted at every position of every allowed
        // name, in both cases. The name survives a tab or line break anywhere
        // and a C0 control, DEL or space before it. Anything else has to
        // leave the prefix spelling an allowed name outright, as an `s` after
        // `http` does, or a colon after the `http` of `https`.
        for name in ALLOWED_URL_SCHEMES {
            for name in [name.to_owned(), name.to_ascii_uppercase()] {
                for at in 0..=name.len() {
                    for c in (0u8..128).map(char::from) {
                        let url = format!("{}{c}{}:x", &name[..at], &name[at..]);
                        let ignored = matches!(c, '\t' | '\n' | '\r')
                            || (at == 0 && (c.is_ascii_control() || c == ' '));
                        let prefix = url.split(':').next().unwrap().to_ascii_lowercase();
                        let spelled = ALLOWED_URL_SCHEMES.contains(&prefix.as_str());
                        assert_eq!(scheme_allowed(&url), ignored || spelled, "{url:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn allowed_url_schemes_are_lowercase_rfc3986_schemes() {
        // `scheme_allowed` lowercases the URL's prefix, never the entry, and
        // leaves the scheme grammar to the entries themselves.
        for scheme in ALLOWED_URL_SCHEMES {
            let mut bytes = scheme.bytes();
            assert!(
                bytes.next().is_some_and(|b| b.is_ascii_lowercase()),
                "{scheme:?}"
            );
            assert!(
                bytes.all(|b| b.is_ascii_lowercase()
                    || b.is_ascii_digit()
                    || matches!(b, b'+' | b'-' | b'.')),
                "{scheme:?}"
            );
        }
    }

    #[test]
    fn render_nested_link_and_image_close_only_their_own_tag() {
        // #471: the link filter sees one event at a time. The end of a dropped
        // image must not close the kept link around it, and an image that
        // became a link still closes inside a dropped link.
        let literal =
            "[<span>![logo](img/logo.png)</span> docs](https://example.org/docs) then more";
        let with_code = format!("{literal} `data-mx-color=`");
        for (body, plain_body, html_body) in [
            (
                // Without a colour attribute the streamed span stays escaped.
                literal,
                literal,
                "<p><a href=\"https://example.org/docs\">&lt;span&gt;logo&lt;/span&gt; docs</a> then more</p>",
            ),
            (
                // The code span triggers pairing but authorizes no markup.
                with_code.as_str(),
                with_code.as_str(),
                "<p><a href=\"https://example.org/docs\">&lt;span&gt;logo&lt;/span&gt; docs</a> then more <code>data-mx-color=</code></p>",
            ),
            (
                // Relative image inside an HTTPS link.
                "[<span data-mx-color=\"#21918c\">![logo](img/logo.png)</span> docs](https://example.org/docs) then more",
                "[![logo](img/logo.png) docs](https://example.org/docs) then more",
                "<p><a href=\"https://example.org/docs\"><span data-mx-color=\"#21918c\">logo</span> docs</a> then more</p>",
            ),
            (
                // HTTPS image inside a relative link.
                "[<span data-mx-color=\"#21918c\">![logo](https://example.org/logo.png)</span> docs](docs/index.md) then more",
                "[![logo](https://example.org/logo.png) docs](docs/index.md) then more",
                "<p><span data-mx-color=\"#21918c\"><a href=\"https://example.org/logo.png\">logo</a></span> docs then more</p>",
            ),
        ] {
            let e = env("bot", "@a:x", "chat", body);
            let (plain, html) = render(&e);
            assert_eq!(plain, format!("bot → @a:x\n{plain_body}"), "{body}");
            assert_eq!(
                html,
                format!("<b>bot → @a:x</b><br/>{html_body}"),
                "{body}"
            );
            // The structured payload keeps the original source.
            let content = to_event_content(&e, None);
            assert_eq!(content["org.safehouse.envelope"]["body"], body);
            assert_eq!(content["body"], plain);
            assert_eq!(content["formatted_body"], html);
        }
    }

    #[test]
    fn sanitize_links_in_send_image_caption() {
        // #212: send_image captions route through the same `render` path —
        // a malicious caption must be sanitized exactly like a chat body.
        let (_, html) = render_parts(
            "writer_agent",
            Some("@alice:x"),
            "image",
            Some("see [this](javascript:alert(1))"),
        );
        assert!(!html.contains("<a "), "{html}");
        assert!(!html.contains("javascript:"), "{html}");
    }

    #[test]
    fn render_hyphenates_underscored_personas() {
        let (plain, _) = render(&env("writer_agent", "research_agent", "task", "x"));
        assert!(plain.starts_with("writer-agent → research-agent"));
    }

    #[test]
    fn render_broadcast_target_as_everyone() {
        let (plain, html) = render(&env("writer_agent", "*", "chat", "hi all"));
        assert!(plain.starts_with("writer-agent → everyone\n"));
        assert!(html.starts_with("<b>writer-agent → everyone</b><br/>"));
    }

    #[test]
    fn render_passes_matrix_user_ids_through_unhyphenated() {
        // A human's `from`/`to` is a full Matrix user id and must not be
        // mangled by the persona hyphenation rule.
        let (plain, _) = render(&env("@robb:safehouse.local", "writer_agent", "chat", "hi"));
        assert!(plain.starts_with("@robb:safehouse.local → writer-agent"));
    }

    #[test]
    fn render_html_escapes_body_and_type() {
        let (_, html) = render(&env(
            "writer_agent",
            "research_agent",
            "<task>",
            "a & b <tag>",
        ));
        assert!(html.contains("&lt;task&gt;"));
        assert!(html.contains("a &amp; b &lt;tag&gt;"));
        assert!(!html.contains("<tag>"));
    }

    #[test]
    fn render_plain_body_not_html_escaped() {
        let (plain, _) = render(&env(
            "writer_agent",
            "research_agent",
            "chat",
            "a & b <tag>",
        ));
        // The event `body` (plain) is not HTML — no escaping expected there.
        assert!(plain.ends_with("a & b <tag>"));
    }

    // ---- from_event_json — envelope passthrough --------------------------

    #[test]
    fn from_event_json_passes_through_explicit_envelope() {
        let content = json!({
            "msgtype": "m.text",
            "body": "irrelevant — agents read the envelope, not this",
            ENVELOPE_KEY: {
                "v": 1,
                "from": "writer_agent",
                "to": "research_agent",
                "type": "handoff",
                "task_id": "source_check",
                "body": "Need the source list confirmed."
            }
        });
        match from_event_json(&content, "@robb:safehouse.local", &[], None) {
            Inbound::Envelope {
                env,
                unknown_persona,
                ..
            } => {
                assert_eq!(env.v, 1);
                assert_eq!(env.from, "writer_agent");
                assert_eq!(env.to, "research_agent");
                assert_eq!(env.kind, "handoff");
                assert_eq!(env.task_id.as_deref(), Some("source_check"));
                assert_eq!(env.body, "Need the source list confirmed.");
                assert!(unknown_persona.is_none());
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    /// D16/D17: `wake` is advisory-only for optional external wakers, but it
    /// must round-trip through the daemon unchanged so it reaches
    /// `safehouse_check` output.
    #[test]
    fn from_event_json_preserves_the_wake_hint() {
        let content = json!({
            "msgtype": "m.text",
            "body": "irrelevant",
            ENVELOPE_KEY: {
                "v": 1,
                "from": "writer_agent",
                "to": "research_agent",
                "type": "task",
                "body": "go",
                "wake": true
            }
        });
        match from_event_json(&content, "@robb:safehouse.local", &[], None) {
            Inbound::Envelope { env, .. } => {
                assert_eq!(env.wake, Some(true));
                // And it survives round-tripping back out to event content.
                let rendered = to_event_content(&env, None);
                assert_eq!(
                    rendered[ENVELOPE_KEY]["wake"],
                    serde_json::Value::Bool(true)
                );
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    /// A human message (no wake field at all) synthesizes with `wake: None`,
    /// which must not serialize a `wake` key at all (keeps the wire format
    /// clean for the common case).
    #[test]
    fn synthesized_human_envelope_omits_wake_when_absent() {
        let content = json!({ "msgtype": "m.text", "body": "hmm" });
        match from_event_json(&content, "@robb:safehouse.local", &[], None) {
            Inbound::Envelope { env, .. } => {
                assert_eq!(env.wake, None);
                let rendered = to_event_content(&env, None);
                assert!(rendered[ENVELOPE_KEY].get("wake").is_none());
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    #[test]
    fn from_event_json_malformed_envelope_falls_back_to_synthesis() {
        // Missing required fields (`to`, `type`, `body`) — not a valid
        // Envelope, so this must fall back to human-message synthesis rather
        // than panicking or silently dropping the message.
        let content = json!({
            "body": "hmm, the timeline looks off",
            ENVELOPE_KEY: { "v": 1, "from": "someone" }
        });
        match from_event_json(&content, "@robb:safehouse.local", &[], None) {
            Inbound::Envelope {
                env,
                unknown_persona,
                addressing: Addressing::HumanImplicit,
            } => {
                assert_eq!(env.from, "@robb:safehouse.local");
                assert_eq!(env.to, "*");
                assert_eq!(env.kind, "chat");
                assert_eq!(env.body, "hmm, the timeline looks off");
                assert!(unknown_persona.is_none());
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    #[test]
    fn from_event_json_no_body_field_defaults_to_empty() {
        let content = json!({});
        match from_event_json(&content, "@robb:safehouse.local", &[], None) {
            Inbound::Envelope { env, .. } => {
                assert_eq!(env.body, "");
                assert_eq!(env.to, "*");
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    // ---- #323 — extension fields survive agent-facing delivery -----------

    /// A v1 `handoff` from a peer on a newer build: §3's logical
    /// `in_reply_to`, plus a nested extension object this build has never
    /// heard of. Its Matrix event carries a *different* native reply target.
    fn handoff_with_extensions(v: u64) -> Value {
        json!({
            "msgtype": "m.text",
            "body": "writer-agent → research-agent · handoff\nconfirm sources",
            "m.relates_to": {"m.in_reply_to": {"event_id": "$native_reply_target"}},
            ENVELOPE_KEY: {
                "v": v,
                "from": "writer_agent",
                "to": "research_agent",
                "type": "handoff",
                "task_id": "source_check",
                "in_reply_to": "request_7",
                "body": "Need the source list confirmed.",
                "x_trace": {
                    "parent": {"id": 7, "label": "nested"},
                    "tags": ["a", "b"],
                    "ok": true,
                    "none": null,
                    "ratio": 1.5,
                    "big": u64::MAX,
                }
            }
        })
    }

    /// #323: decoding keeps `in_reply_to` and the nested extension, of every
    /// JSON shape, and re-serializes to exactly what the sender wrote — so
    /// the live event, the mailbox row and the `read` row all carry them.
    #[test]
    fn from_event_json_preserves_in_reply_to_and_nested_extension() {
        let content = handoff_with_extensions(1);
        let raw = content[ENVELOPE_KEY].clone();
        match from_event_json(&content, "@safehoused-hostb:server", &personas(), None) {
            Inbound::Envelope {
                env,
                unknown_persona,
                ..
            } => {
                assert!(
                    unknown_persona.is_none(),
                    "agent traffic never yields a token"
                );
                assert_eq!(env.kind, "handoff");
                assert_eq!(env.task_id.as_deref(), Some("source_check"));
                assert_eq!(env.in_reply_to.as_deref(), Some("request_7"));
                assert_eq!(env.extra["x_trace"], raw["x_trace"]);
                assert_eq!(serde_json::to_value(&env).unwrap(), raw);
                assert_eq!(to_event_content(&env, None)[ENVELOPE_KEY], raw);

                // The native reply pointer keeps its own meaning, outside the
                // envelope: an event id, not the logical target.
                let matrix = matrix_meta_from_content(&content);
                assert_eq!(matrix.in_reply_to.as_deref(), Some("$native_reply_target"));
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    /// An extension can never stand in for a recognized field: every §3 key
    /// is consumed by its own field and none of them lands in `extra`.
    #[test]
    fn recognized_fields_never_land_in_extensions() {
        let content = json!({
            "msgtype": "m.notice",
            "body": "x",
            ENVELOPE_KEY: {
                "v": 1,
                "from": "writer_agent",
                "to": "research_agent",
                "type": "task",
                "task_id": "source_check",
                "body": "go",
                "wake": true,
                "in_reply_to": "request_7",
            }
        });
        let raw = content[ENVELOPE_KEY].clone();
        match from_event_json(&content, "@safehoused-hostb:server", &personas(), None) {
            Inbound::Envelope { env, .. } => {
                assert!(env.extra.is_empty(), "{:?}", env.extra);
                assert_eq!(env.in_reply_to.as_deref(), Some("request_7"));
                assert_eq!(env.wake, Some(true));
                assert_eq!(serde_json::to_value(&env).unwrap(), raw);
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    /// Regression for #95's degrade under #323: the daemon still owns
    /// `type` and `meta` — an unknown type becomes `chat` and its `meta` is
    /// dropped — while the fields it does not understand survive intact.
    #[test]
    fn extensions_survive_the_type_degrade_without_overriding_it() {
        let content = json!({
            "msgtype": "m.text",
            "body": "x",
            ENVELOPE_KEY: {
                "v": 1,
                "from": "builder_agent",
                "to": "*",
                "type": "ext_degrade_probe",
                "in_reply_to": "request_7",
                "body": "3 PRs merged, 1 blocked.",
                "meta": crate::test_support::completion_meta(),
                "x_ext": {"deep": [1, {"k": "v"}]},
            }
        });
        let raw = content[ENVELOPE_KEY].clone();
        let env = ingest(&content);
        assert_eq!(env.kind, "chat");
        assert!(env.meta.is_none(), "`meta` belongs to the discarded type");
        assert_eq!(env.in_reply_to.as_deref(), Some("request_7"));
        assert_eq!(env.extra["x_ext"], raw["x_ext"]);
        let out = serde_json::to_value(&env).unwrap();
        assert_eq!(out["type"], "chat");
        assert!(out.get("meta").is_none());
        assert_eq!(out["x_ext"], raw["x_ext"]);
    }

    /// Regression for the §7.2/§9 version gate (#6): a future `v` is still
    /// refused outright — extensions are not a licence to guess-parse.
    #[test]
    fn unsupported_version_with_extensions_is_still_refused() {
        let content = handoff_with_extensions(2);
        match from_event_json(&content, "@safehoused-hostb:server", &personas(), None) {
            Inbound::UnsupportedVersion(v) => assert_eq!(v, 2),
            other => panic!("expected UnsupportedVersion(2), got {other:?}"),
        }
    }

    /// An envelope a pre-#323 daemon stored — no `in_reply_to`, no unknown
    /// keys — decodes as before, and nothing new is invented on the way out.
    #[test]
    fn pre_change_envelope_decodes_without_extensions() {
        let stored = r#"{"v":1,"from":"writer_agent","to":"research_agent","type":"handoff","task_id":"source_check","body":"confirm sources"}"#;
        let env: Envelope = serde_json::from_str(stored).unwrap();
        assert!(env.in_reply_to.is_none());
        assert!(env.extra.is_empty());
        assert_eq!(serde_json::to_string(&env).unwrap(), stored);
    }

    /// §5: a synthesized human envelope carries nothing it did not read.
    #[test]
    fn synthesized_envelopes_carry_no_extensions() {
        let content = json!({ "msgtype": "m.text", "body": "hmm" });
        match from_event_json(&content, "@robb:safehouse.local", &[], None) {
            Inbound::Envelope { env, .. } => {
                assert!(env.in_reply_to.is_none());
                assert!(env.extra.is_empty());
                assert_eq!(
                    serde_json::to_value(&env).unwrap(),
                    json!({"v": 1, "from": "@robb:safehouse.local", "to": "*", "type": "chat",
                           "body": "hmm"})
                );
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    // ---- from_event_json / synthesize_for_human — human synthesis
    // (§5.1 / §5.3) -----------------------------------------------------

    /// §5.1 — a known persona addresses correctly and strips the token,
    /// unaffected by the unknown-persona handling added alongside it.
    #[test]
    fn known_persona_address_unchanged() {
        let (env, unknown, _) = synthesize_for_human(
            "@robb:safehouse.local",
            "@research-agent confirm the source list",
            &personas(),
            None,
        );
        assert_eq!(env.to, "research_agent");
        assert_eq!(env.body, "confirm the source list");
        assert_eq!(env.kind, "chat");
        assert_eq!(env.from, "@robb:safehouse.local");
        assert!(unknown.is_none());
    }

    /// §5.1 — `:`/`,` separators after the token are still consumed, and the
    /// token still resolves normally.
    #[test]
    fn known_persona_address_with_colon_unchanged() {
        let (env, unknown, _) = synthesize_for_human(
            "@robb:safehouse.local",
            "@research-agent: hello",
            &personas(),
            None,
        );
        assert_eq!(env.to, "research_agent");
        assert_eq!(env.body, "hello");
        assert!(unknown.is_none());
    }

    /// §5.1 — the issue's own example: `@typo-agent ...` must no longer
    /// silently become a no-wake broadcast without a trace. It still
    /// broadcasts (nobody local to deliver it to), but the caller now learns
    /// the token so it can post a visible ack.
    #[test]
    fn unknown_persona_flagged_for_ack() {
        let (env, unknown, _) = synthesize_for_human(
            "@robb:safehouse.local",
            "@typo-agent do the thing",
            &personas(),
            None,
        );
        assert_eq!(env.to, "*");
        assert_eq!(env.kind, "chat");
        // Broadcast body is left intact (matches pre-existing §5.3 behavior).
        assert_eq!(env.body, "@typo-agent do the thing");
        assert_eq!(unknown.as_deref(), Some("typo-agent"));
    }

    /// §5.3 — an unaddressed broadcast message must remain unaffected: no
    /// unknown-persona token, still a no-wake broadcast.
    #[test]
    fn unaddressed_broadcast_unaffected() {
        let (env, unknown, _) = synthesize_for_human(
            "@robb:safehouse.local",
            "hmm, the timeline looks off",
            &personas(),
            None,
        );
        assert_eq!(env.to, "*");
        assert_eq!(env.from, "@robb:safehouse.local");
        assert_eq!(env.body, "hmm, the timeline looks off");
        assert_eq!(env.task_id, None);
        assert!(unknown.is_none());
    }

    /// Edge case: a bare `@` (or `@` followed by whitespace) has no token to
    /// judge as unknown — treat it as ordinary unaddressed text, not a typo'd
    /// address, so the daemon doesn't ack on stray `@` usage.
    #[test]
    fn bare_at_sign_is_not_an_unknown_address() {
        let (env, unknown, _) =
            synthesize_for_human("@robb:safehouse.local", "@ hello", &personas(), None);
        assert_eq!(env.to, "*");
        assert_eq!(env.body, "@ hello");
        assert!(unknown.is_none());
    }

    /// Messages that already carry an envelope (agent-to-agent traffic) skip
    /// synthesis entirely and never produce an unknown-persona token.
    #[test]
    fn existing_envelope_never_flags_unknown_persona() {
        let content = json!({
            "body": "irrelevant rendered text",
            ENVELOPE_KEY: {
                "v": 1,
                "from": "writer_agent",
                "to": "does_not_exist",
                "type": "chat",
                "body": "hi"
            }
        });
        match from_event_json(&content, "@safehoused-hosta:server", &personas(), None) {
            Inbound::Envelope {
                env,
                unknown_persona,
                ..
            } => {
                assert_eq!(env.from, "writer_agent");
                assert_eq!(env.to, "does_not_exist");
                assert!(unknown_persona.is_none());
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    /// The ack the daemon posts names the typo'd token and lists known
    /// personas hyphenated for readability (§8), addressed back at the human
    /// who sent the misdirected message, from the daemon's own persona.
    #[test]
    fn unknown_persona_ack_names_token_and_lists_personas() {
        let ack = unknown_persona_ack("@robb:safehouse.local", "typo-agent", &personas());
        assert_eq!(ack.from, DAEMON_PERSONA);
        assert_eq!(ack.to, "@robb:safehouse.local");
        assert_eq!(ack.kind, "ack");
        assert!(ack.body.contains("@typo-agent"));
        assert!(ack.body.contains("research-agent"));
        assert!(ack.body.contains("writer-agent"));
    }

    /// With no personas configured, the ack still renders something legible
    /// instead of an empty list.
    #[test]
    fn unknown_persona_ack_with_no_personas_configured() {
        let ack = unknown_persona_ack("@robb:safehouse.local", "anything", &[]);
        assert!(ack.body.contains("none configured"));
    }

    // ---- additional §5.1 token-parsing edge cases -------------------------

    fn human(body: &str) -> Envelope {
        human_in_thread(body, None)
    }

    fn human_in_thread(body: &str, thread_agent: Option<&str>) -> Envelope {
        match from_event_json(
            &json!({ "body": body }),
            "@robb:safehouse.local",
            &personas(),
            thread_agent,
        ) {
            Inbound::Envelope { env, .. } => env,
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    #[test]
    fn synthesize_explicit_address_comma_suffix() {
        let env = human("@research_agent, confirm the source list");
        assert_eq!(env.to, "research_agent");
        assert_eq!(env.body, "confirm the source list");
    }

    #[test]
    fn synthesize_explicit_address_no_trailing_body() {
        let env = human("@research_agent");
        assert_eq!(env.to, "research_agent");
        assert_eq!(env.body, "");
    }

    #[test]
    fn synthesize_explicit_address_colon_no_trailing_body() {
        let env = human("@research_agent:");
        assert_eq!(env.to, "research_agent");
        assert_eq!(env.body, "");
    }

    // ---- §5.2 — thread-reply routing --------------------------------------

    /// §5.2 — a human message with no `@token` but a resolved thread agent
    /// routes there directly; no token required.
    #[test]
    fn thread_reply_routes_to_thread_agent_without_token() {
        let env = human_in_thread("confirm the source list", Some("research_agent"));
        assert_eq!(env.to, "research_agent");
        assert_eq!(env.from, "@robb:safehouse.local");
        assert_eq!(env.kind, "chat");
        assert_eq!(env.body, "confirm the source list");
    }

    /// §5.1 still takes priority over §5.2: an explicit `@token` wins even
    /// inside a tracked thread.
    #[test]
    fn explicit_address_overrides_thread_agent() {
        let env = human_in_thread("@writer-agent status?", Some("research_agent"));
        assert_eq!(env.to, "writer_agent");
        assert_eq!(env.body, "status?");
    }

    /// No `@token` and no tracked thread agent: falls through to §5.3
    /// broadcast, unchanged from prior behavior.
    #[test]
    fn no_token_and_no_thread_agent_still_broadcasts() {
        let env = human_in_thread("hmm, the timeline looks off", None);
        assert_eq!(env.to, "*");
        assert_eq!(env.kind, "chat");
    }

    // ---- to_event_content / thread_relation — §2 native threading --------

    #[test]
    fn to_event_content_without_relation_omits_relates_to() {
        let content = to_event_content(&env("writer_agent", "research_agent", "chat", "hi"), None);
        assert!(content.get("m.relates_to").is_none());
    }

    #[test]
    fn to_event_content_with_relation_embeds_it() {
        let relation = thread_relation("$root", "$latest");
        let content = to_event_content(
            &env("writer_agent", "research_agent", "task", "go"),
            Some(relation),
        );
        let relates_to = content
            .get("m.relates_to")
            .expect("m.relates_to must be present");
        assert_eq!(relates_to["rel_type"], "m.thread");
        assert_eq!(relates_to["event_id"], "$root");
        assert_eq!(relates_to["is_falling_back"], true);
        assert_eq!(relates_to["m.in_reply_to"]["event_id"], "$latest");
    }

    // ---- msgtype: m.notice for narration, both accepted on ingest -------

    #[test]
    fn envelope_events_default_to_m_notice() {
        // No `set_envelope_msgtype` in tests: the unset policy is the default.
        let content = to_event_content(&env("writer_agent", "research_agent", "chat", "hi"), None);
        assert_eq!(content["msgtype"], "m.notice");
        let content = to_event_content(&env("writer_agent", "*", "digest", "3 merged"), None);
        assert_eq!(content["msgtype"], "m.notice");
    }

    #[test]
    fn msgtype_for_follows_policy_and_keeps_human_addressed_text() {
        let narration = env("writer_agent", "research_agent", "handoff", "go");
        let broadcast = env("writer_agent", "*", "completion", "shipped");
        let to_human = env("writer_agent", "@alice:example.org", "chat", "need you");
        assert_eq!(msgtype_for(&narration, EnvelopeMsgtype::Notice), "m.notice");
        assert_eq!(msgtype_for(&broadcast, EnvelopeMsgtype::Notice), "m.notice");
        // suppress_notices outranks mention rules: a message for a person
        // must stay m.text or it never notifies them.
        assert_eq!(msgtype_for(&to_human, EnvelopeMsgtype::Notice), "m.text");
        for e in [&narration, &broadcast, &to_human] {
            assert_eq!(msgtype_for(e, EnvelopeMsgtype::Text), "m.text");
        }
    }

    #[test]
    fn envelope_msgtype_config_values() {
        #[derive(Deserialize)]
        struct C {
            #[serde(default)]
            m: EnvelopeMsgtype,
        }
        let parse = |s: &str| toml::from_str::<C>(s).map(|c| c.m);
        assert_eq!(parse("").unwrap(), EnvelopeMsgtype::Notice);
        assert_eq!(parse("m = \"notice\"").unwrap(), EnvelopeMsgtype::Notice);
        assert_eq!(parse("m = \"text\"").unwrap(), EnvelopeMsgtype::Text);
        assert!(parse("m = \"emote\"").is_err());
    }

    /// Mixed daemon versions share rooms: an envelope must parse identically
    /// whether its sender used `m.text` (older) or `m.notice` (newer), and
    /// with no msgtype at all.
    #[test]
    fn from_event_json_accepts_text_and_notice_envelopes() {
        let mut parsed = Vec::new();
        for msgtype in [Some("m.text"), Some("m.notice"), None] {
            let mut content = envelope_content(1);
            match msgtype {
                Some(m) => content["msgtype"] = json!(m),
                None => {
                    content.as_object_mut().unwrap().remove("msgtype");
                }
            }
            match from_event_json(&content, "@bot:example.org", &personas(), None) {
                Inbound::Envelope {
                    env,
                    unknown_persona,
                    ..
                } => {
                    assert!(unknown_persona.is_none());
                    parsed.push(env);
                }
                other => panic!("{msgtype:?}: expected Envelope, got {other:?}"),
            }
        }
        assert_eq!(parsed[0].kind, "handoff");
        let first = serde_json::to_value(&parsed[0]).unwrap();
        assert!(parsed
            .iter()
            .all(|e| serde_json::to_value(e).unwrap() == first));
    }

    /// A human's notice (some clients and bridges send `m.notice`) is
    /// synthesized like any other human message.
    #[test]
    fn from_event_json_synthesizes_from_human_notice() {
        let content = json!({ "msgtype": "m.notice", "body": "@research-agent check this" });
        match from_event_json(&content, "@alice:example.org", &personas(), None) {
            Inbound::Envelope { env, .. } => {
                assert_eq!(env.to, "research_agent");
                assert_eq!(env.body, "check this");
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    #[test]
    fn completion_parses_from_notice_and_text() {
        for msgtype in ["m.text", "m.notice"] {
            let mut content = completion_content(valid_completion_meta());
            content["msgtype"] = json!(msgtype);
            match from_event_json(&content, "@bot:example.org", &personas(), None) {
                Inbound::Envelope { env, .. } => {
                    assert_eq!(env.kind, "completion", "{msgtype}");
                    assert_eq!(env.meta.as_ref(), Some(&valid_completion_meta()));
                }
                other => panic!("{msgtype}: expected Envelope, got {other:?}"),
            }
        }
    }

    #[test]
    fn thread_relation_shape_matches_spec() {
        let relation = thread_relation("$abc", "$abc");
        assert_eq!(relation["rel_type"], "m.thread");
        assert_eq!(relation["event_id"], "$abc");
        assert_eq!(relation["m.in_reply_to"]["event_id"], "$abc");
    }

    #[test]
    fn thread_root_from_content_extracts_thread_relation() {
        let content = json!({
            "body": "confirm the source list",
            "m.relates_to": thread_relation("$root", "$latest"),
        });
        assert_eq!(thread_root_from_content(&content), Some("$root"));
    }

    #[test]
    fn thread_root_from_content_ignores_non_thread_relations() {
        let content = json!({
            "body": "a plain reply",
            "m.relates_to": { "rel_type": "m.reference", "event_id": "$other" },
        });
        assert!(thread_root_from_content(&content).is_none());
    }

    #[test]
    fn thread_root_from_content_none_when_absent() {
        let content = json!({ "body": "no relation here" });
        assert!(thread_root_from_content(&content).is_none());
    }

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

    /// An edit that carries an envelope is still an edit to the feed: only
    /// the mailbox correction, which the envelope overrides, is not made.
    #[test]
    fn edit_target_sees_an_edit_however_it_is_addressed() {
        let mut enveloped = element_edit("$orig", "ignored");
        enveloped[ENVELOPE_KEY] =
            serde_json::to_value(env("writer_agent", "*", "chat", "hi")).unwrap();
        assert_eq!(edit_target(&enveloped).as_deref(), Some("$orig"));
        assert!(correction_target(&enveloped).is_none());
        assert_eq!(
            correction_target(&element_edit("$orig", "fixed")).as_deref(),
            Some("$orig")
        );
        // Not edits at all: a replacement that names no event, and one whose
        // target is not a string.
        for content in [
            json!({ "m.relates_to": { "rel_type": "m.replace" } }),
            json!({ "m.relates_to": { "rel_type": "m.replace", "event_id": 42 } }),
        ] {
            assert!(edit_target(&content).is_none(), "{content}");
            assert!(correction_target(&content).is_none(), "{content}");
        }
    }

    #[test]
    fn matrix_meta_absent_for_plain_message() {
        let content = json!({ "msgtype": "m.text", "body": "hello" });
        let meta = matrix_meta_from_content(&content);
        assert!(meta.is_empty());
        assert_eq!(serde_json::to_value(&meta).unwrap(), json!({}));
    }

    #[test]
    fn matrix_meta_extracts_mentions_pill_reply_and_thread() {
        let content = json!({
            "msgtype": "m.text",
            "body": "bot what broke?",
            "format": "org.matrix.custom.html",
            "formatted_body": "<a href=\"https://matrix.to/#/@bot:x\">bot</a> what broke?",
            "m.mentions": { "user_ids": ["@bot:x"] },
            "m.relates_to": { "m.in_reply_to": { "event_id": "$prev" } },
        });
        let meta = matrix_meta_from_content(&content);
        assert_eq!(meta.mentions, vec!["@bot:x"]);
        assert!(meta.formatted_body.unwrap().contains("matrix.to"));
        assert_eq!(meta.in_reply_to.as_deref(), Some("$prev"));
        assert!(meta.thread_root.is_none());
    }

    #[test]
    fn matrix_meta_thread_fallback_is_not_a_reply() {
        let content = json!({
            "body": "follow-up",
            "m.relates_to": thread_relation("$root", "$latest"),
        });
        let meta = matrix_meta_from_content(&content);
        assert_eq!(meta.thread_root.as_deref(), Some("$root"));
        assert!(meta.in_reply_to.is_none());
        // A genuine reply inside a thread keeps both.
        let mut relation = thread_relation("$root", "$msg");
        relation["is_falling_back"] = json!(false);
        let meta = matrix_meta_from_content(&json!({ "m.relates_to": relation }));
        assert_eq!(meta.in_reply_to.as_deref(), Some("$msg"));
    }

    #[test]
    fn matrix_meta_ignores_formatted_body_without_html_format_or_with_envelope() {
        let no_format = json!({ "formatted_body": "<b>x</b>" });
        assert!(matrix_meta_from_content(&no_format)
            .formatted_body
            .is_none());
        let enveloped = json!({
            "format": "org.matrix.custom.html",
            "formatted_body": "<b>x</b>",
            ENVELOPE_KEY: {},
        });
        assert!(matrix_meta_from_content(&enveloped)
            .formatted_body
            .is_none());
    }

    // ---- §5.4 — a human's edit is a correction of its target (#308) -------

    /// What an edit comes out as once the caller has read it as a correction:
    /// the event it replaces, the envelope, and any unknown `@token`.
    /// `original_to` is where the caller found the original went.
    fn corrected(
        mut content: Value,
        original_to: Option<&str>,
    ) -> (Option<String>, Envelope, Option<String>) {
        let replaces = apply_correction(&mut content);
        match from_event_json(&content, "@robb:safehouse.local", &personas(), original_to) {
            Inbound::Envelope {
                env,
                unknown_persona,
                ..
            } => (replaces, env, unknown_persona),
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    #[test]
    fn edit_that_fixes_a_mistyped_address_reaches_the_persona() {
        // The original was `@reserch-agent confirm the list`: a broadcast and
        // an unknown-persona ack. The human fixes the typo by editing.
        let edit = element_edit("$orig", "@research-agent confirm the list");
        let (replaces, env, unknown) = corrected(edit.clone(), Some("*"));
        assert_eq!(replaces.as_deref(), Some("$orig"));
        assert_eq!(env.to, "research_agent");
        assert_eq!(env.body, "confirm the list");
        assert_eq!(env.from, "@robb:safehouse.local");
        assert_eq!(env.kind, "chat");
        assert!(unknown.is_none());

        let mut content = edit;
        apply_correction(&mut content);
        let meta = matrix_meta_from_content(&content);
        assert_eq!(meta.replaces.as_deref(), Some("$orig"));
        assert_eq!(
            serde_json::to_value(&meta).unwrap(),
            json!({ "replaces": "$orig" })
        );
    }

    #[test]
    fn edit_that_still_names_an_unknown_persona_is_flagged_for_ack() {
        let edit = element_edit("$orig", "@reserch-agnt confirm the list");
        let (replaces, env, unknown) = corrected(edit, Some("research_agent"));
        assert_eq!(replaces.as_deref(), Some("$orig"));
        // §5.1's unknown-token policy, on the corrected text: a broadcast
        // that keeps the text as typed, and the token for the visible ack.
        assert_eq!(env.to, "*");
        assert_eq!(env.body, "@reserch-agnt confirm the list");
        assert_eq!(unknown.as_deref(), Some("reserch-agnt"));
    }

    #[test]
    fn edit_without_an_address_goes_where_the_original_went() {
        let edit = element_edit("$early", "use the 2025 figures");
        for original_to in ["research_agent", "*"] {
            let (replaces, env, unknown) = corrected(edit.clone(), Some(original_to));
            assert_eq!(replaces.as_deref(), Some("$early"));
            assert_eq!(env.to, original_to);
            assert_eq!(env.body, "use the 2025 figures");
            assert!(unknown.is_none());
        }
        // The original's route is not on record: a broadcast, still marked.
        let (replaces, env, _) = corrected(edit, None);
        assert_eq!(replaces.as_deref(), Some("$early"));
        assert_eq!(env.to, "*");
        assert_eq!(env.body, "use the 2025 figures");
    }

    #[test]
    fn edit_without_usable_new_content_keeps_the_fallback_body() {
        let relation = json!({ "rel_type": "m.replace", "event_id": "$orig" });
        for new_content in [
            None,
            Some(json!("not an object")),
            Some(json!({ "msgtype": "m.text" })),
            Some(json!({ "msgtype": "m.text", "body": 7 })),
        ] {
            let mut content = json!({
                "msgtype": "m.text",
                "body": "* fixed",
                "m.relates_to": relation,
            });
            if let Some(new_content) = &new_content {
                content["m.new_content"] = new_content.clone();
            }
            let (replaces, env, _) = corrected(content, Some("research_agent"));
            // Still an edit of `$orig`, routed like one; only the text is
            // the fallback the event carried.
            assert_eq!(replaces.as_deref(), Some("$orig"), "{new_content:?}");
            assert_eq!(env.to, "research_agent", "{new_content:?}");
            assert_eq!(env.body, "* fixed", "{new_content:?}");
        }
    }

    #[test]
    fn edit_takes_its_markup_and_mentions_from_the_replacement() {
        // As Element sends it: the fallback's markup carries the `* `, and
        // its `m.mentions` lists only the users the edit newly mentions.
        let mut formatted = element_edit("$orig", "bot, now bold");
        formatted["format"] = json!("org.matrix.custom.html");
        formatted["formatted_body"] = json!("* bot, now <b>bold</b>");
        formatted["m.mentions"] = json!({});
        formatted["m.new_content"]["format"] = json!("org.matrix.custom.html");
        formatted["m.new_content"]["formatted_body"] = json!("bot, now <b>bold</b>");
        formatted["m.new_content"]["m.mentions"] = json!({ "user_ids": ["@bot:x"] });
        // Something the replacement carries that does not describe its text.
        formatted["m.new_content"]["org.example.draft"] = json!({ "saved": true });
        let replacement = formatted["m.new_content"].clone();
        apply_correction(&mut formatted);
        assert_eq!(formatted["body"], "bot, now bold");
        let meta = matrix_meta_from_content(&formatted);
        assert_eq!(meta.formatted_body.as_deref(), Some("bot, now <b>bold</b>"));
        assert_eq!(meta.mentions, vec!["@bot:x"]);
        // The replacement is read, not taken apart: it is still in the
        // content exactly as sent, and nothing else of it is lifted out.
        assert_eq!(
            formatted,
            json!({
                "msgtype": "m.text",
                "body": "bot, now bold",
                "format": "org.matrix.custom.html",
                "formatted_body": "bot, now <b>bold</b>",
                "m.mentions": { "user_ids": ["@bot:x"] },
                "m.new_content": replacement,
                "m.relates_to": { "rel_type": "m.replace", "event_id": "$orig" },
            })
        );

        // A replacement in plain text that mentions nobody leaves neither:
        // the fallback's would contradict the body the agent is given.
        let mut plain = element_edit("$orig", "now plain");
        plain["format"] = json!("org.matrix.custom.html");
        plain["formatted_body"] = json!("* now <i>plain</i>");
        plain["m.mentions"] = json!({ "user_ids": ["@bot:x"] });
        apply_correction(&mut plain);
        assert_eq!(plain["body"], "now plain");
        let meta = matrix_meta_from_content(&plain);
        assert!(meta.formatted_body.is_none());
        assert!(meta.mentions.is_empty());
        assert_eq!(
            plain,
            json!({
                "msgtype": "m.text",
                "body": "now plain",
                "m.new_content": { "msgtype": "m.text", "body": "now plain" },
                "m.relates_to": { "rel_type": "m.replace", "event_id": "$orig" },
            })
        );
    }

    #[test]
    fn only_a_human_edit_is_read_as_a_correction() {
        // An edit that carries an envelope is dispatched as its envelope
        // says, exactly as before.
        let mut enveloped = element_edit("$orig", "ignored");
        enveloped[ENVELOPE_KEY] =
            serde_json::to_value(env("writer_agent", "*", "chat", "hi")).unwrap();
        // Not edits at all: a plain message, a thread reply, a reply, and an
        // `m.replace` that names no event.
        let plain = json!({ "msgtype": "m.text", "body": "* not an edit" });
        let threaded = json!({
            "msgtype": "m.text",
            "body": "follow-up",
            "m.relates_to": thread_relation("$root", "$latest"),
        });
        let reply = json!({
            "msgtype": "m.text",
            "body": "a reply",
            "m.relates_to": { "m.in_reply_to": { "event_id": "$prev" } },
        });
        let no_target = json!({
            "msgtype": "m.text",
            "body": "* x",
            "m.new_content": { "msgtype": "m.text", "body": "x" },
            "m.relates_to": { "rel_type": "m.replace" },
        });
        for content in [enveloped, plain, threaded, reply, no_target] {
            let mut read = content.clone();
            assert!(apply_correction(&mut read).is_none(), "{content}");
            assert_eq!(read, content, "left exactly as it was");
            assert!(correction_target(&content).is_none(), "{content}");
            assert!(
                matrix_meta_from_content(&content).replaces.is_none(),
                "{content}"
            );
        }
    }

    // ---- §4a — completion type + completion-v1 meta ----------------------

    fn valid_completion_meta() -> Value {
        json!({
            "schema": "completion-v1",
            "agent": "builder_agent",
            "repo": "rjwalters/safehouse",
            "ref": "https://github.com/rjwalters/safehouse/pull/42",
            "result": "success",
            "started_at": "2026-07-29T10:00:00Z",
            "completed_at": "2026-07-29T10:12:30Z"
        })
    }

    fn completion_content(meta: Value) -> Value {
        json!({
            "msgtype": "m.text",
            "body": "builder-agent → * · completion\nMerged PR #42.",
            ENVELOPE_KEY: {
                "v": 1,
                "from": "builder_agent",
                "to": "*",
                "type": "completion",
                "body": "Merged PR #42.",
                "meta": meta,
            }
        })
    }

    #[test]
    fn completion_is_a_known_type() {
        assert!(KNOWN_TYPES.contains(&"completion"));
    }

    /// A `completion` envelope with valid `meta` round-trips through
    /// parse → serialize unchanged (§4a).
    #[test]
    fn completion_with_valid_meta_round_trips() {
        let content = completion_content(valid_completion_meta());
        let env = match from_event_json(&content, "@safehoused-hosta:server", &personas(), None) {
            Inbound::Envelope {
                env,
                unknown_persona,
                ..
            } => {
                assert!(unknown_persona.is_none());
                env
            }
            other => panic!("expected Envelope, got {other:?}"),
        };
        assert_eq!(env.kind, "completion");
        assert_eq!(env.body, "Merged PR #42.");
        assert_eq!(env.meta.as_ref(), Some(&valid_completion_meta()));

        // meta survives round-tripping back out to event content unchanged.
        let rendered = to_event_content(&env, None);
        assert_eq!(rendered[ENVELOPE_KEY]["meta"], valid_completion_meta());
        assert_eq!(rendered[ENVELOPE_KEY]["type"], "completion");
    }

    /// The typed `completion-v1` payload itself round-trips through
    /// serde unchanged (including the `ref` rename and lowercase `result`).
    #[test]
    fn completion_meta_typed_round_trip() {
        let meta = valid_completion_meta();
        let parsed = validate_completion_meta(&meta).expect("valid meta must validate");
        assert_eq!(parsed.result, CompletionResult::Success);
        assert_eq!(
            parsed.reference,
            "https://github.com/rjwalters/safehouse/pull/42"
        );
        let back = serde_json::to_value(&parsed).expect("serialize");
        assert_eq!(back, valid_completion_meta());
    }

    /// Accepting a `meta` copies none of it (#862): every caller keeps the
    /// original and wants only the verdict.
    #[test]
    fn validate_completion_meta_allocates_nothing_on_success() {
        let meta = valid_completion_meta();
        let before = crate::test_support::allocations();
        let parsed = validate_completion_meta(&meta);
        let allocations = crate::test_support::allocations() - before;
        assert!(parsed.is_ok(), "{parsed:?}");
        assert_eq!(allocations, 0);
    }

    /// Documented rule (§4a): a `completion` envelope with **missing** `meta`
    /// degrades to `chat` — never panics, never surfaces as a completion.
    #[test]
    fn completion_without_meta_degrades_to_chat() {
        let content = json!({
            "msgtype": "m.text",
            "body": "builder-agent → * · completion\nMerged PR #42.",
            ENVELOPE_KEY: {
                "v": 1,
                "from": "builder_agent",
                "to": "*",
                "type": "completion",
                "body": "Merged PR #42."
            }
        });
        match from_event_json(&content, "@safehoused-hosta:server", &personas(), None) {
            Inbound::Envelope { env, .. } => {
                assert_eq!(env.kind, "chat");
                assert!(env.meta.is_none());
                // Prose body is untouched — the human still reads it.
                assert_eq!(env.body, "Merged PR #42.");
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    /// Documented rule (§4a): a `completion` envelope with **malformed** `meta`
    /// (wrong schema tag, bad timestamp, missing field, …) degrades to `chat`
    /// without panicking, so it is never mistaken for feed-eligible.
    #[test]
    fn completion_with_malformed_meta_degrades_to_chat() {
        let malformed = [
            json!({ "schema": "not-completion-v1", "agent": "a", "repo": "r",
                    "ref": "1", "result": "success",
                    "started_at": "2026-07-29T10:00:00Z",
                    "completed_at": "2026-07-29T10:12:30Z" }),
            // bad timestamp
            json!({ "schema": "completion-v1", "agent": "a", "repo": "r",
                    "ref": "1", "result": "success",
                    "started_at": "yesterday",
                    "completed_at": "2026-07-29T10:12:30Z" }),
            // missing completed_at
            json!({ "schema": "completion-v1", "agent": "a", "repo": "r",
                    "ref": "1", "result": "success",
                    "started_at": "2026-07-29T10:00:00Z" }),
            // bad result enum
            json!({ "schema": "completion-v1", "agent": "a", "repo": "r",
                    "ref": "1", "result": "maybe",
                    "started_at": "2026-07-29T10:00:00Z",
                    "completed_at": "2026-07-29T10:12:30Z" }),
            // meta not even an object
            json!("just a string"),
        ];
        for meta in malformed {
            let content = completion_content(meta.clone());
            match from_event_json(&content, "@safehoused-hosta:server", &personas(), None) {
                Inbound::Envelope { env, .. } => {
                    assert_eq!(env.kind, "chat", "meta {meta} should degrade");
                    assert!(env.meta.is_none(), "meta {meta} should be cleared");
                    assert_eq!(env.body, "Merged PR #42.");
                }
                other => panic!("expected Envelope, got {other:?}"),
            }
        }
    }

    /// #479: `completion-v1` validation reads `meta` where it is and takes
    /// only its own seven fields. Whatever else the sender put there —
    /// `visibility`, nested fields of every JSON shape — neither fails it
    /// nor is lost: the envelope keeps the `meta` it was sent, whole.
    #[test]
    fn completion_keeps_meta_fields_validation_does_not_read() {
        let mut meta = valid_completion_meta();
        meta["visibility"] = json!("public");
        meta["x_trace"] = json!({
            "parent": {"id": 7, "label": "nested"},
            "tags": ["a", "b"],
            "ok": true,
            "none": null,
            "ratio": 1.5,
            "big": u64::MAX,
        });
        let typed = validate_completion_meta(&meta).expect("extra fields are not an error");
        assert_eq!(
            serde_json::to_value(&typed).unwrap(),
            valid_completion_meta(),
            "the typed payload is the seven completion-v1 fields and nothing else"
        );

        let content = completion_content(meta.clone());
        let raw = content[ENVELOPE_KEY].clone();
        match from_event_json(&content, "@safehoused-hosta:server", &personas(), None) {
            Inbound::Envelope {
                env,
                unknown_persona,
                ..
            } => {
                assert!(unknown_persona.is_none());
                assert_eq!(env.kind, "completion");
                assert_eq!(env.meta.as_ref(), Some(&meta));
                assert_eq!(serde_json::to_value(&env).unwrap(), raw);
                assert_eq!(to_event_content(&env, None)[ENVELOPE_KEY], raw);
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    /// The reason `validate_completion_meta` gives is the tail of the error
    /// an agent reads when its `send` is refused (`invalid completion-v1
    /// meta: …`). Each one is pinned word for word — the shapes serde
    /// refuses as well as the checks made after it.
    #[test]
    fn validate_completion_meta_states_the_reason() {
        let with = |key: &str, value: Value| {
            let mut meta = valid_completion_meta();
            meta[key] = value;
            meta
        };
        let mut incomplete = valid_completion_meta();
        incomplete.as_object_mut().unwrap().remove("completed_at");
        let serde_refuses = "not a valid completion-v1 object: ";
        let cases = [
            (
                json!("just a string"),
                format!(
                    "{serde_refuses}invalid type: string \"just a string\", \
                     expected struct CompletionMeta"
                ),
            ),
            (
                json!(null),
                format!("{serde_refuses}invalid type: null, expected struct CompletionMeta"),
            ),
            (
                incomplete,
                format!("{serde_refuses}missing field `completed_at`"),
            ),
            (
                with("result", json!("maybe")),
                format!("{serde_refuses}unknown variant `maybe`, expected `success` or `failure`"),
            ),
            (
                with("agent", json!(7)),
                format!("{serde_refuses}invalid type: integer `7`, expected a string"),
            ),
            (
                with("schema", json!("v2")),
                "meta.schema must be \"completion-v1\", got \"v2\"".to_owned(),
            ),
            (
                with("agent", json!("")),
                "meta.agent must be non-empty".to_owned(),
            ),
            (
                with("repo", json!("")),
                "meta.repo must be non-empty".to_owned(),
            ),
            (
                with("ref", json!("")),
                "meta.ref must be non-empty".to_owned(),
            ),
            (
                with("started_at", json!("yesterday")),
                "meta.started_at is not an RFC3339 timestamp: \"yesterday\"".to_owned(),
            ),
            (
                with("completed_at", json!("soon")),
                "meta.completed_at is not an RFC3339 timestamp: \"soon\"".to_owned(),
            ),
        ];
        for (meta, reason) in cases {
            assert_eq!(
                validate_completion_meta(&meta).expect_err("must be refused"),
                reason,
                "meta {meta}"
            );
        }
    }

    // ---- §9 — unknown types degrade to `chat` (#95) ----------------------

    /// An envelope of `kind` from a peer daemon, with an optional `meta`.
    fn typed_content(kind: &str, meta: Option<Value>) -> Value {
        let mut env = json!({
            "v": 1,
            "from": "builder_agent",
            "to": "*",
            "type": kind,
            "body": "3 PRs merged, 1 blocked.",
        });
        if let Some(meta) = meta {
            env["meta"] = meta;
        }
        json!({
            "msgtype": "m.text",
            "body": format!("builder-agent → everyone · {kind}\n3 PRs merged, 1 blocked."),
            ENVELOPE_KEY: env,
        })
    }

    fn ingest(content: &Value) -> Envelope {
        match from_event_json(content, "@safehoused-hosta:server", &personas(), None) {
            Inbound::Envelope {
                env,
                unknown_persona,
                ..
            } => {
                assert!(
                    unknown_persona.is_none(),
                    "agent traffic never yields a token"
                );
                env
            }
            other => panic!("expected Envelope, got {other:?}"),
        }
    }

    #[test]
    fn digest_is_a_known_type() {
        assert!(KNOWN_TYPES.contains(&"digest"));
    }

    /// #95: `digest` arrives intact — it is a first-class type now, not
    /// something that survives only because unknown types degrade.
    #[test]
    fn digest_envelope_is_not_degraded() {
        let env = ingest(&typed_content("digest", None));
        assert_eq!(env.kind, "digest");
        assert_eq!(env.body, "3 PRs merged, 1 blocked.");
        // §8: a non-`chat` type keeps its rendered header suffix.
        let (plain, html) = render(&env);
        assert!(plain.contains(" · digest"), "plain header was {plain:?}");
        assert!(html.contains("<i>digest</i>"), "html header was {html:?}");
    }

    /// The §9 rule this issue is really about: a `type` from a newer peer that
    /// this build has never heard of arrives as `chat`, body intact — losing
    /// fidelity, not the message.
    #[test]
    fn unknown_type_degrades_to_chat() {
        let env = ingest(&typed_content("telemetry_v3", None));
        assert_eq!(env.kind, "chat");
        assert_eq!(env.body, "3 PRs merged, 1 blocked.");
    }

    /// `meta` belongs to the type that was discarded (it is only ever defined
    /// for `completion`, §4a), so a degrade must clear it — a downstream
    /// consumer must never see `type: chat` carrying a foreign schema.
    #[test]
    fn unknown_type_degrade_clears_meta() {
        let content = typed_content(
            "sitrep_v2",
            Some(json!({"schema": "sitrep-v2", "hosts": 3})),
        );
        let env = ingest(&content);
        assert_eq!(env.kind, "chat");
        assert!(
            env.meta.is_none(),
            "foreign meta must not survive a degrade"
        );
    }

    /// Every known type passes through untouched — the degrade must not be a
    /// blanket rewrite. (`completion` is excluded here: §4a degrades it on its
    /// own terms when `meta` is missing, covered by its own tests above.)
    #[test]
    fn known_types_are_never_degraded() {
        for kind in KNOWN_TYPES.iter().filter(|k| **k != "completion") {
            let env = ingest(&typed_content(kind, None));
            assert_eq!(&env.kind, kind, "type {kind:?} must survive ingest");
        }
    }

    /// The degrade is diagnosable but not a flood: one warning per unknown
    /// type per session. `note_unknown_type` is the tracker the warning is
    /// gated on — `Some` exactly once per type.
    #[test]
    fn unknown_type_warns_once_per_type() {
        // Names are unique to this test: the tracker is process-global, and
        // tests share a process.
        assert_eq!(degrade_unknown_type("warn_once_alpha", "test"), "chat");
        assert!(
            note_unknown_type("warn_once_alpha").is_none(),
            "second sighting of the same type must not re-warn"
        );

        // Per *type*, not once globally: a different unknown type still warns.
        assert!(
            note_unknown_type("warn_once_beta").is_some(),
            "a distinct unknown type must warn on its first sighting"
        );

        // Repeated ingest of the same unknown type keeps degrading (only the
        // logging is suppressed).
        for _ in 0..3 {
            assert_eq!(ingest(&typed_content("warn_once_alpha", None)).kind, "chat");
        }
    }

    /// A known type is never recorded as unknown — no warning, no tracker
    /// entry.
    #[test]
    fn known_type_is_never_noted_as_unknown() {
        assert_eq!(degrade_unknown_type("handoff", "test"), "handoff");
        assert!(
            note_unknown_type("handoff").is_some(),
            "\"handoff\" must not have been recorded by degrade_unknown_type"
        );
    }

    // ---- unknown-type tracker bounds (#95 review) -------------------------
    //
    // These exercise `note_unknown_type_in` over a *local* set rather than
    // `note_unknown_type`'s process-global one: saturating the real tracker
    // would make every other test's "a fresh type warns" assertion fail,
    // depending on test execution order.

    /// The tracker saturates instead of growing without bound. `type` is
    /// unvalidated remote input, so a peer emitting a distinct type per
    /// message must not be able to grow this set for the life of the process.
    #[test]
    fn unknown_type_tracker_saturates_at_the_cap() {
        let mut seen = BTreeSet::new();
        for i in 0..MAX_UNKNOWN_TYPES_TRACKED {
            // Counts run 1..=cap, so only the last accepted type returns the
            // cap — the condition the one-time "tracker is full" notice uses.
            assert_eq!(
                note_unknown_type_in(&mut seen, &format!("skew_type_{i}")),
                Some(i + 1),
                "type {i} is within the cap and must be newly noted"
            );
            assert_eq!(
                note_unknown_type_in(&mut seen, &format!("skew_type_{i}")),
                None,
                "a repeat of type {i} must not report an insertion"
            );
        }
        assert_eq!(seen.len(), MAX_UNKNOWN_TYPES_TRACKED);

        // Full: new types are silently degraded, never tracked, never logged.
        for i in 0..10 {
            assert_eq!(
                note_unknown_type_in(&mut seen, &format!("overflow_type_{i}")),
                None,
                "past the cap, a new type must not warn"
            );
        }
        assert_eq!(
            seen.len(),
            MAX_UNKNOWN_TYPES_TRACKED,
            "the set must not grow past the cap"
        );

        // A type already tracked still reports "already seen" (not "new") once
        // the set is full — saturation must not resurrect duplicate warnings.
        assert_eq!(note_unknown_type_in(&mut seen, "skew_type_0"), None);
    }

    /// A remote `type` can be as long as a Matrix event body (~64 KiB); only a
    /// bounded prefix is ever retained or logged.
    #[test]
    fn unknown_type_tracker_truncates_over_long_types() {
        let huge = "x".repeat(70_000);
        let mut seen = BTreeSet::new();
        assert_eq!(note_unknown_type_in(&mut seen, &huge), Some(1));
        let stored = seen.iter().next().expect("one entry");
        assert_eq!(
            stored.len(),
            MAX_TRACKED_TYPE_LEN,
            "the stored key must be clamped, not the raw 70 KiB string"
        );

        // Two over-long types sharing the clamped prefix collapse to one entry
        // — fewer log lines, never more.
        assert_eq!(
            note_unknown_type_in(&mut seen, &format!("{huge}_and_more")),
            None
        );
        assert_eq!(seen.len(), 1);
    }

    #[test]
    fn truncate_type_leaves_plausible_names_intact() {
        assert_eq!(truncate_type("digest"), "digest");
        let exact = "a".repeat(MAX_TRACKED_TYPE_LEN);
        assert_eq!(truncate_type(&exact), exact);
    }

    /// Truncation lands on a char boundary — a multi-byte type name must not
    /// panic the daemon on the degrade path.
    #[test]
    fn truncate_type_respects_char_boundaries() {
        // "€" is 3 bytes and MAX_TRACKED_TYPE_LEN (64) is not a multiple of 3,
        // so the naive byte cut lands mid-character.
        let kind = "€".repeat(MAX_TRACKED_TYPE_LEN);
        let cut = truncate_type(&kind);
        assert!(cut.len() <= MAX_TRACKED_TYPE_LEN);
        assert!(kind.starts_with(cut));
        // Backed off to the boundary rather than panicking on a bad slice.
        assert_eq!(cut.chars().count(), MAX_TRACKED_TYPE_LEN / 3);
        assert_eq!(cut.len(), (MAX_TRACKED_TYPE_LEN / 3) * 3);
    }

    /// End-to-end: an over-long unknown type still degrades to `chat` and does
    /// not panic (the truncation is in the log/tracker path, not the degrade).
    #[test]
    fn over_long_unknown_type_still_degrades_to_chat() {
        let huge = "z".repeat(70_000);
        assert_eq!(degrade_unknown_type(&huge, "test"), "chat");
        assert_eq!(ingest(&typed_content(&huge, None)).kind, "chat");
    }

    #[test]
    fn validate_completion_meta_accepts_failure_result() {
        let mut meta = valid_completion_meta();
        meta["result"] = json!("failure");
        let parsed = validate_completion_meta(&meta).expect("failure is valid");
        assert_eq!(parsed.result, CompletionResult::Failure);
    }

    #[test]
    fn validate_completion_meta_rejects_wrong_schema() {
        let mut meta = valid_completion_meta();
        meta["schema"] = json!("v2");
        let err = validate_completion_meta(&meta).expect_err("wrong schema rejected");
        assert!(err.contains("completion-v1"));
    }

    #[test]
    fn validate_completion_meta_rejects_empty_required_string() {
        let mut meta = valid_completion_meta();
        meta["repo"] = json!("");
        assert!(validate_completion_meta(&meta).is_err());
    }

    #[test]
    fn is_rfc3339_accepts_common_forms() {
        assert!(is_rfc3339("2026-07-29T10:00:00Z"));
        assert!(is_rfc3339("2026-07-29t10:00:00z"));
        assert!(is_rfc3339("2026-07-29T10:00:00.123Z"));
        assert!(is_rfc3339("2026-07-29T10:00:00+02:00"));
        assert!(is_rfc3339("2026-07-29T10:00:00.5-05:00"));
    }

    #[test]
    fn is_rfc3339_rejects_malformed() {
        assert!(!is_rfc3339(""));
        assert!(!is_rfc3339("2026-07-29"));
        assert!(!is_rfc3339("2026-07-29T10:00:00")); // no offset
        assert!(!is_rfc3339("2026/07/29T10:00:00Z"));
        assert!(!is_rfc3339("2026-07-29T10:00:00.Z")); // dot, no digits
        assert!(!is_rfc3339("last tuesday"));
    }

    // ---- #533 — render_parts: the header without an Envelope ---------------

    #[test]
    fn upload_caption_attributes_the_persona() {
        let (plain, html) = render_parts("writer_agent", Some("@alice:x"), "image", Some("a cat"));
        assert_eq!(plain, "writer-agent → @alice:x · image\na cat");
        // The caption's HTML is whatever `render` makes of a body (escaped
        // text today, Markdown once #199 lands): assert the header, not that.
        assert!(
            html.starts_with("<b>writer-agent → @alice:x</b> · <i>image</i><br/>")
                && html.contains("a cat"),
            "{html}"
        );
        let (_, html) = render_parts("w", None, "image", Some("<script>"));
        assert!(
            html.contains("&lt;script&gt;") && !html.contains("<script>"),
            "{html}"
        );
    }

    #[test]
    fn render_parts_without_a_body_is_the_header_alone() {
        for kind in ["image", "file"] {
            let (plain, html) = render_parts("writer_agent", None, kind, None);
            assert_eq!(plain, format!("writer-agent → everyone · {kind}"));
            assert_eq!(
                html,
                format!("<b>writer-agent → everyone</b> · <i>{kind}</i>")
            );
        }
        // `chat` has no type suffix to end on either.
        let (plain, html) = render_parts("writer_agent", Some("@a<b:x"), "chat", None);
        assert_eq!(plain, "writer-agent → @a<b:x");
        assert_eq!(html, "<b>writer-agent → @a&lt;b:x</b>");
    }

    #[test]
    fn render_parts_escapes_every_header_field_exactly_once() {
        // Adjacent specials, one at each end, an existing entity, literal
        // quotes, and multi-byte text on both sides of a special.
        let (plain, html) = render_parts("@<&&>é&→:x", Some("@\"a\"&amp;'b'<>"), "<<&>>", None);
        assert_eq!(plain, "@<&&>é&→:x → @\"a\"&amp;'b'<> · <<&>>");
        assert_eq!(
            html,
            "<b>@&lt;&amp;&amp;&gt;é&amp;→:x → @\"a\"&amp;amp;'b'&lt;&gt;</b> \
             · <i>&lt;&lt;&amp;&gt;&gt;</i>"
        );
    }

    #[test]
    fn render_parts_keeps_the_separators_for_a_present_body() {
        // An empty or blank body is still a body. `render` passes every
        // envelope's, so only `None` drops the newline and the break.
        for body in ["", " ", "\n"] {
            let (plain, html) = render_parts("writer_agent", None, "file", Some(body));
            assert_eq!(plain, format!("writer-agent → everyone · file\n{body}"));
            assert_eq!(html, "<b>writer-agent → everyone</b> · <i>file</i><br/>");
        }
    }

    #[test]
    fn render_is_render_parts_with_every_part_present() {
        let e = env("writer_agent", "*", "handoff", "Hi **there**.\n\n- one\n");
        assert_eq!(
            render(&e),
            render_parts("writer_agent", None, "handoff", Some(&e.body))
        );
        // The body's HTML ends at its last tag, not the writer's newline.
        assert_eq!(
            render(&e).1,
            "<b>writer-agent → everyone</b> · <i>handoff</i><br/>\
             <p>Hi <strong>there</strong>.</p>\n<ul>\n<li>one</li>\n</ul>"
        );
    }

    #[test]
    fn attachment_is_described_for_media_events_only() {
        let img = json!({"msgtype": "m.image", "body": "shot.png",
                         "info": {"mimetype": "image/png", "size": 1234}, "url": "mxc://x/y"});
        assert_eq!(
            attachment_from_content(&img).unwrap(),
            json!({"msgtype": "m.image", "name": "shot.png", "mimetype": "image/png", "size": 1234})
        );
        let file = json!({"msgtype": "m.file", "body": "caption text", "filename": "build.log", "file": {}});
        assert_eq!(attachment_from_content(&file).unwrap()["name"], "build.log");
        assert!(attachment_from_content(&json!({"msgtype": "m.text", "body": "hi"})).is_none());
        let meta = matrix_meta_from_content(&img);
        assert_eq!(meta.attachment.unwrap()["msgtype"], "m.image");
    }
}
