//! safehoused v0 — the boot path.
//!
//! One Matrix device per host. Cold/warm start, persistent encrypted crypto
//! store, headless cross-signing + recovery (verified live in Q-J, see
//! docs/research/2026-07-26-qj-integration-test.md), auto-join invites,
//! sync v2 loop (D13), decrypt inbound room messages and print them to
//! stdout. No agents, no unix socket yet — that's the next step.

mod backoff;
mod config_secrets;
mod deferred;
mod egress;
mod envelope;
mod leave;
mod mailbox;
mod matrix_store;
mod rpc;
mod sqlite;
mod state_dir;
mod state_lock;
#[cfg(test)]
mod test_support;
mod timeline;
mod transcribe;
mod transcripts;
mod tts;

use std::{
    env, fs,
    future::Future,
    path::PathBuf,
    process::ExitCode,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use anyhow::{bail, Context, Result};
use matrix_sdk::{
    authentication::matrix::MatrixSession,
    config::SyncSettings,
    encryption::{recovery::RecoveryState, BackupDownloadStrategy, EncryptionSettings},
    event_handler::Ctx,
    room::MessagesOptions,
    ruma::{
        api::client::membership::joined_rooms,
        events::{
            room::{
                encrypted::OriginalSyncRoomEncryptedEvent,
                member::{OriginalSyncRoomMemberEvent, StrippedRoomMemberEvent},
                message::MessageType,
                redaction::OriginalSyncRoomRedactionEvent,
            },
            AnySyncTimelineEvent,
        },
        serde::Raw,
        OwnedEventId, OwnedUserId, RoomId, UserId,
    },
    Client, Error as MatrixError, Room, RoomState,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, value::RawValue, Value};

use crate::{
    egress::{Egress, EgressConfig},
    leave::{AloneWatch, InviteMarkers},
    mailbox::{Mailbox, UndecryptableEvent},
    rpc::Registry,
    state_lock::StateDirLock,
    timeline::{initial_sync, route_response, InitialSync, Pass, RoomTracking},
    transcribe::{TranscribeConfig, Transcriber, Transcription},
    transcripts::{TranscriptStore, VoiceNotes},
    tts::{Synthesizer, TtsConfig},
};

/// One JSON line: the value, then the newline that frames it. The RPC socket
/// (pushes and replies) and the egress file sink both emit it, so each hands
/// its writer a whole record at once.
///
/// #505: it takes the value, not a reference, so the value is freed when the
/// line exists — before the caller waits on a socket. A download reply holds
/// the whole file as base64, and a client can stall that wait as long as it
/// likes.
pub(crate) fn json_line(value: Value) -> String {
    format!("{value}\n")
}

/// Optional egress shared by the message and redaction handlers.
type EgressHandle = Option<Arc<Egress>>;

/// Voice-note transcription (#200) is optional the same way egress is: absent
/// from config means `None` threads through `on_message` and not one line of
/// `transcribe.rs` executes. When present it also carries the stored
/// transcripts and the `read` backfill queue (#231, `transcripts.rs`).
type TranscribeHandle = Option<Arc<VoiceNotes>>;

/// `leave_when_alone` (#201) is optional the same way egress and transcription
/// are: absent (the default) means `None` threads through the membership
/// handler, no watcher task is spawned, and the daemon stays in every room it
/// has joined exactly as before.
type AloneWatchHandle = Option<Arc<AloneWatch>>;

/// The current config schema version (issue #101, provisioning parity).
/// Bump this whenever a new field is added to [`Config`] that would
/// otherwise silently no-op on an already-provisioned host until an
/// operator hand-edits `config.toml` — exactly what happened with `egress`
/// (#30): `scripts/install.sh` is deliberately no-clobber on an existing
/// config, so a host provisioned before a field's addition never gets it
/// automatically. `0` (`u32::default()`, what [`Config::schema_version`]
/// deserializes to when the key is absent) means "predates this
/// versioning scheme entirely" — every config written before this change.
/// `scripts/install.sh` reads this via `safehoused --schema-version` (see
/// `main()`) so the check has one source of truth instead of a
/// hand-duplicated number in the shell script.
///
/// `6` (issue #215): `password_file`, `store_passphrase_file`,
/// `recovery_passphrase_file` and `[egress].sink_url_file` credential
/// references.
///
/// `7` (issue #277): the optional `[tts]` block (local text-to-speech).
const CONFIG_SCHEMA_VERSION: u32 = 7;

/// The daemon's config file.
///
/// **No `Debug` derive, on purpose** — it would put `{:?}` one keystroke away
/// from printing every secret below. `Serialize` exists only for
/// `--print-config`, which always goes through
/// [`config_secrets::render_document`]'s redaction (unless the operator asks
/// for `--no-redact` explicitly). Secret-bearing fields are listed once, in
/// [`SECRET_FIELDS`] right below.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Config {
    homeserver: String,
    username: String,
    /// The bot account's password. Exactly one of `password` /
    /// `password_file` must be set (#215) — checked at boot by
    /// [`BootSecrets::resolve`], not here, so `--print-config` can still show
    /// a config with neither.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    password: Option<String>,
    /// Path to a file holding the password (one trailing newline stripped,
    /// must not be group/world-accessible). Relative paths resolve against
    /// the config file's directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    password_file: Option<PathBuf>,
    state_dir: PathBuf,
    /// Unlocks the sqlite crypto store; one of this or
    /// `store_passphrase_file` is mandatory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    store_passphrase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    store_passphrase_file: Option<PathBuf>,
    /// The only headless path back after a crypto-store loss. Mandatory (as
    /// this or `recovery_passphrase_file`) — a daemon without it cannot
    /// survive its own disk (D10). Optional in the *type* only so the
    /// literal-vs-file choice can be reported by name at boot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recovery_passphrase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recovery_passphrase_file: Option<PathBuf>,
    /// Personas allowed to attach over the unix socket (§6). Empty = no
    /// agents can connect; the daemon still mirrors the room to stdout.
    #[serde(default)]
    personas: Vec<String>,
    /// Unix socket path; defaults to `<state_dir>/safehoused.sock`.
    #[serde(default)]
    socket_path: Option<PathBuf>,
    /// Per-persona mailbox store (D17); defaults to
    /// `<state_dir>/mailbox.sqlite3`. Holds only delivery bookkeeping (which
    /// envelopes each persona has consumed) — rebuildable from the room, not
    /// a second source of truth (D6).
    #[serde(default)]
    mailbox_path: Option<PathBuf>,
    /// Invite-acceptance policy (issue #39). `None` (the default) preserves
    /// the daemon's existing accept-any behavior — see `accept_invite`'s doc
    /// comment for the rationale. When set, only invites whose sender is a
    /// full Matrix user id (`@user:server`) in this list are joined; every
    /// other invite is declined (logged, not joined).
    #[serde(default)]
    invite_allowlist: Option<Vec<String>>,
    /// Which trust model the homeserver this daemon logs into actually has
    /// (issue #198). Defaults to [`HomeserverMode::Sealed`] — today's
    /// behavior, unchanged for every existing config. `"federated"` makes
    /// `invite_allowlist` mandatory at boot; see [`validate_homeserver_mode`].
    #[serde(default)]
    homeserver_mode: HomeserverMode,
    /// Whether to post envelope-v1 §5.1's visible "unknown persona" ack when a
    /// human message starts with `@token` and `token` names no local persona
    /// (issue #195). Default `true`, today's behaviour: in an agent room a typo
    /// must not misdeliver silently. Set `false` for a daemon sharing a room with
    /// people who address *each other* (`@alice can you look`). There every such
    /// line would otherwise draw an ack from the bot's account. The message still
    /// falls through to a broadcast either way; only the ack is suppressed.
    #[serde(default = "default_true")]
    unknown_persona_ack: bool,
    /// The `msgtype` envelope events are sent with. Default `"notice"`:
    /// `m.notice`, the Matrix convention for bot output, which clients do not
    /// notify for — so daemon narration stops pinging every room member. An
    /// envelope addressed to a Matrix user id stays `m.text` either way so the
    /// person it is for is still notified. `"text"` restores `m.text` for
    /// every envelope. Receivers accept both (see
    /// [`envelope::EnvelopeMsgtype`]), so daemons on either setting share a
    /// room. Not a schema bump: the new default takes effect without an
    /// operator edit.
    #[serde(default)]
    envelope_msgtype: envelope::EnvelopeMsgtype,
    /// Whether to leave (and forget) a room once the daemon is its only
    /// remaining joined member (issue #201). Default `false` — today's
    /// behavior, in which the bot stays in a room everyone else has left,
    /// re-syncing and re-replaying it forever. When `true`, a room that has
    /// been down to just this daemon for [`leave::ALONE_GRACE`] is left and
    /// forgotten; a rejoin inside that window cancels it, and a
    /// server-notices room is never touched. See `leave.rs`.
    #[serde(default)]
    leave_when_alone: bool,
    /// Optional public-feed egress (#30). Absent = the egress subsystem is
    /// entirely disabled and the daemon behaves identically to before. When
    /// present with a non-empty `rooms` allowlist, `deny_patterns` MUST also be
    /// non-empty or the daemon refuses to boot (fail-safe, per #28).
    #[serde(default)]
    egress: Option<EgressConfig>,
    /// Optional local voice-note transcription (#200). Absent = no `m.audio`
    /// event is ever downloaded, decrypted, or piped anywhere, and an agent
    /// keeps seeing the file name exactly as before. When present, the
    /// configured command must be an absolute local path and the daemon
    /// refuses to boot otherwise — see
    /// [`validate_transcribe_config`](crate::transcribe::validate_transcribe_config).
    #[serde(default)]
    transcribe: Option<TranscribeConfig>,
    /// Optional local text-to-speech (#277). Absent = no reply is ever
    /// synthesized or posted as a voice message, and a `send` that asks
    /// (`"speak": true`) still succeeds and reports `audio_error`. When
    /// present, the configured command must be an absolute local path and
    /// every bound non-zero, or the daemon refuses to boot — see
    /// [`validate_tts_config`](crate::tts::validate_tts_config).
    #[serde(default)]
    tts: Option<TtsConfig>,
    /// Config schema version this file was written against (issue #101,
    /// provisioning parity). Absent defaults to `0` — "predates this
    /// versioning scheme" — and the daemon boots identically either way;
    /// this field exists purely so `scripts/install.sh` can warn an
    /// operator when re-running against a config that predates the
    /// current schema, without silently rewriting it (`install.sh` stays
    /// no-clobber by design). See [`CONFIG_SCHEMA_VERSION`].
    #[serde(default)]
    schema_version: u32,
}

/// Every secret-bearing config field, **defined once** (issue #215). Each
/// also accepts a `<name>_file` credential reference. `--print-config` uses
/// this list for value-based redaction (on top of its key-name rule), and
/// `config_tests::every_sensitive_looking_field_is_a_declared_secret` fails if
/// a field whose name looks secret is added to [`Config`] (or a nested block)
/// without being listed here.
const SECRET_FIELDS: &[config_secrets::SecretField] = &[
    config_secrets::SecretField {
        path: "password",
        kind: config_secrets::SecretKind::Whole,
    },
    config_secrets::SecretField {
        path: "store_passphrase",
        kind: config_secrets::SecretKind::Whole,
    },
    config_secrets::SecretField {
        path: "recovery_passphrase",
        kind: config_secrets::SecretKind::Whole,
    },
    // In practice an ingest secret rides in this URL's query string, which no
    // key-name rule can see — hence `Url`: userinfo and sensitive query
    // parameters are secret, the rest stays readable.
    config_secrets::SecretField {
        path: "egress.sink_url",
        kind: config_secrets::SecretKind::Url,
    },
];

/// The three boot secrets, resolved once from their literal or `*_file` form
/// (issue #215). Deliberately no `Debug`, like [`Config`].
struct BootSecrets {
    password: String,
    store_passphrase: String,
    recovery_passphrase: String,
}

impl BootSecrets {
    /// Resolve each secret before any homeserver I/O. Both forms set, neither
    /// set, or an unreadable/over-permissive file is an error naming the field
    /// and file — never the value.
    fn resolve(config: &Config, config_dir: &std::path::Path) -> Result<Self> {
        let get = |name: &str, literal: &Option<String>, file: &Option<PathBuf>| {
            config_secrets::require_secret(name, literal.as_deref(), file.as_deref(), config_dir)
                .map_err(|err| anyhow::anyhow!(err))
        };
        Ok(Self {
            password: get("password", &config.password, &config.password_file)?,
            store_passphrase: get(
                "store_passphrase",
                &config.store_passphrase,
                &config.store_passphrase_file,
            )?,
            recovery_passphrase: get(
                "recovery_passphrase",
                &config.recovery_passphrase,
                &config.recovery_passphrase_file,
            )?,
        })
    }
}

/// Parse a config file's contents, with an error that never echoes a value
/// from the file (see [`config_secrets::sanitized_parse_error`]).
fn parse_config(raw: &str) -> std::result::Result<Config, String> {
    let sanitize = |err: toml::de::Error| config_secrets::sanitized_parse_error(raw, &err);
    let config: Config = toml::from_str(raw).map_err(sanitize)?;
    // `toml` 1.x reads an integer above `i64::MAX` into a `u64` field, where
    // 0.8 refused it as a parse error (#591). Keep refusing it: `--print-config`
    // cannot render such a value, and `egress.delay_seconds as i64` would wrap
    // it into the past and publish at once. `toml::Value` holds integers as
    // `i64`, so parsing into it fails on exactly those values.
    toml::from_str::<toml::Value>(raw).map_err(sanitize)?;
    Ok(config)
}

/// `safehoused --print-config [--no-redact] [<config.toml>]` (issue #215):
/// print the effective config (defaults filled in) to stdout, redacted by
/// default. Runs before any homeserver I/O and never reads a `*_file`
/// reference — those print as their path, redacted or not.
fn print_config(args: &[String]) -> ExitCode {
    let mut redact = true;
    let mut path: Option<String> = None;
    for arg in args {
        match arg.as_str() {
            "--redact" => redact = true,
            "--no-redact" => redact = false,
            flag if flag.starts_with("--") => {
                eprintln!("safehoused: --print-config: unknown flag {flag}");
                eprintln!("usage: safehoused --print-config [--no-redact] [<config.toml>]");
                return ExitCode::FAILURE;
            }
            other if path.is_none() => path = Some(other.to_owned()),
            _ => {
                eprintln!("usage: safehoused --print-config [--no-redact] [<config.toml>]");
                return ExitCode::FAILURE;
            }
        }
    }
    let Some(path) = path.or_else(|| env::var("SAFEHOUSED_CONFIG").ok()) else {
        eprintln!(
            "usage: safehoused --print-config [--no-redact] [<config.toml>] \
             (or set SAFEHOUSED_CONFIG)"
        );
        return ExitCode::FAILURE;
    };
    let raw = match fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(err) => {
            eprintln!("safehoused: reading {path}: {err}");
            return ExitCode::FAILURE;
        }
    };
    match render_config(&raw, redact) {
        Ok(rendered) => {
            if !redact {
                eprintln!("safehoused: warning: printing the config UNREDACTED (--no-redact)");
            }
            let note = if redact {
                "secrets redacted"
            } else {
                "NOT redacted"
            };
            println!("# safehoused --print-config: effective config from {path} ({note})");
            print!("{rendered}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("safehoused: {path}: {err}");
            ExitCode::FAILURE
        }
    }
}

/// The testable core of [`print_config`].
fn render_config(raw: &str, redact: bool) -> std::result::Result<String, String> {
    let config = parse_config(raw)?;
    let doc = toml::Value::try_from(&config).map_err(|err| format!("rendering config: {err}"))?;
    config_secrets::render_document(doc, SECRET_FIELDS, redact)
}

fn default_true() -> bool {
    true
}

/// The trust model of the homeserver this daemon logs into (issue #198).
///
/// safehouse's defaults assume a *sealed* homeserver (federation off,
/// registration off — D5/D12): every account on it belongs to the operator, so
/// every invite does too, and `on_invite` may safely accept any of them. On a
/// *federated* homeserver that premise is gone — anyone on any server can
/// invite the bot — so accept-any becomes unsafe and `invite_allowlist` stops
/// being optional hardening.
///
/// This is an enum rather than a bare `String` on purpose: `Config` carries
/// `deny_unknown_fields`, and a typo'd *value* should be a deserialize-time
/// error ("unknown variant `federeted`"), never a silent fallback to the
/// permissive mode.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum HomeserverMode {
    /// Federation off, registration off. Every account is the operator's, so
    /// an unrestricted `invite_allowlist` is acceptable. The default — absent
    /// key means this, which is exactly how the daemon behaved before #198.
    #[default]
    Sealed,
    /// Reachable from other homeservers and/or open to registration. Any
    /// stranger can invite the bot, so `invite_allowlist` is mandatory.
    Federated,
}

/// Boot-time fail-safe guard for [`HomeserverMode::Federated`] (issue #198).
///
/// Mirrors `egress::validate_egress_config`: a free function returning
/// `Result<(), String>`, called before the daemon opens a client connection, so
/// a config whose declared trust model contradicts its invite policy fails fast
/// instead of running accept-any against the open internet.
///
/// Note the asymmetry with `on_invite`, which is unchanged: it already enforces
/// `invite_allowlist` whenever it is `Some`. What this adds is *mandatoriness* —
/// under `federated`, an absent or empty allowlist is a boot error rather than
/// an accept-everything policy.
fn validate_homeserver_mode(
    mode: HomeserverMode,
    invite_allowlist: &Option<Vec<String>>,
) -> std::result::Result<(), String> {
    if mode == HomeserverMode::Federated
        && invite_allowlist.as_ref().is_none_or(|list| list.is_empty())
    {
        return Err(
            "homeserver_mode is \"federated\" but invite_allowlist is empty or unset — \
             refusing to accept invites from any user on any homeserver (list the \
             senders whose invites this daemon should join, or set homeserver_mode = \
             \"sealed\" if this homeserver really has federation and registration off)"
                .to_owned(),
        );
    }
    Ok(())
}

/// Load the config and return it with the directory its relative `*_file`
/// references resolve against.
fn load_config() -> Result<(Config, PathBuf)> {
    let path = env::args()
        .nth(1)
        .or_else(|| env::var("SAFEHOUSED_CONFIG").ok())
        .context("usage: safehoused <config.toml> (or set SAFEHOUSED_CONFIG)")?;
    let raw = fs::read_to_string(&path).with_context(|| format!("reading {path}"))?;
    // Not `toml`'s own error Display: it quotes the offending source line,
    // which can be a secret, straight into the journal (#215).
    let config = parse_config(&raw).map_err(|err| anyhow::anyhow!("parsing {path}: {err}"))?;
    Ok((
        config,
        config_secrets::config_dir(std::path::Path::new(&path)),
    ))
}

#[tokio::main]
async fn main() -> ExitCode {
    // Handled before any config/homeserver I/O, so `scripts/install.sh` can
    // query it from a freshly-built binary with no config.toml required yet
    // (issue #101). Single source of truth for CONFIG_SCHEMA_VERSION — the
    // shell script never hand-duplicates the number.
    if env::args().nth(1).as_deref() == Some("--schema-version") {
        println!("{CONFIG_SCHEMA_VERSION}");
        return ExitCode::SUCCESS;
    }
    // Same precedent (#215): a redaction-safe view of the config, with no
    // homeserver I/O and no `*_file` reads.
    if env::args().nth(1).as_deref() == Some("--print-config") {
        let rest: Vec<String> = env::args().skip(2).collect();
        return print_config(&rest);
    }
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("safehoused: fatal: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let (mut config, config_dir) = load_config()?;
    // Advisory only — boot continues either way. A stale schema means a
    // field like `egress` (#30) may exist that this config predates and
    // never picked up automatically, since `scripts/install.sh` is
    // deliberately no-clobber on an existing config.toml.
    if config.schema_version < CONFIG_SCHEMA_VERSION {
        eprintln!(
            "safehoused: warning: config schema_version={} is behind current {} — \
             re-run scripts/install.sh to see what may be missing (this config is NOT \
             modified automatically)",
            config.schema_version, CONFIG_SCHEMA_VERSION
        );
    }
    // Fail fast, before `boot()` opens a client connection: a config that
    // declares a federated homeserver without an invite allowlist would
    // otherwise come up accepting invites from anyone on any server (#198).
    validate_homeserver_mode(config.homeserver_mode, &config.invite_allowlist)
        .map_err(|err| anyhow::anyhow!(err))?;
    // #687: every other check that reads only the config fails fast up here
    // as well — this one, and the `[egress]`, `[transcribe]` and `[tts]`
    // guards below. They used to run after `boot()`, so a typo was reported
    // only once the daemon had logged in and synced: on a first start that
    // registered a device and left a session and a store behind for a daemon
    // that never served an agent, and with the homeserver down the typo was
    // not reported at all. A new check that needs neither the homeserver nor
    // the state directory belongs here, not after `boot()`.
    for persona in &config.personas {
        anyhow::ensure!(
            envelope::valid_persona(persona),
            "invalid persona {persona:?} in config"
        );
    }
    // Before any handler or RPC can send: every envelope event this process
    // writes takes its msgtype from here.
    envelope::set_envelope_msgtype(config.envelope_msgtype);
    // #215: every secret — literal or `*_file` — is resolved here, once,
    // before any homeserver I/O, so a missing/ambiguous/over-permissive
    // reference fails the boot by name instead of halfway through login.
    let secrets = BootSecrets::resolve(&config, &config_dir)?;
    // The egress boot guard runs here too (#687), on the config `Egress::open`
    // is handed after `boot()`. Opening the delay buffer has to wait for the
    // state lock; refusing a feed with no deny patterns does not.
    let egress_config = config
        .egress
        .take()
        .map(|cfg| {
            let cfg = egress::resolve_sink_url(cfg, &config_dir)?;
            egress::validate_egress_config(&cfg)?;
            Ok::<_, String>(cfg)
        })
        .transpose()
        .map_err(|err| anyhow::anyhow!("invalid egress config: {err}"))?;
    // Both `open`s validate their block and build in-memory state: no disk,
    // no homeserver. So they run here (#687) and the results are kept for the
    // wiring after `boot()`, which is where the client they attach to exists.
    let transcriber = config
        .transcribe
        .take()
        .map(|cfg| {
            // For the startup log: `open` expands the command it describes.
            let description = cfg.describe();
            let transcriber = Transcriber::open(cfg).context("initializing transcription")?;
            Ok::<_, anyhow::Error>((transcriber, description))
        })
        .transpose()?;
    let synthesizer = config
        .tts
        .take()
        .map(|cfg| Synthesizer::open(cfg).context("initializing text-to-speech"))
        .transpose()?;
    // #309: one process per state directory. Taken after the checks above,
    // which only read the config and its secret files, and before `boot()`:
    // a second start on a held directory exits here, with the session, the
    // store, the mailbox, the socket and the homeserver all untouched.
    // `--schema-version` and `--print-config` return from `main()` before
    // this and take no lock.
    let state_lock = StateDirLock::acquire(&config.state_dir)?;
    // Held until the process exits, so never dropped: a guard that unlocked
    // when `run()` returns would release while the runtime is still tearing
    // down tasks that hold the store. The kernel releases it at exit.
    std::mem::forget(state_lock);
    let (client, catch_up, markers) = boot(&config, &secrets).await?;

    let mailbox_path = config
        .mailbox_path
        .take()
        .unwrap_or_else(|| config.state_dir.join("mailbox.sqlite3"));
    let mailbox = Mailbox::open(&mailbox_path)
        .with_context(|| format!("opening mailbox store {}", mailbox_path.display()))?;
    let registry = Registry::new(std::mem::take(&mut config.personas), mailbox);
    registry.set_invite_markers(Arc::new(markers));
    let socket_path = config
        .socket_path
        .take()
        .unwrap_or_else(|| config.state_dir.join("safehoused.sock"));

    // Optional public-feed egress (#30). Built only when configured (its boot
    // guard already passed, before `boot()`); otherwise `None` threads through
    // every handler as a no-op, so the daemon runs exactly as it did before
    // this feature existed.
    let egress: EgressHandle = match egress_config {
        Some(cfg) => {
            let db_path = config.state_dir.join("egress.sqlite3");
            let egress = Egress::open(cfg, &db_path).context("initializing egress")?;
            println!(
                "safehoused: egress enabled (delay buffer at {})",
                db_path.display()
            );
            Some(egress)
        }
        None => None,
    };

    // Optional local voice-note transcription (#200). Same shape as egress:
    // wired in only when configured (built, and its boot guard passed, before
    // `boot()`), otherwise `None` threads through `on_message` and the daemon
    // behaves exactly as it did before this feature existed.
    //
    // #231: with it comes the encrypted per-event transcript store (in the
    // state store opened with `store_passphrase`) and the background worker
    // that transcribes old voice notes the `read` op queues, one at a time.
    let transcriber: TranscribeHandle = match transcriber {
        Some((transcriber, description)) => {
            println!("safehoused: voice-note transcription enabled: {description}");
            drop(description);
            let store = TranscriptStore::open(client.clone(), &secrets.store_passphrase)
                .await
                .context("opening the transcript store")?;
            let (voice, backfill) = VoiceNotes::new(transcriber, store);
            let media_client = client.clone();
            tokio::spawn(voice.clone().run_backfill(backfill, move |content| {
                fetch_audio(media_client.clone(), content)
            }));
            registry.set_voice_notes(voice.clone());
            Some(voice)
        }
        None => None,
    };

    // Optional local text-to-speech (#277). Same shape once more: handed to
    // the registry for the `send` op only when configured (built, and its
    // boot guard passed, before `boot()`); otherwise `Registry::tts` stays
    // unset and no reply is ever synthesized.
    if let Some(synth) = synthesizer {
        println!("safehoused: text-to-speech enabled: {}", synth.describe());
        registry.set_tts(synth);
    }

    // Optional `leave_when_alone` watching (#201). Same shape again: `None`
    // unless the operator turned it on, in which case `on_member_change`
    // records when the daemon becomes a room's last member and the spawned
    // enforcer acts on it once the grace period passes.
    let alone_watch: AloneWatchHandle = if config.leave_when_alone {
        println!(
            "safehoused: leave_when_alone enabled (grace {:?}, re-checked every {:?})",
            leave::ALONE_GRACE,
            leave::ALONE_SWEEP_INTERVAL
        );
        Some(Arc::new(AloneWatch::new()))
    } else {
        None
    };

    let contexts = HandlerContexts {
        registry: registry.clone(),
        invite_allowlist: Arc::new(config.invite_allowlist.take()),
        unknown_persona_ack: config.unknown_persona_ack,
        egress,
        transcriber,
        alone_watch,
    };
    // #790: nothing below reads either, and the sync loop runs for as long as
    // the daemon does. Dropped here so the login password and both passphrases
    // are not held until shutdown. This ends ownership; it does not wipe memory.
    drop(secrets);
    drop(config);
    let mut rooms = start_routing(&client, &contexts, catch_up).await;
    let transcription = rooms.deferred.stopper();
    let start_rpc = |stop| tokio::spawn(rpc::serve(client.clone(), registry, socket_path, stop));

    println!("safehoused: entering sync loop (sync v2); ctrl-c to stop");
    // #52: a transient network hiccup during /sync (timeout, DNS failure,
    // connection refused, 5xx, 429) must not kill the daemon — a single
    // `operation timed out` used to propagate straight to `main()`'s fatal path
    // and left the daemon down for days. `resilient_sync` retries those with
    // bounded exponential backoff, reserving a fatal return for genuinely
    // unrecoverable errors (auth/config/unsupported endpoint). ctrl-c / SIGTERM
    // still cancel it mid-backoff via the select! below.
    let sync = resilient_sync(&client, &contexts, &mut rooms);
    run_until_shutdown(sync, start_rpc, async {
        // The note stays queued; the next start transcribes it.
        transcription.stop();
        client
            .encryption()
            .backups()
            .wait_for_steady_state()
            .await?;
        Ok(())
    })
    .await
}

// A fatal sync error can mean the homeserver is unreachable. Give pending
// keys a chance to upload without indefinitely delaying a supervised restart.
const ERROR_FLUSH_TIMEOUT: Duration = Duration::from_secs(15);

async fn run_until_shutdown(
    sync: impl Future<Output = Result<()>>,
    start_rpc: impl FnOnce(tokio::sync::watch::Receiver<()>) -> tokio::task::JoinHandle<Result<()>>,
    flush: impl Future<Output = Result<()>>,
) -> Result<()> {
    // SIGTERM is the routine supervised-stop signal (systemd `stop`, launchctl
    // `bootout`, bare `kill`), so it MUST reach the same clean-shutdown path as
    // ctrl-c below — otherwise the default termination action skips both the
    // socket cleanup and the load-bearing backup flush, leaving any just-minted
    // room key unrecoverable after a store loss (found live in Q-J). The daemon
    // is unix-only by invariant D8, so no cfg(unix) guard is needed. Register
    // before the select! because installation can fail.
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("install SIGTERM handler")?;
    let (stop_connections, connections) = tokio::sync::watch::channel(());
    let mut rpc = start_rpc(connections);
    let exit = tokio::select! {
        result = sync => result,
        result = &mut rpc => result
            .context("rpc task panicked")
            .and_then(|result| result.context("rpc server exited")),
        _ = tokio::signal::ctrl_c() => {
            println!("safehoused: shutdown requested");
            Ok(())
        }
        _ = sigterm.recv() => {
            println!("safehoused: shutdown requested (SIGTERM)");
            Ok(())
        }
    };
    // Dropping a JoinHandle detaches the listener. Stop it first so even
    // an immediate sync failure cannot race a late bind during the flush.
    if !rpc.is_finished() {
        rpc.abort();
        let _ = rpc.await;
    }
    // The listener can no longer spawn handlers. Each established handler
    // holds its receiver until its request future and stream have been dropped.
    let _ = stop_connections.send(());
    stop_connections.closed().await;

    // A room key minted moments ago may not have reached the server-side
    // backup yet; exiting without flushing makes it unrecoverable after a
    // store loss. Found live in Q-J.
    if let Err(cause) = exit {
        match tokio::time::timeout(ERROR_FLUSH_TIMEOUT, flush).await {
            Ok(Ok(())) => println!("safehoused: room-key backup flushed"),
            Ok(Err(err)) => eprintln!("safehoused: room-key backup flush failed: {err:#}"),
            Err(_) => eprintln!(
                "safehoused: room-key backup flush timed out after {ERROR_FLUSH_TIMEOUT:?}"
            ),
        }
        return Err(cause);
    }
    flush.await?;
    println!("safehoused: room-key backup flushed; bye");
    Ok(())
}

/// Shared by SDK membership handlers and ordered timeline delivery.
struct HandlerContexts {
    registry: Arc<Registry>,
    invite_allowlist: Arc<Option<Vec<String>>>,
    unknown_persona_ack: bool,
    egress: EgressHandle,
    transcriber: TranscribeHandle,
    alone_watch: AloneWatchHandle,
}

/// Take a booted client to the point where the live sync loop can start:
/// register the event handlers, reconcile and prune the room list, join the
/// invites the store already holds (#326), rebuild thread state, route the
/// warm-start catch-up batch (#302) — the events `boot`'s own first sync
/// consumed before any of this existed — and only then start the egress
/// publisher.
/// Split out of `run()` so the boot-to-sync sequence can be driven against a
/// controlled homeserver (see `catch_up_tests`).
async fn start_routing(
    client: &Client,
    contexts: &HandlerContexts,
    initial: InitialSync,
) -> RoomTracking {
    client.add_event_handler(on_invite);
    client.add_event_handler(on_member_change);
    // With voice notes enabled, Registry owns a TranscriptStore that holds
    // this client. A strong reference back would keep the SQLite stores
    // open after shutdown. HandlerContexts owns the registry throughout sync.
    client.add_event_handler_context(Arc::downgrade(&contexts.registry));
    client.add_event_handler_context(contexts.invite_allowlist.clone());
    client.add_event_handler_context(contexts.alone_watch.clone());

    // Evict rooms the server no longer considers joined before anything walks
    // the store's room list — otherwise the stale entries below would also be
    // thread-replayed (403 noise) and stay addressable over RPC (#57).
    let markers = contexts.registry.invite_markers();
    reconcile_left_rooms(client, markers.map(Arc::as_ref)).await;

    // #326: an invite that reached no handler is joined here, before the
    // loop starts — a room joined now is thread-replayed like any other.
    join_pending_invites(client, &contexts.invite_allowlist, markers.map(Arc::as_ref)).await;

    // #201: the one-time boot check, before the thread replay below — a room
    // that emptied while this daemon was down is left here rather than having
    // its history replayed and its threads kept alive. The sweep reads each
    // room's own newest leave event, so a long-empty room is past the grace
    // period immediately instead of waiting it out from startup. Then the
    // enforcer task takes over for the life of the process.
    if let Some(watch) = contexts.alone_watch.clone() {
        leave::sweep_alone_rooms(client, &watch, markers.map(Arc::as_ref)).await;
        tokio::spawn(leave::watch_alone_rooms(
            client.clone(),
            watch,
            markers.cloned(),
        ));
    }

    // Rebuild thread state and deliver downtime mail before the first RPC
    // check, or the egress publisher's first opportunity to send.
    let InitialSync {
        mut rooms,
        resumed,
        response,
    } = initial;
    let pass = if resumed {
        Pass::WarmBoot
    } else {
        Pass::ColdBoot
    };
    route_response(client, contexts, response, &mut rooms, pass).await;
    retry_undecryptable(client, contexts, &mut rooms).await;
    // Starts on the first waiting note without waiting for it (#389).
    rooms.deferred.pump(client, contexts).await;
    // Reconciliation and the boot sweep may have left rooms omitted by /sync.
    rooms.joined.retain(|id| {
        client
            .get_room(id)
            .is_some_and(|room| room.state() == RoomState::Joined)
    });

    // The background flush task: it polls the durable delay buffer and writes
    // due, un-retracted rows to the sink. Only spawned when egress is on —
    // and only now (#302). A completion whose publish delay ran out while
    // the daemon was down is due the moment this starts, and the redaction
    // that retracts it may be sitting in the catch-up batch above: started
    // any earlier (the history replay alone can outlast a poll interval),
    // this would publish what its author had already taken back.
    if let Some(egress) = contexts.egress.clone() {
        tokio::spawn(egress.run());
    }
    rooms
}

/// What a queued event brings to its routing (#389).
#[derive(Default)]
struct Turn {
    /// The finished transcription of this note.
    ready: Option<Transcription>,
    /// The event's ID in its room's queue, for one routed from there: a
    /// redaction or edit of it may be waiting behind it. `None` for an event
    /// routed as it arrives, which nothing can be waiting behind.
    queued_id: Option<String>,
}

/// Dispatch the same original (non-state, unredacted) event shapes for sync
/// and recovered history alike. Messages stay raw so malformed optional
/// fields don't prevent delivery of a usable body.
async fn route_timeline_event(
    client: &Client,
    room: &Room,
    contexts: &HandlerContexts,
    raw: &Raw<AnySyncTimelineEvent>,
    turn: Turn,
) {
    #[derive(Deserialize)]
    struct Shape {
        #[serde(rename = "type")]
        event_type: String,
        state_key: Option<serde::de::IgnoredAny>,
        #[serde(default)]
        unsigned: Unsigned,
    }
    #[derive(Default, Deserialize)]
    struct Unsigned {
        redacted_because: Option<serde::de::IgnoredAny>,
    }
    let json = raw.json();
    let Ok(shape) = serde_json::from_str::<Shape>(json.get()) else {
        return;
    };
    if shape.state_key.is_some() || shape.unsigned.redacted_because.is_some() {
        return;
    }
    let registry = &contexts.registry;
    let room_id = room.room_id().as_str();
    match shape.event_type.as_str() {
        "m.room.message" => {
            // A restart can route an event again, and by then it may decrypt.
            if let Ok(Some(id)) = raw.get_field::<String>("event_id") {
                stop_waiting_for_key(&registry.mailbox, room_id, &id).await;
            }
            if let Err(err) = on_message(raw, room, client, contexts, turn).await {
                eprintln!("safehoused: message event in {room_id} could not be routed: {err:#}");
            }
        }
        "m.room.redaction" => {
            on_redaction(registry, contexts.egress.as_deref(), room_id, json.get()).await;
        }
        "m.room.encrypted" => {
            if let Ok(event) = serde_json::from_str::<OriginalSyncRoomEncryptedEvent>(json.get()) {
                on_undecryptable(&event, room, json.get(), registry).await;
            }
        }
        _ => {}
    }
}

/// Whether a sync-loop error should be transparently retried or is fatal (#52).
/// Mirrors `egress.rs`'s `SinkError::{Retryable, Terminal}` split — the in-repo
/// precedent for a recoverable/non-recoverable classification — applied here to
/// `matrix_sdk::Error`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SyncDisposition {
    /// A transient condition — raw transport error (timeout/DNS/connection
    /// refused), `5xx`, or `429`. The sync loop backs off and retries rather
    /// than terminating the daemon.
    Recoverable,
    /// A non-recoverable condition — auth failure (401/403), a bad-request/config
    /// error (other 4xx), an unsupported/unimplemented endpoint, or a non-HTTP
    /// sync error. Propagated to `main()`'s fatal-exit path, preserving pre-#52
    /// behavior for genuinely unrecoverable states.
    Fatal,
}

/// A run of sync failures whose gap from the previous failure exceeds this is
/// treated as a *new* outage: the consecutive-failure counter resets so backoff
/// starts small again, rather than staying pinned at the cap for the rest of the
/// daemon's life after one early blip.
const SYNC_STREAK_RESET: Duration = Duration::from_secs(300);

/// Decide whether a sync error is a transient network condition to retry or a
/// genuine failure to surface fatally. Delegates the actual policy to
/// [`disposition_for_http_status`] so it is unit-testable without a live
/// homeserver or a hand-constructed `matrix_sdk::Error`.
fn classify_sync_error(err: &MatrixError) -> SyncDisposition {
    match err {
        MatrixError::Http(http) => {
            // A server that doesn't implement /sync won't start doing so on a
            // retry — surface it rather than spin forever.
            if http.is_endpoint_not_implemented() {
                return SyncDisposition::Fatal;
            }
            // `None` means there was no Matrix/HTTP *response* at all — a raw
            // transport failure (DNS, connection refused, TLS, timeout: exactly
            // the reported #52 crash) — which is always transient.
            let status = err.as_client_api_error().map(|e| e.status_code.as_u16());
            disposition_for_http_status(status)
        }
        // A non-HTTP sync error (crypto store, etc.) is not a transient network
        // condition; preserve today's surface-and-exit behavior.
        _ => SyncDisposition::Fatal,
    }
}

/// The pure classification core: map the HTTP status of a sync failure to a
/// retry disposition. `None` = a raw transport error with no HTTP response.
fn disposition_for_http_status(status: Option<u16>) -> SyncDisposition {
    match status {
        // No response: DNS/timeout/connection-refused — the #52 crash. Transient.
        None => SyncDisposition::Recoverable,
        // Rate limited, or the homeserver (or a proxy in front of it) is briefly
        // unwell — worth waiting out.
        Some(429) => SyncDisposition::Recoverable,
        Some(s) if (500..=599).contains(&s) => SyncDisposition::Recoverable,
        // Auth: M_UNKNOWN_TOKEN / M_FORBIDDEN etc. surface as 401/403 — retrying
        // with the same (bad) credentials can't help.
        Some(401) | Some(403) => SyncDisposition::Fatal,
        // Any other 4xx means the request itself was rejected on its merits — a
        // config/version problem to surface, not a fault to retry away.
        Some(_) => SyncDisposition::Fatal,
    }
}

/// Consecutive recoverable sync failures, and the backoff each one earns.
#[derive(Default)]
struct FailureStreak {
    consecutive: u32,
    last_failure: Option<Instant>,
}

impl FailureStreak {
    /// Count a failure at `now`: its attempt number, and the seconds to wait
    /// before trying again.
    fn record(&mut self, now: Instant) -> (u32, u64) {
        if self
            .last_failure
            .is_some_and(|prev| now.duration_since(prev) > SYNC_STREAK_RESET)
        {
            self.consecutive = 0;
        }
        self.consecutive = self.consecutive.saturating_add(1);
        self.last_failure = Some(now);
        let backoff = crate::backoff::exponential_backoff_secs(self.consecutive);
        (self.consecutive, backoff)
    }
}

/// Route sync responses as they arrive, until one fails. The SDK's stream
/// never ends, so `Ok` is not expected.
///
/// Record a completed sync only after its room timelines have been routed.
///
/// Finished transcriptions are delivered between sync responses (#389).
async fn sync_until_error(
    client: &Client,
    contexts: &HandlerContexts,
    rooms: &mut RoomTracking,
) -> std::result::Result<(), MatrixError> {
    use futures_util::StreamExt;
    rooms.deferred.pump(client, contexts).await;
    let mut stream = Box::pin(client.sync_stream(SyncSettings::default()).await);
    loop {
        tokio::select! {
            response = stream.next() => {
                let Some(response) = response else { break };
                route_response(client, contexts, response?, rooms, Pass::Live).await;
                // A late room key comes in a sync response of its own.
                retry_undecryptable(client, contexts, rooms).await;
                rooms.deferred.pump(client, contexts).await;
                contexts.registry.record_sync_completed();
            }
            () = rooms.deferred.finished() => {
                rooms.deferred.pump(client, contexts).await;
            }
        }
    }
    Ok(())
}

/// Wait before the next sync attempt, delivering the transcriptions that
/// finish meanwhile (#389).
async fn back_off(
    client: &Client,
    contexts: &HandlerContexts,
    rooms: &mut RoomTracking,
    wait: Duration,
) {
    let sleep = tokio::time::sleep(wait);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            () = &mut sleep => break,
            () = rooms.deferred.finished() => {
                rooms.deferred.pump(client, contexts).await;
            }
        }
    }
}

/// The daemon's live sync loop (#52): retries transient failures with bounded
/// backoff, returning `Err` only for genuinely unrecoverable errors so the
/// existing fatal-exit path still fires for those. Resuming after backoff just
/// re-enters `client.sync_stream`, which reuses the persisted sync token
/// internally, so no bespoke checkpointing is needed.
async fn resilient_sync(
    client: &Client,
    contexts: &HandlerContexts,
    rooms: &mut RoomTracking,
) -> Result<()> {
    let mut failures = FailureStreak::default();
    loop {
        let Err(err) = sync_until_error(client, contexts, rooms).await else {
            return Ok(());
        };
        if classify_sync_error(&err) == SyncDisposition::Fatal {
            return Err(anyhow::Error::new(err).context("sync loop exited (unrecoverable)"));
        }
        let (attempt, backoff) = failures.record(Instant::now());
        eprintln!("safehoused: sync error (attempt {attempt}), retrying in {backoff}s: {err:#}");
        // #85: recorded with the log line, so `status` never drifts from it.
        contexts.registry.record_retry_attempt(attempt, backoff);
        back_off(client, contexts, rooms, Duration::from_secs(backoff)).await;
    }
}

/// Drop store rooms the server says we are not in (#57). A `/leave` performed
/// out-of-band (another client on this account, or a CS-API call while the
/// daemon was down) normally surfaces in the next `/sync` — but if the room
/// was *forgotten* before that sync ran, the server omits it from the response
/// entirely and the store's `Joined` membership survives forever. `/sync` can
/// never repair this, so boot reconciles against the server's own
/// `GET /joined_rooms`. Best-effort: a failed query or eviction is logged and
/// skipped — a stale entry (the status quo) must never block boot.
///
/// The eviction is local (#760): the server has already let go of the room, so
/// there is nothing to ask it for, and `Room::leave()` would also take the
/// daemon out of every predecessor of an upgraded room.
async fn reconcile_left_rooms(client: &Client, markers: Option<&InviteMarkers>) {
    let server: std::collections::HashSet<_> =
        match client.send(joined_rooms::v3::Request::new()).await {
            Ok(response) => response.joined_rooms.into_iter().collect(),
            Err(err) => {
                eprintln!(
                "safehoused: joined-rooms reconciliation skipped (server query failed): {err:#}"
            );
                return;
            }
        };
    for room in client.joined_rooms() {
        if server.contains(room.room_id()) {
            continue;
        }
        let _only_change = leave::lock_room(markers, room.room_id()).await;
        match leave::mark_left(client, &room, markers).await {
            Ok(()) => println!(
                "safehoused: evicted {} — left/forgotten out-of-band, server no longer lists it",
                room.room_id()
            ),
            Err(err) => eprintln!(
                "safehoused: stale room {} could not be evicted (still listed locally): {err:#}",
                room.room_id()
            ),
        }
    }
}

/// Join the invites the store already holds (#326). matrix-sdk hands a sync
/// response to the handlers registered at that moment, and `boot`'s first
/// sync runs before [`on_invite`] exists, so an invite in that response —
/// sent by `scripts/provision-host.sh` before a cold start, or while the
/// daemon was down — is stored as invited and never joined: the homeserver
/// offers it in one sync window only. The store keeps the inviter with the
/// invite, so the decision is the handler's own ([`accept_invite`]) and the
/// allowlist costs no request. A join that failed on an earlier run is
/// retried here, at every start; one that fails now is left for the next.
async fn join_pending_invites(
    client: &Client,
    invite_allowlist: &Option<Vec<String>>,
    markers: Option<&InviteMarkers>,
) {
    for room in client.invited_rooms() {
        let inviter = match room.invite_details().await {
            Ok(invite) => invite.inviter_id,
            Err(err) => {
                eprintln!(
                    "safehoused: pending invite to {} skipped: {err:#}",
                    room.room_id()
                );
                continue;
            }
        };
        accept_invite(&room, &inviter, invite_allowlist, markers).await;
    }
}

/// How far back to walk each room's history on boot when rebuilding thread
/// bookkeeping (§2/§5.2). Only currently-open threads matter, so this is a
/// bound rather than full-history replay — a restart re-establishes routing
/// for recently-active threads without paginating the entire room.
const THREAD_REPLAY_MAX_EVENTS: usize = 500;
// #308: everything replayed must fit in the per-room record of where each
// event went, or a restart would forget the oldest of it as it replayed.
const _: () = assert!(THREAD_REPLAY_MAX_EVENTS <= rpc::RECIPIENTS_PER_ROOM);

/// Seed thread routing from history preceding this room's delivery batch,
/// given as the IDs of its events.
async fn replay_room_history(
    room: &Room,
    registry: &Registry,
    from: Option<String>,
    batch: &std::collections::HashSet<String>,
) {
    match collect_recent_events(room, THREAD_REPLAY_MAX_EVENTS, from, batch).await {
        Ok(events) => {
            if !events.is_empty() {
                // Recover saved routing evidence for events in this replay,
                // including original recipients that history cannot establish.
                let replay_ids = events.iter().filter_map(|event| event["event_id"].as_str());
                let recorded = registry
                    .recorded_thread_targets(room.room_id().as_str(), replay_ids)
                    .await;
                let replayed = events.len();
                replay_thread_events(
                    &mut *registry.threads.lock().await,
                    &registry.personas,
                    room.client().user_id().map(|id| id.as_str()),
                    room.room_id().as_str(),
                    events,
                    &recorded,
                );
                println!(
                    "safehoused: replayed {} event(s) of {} history to rebuild thread state",
                    replayed,
                    room.room_id()
                );
            }
        }
        Err(err) => eprintln!(
            "safehoused: thread-state replay for {} failed \
                 (in-thread routing may be degraded until the next live event): {err:#}",
            room.room_id()
        ),
    }
}

/// Walk `room` backward from `from` (the live edge when absent) over up to
/// `max` decrypted events, and return the ones older than every event named in
/// `batch` as parsed JSON in **chronological** (oldest-first) order — the same
/// order the live sync path observes them, which [`rpc::ThreadState::observe`]
/// depends on (it records the *first* root seen for a `task_id` and the
/// *latest* agent addressed in a thread). Uses the same backward pagination as
/// the `read` RPC op, continuing via the returned `end` token until `max` is
/// reached or history is exhausted.
///
/// `batch` is the IDs of the events still to be routed: the warm-start
/// catch-up batch (#302) and what waits in the room's queue (#442). The
/// history is read after the first sync, so it already contains them.
/// Replaying those events here would show each one, when it is routed moments
/// later, the thread state left by the events *after* it: an un-tokened §5.2
/// reply sent before a thread was handed to another persona would follow the
/// hand-over. Anything newer than the batch is dropped with it — the live
/// sync loop delivers and observes those in order.
///
/// The cutoff is applied as each page arrives (#724). The walk is newest
/// first, so everything held when an event of `batch` turns up is newer than
/// it and is released there, rather than kept until the last page is in.
async fn collect_recent_events(
    room: &Room,
    max: usize,
    mut from: Option<String>,
    batch: &std::collections::HashSet<String>,
) -> Result<Vec<Value>> {
    let mut newest_first: Vec<Value> = Vec::new();
    // Every parsed event counts toward `max`, kept or not. Counting only what
    // is kept would reach further back each time the cutoff drops something,
    // to history older than the window, and could restore a stale route.
    let mut seen = 0;
    while seen < max {
        let mut options = MessagesOptions::backward();
        options.from = from.clone();
        let remaining = max - seen;
        options.limit = (remaining.min(100) as u32).into();
        let page = room.messages(options).await?;
        if page.chunk.is_empty() {
            break;
        }
        for event in page.chunk {
            let Ok(parsed) = serde_json::from_str::<Value>(event.raw().json().get()) else {
                continue;
            };
            seen += 1;
            let in_batch = parsed
                .get("event_id")
                .and_then(Value::as_str)
                .is_some_and(|id| batch.contains(id));
            if in_batch {
                newest_first.clear();
            } else {
                newest_first.push(parsed);
            }
        }
        match page.end {
            Some(token) => from = Some(token),
            None => break, // reached the start of accessible history
        }
    }
    newest_first.reverse();
    Ok(newest_first)
}

/// Replay a chronological slice of room-event JSON through
/// [`rpc::ThreadState::observe`], reconstructing the §2/§5.2 index exactly as
/// `on_message` does for live events: resolve the thread root, resolve the
/// currently-addressed agent from the state rebuilt so far, interpret the
/// envelope (skipping unsupported versions, as the live path drops them), then
/// observe. `events` all come from `room_id`, and every observation is recorded
/// against it, so a `task_id` replayed from one room never supplies the root
/// for a send to another. A redacted message can also appear in history
/// in its encrypted wire form.
///
/// A redacted event can lose both its address and its thread relation.
/// Only a saved thread target can restore both. A retained mailbox delivery
/// can still identify the recipient of that event.
/// Intact events rebuild ordinary thread routing using today's personas.
/// For later edits, record only recipients recoverable from the original
/// event itself or its saved delivery.
///
/// Each event is consumed (#537). Applying an edit rewrites the content, and
/// callers hold the thread-state lock here, so the content is taken out of
/// the event instead of being copied.
fn replay_thread_events(
    threads: &mut rpc::ThreadState,
    personas: &[String],
    own: Option<&str>,
    room_id: &str,
    events: impl IntoIterator<Item = Value>,
    recorded: &std::collections::HashMap<String, mailbox::ThreadTarget>,
) {
    for mut parsed in events {
        // Read before the content is taken below: taking it leaves null,
        // which `is_redacted` reads as a redaction.
        let redacted = is_redacted(&parsed);
        let mut content = parsed
            .get_mut("content")
            .map(Value::take)
            .unwrap_or_default();
        // The event is only read from here on.
        let parsed: &Value = &parsed;
        let Some(event_id) = parsed.get("event_id").and_then(Value::as_str) else {
            continue;
        };
        let delivery = recorded.get(event_id);
        let encrypted = match parsed["type"].as_str() {
            Some("m.room.message") => false,
            Some("m.room.encrypted") if redacted => true,
            Some("m.room.encrypted") => {
                // The saved delivery still tells us where this event went,
                // even though its encrypted content cannot be replayed.
                if let Some(target) = delivery {
                    threads.record_recipient(room_id, event_id, &target.persona);
                }
                continue;
            }
            _ => continue,
        };
        if tts::is_tts_event(&content) {
            continue;
        }
        let replaces = envelope::apply_correction(&mut content);
        let sender = parsed.get("sender").and_then(Value::as_str).unwrap_or("");
        let relation_root = envelope::thread_root_from_content(&content);
        let thread_root = relation_root.unwrap_or(event_id);
        // Without a local record, the encrypted event could have been
        // any event type. Its missing route is the only evidence it adds.
        if encrypted && delivery.is_none() {
            continue;
        }
        let thread_agent = threads.route_for(room_id, thread_root, replaces.as_deref());
        // §7.2: the live path drops unsupported versions, so replay does too.
        let envelope::Inbound::Envelope {
            mut env,
            addressing,
            ..
        } = envelope::from_event_json(&content, sender, personas, thread_agent)
        else {
            continue;
        };
        // A retained mailbox recipient can be an implicit reply to an old
        // address. Only the thread-target record restores ordinary routing.
        let observed_root = match delivery {
            Some(mailbox::ThreadTarget {
                addressed_root: Some(root),
                persona,
            }) if redacted && personas.contains(persona) => {
                env.to.clone_from(persona);
                root.as_str()
            }
            _ => thread_root,
        };
        // A human @address depends on which personas were configured at
        // delivery. Replies and edits may have arrived while the daemon
        // lacked the history that startup can see now.
        let inferred = match addressing {
            _ if redacted => None,
            envelope::Addressing::Carried => Some(env.to.as_str()),
            envelope::Addressing::HumanImplicit
                if replaces.is_none() && relation_root.is_none() =>
            {
                Some("*")
            }
            _ => None,
        };
        let recipient = delivery.map(|target| target.persona.as_str()).or(inferred);
        threads.observe_with_recipient(room_id, observed_root, event_id, &env, recipient);
        if !encrypted && own != Some(sender) {
            threads.observe_inbound_media(
                room_id,
                thread_root,
                relation_root.is_some(),
                sender,
                content["msgtype"] == "m.audio",
            );
        }
    }
}

/// Whether the homeserver marked a full event as redacted, with
/// `unsigned.redacted_because`. The key's presence is the marker, whatever
/// its value: null counts. A missing or malformed `unsigned` has no marker.
fn has_redaction_marker(event: &Value) -> bool {
    event["unsigned"].get("redacted_because").is_some()
}

/// Whether a history event has been redacted: the homeserver says so in
/// `unsigned.redacted_because`, and either way nothing of its content is left.
fn is_redacted(event: &Value) -> bool {
    has_redaction_marker(event) || event["content"].as_object().is_none_or(|c| c.is_empty())
}

/// Cold/warm/recovery boot. The sequence Q-J verified live: build client on an
/// encrypted sqlite store, login or restore, wait for the E2EE init tasks
/// (cross-signing bootstrap via MSC3967), then reconcile recovery state with
/// the mandatory passphrase.
async fn boot(
    config: &Config,
    secrets: &BootSecrets,
) -> Result<(Client, InitialSync, InviteMarkers)> {
    let store_dir = config.state_dir.join("store");

    // The lock holder tightens existing state before opening the store.
    let existing_session =
        state_dir::prepare_session(&config.state_dir, |line| eprintln!("safehoused: {line}"))?;

    // Store and session blob are one unit. A store without its session is
    // undecryptable; refuse to guess (open-questions Q-B).
    if store_dir.exists() && existing_session.is_none() {
        bail!(
            "store exists but session.json is missing — the store is undecryptable; \
             wipe {} and cold-start (recovery passphrase will restore keys)",
            config.state_dir.display()
        );
    }
    // A first start makes the store before it has a session to save with it.
    // If it fails in between, the check above would refuse what it left on
    // every later start, so it removes the store it made (#644). Only ever
    // that one: nothing was at the path, not even a dangling symlink, which
    // `exists` cannot see, and the state directory lock keeps every other
    // daemon out.
    let store_is_new = existing_session.is_none()
        && matches!(
            fs::symlink_metadata(&store_dir),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound
        );

    let (client, markers) = match open_session(config, secrets, &store_dir, existing_session).await
    {
        Ok(client) => client,
        Err(err) => {
            if store_is_new {
                discard_new_store(&store_dir);
            }
            return Err(err);
        }
    };

    client
        .encryption()
        .wait_for_e2ee_initialization_tasks()
        .await;
    let catch_up = initial_sync(&client).await?;

    let recovery = client.encryption().recovery();
    match recovery.state() {
        RecoveryState::Enabled => {}
        RecoveryState::Disabled => {
            // First run ever for this account: mint secret storage guarded by
            // the passphrase. The minted key is intentionally not printed —
            // the passphrase is the operator's handle.
            recovery
                .enable()
                .with_passphrase(&secrets.recovery_passphrase)
                .await?;
            println!("safehoused: recovery enabled with configured passphrase");
        }
        state @ (RecoveryState::Incomplete | RecoveryState::Unknown) => {
            println!("safehoused: recovery state {state:?}, recovering with passphrase");
            recovery
                .recover(&secrets.recovery_passphrase)
                .await
                .context("recovery failed — check the configured recovery passphrase and retry")?;
        }
    }

    let device = client
        .encryption()
        .get_own_device()
        .await?
        .context("own device not found")?;
    if !device.is_cross_signed_by_owner() {
        bail!(
            "device {} failed to self-sign — refusing to run insecure \
             (would be excluded by Element ~Oct 2026)",
            device.device_id()
        );
    }
    println!(
        "safehoused: {} device {} cross-signed; backup {:?}",
        client.user_id().context("no user id")?,
        device.device_id(),
        client.encryption().backups().state()
    );
    Ok((client, catch_up, markers))
}

/// Open the store and give the client its session: the one saved by an
/// earlier start, or a new login whose session is saved here. Once this
/// returns `Ok`, store and session are both on disk. On an error the client is
/// dropped before this returns.
async fn open_session(
    config: &Config,
    secrets: &BootSecrets,
    store_dir: &std::path::Path,
    existing_session: Option<fs::File>,
) -> Result<(Client, InviteMarkers)> {
    let (stores, markers) = matrix_store::open(store_dir, Some(&secrets.store_passphrase)).await?;
    let client = Client::builder()
        .homeserver_url(&config.homeserver)
        .store_config(stores)
        // All three default to off; a daemon missing them silently breaks when
        // Element's insecure-device exclusion lands (~Oct 2026).
        .with_encryption_settings(EncryptionSettings {
            auto_enable_cross_signing: true,
            auto_enable_backups: true,
            backup_download_strategy: BackupDownloadStrategy::OneShot,
        })
        .build()
        .await?;

    if let Some(file) = existing_session {
        let session: MatrixSession = serde_json::from_reader(std::io::BufReader::new(file))?;
        client.restore_session(session).await?;
        println!("safehoused: warm start");
    } else {
        // Password login, not token restore: it supplies AuthData::Password to
        // the cross-signing bootstrap, so we don't depend solely on MSC3967.
        client
            .matrix_auth()
            .login_username(&config.username, &secrets.password)
            .initial_device_display_name("safehoused")
            .await?;
        let session = client
            .matrix_auth()
            .session()
            .context("no session after login")?;
        let session_path = state_dir::session_path(&config.state_dir);
        state_dir::write_session(&session_path, &serde_json::to_string(&session)?)
            .with_context(|| format!("writing {}", session_path.display()))?;
        println!("safehoused: cold start, new device");
    }
    Ok((client, markers))
}

/// Remove the store a first start created and then saved no session for, so
/// that the next start is a first start again. The caller establishes that
/// the store is this start's own.
fn discard_new_store(store_dir: &std::path::Path) {
    match fs::remove_dir_all(store_dir) {
        Ok(()) => eprintln!(
            "safehoused: first start failed before its session was saved; removed the \
             store it created at {}",
            store_dir.display()
        ),
        // It failed before it created one.
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => eprintln!(
            "safehoused: warning: first start failed before its session was saved, and the \
             store it created could not be removed ({err}); delete {} before starting again",
            store_dir.display()
        ),
    }
}

/// The room is invite-only from our side: the sealed homeserver has no open
/// registration, so by default any invite comes from a user the operator
/// controls and is accepted. When `invite_allowlist` (issue #39) is
/// configured, only invites from a sender in that list are joined — an
/// explicit opt-in tightening of this default, not a change to it.
///
/// The one place that decision is made, for an invite arriving live
/// ([`on_invite`]) and one the store already holds ([`join_pending_invites`])
/// alike, so the two cannot drift.
///
/// The join waits for a leave of the same room that is under way, and holds off
/// the next one until the store has recorded whose invite this was (#760).
async fn accept_invite(
    room: &Room,
    inviter: &UserId,
    invite_allowlist: &Option<Vec<String>>,
    markers: Option<&InviteMarkers>,
) {
    if let Some(allowlist) = invite_allowlist.as_ref() {
        if !allowlist.iter().any(|u| u == inviter.as_str()) {
            println!(
                "safehoused: declining invite to {} from {} (not in invite_allowlist)",
                room.room_id(),
                inviter
            );
            return;
        }
    }
    println!(
        "safehoused: invited to {} by {}, joining",
        room.room_id(),
        inviter
    );
    let _only_change = leave::lock_room(markers, room.room_id()).await;
    if let Err(err) = room.join().await {
        eprintln!("safehoused: joining {} failed: {err:#}", room.room_id());
    }
}

/// A live invite: the stripped `m.room.member` event saying the daemon's own
/// user was invited, in a room the store holds as invited. The decision from
/// there is [`accept_invite`]'s.
async fn on_invite(
    event: StrippedRoomMemberEvent,
    room: Room,
    client: Client,
    Ctx(invite_allowlist): Ctx<Arc<Option<Vec<String>>>>,
    Ctx(registry): Ctx<Weak<Registry>>,
) {
    let Some(registry) = registry.upgrade() else {
        return;
    };
    // #85: counts as liveness too — see `on_message`'s doc comment.
    registry.record_event_received();
    let Some(own_user) = client.user_id() else {
        return;
    };
    if event.state_key != own_user || room.state() != RoomState::Invited {
        return;
    }
    let markers = registry.invite_markers().map(Arc::as_ref);
    accept_invite(&room, &event.sender, &invite_allowlist, markers).await;
}

/// Membership changes in rooms the daemon is already **joined** to (#201).
///
/// `on_invite` above handles the *stripped* member events that arrive with an
/// invite; this is the other half, which had no handler at all until now: joins
/// and leaves in a room the daemon is in. Its only job is to record whether the
/// daemon has just become the room's last joined member, stamped with the
/// *event's* own `origin_server_ts` rather than the time this handler ran, so
/// the grace period is measured from when the room actually emptied.
///
/// Acting on that record is `leave::sweep_alone_rooms`'s job, on a timer — a
/// leave fired straight from here could not tell "they are gone" from "they are
/// coming right back", which is exactly what the grace period exists to
/// distinguish. With `leave_when_alone` off (the default) the context is `None`
/// and this returns immediately after the liveness bookkeeping.
async fn on_member_change(
    event: OriginalSyncRoomMemberEvent,
    room: Room,
    client: Client,
    Ctx(alone_watch): Ctx<AloneWatchHandle>,
    Ctx(registry): Ctx<Weak<Registry>>,
) {
    let Some(registry) = registry.upgrade() else {
        return;
    };
    // #85: counts as liveness too — see `on_message`'s doc comment.
    registry.record_event_received();
    let Some(watch) = alone_watch.as_ref() else {
        return;
    };
    if room.state() != RoomState::Joined {
        // Includes the daemon's own leave (automatic or via the `leave` op):
        // stop tracking a room it is no longer in, so the watch cannot
        // accumulate entries for rooms the sweep will never visit again.
        watch.clear(room.room_id().as_str());
        return;
    }
    let Some(own_user) = client.user_id() else {
        return;
    };
    let room_id = room.room_id().to_string();
    let alone = match leave::daemon_is_alone(&room, own_user).await {
        Ok(alone) => alone,
        Err(err) => {
            eprintln!("safehoused: alone-check for {room_id} skipped: {err:#}");
            return;
        }
    };
    let was_tracked = watch.alone_since(&room_id).is_some();
    let observation = alone.then(|| leave::systime_from_ms(event.origin_server_ts));
    let since = watch.observe(&room_id, observation);
    match (since, was_tracked) {
        // Newly alone: say so now, with the deadline, rather than only
        // reporting the leave ten minutes later.
        (Some(since), false) => println!(
            "safehoused: now the only member of {room_id} (alone since {}) — leaving in {:?} \
             unless someone rejoins",
            leave::rfc3339_utc(since),
            watch.grace()
        ),
        // Someone came back inside the window; the clock is reset.
        (None, true) => println!("safehoused: no longer alone in {room_id} — not leaving"),
        _ => {}
    }
}

/// The live `{"event":"message"}` line pushed to every connected agent for
/// one dispatched room event. The `envelope` is the daemon's decoded and
/// normalized one — §3's `in_reply_to` and any extension fields included
/// (#323) — so a connected agent sees exactly what a later `check` or `read`
/// would hand it. The event's native Matrix metadata is not here; it rides
/// only on `check` entries (§7a).
fn message_event(
    room_id: &str,
    room_name: Option<String>,
    sender: &str,
    event_id: &str,
    env: &envelope::Envelope,
) -> Value {
    json!({
        "event": "message",
        "room_id": room_id,
        "room_name": room_name,
        "sender": sender,
        "event_id": event_id,
        "envelope": env,
    })
}

async fn on_message(
    raw: &Raw<AnySyncTimelineEvent>,
    room: &Room,
    client: &Client,
    contexts: &HandlerContexts,
    turn: Turn,
) -> Result<()> {
    // Validate identity and the required message fields. Like `read`, interpret
    // optional content (mentions, relations, media) only where it's used.
    #[derive(Deserialize)]
    struct Message {
        event_id: OwnedEventId,
        sender: OwnedUserId,
        content: Value,
    }
    let event: Message = serde_json::from_str(raw.json().get())?;
    let event_id = event.event_id.as_str();
    let mut content = event.content;
    for field in ["msgtype", "body"] {
        if !content[field].is_string() {
            bail!("message content requires a string `{field}`");
        }
    }
    let registry = &contexts.registry;
    // #85: any room event is evidence of life — narration chatter, not only
    // completions, is the sensitive liveness signal (it's far more frequent),
    // so this is recorded unconditionally, before any early return below.
    registry.record_event_received();
    let own_event = Some(event.sender.as_ref()) == client.user_id();
    // #277: a daemon-synthesized voice reply — this daemon's own, or a peer
    // safehoused's — is a copy of text that has already been through here.
    // It is never transcribed (that would "deliver" the text a second time
    // as if the human had said it), never synthesized into an envelope, and
    // never filed into a mailbox: `from_event_json` would otherwise invent a
    // human-style envelope for it and every local persona would hear the
    // bot's own speech as a message from the bot's account.
    if tts::is_tts_event(&content) {
        return Ok(());
    }

    // #308: a human's edit. Its top-level `body` is fallback text (the new
    // text behind `* `); read as written it addressed nobody, got no
    // unknown-persona ack, and reached every persona as an unlinked
    // broadcast. From here on `content` is the message the edit turns its
    // target into, and `replaces` names that target. Before the first read
    // of `body`, so the log line, §5 synthesis and `matrix` all see the
    // corrected text. The egress retraction below still sees the edit: the
    // `m.replace` relation is left in place.
    let replaces = envelope::apply_correction(&mut content);

    // #200: voice notes. An `m.audio` event's Matrix `body` is just a file
    // name, so without this an agent behind the socket receives "Voice
    // message.ogg" and nothing it can act on. When `[transcribe]` is
    // configured, the attachment is downloaded and decrypted *here* — this
    // daemon holds the room keys, so no other component can — and `body` is
    // rewritten to the transcript before envelope synthesis runs. Everything
    // downstream (§5 synthesis, §7 routing, the mailbox, egress) then treats
    // it like any other human message; `from_event_json` stays entirely
    // unaware that audio exists. The original event remains the source of
    // truth and is never modified; the transcript is daemon-derived.
    //
    // Scope choice (issue #200's second open question): this runs for every
    // `m.audio` event observed, *before* §7 decides who the envelope reaches
    // — including in rooms the daemon only mirrors. Transcribing uniformly
    // keeps delivery decisions in the one place that already makes them
    // rather than introducing a second, divergent notion of "will this reach
    // an agent". Transcription stays off entirely unless configured.
    let transcript_to_post = transcribe_audio_body(
        contexts.transcriber.as_ref(),
        client,
        event_id,
        room.room_id().as_str(),
        &mut content,
        turn.ready,
    )
    .await;

    if !own_event {
        println!(
            "[{}] {}: {}",
            room.name().unwrap_or_else(|| room.room_id().to_string()),
            event.sender,
            // The (possibly transcribed) body, so the mirror log shows what
            // the agents were given rather than a file name.
            content["body"].as_str().unwrap_or_default()
        );
    }

    // §5.2: resolve the thread this event belongs to (its own id, unless it
    // explicitly relates to an earlier root via `m.thread`) and, from prior
    // observations, which persona is currently addressed there — used only
    // for human-message synthesis below, ignored for events that already
    // carry an envelope. §5.4: an edit is routed by what it replaces
    // instead, to wherever that event went (`ThreadState::route_for`).
    let relation_root = envelope::thread_root_from_content(&content);
    let thread_root = relation_root.unwrap_or(event_id);
    // Copied out, so the thread-state lock is not held while the event is
    // decoded or an unsupported version is reported.
    let thread_agent = registry
        .threads
        .lock()
        .await
        .route_for(room.room_id().as_str(), thread_root, replaces.as_deref())
        .map(str::to_owned);

    // §7.2/§9: gate on envelope version. An unsupported `v` is never dispatched
    // or guess-parsed — it is logged and surfaced to the human once per sender.
    let (env, unknown_persona) = match envelope::from_event_json(
        &content,
        event.sender.as_str(),
        &registry.personas,
        thread_agent.as_deref(),
    ) {
        envelope::Inbound::Envelope {
            env,
            unknown_persona,
            ..
        } => (env, unknown_persona),
        envelope::Inbound::UnsupportedVersion(v) => {
            eprintln!(
                "safehoused: ignoring unsupported envelope version {v} from {} in {} (event {event_id})",
                event.sender,
                room.room_id()
            );
            if registry
                .mark_unsupported_surfaced(event.sender.as_str(), v)
                .await
            {
                surface_unsupported_version(room, client, event.sender.as_str(), v).await;
            }
            return Ok(());
        }
    };

    // Record this event's contribution to thread state (§2 task_id -> root,
    // §5.2 root -> current agent) before dispatching, so a same-tick reply
    // (e.g. this daemon's own subsequent `send`) already sees it.
    let addressed_thread = {
        let mut threads = registry.threads.lock().await;
        let addressed = threads.observe(room.room_id().as_str(), thread_root, event_id, &env);
        if !own_event {
            threads.observe_inbound_media(
                room.room_id().as_str(),
                thread_root,
                relation_root.is_some(),
                event.sender.as_str(),
                content["msgtype"] == "m.audio",
            );
        }
        addressed
    };
    // #302: keep who this thread now addresses where a restart can find it
    // even if this event is later redacted — the boot replay cannot read a
    // `to` out of content that is gone. Best-effort, like the replay itself:
    // a failed write costs that one fallback, not this delivery.
    if addressed_thread {
        if let Err(err) = registry
            .mailbox
            .record_thread_target(room.room_id().as_str(), thread_root, &env.to, event_id)
            .await
        {
            eprintln!(
                "safehoused: recording the thread target of {event_id} in {} failed: {err:#}",
                room.room_id()
            );
        }
    }

    // §7 refined: own events still dispatch to local agents, skipping only the
    // authoring persona — that's how same-host agent-to-agent traffic flows
    // while staying loop-free. The push is built only if a socket gets it
    // (#440): none is connected while a restart delivers its downtime mail.
    registry.dispatch(
        || {
            message_event(
                room.room_id().as_str(),
                room.name(),
                event.sender.as_str(),
                event_id,
                &env,
            )
        },
        own_event,
        &env.from,
    );

    // D16/D17: the durable mailbox write. Unlike the live push above, this
    // always runs — receipt must not depend on any agent being connected.
    // Resolution (direct address / broadcast / not-ours-to-keep) is
    // `mailbox_recipients`, per envelope-v1 §7.
    // #194: Matrix addressing metadata (mentions, pills, reply-to, thread
    // root) from the raw content, plus room-state facts the content lacks.
    // `joined_members` is the SDK's cached room summary (kept current by
    // sync), not a live query; the display name comes from the local member
    // store only (`get_member_no_sync`, no network on the delivery path).
    // #438: it exists only for the mailbox, which builds it once, and only
    // for an event it files — not for one no local persona receives.
    let matrix = async {
        let mut matrix = envelope::matrix_meta_from_content(&content);
        matrix.joined_members = Some(room.joined_members_count());
        matrix.sender_display_name = room
            .get_member_no_sync(&event.sender)
            .await
            .ok()
            .flatten()
            .and_then(|m| m.display_name().map(str::to_owned));
        matrix
    };
    if let Err(err) = registry
        .mailbox
        .deliver_with_matrix(
            &registry.mailbox_recipients(own_event, &env),
            room.room_id().as_str(),
            event_id,
            event.sender.as_str(),
            &env,
            matrix,
        )
        .await
    {
        eprintln!(
            "safehoused: mailbox delivery failed for event {event_id} in {}: {err:#}",
            room.room_id()
        );
    }

    // #30: public-feed egress. Only runs when configured; the allowlist +
    // is_allowlisted gate lives inside `consider`. A native edit (`m.replace`)
    // of a source event inside its delay window suppresses the pending
    // completion — the same "undo" a human has in Element — so an edit is
    // routed to `retract` rather than treated as a fresh completion to queue.
    // A superseded event is not queued for publication; what supersedes it
    // was retracted on arrival.
    //
    // #738: whether a redaction or edit of this event is waiting behind it
    // in the queue. Only the feed and the transcript notice below act on the
    // answer, so the queue is asked once, here, and only when one of them
    // would otherwise go ahead: not for every event routed from the queue.
    // Still current this late: the sync task alone changes the queue, and it
    // is here, with this event at the head until routing returns
    // (`deferred.rs`). A failed read is taken as "no", as it always was.
    let superseded = match turn.queued_id.as_deref() {
        Some(queued_id) if contexts.egress.is_some() || transcript_to_post.is_some() => registry
            .mailbox
            .deferred_targets(room.room_id().as_str(), queued_id)
            .await
            .unwrap_or(false),
        _ => false,
    };
    if let Some(egress) = contexts.egress.as_ref().filter(|_| !superseded) {
        let room_id = room.room_id().as_str().to_owned();
        if let Some(target) = envelope::edit_target(&content) {
            if let Err(err) = egress.retract(&room_id, &target).await {
                eprintln!(
                    "safehoused: egress retract (edit of {target}) in {room_id} failed: {err:#}"
                );
            }
        } else if let Err(err) = egress.consider(&room_id, event_id, &env).await {
            eprintln!(
                "safehoused: egress consider for event {event_id} in {room_id} failed: {err:#}"
            );
        }
    }

    // §5.1: a human addressed an unknown persona — post a visible ack rather
    // than let the message silently fall back to a no-wake broadcast. The ack
    // itself carries a real envelope, so the next sync round-trips through
    // the early-return branch of `from_event_json` above and never re-enters
    // this path.
    // #195: suppressible for a daemon in a room of people talking to each other.
    if let Some(token) = unknown_persona.filter(|_| contexts.unknown_persona_ack) {
        let ack = envelope::unknown_persona_ack(&env.from, &token, &registry.personas);
        let content = envelope::to_event_content(&ack, None);
        if let Err(err) = room.send_raw("m.room.message", content).await {
            eprintln!(
                "safehoused: failed to post unknown-persona ack for @{token} in {}: {err:#}",
                room.room_id()
            );
        }
    }

    // #200: with `post_transcript = true`, echo the transcript back into the
    // room under the voice note so the humans can see exactly what the agents
    // were handed (and spot a mis-transcription). `None` whenever
    // transcription is off, the event was not audio, it failed, or the option
    // is off — see `transcribe_audio_body`. Nor is it the transcript of
    // something already taken back or replaced.
    if let Some(transcript) = transcript_to_post.filter(|_| !superseded) {
        post_transcript_notice(
            room,
            event.sender.as_str(),
            thread_root,
            event_id,
            &transcript,
        )
        .await;
    }
    Ok(())
}

/// #200: post a transcript back into the room as a **threaded notice** under
/// the voice note. `m.notice` (not `m.text`) is the Matrix convention for a
/// bot's derived commentary, and Element renders it muted so it reads as
/// annotation rather than as something a human said.
///
/// It carries a real v1 envelope, like every other daemon-authored message
/// (`unknown_persona_ack`'s precedent): a notice *without* one would come back
/// through `on_message` and be synthesized as a human chat from the daemon's
/// own account.
///
/// It is addressed `to` the **voice note's sender** — a Matrix user id, never a
/// persona — exactly as `unknown_persona_ack` is. That is load-bearing, not
/// cosmetic: §7 routing matches `to` against the local persona list, so a
/// human's MXID matches nothing and the notice reaches no mailbox. The agents
/// already have the transcript (it *is* the voice note's body); re-broadcasting
/// it as an `ack` would put the same text in every persona's mailbox a second
/// time. This copy is the humans'. Send failures are logged, never fatal.
async fn post_transcript_notice(
    room: &Room,
    sender: &str,
    thread_root: &str,
    event_id: &str,
    transcript: &str,
) {
    let env = envelope::Envelope::new(
        envelope::DAEMON_PERSONA,
        sender,
        "ack",
        format!("🎙 transcript: {transcript}"),
    );
    let mut content =
        envelope::to_event_content(&env, Some(envelope::thread_relation(thread_root, event_id)));
    content["msgtype"] = Value::String("m.notice".to_owned());
    if let Err(err) = room.send_raw("m.room.message", content).await {
        eprintln!(
            "safehoused: failed to post transcript notice for {event_id} in {}: {err:#}",
            room.room_id()
        );
    }
}

/// #200: if `content` is an `m.audio` event and transcription is configured,
/// replace its `body` (a file name) with a transcript-derived body before
/// envelope synthesis sees it. Returns the bare transcript **only** when it
/// succeeded *and* `post_transcript` is on, i.e. exactly when the caller
/// should echo it back into the room.
///
/// Leaves `content` untouched when transcription is off or the message isn't
/// `m.audio`.
///
/// Never returns an error: a failure rewrites `body` to the file name plus a
/// visible "transcription failed" note (see
/// [`transcribe::fallback_body`]) and logs the reason. Silently dropping a
/// human's voice note, or delivering it as an unexplained file name, are both
/// worse than a noisy body.
///
/// #231: a final outcome (a transcript, or a failure a retry cannot change)
/// is stored under the event id so the `read` op returns the same body. A
/// transient failure (download error, killed or crashed transcriber, ...) is
/// delivered with its note but not stored, so a later `read` can backfill the
/// transcript. A live note never waits behind a backfill run: it cancels it
/// (`Transcriber::transcribe`). An event that already has a stored
/// body (a `read` backfilled it first, or the event is seen again) reuses it
/// and is not transcribed a second time; its transcript is not re-posted.
async fn transcribe_audio_body(
    voice: Option<&Arc<VoiceNotes>>,
    client: &Client,
    event_id: &str,
    room_id: &str,
    content: &mut Value,
    ready: Option<Transcription>,
) -> Option<String> {
    let voice = voice?;
    let transcriber = voice.transcriber();
    let note = transcribe::audio_note_from_content(content)?;
    if let Some(body) = voice.stored(event_id).await {
        transcribe::apply_body(content, &body);
        return None;
    }
    // The queue holds backfill through the store write for a ready note.
    // If it couldn't take the note, keep the same hold here so a waiting
    // job sees the live outcome when it checks the store (#678).
    let _until_stored = ready.is_none().then(|| transcriber.hold_backfill());
    let outcome = match ready {
        Some(outcome) => outcome,
        None => {
            transcriber
                .transcribe(&note, || fetch_audio(client.clone(), &*content))
                .await
        }
    };

    transcribe::apply_body(content, outcome.body());
    voice.persist(event_id, &outcome).await;

    match outcome {
        Transcription::Transcribed { transcript, .. } => {
            println!(
                "safehoused: transcribed {event_id} ({} in {room_id})",
                note.filename
            );
            transcriber.post_transcript().then_some(transcript)
        }
        Transcription::Fallback { reason, kind, .. } => {
            eprintln!(
                "safehoused: {event_id} in {room_id} not transcribed ({}): {reason}{}",
                note.filename,
                if kind.is_final() {
                    ""
                } else {
                    " (not stored; a later read retries)"
                }
            );
            None
        }
    }
}

/// Download and decrypt an `m.audio` event's media from its raw `content`:
/// the live path and the `read` backfill (#231) both go through here.
///
/// `use_cache: false`: the media store would otherwise persist decrypted
/// voice-note audio on disk for a one-shot read. The transcript is the
/// artifact worth keeping; the plaintext audio is not.
///
/// `content` is a `Value` or a `&Value`. The live path still needs its
/// content afterwards and lends it; the queue and the backfill give theirs
/// up, so it is freed by the parse rather than held through the download.
async fn fetch_audio<'de, D>(client: Client, content: D) -> std::result::Result<Vec<u8>, String>
where
    D: Deserializer<'de, Error = serde_json::Error>,
{
    // Only the media needs a typed parse. Mentions and relations don't
    // affect the download, even on an edited note.
    let msgtype = MessageType::deserialize(content)
        .map_err(|err| format!("the event content is not a message: {err}"))?;
    let MessageType::Audio(audio) = &msgtype else {
        return Err("the event is not m.audio".to_owned());
    };
    client
        .media()
        .get_file(audio, false)
        .await
        .map_err(|err| format!("{err:#}"))?
        .ok_or_else(|| "the event carries no media source".to_owned())
}

/// #229: the target of an `m.room.redaction`, read from raw event JSON —
/// `content.redacts` in v11+ (the modern authoritative field, checked first),
/// top-level `redacts` pre-v11. `None` when the event is unparseable or
/// carries no usable target (absent, empty, or not a string): an invalid
/// redaction produces no deletion notification.
fn redaction_target(raw: &str) -> Option<String> {
    let parsed: Value = serde_json::from_str(raw).ok()?;
    parsed
        .get("content")
        .and_then(|c| c.get("redacts"))
        .and_then(Value::as_str)
        .or_else(|| parsed.get("redacts").and_then(Value::as_str))
        .filter(|t| !t.is_empty())
        .map(str::to_owned)
}

/// Resolve the target once for key cancellation, mailbox delivery and feed
/// retraction. Every persona gets the deletion signal before and independently
/// of the retraction (envelope-v1 §7b), which is tried in every room: a
/// completion queued before its room left `[egress].rooms` still publishes.
async fn on_redaction(registry: &Registry, egress: Option<&Egress>, room_id: &str, raw: &str) {
    let Ok(OriginalSyncRoomRedactionEvent {
        event_id, sender, ..
    }) = serde_json::from_str(raw)
    else {
        return;
    };
    let redacts = redaction_target(raw);
    if let Some(target) = &redacts {
        stop_waiting_for_key(&registry.mailbox, room_id, target).await;
    }
    // #85: a typed event counts even if the raw target lookup failed.
    registry.record_event_received();
    let Some(redacts) = redacts else {
        return;
    };
    if let Err(err) = registry
        .mailbox
        .deliver_redaction(
            &registry.personas,
            room_id,
            event_id.as_str(),
            sender.as_str(),
            &redacts,
        )
        .await
    {
        eprintln!(
            "safehoused: redaction mailbox delivery for {event_id} in {room_id} failed: {err:#}"
        );
    }
    if let Some(egress) = egress {
        if let Err(err) = egress.retract(room_id, &redacts).await {
            eprintln!(
                "safehoused: egress retract (redaction of {redacts}) in {room_id} failed: {err:#}"
            );
        }
    }
}

/// Post a human-legible notice to the room that a message used an envelope
/// version this daemon can't speak (§7.2). The notice is itself a valid v1
/// envelope stamped from the daemon's own Matrix user, so Element renders it in
/// the timeline the human is already reading. Send failures are logged, never
/// fatal — surfacing is best-effort.
async fn surface_unsupported_version(room: &Room, client: &Client, sender: &str, v: u64) {
    let from = client
        .user_id()
        .map(|u| u.to_string())
        .unwrap_or_else(|| "safehoused".to_owned());
    let env = envelope::Envelope::new(
        from,
        "*",
        "ack",
        format!(
            "Ignored a message from {sender} using unsupported safehouse envelope version {v} \
             (this daemon speaks v{}). It was not delivered to any agent.",
            envelope::SUPPORTED_VERSION
        ),
    );
    let content = envelope::to_event_content(&env, None);
    if let Err(err) = room.send_raw("m.room.message", content).await {
        eprintln!("safehoused: failed to surface unsupported-version notice for {sender}: {err:#}");
    }
}

/// An event that reaches this handler stayed encrypted after decryption was
/// attempted. Surface it — silence is how key bugs go unnoticed — and keep it
/// for [`retry_undecryptable`]: the room key can arrive after the message (#377).
async fn on_undecryptable(
    event: &OriginalSyncRoomEncryptedEvent,
    room: &Room,
    json: &str,
    registry: &Registry,
) {
    // #85: counts as liveness too — see `on_message`'s doc comment. Arguably
    // the *most* important of the three non-`on_message` handlers to count:
    // an undecryptable event is proof something is arriving on the wire even
    // though it can't be read.
    registry.record_event_received();
    eprintln!(
        "safehoused: UNDECRYPTABLE event {} from {} in {}",
        event.event_id,
        event.sender,
        room.room_id()
    );
    if let Err(err) = registry
        .mailbox
        .keep_undecryptable(room.room_id().as_str(), event.event_id.as_str(), json)
        .await
    {
        eprintln!(
            "safehoused: {} will not be delivered if its key arrives: {err:#}",
            event.event_id
        );
    }
}

/// An event that was read or redacted must not be delivered by a later
/// [`retry_undecryptable`].
async fn stop_waiting_for_key(mailbox: &Mailbox, room_id: &str, event_id: &str) {
    if let Err(err) = mailbox.forget_undecryptable(room_id, event_id).await {
        eprintln!("safehoused: {event_id} may be delivered by a later retry: {err:#}");
    }
}

/// Try the events kept by [`on_undecryptable`] again and deliver the ones that
/// decrypt now, oldest first (#377). Runs between sync responses, so nothing
/// else is being routed. A failed attempt also has the SDK look for the key in
/// the server-side backup, which a later pass then finds.
async fn retry_undecryptable(
    client: &Client,
    contexts: &HandlerContexts,
    rooms: &mut RoomTracking,
) {
    let registry = &contexts.registry;
    let kept = match registry.mailbox.undecryptable().await {
        Ok(kept) => kept,
        Err(err) => {
            eprintln!("safehoused: could not retry undecryptable events: {err:#}");
            return;
        }
    };
    let mut waiting = 0;
    for UndecryptableEvent {
        room_id,
        event_id,
        event,
    } in kept
    {
        let room = RoomId::parse(&room_id)
            .ok()
            .and_then(|id| client.get_room(&id))
            .filter(|room| room.state() == RoomState::Joined);
        let decrypted = match (&room, RawValue::from_string(event)) {
            (Some(room), Ok(json)) => match room.decrypt_event(&Raw::from_json(json), None).await {
                Ok(event) if !event.kind.is_utd() => Some(event.into_raw()),
                _ => {
                    waiting += 1;
                    continue;
                }
            },
            // No longer in the room: not mail for this daemon any more.
            _ => None,
        };
        // Queued before it is forgotten, so a stop cannot lose it (#389).
        // Kept events can be from any room, so each reads its own queue.
        let queued = match (&room, &decrypted) {
            (Some(room), Some(event)) => {
                rooms
                    .deferred
                    .defer(room, contexts, event, true, &mut None)
                    .await
            }
            _ => false,
        };
        // Forgotten first: if this fails, delivering would repeat every sync.
        if let Err(err) = registry
            .mailbox
            .forget_undecryptable(&room_id, &event_id)
            .await
        {
            eprintln!("safehoused: {event_id} not delivered yet: {err:#}");
            waiting += 1;
            continue;
        }
        if let (Some(room), Some(event)) = (room, decrypted) {
            println!("safehoused: room key arrived for {event_id} in {room_id}; delivering it");
            if !queued {
                route_timeline_event(client, &room, contexts, &event, Turn::default()).await;
            }
        }
    }
    registry.record_undecryptable_waiting(waiting);
}

/// Config parsing — in particular the #30 `egress` block. These lock in the
/// fail-safe defaults without a live homeserver: egress is opt-in (absent =
/// `None`, zero behavior change) and its boot guard rejects an allowlisted room
/// with no deny patterns.
#[cfg(test)]
mod config_tests {
    use super::*;
    use crate::test_support::Scratch;

    /// A minimal otherwise-valid config, with `extra` appended for the egress
    /// block (or empty for the no-egress regression case).
    fn config_toml(extra: &str) -> String {
        format!(
            "homeserver = \"https://hs.example\"\n\
             username = \"safehoused\"\n\
             password = \"pw\"\n\
             state_dir = \"/tmp/safehoused\"\n\
             store_passphrase = \"sp\"\n\
             recovery_passphrase = \"rp\"\n\
             {extra}"
        )
    }

    #[test]
    fn unknown_persona_ack_defaults_on_and_can_be_turned_off() {
        // #195: absent keeps envelope-v1 §5.1's ack (today's behaviour).
        let config: Config = toml::from_str(&config_toml("")).unwrap();
        assert!(config.unknown_persona_ack);
        let config: Config = toml::from_str(&config_toml("unknown_persona_ack = false\n")).unwrap();
        assert!(!config.unknown_persona_ack);
    }

    #[test]
    fn envelope_msgtype_defaults_to_notice_and_can_be_set_to_text() {
        let config: Config = toml::from_str(&config_toml("")).unwrap();
        assert_eq!(config.envelope_msgtype, envelope::EnvelopeMsgtype::Notice);
        let config: Config = toml::from_str(&config_toml("envelope_msgtype = \"text\"\n")).unwrap();
        assert_eq!(config.envelope_msgtype, envelope::EnvelopeMsgtype::Text);
        assert!(toml::from_str::<Config>(&config_toml("envelope_msgtype = \"m.text\"\n")).is_err());
    }

    #[test]
    fn leave_when_alone_defaults_off_and_can_be_turned_on() {
        // #201: the load-bearing default. Every config written before this key
        // existed must keep the daemon in a room everyone else has left — the
        // automatic leave is opt-in, never a silent behavior change on
        // upgrade.
        let config: Config = toml::from_str(&config_toml("")).unwrap();
        assert!(!config.leave_when_alone);
        let config: Config = toml::from_str(&config_toml("leave_when_alone = true\n")).unwrap();
        assert!(config.leave_when_alone);
    }

    #[test]
    fn homeserver_mode_defaults_to_sealed_and_leaves_invites_unrestricted() {
        // #198: an existing config has no `homeserver_mode` key at all. It must
        // keep parsing, default to sealed, and — with no invite_allowlist, the
        // pre-#198 accept-any shape — still pass the boot guard.
        let config: Config = toml::from_str(&config_toml("")).unwrap();
        assert_eq!(config.homeserver_mode, HomeserverMode::Sealed);
        assert!(config.invite_allowlist.is_none());
        assert!(validate_homeserver_mode(config.homeserver_mode, &config.invite_allowlist).is_ok());
    }

    #[test]
    fn federated_without_invite_allowlist_is_a_boot_error() {
        // #198: on a federated homeserver anyone on any server can invite the
        // bot, so an absent allowlist must refuse to boot...
        let config: Config =
            toml::from_str(&config_toml("homeserver_mode = \"federated\"\n")).unwrap();
        assert_eq!(config.homeserver_mode, HomeserverMode::Federated);
        let err = validate_homeserver_mode(config.homeserver_mode, &config.invite_allowlist)
            .expect_err("federated with no allowlist must fail the boot guard");
        assert!(err.contains("invite_allowlist"), "{err}");
        assert!(err.contains("federated"), "{err}");

        // ...and so must an explicitly empty one, which is the same hazard
        // written out longhand.
        let config: Config = toml::from_str(&config_toml(
            "homeserver_mode = \"federated\"\n\
             invite_allowlist = []\n",
        ))
        .unwrap();
        assert!(
            validate_homeserver_mode(config.homeserver_mode, &config.invite_allowlist).is_err()
        );
    }

    #[test]
    fn federated_with_a_non_empty_invite_allowlist_boots() {
        let config: Config = toml::from_str(&config_toml(
            "homeserver_mode = \"federated\"\n\
             invite_allowlist = [\"@ops-console:example.com\"]\n",
        ))
        .unwrap();
        assert_eq!(config.homeserver_mode, HomeserverMode::Federated);
        assert!(validate_homeserver_mode(config.homeserver_mode, &config.invite_allowlist).is_ok());
        // `on_invite` is unchanged: the allowlist it enforces is exactly the
        // one the operator configured.
        assert_eq!(
            config.invite_allowlist.as_deref(),
            Some(["@ops-console:example.com".to_owned()].as_slice())
        );
    }

    #[test]
    fn sealed_with_an_empty_invite_allowlist_still_boots() {
        // The guard is scoped to federated mode only — a sealed host that
        // writes `invite_allowlist = []` keeps its pre-#198 behavior (declining
        // every invite) rather than newly failing to boot.
        let config: Config = toml::from_str(&config_toml("invite_allowlist = []\n")).unwrap();
        assert!(validate_homeserver_mode(config.homeserver_mode, &config.invite_allowlist).is_ok());
    }

    #[test]
    fn an_unrecognized_homeserver_mode_is_a_parse_error() {
        // A typo'd value must be a deserialize-time error, never a silent
        // fallback to the permissive mode — that is why this is an enum.
        assert!(
            toml::from_str::<Config>(&config_toml("homeserver_mode = \"federeted\"\n")).is_err()
        );
    }

    #[test]
    fn config_without_egress_leaves_it_disabled() {
        // Regression: a config with no `egress` block parses and the subsystem
        // is off — the daemon must behave identically to before #30.
        let config: Config = toml::from_str(&config_toml("")).unwrap();
        assert!(config.egress.is_none());
    }

    #[test]
    fn config_parses_a_full_egress_block() {
        let config: Config = toml::from_str(&config_toml(
            "[egress]\n\
             rooms = [\"!feed:example\"]\n\
             deny_patterns = [\"secret\"]\n\
             delay_seconds = 30\n\
             sink_path = \"/tmp/feed.jsonl\"\n",
        ))
        .unwrap();
        let egress = config.egress.expect("egress block present");
        assert_eq!(egress.rooms, vec!["!feed:example".to_owned()]);
        assert_eq!(egress.deny_patterns, vec!["secret".to_owned()]);
        assert_eq!(egress.delay_seconds, 30);
        // The boot guard accepts a room paired with a deny pattern.
        assert!(egress::validate_egress_config(&egress).is_ok());
    }

    #[test]
    fn egress_rooms_without_deny_patterns_is_a_boot_error() {
        // The daemon must refuse to boot (via the guard: `run()` calls it
        // before `boot()`, and `Egress::open` again) when a room is opted in
        // but no deny patterns are configured.
        let config: Config = toml::from_str(&config_toml(
            "[egress]\n\
             rooms = [\"!feed:example\"]\n\
             sink_path = \"/tmp/feed.jsonl\"\n",
        ))
        .unwrap();
        let egress = config.egress.expect("egress block present");
        assert!(egress::validate_egress_config(&egress).is_err());
    }

    #[test]
    fn egress_block_parses_sink_url_in_place_of_sink_path() {
        // #31: an existing `sink_path`-only config keeps parsing unchanged
        // (tested above); a new config can instead configure `sink_url` for
        // the outbound HTTP sink, with no `sink_path` at all.
        let config: Config = toml::from_str(&config_toml(
            "[egress]\n\
             rooms = [\"!feed:example\"]\n\
             deny_patterns = [\"secret\"]\n\
             delay_seconds = 30\n\
             sink_url = \"https://feed.example.com/ingest\"\n",
        ))
        .unwrap();
        let egress = config.egress.expect("egress block present");
        assert_eq!(
            egress.sink_url.as_deref(),
            Some("https://feed.example.com/ingest")
        );
        assert!(egress.sink_path.is_none());
        assert!(egress::validate_egress_config(&egress).is_ok());
    }

    #[test]
    fn egress_block_without_any_sink_is_a_boot_error() {
        // #31: an egress block that configures neither sink_path nor sink_url
        // has no publish target — refuse to boot rather than silently no-op.
        let config: Config = toml::from_str(&config_toml(
            "[egress]\n\
             rooms = [\"!feed:example\"]\n\
             deny_patterns = [\"secret\"]\n",
        ))
        .unwrap();
        let egress = config.egress.expect("egress block present");
        assert!(egress::validate_egress_config(&egress).is_err());
    }

    #[test]
    fn config_without_transcribe_leaves_it_disabled() {
        // #200: the load-bearing regression. No `[transcribe]` block means no
        // `m.audio` event is ever downloaded, decrypted, or piped to a
        // subprocess — the daemon behaves exactly as it did before.
        let config: Config = toml::from_str(&config_toml("")).unwrap();
        assert!(config.transcribe.is_none());
    }

    #[test]
    fn config_parses_a_transcribe_block_and_defaults_its_bounds() {
        let config: Config = toml::from_str(&config_toml(
            "[transcribe]\n\
             command = [\"/usr/local/bin/whisper-cli\", \"-m\", \"/opt/ggml-small.en.bin\", \"-f\", \"-\"]\n",
        ))
        .unwrap();
        let transcribe = config.transcribe.expect("transcribe block present");
        assert_eq!(transcribe.command.len(), 5);
        // Every bound has a conservative default, so a minimal block is still
        // fully bounded.
        assert_eq!(transcribe.max_seconds, 600);
        assert_eq!(transcribe.timeout_seconds, 120);
        assert_eq!(transcribe.max_bytes, transcribe::DEFAULT_MAX_BYTES);
        assert!(!transcribe.post_transcript);
        assert_eq!(
            transcribe.backfill_per_read,
            transcribe::DEFAULT_BACKFILL_PER_READ
        );
        assert!(transcribe::validate_transcribe_config(&transcribe).is_ok());
    }

    #[test]
    fn transcribe_block_with_a_path_resolved_command_is_a_boot_error() {
        // The boot guard: what runs against decrypted E2EE audio must be an
        // absolute path, not whatever PATH resolves.
        let config: Config = toml::from_str(&config_toml(
            "[transcribe]\n\
             command = [\"whisper-cli\", \"-f\", \"-\"]\n",
        ))
        .unwrap();
        let transcribe = config.transcribe.expect("transcribe block present");
        assert!(transcribe::validate_transcribe_config(&transcribe).is_err());
    }

    #[test]
    fn transcribe_block_rejects_an_unknown_key() {
        // `deny_unknown_fields` on the block itself, matching [egress]: a
        // typo'd `timeout_second` must fail fast rather than silently leave
        // the default bound in place.
        assert!(toml::from_str::<Config>(&config_toml(
            "[transcribe]\n\
             command = [\"/bin/true\"]\n\
             timeout_second = 5\n",
        ))
        .is_err());
    }

    #[test]
    fn config_without_tts_leaves_it_disabled() {
        // #277: the load-bearing regression. No `[tts]` block means no reply
        // is ever synthesized or posted as a voice message — the daemon
        // behaves exactly as it did before.
        let config: Config = toml::from_str(&config_toml("")).unwrap();
        assert!(config.tts.is_none());
    }

    #[test]
    fn config_parses_a_tts_block_and_defaults_its_bounds() {
        let config: Config = toml::from_str(&config_toml(
            "[tts]\n\
             command = [\"/usr/local/bin/piper-wrapper\"]\n",
        ))
        .unwrap();
        let tts = config.tts.expect("tts block present");
        assert_eq!(tts.command.len(), 1);
        // Every bound has a conservative default, so a minimal block is still
        // fully bounded, and the policy defaults to answering voice notes.
        assert_eq!(tts.when, tts::SpeakWhen::VoiceReply);
        assert_eq!(tts.max_chars, 2000);
        assert_eq!(tts.timeout_seconds, 30);
        assert_eq!(tts.max_bytes, 10_485_760);
        assert_eq!(tts.content_type, "audio/ogg");
        assert!(tts::validate_tts_config(&tts).is_ok());
    }

    #[test]
    fn tts_block_with_a_path_resolved_command_is_a_boot_error() {
        // The boot guard: what runs against E2EE reply text must be an
        // absolute path, not whatever PATH resolves.
        let config: Config = toml::from_str(&config_toml(
            "[tts]\n\
             command = [\"piper\", \"-m\", \"en_US\"]\n",
        ))
        .unwrap();
        let tts = config.tts.expect("tts block present");
        assert!(tts::validate_tts_config(&tts).is_err());
    }

    #[test]
    fn tts_block_rejects_an_unknown_key() {
        assert!(toml::from_str::<Config>(&config_toml(
            "[tts]\n\
             command = [\"/bin/true\"]\n\
             voice = \"en_US\"\n",
        ))
        .is_err());
    }

    #[test]
    fn unknown_config_key_is_rejected() {
        // `deny_unknown_fields` still holds with the new optional field present.
        assert!(toml::from_str::<Config>(&config_toml("bogus_key = true\n")).is_err());
    }

    #[test]
    fn config_without_schema_version_defaults_to_zero() {
        // Regression: every config written before issue #101 has no
        // `schema_version` key at all and must keep parsing — `0` is the
        // "predates this versioning scheme" sentinel, not a parse failure.
        let config: Config = toml::from_str(&config_toml("")).unwrap();
        assert_eq!(config.schema_version, 0);
    }

    #[test]
    fn config_parses_an_explicit_schema_version() {
        let config: Config = toml::from_str(&config_toml("schema_version = 1\n")).unwrap();
        assert_eq!(config.schema_version, 1);
    }

    // ---- #215: credential references and --print-config ------------------

    #[test]
    fn schema_version_is_bumped_for_tts() {
        // 6 was #215's credential references; 7 is #277's `[tts]` block.
        assert_eq!(CONFIG_SCHEMA_VERSION, 7);
    }

    #[test]
    fn the_example_config_parses_and_documents_the_current_schema() {
        let raw = include_str!("../example-config.toml");
        assert!(parse_config(raw).is_ok());
        assert!(
            raw.contains(&format!("# schema_version = {CONFIG_SCHEMA_VERSION}\n")),
            "example-config.toml should show schema_version = {CONFIG_SCHEMA_VERSION}"
        );
        for key in [
            "password_file",
            "store_passphrase_file",
            "recovery_passphrase_file",
            "sink_url_file",
        ] {
            assert!(raw.contains(&format!("# {key} = ")), "{key} undocumented");
        }
    }

    /// A config exactly as written before #215 — literal secrets, schema 5,
    /// a `sink_url` egress block — must keep parsing and resolving unchanged.
    #[test]
    fn a_pre_215_literal_config_still_parses_and_resolves() {
        let raw = "homeserver = \"https://matrix.example.com\"\n\
                   username = \"safehouse-bot\"\n\
                   password = \"change-me\"\n\
                   state_dir = \"/var/lib/safehoused\"\n\
                   store_passphrase = \"change-me-too\"\n\
                   recovery_passphrase = \"change-me-as-well\"\n\
                   personas = [\"writer_agent\"]\n\
                   schema_version = 5\n\
                   [egress]\n\
                   rooms = [\"!feed:example\"]\n\
                   deny_patterns = [\"secret\"]\n\
                   sink_url = \"https://feed.example.com/ingest?key=abc\"\n";
        let config = parse_config(raw).unwrap();
        let secrets = BootSecrets::resolve(&config, std::path::Path::new("/")).unwrap();
        assert_eq!(secrets.password, "change-me");
        assert_eq!(secrets.store_passphrase, "change-me-too");
        assert_eq!(secrets.recovery_passphrase, "change-me-as-well");
        let egress =
            egress::resolve_sink_url(config.egress.unwrap(), std::path::Path::new("/")).unwrap();
        assert_eq!(
            egress.sink_url.as_deref(),
            Some("https://feed.example.com/ingest?key=abc")
        );
        assert!(egress::validate_egress_config(&egress).is_ok());
    }

    /// A self-cleaning scratch dir for a test's secret files (#215).
    fn secret_dir(tag: &str) -> Scratch {
        Scratch::new(&format!("safehoused-215-{tag}"))
    }

    fn file_config(dir: &Scratch, extra: &str) -> String {
        format!(
            "homeserver = \"https://hs.example\"\n\
             username = \"safehoused\"\n\
             password_file = \"{}\"\n\
             state_dir = \"/tmp/safehoused\"\n\
             store_passphrase_file = \"store\"\n\
             recovery_passphrase_file = \"{}\"\n\
             {extra}",
            dir.join("password").display(),
            dir.join("recovery").display(),
        )
    }

    #[test]
    fn file_references_resolve_once_with_a_trailing_newline_stripped() {
        let dir = secret_dir("valid");
        dir.write("password", "pw-from-file\n", 0o600);
        dir.write("store", "sp-from-file\r\n", 0o600);
        dir.write("recovery", "rp-from-file", 0o400);
        let config = parse_config(&file_config(&dir, "")).unwrap();
        // `store_passphrase_file = "store"` is relative: it resolves against
        // the config file's directory.
        let secrets = BootSecrets::resolve(&config, dir.path()).unwrap();
        assert_eq!(secrets.password, "pw-from-file");
        assert_eq!(secrets.store_passphrase, "sp-from-file");
        assert_eq!(secrets.recovery_passphrase, "rp-from-file");
    }

    #[test]
    fn both_literal_and_file_set_is_a_boot_error_naming_the_field() {
        let dir = secret_dir("both");
        dir.write("password", "pw-from-file\n", 0o600);
        dir.write("store", "sp\n", 0o600);
        dir.write("recovery", "rp\n", 0o600);
        let config = parse_config(&file_config(&dir, "password = \"literal-pw-value\"\n")).unwrap();
        let err = BootSecrets::resolve(&config, dir.path())
            .err()
            .expect("both set must fail")
            .to_string();
        assert!(
            err.contains("`password`") && err.contains("`password_file`"),
            "{err}"
        );
        assert!(
            !err.contains("literal-pw-value") && !err.contains("pw-from-file"),
            "{err}"
        );
    }

    #[test]
    fn neither_literal_nor_file_set_is_a_boot_error_naming_the_field() {
        // Parses (so `--print-config` can still show it), but cannot boot.
        let config = parse_config(
            "homeserver = \"https://hs.example\"\n\
             username = \"safehoused\"\n\
             password = \"pw\"\n\
             state_dir = \"/tmp/safehoused\"\n\
             store_passphrase = \"sp\"\n",
        )
        .unwrap();
        let err = BootSecrets::resolve(&config, std::path::Path::new("/"))
            .err()
            .expect("missing recovery passphrase must fail")
            .to_string();
        assert!(err.contains("recovery_passphrase"), "{err}");
        assert!(err.contains("recovery_passphrase_file"), "{err}");
    }

    #[test]
    fn a_missing_or_over_permissive_secret_file_fails_by_name() {
        let dir = secret_dir("bad");
        // `password` file missing entirely.
        dir.write("store", "sp\n", 0o600);
        dir.write("recovery", "rp\n", 0o600);
        let config = parse_config(&file_config(&dir, "")).unwrap();
        let err = BootSecrets::resolve(&config, dir.path())
            .err()
            .expect("missing file must fail")
            .to_string();
        assert!(err.contains("password_file"), "{err}");
        assert!(
            err.contains(&dir.join("password").display().to_string()),
            "{err}"
        );

        // Present but world-readable: refused, contents never echoed.
        dir.write("password", "world-readable-pw\n", 0o644);
        let err = BootSecrets::resolve(&config, dir.path())
            .err()
            .expect("0644 must fail")
            .to_string();
        assert!(err.contains("chmod 600"), "{err}");
        assert!(!err.contains("world-readable-pw"), "{err}");
    }

    #[test]
    fn egress_sink_url_file_resolves_and_conflicts_with_sink_url() {
        let dir = secret_dir("sink");
        let file = dir.write("sink", "https://h/ingest?key=from-file\n", 0o600);
        let block = format!(
            "[egress]\nrooms = [\"!feed:example\"]\ndeny_patterns = [\"x\"]\nsink_url_file = \"{}\"\n",
            file.display()
        );
        let config: Config = toml::from_str(&config_toml(&block)).unwrap();
        let egress = config.egress.unwrap();
        // An unresolved `sink_url_file` still counts as a target.
        assert!(egress::validate_egress_config(&egress).is_ok());
        let resolved = egress::resolve_sink_url(egress, dir.path()).unwrap();
        assert_eq!(
            resolved.sink_url.as_deref(),
            Some("https://h/ingest?key=from-file")
        );
        assert!(resolved.sink_url_file.is_none());

        let both = format!("{block}sink_url = \"https://h/literal?key=literal-secret\"\n");
        let config: Config = toml::from_str(&config_toml(&both)).unwrap();
        let egress = config.egress.unwrap();
        let err = egress::validate_egress_config(&egress).unwrap_err();
        assert!(err.contains("sink_url_file"), "{err}");
        let err = egress::resolve_sink_url(egress, dir.path()).err().unwrap();
        assert!(err.contains("egress.sink_url_file"), "{err}");
        assert!(
            !err.contains("literal-secret") && !err.contains("from-file"),
            "{err}"
        );
    }

    #[test]
    fn egress_config_debug_does_not_print_the_sink_url_secret() {
        let config: Config = toml::from_str(&config_toml(
            "[egress]\nsink_url = \"https://u:pw-in-url@h/i?key=debug-secret\"\n",
        ))
        .unwrap();
        let shown = format!("{:?}", config.egress.unwrap());
        assert!(!shown.contains("debug-secret"), "{shown}");
        assert!(!shown.contains("pw-in-url"), "{shown}");
        assert!(
            shown.contains("https://REDACTED@h/i?key=REDACTED"),
            "{shown}"
        );
    }

    /// Field names a `#[serde(deny_unknown_fields)]` struct accepts, recovered
    /// from serde's own "unknown field `x`, expected one of `a`, `b`" message.
    /// The drift test below asserts on names it must find, so a change to that
    /// message format fails the test rather than emptying the list unnoticed.
    fn struct_field_names<T: serde::de::DeserializeOwned>() -> Vec<String> {
        const PROBE: &str = "__safehoused_field_probe__";
        let Err(err) = toml::from_str::<T>(&format!("{PROBE} = 0\n")) else {
            return Vec::new();
        };
        let Some((_, expected)) = err.message().split_once("expected") else {
            return Vec::new();
        };
        backtick_segments(expected)
            .into_iter()
            .filter(|name| name != PROBE)
            .collect()
    }

    fn backtick_segments(s: &str) -> Vec<String> {
        s.split('`')
            .enumerate()
            .filter(|(i, _)| i % 2 == 1)
            .map(|(_, seg)| seg.to_owned())
            .collect()
    }

    /// The drift guard the issue asks for: a field whose *name* looks secret
    /// (the same key-name rule `--print-config` applies) must be declared in
    /// `SECRET_FIELDS` — directly, or as the `_file` reference of a declared
    /// one — so value-based redaction can never silently miss it. And every
    /// declared secret must exist, with its `_file` sibling.
    #[test]
    fn every_sensitive_looking_field_is_a_declared_secret() {
        let mut fields: Vec<String> = struct_field_names::<Config>();
        assert!(fields.contains(&"homeserver".to_owned()), "{fields:?}");
        fields.extend(
            struct_field_names::<EgressConfig>()
                .into_iter()
                .map(|f| format!("egress.{f}")),
        );
        fields.extend(
            struct_field_names::<TranscribeConfig>()
                .into_iter()
                .map(|f| format!("transcribe.{f}")),
        );
        fields.extend(
            struct_field_names::<TtsConfig>()
                .into_iter()
                .map(|f| format!("tts.{f}")),
        );
        assert!(fields.contains(&"egress.sink_url".to_owned()), "{fields:?}");
        let declared: Vec<&str> = SECRET_FIELDS.iter().map(|f| f.path).collect();
        for field in &fields {
            let leaf = field.rsplit('.').next().unwrap();
            if !config_secrets::is_sensitive_name(leaf) {
                continue;
            }
            let base = field.strip_suffix("_file").unwrap_or(field);
            assert!(
                declared.contains(&base),
                "config field `{field}` looks secret but `{base}` is not in SECRET_FIELDS"
            );
        }
        for path in declared {
            assert!(fields.iter().any(|f| f == path), "{path} is not a field");
            let file = format!("{path}_file");
            assert!(fields.contains(&file), "{path} has no `{file}` reference");
        }
    }

    const ALL_FOUR_SECRETS: &str = "homeserver = \"https://matrix.example.com\"\n\
        username = \"safehouse-bot\"\n\
        password = \"Fixture-Password-1\"\n\
        state_dir = \"/var/lib/safehoused\"\n\
        store_passphrase = \"Fixture-Store-Passphrase-2\"\n\
        recovery_passphrase = \"Fixture-Recovery-Passphrase-3\"\n\
        personas = [\"writer_agent\"]\n\
        [egress]\n\
        rooms = [\"!feed:example\"]\n\
        deny_patterns = [\"secret\"]\n\
        sink_url = \"https://ingest.example.com/v1?key=Fixture-Ingest-Key-4&x=1\"\n";

    const FIXTURE_SECRETS: [&str; 4] = [
        "Fixture-Password-1",
        "Fixture-Store-Passphrase-2",
        "Fixture-Recovery-Passphrase-3",
        "Fixture-Ingest-Key-4",
    ];

    #[test]
    fn print_config_redacts_all_four_secrets_and_keeps_the_rest_readable() {
        let out = render_config(ALL_FOUR_SECRETS, true).unwrap();
        for secret in FIXTURE_SECRETS {
            assert!(!out.contains(secret), "{secret} leaked:\n{out}");
        }
        assert!(out.contains("store_passphrase = \"REDACTED\""), "{out}");
        assert!(out.contains("recovery_passphrase = \"REDACTED\""), "{out}");
        assert!(out.contains("password = \"REDACTED\""), "{out}");
        assert!(
            out.contains("sink_url = \"https://ingest.example.com/v1?key=REDACTED&x=1\""),
            "{out}"
        );
        assert!(out.contains("username = \"safehouse-bot\""), "{out}");
        // Effective config: defaults are filled in.
        assert!(out.contains("homeserver_mode = \"sealed\""), "{out}");
        assert!(out.contains("[egress]"), "{out}");
        // And the redacted output is itself valid TOML.
        assert!(toml::from_str::<toml::Value>(&out).is_ok(), "{out}");
    }

    #[test]
    fn print_config_hides_a_transcribe_argument_that_repeats_an_overlapping_secret() {
        // #689: `password` is the start of `recovery_passphrase`, and the
        // passphrase rides inside a `[transcribe].command` argument. Sorted
        // replacement printed `--unlock=REDACTED-recovery-7742`.
        let raw = "homeserver = \"https://matrix.example.com\"\n\
                   username = \"safehouse-bot\"\n\
                   password = \"fleet-demo\"\n\
                   state_dir = \"/var/lib/safehoused\"\n\
                   recovery_passphrase = \"fleet-demo-recovery-7742\"\n\
                   [transcribe]\n\
                   command = [\"/usr/local/bin/wrap\", \"--unlock=fleet-demo-recovery-7742\"]\n";
        let out = render_config(raw, true).unwrap();
        // The passphrase contains the password, so this covers both secrets.
        assert!(!out.contains("fleet-demo"), "{out}");
        assert!(!out.contains("recovery-7742"), "{out}");
        assert!(out.contains("password = \"REDACTED\""), "{out}");
        assert!(out.contains("recovery_passphrase = \"REDACTED\""), "{out}");
        // Only the item carrying the secret is hidden; the rest of the list stays.
        assert!(
            out.contains("command = [\"/usr/local/bin/wrap\", \"REDACTED\"]"),
            "{out}"
        );
        assert!(toml::from_str::<toml::Value>(&out).is_ok(), "{out}");
    }

    #[test]
    fn print_config_hides_a_passphrase_spanning_a_url_fragment_delimiter() {
        // Masking just the token would leave the end of the passphrase visible.
        let raw = r#"
            homeserver = "https://matrix.example.com"
            username = "safehouse-bot"
            password = "fleet-demo"
            state_dir = "/var/lib/safehoused"
            recovery_passphrase = "fleet-demo#recovery-7742"
            [transcribe]
            command = ["/usr/local/bin/wrap", "--endpoint=https://h/?token=fleet-demo#recovery-7742"]
            [egress]
            sink_url = "https://h/?token=fleet-demo#recovery-7742"
        "#;
        let out = render_config(raw, true).unwrap();
        assert!(!out.contains("recovery-7742"), "{out}");
        assert!(
            out.contains("command = [\"/usr/local/bin/wrap\", \"REDACTED\"]"),
            "{out}"
        );
        assert!(out.contains("sink_url = \"REDACTED\""), "{out}");
    }

    #[test]
    fn the_issues_grep_filter_finds_nothing_in_redacted_output() {
        // The filter that leaked two passphrases on 2026-08-09, applied to the
        // redacted output: whatever survives it must contain no secret.
        let out = render_config(ALL_FOUR_SECRETS, true).unwrap();
        let filtered: Vec<&str> = out
            .lines()
            .filter(|l| {
                !["password", "token", "secret", "key"]
                    .iter()
                    .any(|w| l.contains(w))
            })
            .collect();
        let filtered = filtered.join("\n");
        for secret in FIXTURE_SECRETS {
            assert!(!filtered.contains(secret), "{secret} leaked:\n{filtered}");
        }
        assert!(!filtered.contains("passphrase = \"Fixture"), "{filtered}");
    }

    #[test]
    fn print_config_no_redact_is_explicit_and_verbatim() {
        let out = render_config(ALL_FOUR_SECRETS, false).unwrap();
        for secret in FIXTURE_SECRETS {
            assert!(out.contains(secret), "{secret} missing:\n{out}");
        }
    }

    #[test]
    fn print_config_shows_file_references_as_paths_and_never_reads_them() {
        // The files do not exist: `--print-config` must not try to read them,
        // redacted or not.
        let raw = "homeserver = \"https://hs.example\"\n\
                   username = \"u\"\n\
                   password_file = \"/nonexistent/password\"\n\
                   state_dir = \"/tmp/s\"\n\
                   store_passphrase_file = \"/nonexistent/store\"\n\
                   recovery_passphrase_file = \"/nonexistent/recovery\"\n\
                   [egress]\n\
                   sink_url_file = \"/nonexistent/sink\"\n";
        for redact in [true, false] {
            let out = render_config(raw, redact).unwrap();
            assert!(
                out.contains("password_file = \"/nonexistent/password\""),
                "{out}"
            );
            assert!(
                out.contains("store_passphrase_file = \"/nonexistent/store\""),
                "{out}"
            );
            assert!(
                out.contains("recovery_passphrase_file = \"/nonexistent/recovery\""),
                "{out}"
            );
            assert!(
                out.contains("sink_url_file = \"/nonexistent/sink\""),
                "{out}"
            );
        }
    }

    /// [`ALL_FOUR_SECRETS`] with `line` in place of its `personas` line, which
    /// puts `line` at the top level. A line appended to that fixture lands
    /// inside `[egress]` instead.
    fn with_top_level_line(line: &str) -> String {
        let raw = ALL_FOUR_SECRETS.replace("personas = [\"writer_agent\"]", line);
        assert_ne!(raw, ALL_FOUR_SECRETS);
        raw
    }

    #[test]
    fn a_parse_error_does_not_echo_the_offending_value() {
        // A secret pasted where a number/enum belongs: serde quotes the value,
        // toml's Display quotes the whole source line. Neither may surface.
        let mut cases = vec![
            // Appended, so inside `[egress]`: an unknown field there, then a
            // known one of the wrong type.
            format!("{ALL_FOUR_SECRETS}schema_version = \"Leaky-Value-9\"\n"),
            format!("{ALL_FOUR_SECRETS}delay_seconds = 'Leaky\"-Value-9'\n"),
            // Not even valid TOML: an unterminated string.
            "password = \"Leaky-Value-9\n".to_owned(),
        ];
        // At the top level, in a list, a number, a flag and two enums. #638: a
        // quote, a backtick or serde's own `, expected ` inside the value used
        // to end the redaction early and print what followed, so each half of
        // the value is looked for on its own.
        for value in [
            "Leaky-Value-9",
            "Leaky\"-Value-9",
            "Leaky`-Value-9",
            "Leaky'-Value-9",
            "Leaky\", expected -Value-9",
            "Leaky`, expected `-Value-9",
            "\"Leaky-Value-9\"",
            "`Leaky-Value-9`",
        ] {
            let value = toml::Value::from(value);
            for key in [
                "personas",
                "schema_version",
                "unknown_persona_ack",
                "homeserver_mode",
                "envelope_msgtype",
            ] {
                cases.push(with_top_level_line(&format!("{key} = {value}")));
            }
        }
        for raw in cases {
            let err = render_config(&raw, true).unwrap_err();
            for part in ["Leaky", "Value-9"] {
                assert!(!err.contains(part), "{err}\n{raw}");
            }
            for secret in FIXTURE_SECRETS {
                assert!(!err.contains(secret), "{err}");
            }
            assert!(err.contains("line "), "{err}");
        }
        // Field names stay readable, so the error is still actionable.
        let err = render_config(&config_toml("bogus_key = true\n"), true).unwrap_err();
        assert!(err.contains("`bogus_key`"), "{err}");
        let err = render_config(&config_toml("homeserver_mode = \"typo\"\n"), true).unwrap_err();
        assert!(err.contains("`sealed`"), "{err}");
    }

    #[test]
    fn an_integer_above_i64_max_is_a_parse_error() {
        // `toml` 0.8 refused these while parsing. `toml` 1.x reads them into a
        // `u64` field, so `parse_config` refuses them itself (#591): booting
        // with one would wrap `egress.delay_seconds as i64` into the past.
        for (extra, line) in [
            ("[egress]\ndelay_seconds = 9223372036854775808\n", 8),
            // The range check must not echo the source line, which can
            // contain a secret alongside the number in an inline table.
            (
                "egress = { sink_url = 'https://h/?key=PrivateKey', delay_seconds = 18446744073709551615 }\n",
                7,
            ),
            (
                "[transcribe]\ncommand = [\"/bin/true\"]\nmax_bytes = 18446744073709551615\n",
                9,
            ),
        ] {
            let raw = config_toml(extra);
            let err = parse_config(&raw)
                .err()
                .unwrap_or_else(|| panic!("accepted an out-of-range integer:\n{raw}"));
            assert!(err.starts_with(&format!("line {line}, column ")), "{err}");
            assert!(!err.contains("PrivateKey"), "{err}");
            // `--print-config` reports the same error as boot, with its position.
            assert_eq!(render_config(&raw, true).unwrap_err(), err);
        }
        // The largest integer TOML guarantees still loads.
        let config = parse_config(&config_toml(
            "[egress]\ndelay_seconds = 9223372036854775807\n",
        ))
        .unwrap_or_else(|err| panic!("{err}"));
        assert_eq!(config.egress.unwrap().delay_seconds, i64::MAX as u64);
    }

    /// With the value cut out, the error still says where, what kind, and
    /// what the field accepts. The first three are the cases in #638.
    #[test]
    fn a_parse_error_names_what_the_field_accepts() {
        for (extra, line, message) in [
            (
                "personas = 'correct\"horse-battery'\n",
                7,
                "invalid type, expected a sequence",
            ),
            (
                "homeserver_mode = \"fed`erated\"\n",
                7,
                "unknown variant, expected `sealed` or `federated`",
            ),
            // The choices come from serde, so an enum added later is named
            // here without anyone remembering to list its variants.
            (
                "envelope_msgtype = \"txt\"\n",
                7,
                "unknown variant, expected `notice` or `text`",
            ),
            (
                "[tts]\ncommand = [\"/bin/true\"]\nwhen = \"never\"\n",
                9,
                "unknown variant, expected one of `voice_reply`, `explicit`, `always`",
            ),
            ("schema_version = -1\n", 7, "invalid value, expected u32"),
            (
                "[egress]\ndelay_seconds = \"soon\"\n",
                8,
                "invalid type, expected u64",
            ),
        ] {
            let raw = config_toml(extra);
            let err = render_config(&raw, true).unwrap_err();
            let (position, said) = err.split_once(": ").unwrap_or(("", err.as_str()));
            assert_eq!(said, message, "{err}\n{raw}");
            assert!(
                position.starts_with(&format!("line {line}, column ")),
                "{err}\n{raw}"
            );
        }
        // A missing key is named too.
        let err = render_config("username = \"u\"\n", true).unwrap_err();
        assert!(err.ends_with("missing field `homeserver`"), "{err}");
    }
}

/// Boot-time thread-state replay (§2/§5.2). These exercise
/// [`replay_thread_events`] directly — the pure per-event replay logic — which
/// is what makes the fix testable without a live homeserver (the paginating
/// [`collect_recent_events`] wrapper does the network I/O and is covered
/// against the test homeserver in `catch_up_tests`).
#[cfg(test)]
mod replay_tests {
    use std::collections::HashMap;

    use serde_json::{json, Value};

    use super::*;

    const ROOM: &str = "!a:example.org";
    const OTHER_ROOM: &str = "!b:example.org";

    fn personas() -> Vec<String> {
        vec!["writer_agent".to_owned(), "research_agent".to_owned()]
    }

    /// [`super::replay_thread_events`] with nothing recorded (#302): room
    /// history is all the replay has, as for a store that predates the record.
    fn replay_thread_events(
        threads: &mut rpc::ThreadState,
        personas: &[String],
        own: Option<&str>,
        room_id: &str,
        events: impl IntoIterator<Item = Value>,
    ) {
        super::replay_thread_events(threads, personas, own, room_id, events, &HashMap::new());
    }

    /// `event` as room history returns it once it has been redacted: no
    /// content (so no body, no envelope and no thread relation either), and
    /// the redaction in `unsigned`.
    fn redacted(mut event: Value) -> Value {
        event["content"] = json!({});
        event["unsigned"] = json!({"redacted_because": {
            "type": "m.room.redaction", "event_id": "$redaction",
            "sender": "@robb:example.org", "content": {},
        }});
        event
    }

    /// The marker is the key's presence. Nothing else, emptied content
    /// included, stands in for it, and a malformed event has none.
    #[test]
    fn redaction_marker_is_the_presence_of_its_key() {
        for unsigned in [
            json!({"redacted_because": {"type": "m.room.redaction"}}),
            json!({"redacted_because": null}),
        ] {
            let event = json!({"content": {"body": "kept"}, "unsigned": unsigned});
            assert!(has_redaction_marker(&event), "{event}");
        }
        for event in [
            json!({"content": {}}),
            json!({"content": {}, "unsigned": {"age": 5}}),
            json!({"unsigned": null}),
            json!({"unsigned": "redacted_because"}),
            json!({"unsigned": ["redacted_because"]}),
            json!({"redacted_because": {}}),
            json!("unsigned"),
            json!(null),
        ] {
            assert!(!has_redaction_marker(&event), "{event}");
        }
    }

    fn recorded(entries: &[(&str, &str, &str)]) -> HashMap<String, mailbox::ThreadTarget> {
        entries
            .iter()
            .map(|(event_id, thread_root, persona)| {
                (
                    (*event_id).to_owned(),
                    mailbox::ThreadTarget {
                        persona: (*persona).to_owned(),
                        addressed_root: Some((*thread_root).to_owned()),
                    },
                )
            })
            .collect()
    }

    /// #302: a redaction takes the addressing out of room history, so the
    /// replay reads it from the durable record instead — at that event's
    /// place in the order. Explicit addresses in intact events still win.
    #[test]
    fn replay_restores_the_target_a_redacted_event_set() {
        let replayed = |events: Vec<Value>, record: &[(&str, &str, &str)]| {
            let mut threads = rpc::ThreadState::default();
            super::replay_thread_events(
                &mut threads,
                &personas(),
                None,
                ROOM,
                events,
                &recorded(record),
            );
            threads
        };
        let target_after = |events: Vec<Value>, record: &[(&str, &str, &str)]| {
            replayed(events, record)
                .target_for_thread("$root")
                .map(str::to_owned)
        };
        let root = || agent_event("$root", None, "research_agent", None);
        let hand_over = || agent_event("$reply", Some("$root"), "writer_agent", None);

        // A redacted root: without the record its thread addresses nobody.
        assert_eq!(target_after(vec![redacted(root())], &[]), None);
        assert_eq!(
            target_after(
                vec![redacted(root())],
                &[("$root", "$root", "research_agent")]
            )
            .as_deref(),
            Some("research_agent")
        );
        // A redacted reply has lost its thread relation too: the record says
        // which thread it re-addressed.
        for event_type in ["m.room.message", "m.room.encrypted"] {
            let mut reply = redacted(hand_over());
            reply["type"] = json!(event_type);
            assert_eq!(
                target_after(vec![root(), reply], &[("$reply", "$root", "writer_agent")])
                    .as_deref(),
                Some("writer_agent")
            );
        }
        // An explicit address in an intact event wins over an earlier record
        // or a conflicting record for the event itself.
        assert_eq!(
            target_after(
                vec![redacted(root()), hand_over()],
                &[("$root", "$root", "research_agent")]
            )
            .as_deref(),
            Some("writer_agent")
        );
        assert_eq!(
            target_after(vec![root()], &[("$root", "$root", "writer_agent")]).as_deref(),
            Some("research_agent")
        );
        assert_eq!(
            target_after(
                vec![human_thread_reply(
                    "$reply",
                    "$root",
                    "@research-agent review this"
                )],
                &[("$reply", "$root", "writer_agent")]
            )
            .as_deref(),
            Some("research_agent")
        );
        // #537: where an intact address and the delivery saved for that same
        // event disagree, each still answers its own question. The thread's
        // next reply follows the address. An edit of the event that names
        // nobody follows the delivery.
        for addressed in [
            hand_over(),
            human_thread_reply("$reply", "$root", "@writer-agent start the draft"),
        ] {
            let threads = replayed(
                vec![root(), addressed],
                &[("$reply", "$root", "research_agent")],
            );
            assert_eq!(threads.route_for(ROOM, "$root", None), Some("writer_agent"));
            assert_eq!(
                threads.route_for(ROOM, "$root", Some("$reply")),
                Some("research_agent")
            );
        }
        // A persona no longer in the config is not a target.
        assert_eq!(
            target_after(
                vec![redacted(root())],
                &[("$root", "$root", "retired_agent")]
            ),
            None
        );
    }

    /// A room event carrying an explicit agent envelope of `type: task`.
    /// `root: None` means the event *is* a thread root (no `m.relates_to`);
    /// `Some(root)` threads it under an earlier root via `m.thread`.
    fn agent_event(event_id: &str, root: Option<&str>, to: &str, task_id: Option<&str>) -> Value {
        let mut content = json!({
            "msgtype": "m.text",
            "body": "rendered text agents never read",
            envelope::ENVELOPE_KEY: {
                "v": 1,
                "from": "writer_agent",
                "to": to,
                "type": "task",
                "task_id": task_id,
                "body": "go",
            },
        });
        if let Some(root) = root {
            content["m.relates_to"] = envelope::thread_relation(root, root);
        }
        json!({
            "type": "m.room.message",
            "event_id": event_id,
            "sender": "@safehoused:x",
            "content": content,
        })
    }

    /// A human message with no envelope, threaded under `root` — the §5.2
    /// case: no `@token`, routing depends entirely on rebuilt thread state.
    fn human_thread_reply(event_id: &str, root: &str, body: &str) -> Value {
        json!({
            "type": "m.room.message",
            "event_id": event_id,
            "sender": "@robb:x",
            "content": {
                "msgtype": "m.text",
                "body": body,
                "m.relates_to": envelope::thread_relation(root, root),
            },
        })
    }

    /// #943: an un-tokened reply borrows its thread's destination. What it
    /// costs over a reply in a thread that addresses nobody is the record it
    /// leaves (the thread root and the persona), not a copy of the lookup.
    #[test]
    fn replaying_a_routed_reply_does_not_copy_the_destination_it_looks_up() {
        const REPLIES: usize = 50;
        let replay_replies = |to: &str| {
            let mut threads = rpc::ThreadState::default();
            let root = agent_event("$root", None, to, None);
            replay_thread_events(&mut threads, &personas(), None, ROOM, [root]);
            let replies: Vec<Value> = (0..REPLIES)
                .map(|n| human_thread_reply(&format!("$reply{n}"), "$root", "and then?"))
                .collect();
            let before = crate::test_support::allocations();
            replay_thread_events(&mut threads, &personas(), None, ROOM, replies);
            (crate::test_support::allocations() - before, threads)
        };

        let (broadcast, threads) = replay_replies("*");
        assert_eq!(threads.target_for_thread("$root"), None);
        let (routed, threads) = replay_replies("research_agent");
        assert_eq!(threads.target_for_thread("$root"), Some("research_agent"));
        assert_eq!(threads.latest_in_thread("$root"), "$reply49");
        assert!(
            routed <= broadcast + 2 * REPLIES,
            "{routed} allocations replaying {REPLIES} routed replies, {broadcast} unrouted"
        );
    }

    #[test]
    fn replay_rebuilds_task_root_and_thread_target() {
        // A single agent task event establishes the whole index for its
        // thread: the task's root, the latest event, and who's addressed.
        let mut threads = rpc::ThreadState::default();
        let events = vec![agent_event("$root", None, "research_agent", Some("t"))];
        replay_thread_events(&mut threads, &personas(), None, ROOM, events);

        assert_eq!(threads.root_for_task(ROOM, "t").as_deref(), Some("$root"));
        assert_eq!(threads.target_for_thread("$root"), Some("research_agent"));
        assert_eq!(threads.latest_in_thread("$root"), "$root");
    }

    /// #436: a standalone message in a room's history is a thread root
    /// nobody replied to, and replaying it records no reply. A thread with
    /// replies is one entry, and its fallback is the last of them.
    #[test]
    fn replay_records_replies_only_and_one_per_thread() {
        let mut threads = rpc::ThreadState::default();
        let standalone: Vec<Value> = (0..250)
            .flat_map(|n| {
                [
                    human_event(&format!("$human{n}"), "@robb:x", false, None),
                    agent_event(&format!("$agent{n}"), None, "research_agent", None),
                ]
            })
            .collect();
        replay_thread_events(&mut threads, &personas(), None, ROOM, standalone);
        assert_eq!(threads.threads_with_replies(), 0);
        assert_eq!(threads.latest_in_thread("$human0"), "$human0");
        assert_eq!(threads.latest_in_thread("$agent249"), "$agent249");

        let replies = [
            human_thread_reply("$reply1", "$agent0", "one"),
            agent_event("$reply2", Some("$agent0"), "writer_agent", None),
            human_thread_reply("$reply3", "$agent0", "three"),
        ];
        replay_thread_events(&mut threads, &personas(), None, ROOM, replies);
        assert_eq!(threads.threads_with_replies(), 1);
        assert_eq!(threads.latest_in_thread("$agent0"), "$reply3");
    }

    #[test]
    fn replay_after_restart_restores_untokened_reply_routing() {
        // The issue's exact scenario: a task thread is established, then the
        // daemon restarts. Replaying history must restore `thread_target` so
        // an un-tokened §5.2 reply resolves an agent instead of falling
        // through to a no-wake §5.3 broadcast. Also verifies chronological
        // replay: the target follows the *latest* agent addressed, the task
        // root is never overwritten, and a later human reply advances only
        // `latest_in_thread`.
        let mut threads = rpc::ThreadState::default();
        let events = vec![
            agent_event("$root", None, "research_agent", Some("t")),
            agent_event("$reply1", Some("$root"), "writer_agent", Some("t")),
            human_thread_reply("$reply2", "$root", "and one more thing"),
        ];
        replay_thread_events(&mut threads, &personas(), None, ROOM, events);

        // Was empty before replay (the bug) — now resolves the last agent
        // addressed, so the un-tokened reply above routed to it, not "*".
        assert_eq!(threads.target_for_thread("$root"), Some("writer_agent"));
        assert_eq!(threads.latest_in_thread("$root"), "$reply2");
        assert_eq!(
            threads.root_for_task(ROOM, "t").as_deref(),
            Some("$root"),
            "the first root seen for a task_id must never be overwritten"
        );
    }

    /// Replay runs room by room, and a task root replayed from one room must
    /// not leak into another: the same `task_id` in two rooms gets two roots,
    /// and a room that never saw the `task_id` has none.
    #[test]
    fn replay_is_per_room() {
        let mut threads = rpc::ThreadState::default();
        replay_thread_events(
            &mut threads,
            &personas(),
            None,
            ROOM,
            [agent_event("$rootA", None, "research_agent", Some("t"))],
        );
        assert!(
            threads.root_for_task(OTHER_ROOM, "t").is_none(),
            "a root replayed from one room must not resolve in another"
        );
        replay_thread_events(
            &mut threads,
            &personas(),
            None,
            OTHER_ROOM,
            [agent_event("$rootB", None, "research_agent", Some("t"))],
        );
        assert_eq!(threads.root_for_task(ROOM, "t").as_deref(), Some("$rootA"));
        assert_eq!(
            threads.root_for_task(OTHER_ROOM, "t").as_deref(),
            Some("$rootB")
        );
        assert!(threads.root_for_task("!c:example.org", "t").is_none());
    }

    /// The replay path reads envelopes regardless of msgtype: a history mixing
    /// `m.text` (older daemons) and `m.notice` (newer) rebuilds the same index.
    #[test]
    fn replay_reads_notice_and_text_envelopes() {
        let mut threads = rpc::ThreadState::default();
        let mut root = agent_event("$root", None, "research_agent", Some("t"));
        root["content"]["msgtype"] = json!("m.notice");
        let reply = agent_event("$reply", Some("$root"), "writer_agent", Some("t"));
        replay_thread_events(&mut threads, &personas(), None, ROOM, [root, reply]);
        assert_eq!(threads.root_for_task(ROOM, "t").as_deref(), Some("$root"));
        assert_eq!(threads.target_for_thread("$root"), Some("writer_agent"));
    }

    /// #323: the live `message` event carries the envelope the daemon decoded
    /// — logical `in_reply_to` and a nested extension field included, at the
    /// envelope's top level — and nothing of the Matrix reply pointer.
    #[test]
    fn live_message_event_preserves_envelope_extensions() {
        let content = json!({
            "msgtype": "m.text",
            "body": "rendered text agents never read",
            "m.relates_to": {"m.in_reply_to": {"event_id": "$native"}},
            envelope::ENVELOPE_KEY: {
                "v": 1,
                "from": "writer_agent",
                "to": "research_agent",
                "type": "handoff",
                "task_id": "source_check",
                "in_reply_to": "request_7",
                "body": "Need the source list confirmed.",
                "x_trace": {"parent": {"id": 7}, "tags": ["a", "b"]},
            }
        });
        let envelope::Inbound::Envelope { env, .. } =
            envelope::from_event_json(&content, "@safehoused-hostb:x", &personas(), None)
        else {
            panic!("expected Envelope");
        };
        let push = message_event(
            ROOM,
            Some("Fleet".to_owned()),
            "@safehoused-hostb:x",
            "$live",
            &env,
        );
        assert_eq!(push["event"], "message");
        assert_eq!(push["room_id"], ROOM);
        assert_eq!(push["room_name"], "Fleet");
        assert_eq!(push["sender"], "@safehoused-hostb:x");
        assert_eq!(push["event_id"], "$live");
        assert_eq!(push["envelope"], content[envelope::ENVELOPE_KEY]);
        assert_eq!(push["envelope"]["in_reply_to"], "request_7");
        assert_eq!(
            push["envelope"]["x_trace"],
            json!({"parent": {"id": 7}, "tags": ["a", "b"]})
        );
        assert_eq!(
            serde_json::from_str::<Value>(&push.to_string()).unwrap(),
            push,
            "the line an agent receives is the same event"
        );
    }

    #[test]
    fn replay_skips_unsupported_versions_and_non_messages() {
        let mut threads = rpc::ThreadState::default();
        let unsupported = json!({
            "type": "m.room.message",
            "event_id": "$bad",
            "sender": "@evil:remote",
            "content": {
                "body": "rendered",
                envelope::ENVELOPE_KEY: {
                    "v": 2,
                    "from": "writer_agent",
                    "to": "research_agent",
                    "type": "task",
                    "task_id": "t",
                    "body": "go",
                },
            },
        });
        let reaction = json!({
            "type": "m.reaction",
            "event_id": "$react",
            "sender": "@robb:x",
            "content": { "m.relates_to": { "rel_type": "m.annotation", "event_id": "$x" } },
        });
        replay_thread_events(
            &mut threads,
            &personas(),
            None,
            ROOM,
            [unsupported, reaction],
        );

        // Neither event contributed to the index.
        assert!(threads.root_for_task(ROOM, "t").is_none());
        assert!(threads.target_for_thread("$bad").is_none());
    }

    #[test]
    fn replay_ignores_events_missing_an_event_id() {
        // Defensive: a malformed history entry with no `event_id` must be
        // skipped, not panic or misindex.
        let mut threads = rpc::ThreadState::default();
        let malformed = json!({
            "type": "m.room.message",
            "sender": "@robb:x",
            "content": { "body": "no event id here" },
        });
        replay_thread_events(&mut threads, &personas(), None, ROOM, [malformed]);
        assert!(threads.target_for_thread("$anything").is_none());
    }

    // --- #277: replaying which inbound turns were voice notes --------------

    /// A human's event in `ROOM`: a voice note (`audio`) or a typed message.
    fn human_event(event_id: &str, sender: &str, audio: bool, root: Option<&str>) -> Value {
        let mut content = if audio {
            json!({"msgtype": "m.audio", "body": "Voice message.ogg", "url": "mxc://x/y"})
        } else {
            json!({"msgtype": "m.text", "body": "hello"})
        };
        if let Some(root) = root {
            content["m.relates_to"] = envelope::thread_relation(root, root);
        }
        json!({
            "type": "m.room.message", "event_id": event_id, "sender": sender, "content": content,
        })
    }

    #[test]
    fn replay_records_voice_turns_for_threads_and_main_timeline_per_user() {
        let mut threads = rpc::ThreadState::default();
        replay_thread_events(
            &mut threads,
            &personas(),
            Some("@safehoused:x"),
            ROOM,
            [
                human_event("$v1", "@alice:x", true, None),
                human_event("$t1", "@bob:x", false, None),
                human_event("$v2", "@alice:x", true, Some("$t1")),
                human_event("$t2", "@alice:x", false, None),
            ],
        );
        // Alice's latest main-timeline message was typed, bob's too, so an
        // unthreaded reply to either is text-only...
        assert!(!threads.inbound_was_voice(ROOM, None, "@alice:x"));
        assert!(!threads.inbound_was_voice(ROOM, None, "@bob:x"));
        // A first threaded reply to Alice's earlier note still answers voice.
        assert!(threads.inbound_was_voice(ROOM, Some("$v1"), "@alice:x"));
        // Bob's thread's latest inbound turn was Alice's voice note.
        assert!(threads.inbound_was_voice(ROOM, Some("$t1"), "@bob:x"));
        // The main-timeline slot is per room: a sender is not unique to one.
        replay_thread_events(
            &mut threads,
            &personas(),
            None,
            ROOM,
            [human_event("$v3", "@bob:x", true, None)],
        );
        assert!(threads.inbound_was_voice(ROOM, None, "@bob:x"));
        assert!(!threads.inbound_was_voice(OTHER_ROOM, None, "@bob:x"));
    }

    #[test]
    fn replay_skips_own_events_and_tts_voice_replies() {
        let mut threads = rpc::ThreadState::default();
        let own_reply = human_event("$own", "@safehoused:x", true, None);
        // A daemon voice reply, by this account or a peer's.
        let mut tts_reply = human_event("$tts", "@peer-bot:y", true, Some("$v"));
        tts_reply["content"][tts::TTS_KEY] =
            json!({"v": 1, "from": "peer_bot", "source_event_id": "$text"});
        replay_thread_events(
            &mut threads,
            &personas(),
            Some("@safehoused:x"),
            ROOM,
            [
                human_event("$v", "@alice:x", true, None),
                own_reply,
                agent_event("$text", Some("$v"), "research_agent", None),
                tts_reply,
            ],
        );
        assert_eq!(threads.latest_in_thread("$v"), "$text");
        assert!(threads.inbound_was_voice(ROOM, Some("$v"), "@alice:x"));
        // The bot's own `m.audio` and the peer's voice reply never reset
        // alice's "spoken" slot — only a message from alice does.
        assert!(threads.inbound_was_voice(ROOM, None, "@alice:x"));
        // The own event's slot (keyed by sender) is not recorded at all.
        assert!(!threads.inbound_was_voice(ROOM, None, "@safehoused:x"));
        assert!(!threads.inbound_was_voice(ROOM, None, "@peer-bot:y"));
    }

    #[test]
    fn replay_keeps_saved_recipients_across_undecryptable_history() {
        let mut threads = rpc::ThreadState::default();
        let root = agent_event("$root", None, "research_agent", None);
        let sealed = |event_id: &str| {
            json!({
                "type": "m.room.encrypted",
                "event_id": event_id,
                "sender": "@robb:x",
                "content": {"algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "opaque"},
            })
        };
        let mut recorded = recorded(&[
            ("$root", "$root", "research_agent"),
            ("$sealed", "$root", "writer_agent"),
        ]);
        recorded.insert(
            "$broadcast".to_owned(),
            mailbox::ThreadTarget {
                persona: "*".to_owned(),
                addressed_root: None,
            },
        );
        super::replay_thread_events(
            &mut threads,
            &personas(),
            None,
            ROOM,
            [
                root,
                sealed("$sealed"),
                human_thread_reply("$reply", "$root", "next reply"),
                sealed("$broadcast"),
                sealed("$unknown"),
            ],
            &recorded,
        );

        assert_eq!(threads.recipient_of(ROOM, "$sealed"), Some("writer_agent"));
        assert_eq!(threads.recipient_of(ROOM, "$broadcast"), Some("*"));
        assert!(threads.recipient_of(ROOM, "$unknown").is_none());
        assert!(threads.recipient_of(ROOM, "$reply").is_none());
        assert_eq!(threads.target_for_thread("$root"), Some("research_agent"));
        assert_eq!(threads.latest_in_thread("$root"), "$reply");
    }

    #[test]
    fn replay_restores_where_each_event_went_for_a_later_edit() {
        // #308: an edit with no `@persona` goes where the message it replaces
        // went, and after a restart only replay can know where that was. The
        // thread is handed to writer_agent after `$early`, so the thread's
        // current agent is the wrong answer for an edit of `$early`.
        let human = |event_id: &str, content: Value| {
            json!({
                "type": "m.room.message",
                "event_id": event_id,
                "sender": "@robb:x",
                "content": content,
            })
        };
        let edit = crate::test_support::element_edit("$early", "use the 2025 figures");
        let events = vec![
            human(
                "$root",
                json!({"msgtype": "m.text", "body": "@research-agent check the sources"}),
            ),
            human_thread_reply("$early", "$root", "use the 2024 figures"),
            human_thread_reply("$later", "$root", "@writer-agent start the draft"),
            human("$edit", edit),
        ];
        // Replay can use a saved delivery of the reply. A saved delivery
        // of the human-addressed root only establishes the root's recipient.
        for (saved, expected) in [("$early", Some("research_agent")), ("$root", None)] {
            let mut threads = rpc::ThreadState::default();
            super::replay_thread_events(
                &mut threads,
                &personas(),
                None,
                ROOM,
                events.clone(),
                &recorded(&[(saved, "$root", "research_agent")]),
            );

            assert_eq!(threads.target_for_thread("$root"), Some("writer_agent"));
            assert_eq!(
                threads.route_for(ROOM, "$next-edit", Some("$early")),
                expected
            );
            // The edit could have arrived while the original route was
            // unavailable. Its own delivery is needed to establish its route.
            assert!(threads.recipient_of(ROOM, "$edit").is_none());
            assert!(threads.recipient_of(OTHER_ROOM, "$early").is_none());
        }
    }
}

/// #229: exercise redaction validation and delivery without a homeserver.
#[cfg(test)]
mod redaction_tests {
    use super::*;
    use crate::envelope::Envelope;
    use crate::mailbox::Mailbox;

    fn test_registry(personas: &[&str]) -> Arc<Registry> {
        Registry::new(
            personas.iter().map(|&p| p.to_owned()).collect(),
            Mailbox::open_in_memory().unwrap(),
        )
    }

    /// A v11+ `m.room.redaction`: the target lives under `content.redacts`.
    fn v11_redaction(event_id: &str, sender: &str, target: &str) -> String {
        json!({
            "type": "m.room.redaction",
            "event_id": event_id,
            "sender": sender,
            "origin_server_ts": 1,
            "content": { "redacts": target, "reason": "withdrawn" },
        })
        .to_string()
    }

    /// A pre-v11 `m.room.redaction`: the target is a top-level `redacts` key.
    fn pre_v11_redaction(event_id: &str, sender: &str, target: &str) -> String {
        json!({
            "type": "m.room.redaction",
            "event_id": event_id,
            "sender": sender,
            "origin_server_ts": 1,
            "redacts": target,
            "content": { "reason": "withdrawn" },
        })
        .to_string()
    }

    fn egress_config(rooms: &[&str], sink: PathBuf) -> EgressConfig {
        EgressConfig {
            rooms: rooms.iter().map(|s| (*s).to_owned()).collect(),
            deny_patterns: vec!["secret".to_owned()],
            delay_seconds: 0,
            sink_path: Some(sink),
            sink_url: None,
            sink_url_file: None,
        }
    }

    /// A feed-eligible `completion` envelope (public visibility), so tests can
    /// queue a pending egress row through the public `consider` path.
    fn public_completion_env() -> Envelope {
        let mut meta = crate::test_support::completion_meta();
        meta["visibility"] = json!("public");
        Envelope {
            meta: Some(meta),
            ..crate::test_support::envelope("writer_agent", "*", "completion", "done")
        }
    }

    async fn assert_one_notification(
        registry: &Registry,
        personas: &[&str],
        room_id: &str,
        event_id: &str,
        sender: &str,
        redacts: &str,
    ) {
        for persona in personas {
            let got = registry.mailbox.check(persona, true, None).await.unwrap();
            assert_eq!(got.len(), 1, "persona {persona} must see the redaction");
            assert_eq!(got[0].room_id, room_id);
            assert_eq!(got[0].event_id, event_id);
            assert_eq!(got[0].sender, sender);
            assert_eq!(
                got[0]
                    .redaction
                    .as_ref()
                    .expect("explicit redaction meta")
                    .redacts,
                redacts
            );
        }
    }

    // ---- redaction_target ---------------------------------------------------

    #[test]
    fn redaction_target_reads_both_wire_shapes() {
        assert_eq!(
            redaction_target(&v11_redaction("$r", "@s:x", "$t")).as_deref(),
            Some("$t")
        );
        assert_eq!(
            redaction_target(&pre_v11_redaction("$r", "@s:x", "$t")).as_deref(),
            Some("$t")
        );
        // v11 wins when both are somehow present (the modern shape).
        assert_eq!(
            redaction_target(r#"{"redacts":"$old","content":{"redacts":"$new"}}"#).as_deref(),
            Some("$new")
        );
    }

    #[test]
    fn redaction_target_rejects_absent_malformed_and_empty() {
        // No target anywhere.
        assert!(redaction_target(r#"{"content":{"reason":"x"}}"#).is_none());
        // Non-string target.
        assert!(redaction_target(r#"{"redacts":42}"#).is_none());
        assert!(redaction_target(r#"{"content":{"redacts":{}}}"#).is_none());
        // Empty-string target is not a deletion signal.
        assert!(redaction_target(r#"{"redacts":""}"#).is_none());
        // Unparseable raw event.
        assert!(redaction_target("not json").is_none());
    }

    // ---- delivery: egress off (the #229 regression) --------------------------

    #[tokio::test]
    async fn redaction_with_egress_off_reaches_every_persona() {
        // Before #229 this was the bug: `on_redaction` returned the moment it
        // saw `egress: None`, so nothing ever reached the mailbox.
        let registry = test_registry(&["writer_agent", "research_agent"]);
        on_redaction(
            registry.as_ref(),
            None,
            "!room:x",
            &v11_redaction("$redaction1", "@robb:x", "$target1"),
        )
        .await;
        assert_one_notification(
            registry.as_ref(),
            &["writer_agent", "research_agent"],
            "!room:x",
            "$redaction1",
            "@robb:x",
            "$target1",
        )
        .await;
    }

    #[tokio::test]
    async fn pre_v11_top_level_redacts_also_notifies() {
        let registry = test_registry(&["writer_agent"]);
        on_redaction(
            registry.as_ref(),
            None,
            "!room:x",
            &pre_v11_redaction("$redaction1", "@robb:x", "$target1"),
        )
        .await;
        assert_one_notification(
            registry.as_ref(),
            &["writer_agent"],
            "!room:x",
            "$redaction1",
            "@robb:x",
            "$target1",
        )
        .await;
    }

    #[tokio::test]
    async fn own_account_redaction_notifies_all_personas() {
        // The daemon's own Matrix account sent the redaction (e.g. the
        // `redact` op): no own-author suppression applies — every persona may
        // hold an archived copy of the target.
        let registry = test_registry(&["writer_agent", "research_agent"]);
        on_redaction(
            registry.as_ref(),
            None,
            "!room:x",
            &v11_redaction("$redaction1", "@safehoused:x", "$target1"),
        )
        .await;
        assert_one_notification(
            registry.as_ref(),
            &["writer_agent", "research_agent"],
            "!room:x",
            "$redaction1",
            "@safehoused:x",
            "$target1",
        )
        .await;
    }

    #[tokio::test]
    async fn malformed_target_produces_no_notification() {
        let registry = test_registry(&["writer_agent"]);
        for raw in [
            r#"{"content":{"reason":"no target"}}"#,
            r#"{"redacts":42}"#,
            r#"{"redacts":""}"#,
            "not json",
        ] {
            on_redaction(registry.as_ref(), None, "!room:x", raw).await;
        }
        let got = registry
            .mailbox
            .check("writer_agent", true, None)
            .await
            .unwrap();
        assert!(
            got.is_empty(),
            "an invalid redaction must not produce deletion signals"
        );
    }

    // ---- egress interplay: independence --------------------------------------

    /// Queue a pending egress row for `event_id` in `!egressroom:x` via the
    /// public `consider` path, so retraction is observable through
    /// `publish_due` (a retracted row never publishes).
    async fn queued_egress(egress: &Egress, event_id: &str) {
        let queued = egress
            .consider("!egressroom:x", event_id, &public_completion_env())
            .await
            .unwrap();
        assert!(queued, "fixture must queue a pending row first");
    }

    #[tokio::test]
    async fn only_typed_redactions_count_as_live_and_only_usable_targets_act() {
        let dir = test_support::tempdir("safehoused-redaction-test");
        let room = "!egressroom:x";
        let egress = Egress::open(
            egress_config(&[room], dir.join("sink.jsonl")),
            &dir.join("egress.sqlite3"),
        )
        .unwrap();
        queued_egress(&egress, "$target").await;
        let registry = test_registry(&["writer_agent"]);
        registry
            .mailbox
            .keep_undecryptable(room, "$target", "{}")
            .await
            .unwrap();

        // A raw target alone cannot bypass typed sender validation.
        let invalid = v11_redaction("$invalid", "bad sender", "$target");
        on_redaction(&registry, Some(&egress), room, &invalid).await;
        assert!(registry.status()["last_event_received_secs_ago"].is_null());

        // The typed decoder skips the unknown field, but a JSON Value cannot
        // represent its number. This is evidence of life only.
        let raw = r#"{"type":"m.room.redaction","event_id":"$r","sender":"@s:x",
            "origin_server_ts":1,"content":{"redacts":"$target"},"extra":1e999}"#;
        on_redaction(&registry, Some(&egress), room, raw).await;
        assert!(registry.status()["last_event_received_secs_ago"].is_number());
        assert_eq!(registry.mailbox.undecryptable().await.unwrap().len(), 1);
        assert!(registry
            .mailbox
            .check("writer_agent", true, None)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(egress.publish_due(i64::MAX).await.unwrap().len(), 1);
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn egress_room_notifies_mailbox_and_retracts_independently() {
        let dir = crate::test_support::tempdir("safehoused-redaction-test");
        let egress = Egress::open(
            egress_config(&["!egressroom:x"], dir.join("sink.jsonl")),
            &dir.join("egress.sqlite3"),
        )
        .unwrap();
        queued_egress(egress.as_ref(), "$target1").await;

        let registry = test_registry(&["writer_agent"]);
        on_redaction(
            registry.as_ref(),
            Some(&egress),
            "!egressroom:x",
            &v11_redaction("$redaction1", "@robb:x", "$target1"),
        )
        .await;

        // Half 1: the mailbox notification was filed.
        assert_one_notification(
            registry.as_ref(),
            &["writer_agent"],
            "!egressroom:x",
            "$redaction1",
            "@robb:x",
            "$target1",
        )
        .await;
        // Half 2: the pending completion was retracted (never publishes).
        let published = egress.publish_due(4_000_000_000_000).await.unwrap();
        assert!(
            published.is_empty(),
            "the redaction must still retract the pending egress row"
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn non_egress_room_still_notifies_and_never_retracts() {
        // Egress is configured with one allowlisted room; the redaction
        // happens in a different room. The mailbox notification is
        // room-independent; the retraction is not — the pending row for the
        // same target id, queued in the allowlisted room, is untouched
        // (retract is keyed by (room, event)).
        let dir = crate::test_support::tempdir("safehoused-redaction-test");
        let egress = Egress::open(
            egress_config(&["!egressroom:x"], dir.join("sink.jsonl")),
            &dir.join("egress.sqlite3"),
        )
        .unwrap();
        queued_egress(egress.as_ref(), "$target1").await;

        let registry = test_registry(&["writer_agent"]);
        on_redaction(
            registry.as_ref(),
            Some(&egress),
            "!otherroom:x",
            &v11_redaction("$redaction1", "@robb:x", "$target1"),
        )
        .await;

        assert_one_notification(
            registry.as_ref(),
            &["writer_agent"],
            "!otherroom:x",
            "$redaction1",
            "@robb:x",
            "$target1",
        )
        .await;
        let published = egress.publish_due(4_000_000_000_000).await.unwrap();
        assert_eq!(
            published.len(),
            1,
            "a redaction outside the egress room must not retract anything"
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn redaction_retracts_a_completion_whose_room_left_the_list() {
        // #535: a pending row outlives the restart that takes its room off
        // `[egress].rooms`, and `publish_due` does not ask which rooms are
        // listed. The redaction has to reach it all the same.
        let dir = crate::test_support::tempdir("safehoused-redaction-test");
        let (db, sink) = (dir.join("egress.sqlite3"), dir.join("sink.jsonl"));
        let egress = Egress::open(egress_config(&["!egressroom:x"], sink.clone()), &db).unwrap();
        queued_egress(egress.as_ref(), "$target1").await;
        drop(egress);
        let egress = Egress::open(egress_config(&["!otherroom:x"], sink.clone()), &db).unwrap();

        let registry = test_registry(&["writer_agent"]);
        on_redaction(
            registry.as_ref(),
            Some(&egress),
            "!egressroom:x",
            &v11_redaction("$redaction1", "@robb:x", "$target1"),
        )
        .await;

        let published = egress.publish_due(4_000_000_000_000).await.unwrap();
        assert!(
            published.is_empty(),
            "a completion redacted inside its delay window must not publish, \
             whether or not its room is still listed"
        );
        assert!(!sink.exists(), "nothing may reach the public feed");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn mailbox_failure_does_not_suppress_egress_retraction() {
        // Independence in the other direction: sabotage the mailbox store
        // (drop its table from a second connection), then verify the
        // notification attempt fails *loudly but harmlessly* while the
        // egress retraction still happens.
        let dir = crate::test_support::tempdir("safehoused-redaction-test");
        let mailbox = Mailbox::open(&dir.join("mailbox.sqlite3")).unwrap();
        let registry = Registry::new(vec!["writer_agent".to_owned()], mailbox);
        let egress = Egress::open(
            egress_config(&["!egressroom:x"], dir.join("sink.jsonl")),
            &dir.join("egress.sqlite3"),
        )
        .unwrap();
        queued_egress(egress.as_ref(), "$target1").await;

        {
            let saboteur = rusqlite::Connection::open(dir.join("mailbox.sqlite3")).unwrap();
            saboteur
                .execute("DROP TABLE messages", [])
                .expect("sabotaging the mailbox store");
        }

        on_redaction(
            registry.as_ref(),
            Some(&egress),
            "!egressroom:x",
            &v11_redaction("$redaction1", "@robb:x", "$target1"),
        )
        .await;

        let published = egress.publish_due(4_000_000_000_000).await.unwrap();
        assert!(
            published.is_empty(),
            "a mailbox delivery failure must not suppress the egress retraction"
        );
        std::fs::remove_dir_all(dir).ok();
    }
}

#[cfg(test)]
mod shutdown_tests {
    use std::future::{pending, ready};

    use super::*;

    async fn shutdown(
        sync: impl Future<Output = Result<()>>,
        rpc: impl Future<Output = Result<()>> + Send + 'static,
        flush: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        let dir = test_support::tempdir_in(std::path::Path::new("/tmp"), "sh-exit");
        let path = dir.join("sock");
        let listener = rpc::BoundListener::bind(&path).unwrap();
        let rpc = tokio::spawn(async move {
            let _listener = listener;
            rpc.await
        });
        let task = rpc.abort_handle();
        let mut started = false;
        let result = run_until_shutdown(sync, |_| rpc, async {
            started = true;
            assert!(task.is_finished(), "RPC listener still running");
            assert!(!path.try_exists().unwrap());
            flush.await
        })
        .await;
        fs::remove_dir_all(dir).unwrap();
        assert!(started, "skipped room-key backup");
        result
    }

    #[tokio::test]
    async fn fatal_sync_error_survives_cleanup() {
        let err = shutdown(
            ready(Err(anyhow::anyhow!("sync failed"))),
            pending(),
            ready(Ok(())),
        )
        .await
        .unwrap_err();
        assert_eq!(err.to_string(), "sync failed");
    }

    #[tokio::test]
    async fn fatal_rpc_error_survives_cleanup() {
        let err = shutdown(
            pending(),
            ready(Err(anyhow::anyhow!("accept failed"))),
            ready(Ok(())),
        )
        .await
        .unwrap_err();
        assert_eq!(format!("{err:#}"), "rpc server exited: accept failed");
    }

    #[tokio::test]
    async fn rpc_task_panic_also_runs_cleanup() {
        let err = shutdown(pending(), async { panic!("rpc panic") }, ready(Ok(())))
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "rpc task panicked");
    }

    #[tokio::test]
    async fn failed_flush_does_not_mask_the_fatal_error() {
        let err = shutdown(
            ready(Err(anyhow::anyhow!("sync failed"))),
            pending(),
            ready(Err(anyhow::anyhow!("upload failed"))),
        )
        .await
        .unwrap_err();
        assert_eq!(err.to_string(), "sync failed");
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_flush_is_bounded_on_error() {
        let start = tokio::time::Instant::now();
        let exit = shutdown(
            ready(Err(anyhow::anyhow!("sync failed"))),
            pending(),
            pending(),
        );
        let err = tokio::time::timeout(ERROR_FLUSH_TIMEOUT + Duration::from_secs(1), exit)
            .await
            .expect("still waiting for the backup")
            .unwrap_err();
        assert!(start.elapsed() >= ERROR_FLUSH_TIMEOUT);
        assert_eq!(err.to_string(), "sync failed");
    }

    #[tokio::test(start_paused = true)]
    async fn clean_exit_waits_for_flush_and_propagates_its_error() {
        let err = shutdown(ready(Ok(())), pending(), async {
            tokio::time::sleep(2 * ERROR_FLUSH_TIMEOUT).await;
            bail!("upload failed")
        })
        .await
        .unwrap_err();
        assert_eq!(err.to_string(), "upload failed");
    }
}

/// Sync-loop resilience (#52): which failures are retried, and how long each
/// retry waits. [`resilient_sync`] itself runs against a homeserver in
/// `catch_up_tests`.
#[cfg(test)]
mod sync_retry_tests {
    use super::*;

    #[test]
    fn transport_and_transient_statuses_are_recoverable() {
        // No HTTP response (timeout/DNS/connection-refused: the #52 crash), plus
        // 429 and any 5xx, are retried rather than treated as fatal.
        for status in [None, Some(429), Some(500), Some(502), Some(503), Some(599)] {
            assert_eq!(
                disposition_for_http_status(status),
                SyncDisposition::Recoverable,
                "status {status:?} should be recoverable"
            );
        }
    }

    #[test]
    fn auth_and_client_errors_are_fatal() {
        // Auth (401/403 — e.g. M_UNKNOWN_TOKEN) and other 4xx are surfaced, not
        // retried: retrying with the same bad credentials/request can't help.
        for status in [Some(400), Some(401), Some(403), Some(404), Some(422)] {
            assert_eq!(
                disposition_for_http_status(status),
                SyncDisposition::Fatal,
                "status {status:?} should be fatal"
            );
        }
    }

    #[test]
    fn backoff_grows_through_an_outage_and_restarts_after_a_quiet_gap() {
        let mut failures = FailureStreak::default();
        let mut now = Instant::now();
        assert_eq!(failures.record(now), (1, 2));
        now += Duration::from_secs(2);
        assert_eq!(failures.record(now), (2, 4));
        now += Duration::from_secs(4);
        assert_eq!(failures.record(now), (3, 8));
        // A gap of exactly the reset window is still the same outage.
        now += SYNC_STREAK_RESET;
        assert_eq!(failures.record(now), (4, 16));
        now += SYNC_STREAK_RESET + Duration::from_secs(1);
        assert_eq!(failures.record(now), (1, 2));
    }
}

/// #231: the live path stores its outcome per event id, and reuses a stored
/// body rather than transcribing the same event twice.
#[cfg(test)]
mod live_transcript_tests {
    use super::*;
    use crate::test_support::{live_voice_notes, model_runs, offline_client, Scratch};

    const VOICE_ID: &str = "$voice:example.org";

    fn audio_content(duration_ms: u64) -> Value {
        json!({
            "msgtype": "m.audio",
            "body": "voice-message-recording.ogg",
            "url": "mxc://example.org/abc",
            "info": { "duration": duration_ms },
        })
    }

    #[tokio::test]
    async fn a_transient_live_failure_is_delivered_but_not_stored() {
        let client = offline_client().await;
        let voice = live_voice_notes(&client, None);
        let mut content = audio_content(41_500);
        // The offline client cannot download the media: a failure note, but a
        // passing one, so a later `read` may still backfill the transcript.
        let posted = transcribe_audio_body(
            Some(&voice),
            &client,
            VOICE_ID,
            "!r:example.org",
            &mut content,
            None,
        )
        .await;
        assert!(posted.is_none());
        let body = content["body"].as_str().unwrap().to_owned();
        assert!(body.contains("voice-message-recording.ogg"), "{body}");
        assert!(body.contains("transcription failed"), "{body}");
        // The lent content parsed: it was the download that failed.
        assert!(!body.contains("the event content is not"), "{body}");
        assert!(!body.contains("the event is not"), "{body}");
        assert_eq!(voice.stored(VOICE_ID).await, None);
    }

    #[tokio::test]
    async fn a_final_live_failure_is_stored_under_the_event_id() {
        use futures_util::FutureExt;

        let client = offline_client().await;
        let voice = live_voice_notes(&client, None);
        // Twenty minutes, over the 600s cap with no placeholder to trim with:
        // no retry can change that.
        let mut content = audio_content(20 * 60 * 1000);
        let note = transcribe::audio_note_from_content(&content).unwrap();
        let mut live = Box::pin(transcribe_audio_body(
            Some(&voice),
            &client,
            VOICE_ID,
            "!r:example.org",
            &mut content,
            None,
        ));
        // #678: with no queue and no download, the live path first yields
        // at the store write. Backfill must still wait for that write.
        assert!(live.as_mut().now_or_never().is_none());
        let mut backfill = Box::pin(voice.transcriber().transcribe_backfill(
            &note,
            async { voice.stored(VOICE_ID).await.is_none() },
            || async { panic!("downloaded an overlong note") },
        ));
        assert!(
            backfill.as_mut().now_or_never().is_none(),
            "backfill started before the live outcome was stored"
        );
        live.await;
        assert_eq!(backfill.await, None);
        let body = content["body"].as_str().unwrap().to_owned();
        assert!(body.contains("max_seconds"), "{body}");
        assert_eq!(voice.stored(VOICE_ID).await.as_deref(), Some(body.as_str()));
    }

    /// #707: 250 ms over the cap is over the cap. Rounded to the second it
    /// read 10:00, and the whole note was downloaded and transcribed.
    #[tokio::test]
    async fn a_note_milliseconds_over_the_cap_is_skipped_with_no_download_or_post() {
        let scratch = Scratch::new("safehoused-live-over-cap");
        let runs = scratch.join("runs");
        let client = offline_client().await;
        // `post_transcript` is on, and the command has no placeholder.
        let voice = live_voice_notes(&client, Some(&runs));
        let mut content = audio_content(600_250);
        let posted = transcribe_audio_body(
            Some(&voice),
            &client,
            VOICE_ID,
            "!r:example.org",
            &mut content,
            None,
        )
        .await;
        assert!(posted.is_none(), "nothing is posted to the room");
        assert_eq!(model_runs(&runs), 0);
        // The offline client cannot download: had the daemon tried, the
        // reason would be that failure, and it would not be stored.
        let body = content["body"].as_str().unwrap().to_owned();
        assert_eq!(
            body,
            "🎙 (audio, 10:00 — not transcribed: 10:00.250 is longer than the 10:00 \
             transcribe.max_seconds cap, and transcribe.command has no \
             {max_seconds}/{max_millis} placeholder to trim with) voice-message-recording.ogg"
        );
        assert_eq!(voice.stored(VOICE_ID).await.as_deref(), Some(body.as_str()));
    }

    /// #894: the live path lends the content to the media parse. It used to
    /// copy all of it, unused extension data included, even for a note it
    /// then skipped without a download.
    #[tokio::test]
    async fn a_live_note_is_not_copied_for_a_download_that_is_skipped() {
        const EXTENSION_STRINGS: usize = 4_096;

        let client = offline_client().await;
        let voice = live_voice_notes(&client, None);
        let mut content = audio_content(600_250);
        content["org.example.extension"] = json!(vec!["unused"; EXTENSION_STRINGS]);
        let extension = content["org.example.extension"].clone();

        let before = test_support::allocations();
        let posted = transcribe_audio_body(
            Some(&voice),
            &client,
            VOICE_ID,
            "!r:example.org",
            &mut content,
            None,
        )
        .await;
        let allocations = test_support::allocations() - before;

        assert!(posted.is_none());
        // A copy makes at least one request per string.
        assert!(
            allocations < EXTENSION_STRINGS,
            "{allocations} allocator requests: the content was copied"
        );
        let body = content["body"].as_str().unwrap();
        assert!(body.contains("max_seconds"), "{body}");
        assert_eq!(voice.stored(VOICE_ID).await.as_deref(), Some(body));
        assert_eq!(content["org.example.extension"], extension);
    }

    #[tokio::test]
    async fn a_stored_body_is_reused_without_a_model_run() {
        let dir = test_support::tempdir("safehoused-live-voice");
        let runs = dir.join("runs");
        let client = offline_client().await;
        let voice = live_voice_notes(&client, Some(&runs));
        voice
            .persist(
                VOICE_ID,
                &Transcription::Transcribed {
                    body: "🎙 (voice note, 0:42) already done".into(),
                    transcript: "already done".into(),
                },
            )
            .await;
        let mut content = audio_content(41_500);
        let posted = transcribe_audio_body(
            Some(&voice),
            &client,
            VOICE_ID,
            "!r:example.org",
            &mut content,
            None,
        )
        .await;
        assert!(posted.is_none(), "a reused transcript is not re-posted");
        assert_eq!(content["body"], "🎙 (voice note, 0:42) already done");
        assert!(!runs.exists(), "the model ran again");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// #302: a message sent while the daemon is stopped comes back in the *first*
/// `/sync` after the restart, which `boot` runs before any handler exists.
/// These drive the daemon's own boot-to-sync sequence — [`initial_sync`],
/// [`start_routing`], [`resilient_sync`], in the order `boot` and `run` call
/// them — against a controlled homeserver, across a real restart on one
/// on-disk store, so they fail if that first response misses the mailbox.
/// #326: that first response is also the only one an invite appears in, so
/// the same harness covers the invites [`start_routing`] finds in the store.
#[cfg(test)]
mod catch_up_tests {
    use std::path::Path;

    use matrix_sdk_store_encryption::StoreCipher;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    use super::*;
    use crate::test_support::Scratch;

    include!("voice_queue_tests.rs");
    include!("leave_tests.rs");

    const ROOM: &str = "!fleet:example.org";
    const BOT: &str = "@safehoused:example.org";
    /// Another host's daemon: its agents' envelopes arrive under this sender.
    const PEER: &str = "@peer-host:example.org";
    const HUMAN: &str = "@robb:example.org";
    /// A room [`BOT`] is invited to rather than already in (#326).
    const INVITED_ROOM: &str = "!new-room:example.org";
    /// A second room, invited to live.
    const OTHER_ROOM: &str = "!other:example.org";
    /// The sender of an invite.
    const INVITER: &str = "@ops:example.org";
    /// An inviter no allowlist names.
    const STRANGER: &str = "@stranger:example.org";

    #[derive(Default)]
    struct RoomLog {
        /// Everything the homeserver has to tell the account, oldest first:
        /// the timeline events of [`ROOM`] and the invites addressed to it.
        /// The sync token `s<n>` means "has been given the first `n`".
        items: Vec<Item>,
        /// The `since` of every `/sync` request, in arrival order.
        syncs: Vec<Option<String>>,
        /// The `timeout` of every `/sync` request, in the same order.
        sync_timeouts: Vec<Duration>,
        /// Position of the held long poll, consumed by `wait_until_caught_up`.
        held_at: Option<usize>,
        /// Serve redacted events in their original encrypted wire form in history.
        encrypted_redactions: bool,
        /// How long `/messages` takes to answer.
        history_delay: Duration,
        /// Set to refuse the next /sync with this status before the next batch.
        fail_next_sync: Option<u16>,
        /// Optional server-side cap on /messages pages.
        history_page_size: Option<usize>,
        history_requests: usize,
        fail_history: bool,
        /// Exclude the room from /sync until its first join.
        before_join: bool,
        /// An event for a second room, sent with the next batch of [`ROOM`].
        beside: Option<Value>,
        /// [`OTHER_ROOM`]'s history: what `beside` has sent so far.
        other: Vec<Value>,
        /// Leave [`ROOM`] out of a response that has nothing new for it.
        omit_quiet_room: bool,
        /// Never answer the next message the daemon sends.
        stall_next_send: bool,
        /// Set once such a send is waiting.
        stalled: bool,
        /// Every room the daemon has sent `/join` for, in arrival order.
        joins: Vec<String>,
        /// Never answer the next message containing this.
        stall_send_containing: Option<String>,
        /// Messages the daemon has sent.
        sends: usize,
        /// Media downloads the daemon has asked for.
        downloads: usize,
        /// Report [`ROOM`] as left.
        leaving: bool,
        /// The status to refuse `/join` with, if any.
        refuse_joins: Option<u16>,
        /// Every `/leave` and `/forget` the daemon has sent, in arrival order.
        exits: Vec<Exit>,
        /// The status and body every `/leave` is refused with.
        refuse_leaves: Option<(u16, Value)>,
        /// The same for the next `/leave` alone.
        refuse_next_leave: Option<(u16, Value)>,
        /// The request (`join`, `leave` or `forget`) whose answer is held back, until
        /// this is cleared. The request is recorded when it arrives.
        hold: Option<&'static str>,
        /// Rooms the account has left: `/joined_rooms` no longer lists them.
        gone: Vec<String>,
    }

    /// A `/leave` or `/forget` request: which of the two, the room, and the
    /// body.
    type Exit = (&'static str, String, Value);

    enum Item {
        /// An event in [`ROOM`]'s timeline.
        Event(Value),
        /// An invite to `room` from `inviter`.
        Invite { room: String, inviter: String },
    }

    impl Item {
        /// The timeline event this item is, if it is one.
        fn event(&self) -> Option<&Value> {
            match self {
                Item::Event(event) => Some(event),
                Item::Invite { .. } => None,
            }
        }
    }

    impl RoomLog {
        /// [`ROOM`]'s timeline events, oldest first.
        fn events(&self) -> impl Iterator<Item = &'_ Value> {
            self.items.iter().filter_map(Item::event)
        }

        /// The room's history as `/messages` serves it, oldest first. An
        /// event that has since been redacted comes back the way a homeserver
        /// keeps it: without its content, and with the redaction in
        /// `unsigned.redacted_because`.
        fn history(&self) -> Vec<Value> {
            let mut history: Vec<Value> = self.events().cloned().collect();
            for redaction in self
                .events()
                .filter(|event| event["type"] == "m.room.redaction")
            {
                for event in &mut history {
                    if event["event_id"] == redaction["redacts"] {
                        if self.encrypted_redactions {
                            event["type"] = json!("m.room.encrypted");
                        }
                        event["content"] = json!({});
                        event["unsigned"] = json!({"redacted_because": redaction});
                    }
                }
            }
            history
        }
    }

    /// One room on a loopback homeserver (the daemon's *outbound* Matrix
    /// client talking to its homeserver — the agent socket stays AF_UNIX,
    /// D8) that keeps receiving messages and invites whether or not a daemon
    /// is running, and answers `/sync` the way a real one does: everything
    /// after `since`, holding an empty incremental sync for the request's
    /// `timeout`. A `/join` is recorded and answered.
    struct Homeserver {
        url: String,
        log: Arc<std::sync::Mutex<RoomLog>>,
    }

    impl Homeserver {
        async fn start() -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind loopback");
            let url = format!("http://{}", listener.local_addr().unwrap());
            let log = Arc::new(std::sync::Mutex::new(RoomLog::default()));
            let accept_log = log.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let log = accept_log.clone();
                    tokio::spawn(async move {
                        let _ = serve_one(stream, log).await;
                    });
                }
            });
            Homeserver { url, log }
        }

        /// A message lands in the room, running daemon or not.
        fn post(&self, event: Value) {
            self.log.lock().unwrap().items.push(Item::Event(event));
        }

        /// An invite to `room` from `inviter` reaches the account, running
        /// daemon or not.
        fn invite(&self, room: &str, inviter: &str) {
            self.log.lock().unwrap().items.push(Item::Invite {
                room: room.to_owned(),
                inviter: inviter.to_owned(),
            });
        }

        /// Every room the daemon has sent `/join` for, in arrival order.
        fn joins(&self) -> Vec<String> {
            self.log.lock().unwrap().joins.clone()
        }

        /// From now on `/join` is refused.
        fn refuse_joins(&self, status: u16) {
            self.log.lock().unwrap().refuse_joins = Some(status);
        }

        /// From now on `/join` succeeds.
        fn allow_joins(&self) {
            self.log.lock().unwrap().refuse_joins = None;
        }

        /// Every `/leave` and `/forget` the daemon has sent, in arrival order.
        fn exits(&self) -> Vec<Exit> {
            self.log.lock().unwrap().exits.clone()
        }

        /// From now on `/leave` is refused with `status` and `body`.
        fn refuse_leaves(&self, status: u16, body: Value) {
            self.log.lock().unwrap().refuse_leaves = Some((status, body));
        }

        /// The next `/leave` is refused with `status` and `body`, and the ones
        /// after it are not.
        fn refuse_next_leave(&self, status: u16, body: Value) {
            self.log.lock().unwrap().refuse_next_leave = Some((status, body));
        }

        /// From now on every `verb` request (`join`, `leave` or `forget`) is recorded
        /// and then waits for [`Self::release`].
        fn hold(&self, verb: &'static str) {
            self.log.lock().unwrap().hold = Some(verb);
        }

        /// Answer what [`Self::hold`] held back.
        fn release(&self) {
            self.log.lock().unwrap().hold = None;
        }

        /// Wait for the daemon to have sent `count` `/leave` and `/forget`
        /// requests.
        async fn wait_for_exits(&self, count: usize) {
            tokio::time::timeout(Duration::from_secs(30), async {
                while self.exits().len() < count {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the daemon never left");
        }

        /// Another client on the account leaves `room` and forgets it. The
        /// homeserver stops listing the room and no `/sync` mentions it (#57).
        fn leave_elsewhere(&self, room: &str) {
            self.log.lock().unwrap().gone.push(room.to_owned());
        }

        /// Another client on the account joins [`OTHER_ROOM`]: `event` arrives
        /// in it with the next batch of [`ROOM`].
        fn join_other_elsewhere(&self, event: Value) {
            let mut log = self.log.lock().unwrap();
            log.gone.retain(|room| room != OTHER_ROOM);
            log.beside = Some(event);
        }

        /// The `since` of every `/sync` request so far.
        fn syncs(&self) -> Vec<Option<String>> {
            self.log.lock().unwrap().syncs.clone()
        }

        /// The `timeout` of every `/sync` request so far.
        fn sync_timeouts(&self) -> Vec<Duration> {
            self.log.lock().unwrap().sync_timeouts.clone()
        }

        /// From now on `/messages` — the boot thread replay's read of room
        /// history — takes `delay` to answer.
        fn delay_history(&self, delay: Duration) {
            self.log.lock().unwrap().history_delay = delay;
        }

        /// Wait for `count` join requests to arrive, even if their responses
        /// are still held.
        async fn wait_for_joins(&self, count: usize) {
            tokio::time::timeout(Duration::from_secs(30), async {
                while self.joins().len() < count {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the daemon never joined");
        }

        /// Wait for the daemon to be stuck in the send named by
        /// `stall_next_send`.
        async fn wait_until_stalled(&self) {
            tokio::time::timeout(Duration::from_secs(30), async {
                while !self.log.lock().unwrap().stalled {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the daemon never sent");
        }

        /// `resilient_sync` finishes routing each response before polling
        /// again. A held poll at the room's end means it has routed everything.
        async fn wait_until_caught_up(&self) {
            let caught_up = || {
                let mut log = self.log.lock().unwrap();
                log.held_at.take() == Some(log.items.len())
            };
            tokio::time::timeout(Duration::from_secs(30), async {
                while !caught_up() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the daemon never caught up with the room");
        }
    }

    /// `/sync`: everything after `since`, and how long the caller holds it.
    /// A cold start gets room state immediately. A quiet restart asks for
    /// zero timeout, so only a live poll can be held.
    ///
    /// An invite is in exactly the response whose window contains it, as
    /// tuwunel offers it: never again in a later one.
    fn sync_reply(
        log: &std::sync::Mutex<RoomLog>,
        since: Option<String>,
        timeout: Duration,
    ) -> (Value, Duration) {
        let mut log = log.lock().unwrap();
        log.syncs.push(since.clone());
        log.sync_timeouts.push(timeout);
        let seen = since
            .as_deref()
            .map_or(0, |s| s[1..].parse::<usize>().expect("sync token"));
        let beside = if seen < log.items.len() {
            log.beside.take()
        } else {
            None
        };
        log.other.extend(beside.clone());
        let fresh = &log.items[seen..];
        let fresh_is_empty = fresh.is_empty();
        let events: Vec<_> = fresh.iter().filter_map(Item::event).collect();
        let omitted = events.len().saturating_sub(10);
        // Sync positions count invites too. History positions count only room events.
        let start = log.events().count() - events.len() + omitted;
        let mut room = json!({"timeline": {
            "events": &events[omitted..], "limited": omitted > 0,
            "prev_batch": format!("t{start}"),
        }});
        if since.is_none() || seen == 0 {
            room["state"] = json!({"events": [
                {
                    "type": "m.room.create", "state_key": "", "sender": BOT,
                    "event_id": "$create", "origin_server_ts": 1,
                    "content": {"room_version": "10", "creator": BOT},
                },
                {
                    "type": "m.room.member", "state_key": BOT, "sender": BOT,
                    "event_id": "$join", "origin_server_ts": 2,
                    "content": {"membership": "join"},
                },
            ]});
        }
        let mut rooms = json!({"join": {}});
        if !log.before_join && !(log.omit_quiet_room && fresh_is_empty) {
            let section = if log.leaving { "leave" } else { "join" };
            rooms[section][ROOM] = room;
        }
        let invites: Vec<(&str, &str)> = fresh
            .iter()
            .filter_map(|item| match item {
                Item::Invite { room, inviter } => Some((room.as_str(), inviter.as_str())),
                Item::Event(_) => None,
            })
            .collect();
        if !invites.is_empty() {
            rooms["invite"] = json!(invites
                .into_iter()
                .map(|(room, inviter)| (room, invite_state(inviter)))
                .collect::<std::collections::BTreeMap<_, _>>());
        }
        if let Some(event) = beside {
            rooms["join"][OTHER_ROOM] = json!({"timeline": {"events": [event], "limited": false}});
        }
        let hold = if since.is_some() && fresh_is_empty {
            timeout
        } else {
            Duration::ZERO
        };
        log.held_at = (!hold.is_zero()).then_some(seen);
        (
            json!({
                "next_batch": format!("s{}", log.items.len()),
                "rooms": rooms,
            }),
            hold,
        )
    }

    /// The `invite_state` of an invite to [`BOT`] from `inviter`, as a
    /// homeserver sends it: the inviter's own stripped `m.room.member` event,
    /// and the one that invites [`BOT`] and carries the inviter as its
    /// sender. The SDK records who the daemon accepted an invite from only
    /// when it has both (#760).
    fn invite_state(inviter: &str) -> Value {
        json!({"invite_state": {"events": [
            {
                "type": "m.room.member", "state_key": inviter, "sender": inviter,
                "content": {"membership": "join"},
            },
            {
                "type": "m.room.member", "state_key": BOT, "sender": inviter,
                "content": {"membership": "invite"},
            },
        ]}})
    }

    /// The room id of a `/rooms/{room_id}/<verb>` path.
    fn room_of<'a>(path: &'a str, verb: &str) -> &'a str {
        path.strip_prefix("/_matrix/client/v3/rooms/")
            .and_then(|rest| rest.strip_suffix(verb))
            .expect("room path")
    }

    /// Wait for as long as the answer to `verb` is held back.
    async fn while_held(log: &std::sync::Mutex<RoomLog>, verb: &str) {
        while log.lock().unwrap().hold == Some(verb) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn serve_one(
        stream: tokio::net::TcpStream,
        log: Arc<std::sync::Mutex<RoomLog>>,
    ) -> std::io::Result<()> {
        let mut stream = BufReader::new(stream);
        let Some((head, body)) = crate::test_support::read_http_request(&mut stream).await else {
            return Ok(());
        };
        let request_line = head.lines().next().unwrap_or("");
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or("").to_owned();
        let target = parts.next().unwrap_or("").to_owned();
        let (path, query) = target.split_once('?').unwrap_or((&target, ""));

        let (status, reply) = match (method.as_str(), path) {
            ("GET", "/_matrix/client/versions") => (
                200,
                json!({"versions": ["v1.1", "v1.11"], "unstable_features": {}}),
            ),
            ("POST", "/_matrix/client/v3/keys/upload") => (
                200,
                json!({"one_time_key_counts": {"signed_curve25519": 50}}),
            ),
            ("POST", "/_matrix/client/v3/keys/query") => (200, json!({"device_keys": {}})),
            ("GET", "/_matrix/client/v3/joined_rooms") => {
                let log = log.lock().unwrap();
                let mut joined = vec![ROOM.to_owned()];
                if !log.other.is_empty() {
                    joined.push(OTHER_ROOM.to_owned());
                }
                for room in &log.joins {
                    if !joined.contains(room) {
                        joined.push(room.clone());
                    }
                }
                joined.retain(|room| !log.gone.contains(room));
                (200, json!({"joined_rooms": joined}))
            }
            // `/join`: recorded, so a test sees exactly when the daemon
            // accepted an invite.
            ("POST", p) if p.starts_with("/_matrix/client/v3/rooms/") && p.ends_with("/join") => {
                let room = room_of(p, "/join").to_owned();
                log.lock().unwrap().joins.push(room.clone());
                while_held(&log, "join").await;
                let mut log = log.lock().unwrap();
                if let Some(status) = log.refuse_joins {
                    let code = if status == 403 {
                        "M_FORBIDDEN"
                    } else {
                        "M_UNKNOWN"
                    };
                    (status, json!({"errcode": code, "error": "join refused"}))
                } else {
                    log.gone.retain(|gone| *gone != room);
                    (200, json!({"room_id": room}))
                }
            }
            // `/leave` and `/forget`: recorded, so a test sees exactly which
            // rooms the daemon asked to leave and to forget, and how.
            ("POST", p)
                if p.starts_with("/_matrix/client/v3/rooms/")
                    && (p.ends_with("/leave") || p.ends_with("/forget")) =>
            {
                let (verb, suffix) = if p.ends_with("/leave") {
                    ("leave", "/leave")
                } else {
                    ("forget", "/forget")
                };
                let room = room_of(p, suffix).to_owned();
                let sent = serde_json::from_slice(&body).expect("a JSON body");
                log.lock().unwrap().exits.push((verb, room.clone(), sent));
                while_held(&log, verb).await;
                let mut log = log.lock().unwrap();
                let refusal = match verb {
                    "leave" => log
                        .refuse_next_leave
                        .take()
                        .or_else(|| log.refuse_leaves.clone()),
                    _ => None,
                };
                match refusal {
                    Some(refusal) => refusal,
                    _ => {
                        if verb == "leave" {
                            log.gone.push(room);
                        }
                        (200, json!({}))
                    }
                }
            }
            ("GET", "/_matrix/client/v3/sync") => {
                let param = |name: &str| query.split('&').find_map(|kv| kv.strip_prefix(name));
                let since = param("since=").map(str::to_owned);
                // Absent means zero: the server answers at once.
                let timeout = Duration::from_millis(
                    param("timeout=").map_or(0, |ms| ms.parse().expect("sync timeout")),
                );
                let fail = log.lock().unwrap().fail_next_sync.take();
                if let Some(status) = fail {
                    let errcode = if status == 401 {
                        "M_UNKNOWN_TOKEN"
                    } else {
                        "M_UNKNOWN"
                    };
                    (status, json!({"errcode": errcode, "error": "refused"}))
                } else {
                    let (reply, hold) = sync_reply(&log, since, timeout);
                    if !hold.is_zero() {
                        // A long poll: held until its timeout, or until the client
                        // goes away — a daemon that is dropped never reads it.
                        let mut closed = [0u8; 1];
                        tokio::select! {
                            () = tokio::time::sleep(hold) => {}
                            _ = stream.read(&mut closed) => return Ok(()),
                        }
                    }
                    (200, reply)
                }
            }
            ("GET", p) if p.ends_with("/messages") && log.lock().unwrap().fail_history => (
                403,
                json!({"errcode": "M_FORBIDDEN", "error": "history inaccessible"}),
            ),
            ("GET", p) if p.contains("/download/") => {
                log.lock().unwrap().downloads += 1;
                (200, json!("audio"))
            }
            // A backward page ending before `from`, with redactions applied.
            ("GET", p) if p.ends_with("/messages") => {
                let param = |name: &str| query.split('&').find_map(|kv| kv.strip_prefix(name));
                let (mut chunk, delay, from, end) = {
                    let mut log = log.lock().unwrap();
                    log.history_requests += 1;
                    let room = room_of(p, "/messages").to_owned();
                    let history = match room.as_str() {
                        ROOM => log.history(),
                        OTHER_ROOM => log.other.clone(),
                        _ => Vec::new(),
                    };
                    // `t<n>` counts room events, a sync token `s<n>` counts items.
                    let from = param("from=t").map(|n| n.parse().unwrap());
                    let from = from.or_else(|| {
                        let seen: usize = param("from=s")?.parse().unwrap();
                        (room == ROOM)
                            .then(|| log.items[..seen].iter().filter_map(Item::event).count())
                    });
                    let from: usize = from.unwrap_or(history.len());
                    let limit = param("limit=").unwrap().parse::<usize>().unwrap();
                    let end =
                        from.saturating_sub(limit.min(log.history_page_size.unwrap_or(limit)));
                    (history[end..from].to_vec(), log.history_delay, from, end)
                };
                tokio::time::sleep(delay).await;
                chunk.reverse();
                for event in &mut chunk {
                    event["room_id"] = json!(room_of(p, "/messages"));
                }
                let mut page = json!({"start": format!("t{from}"), "chunk": chunk});
                if end > 0 {
                    page["end"] = json!(format!("t{end}"));
                }
                (200, page)
            }
            // Asked before the first send: the room is not encrypted.
            ("GET", p) if p.ends_with("/state/m.room.encryption/") => {
                (404, json!({"errcode": "M_NOT_FOUND", "error": "not found"}))
            }
            ("PUT", p) if p.contains("/send/") => {
                let stall = {
                    let mut log = log.lock().unwrap();
                    log.sends += 1;
                    let mut stall = std::mem::take(&mut log.stall_next_send);
                    let sent = String::from_utf8_lossy(&body);
                    if log
                        .stall_send_containing
                        .as_ref()
                        .is_some_and(|text| sent.contains(text.as_str()))
                    {
                        log.stall_send_containing = None;
                        stall = true;
                    }
                    log.stalled |= stall;
                    stall
                };
                if stall {
                    // Until the daemon is dropped.
                    let _ = stream.read(&mut [0u8; 1]).await;
                    return Ok(());
                }
                (200, json!({"event_id": "$sent"}))
            }
            _ => (
                404,
                json!({"errcode": "M_UNRECOGNIZED", "error": "unrecognized"}),
            ),
        };
        let reply = reply.to_string();
        let response = format!(
            "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{reply}",
            reply.len()
        );
        stream.get_mut().write_all(response.as_bytes()).await?;
        stream.get_mut().shutdown().await
    }

    fn personas() -> Vec<String> {
        vec!["writer_agent".to_owned(), "reviewer_agent".to_owned()]
    }

    /// A client on the store in `dir`, with the daemon's session restored.
    async fn open_store(hs: &Homeserver, dir: &Path) -> (Client, InviteMarkers) {
        let no_retry = matrix_sdk::config::RequestConfig::new().disable_retry();
        open_store_with(hs, dir, no_retry).await
    }

    /// [`open_store`] for a client that sends its requests as `config` says.
    async fn open_store_with(
        hs: &Homeserver,
        dir: &Path,
        config: matrix_sdk::config::RequestConfig,
    ) -> (Client, InviteMarkers) {
        let (stores, markers) = matrix_store::open(&dir.join("store"), None)
            .await
            .expect("stores");
        let client = Client::builder()
            .homeserver_url(&hs.url)
            .store_config(stores)
            .request_config(config)
            .build()
            .await
            .expect("client");
        let session: MatrixSession = serde_json::from_value(json!({
            "user_id": BOT, "device_id": "BOTDEVICE", "access_token": "token",
        }))
        .expect("session json");
        client.restore_session(session).await.expect("restore");
        (client, markers)
    }

    /// One run of the daemon on the state in `dir`; dropping it is the stop.
    struct Daemon {
        client: Client,
        contexts: HandlerContexts,
        rooms: RoomTracking,
        /// The `read` backfill queue of a daemon that transcribes. No worker
        /// runs here: a test takes the jobs and runs them itself.
        backfill: Option<tokio::sync::mpsc::Receiver<transcripts::BackfillJob>>,
    }

    impl Daemon {
        /// The warm half of `boot` (the store, the restored session, the first
        /// sync), then what `run` does with the booted client up to the sync
        /// loop: open the mailbox and [`start_routing`]. The E2EE bootstrap
        /// and recovery steps of `boot` need a real homeserver and are not
        /// part of what is under test.
        async fn start(hs: &Homeserver, dir: &Path) -> Self {
            Self::start_with(hs, dir, personas(), None, None, None).await
        }

        /// [`Self::start`] for a daemon configured with public-feed egress.
        async fn start_with_egress(hs: &Homeserver, dir: &Path, egress: EgressHandle) -> Self {
            Self::start_with(hs, dir, personas(), egress, None, None).await
        }

        /// [`Self::start`] for a daemon whose `invite_allowlist` is `allowlist`.
        async fn start_with_invite_allowlist(
            hs: &Homeserver,
            dir: &Path,
            allowlist: Vec<&str>,
        ) -> Self {
            Self::start_with(hs, dir, personas(), None, Some(allowlist), None).await
        }

        async fn start_with(
            hs: &Homeserver,
            dir: &Path,
            personas: Vec<String>,
            egress: EgressHandle,
            invite_allowlist: Option<Vec<&str>>,
            voice: Option<&Gate>,
        ) -> Self {
            let (client, markers) = open_store(hs, dir).await;
            let catch_up = initial_sync(&client).await.expect("initial sync");

            let mailbox = Mailbox::open(&dir.join("mailbox.sqlite3")).expect("mailbox");
            let registry = Registry::new(personas, mailbox);
            registry.set_invite_markers(Arc::new(markers));
            let (transcriber, backfill) = match voice {
                Some(gate) => {
                    let store = TranscriptStore::with_cipher(client.clone(), gate.cipher());
                    let transcriber = Transcriber::open(gate.config()).expect("transcriber");
                    let (voice, backfill) = VoiceNotes::new(transcriber, store);
                    registry.set_voice_notes(voice.clone());
                    (Some(voice), Some(backfill))
                }
                None => (None, None),
            };
            let contexts = HandlerContexts {
                registry,
                invite_allowlist: Arc::new(
                    invite_allowlist.map(|list| list.into_iter().map(str::to_owned).collect()),
                ),
                unknown_persona_ack: true,
                egress,
                transcriber,
                alone_watch: None,
            };
            let rooms = start_routing(&client, &contexts, catch_up).await;
            Daemon {
                client,
                contexts,
                rooms,
                backfill,
            }
        }

        /// `run`'s live sync loop, until the daemon has been given everything
        /// in the room and has come back for more.
        async fn sync_until_caught_up(&mut self, hs: &Homeserver) {
            tokio::select! {
                result = resilient_sync(&self.client, &self.contexts, &mut self.rooms) => {
                    panic!("the sync loop exited: {result:?}")
                }
                () = hs.wait_until_caught_up() => {}
            }
        }

        /// Run the sync loop until routing is stuck in the unknown-persona
        /// ack of a message it has just filed, and abandon it there, as a
        /// signal does.
        async fn sync_until_stalled(&mut self, hs: &Homeserver) {
            tokio::select! {
                result = resilient_sync(&self.client, &self.contexts, &mut self.rooms) => {
                    panic!("the sync loop exited: {result:?}")
                }
                () = hs.wait_until_stalled() => {}
            }
        }

        /// A consuming `check`, as the `check` op runs it: `(event_id, to,
        /// body)` of each entry, plus the redaction target when the entry is
        /// a redaction notification.
        async fn check(&self, persona: &str) -> Vec<(String, String, String, Option<String>)> {
            self.contexts
                .registry
                .mailbox
                .check(persona, true, None)
                .await
                .expect("check")
                .entries
                .into_iter()
                .map(|entry| {
                    (
                        entry.event_id,
                        entry.envelope.to,
                        entry.envelope.body,
                        entry.redaction.map(|r| r.redacts),
                    )
                })
                .collect()
        }
    }

    fn mail(event_id: &str, to: &str, body: &str) -> (String, String, String, Option<String>) {
        (event_id.to_owned(), to.to_owned(), body.to_owned(), None)
    }

    /// A direct handoff from an agent on another host.
    fn handoff(event_id: &str, to: &str, body: &str) -> Value {
        json!({
            "type": "m.room.message", "event_id": event_id, "sender": PEER,
            "origin_server_ts": 3,
            "content": {
                "msgtype": "m.text",
                "body": "rendered text agents never read",
                envelope::ENVELOPE_KEY: {
                    "v": 1, "from": "research_agent", "to": to, "type": "handoff", "body": body,
                },
            },
        })
    }

    /// A human message with no envelope; `root` threads it under an earlier
    /// event.
    fn human(event_id: &str, root: Option<&str>, body: &str) -> Value {
        let mut content = json!({"msgtype": "m.text", "body": body});
        if let Some(root) = root {
            content["m.relates_to"] = envelope::thread_relation(root, root);
        }
        json!({
            "type": "m.room.message", "event_id": event_id, "sender": HUMAN,
            "origin_server_ts": 3, "content": content,
        })
    }

    /// `event` as its sender's client encrypts it, and that session's key as a
    /// key-export file: importing it stands in for the key arriving.
    fn encrypted(event: &Value, key_file: &Path) -> Value {
        use vodozemac::megolm::{GroupSession, InboundGroupSession, SessionConfig};
        let config = SessionConfig::version_1();
        let mut session = GroupSession::new(config);
        let key =
            InboundGroupSession::new(&session.session_key(), config).export_at_first_known_index();
        let sender_key =
            vodozemac::Curve25519PublicKey::from(&vodozemac::Curve25519SecretKey::new());
        let exported = serde_json::from_value(json!({
            "algorithm": "m.megolm.v1.aes-sha2", "room_id": ROOM,
            "sender_key": sender_key.to_base64(), "session_id": session.session_id(),
            "session_key": key.to_base64(), "sender_claimed_keys": {},
            "forwarding_curve25519_key_chain": [],
        }))
        .expect("exported key");
        let export =
            matrix_sdk_crypto::encrypt_room_key_export(&[exported], "pw", 1).expect("export");
        std::fs::write(key_file, export).expect("key file");
        let plaintext = json!({
            "type": event["type"], "content": event["content"], "room_id": ROOM,
        });
        let mut event = event.clone();
        event["type"] = json!("m.room.encrypted");
        event["content"] = json!({
            "algorithm": "m.megolm.v1.aes-sha2",
            "ciphertext": session.encrypt(plaintext.to_string()).to_base64(),
            "session_id": session.session_id(),
        });
        event
    }

    impl Daemon {
        async fn receive_key(&self, key_file: &Path) {
            let imported = self
                .client
                .encryption()
                .import_room_keys(key_file.to_owned(), "pw")
                .await
                .expect("import");
            assert_eq!(imported.imported_count, 1);
        }

        fn waiting(&self) -> Value {
            self.contexts.registry.status()["undecryptable_waiting"].clone()
        }
    }

    /// #377: a room key that arrives after its message still gets the message
    /// delivered, once.
    async fn late_key(restart: bool) {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-late-key");
        hs.post(human("$old", None, "before startup"));
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        let key = dir.join("key");
        hs.post(encrypted(
            &human("$late", None, "@writer_agent are you there?"),
            &key,
        ));
        daemon.sync_until_caught_up(&hs).await;
        assert!(daemon.check("writer_agent").await.is_empty());
        assert_eq!(daemon.waiting(), 1);

        if restart {
            drop(daemon);
            daemon = Daemon::start(&hs, dir.path()).await;
            assert_eq!(daemon.waiting(), 1);
        }
        daemon.receive_key(&key).await;
        hs.post(human("$next", None, "@writer_agent hello?"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("writer_agent").await,
            [
                mail("$next", "writer_agent", "hello?"),
                mail("$late", "writer_agent", "are you there?"),
            ]
        );
        assert_eq!(daemon.waiting(), 0);

        hs.post(human("$last", None, "@writer_agent bye"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("writer_agent").await,
            [mail("$last", "writer_agent", "bye")]
        );
        drop(daemon);
    }

    #[tokio::test]
    async fn a_message_is_delivered_when_its_key_arrives_late() {
        late_key(false).await;
    }

    #[tokio::test]
    async fn a_message_waits_for_its_key_across_a_restart() {
        late_key(true).await;
    }

    /// #363 routes events again from the saved position after a restart. One
    /// that decrypts by then is delivered there, and not again by the retry.
    #[tokio::test]
    async fn a_kept_message_routed_again_after_its_key_arrived_is_delivered_once() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-late-key-rerouted");
        hs.post(human("$old", None, "before startup"));
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        let key = dir.join("key");
        hs.post(encrypted(&human("$late", None, "@writer_agent hi"), &key));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.waiting(), 1);
        daemon.receive_key(&key).await;
        daemon
            .contexts
            .registry
            .mailbox
            .set_routing_position(ROOM, Some("$old"))
            .await
            .unwrap();
        drop(daemon);

        let daemon = Daemon::start(&hs, dir.path()).await;
        assert_eq!(
            daemon.check("writer_agent").await,
            [mail("$late", "writer_agent", "hi")]
        );
        assert_eq!(daemon.waiting(), 0);
        drop(daemon);
    }

    #[tokio::test]
    async fn a_redacted_message_is_not_delivered_when_its_key_arrives() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-late-key-redacted");
        hs.post(human("$old", None, "before startup"));
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        let key = dir.join("key");
        hs.post(encrypted(&human("$oops", None, "@writer_agent oops"), &key));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.waiting(), 1);
        hs.post(json!({
            "type": "m.room.redaction", "event_id": "$redaction", "sender": HUMAN,
            "origin_server_ts": 4, "redacts": "$oops", "content": {"redacts": "$oops"},
        }));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.waiting(), 0);
        daemon.receive_key(&key).await;
        hs.post(human("$next", None, "@writer_agent hello?"));
        daemon.sync_until_caught_up(&hs).await;
        let ids: Vec<_> = daemon
            .check("writer_agent")
            .await
            .into_iter()
            .map(|(id, ..)| id)
            .collect();
        assert_eq!(ids, ["$redaction", "$next"]);
        drop(daemon);
    }

    fn conflicting_redaction() -> Value {
        let mut event = redaction("$redaction", "$nested");
        event["redacts"] = json!("$top");
        event
    }

    /// The delay buffer `db`, opened with `room` as the only listed room.
    /// The hour's delay keeps the background poll out of the test, so we can
    /// see exactly what would publish.
    fn delay_buffer(dir: &Path, db: &str, room: &str) -> Arc<Egress> {
        Egress::open(
            EgressConfig {
                rooms: vec![room.to_owned()],
                sink_path: Some(dir.join("feed.jsonl")),
                sink_url: None,
                sink_url_file: None,
                delay_seconds: 3600,
                deny_patterns: vec!["secret".to_owned()],
            },
            &dir.join(db),
        )
        .unwrap()
    }

    /// Both candidates have a pending completion.
    async fn pending_completions(dir: &Path, db: &str) -> Arc<Egress> {
        let egress = delay_buffer(dir, db, ROOM);
        let mut meta = test_support::completion_meta();
        meta["visibility"] = json!("public");
        let completion = envelope::Envelope {
            meta: Some(meta),
            ..test_support::envelope("writer_agent", "*", "completion", "done")
        };
        for id in ["$top", "$nested"] {
            assert!(egress.consider(ROOM, id, &completion).await.unwrap());
        }
        egress
    }

    async fn assert_only_top_level_target_remains(daemon: &Daemon) {
        let waiting = daemon
            .contexts
            .registry
            .mailbox
            .undecryptable()
            .await
            .unwrap();
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0].event_id, "$top");
        let egress = daemon.contexts.egress.as_ref().unwrap();
        let published = egress.publish_due(i64::MAX).await.unwrap();
        assert_eq!(published.len(), 1);
        assert_eq!(published[0].event_id, "$top");
    }

    #[tokio::test]
    async fn redaction_prefers_content_target_on_dispatch_and_replay() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-redaction-replay");
        hs.post(human("$old", None, "before startup"));
        let egress = pending_completions(dir.path(), "live.sqlite3").await;
        let mut daemon = Daemon::start_with_egress(&hs, dir.path(), Some(egress)).await;
        let nested = encrypted(&human("$nested", None, "nested"), &dir.join("nested"));
        hs.post(encrypted(&human("$top", None, "top"), &dir.join("top")));
        hs.post(nested.clone());
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.waiting(), 2);

        hs.post(conflicting_redaction());
        daemon.sync_until_caught_up(&hs).await;
        assert_only_top_level_target_remains(&daemon).await;
        let mail = daemon.check("writer_agent").await;
        assert_eq!(event_ids(&mail), ["$redaction"]);
        assert_eq!(mail[0].3.as_deref(), Some("$nested"));

        // Replay just the redaction with a fresh retry and delay buffer. The
        // writer has consumed the notice and the reviewer has not.
        let mailbox = &daemon.contexts.registry.mailbox;
        mailbox
            .keep_undecryptable(ROOM, "$nested", &nested.to_string())
            .await
            .unwrap();
        mailbox
            .set_routing_position(ROOM, Some("$nested"))
            .await
            .unwrap();
        drop(daemon);
        let egress = pending_completions(dir.path(), "replay.sqlite3").await;
        let daemon = Daemon::start_with_egress(&hs, dir.path(), Some(egress)).await;
        assert_only_top_level_target_remains(&daemon).await;
        assert!(daemon.check("writer_agent").await.is_empty());
        assert_eq!(daemon.check("reviewer_agent").await, mail);
        drop(daemon);
    }

    async fn busy_room(restart: bool) {
        let hs = Homeserver::start().await;
        hs.log.lock().unwrap().history_page_size = Some(4);
        let dir = Scratch::new("safehoused-limited-sync");
        hs.post(handoff("$old", "reviewer_agent", "before startup"));
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(human("$root", None, "@reviewer_agent review this"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.check("reviewer_agent").await.len(), 1);

        let mut expected = Vec::new();
        for i in 0..25 {
            let id = format!("$busy{i}");
            hs.post(if i == 0 {
                handoff(&id, "reviewer_agent", "reply")
            } else {
                human(
                    &id,
                    Some("$root"),
                    if i == 15 {
                        "@writer_agent take over"
                    } else {
                        "reply"
                    },
                )
            });
            if i < 15 {
                expected.push(mail(&id, "reviewer_agent", "reply"));
            }
        }
        if restart {
            drop(daemon);
            // The resumed sync carries an invite alongside the limited timeline.
            hs.invite(INVITED_ROOM, INVITER);
            daemon = Daemon::start(&hs, dir.path()).await;
            assert_eq!(hs.joins(), [INVITED_ROOM]);
        } else {
            hs.log.lock().unwrap().fail_next_sync = Some(503);
        }
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.check("reviewer_agent").await, expected);
        let writer: Vec<_> = (15..25)
            .map(|i| {
                mail(
                    &format!("$busy{i}"),
                    "writer_agent",
                    if i == 15 { "take over" } else { "reply" },
                )
            })
            .collect();
        assert_eq!(daemon.check("writer_agent").await, writer);
        assert!(daemon.check("reviewer_agent").await.is_empty());
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 0);
        drop(daemon);
    }

    #[tokio::test]
    async fn limited_restart_recovers_mail_before_the_thread_changes_target() {
        busy_room(true).await;
    }

    #[tokio::test]
    async fn limited_live_sync_recovers_mail_after_a_retry() {
        busy_room(false).await;
    }

    /// #85: `status` reports the retry until a live sync completes, even with no rooms.
    #[tokio::test]
    async fn status_reports_a_failed_sync_until_the_next_one_completes() {
        let hs = Homeserver::start().await;
        hs.log.lock().unwrap().before_join = true;
        let dir = Scratch::new("safehoused-sync-retry-status");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        // The pending event lets the retry return immediately. Before the daemon
        // joins, the token advances but the response contains no rooms.
        hs.post(handoff("$hidden", "writer_agent", "before joining"));
        hs.log.lock().unwrap().fail_next_sync = Some(503);
        let registry = daemon.contexts.registry.clone();
        // Both are seen during one run of the loop, so the recovery is its own.
        let observed = tokio::time::timeout(Duration::from_secs(30), async {
            let status_when = async |connected: bool| loop {
                let status = registry.status();
                if status["connected"] == connected {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            let waiting = status_when(false).await;
            let retry = hs.syncs().len();
            (waiting, retry, status_when(true).await)
        });
        let (waiting, retry, recovered) = tokio::select! {
            result = resilient_sync(&daemon.client, &daemon.contexts, &mut daemon.rooms) => {
                panic!("the sync loop exited: {result:?}")
            }
            observed = observed => observed.expect("the sync loop never failed and recovered"),
        };
        assert_eq!(waiting["retry_attempt"], 1);
        assert_eq!(waiting["retry_backoff_secs"], 2);
        assert!(waiting["last_sync_completed_secs_ago"].is_null());
        // A retry resumes the saved position with the live long-poll timeout.
        assert_eq!(hs.syncs()[retry].as_deref(), Some("s0"));
        assert_eq!(hs.sync_timeouts()[retry], Duration::from_secs(30));
        assert!(recovered["retry_attempt"].is_null());
        assert!(recovered["retry_backoff_secs"].is_null());
        assert!(recovered["last_sync_completed_secs_ago"].is_number());
        assert!(daemon.check("writer_agent").await.is_empty());
        drop(daemon);
    }

    /// #52: a rejected token is not retried, and so never shows as a retry.
    #[tokio::test]
    async fn a_rejected_token_ends_the_sync_loop_without_a_retry() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-sync-fatal");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.log.lock().unwrap().fail_next_sync = Some(401);
        let sync = resilient_sync(&daemon.client, &daemon.contexts, &mut daemon.rooms);
        let err = tokio::time::timeout(Duration::from_secs(30), sync)
            .await
            .expect("the sync loop kept going")
            .unwrap_err();
        assert!(format!("{err:#}").contains("M_UNKNOWN_TOKEN"), "{err:#}");
        let status = daemon.contexts.registry.status();
        assert_eq!(status["connected"], true);
        assert!(status["retry_attempt"].is_null());
        drop(daemon);
    }

    #[tokio::test]
    async fn upgrade_with_no_marker_keeps_incremental_mail_and_reports_a_gap() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-marker-upgrade");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(handoff("$consumed", "writer_agent", "old"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.check("writer_agent").await.len(), 1);
        drop(daemon);
        // The pre-upgrade layout has a sync token and read cursors, but no
        // room positions, including for rooms whose mail was consumed.
        rusqlite::Connection::open(dir.join("mailbox.sqlite3"))
            .unwrap()
            .execute_batch("DROP TABLE routing_positions")
            .unwrap();
        for i in 0..25 {
            hs.post(handoff(&format!("$upgrade{i}"), "writer_agent", "new"));
        }
        let daemon = Daemon::start(&hs, dir.path()).await;
        let expected: Vec<_> = (15..25)
            .map(|i| mail(&format!("$upgrade{i}"), "writer_agent", "new"))
            .collect();
        assert_eq!(daemon.check("writer_agent").await, expected);
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 1);
        drop(daemon);
    }

    #[tokio::test]
    async fn incomplete_gaps_count_once_and_still_deliver_the_response() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-unfilled-gap");
        hs.post(handoff("$baseline", "writer_agent", "old"));
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        for gap in 1..=2 {
            {
                let mut log = hs.log.lock().unwrap();
                log.history_page_size = Some(1);
                log.history_requests = 0;
                log.fail_history = gap == 2;
            }
            for i in 0..25 {
                hs.post(handoff(
                    &format!("$gap{gap}-{i}"),
                    "writer_agent",
                    "handoff",
                ));
            }
            daemon.sync_until_caught_up(&hs).await;
            let newest: Vec<_> = (15..25)
                .map(|i| mail(&format!("$gap{gap}-{i}"), "writer_agent", "handoff"))
                .collect();
            assert_eq!(daemon.check("writer_agent").await, newest);
            assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], gap);
            if gap == 1 {
                assert_eq!(hs.log.lock().unwrap().history_requests, 10);
            }
        }
        // The marker advanced past each incomplete gap. The next limited
        // timeline can be recovered without refiling any of those messages.
        {
            let mut log = hs.log.lock().unwrap();
            log.fail_history = false;
            log.history_page_size = None;
        }
        for i in 0..11 {
            hs.post(handoff(&format!("$later{i}"), "writer_agent", "later"));
        }
        daemon.sync_until_caught_up(&hs).await;
        let later: Vec<_> = (0..11)
            .map(|i| mail(&format!("$later{i}"), "writer_agent", "later"))
            .collect();
        assert_eq!(daemon.check("writer_agent").await, later);
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 2);
        drop(daemon);
    }

    #[tokio::test]
    async fn first_join_skips_history_then_delivers_new_mail() {
        let hs = Homeserver::start().await;
        hs.log.lock().unwrap().before_join = true;
        let dir = Scratch::new("safehoused-first-join");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        for i in 0..25 {
            hs.post(handoff(&format!("$old{i}"), "writer_agent", "history"));
        }
        hs.post(membership("$joined", "join", None));
        hs.log.lock().unwrap().before_join = false;
        daemon.sync_until_caught_up(&hs).await;
        hs.post(handoff("$new", "writer_agent", "after joining"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("writer_agent").await,
            [mail("$new", "writer_agent", "after joining")]
        );
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 0);
        drop(daemon);
    }

    /// The daemon's own membership changing, as a timeline carries it.
    fn membership(event_id: &str, now: &str, previous: Option<&str>) -> Value {
        let mut event = json!({
            "type": "m.room.member", "event_id": event_id, "sender": BOT,
            "state_key": BOT, "origin_server_ts": 3, "content": {"membership": now},
        });
        if let Some(previous) = previous {
            event["unsigned"] = json!({"prev_content": {"membership": previous}});
        }
        event
    }

    /// A room first seen during live sync is mail from the join on, whether
    /// or not the timeline reaches back to the join, and the history before
    /// it still says whom a thread addresses (§5.2).
    async fn joined_while_running(after_join: usize) {
        let hs = Homeserver::start().await;
        hs.log.lock().unwrap().before_join = true;
        let dir = Scratch::new("safehoused-join-while-running");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(human("$root", None, "@reviewer_agent review this"));
        hs.post(membership("$joined", "join", Some("invite")));
        let mut expected = Vec::new();
        for i in 0..after_join {
            let id = format!("$after{i}");
            hs.post(handoff(&id, "writer_agent", "after joining"));
            expected.push(mail(&id, "writer_agent", "after joining"));
        }
        hs.log.lock().unwrap().before_join = false;
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.check("writer_agent").await, expected);
        assert!(daemon.check("reviewer_agent").await.is_empty());
        hs.post(human("$reply", Some("$root"), "any news"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [mail("$reply", "reviewer_agent", "any news")]
        );
        assert!(daemon.check("writer_agent").await.is_empty());
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 0);
        drop(daemon);
    }

    #[tokio::test]
    async fn a_join_inside_the_first_timeline_bounds_delivery() {
        joined_while_running(1).await;
    }

    #[tokio::test]
    async fn a_join_before_a_limited_first_timeline_is_paged_back_to() {
        joined_while_running(25).await;
    }

    /// Nothing sent between a leave and a rejoin is mail, though the room's
    /// visible history still holds it.
    async fn rejoined_between_syncs(history_fails: bool) {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-rejoin");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(handoff("$seen", "writer_agent", "before leaving"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.check("writer_agent").await.len(), 1);
        hs.post(membership("$left", "leave", Some("join")));
        for i in 0..12 {
            hs.post(handoff(&format!("$away{i}"), "writer_agent", "away"));
        }
        hs.post(membership("$rejoined", "join", Some("leave")));
        hs.post(handoff("$back", "writer_agent", "after rejoining"));
        hs.log.lock().unwrap().fail_history = history_fails;
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("writer_agent").await,
            [mail("$back", "writer_agent", "after rejoining")]
        );
        assert_eq!(
            daemon.contexts.registry.status()["unfilled_sync_gaps"],
            u64::from(history_fails)
        );
        drop(daemon);
    }

    #[tokio::test]
    async fn a_rejoin_excludes_mail_sent_while_away() {
        rejoined_between_syncs(false).await;
    }

    #[tokio::test]
    async fn a_rejoin_bounds_delivery_when_history_is_unreadable() {
        rejoined_between_syncs(true).await;
    }

    /// One response's worth of the room in which the daemon changes its
    /// profile, leaves and rejoins (#480). `writer_agent` is due
    /// [`MAIL_AROUND_AN_ABSENCE`], and the thread `reviewer_agent` was asked
    /// into while the daemon was away picks up again once it is back.
    fn absence_within_a_response() -> [Value; 9] {
        [
            handoff("$first", "writer_agent", "before the profile change"),
            membership("$renamed", "join", Some("join")),
            handoff("$second", "writer_agent", "after the profile change"),
            membership("$left", "leave", Some("join")),
            handoff("$away", "writer_agent", "away"),
            human("$root", None, "@reviewer_agent review this"),
            membership("$rejoined", "join", Some("leave")),
            human("$reply", Some("$root"), "any news"),
            handoff("$back", "writer_agent", "after rejoining"),
        ]
    }

    const MAIL_AROUND_AN_ABSENCE: [(&str, &str); 3] = [
        ("$first", "before the profile change"),
        ("$second", "after the profile change"),
        ("$back", "after rejoining"),
    ];

    /// Mail is what was sent while the daemon was in the room, in order, even
    /// when it left and came back within a single response. What was sent
    /// while it was away still says whom a thread addresses (§5.2).
    async fn left_and_rejoined_within_a_response(restart: bool) {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-absence-in-a-response");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(handoff("$seen", "writer_agent", "before"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.check("writer_agent").await.len(), 1);

        for event in absence_within_a_response() {
            hs.post(event);
        }
        if restart {
            // Nothing has synced since the posts: the warm boot routes them.
            drop(daemon);
            daemon = Daemon::start(&hs, dir.path()).await;
        } else {
            daemon.sync_until_caught_up(&hs).await;
        }
        assert_eq!(
            daemon.check("writer_agent").await,
            MAIL_AROUND_AN_ABSENCE.map(|(id, body)| mail(id, "writer_agent", body))
        );
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [mail("$reply", "reviewer_agent", "any news")]
        );
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 0);
        drop(daemon);
    }

    #[tokio::test]
    async fn an_absence_within_a_live_response_bounds_delivery() {
        left_and_rejoined_within_a_response(false).await;
    }

    #[tokio::test]
    async fn an_absence_within_the_first_response_after_a_restart_bounds_delivery() {
        left_and_rejoined_within_a_response(true).await;
    }

    /// Cold history establishes one position. Live and warm sync commit each
    /// routed event once, including the last event in each response (#418).
    #[tokio::test]
    async fn routing_positions_are_committed_once_in_order() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-position-order");
        let path = dir.join("mailbox.sqlite3");
        Mailbox::open(&path).unwrap();
        let db = rusqlite::Connection::open(path).unwrap();
        db.execute_batch(
            "CREATE TABLE positions (event_id TEXT);
             CREATE TRIGGER record_position AFTER INSERT ON routing_positions
             BEGIN INSERT INTO positions VALUES (NEW.event_id); END",
        )
        .unwrap();

        hs.post(human("$old", None, "history"));
        hs.post(human("$baseline", None, "history"));
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(human("$single", None, "live"));
        daemon.sync_until_caught_up(&hs).await;
        for id in ["$a", "$b", "$c"] {
            hs.post(human(id, None, "live"));
        }
        daemon.sync_until_caught_up(&hs).await;
        drop(daemon);
        hs.post(human("$warm", None, "while down"));
        let daemon = Daemon::start(&hs, dir.path()).await;

        let positions: Vec<String> = db
            .prepare("SELECT event_id FROM positions ORDER BY rowid")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            positions,
            ["$baseline", "$single", "$a", "$b", "$c", "$warm"]
        );
        drop(daemon);
        drop(db);
    }

    /// A position the database refuses is that room's problem: the response
    /// is still routed, and the next fill starts from where routing really got.
    #[tokio::test]
    async fn a_failed_position_write_is_reported_and_does_not_stop_routing() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-position-write");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(handoff("$first", "writer_agent", "one"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.check("writer_agent").await.len(), 1);
        let db = rusqlite::Connection::open(dir.join("mailbox.sqlite3")).unwrap();
        db.execute_batch(
            "CREATE TRIGGER refuse BEFORE INSERT ON routing_positions
             WHEN NEW.room_id = '!fleet:example.org'
             BEGIN SELECT RAISE(FAIL, 'injected'); END",
        )
        .unwrap();
        // The other room's update is routed after the one that fails.
        hs.log.lock().unwrap().beside = Some(handoff("$other", "writer_agent", "elsewhere"));
        hs.post(handoff("$second", "writer_agent", "two"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("writer_agent").await,
            [
                mail("$second", "writer_agent", "two"),
                mail("$other", "writer_agent", "elsewhere"),
            ]
        );
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 1);

        // The first two fills need the in-memory position. Once writes
        // recover, the third must use the newer stored one or refile mail.
        for batch in 1..=3 {
            if batch == 2 {
                db.execute_batch("DROP TRIGGER refuse").unwrap();
            }
            let mut expected = Vec::new();
            for i in 0..11 {
                let id = format!("$later{batch}-{i}");
                hs.post(handoff(&id, "writer_agent", "later"));
                expected.push(mail(&id, "writer_agent", "later"));
            }
            daemon.sync_until_caught_up(&hs).await;
            assert_eq!(daemon.check("writer_agent").await, expected);
        }
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 2);
        drop(db);
        drop(daemon);
    }

    /// #538: the mailbox cleanup shares each delivery's transaction, and here
    /// it fails for every persona while `event` is routed. The room's
    /// position still passes the event, so nothing delivers it again: it has
    /// to be in the mailbox already, once, when the daemon comes back.
    /// Returns what each of [`personas`] then has to read.
    async fn routed_while_the_cleanup_fails(
        event: Value,
    ) -> Vec<Vec<(String, String, String, Option<String>)>> {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-cleanup-fault");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        // Read mail, for each persona's next delivery to collect.
        hs.post(handoff("$read", "*", "read"));
        daemon.sync_until_caught_up(&hs).await;
        for persona in personas() {
            assert_eq!(daemon.check(&persona).await.len(), 1);
        }
        let db = rusqlite::Connection::open(dir.join("mailbox.sqlite3")).unwrap();
        let stored = |event_id: &str| -> i64 {
            let count = "SELECT COUNT(*) FROM messages WHERE event_id = ?1";
            db.query_row(count, [event_id], |row| row.get(0)).unwrap()
        };
        db.execute_batch(
            "CREATE TRIGGER refuse BEFORE DELETE ON messages
             BEGIN SELECT RAISE(FAIL, 'injected'); END",
        )
        .unwrap();
        hs.post(event);
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(stored("$read"), 2, "the cleanup went through");
        db.execute_batch("DROP TRIGGER refuse").unwrap();
        drop(daemon);

        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(handoff("$after", "*", "after"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(stored("$read"), 0, "a later delivery did not clean up");
        let mut unread = Vec::new();
        for persona in personas() {
            unread.push(daemon.check(&persona).await);
        }
        drop(db);
        drop(daemon);
        unread
    }

    #[tokio::test]
    async fn mail_routed_while_the_cleanup_fails_survives_a_restart() {
        let unread = routed_while_the_cleanup_fails(handoff("$new", "writer_agent", "new")).await;
        let after = mail("$after", "*", "after");
        assert_eq!(
            unread,
            [
                vec![mail("$new", "writer_agent", "new"), after.clone()],
                vec![after],
            ]
        );
    }

    /// Every persona is notified of a redaction, each behind its own failing
    /// cleanup.
    #[tokio::test]
    async fn a_redaction_routed_while_the_cleanup_fails_survives_a_restart() {
        let unread = routed_while_the_cleanup_fails(redaction("$gone", "$read")).await;
        let notice = (
            "$gone".to_owned(),
            "*".to_owned(),
            format!("redaction: {HUMAN} redacted $read in {ROOM}"),
            Some("$read".to_owned()),
        );
        let each = vec![notice, mail("$after", "*", "after")];
        assert_eq!(unread, [each.clone(), each]);
    }

    /// A message whose unknown-persona ack the daemon can be stopped in.
    fn stopper(event_id: &str) -> Value {
        human(event_id, None, "@nobody are you there")
    }

    fn event_ids(entries: &[(String, String, String, Option<String>)]) -> Vec<&str> {
        entries.iter().map(|entry| entry.0.as_str()).collect()
    }

    /// #363: the daemon stops part way through a response that is not
    /// `limited`, and the SDK has already saved the position after it.
    async fn stopped_mid_response(room_omitted: bool) {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-stop-mid-response");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(handoff("$seen", "writer_agent", "before"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.check("writer_agent").await.len(), 1);

        hs.post(handoff("$one", "writer_agent", "one"));
        hs.post(stopper("$two"));
        hs.post(handoff("$three", "writer_agent", "three"));
        hs.post(handoff("$four", "writer_agent", "four"));
        hs.log.lock().unwrap().stall_next_send = true;
        daemon.sync_until_stalled(&hs).await;
        drop(daemon);

        let mut expected = vec!["$one", "$two", "$three", "$four"];
        if room_omitted {
            hs.log.lock().unwrap().omit_quiet_room = true;
        } else {
            hs.post(handoff("$down", "writer_agent", "sent while down"));
            expected.push("$down");
        }
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(event_ids(&daemon.check("writer_agent").await), expected);
        assert_eq!(event_ids(&daemon.check("reviewer_agent").await), ["$two"]);
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 0);
        drop(daemon);
    }

    #[tokio::test]
    async fn a_stop_mid_response_loses_and_repeats_no_mail() {
        stopped_mid_response(false).await;
    }

    #[tokio::test]
    async fn a_stop_mid_response_is_recovered_for_a_room_left_out_after_the_restart() {
        stopped_mid_response(true).await;
    }

    /// #660: /messages supplies the first 90 events. Stop in the ack of
    /// the first event from /sync, after filing it but before saving its ID.
    #[tokio::test]
    async fn a_stop_after_backfill_resumes_at_the_first_sync_event() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-stop-after-backfill");
        hs.post(human("$baseline", None, "history"));
        let mut daemon = Daemon::start(&hs, dir.path()).await;

        let mut expected = Vec::new();
        for n in 1..=100 {
            let id = format!("$event{n}");
            hs.post(if n == 91 {
                stopper(&id)
            } else {
                handoff(&id, "*", "handoff")
            });
            expected.push(id);
        }
        hs.log.lock().unwrap().stall_next_send = true;
        daemon.sync_until_stalled(&hs).await;
        assert_eq!(daemon.position().await.as_deref(), Some("$event90"));
        drop(daemon);

        let daemon = Daemon::start(&hs, dir.path()).await;
        assert_eq!(daemon.position().await.as_deref(), Some("$event100"));
        for persona in personas() {
            assert_eq!(
                event_ids(&daemon.check(&persona).await),
                expected,
                "{persona}"
            );
            assert!(daemon.check(&persona).await.is_empty());
        }
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 0);
    }

    #[tokio::test]
    async fn a_stop_between_two_rooms_recovers_the_second() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-stop-between-rooms");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.log.lock().unwrap().beside = Some(handoff("$other0", "writer_agent", "other"));
        hs.post(handoff("$seen", "writer_agent", "before"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.check("writer_agent").await.len(), 2);

        // Rooms are routed in id order, so `ROOM` is first.
        hs.log.lock().unwrap().beside = Some(handoff("$other1", "writer_agent", "other"));
        hs.post(handoff("$one", "writer_agent", "one"));
        hs.post(stopper("$two"));
        hs.log.lock().unwrap().stall_next_send = true;
        daemon.sync_until_stalled(&hs).await;
        assert_eq!(
            event_ids(&daemon.check("writer_agent").await),
            ["$one", "$two"],
            "the second room has not been reached"
        );
        drop(daemon);

        hs.log.lock().unwrap().omit_quiet_room = true;
        let daemon = Daemon::start(&hs, dir.path()).await;
        assert_eq!(event_ids(&daemon.check("writer_agent").await), ["$other1"]);
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 0);
        drop(daemon);
    }

    /// The event in flight at a stop is routed again, possibly after its
    /// mailbox row was consumed and collected.
    #[tokio::test]
    async fn a_redelivery_after_a_stop_does_not_refile_consumed_mail() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-stop-consumed");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(handoff("$seen", "writer_agent", "before"));
        daemon.sync_until_caught_up(&hs).await;
        hs.post(stopper("$consumed"));
        hs.log.lock().unwrap().stall_next_send = true;
        daemon.sync_until_stalled(&hs).await;
        assert_eq!(
            event_ids(&daemon.check("writer_agent").await),
            ["$seen", "$consumed"]
        );
        // Another delivery to the persona collects the consumed rows.
        daemon
            .contexts
            .registry
            .mailbox_deliver(
                false,
                OTHER_ROOM,
                "$later",
                PEER,
                &envelope::unknown_persona_ack("writer_agent", "x", &personas()),
            )
            .await
            .unwrap();
        let rows: i64 = rusqlite::Connection::open(dir.join("mailbox.sqlite3"))
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE event_id = '$consumed' \
                 AND persona = 'writer_agent'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rows, 0, "the consumed row is gone");
        drop(daemon);

        let daemon = Daemon::start(&hs, dir.path()).await;
        assert!(!event_ids(&daemon.check("writer_agent").await).contains(&"$consumed"));
        drop(daemon);
    }

    async fn clean_restart(room_omitted: bool) {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-clean-restart");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(handoff("$one", "writer_agent", "one"));
        daemon.sync_until_caught_up(&hs).await;
        drop(daemon);
        hs.log.lock().unwrap().omit_quiet_room = room_omitted;
        let daemon = Daemon::start(&hs, dir.path()).await;
        assert_eq!(event_ids(&daemon.check("writer_agent").await), ["$one"]);
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 0);
        drop(daemon);
    }

    #[tokio::test]
    async fn a_clean_restart_files_nothing_twice() {
        clean_restart(false).await;
        clean_restart(true).await;
    }

    #[tokio::test]
    async fn a_position_history_no_longer_reaches_is_counted_at_boot() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-unreachable-position");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(handoff("$one", "writer_agent", "one"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.check("writer_agent").await.len(), 1);
        drop(daemon);
        rusqlite::Connection::open(dir.join("mailbox.sqlite3"))
            .unwrap()
            .execute("UPDATE routing_positions SET event_id = '$nowhere'", [])
            .unwrap();
        let daemon = Daemon::start(&hs, dir.path()).await;
        assert!(daemon.check("writer_agent").await.is_empty());
        assert_eq!(daemon.contexts.registry.status()["unfilled_sync_gaps"], 1);
        drop(daemon);
    }

    /// The issue's scenario: a saved sync position, a previously consumed
    /// message, and a direct handoff that exists only in the first response
    /// after the restart. The live loop then waits for new events.
    #[tokio::test]
    async fn a_handoff_sent_while_the_daemon_was_down_is_delivered_exactly_once() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-catch-up-test");

        // First run. Nothing is saved yet, so its first sync is a page of
        // room history, not a catch-up: none of it is mail.
        hs.post(handoff(
            "$history",
            "reviewer_agent",
            "older than this store",
        ));
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(handoff("$consumed", "reviewer_agent", "first handoff"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [mail("$consumed", "reviewer_agent", "first handoff")],
            "the live loop delivers, and the recipient consumes, one handoff"
        );
        drop(daemon);

        // The daemon is down when the next handoff is sent.
        hs.post(handoff("$handoff", "reviewer_agent", "second handoff"));
        let synced_before_restart = hs.syncs().len();

        let mut daemon = Daemon::start(&hs, dir.path()).await;
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            hs.syncs()[synced_before_restart..],
            [
                // The restart's first sync resumes from the saved position
                // and is the only response that ever carries `$handoff` ...
                Some("s2".to_owned()),
                // ... the live loop long-polls from there.
                Some("s3".to_owned()),
            ],
            "{:?}",
            hs.syncs()
        );
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [mail("$handoff", "reviewer_agent", "second handoff")],
            "exactly the handoff sent while the daemon was down — not the \
             consumed one again, and not the history page"
        );
        assert_eq!(daemon.check("reviewer_agent").await, [], "delivered once");
        assert_eq!(
            daemon.check("writer_agent").await,
            [],
            "a direct handoff reaches only its recipient"
        );
        drop(daemon);
    }

    /// #486: `boot` waits on its first sync with no socket open, so a restart
    /// that missed nothing must not leave that request in a long poll. Only
    /// the resumed first sync asks to be answered at once: a cold start and
    /// the live loop keep the SDK's 30 s.
    #[tokio::test]
    async fn only_a_restart_asks_the_homeserver_not_to_hold_its_first_sync() {
        let long_poll = Duration::from_secs(30);
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-quiet-restart");

        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(handoff("$one", "writer_agent", "one"));
        daemon.sync_until_caught_up(&hs).await;
        drop(daemon);
        assert_eq!(hs.syncs()[0], None, "a cold start has no saved position");
        assert!(
            hs.sync_timeouts().iter().all(|asked| *asked == long_poll),
            "a cold start and the live loop long-poll: {:?}",
            hs.sync_timeouts()
        );

        // Nothing arrives while the daemon is down.
        let synced_before_restart = hs.syncs().len();
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        assert_eq!(
            hs.syncs()[synced_before_restart..],
            [Some("s1".to_owned())],
            "the restart syncs once, from the saved position"
        );
        assert_eq!(
            hs.sync_timeouts()[synced_before_restart..],
            [Duration::ZERO],
            "and asks not to be held"
        );

        hs.post(handoff("$two", "writer_agent", "two"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            hs.sync_timeouts()[synced_before_restart + 1..],
            // `$two` and the held long poll.
            [long_poll; 2],
            "the live loop after a restart still long-polls"
        );
        assert_eq!(
            event_ids(&daemon.check("writer_agent").await),
            ["$one", "$two"],
            "and the quiet restart refiled nothing"
        );
        drop(daemon);
    }

    /// #440: a live event is pushed to every connected socket as the one line
    /// [`message_event`] renders. That includes a direct message, which only
    /// the mailbox files by recipient, and the mailbox files it regardless.
    #[tokio::test]
    async fn live_handoffs_are_pushed_one_line_each_to_every_socket_and_still_filed() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-live-push");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        // A long TMPDIR can exceed the Unix socket address limit.
        let socket_dir = Scratch::new_in(Path::new("/tmp"), "push");
        let socket = socket_dir.join("sock");
        let (_stop, stop) = tokio::sync::watch::channel(());
        let rpc = tokio::spawn(rpc::serve(
            daemon.client.clone(),
            daemon.contexts.registry.clone(),
            socket.clone(),
            stop,
        ));
        let answer = Duration::from_secs(10);
        let mut agents = Vec::new();
        for persona in personas() {
            let stream = loop {
                match tokio::net::UnixStream::connect(&socket).await {
                    Ok(stream) => break stream,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        tokio::task::yield_now().await
                    }
                    Err(err) => panic!("connect: {err}"),
                }
            };
            let mut agent = BufReader::new(stream);
            let hello = format!("{}\n", json!({"op": "hello", "persona": persona}));
            agent.write_all(hello.as_bytes()).await.expect("hello");
            let mut reply = String::new();
            tokio::time::timeout(answer, agent.read_line(&mut reply))
                .await
                .expect("a hello reply")
                .expect("read");
            assert!(reply.contains(r#""ok":true"#), "{reply}");
            agents.push(agent);
        }

        hs.post(handoff("$live", "writer_agent", "over to you"));
        hs.post(handoff("$next", "reviewer_agent", "and to you"));
        daemon.sync_until_caught_up(&hs).await;

        let mut pushed = Vec::new();
        for agent in &mut agents {
            let mut lines = String::new();
            for _ in 0..2 {
                tokio::time::timeout(answer, agent.read_line(&mut lines))
                    .await
                    .expect("a push")
                    .expect("read");
            }
            pushed.push(lines);
        }
        let events: Vec<Value> = pushed[0]
            .lines()
            .map(|line| serde_json::from_str(line).expect("a JSON line"))
            .collect();
        assert_eq!(
            pushed[0],
            format!("{}\n{}\n", events[0], events[1]),
            "one line and one newline for each event"
        );
        assert_eq!(pushed[1], pushed[0], "the other persona's socket");
        let push = &events[0];
        assert_eq!(push["event"], "message");
        assert_eq!(push["room_id"], ROOM);
        assert_eq!(push["sender"], PEER);
        assert_eq!(push["event_id"], "$live");
        assert_eq!(push["envelope"]["to"], "writer_agent");
        assert_eq!(push["envelope"]["body"], "over to you");
        assert!(push.get("id").is_none(), "a push carries no `id`");
        assert_eq!(events[1]["event_id"], "$next");

        assert_eq!(
            daemon.check("writer_agent").await,
            [mail("$live", "writer_agent", "over to you")],
            "the push does not stand in for the mailbox"
        );
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [mail("$next", "reviewer_agent", "and to you")]
        );
        rpc.abort();
        drop(daemon);
    }

    /// The batch is routed like a live sync response, not merely filed:
    /// events keep their order, an un-tokened thread reply (§5.2) goes to
    /// whoever the thread addressed *when it was sent* — not to the persona a
    /// later message of the same batch re-addressed it to — and a redaction
    /// is delivered as the notification it would have been (#229).
    ///
    /// That redaction deletes the thread's root, the one message that
    /// addressed the thread before the downtime. By the time the daemon is
    /// back, room history returns the root without its content, so the reply
    /// sent before the hand-over can only reach its persona (rather than be
    /// broadcast to both) because the daemon kept who the thread addressed.
    #[tokio::test]
    async fn catch_up_events_keep_their_order_and_thread_routing() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-catch-up-test");

        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(human("$root", None, "@reviewer_agent please review"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [mail("$root", "reviewer_agent", "please review")]
        );
        drop(daemon);

        // All sent while the daemon is down, in one thread: a follow-up for
        // the reviewer, a hand-over to the writer, a follow-up for the
        // writer — and then the root is deleted.
        hs.post(human("$r1", Some("$root"), "one more thing"));
        hs.post(human("$r2", Some("$root"), "@writer_agent your turn"));
        hs.post(human("$r3", Some("$root"), "go ahead"));
        // The root's edit has only a fallback body. It still belongs to the
        // reviewer, even though the writer now owns the thread and history
        // will already show the root as redacted when the daemon restarts.
        let mut edit = human("$edit", None, "* revised request");
        edit["content"]["m.relates_to"] = json!({"rel_type": "m.replace", "event_id": "$root"});
        hs.post(edit);
        hs.post(json!({
            "type": "m.room.redaction", "event_id": "$redaction", "sender": HUMAN,
            "origin_server_ts": 4, "redacts": "$root", "content": {"redacts": "$root"},
        }));
        // Push all four events, including the redaction, into the history
        // gap. Reactions count toward the sync limit and generate no mail.
        for i in 0..10 {
            hs.post(json!({
                "type": "m.reaction", "event_id": format!("$reaction{i}"), "sender": HUMAN,
                "origin_server_ts": 5, "content": {"m.relates_to": {
                    "rel_type": "m.annotation", "event_id": "$r3", "key": "ok"
                }},
            }));
        }

        let mut daemon = Daemon::start(&hs, dir.path()).await;
        daemon.sync_until_caught_up(&hs).await;
        let pending = daemon
            .contexts
            .registry
            .mailbox
            .check("reviewer_agent", false, None)
            .await
            .unwrap();
        let edit = pending
            .entries
            .iter()
            .find(|entry| entry.event_id == "$edit")
            .expect("catch-up edit");
        assert_eq!(
            edit.matrix.as_ref().and_then(|m| m.replaces.as_deref()),
            Some("$root")
        );
        let redaction = (
            "$redaction".to_owned(),
            "*".to_owned(),
            format!("redaction: {HUMAN} redacted $root in {ROOM}"),
            Some("$root".to_owned()),
        );
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [
                mail("$r1", "reviewer_agent", "one more thing"),
                mail("$edit", "reviewer_agent", "* revised request"),
                redaction.clone()
            ]
        );
        assert_eq!(
            daemon.check("writer_agent").await,
            [
                mail("$r2", "writer_agent", "your turn"),
                mail("$r3", "writer_agent", "go ahead"),
                redaction
            ]
        );
        drop(daemon);
    }

    /// A daemon on a room whose whole history is `ids`, oldest first, served
    /// two events to a `/messages` page.
    async fn daemon_with_history(name: &str, ids: &[&str]) -> (Homeserver, Scratch, Daemon) {
        let hs = Homeserver::start().await;
        hs.log.lock().unwrap().history_page_size = Some(2);
        let dir = Scratch::new(name);
        for id in ids {
            hs.post(human(id, None, "history"));
        }
        let daemon = Daemon::start(&hs, dir.path()).await;
        (hs, dir, daemon)
    }

    impl Daemon {
        /// What the thread replay keeps of [`ROOM`]'s newest `max` events
        /// while `pending` are still to be routed: their IDs, oldest first.
        async fn replayed(&self, max: usize, pending: &[&str]) -> Vec<String> {
            let room = self
                .client
                .get_room(&RoomId::parse(ROOM).expect("room id"))
                .expect("the room");
            let pending = pending.iter().map(|id| (*id).to_owned()).collect();
            collect_recent_events(&room, max, None, &pending)
                .await
                .expect("room history")
                .iter()
                .map(|event| event["event_id"].as_str().expect("event id").to_owned())
                .collect()
        }
    }

    /// #302: the replay stops at the first event of the warm-start catch-up
    /// batch, wherever the rest of that batch — or anything newer — sits.
    ///
    /// #724: that is decided as each page of history arrives, not once all of
    /// it is held. The pages here are `$d $c` and `$b $a`, so a batch can
    /// begin on one and end on the other.
    #[tokio::test]
    async fn replay_stops_where_the_catch_up_batch_begins() {
        let (_hs, _dir, daemon) =
            daemon_with_history("safehoused-replay-cutoff", &["$a", "$b", "$c", "$d"]).await;
        let replayed = |pending| daemon.replayed(THREAD_REPLAY_MAX_EVENTS, pending);

        assert_eq!(replayed(&["$c"]).await, ["$a", "$b"]);
        // `$d` arrived after the first sync: it is the live loop's to observe.
        assert_eq!(replayed(&["$c", "$b"]).await, ["$a"]);
        assert!(replayed(&["$a"]).await.is_empty());
        // No batch in this room (or none of it within the replay window).
        assert_eq!(replayed(&[]).await, ["$a", "$b", "$c", "$d"]);
        assert_eq!(replayed(&["$z"]).await, ["$a", "$b", "$c", "$d"]);
        // `$c` is newer than the batch's first event though not part of it.
        assert_eq!(replayed(&["$d", "$b"]).await, ["$a"]);
        drop(daemon);
    }

    /// #724: an event the cutoff drops still counts toward the replay window.
    /// Counting only what is kept would page further back to make up the
    /// number, and rebuild thread state from history older than the window.
    #[tokio::test]
    async fn replay_window_counts_the_events_the_cutoff_drops() {
        let (hs, _dir, daemon) = daemon_with_history(
            "safehoused-replay-window",
            &["$a", "$b", "$c", "$d", "$e", "$f"],
        )
        .await;
        let requests = || std::mem::take(&mut hs.log.lock().unwrap().history_requests);
        requests();

        // The window is the newest four, and takes two pages to read.
        assert_eq!(daemon.replayed(4, &[]).await, ["$c", "$d", "$e", "$f"]);
        assert_eq!(requests(), 2);
        for (pending, kept) in [
            (&["$f"][..], &["$c", "$d", "$e"][..]),
            (&["$f", "$d"], &["$c"]),
            // The window's oldest event: nothing in it precedes the batch.
            (&["$c"], &[]),
            // Outside the window, so never read.
            (&["$b"], &["$c", "$d", "$e", "$f"]),
        ] {
            assert_eq!(daemon.replayed(4, pending).await, kept, "{pending:?}");
            assert_eq!(requests(), 2, "{pending:?}");
        }
        drop(daemon);
    }

    /// #724: trimming page by page keeps what truncating the whole history at
    /// its first pending event kept, whichever events are pending and
    /// wherever the pages break.
    #[tokio::test]
    async fn replay_cutoff_does_not_depend_on_where_the_pages_break() {
        let ids = ["$a", "$b", "$c", "$d", "$e", "$f"];
        let (hs, _dir, daemon) = daemon_with_history("safehoused-replay-pages", &ids).await;
        for page_size in [1, 2, 3, 6] {
            hs.log.lock().unwrap().history_page_size = Some(page_size);
            for set in 0..1 << ids.len() {
                let pending: Vec<_> = (0..ids.len())
                    .filter(|i| set >> i & 1 == 1)
                    .map(|i| ids[i])
                    .collect();
                let kept: Vec<_> = ids
                    .into_iter()
                    .take_while(|id| !pending.contains(id))
                    .collect();
                assert_eq!(
                    daemon.replayed(THREAD_REPLAY_MAX_EVENTS, &pending).await,
                    kept,
                    "pending {pending:?}, {page_size} to a page"
                );
            }
        }
        drop(daemon);
    }

    #[tokio::test]
    async fn cold_start_replay_broadcasts_an_edit_of_a_reply_without_a_delivery_record() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-catch-up-test");
        hs.post(handoff("$root", "reviewer_agent", "review the draft"));
        for i in 0..8 {
            hs.post(human(&format!("$chat{i}"), None, "ordinary chat"));
        }
        hs.post(human("$early", Some("$root"), "first draft"));
        hs.post(human("$later", Some("$root"), "@writer_agent take over"));

        // The root is before the initial sync timeline. The reply and the
        // later handoff are in that timeline, which is replayed without mail.
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        let registry = &daemon.contexts.registry;
        {
            let threads = registry.threads.lock().await;
            assert_eq!(threads.target_for_thread("$root"), Some("writer_agent"));
            assert!(threads.recipient_of(ROOM, "$early").is_none());
        }
        assert!(daemon.check("reviewer_agent").await.is_empty());
        assert!(daemon.check("writer_agent").await.is_empty());
        let edit = json!({
            "type": "m.room.message", "event_id": "$edit", "sender": HUMAN,
            "origin_server_ts": 5,
            "content": test_support::element_edit("$early", "revised draft"),
        });
        hs.post(edit.clone());
        daemon.sync_until_caught_up(&hs).await;
        for persona in personas() {
            assert_eq!(
                daemon.check(&persona).await,
                [mail("$edit", "*", "revised draft")]
            );
        }
        let rows = rpc::read_messages(ROOM, vec![edit], BOT, &daemon.contexts.registry)
            .await
            .unwrap();
        assert_eq!(rows[0]["envelope"]["to"], "*");
        assert_eq!(rows[0]["replaces"], "$early");
        drop(daemon);
    }

    #[tokio::test]
    async fn cold_sync_recovers_a_retained_mailbox_recipient_for_edits() {
        check_cold_sync_recovers_a_recipient(false, 0).await;
    }

    #[tokio::test]
    async fn cold_sync_recovers_a_recipient_for_an_undecryptable_edit_target() {
        check_cold_sync_recovers_a_recipient(true, 0).await;
    }

    #[tokio::test]
    async fn startup_history_recovers_a_recipient_for_an_undecryptable_edit_target() {
        check_cold_sync_recovers_a_recipient(true, 10).await;
    }

    async fn check_cold_sync_recovers_a_recipient(encrypted: bool, newer_events: usize) {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-catch-up-test");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(human("$original", None, "@writer_agent check the draft"));
        hs.post(human(
            "$handoff",
            Some("$original"),
            "@reviewer_agent follow up",
        ));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("writer_agent").await,
            [mail("$original", "writer_agent", "check the draft")]
        );
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [mail("$handoff", "reviewer_agent", "follow up")]
        );
        drop(daemon);

        if encrypted {
            // The new device no longer has a key for the original event.
            let mut log = hs.log.lock().unwrap();
            let Item::Event(original) = &mut log.items[0] else {
                panic!("expected the original message");
            };
            assert_eq!(original["event_id"], "$original");
            original["type"] = json!("m.room.encrypted");
            original["content"] = json!({
                "algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "AwgAEhAAAAAAAAAAAA",
                "session_id": "unknown-session", "sender_key": "unknown-key",
                "device_id": "HUMANDEVICE",
            });
        }
        // If the original precedes the initial sync page, /messages must
        // recover its recipient instead.
        for i in 0..newer_events {
            hs.post(human(&format!("$chat{i}"), None, "ordinary chat"));
        }

        // Keep the mailbox, including its cursors, but start a new SDK store.
        // All pre-start messages are observed as history.
        std::fs::rename(dir.join("store"), dir.join("previous-store")).unwrap();
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        let recorded = daemon
            .contexts
            .registry
            .mailbox
            .thread_targets(ROOM, vec!["$original"])
            .await
            .unwrap();
        assert_eq!(recorded["$original"].persona, "writer_agent");
        assert_eq!(recorded["$original"].addressed_root, None);
        let edit = json!({
            "type": "m.room.message", "event_id": "$edit", "sender": HUMAN,
            "origin_server_ts": 5,
            "content": test_support::element_edit("$original", "check the final draft"),
        });
        hs.post(edit.clone());
        daemon.sync_until_caught_up(&hs).await;

        let registry = &daemon.contexts.registry;
        let received = registry
            .mailbox
            .check("writer_agent", true, None)
            .await
            .unwrap();
        let [entry] = received.entries.as_slice() else {
            panic!("expected one correction, got {:?}", received.entries);
        };
        assert_eq!(entry.event_id, "$edit");
        assert_eq!(entry.envelope.to, "writer_agent");
        assert_eq!(entry.envelope.body, "check the final draft");
        assert_eq!(
            entry.matrix.as_ref().and_then(|m| m.replaces.as_deref()),
            Some("$original")
        );
        assert!(daemon.check("reviewer_agent").await.is_empty());
        let rows = rpc::read_messages(ROOM, vec![edit], BOT, registry)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["envelope"], json!(entry.envelope));
        assert_eq!(rows[0]["replaces"], "$original");
        drop(daemon);
    }

    #[tokio::test]
    async fn edits_after_restart_use_the_original_delivery_or_broadcast_when_it_is_gone() {
        check_edits_after_redacted_handoff(false).await;
    }

    #[tokio::test]
    async fn edits_after_restart_with_a_redacted_encrypted_handoff() {
        check_edits_after_redacted_handoff(true).await;
    }

    async fn check_edits_after_redacted_handoff(encrypted: bool) {
        let hs = Homeserver::start().await;
        hs.log.lock().unwrap().encrypted_redactions = encrypted;
        let dir = Scratch::new("safehoused-catch-up-test");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(human("$root", None, "@reviewer_agent review the draft"));
        hs.post(human("$handoff", Some("$root"), "@writer_agent your turn"));
        hs.post(human("$early", Some("$root"), "first draft"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("writer_agent").await,
            [
                mail("$handoff", "writer_agent", "your turn"),
                mail("$early", "writer_agent", "first draft"),
            ]
        );

        // This delivery garbage-collects the writer's consumed handoff and
        // early reply. The later handoff displaces the original's thread target.
        hs.post(human("$original", Some("$root"), "use the 2024 figures"));
        hs.post(human(
            "$later",
            Some("$root"),
            "@reviewer_agent back to you",
        ));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [
                mail("$root", "reviewer_agent", "review the draft"),
                mail("$later", "reviewer_agent", "back to you"),
            ]
        );
        assert_eq!(
            daemon.check("writer_agent").await,
            [mail("$original", "writer_agent", "use the 2024 figures")]
        );
        drop(daemon);

        // The original is intact, but history no longer says why it went to the writer.
        hs.post(json!({
            "type": "m.room.redaction", "event_id": "$redaction", "sender": HUMAN,
            "origin_server_ts": 4, "redacts": "$handoff", "content": {"redacts": "$handoff"},
        }));
        let edit = json!({
            "type": "m.room.message", "event_id": "$edit", "sender": HUMAN,
            "origin_server_ts": 5,
            "content": test_support::element_edit("$original", "use the 2025 figures"),
        });
        hs.post(edit.clone());
        let early_edit = json!({
            "type": "m.room.message", "event_id": "$edit-early", "sender": HUMAN,
            "origin_server_ts": 6,
            "content": test_support::element_edit("$early", "final draft"),
        });
        hs.post(early_edit.clone());

        let mut daemon = Daemon::start(&hs, dir.path()).await;
        daemon.sync_until_caught_up(&hs).await;
        let reviewer = daemon
            .contexts
            .registry
            .mailbox
            .check("reviewer_agent", true, None)
            .await
            .unwrap();
        assert_eq!(reviewer.entries.len(), 2);
        assert_eq!(reviewer.entries[0].event_id, "$redaction");
        let writer = daemon
            .contexts
            .registry
            .mailbox
            .check("writer_agent", true, None)
            .await
            .unwrap();
        assert_eq!(writer.entries.len(), 3);
        assert_eq!(writer.entries[0].event_id, "$redaction");
        for (entry, event, recipient, body, original) in [
            (
                &writer.entries[1],
                &edit,
                "writer_agent",
                "use the 2025 figures",
                "$original",
            ),
            (
                &writer.entries[2],
                &early_edit,
                "*",
                "final draft",
                "$early",
            ),
            (
                &reviewer.entries[1],
                &early_edit,
                "*",
                "final draft",
                "$early",
            ),
        ] {
            assert_eq!(entry.event_id, event["event_id"].as_str().unwrap());
            assert_eq!(entry.envelope.to, recipient);
            assert_eq!(entry.envelope.body, body);
            assert_eq!(
                entry.matrix.as_ref().and_then(|m| m.replaces.as_deref()),
                Some(original)
            );

            let rows =
                rpc::read_messages(ROOM, vec![event.clone()], BOT, &daemon.contexts.registry)
                    .await
                    .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["event_id"], entry.event_id);
            assert_eq!(rows[0]["envelope"], json!(entry.envelope));
            assert_eq!(rows[0]["replaces"], original);
        }
        drop(daemon);
    }

    #[tokio::test]
    async fn edits_after_restart_preserve_a_broadcast_when_a_persona_is_added() {
        check_broadcast_edit_after_adding_a_persona(false).await;
    }

    #[tokio::test]
    async fn edits_after_restart_broadcast_when_the_original_delivery_was_collected() {
        check_broadcast_edit_after_adding_a_persona(true).await;
    }

    async fn check_broadcast_edit_after_adding_a_persona(collect_original: bool) {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-catch-up-test");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        let body = "@editor_agent look at the list";
        hs.post(human("$original", None, body));
        daemon.sync_until_caught_up(&hs).await;
        for persona in personas() {
            assert_eq!(daemon.check(&persona).await, [mail("$original", "*", body)]);
        }
        if collect_original {
            hs.post(human("$collect", None, "another note"));
            daemon.sync_until_caught_up(&hs).await;
            for persona in personas() {
                assert_eq!(
                    daemon.check(&persona).await,
                    [mail("$collect", "*", "another note")]
                );
            }
        }
        let recorded = daemon
            .contexts
            .registry
            .mailbox
            .thread_targets(ROOM, vec!["$original"])
            .await
            .unwrap();
        assert_eq!(
            recorded
                .get("$original")
                .map(|entry| entry.persona.as_str()),
            (!collect_original).then_some("*")
        );
        drop(daemon);

        let mut configured = personas();
        configured.push("editor_agent".to_owned());
        let mut daemon =
            Daemon::start_with(&hs, dir.path(), configured.clone(), None, None, None).await;
        let edit = json!({
            "type": "m.room.message", "event_id": "$edit", "sender": HUMAN,
            "origin_server_ts": 5,
            "content": test_support::element_edit("$original", "use the revised list"),
        });
        hs.post(edit.clone());
        daemon.sync_until_caught_up(&hs).await;
        let rows = rpc::read_messages(ROOM, vec![edit], BOT, &daemon.contexts.registry)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["event_id"], "$edit");
        assert_eq!(rows[0]["envelope"]["to"], "*");
        assert_eq!(rows[0]["replaces"], "$original");
        for persona in configured {
            let mail = daemon
                .contexts
                .registry
                .mailbox
                .check(&persona, true, None)
                .await
                .unwrap();
            let [entry] = mail.entries.as_slice() else {
                panic!(
                    "expected one correction for {persona}, got {:?}",
                    mail.entries
                );
            };
            assert_eq!(entry.event_id, "$edit");
            assert_eq!(entry.envelope.body, "use the revised list");
            assert_eq!(json!(entry.envelope), rows[0]["envelope"]);
            assert_eq!(
                entry.matrix.as_ref().and_then(|m| m.replaces.as_deref()),
                Some("$original")
            );
        }
        assert_eq!(
            daemon
                .contexts
                .registry
                .threads
                .lock()
                .await
                .target_for_thread("$original"),
            Some("editor_agent")
        );
        drop(daemon);
    }

    #[tokio::test]
    async fn an_edit_after_unreadable_startup_history_preserves_the_broadcast() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-catch-up-test");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(handoff("$root", "writer_agent", "start the draft"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("writer_agent").await,
            [mail("$root", "writer_agent", "start the draft")]
        );
        drop(daemon);

        hs.log.lock().unwrap().fail_history = true;
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(human("$original", Some("$root"), "use 2024"));
        daemon.sync_until_caught_up(&hs).await;
        for persona in personas() {
            assert_eq!(
                daemon.check(&persona).await,
                [mail("$original", "*", "use 2024")]
            );
        }
        // A new broadcast collects both consumed rows for the original.
        hs.post(human("$collect", None, "another note"));
        daemon.sync_until_caught_up(&hs).await;
        for persona in personas() {
            assert_eq!(
                daemon.check(&persona).await,
                [mail("$collect", "*", "another note")]
            );
        }
        let saved = daemon
            .contexts
            .registry
            .mailbox
            .thread_targets(ROOM, vec!["$root", "$original"])
            .await
            .unwrap();
        assert_eq!(saved["$root"].persona, "writer_agent");
        assert!(!saved.contains_key("$original"));
        drop(daemon);

        hs.log.lock().unwrap().fail_history = false;
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        let mut edit = human("$edit", None, "use 2025");
        edit["content"] = test_support::element_edit("$original", "use 2025");
        hs.post(edit.clone());
        daemon.sync_until_caught_up(&hs).await;

        let registry = &daemon.contexts.registry;
        let rows = rpc::read_messages(ROOM, vec![edit], BOT, registry)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["event_id"], "$edit");
        assert_eq!(rows[0]["replaces"], "$original");
        assert_eq!(rows[0]["envelope"]["to"], "*");
        assert_eq!(rows[0]["envelope"]["body"], "use 2025");
        for persona in personas() {
            let mail = registry.mailbox.check(&persona, true, None).await.unwrap();
            let [entry] = mail.entries.as_slice() else {
                panic!(
                    "expected one correction for {persona}, got {:?}",
                    mail.entries
                );
            };
            assert_eq!(entry.event_id, "$edit");
            assert_eq!(json!(entry.envelope), rows[0]["envelope"]);
            assert_eq!(
                entry.matrix.as_ref().and_then(|m| m.replaces.as_deref()),
                Some("$original")
            );
        }
        drop(daemon);
    }

    #[tokio::test]
    async fn edits_after_two_restarts_use_the_delivery_of_each_original() {
        check_edits_after_two_restarts(human("$root", None, "@writer_agent start the draft")).await;
    }

    #[tokio::test]
    async fn a_saved_broadcast_can_interrupt_a_carried_thread_address_between_restarts() {
        check_edits_after_two_restarts(handoff("$root", "writer_agent", "start the draft")).await;
    }

    async fn check_edits_after_two_restarts(root: Value) {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-catch-up-test");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(root);
        hs.post(human("$handoff", Some("$root"), "@editor_agent take over"));
        hs.post(human("$before", Some("$root"), "first draft"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("writer_agent").await,
            [
                mail("$root", "writer_agent", "start the draft"),
                mail("$handoff", "*", "@editor_agent take over"),
                mail("$before", "writer_agent", "first draft"),
            ]
        );
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [mail("$handoff", "*", "@editor_agent take over")]
        );
        drop(daemon);

        // Replaying the same handoff now directs ordinary replies to the editor.
        let mut configured = personas();
        configured.push("editor_agent".to_owned());
        let mut daemon =
            Daemon::start_with(&hs, dir.path(), configured.clone(), None, None, None).await;
        for (id, body) in [("$original", "use 2024"), ("$retained", "first appendix")] {
            hs.post(human(id, Some("$root"), body));
            daemon.sync_until_caught_up(&hs).await;
            assert_eq!(
                daemon.check("editor_agent").await,
                [mail(id, "editor_agent", body)]
            );
            assert!(daemon.check("writer_agent").await.is_empty());
            assert!(daemon.check("reviewer_agent").await.is_empty());
        }
        // The second reply collected the first and displaced its thread-target row.
        let saved = daemon
            .contexts
            .registry
            .mailbox
            .thread_targets(ROOM, vec!["$handoff", "$before", "$original", "$retained"])
            .await
            .unwrap();
        assert_eq!(saved["$handoff"].persona, "*");
        assert_eq!(saved["$before"].persona, "writer_agent");
        assert!(!saved.contains_key("$original"));
        assert_eq!(saved["$retained"].persona, "editor_agent");
        drop(daemon);

        let mut daemon =
            Daemon::start_with(&hs, dir.path(), configured.clone(), None, None, None).await;
        for (id, original, body, to) in [
            ("$edit", "$original", "use 2025", "*"),
            (
                "$edit-retained",
                "$retained",
                "second appendix",
                "editor_agent",
            ),
        ] {
            let mut edit = human(id, None, body);
            edit["content"] = test_support::element_edit(original, body);
            hs.post(edit.clone());
            daemon.sync_until_caught_up(&hs).await;

            let registry = &daemon.contexts.registry;
            let rows = rpc::read_messages(ROOM, vec![edit], BOT, registry)
                .await
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["event_id"], id);
            assert_eq!(rows[0]["replaces"], original);
            assert_eq!(rows[0]["envelope"]["to"], to);
            assert_eq!(rows[0]["envelope"]["body"], body);
            for persona in &configured {
                let mail = registry.mailbox.check(persona, true, None).await.unwrap();
                if to == "*" || to == persona {
                    let [entry] = mail.entries.as_slice() else {
                        panic!(
                            "expected one correction for {persona}, got {:?}",
                            mail.entries
                        );
                    };
                    assert_eq!(entry.event_id, id);
                    assert_eq!(json!(entry.envelope), rows[0]["envelope"]);
                    assert_eq!(
                        entry.matrix.as_ref().and_then(|m| m.replaces.as_deref()),
                        Some(original)
                    );
                } else {
                    assert!(mail.entries.is_empty());
                }
            }
        }
        drop(daemon);
    }

    #[tokio::test]
    async fn a_saved_reply_recipient_does_not_override_the_replayed_thread_handoff() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-catch-up-test");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(human("$root", None, "@writer_agent start the draft"));
        hs.post(human("$handoff", Some("$root"), "@editor_agent take over"));
        hs.post(human("$first", Some("$root"), "first reply"));
        hs.post(human("$previous", Some("$root"), "previous reply"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("writer_agent").await,
            [
                mail("$root", "writer_agent", "start the draft"),
                mail("$handoff", "*", "@editor_agent take over"),
                mail("$first", "writer_agent", "first reply"),
                mail("$previous", "writer_agent", "previous reply"),
            ]
        );
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [mail("$handoff", "*", "@editor_agent take over")]
        );
        drop(daemon);

        // Only the second reply is the saved thread target. The retained
        // mailbox row for the redacted first reply still names its recipient.
        hs.post(json!({
            "type": "m.room.redaction", "event_id": "$redaction", "sender": HUMAN,
            "origin_server_ts": 4, "redacts": "$first", "content": {"redacts": "$first"},
        }));
        let mut configured = personas();
        configured.push("editor_agent".to_owned());
        let mut daemon =
            Daemon::start_with(&hs, dir.path(), configured.clone(), None, None, None).await;
        for persona in &configured {
            let notifications = daemon.check(persona).await;
            assert_eq!(notifications.len(), 1);
            assert_eq!(notifications[0].3.as_deref(), Some("$first"));
        }
        assert_eq!(
            daemon
                .contexts
                .registry
                .threads
                .lock()
                .await
                .recipient_of(ROOM, "$first"),
            Some("writer_agent")
        );
        hs.post(human("$reply", Some("$root"), "next reply"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("editor_agent").await,
            [mail("$reply", "editor_agent", "next reply")]
        );
        assert!(daemon.check("writer_agent").await.is_empty());
        assert!(daemon.check("reviewer_agent").await.is_empty());
        drop(daemon);
    }

    /// The single `read` row for `event`, as the `read` op builds it.
    async fn read_one(daemon: &Daemon, event: &Value) -> Value {
        let rows = rpc::read_messages(ROOM, vec![event.clone()], BOT, &daemon.contexts.registry)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        rows[0].clone()
    }

    /// #322: room history and the mailbox name the same recipient for a
    /// thread reply. The thread's agent routes the *next* reply; where an
    /// earlier one went is on record per event, and survives a restart for
    /// as long as the delivery that established it is retained. Beyond
    /// that, `read` says it cannot place the reply rather than re-address
    /// it to whoever holds the thread now.
    #[tokio::test]
    async fn a_thread_reply_keeps_its_recipient_when_read_after_a_handoff() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-catch-up-test");
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        hs.post(human("$root", None, "@writer_agent check the sources"));
        hs.post(human("$early", Some("$root"), "please check the figures"));
        daemon.sync_until_caught_up(&hs).await;
        // Captured from the writer's mailbox.
        assert_eq!(
            daemon.check("writer_agent").await,
            [
                mail("$root", "writer_agent", "check the sources"),
                mail("$early", "writer_agent", "please check the figures"),
            ]
        );
        // The thread is handed to the reviewer.
        hs.post(human(
            "$later",
            Some("$root"),
            "@reviewer_agent start the draft",
        ));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [mail("$later", "reviewer_agent", "start the draft")]
        );
        // A new unaddressed reply after the handoff still goes to the
        // reviewer, live and in history.
        hs.post(human("$after", Some("$root"), "and the figures too"));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            daemon.check("reviewer_agent").await,
            [mail("$after", "reviewer_agent", "and the figures too")]
        );
        assert!(daemon.check("writer_agent").await.is_empty());

        // A page holding only the middle reply: neither the root that
        // addressed the thread nor the handoff that followed it.
        let early = human("$early", Some("$root"), "please check the figures");
        let row = read_one(&daemon, &early).await;
        assert_eq!(row["event_id"], "$early");
        assert_eq!(row["thread_root"], "$root");
        assert_eq!(row["envelope"]["to"], "writer_agent");
        assert_eq!(row["envelope"]["body"], "please check the figures");
        assert!(row.get("routing").is_none(), "{row}");
        let after = human("$after", Some("$root"), "and the figures too");
        let row = read_one(&daemon, &after).await;
        assert_eq!(row["envelope"]["to"], "reviewer_agent");
        assert!(row.get("routing").is_none(), "{row}");

        // After a restart, with the reply's delivery still retained, the
        // same page still names the writer.
        drop(daemon);
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        let row = read_one(&daemon, &early).await;
        assert_eq!(row["event_id"], "$early");
        assert_eq!(row["envelope"]["to"], "writer_agent");
        assert!(row.get("routing").is_none(), "{row}");

        // A broadcast delivers to every persona, which collects their
        // consumed rows — the reply's delivery among them. After the next
        // restart nothing says where the reply went, and history alone is
        // no proof: the row is marked unresolved rather than addressed to
        // the thread's current holder.
        hs.post(human("$chat", None, "ordinary chat"));
        daemon.sync_until_caught_up(&hs).await;
        for persona in personas() {
            assert_eq!(
                daemon.check(&persona).await,
                [mail("$chat", "*", "ordinary chat")]
            );
        }
        drop(daemon);
        let daemon = Daemon::start(&hs, dir.path()).await;
        assert_eq!(
            daemon
                .contexts
                .registry
                .threads
                .lock()
                .await
                .target_for_thread("$root"),
            Some("reviewer_agent")
        );
        let row = read_one(&daemon, &early).await;
        assert_eq!(row["event_id"], "$early");
        assert_eq!(row["envelope"]["to"], "*");
        assert_eq!(row["envelope"]["body"], "please check the figures");
        assert_eq!(row["routing"], "unresolved");
        // The thread's own handoff is still placed, by the event itself.
        let later = human("$later", Some("$root"), "@reviewer_agent start the draft");
        let row = read_one(&daemon, &later).await;
        assert_eq!(row["envelope"]["to"], "reviewer_agent");
        assert!(row.get("routing").is_none(), "{row}");
        drop(daemon);
    }

    /// The egress publisher starts only once the batch has been routed. A
    /// completion whose publish delay ran out during the downtime is due the
    /// moment the publisher runs — and if its author took it back during
    /// that same downtime, the redaction that retracts it is in the batch.
    #[tokio::test]
    async fn a_completion_retracted_during_the_downtime_is_never_published() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-catch-up-test");
        let sink = dir.join("sink.jsonl");
        let open_egress = || {
            let config = EgressConfig {
                rooms: vec![ROOM.to_owned()],
                deny_patterns: vec!["secret".to_owned()],
                delay_seconds: 0,
                sink_path: Some(sink.clone()),
                sink_url: None,
                sink_url_file: None,
            };
            Egress::open(config, &dir.join("egress.sqlite3")).expect("egress")
        };
        let published = || -> Vec<String> {
            std::fs::read_to_string(&sink)
                .unwrap_or_default()
                .lines()
                .map(|line| {
                    let line: Value = serde_json::from_str(line).expect("sink line");
                    line["event_id"].as_str().expect("event_id").to_owned()
                })
                .collect()
        };

        // A first run, so the restart below resumes from a saved position.
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        daemon.sync_until_caught_up(&hs).await;
        drop(daemon);

        // Two public completions the earlier run left in the delay buffer
        // (queued the way its `on_message` does), both overdue by now ...
        {
            let mut meta = test_support::completion_meta();
            meta["visibility"] = json!("public");
            let completion = envelope::Envelope {
                meta: Some(meta),
                ..test_support::envelope("writer_agent", "*", "completion", "done")
            };
            let egress = open_egress();
            for event_id in ["$retracted", "$kept"] {
                let queued = egress.consider(ROOM, event_id, &completion).await;
                assert!(queued.expect("consider"), "{event_id} must be queued");
            }
        }
        // ... and one of them redacted while the daemon was down.
        hs.post(json!({
            "type": "m.room.redaction", "event_id": "$redaction", "sender": HUMAN,
            "origin_server_ts": 4, "redacts": "$retracted", "content": {"redacts": "$retracted"},
        }));
        // Room history slower than the publisher's poll: a publisher already
        // running during the thread replay would publish both rows before
        // the batch — and the retraction in it — is routed.
        hs.delay_history(Duration::from_millis(1500));

        let daemon = Daemon::start_with_egress(&hs, dir.path(), Some(open_egress())).await;
        assert_eq!(
            published(),
            [] as [&str; 0],
            "nothing is published before the batch has been routed"
        );
        tokio::time::timeout(Duration::from_secs(30), async {
            while published().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the publisher never ran");
        assert_eq!(
            published(),
            ["$kept"],
            "the publisher ran, and only the completion nobody took back went out"
        );
        assert_eq!(
            daemon.check("writer_agent").await,
            [(
                "$redaction".to_owned(),
                "*".to_owned(),
                format!("redaction: {HUMAN} redacted $retracted in {ROOM}"),
                Some("$retracted".to_owned()),
            )]
        );
        drop(daemon);
    }

    /// #438: with the default empty `personas` allowlist no event has a
    /// mailbox to go to, and nothing else it sets off waits on one. A public
    /// completion is still published to the feed, and a human who addresses
    /// a persona still gets the unknown-persona ack.
    #[tokio::test]
    async fn an_empty_allowlist_still_feeds_and_acknowledges() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-empty-allowlist");
        let sink = dir.join("sink.jsonl");
        let config = EgressConfig {
            rooms: vec![ROOM.to_owned()],
            deny_patterns: vec!["secret".to_owned()],
            delay_seconds: 0,
            sink_path: Some(sink.clone()),
            sink_url: None,
            sink_url_file: None,
        };
        let egress = Egress::open(config, &dir.join("egress.sqlite3")).expect("egress");
        let mut daemon =
            Daemon::start_with(&hs, dir.path(), Vec::new(), Some(egress), None, None).await;

        let mut completion = handoff("$done", "*", "done");
        let mut meta = test_support::completion_meta();
        meta["visibility"] = json!("public");
        let env = &mut completion["content"][envelope::ENVELOPE_KEY];
        env["type"] = json!("completion");
        env["meta"] = meta;
        hs.post(completion);
        hs.post(human("$who", None, "@nobody are you there"));
        daemon.sync_until_caught_up(&hs).await;

        assert_eq!(hs.log.lock().unwrap().sends, 1, "the unknown-persona ack");
        let published = || std::fs::read_to_string(&sink).unwrap_or_default();
        tokio::time::timeout(Duration::from_secs(30), async {
            while !published().ends_with('\n') {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the completion never reached the feed");
        let fed: Vec<Value> = published()
            .lines()
            .map(|line| serde_json::from_str(line).expect("sink line"))
            .collect();
        assert_eq!(fed.len(), 1, "{fed:?}");
        assert_eq!(fed[0]["event_id"], "$done");
        let filed: i64 = rusqlite::Connection::open(dir.join("mailbox.sqlite3"))
            .unwrap()
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .unwrap();
        assert_eq!(filed, 0, "there is no persona to file for");
        drop(daemon);
    }

    /// #479: the decoder reads the event it is handed rather than a clone of
    /// it, and so does `completion-v1` validation; what they produce is
    /// unchanged. A public completion whose `meta` nests fields the
    /// validator does not read is filed whole — live, read back from room
    /// history, and after a restart — while the feed gets its own redacted
    /// copy. Of the three sent with it, none is fed: one with invalid `meta`
    /// is filed as `chat`, a private one is filed as it is, and so is a
    /// public one in a room that has not opted in.
    #[tokio::test]
    async fn a_completion_is_filed_whole_and_fed_redacted() {
        use std::collections::BTreeMap;

        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-completion-feed");
        let sink = dir.join("sink.jsonl");
        let open_egress = || {
            let config = EgressConfig {
                rooms: vec![ROOM.to_owned()],
                deny_patterns: vec!["secret".to_owned()],
                delay_seconds: 0,
                sink_path: Some(sink.clone()),
                sink_url: None,
                sink_url_file: None,
            };
            Egress::open(config, &dir.join("egress.sqlite3")).expect("egress")
        };
        // A peer's public completion. Its `meta` nests a field the validator
        // does not read, and the envelope has an extension of its own (§9).
        let completion = |event_id: &str| {
            let mut event = handoff(event_id, "*", "Merged the secret plan.");
            let mut meta = test_support::completion_meta();
            meta["visibility"] = json!("public");
            meta["x_trace"] = json!({
                "note": "the secret plan",
                "parent": {"id": 7, "tags": ["secret", "b"]},
                "ok": true,
                "none": null,
                "ratio": 1.5,
                "big": u64::MAX,
            });
            let env = &mut event["content"][envelope::ENVELOPE_KEY];
            env["type"] = json!("completion");
            env["meta"] = meta;
            env["x_ext"] = json!({"deep": [1, {"k": "secret"}]});
            event
        };
        let sent = |event: &Value| event["content"][envelope::ENVELOPE_KEY].clone();
        let done = completion("$done");
        let mut invalid = completion("$invalid");
        invalid["content"][envelope::ENVELOPE_KEY]["meta"]["result"] = json!("maybe");
        let mut private = completion("$private");
        private["content"][envelope::ENVELOPE_KEY]["meta"]["visibility"] = json!("private");
        let elsewhere = completion("$elsewhere");

        // What the mailbox owes each persona: every envelope as it was sent,
        // except that the invalid completion is a `chat` without `meta` (§4a).
        let mut degraded = sent(&invalid);
        degraded["type"] = json!("chat");
        degraded.as_object_mut().unwrap().remove("meta");
        let filed = BTreeMap::from([
            ("$done".to_owned(), (ROOM.to_owned(), sent(&done))),
            ("$invalid".to_owned(), (ROOM.to_owned(), degraded.clone())),
            ("$private".to_owned(), (ROOM.to_owned(), sent(&private))),
            (
                "$elsewhere".to_owned(),
                (OTHER_ROOM.to_owned(), sent(&elsewhere)),
            ),
        ]);
        // A peek: what `check` would hand `persona`, left unread.
        let mailbox = |daemon: &Daemon, persona: &'static str| {
            let registry = daemon.contexts.registry.clone();
            async move {
                registry
                    .mailbox
                    .check(persona, false, None)
                    .await
                    .expect("check")
                    .entries
                    .into_iter()
                    .map(|entry| {
                        let envelope = serde_json::to_value(&entry.envelope).expect("envelope");
                        (entry.event_id, (entry.room_id, envelope))
                    })
                    .collect::<BTreeMap<_, _>>()
            }
        };
        // The delay buffer: `(event_id, published)` of every row, any state.
        let queued = || -> Vec<(String, bool)> {
            let db = rusqlite::Connection::open(dir.join("egress.sqlite3")).expect("egress db");
            let mut rows = db
                .prepare("SELECT event_id, published FROM pending_publish ORDER BY id")
                .expect("pending_publish");
            let rows = rows
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .expect("rows");
            rows.map(|row| row.expect("row")).collect()
        };
        let fed = || -> Vec<Value> {
            std::fs::read_to_string(&sink)
                .unwrap_or_default()
                .lines()
                .map(|line| serde_json::from_str(line).expect("sink line"))
                .collect()
        };

        let mut daemon = Daemon::start_with_egress(&hs, dir.path(), Some(open_egress())).await;
        hs.log.lock().unwrap().beside = Some(elsewhere.clone());
        for event in [&done, &invalid, &private] {
            hs.post(event.clone());
        }
        daemon.sync_until_caught_up(&hs).await;

        for persona in ["writer_agent", "reviewer_agent"] {
            assert_eq!(mailbox(&daemon, persona).await, filed, "{persona}");
        }
        // Room history decodes to the same envelopes.
        assert_eq!(read_one(&daemon, &done).await["envelope"], sent(&done));
        assert_eq!(read_one(&daemon, &invalid).await["envelope"], degraded);

        // Only `$done` was ever queued for the feed, and it goes out once,
        // with every match of the deny pattern gone from the feed's copy.
        tokio::time::timeout(Duration::from_secs(30), async {
            while queued() != [("$done".to_owned(), true)] {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the feed queue never settled: {:?}", queued()));
        let mut redacted = sent(&done)["meta"].clone();
        redacted["x_trace"]["note"] = json!("the [REDACTED] plan");
        redacted["x_trace"]["parent"]["tags"][0] = json!("[REDACTED]");
        let lines = [json!({"room_id": ROOM, "event_id": "$done", "payload": redacted})];
        assert_eq!(fed(), lines);
        // ... which left the copy in the mailbox as it was.
        assert_eq!(mailbox(&daemon, "writer_agent").await, filed);
        drop(daemon);

        // A restart replays the room's threads through the same decoder. The
        // mail is still whole and unread, and nothing is fed a second time.
        let daemon = Daemon::start_with_egress(&hs, dir.path(), Some(open_egress())).await;
        for persona in ["writer_agent", "reviewer_agent"] {
            assert_eq!(mailbox(&daemon, persona).await, filed, "{persona}");
        }
        assert_eq!(read_one(&daemon, &done).await["envelope"], sent(&done));
        assert_eq!(queued(), [("$done".to_owned(), true)]);
        assert_eq!(fed(), lines);
        drop(daemon);
    }

    /// #326, cold start. `scripts/provision-host.sh` sends the fleet-room
    /// invite before the daemon's first boot, so it is in the first sync's
    /// response — which `boot` runs before `on_invite` exists — and in no
    /// later one.
    #[tokio::test]
    async fn an_invite_in_the_first_sync_of_a_cold_start_is_joined_before_the_sync_loop() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-pending-invite-test");

        hs.invite(INVITED_ROOM, INVITER);
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        assert_eq!(
            hs.joins(),
            [INVITED_ROOM],
            "joined before the live loop, which never sees the invite"
        );
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(hs.joins(), [INVITED_ROOM], "joined once");
        drop(daemon);

        // The next boot finds the room joined in the store, not invited.
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            hs.joins(),
            [INVITED_ROOM],
            "not joined again at the next boot"
        );
        drop(daemon);
    }

    /// #326, warm start: the invite is in the first response after the
    /// restart, and in no later one.
    #[tokio::test]
    async fn an_invite_sent_while_the_daemon_was_stopped_is_joined_before_the_sync_loop() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-pending-invite-test");

        let mut daemon = Daemon::start(&hs, dir.path()).await;
        daemon.sync_until_caught_up(&hs).await;
        drop(daemon);

        // The daemon is down when the invite is sent.
        hs.invite(INVITED_ROOM, INVITER);
        let synced_before_restart = hs.syncs().len();

        let mut daemon = Daemon::start(&hs, dir.path()).await;
        assert_eq!(
            hs.joins(),
            [INVITED_ROOM],
            "joined before the live sync loop"
        );
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            hs.syncs()[synced_before_restart..],
            [
                // The restart's first sync resumes from the saved position
                // and is the only response that ever carries the invite ...
                Some("s0".to_owned()),
                // ... the live loop long-polls from there.
                Some("s1".to_owned()),
            ],
            "{:?}",
            hs.syncs()
        );
        assert_eq!(hs.joins(), [INVITED_ROOM], "joined once");
        drop(daemon);
    }

    /// #326: `invite_allowlist` is enforced for a stored invite exactly as
    /// `on_invite` enforces it for a live one. A declined invite stays
    /// pending: once its sender is allowlisted, the next start joins it.
    #[tokio::test]
    async fn an_invite_from_outside_the_allowlist_is_declined_at_boot_and_live() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-pending-invite-test");

        hs.invite(INVITED_ROOM, STRANGER);
        let mut daemon = Daemon::start_with_invite_allowlist(&hs, dir.path(), vec![INVITER]).await;
        assert_eq!(
            hs.joins(),
            [] as [String; 0],
            "declined at boot: no join is sent"
        );
        // The same sender, live: the handler declines too.
        hs.invite(OTHER_ROOM, STRANGER);
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            hs.joins(),
            [] as [String; 0],
            "declined live: no join is sent"
        );
        drop(daemon);

        let daemon =
            Daemon::start_with_invite_allowlist(&hs, dir.path(), vec![INVITER, STRANGER]).await;
        let mut joins = hs.joins();
        joins.sort();
        assert_eq!(
            joins,
            [INVITED_ROOM, OTHER_ROOM],
            "both invites were still pending, and the next start joins them"
        );
        drop(daemon);
    }

    /// #326: an invite that arrives in a later response is still joined by
    /// `on_invite` — once.
    #[tokio::test]
    async fn an_invite_that_arrives_in_a_later_response_is_joined_once() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-pending-invite-test");

        let mut daemon = Daemon::start(&hs, dir.path()).await;
        daemon.sync_until_caught_up(&hs).await;

        hs.invite(INVITED_ROOM, INVITER);
        daemon.sync_until_caught_up(&hs).await;
        hs.wait_for_joins(1).await;
        assert_eq!(hs.joins(), [INVITED_ROOM], "joined by the live handler");
        drop(daemon);

        let mut daemon = Daemon::start(&hs, dir.path()).await;
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            hs.joins(),
            [INVITED_ROOM],
            "not joined again at the next boot"
        );
        drop(daemon);
    }

    /// #326: a join that failed on an earlier run is not retried while the
    /// daemon keeps running, but at the next start.
    #[tokio::test]
    async fn an_invite_whose_join_failed_is_joined_again_at_the_next_start() {
        let hs = Homeserver::start().await;
        let dir = Scratch::new("safehoused-pending-invite-test");

        hs.invite(INVITED_ROOM, INVITER);
        hs.refuse_joins(403);
        let mut daemon = Daemon::start(&hs, dir.path()).await;
        assert_eq!(hs.joins(), [INVITED_ROOM], "the first start tried");
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(
            hs.joins(),
            [INVITED_ROOM],
            "not retried while the daemon keeps running"
        );
        drop(daemon);

        hs.allow_joins();
        let daemon = Daemon::start(&hs, dir.path()).await;
        assert_eq!(
            hs.joins(),
            [INVITED_ROOM, INVITED_ROOM],
            "the next start tried again, and joined"
        );
        drop(daemon);
    }
}
