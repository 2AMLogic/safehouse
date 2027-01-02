//! provision-host — one-shot, fleet-side host onboarding via Matrix
//! admin-room automation (issue #94).
//!
//! The homeserver's registration posture is settled and out of scope here:
//! `allow_registration` stays `false` (a sealed homeserver, `docs/research/
//! 2026-07-26-homeserver.md`), and the zero-downtime way to mint a bot
//! account against a *live* server is to run `users create_user <name>
//! <password>` **as a message in the Matrix admin room** — the server
//! executes it in-process, no stop/start (see that doc's "Zero-downtime
//! alternative (admin room)"). Registration tokens and a new `safehoused
//! provision` CLI subcommand were considered and explicitly rejected (see
//! issue #94's "Revision 2026-09-14" — no new homeserver surface, no new
//! arg-parsing dependency in the daemon itself).
//!
//! This binary is the admin-room half of onboarding only: it logs in as the
//! already-provisioned `@safehouse-admin` server-admin bot (credentials read
//! from the environment at runtime, never baked in), posts the create-user
//! (or deactivate) command into the admin room, and does a best-effort wait
//! for a reply to that command before printing the path of the `0600` file
//! holding the minted credential — the value itself never reaches
//! stdout/stderr (issue #274). It does **not** invite the new bot into the
//! fleet room — that is a *different* actor (an already-onboarded host's own
//! daemon, over its unix socket, which is the identity that is actually a
//! member of the fleet room) and is the second step `scripts/
//! provision-host.sh` performs via `safehouse-mcp invite` (README "Running
//! it" > step 4, "Onboarding a new fleet host into an existing room").
//!
//! What it does hand that step is the invitee: `create` prints the new
//! account's full Matrix ID as `USER_ID=`, the bot's localpart on the server
//! name of the admin account's own ID as the login returned it (issue #510).
//! `PROVISION_HOMESERVER` is an HTTP endpoint and is never used for this — it
//! can be a delegated host, carry a port or end in a slash, and none of that
//! is the Matrix server name.
//!
//! Two modes, selected by the first CLI argument:
//!
//! - `create` (onboarding): mints `safehoused-<host>` (or an explicit
//!   `PROVISION_NEW_USERNAME` override) with a freshly generated password
//!   unless `PROVISION_NEW_PASSWORD` is set, via `users create_user`. The
//!   password is written to `PROVISION_PASSWORD_FILE` if that is set
//!   (created exclusively — an existing file is refused, never overwritten),
//!   else to a fresh 0600 file in `$TMPDIR`, and only `PASSWORD_FILE=<path>`
//!   is printed.
//! - `deactivate` (decommission, #94 acceptance criterion "teardown path"):
//!   runs `users deactivate` for the host's bot account. Tuwunel mirrors
//!   Synapse's admin-API deactivate semantics, which force the account to
//!   leave every room it was joined to as part of deactivation — so this
//!   also retires the fleet-room membership without a separate kick/leave
//!   op (verify with `!admin users list` / the room's member list if your
//!   server's behavior differs; this tool does not assume otherwise).
//!
//! Best-effort, not a hard gate: `safehoused` keeps its zero-hard-dependency
//! posture (a host that fails onboarding still runs, just without
//! coordination — loom ADR-0014), and this tool mirrors that stance for
//! itself. A missing/ambiguous ack from the admin room is reported as a
//! warning, not a failure — the command was still sent, and the operator (or
//! calling script) can verify with `!admin users list` before trusting the
//! minted credential. A *definite* rejection (a duplicate account, a
//! disallowed username, arguments the server cannot parse — any failed-command
//! reply) makes either mode exit non-zero. In create mode it also removes the
//! handoff file. Only a reply that names the event id of the command this run
//! sent is considered, and the first one decides; anything else in the admin
//! room (another run's reply, chatter, a later answer) is skipped without
//! being kept.
//!
//! Deliberately NOT a persistent session: a fresh login every run,
//! matrix-sdk's default in-memory store, nothing written to disk.
//!
//! Run via `scripts/provision-host.sh` / `scripts/deprovision-host.sh`, not
//! directly — see those scripts and the README's operator-setup section for
//! the full onboarding/decommission flow.

#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::{
    env,
    fmt::Write as _,
    fs,
    io::Write as _,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::Duration,
};

use anyhow::{Context, Result};
use matrix_sdk::{
    config::SyncSettings,
    event_handler::Ctx,
    ruma::{
        events::room::message::{OriginalSyncRoomMessageEvent, Relation},
        OwnedEventId, OwnedRoomAliasId, OwnedRoomId, ServerName, UserId,
    },
    Client, Room,
};
use serde_json::json;

fn required(var: &str) -> Result<String> {
    env::var(var).with_context(|| format!("{var} must be set"))
}

fn optional(var: &str, default: &str) -> String {
    env::var(var).unwrap_or_else(|_| default.to_owned())
}

/// Default bot username for a fleet host, absent an explicit
/// `PROVISION_NEW_USERNAME` override — matches the naming already in use on
/// the 2AM fleet (`safehoused-studio`, `docs/research/
/// 2026-07-26-homeserver.md`).
fn derive_localpart(host: &str) -> String {
    format!("safehoused-{host}")
}

/// A fresh 32-byte password, hex-encoded. Reads `/dev/urandom` directly
/// (present on every fleet OS this project targets — macOS/Linux, see
/// `scripts/install.sh`'s own OS support matrix) rather than pulling in a
/// `rand` crate dependency for one call site.
fn generate_password() -> Result<String> {
    // `fs::read` reads to EOF, which /dev/urandom never reaches — open it
    // and take a bounded `read_exact` instead.
    let mut file =
        fs::File::open("/dev/urandom").context("opening /dev/urandom to generate a password")?;
    generate_password_from(&mut file)
}

fn generate_password_from(source: &mut impl std::io::Read) -> Result<String> {
    random_hex_from(source, 32)
}

/// Hex-encodes `bytes` fresh random bytes read from `source`.
fn random_hex_from(source: &mut impl std::io::Read, bytes: usize) -> Result<String> {
    // Fill the buffer from the source itself (no literal-seeded buffer): take
    // exactly `bytes` and fail if the source ends early.
    let mut buf = Vec::with_capacity(bytes);
    std::io::Read::read_to_end(&mut std::io::Read::take(source, bytes as u64), &mut buf)
        .context("reading randomness")?;
    anyhow::ensure!(buf.len() == bytes, "short read of randomness");
    let mut hex = String::with_capacity(bytes * 2);
    for byte in buf {
        write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
    }
    Ok(hex)
}

/// Picks the password for the new account: the explicit override if one was
/// given, else a freshly generated one. An empty override is refused before
/// anything is sent — Tuwunel generates its own password when the argument is
/// omitted, so an empty value would mint an account whose real password is
/// not the (empty) one handed off.
fn select_password(
    override_value: Option<String>,
    generate: impl FnOnce() -> Result<String>,
) -> Result<String> {
    match override_value {
        Some(p) => {
            anyhow::ensure!(
                !p.is_empty(),
                "PROVISION_NEW_PASSWORD is set but empty — unset it to have a password \
                 generated, or give it a non-empty value"
            );
            Ok(p)
        }
        None => generate().context("generating a password for the new account"),
    }
}

/// What an admin-room reply says about a `create_user` or `deactivate` command.
#[derive(Debug, PartialEq, Eq)]
enum ReplyOutcome {
    /// The server explicitly refused the command, even if it named the user.
    Rejected,
    /// The reply mentions the target username and carries no rejection.
    Acknowledged,
    /// The reply is ambiguous — a best-effort warning, not a failure.
    Unconfirmed,
}

/// A refusal can name the target account, so check for failure before
/// accepting a username match in either mode. Classify the original text
/// so a password override cannot hide a rejection during [`redact_reply`].
///
/// Match `Command failed with error:` as well as Tuwunel v1.8.2's
/// unwrapped duplicate-account and disallowed-username errors, and the
/// plain text its argument parser (Clap) sends when the command never ran:
/// an `error: ` message, or help with a `Usage: ` line if the username reads
/// as a help flag.
/// Check for `create_user` success first because it echoes the password,
/// which may itself contain a rejection phrase.
fn classify_reply(reply_body: &str, username: &str) -> ReplyOutcome {
    let lower = reply_body.to_lowercase();
    let created = lower.contains("created user with user_id:");
    let never_ran = reply_body.starts_with("error: ")
        || reply_body.lines().any(|line| line.starts_with("Usage: "));
    if !created
        && (never_ran
            || ["already exists", "command failed", "disallowed characters"]
                .iter()
                .any(|marker| lower.contains(marker)))
    {
        ReplyOutcome::Rejected
    } else if ack_mentions_user(reply_body, username) {
        ReplyOutcome::Acknowledged
    } else {
        ReplyOutcome::Unconfirmed
    }
}

/// Redacts `body` before it is echoed to the terminal: the minted `secret`
/// is removed wherever it occurs (any line, any formatting), and every line
/// that mentions a password (case-insensitive) is replaced with a fixed
/// marker too (create-user replies are observed to carry `password: <value>`).
/// An empty `secret` removes nothing.
fn redact_reply(body: &str, secret: &str) -> String {
    let scrubbed = if secret.is_empty() {
        body.to_owned()
    } else {
        body.replace(secret, "[redacted]")
    };
    scrubbed
        .lines()
        .map(|line| {
            if line.to_lowercase().contains("password") {
                "[redacted: this line mentioned a password]".to_owned()
            } else {
                line.to_owned()
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The create-mode summary block: bot localpart (a public Matrix identifier,
/// not a secret), the account's full Matrix ID, and the path of the file
/// holding the minted password — never the value itself.
///
/// `USER_ID` is the localpart on `server_name`, the server name of the admin
/// account that created it: the account is minted on the homeserver that
/// admin belongs to, so the two share one. It is what the fleet-room invite
/// must address; the homeserver URL is only where HTTP requests go (#510).
fn create_summary(
    homeserver: &str,
    localpart: &str,
    server_name: &ServerName,
    password_file: &Path,
) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "HOMESERVER={homeserver}");
    let _ = writeln!(out, "USERNAME={localpart}");
    let _ = writeln!(out, "USER_ID=@{localpart}:{server_name}");
    let _ = writeln!(out, "PASSWORD_FILE={}", password_file.display());
    out
}

/// Writes `password` to `path` — or, when `path` is `None`, to a fresh file
/// this function creates in `$TMPDIR` — creating it exclusively (`create_new`:
/// an existing file is refused, never overwritten or truncated) at mode 0600.
/// Returns the path written. This is the only place the minted password
/// leaves the process: a file, never a stream.
fn write_password_file(path: Option<&Path>, password: &str) -> Result<PathBuf> {
    if let Some(path) = path {
        write_exclusive(path, password).with_context(|| {
            format!(
                "not writing the password: {} must name a file that does not exist yet \
                 (created exclusively, never overwritten)",
                path.display()
            )
        })?;
        Ok(path.to_owned())
    } else {
        for _ in 0..3 {
            let mut file = fs::File::open("/dev/urandom")
                .context("opening /dev/urandom to name the password file")?;
            let random = random_hex_from(&mut file, 8).context("naming the password file")?;
            let candidate = env::temp_dir().join(format!("provision-host-password-{random}"));
            match write_exclusive(&candidate, password) {
                Ok(()) => return Ok(candidate),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!("creating a password file in {}", env::temp_dir().display())
                    })
                }
            }
        }
        anyhow::bail!(
            "could not create a unique password file in {}",
            env::temp_dir().display()
        )
    }
}

/// Creates `path` exclusively at 0600 and writes `contents` into it. A
/// failure after the file was created removes it again, so a partial handoff
/// is never left behind.
fn write_exclusive(path: &Path, contents: &str) -> std::io::Result<()> {
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    let written = file
        .write_all(contents.as_bytes())
        .and_then(|()| file.sync_all());
    if let Err(e) = written {
        drop(file);
        let _ = fs::remove_file(path);
        return Err(e);
    }
    Ok(())
}

/// Splits the configured admin-room command template at its `{password}`
/// slots, with `{user}` filled into every other part. Only slots in the
/// template itself are filled: a `{password}` or `{user}` inside the account
/// name stays text, so create and deactivate address the same account (issue
/// #680 — the former single pass substituted the password into the name).
///
/// Takes no password. The parts are joined with the password only when the
/// command is sent, and with a marker (or nothing, for deactivate) for the
/// log, so the password is never scanned for placeholders and never has to be
/// handed to a renderer. Pure and unit-testable — no Matrix I/O.
fn command_parts(template: &str, user: &str) -> Vec<String> {
    template
        .split("{password}")
        .map(|part| part.replace("{user}", user))
        .collect()
}

/// Best-effort acknowledgement after [`classify_reply`] rules out rejection.
/// Reply wording varies by server version, so look for the target username
/// as a substring. A missing match only produces a warning.
fn ack_mentions_user(reply_body: &str, username: &str) -> bool {
    reply_body.contains(username)
}

/// Resolves `spec` — a room id (`!...:server`) or a canonical alias
/// (`#...:server`) — to a [`Room`] the logged-in client is already joined
/// to. Unlike `safehoused`'s own `rpc.rs::resolve_room`, this tool only ever
/// targets one room (the admin room) so there is no name-based fuzzy match:
/// an id or alias is required.
async fn resolve_room(client: &Client, spec: &str) -> Result<Room> {
    let room_id: OwnedRoomId = if spec.starts_with('#') {
        let alias: OwnedRoomAliasId = spec
            .try_into()
            .with_context(|| format!("invalid room alias {spec:?}"))?;
        client
            .resolve_room_alias(&alias)
            .await
            .with_context(|| format!("resolving room alias {spec:?}"))?
            .room_id
    } else {
        spec.try_into().with_context(|| {
            format!("invalid room id {spec:?} (expected `!id:server` or `#alias:server`)")
        })?
    };
    client.get_room(&room_id).with_context(|| {
        format!(
            "not joined to room {room_id} (resolved from {spec:?}) — is the admin account \
             actually a member of the admin room?"
        )
    })
}

/// Shared state for the reply-capture event handler below: the command this
/// run sent, and the first admin-room message that answers it. Nothing else
/// seen in the room is retained.
struct AckWatch {
    command_id: OwnedEventId,
    reply: OnceLock<OriginalSyncRoomMessageEvent>,
}

impl AckWatch {
    /// Keeps `event` if it is the first message from anyone but `own_user`
    /// that answers the command; every other event is dropped here.
    fn offer(&self, own_user: Option<&UserId>, event: OriginalSyncRoomMessageEvent) {
        if Some(event.sender.as_ref()) == own_user {
            return; // our own echoed command, not a reply
        }
        // Tuwunel tags admin-command output as a reply to the command, or (with
        // `admin_output_threads`) as a thread rooted at it.
        let answers = match &event.content.relates_to {
            Some(Relation::Reply(reply)) => Some(&reply.in_reply_to.event_id),
            Some(Relation::Thread(thread)) => Some(&thread.event_id),
            _ => None,
        };
        if answers == Some(&self.command_id) {
            // A later answer to the same command loses to the one already held.
            let _ = self.reply.set(event);
        }
    }
}

/// Offers each admin-room message to the ack watch. Registered on the room
/// itself (`Room::add_event_handler`), so no other room's events reach it.
/// Named function (not a closure) to match this codebase's established
/// `add_event_handler` convention (see `safehoused/src/main.rs`'s
/// `on_invite`/`on_message`) rather than fighting the `EventHandler` trait's
/// bounds with a capturing closure.
async fn on_message(
    event: OriginalSyncRoomMessageEvent,
    client: Client,
    Ctx(watch): Ctx<Arc<AckWatch>>,
) {
    watch.offer(client.user_id(), event);
}

/// Polls forward via repeated `sync_once` calls (matrix-sdk reuses the
/// previous sync token by default — see `SyncSettings::default()`'s
/// `SyncToken::ReusePrevious` — so each call continues where the last left
/// off) until either `watch` holds a reply to its command or `deadline`
/// elapses. Check the reply first so a sync already in flight can still
/// deliver an answer up to about 10 seconds past the deadline.
async fn wait_for_ack<'a>(
    client: &Client,
    watch: &'a AckWatch,
    deadline: Duration,
) -> Option<&'a OriginalSyncRoomMessageEvent> {
    const SYNC_GRACE: Duration = Duration::from_secs(10);

    let start = tokio::time::Instant::now();
    loop {
        if let Some(reply) = watch.reply.get() {
            return Some(reply);
        }
        let remaining = deadline.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            return None;
        }
        // SyncSettings limits the server's long poll. Bound the whole call
        // too, since the SDK can spend minutes retrying a 502 or 429.
        let step = remaining.clamp(Duration::from_millis(100), Duration::from_secs(2));
        let sync = client.sync_once(SyncSettings::default().timeout(step));
        if !matches!(
            tokio::time::timeout(step + SYNC_GRACE, sync).await,
            Ok(Ok(_))
        ) {
            // A dropped connection can fail immediately. Pause before retrying.
            tokio::time::sleep(step.min(Duration::from_millis(500))).await;
        }
    }
}

// No worker pool: each step below is awaited in turn, and the reply handler
// runs inside `wait_for_ack`'s own `sync_once` calls, so the run fits on the
// calling thread. A worker per CPU would only sit idle, and a host that
// refuses new threads would fail at startup, before any command is sent
// (issue #772). Resolving a hostname can still start a thread on demand.
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mode = env::args().nth(1).context(
        "usage: provision-host <create|deactivate> (run via scripts/provision-host.sh \
                   / scripts/deprovision-host.sh, not directly)",
    )?;
    anyhow::ensure!(
        mode == "create" || mode == "deactivate",
        "unknown mode {mode:?} — expected \"create\" or \"deactivate\""
    );
    let is_create = mode == "create";

    let homeserver = required("PROVISION_HOMESERVER")?;
    let admin_username = required("PROVISION_ADMIN_USERNAME")?;
    let admin_password = required("PROVISION_ADMIN_PASSWORD")?;
    let admin_room_spec = required("PROVISION_ADMIN_ROOM")?;
    let host = required("PROVISION_HOST")?;
    let bot_localpart =
        env::var("PROVISION_NEW_USERNAME").unwrap_or_else(|_| derive_localpart(&host));

    // Only `create` needs a password: it is minted (or read from an
    // explicit override) here and written to a 0600 file for delivery to
    // the new host — never printed.
    // `deactivate` never touches a password — the account is being retired,
    // not logged into.
    let new_password = if is_create {
        select_password(env::var("PROVISION_NEW_PASSWORD").ok(), generate_password)?
    } else {
        String::new()
    };

    // The `!admin ` prefix is required: verified 2026-10-15 against a
    // disposable tuwunel v1.8.2 (`docs/research/2026-07-26-homeserver.md`,
    // "Verified: `users deactivate`"), an unprefixed `users ...` message in the
    // admin room is silently ignored. Underscore form verified live
    // 2026-07-28 (issue #94). Overridable
    // because tuwunel's admin-command syntax has moved before and #94's own
    // curated text uses a hyphenated `create-user` — if your server expects
    // that form, set this explicitly rather than editing the binary.
    let default_template = if is_create {
        "!admin users create_user {user} {password}"
    } else {
        "!admin users deactivate {user}"
    };
    let cmd_template = optional("PROVISION_CREATE_CMD_TEMPLATE", default_template);
    let ack_timeout_secs: u64 = optional("PROVISION_ACK_TIMEOUT_SECS", "20")
        .parse()
        .context("PROVISION_ACK_TIMEOUT_SECS must be a non-negative integer")?;

    // The password is joined in only at the send below, so a `{password}` in
    // the account name is text, not a slot (issue #680).
    let command = command_parts(&cmd_template, &bot_localpart);

    let client = Client::builder()
        .homeserver_url(&homeserver)
        .build()
        .await
        .context("building Matrix client")?;

    // The server's answer names the admin account in full; its server name is
    // the one the new account is created on (see `create_summary`).
    let admin_user_id = client
        .matrix_auth()
        .login_username(&admin_username, &admin_password)
        .initial_device_display_name("provision-host (one-shot)")
        .await
        .context(
            "login failed — check PROVISION_ADMIN_USERNAME/PROVISION_ADMIN_PASSWORD/\
             PROVISION_HOMESERVER",
        )?
        .user_id;
    println!("provision-host: logged in as {admin_username}");

    // Populate the room list before we can resolve the admin room by id or
    // alias — a fresh login has no local room state yet.
    client
        .sync_once(SyncSettings::default())
        .await
        .context("initial sync")?;

    let room = resolve_room(&client, &admin_room_spec).await?;

    // The handoff is established BEFORE the command is sent: an existing
    // destination or a write failure aborts here, while no account has been
    // minted yet. The file is exclusive and complete (a partial write removes
    // itself) by the time the server hears the password.
    let password_file_path = if is_create {
        let caller_path = env::var_os("PROVISION_PASSWORD_FILE").map(PathBuf::from);
        Some(
            write_password_file(caller_path.as_deref(), &new_password).context(
                "writing the minted password to a 0600 file (PROVISION_PASSWORD_FILE if set, \
                 else a fresh file in $TMPDIR)",
            )?,
        )
    } else {
        None
    };

    // The log shows each password slot as its marker; deactivate sends no
    // password, so its log line is the command verbatim.
    let logged = command.join(if is_create { "{password}" } else { "" });
    println!(
        "provision-host: sending to {}: {:?}",
        room.room_id(),
        logged
    );
    let sent = room
        .send_raw(
            "m.room.message",
            json!({"msgtype": "m.text", "body": command.join(&new_password)}),
        )
        .await
        .with_context(|| match &password_file_path {
            // The send outcome is ambiguous (the server may have executed the
            // command), so the handoff file is kept rather than risk losing the
            // password of an account that exists.
            Some(file) => format!(
                "sending admin command; the account may or may not exist — the password handoff \
             file {} was kept, delete it once you have confirmed the account was not created",
                file.display()
            ),
            None => "sending admin command".to_owned(),
        })?;

    // The reply watch starts only now that the command has an id to match:
    // the initial sync is done and the next one runs inside the wait below
    // (no background sync), so no reply can slip past in between.
    let watch = Arc::new(AckWatch {
        command_id: sent.response.event_id,
        reply: OnceLock::new(),
    });
    client.add_event_handler_context(Arc::clone(&watch));
    room.add_event_handler(on_message);

    println!(
        "provision-host: waiting up to {ack_timeout_secs}s for a reply in the admin room \
         (best-effort — see module docs; absence of a reply is not treated as failure)"
    );
    let ack_timeout = Duration::from_secs(ack_timeout_secs);
    match wait_for_ack(&client, &watch, ack_timeout).await {
        Some(reply) => {
            // Classified on the body as sent; only the echo is redacted.
            let body = reply.content.body();
            println!(
                "provision-host: reply from {}: {}",
                reply.sender,
                redact_reply(body, &new_password)
            );
            match classify_reply(body, &bot_localpart) {
                ReplyOutcome::Rejected => {
                    let Some(file) = &password_file_path else {
                        anyhow::bail!(
                            "the server refused to deactivate {bot_localpart:?} — the account may \
                             still be active"
                        );
                    };
                    // Nothing was minted with this password: drop the handoff
                    // so it cannot be delivered, and fail so no caller reports
                    // a usable credential. A retry may reuse the same path.
                    let _ = fs::remove_file(file);
                    anyhow::bail!(
                        "the server rejected the create-user command for {bot_localpart:?} \
                         (e.g. the account already exists) — no account was minted with the \
                         generated password and the handoff file was removed"
                    );
                }
                ReplyOutcome::Acknowledged => {
                    println!(
                        "provision-host: reply mentions {bot_localpart:?} — treating as success"
                    );
                }
                ReplyOutcome::Unconfirmed => {
                    println!(
                        "provision-host: warning: reply does not mention {bot_localpart:?} — \
                         verify manually (e.g. `!admin users list`) before trusting the minted \
                         credential"
                    );
                }
            }
        }
        None => {
            println!(
                "provision-host: warning: no reply observed within {ack_timeout_secs}s — the \
                 command was sent, but the ack could not be confirmed. Verify manually before \
                 trusting the minted credential."
            );
        }
    }

    println!();
    println!("==================================================================");
    if is_create {
        let file = password_file_path
            .as_deref()
            .expect("create mode always writes a password file");
        print!(
            "{}",
            create_summary(
                &homeserver,
                &bot_localpart,
                admin_user_id.server_name(),
                file
            )
        );
        println!("==================================================================");
        println!(
            "Deliver USERNAME and the password file at {} to the new host out of band — \
             the password value itself never appears on a stream. The new host consumes \
             them as its normal `username`/`password` config fields (see \
             safehoused/example-config.toml); scripts/install.sh wires them in \
             automatically when SAFEHOUSE_ADMIN_* env is present (see README).",
            file.display()
        );
    } else {
        println!("HOMESERVER={homeserver}");
        println!("USERNAME={bot_localpart}");
        println!("STATUS=deactivated");
        println!("==================================================================");
        println!(
            "{bot_localpart} has been sent a deactivate command. Tuwunel's admin API mirrors \
             Synapse's deactivate semantics, which force-leave every room the account was \
             joined to — verify with the fleet room's member list if you need to confirm this \
             account is gone from it."
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn command_parts_join_substitutes_both_placeholders() {
        let parts = command_parts("users create_user {user} {password}", "bot-a");
        assert_eq!(parts, ["users create_user bot-a ", ""]);
        assert_eq!(parts.join("hunter2"), "users create_user bot-a hunter2");
    }

    #[test]
    fn command_parts_leaves_unmatched_text_alone() {
        let parts = command_parts("users deactivate {user}", "bot-a");
        assert_eq!(parts, ["users deactivate bot-a"]);
        assert_eq!(parts.join("{password}"), "users deactivate bot-a");
    }

    #[test]
    fn ack_mentions_user_matches_substring() {
        assert!(ack_mentions_user(
            "Created user with user_id: @bot-a:example.com and password: hunter2",
            "bot-a"
        ));
    }

    #[test]
    fn classify_flags_tuwunel_duplicate_user_as_rejected() {
        let dup = "User @bot-a:example.com already exists";
        assert_eq!(classify_reply(dup, "bot-a"), ReplyOutcome::Rejected);
        let wrapped =
            "Command failed with error:\n\n```\nUser @bot-a:example.com already exists\n```";
        assert_eq!(classify_reply(wrapped, "bot-a"), ReplyOutcome::Rejected);
    }

    #[test]
    fn classify_flags_disallowed_username_as_rejected() {
        let r = "Username @bad name:example.com contains disallowed characters or spaces: x";
        assert_eq!(classify_reply(r, "bad"), ReplyOutcome::Rejected);
    }

    #[test]
    fn classify_accepts_success_reply() {
        let ok = "Created user with user_id: @bot-a:example.com and password: `s3cret`";
        assert_eq!(classify_reply(ok, "bot-a"), ReplyOutcome::Acknowledged);
    }

    #[test]
    fn classify_password_containing_marker_cannot_flip_success() {
        let ok = "Created user with user_id: @bot-a:example.com and password: `already exists`";
        assert_eq!(classify_reply(ok, "bot-a"), ReplyOutcome::Acknowledged);
    }

    /// An override that is part of the server's rejection wording must not
    /// suppress the rejection.
    #[test]
    fn classify_rejection_survives_a_password_overlapping_its_wording() {
        let dup = "Command failed with error:\n```\nUser @bot-a:example.com already exists\n```";
        // The classifier takes no password at all; display redaction still does.
        for secret in ["exists", "already", "command failed", "a"] {
            assert_eq!(classify_reply(dup, "bot-a"), ReplyOutcome::Rejected);
            assert!(!redact_reply(dup, secret).is_empty());
        }
    }

    /// An admin-room message as sync delivers it, optionally related to
    /// another event.
    fn message(
        sender: &str,
        relates_to: Option<serde_json::Value>,
        body: &str,
    ) -> OriginalSyncRoomMessageEvent {
        let mut content = json!({"msgtype": "m.notice", "body": body});
        if let Some(relates_to) = relates_to {
            content["m.relates_to"] = relates_to;
        }
        serde_json::from_value(json!({
            "type": "m.room.message",
            "event_id": "$reply",
            "sender": sender,
            "origin_server_ts": 1,
            "content": content,
        }))
        .unwrap()
    }

    /// Only the first message answering our command is kept — as a direct
    /// reply or as a thread rooted at it, in either order — and nothing that
    /// comes before or after it in the room is.
    #[test]
    fn ack_watch_keeps_only_the_first_answer_to_the_command() {
        let admin = UserId::parse("@admin:example.com").unwrap();
        let server = "@server:example.com";
        let reply_to = |id: &str| Some(json!({"m.in_reply_to": {"event_id": id}}));
        let thread_on = |id: &str| Some(json!({"rel_type": "m.thread", "event_id": id}));
        for [first, second] in [
            [reply_to("$ours"), thread_on("$ours")],
            [thread_on("$ours"), reply_to("$ours")],
        ] {
            let watch = AckWatch {
                command_id: OwnedEventId::try_from("$ours").unwrap(),
                reply: OnceLock::new(),
            };
            for (sender, relates_to, body) in [
                (server, None, "chatter"),
                (server, reply_to("$other"), "another command's reply"),
                (server, thread_on("$other"), "another command's thread"),
                (admin.as_str(), reply_to("$ours"), "our own message"),
            ] {
                watch.offer(Some(&admin), message(sender, relates_to, body));
            }
            assert!(watch.reply.get().is_none());
            watch.offer(Some(&admin), message(server, first, "first answer"));
            watch.offer(Some(&admin), message(server, second, "second answer"));
            assert_eq!(watch.reply.get().unwrap().content.body(), "first answer");
        }
    }

    #[test]
    fn classify_unrelated_reply_is_unconfirmed_not_rejected() {
        assert_eq!(classify_reply("pong", "bot-a"), ReplyOutcome::Unconfirmed);
    }

    #[test]
    fn select_password_rejects_empty_override() {
        let err = select_password(Some(String::new()), || Ok("generated".to_owned()))
            .expect_err("empty override must be refused");
        assert!(err.to_string().contains("empty"), "{err}");
    }

    #[test]
    fn select_password_uses_override_or_generates() {
        assert_eq!(
            select_password(Some("given".into()), || panic!("must not generate")).unwrap(),
            "given"
        );
        assert_eq!(
            select_password(None, || Ok("generated".into())).unwrap(),
            "generated"
        );
    }

    #[cfg(unix)]
    #[test]
    fn credential_sent_and_delivered_agree() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pw");
        let pw = select_password(None, || Ok("0123abcd".into())).unwrap();
        let written = write_password_file(Some(&path), &pw).unwrap();
        let delivered = fs::read_to_string(&written).unwrap();
        let sent = command_parts("users create_user {user} {password}", "bot-a").join(&pw);
        assert!(sent.ends_with(&delivered), "{sent} vs {delivered}");
        // A retry after a rejection removes the file and may reuse the path.
        fs::remove_file(&written).unwrap();
        write_password_file(Some(&path), &pw).unwrap();
    }

    #[test]
    fn ack_mentions_user_rejects_unrelated_reply() {
        assert!(!ack_mentions_user("pong", "bot-a"));
    }

    /// Guards against a `{user}`/`{password}` order swap or dropped
    /// placeholder silently changing which value lands where — the
    /// generated password ending up in the username slot (or vice versa)
    /// would mint the wrong account with no error.
    #[test]
    fn command_parts_does_not_swap_user_and_password() {
        let cmd = command_parts("users create_user {user} {password}", "USER").join("PASSWORD");
        let user_idx = cmd.find("USER").unwrap();
        let password_idx = cmd.find("PASSWORD").unwrap();
        assert!(user_idx < password_idx);
    }

    /// The log is the parts joined with the marker, so no password is ever
    /// handed to a renderer (issue #274).
    #[test]
    fn command_parts_log_never_fills_the_password() {
        let parts = command_parts("users create_user {user} {password}", "bot-a");
        assert_eq!(parts, ["users create_user bot-a ", ""]);
        assert_eq!(
            parts.join("{password}"),
            "users create_user bot-a {password}"
        );
    }

    /// #680: only the template's own slots are filled. A `{password}` in the
    /// account name used to receive the password on create and vanish on
    /// deactivate (which sends none), so the two modes addressed different
    /// accounts.
    #[test]
    fn command_parts_keeps_placeholders_inside_the_name_as_text() {
        let parts = command_parts("users create_user {user} {password}", "worker-{password}");
        assert_eq!(parts, ["users create_user worker-{password} ", ""]);
        assert_eq!(
            parts.join("hunter2"),
            "users create_user worker-{password} hunter2"
        );
        // Deactivate joins with nothing: the same account, marker intact.
        assert_eq!(
            command_parts("users deactivate {user}", "worker-{password}"),
            ["users deactivate worker-{password}"]
        );
        assert_eq!(
            command_parts("users deactivate {user}", "{user}-bot"),
            ["users deactivate {user}-bot"]
        );
    }

    /// A template with zero, one or several password slots keeps them all,
    /// and the password — only ever a joiner — is inserted as text even when
    /// it looks like a placeholder.
    #[test]
    fn command_parts_fills_every_slot_and_never_rescans_the_password() {
        assert_eq!(
            command_parts("users deactivate {user}", "bot-a").join("{user}"),
            "users deactivate bot-a"
        );
        assert_eq!(
            command_parts("{password} {user} {password} {user}", "bot-a").join("{user}"),
            "{user} bot-a {user} bot-a"
        );
        assert_eq!(
            command_parts("users create_user {user} {password}", "bot-a").join("{user}"),
            "users create_user bot-a {user}"
        );
    }

    #[test]
    fn derive_localpart_prefixes_host() {
        assert_eq!(derive_localpart("studio"), "safehoused-studio");
    }

    #[test]
    fn generate_password_from_is_64_lowercase_hex_chars() {
        // 32 fixed bytes (not /dev/urandom) so this test is deterministic —
        // it checks encoding shape, not entropy.
        let mut source: &[u8] = &[0xABu8; 32];
        let password = generate_password_from(&mut source).unwrap();
        assert_eq!(password.len(), 64);
        assert!(password
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        assert_eq!(password, "ab".repeat(32));
    }

    #[test]
    fn generate_password_from_errors_on_short_read() {
        let mut source: &[u8] = &[0x01u8; 4]; // fewer than the 32 bytes required
        assert!(generate_password_from(&mut source).is_err());
    }

    /// The admin bot's reply can echo the minted credential (`password:
    /// hunter2` in this file's own fixture) — echoing that reply to a
    /// captured terminal would leak it. The redaction must remove the value.
    #[test]
    fn redact_reply_removes_the_password_value() {
        let reply = "Created user with user_id: @bot-a:example.com and password: hunter2";
        let redacted = redact_reply(reply, "hunter2");
        assert!(
            !redacted.contains("hunter2"),
            "echoed reply leaked the password value: {redacted}"
        );
    }

    /// A server that puts the value on its own line (no keyword) must not
    /// pass it through: the actual secret is removed wherever it occurs.
    #[test]
    fn redact_reply_removes_the_value_on_a_line_without_the_keyword() {
        let reply = "Created @bot-a:example.com\nhunter2\ntoken=xhunter2y";
        let redacted = redact_reply(reply, "hunter2");
        assert!(!redacted.contains("hunter2"), "leaked: {redacted}");
        assert!(redacted.contains("Created @bot-a:example.com"));
    }

    #[test]
    fn redact_reply_with_empty_secret_keeps_clean_text() {
        assert_eq!(redact_reply("ok\ndone", ""), "ok\ndone");
    }

    #[test]
    fn redact_reply_is_case_insensitive_and_keeps_clean_lines() {
        let reply = "pong\nPASSWORD=hunter2\nnote: Password: hunter2 rotated\nbye";
        let redacted = redact_reply(reply, "hunter2");
        assert!(!redacted.contains("hunter2"));
        let lines: Vec<&str> = redacted.lines().collect();
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[0], "pong");
        assert_eq!(lines[3], "bye");
    }

    /// The value must be unprintable by construction: the summary takes the
    /// password's *file path*, not the value, and carries no `PASSWORD=` line
    /// a downstream consumer could grep the credential out of.
    #[test]
    fn create_summary_prints_the_file_path_and_never_the_value() {
        let admin = UserId::parse("@admin:example.com").unwrap();
        let summary = create_summary(
            "https://matrix.example.com",
            "safehoused-studio",
            admin.server_name(),
            Path::new("/tmp/pw-file"),
        );
        assert!(summary.contains("HOMESERVER=https://matrix.example.com"));
        assert!(summary.contains("USERNAME=safehoused-studio"));
        assert!(summary.contains("PASSWORD_FILE=/tmp/pw-file"));
        assert!(
            !summary.contains("PASSWORD="),
            "summary carries a PASSWORD= line: {summary}"
        );
    }

    /// #510: the invitee is the localpart on the admin account's server name.
    /// The homeserver URL — here a delegated host with a port and a trailing
    /// slash — contributes nothing to it, and a server name's own port stays.
    #[test]
    fn create_summary_user_id_uses_the_admin_server_name_not_the_url() {
        for (admin, user_id) in [
            ("@admin:example.com", "@fleet-bot:example.com"),
            ("@admin:example.com:8448", "@fleet-bot:example.com:8448"),
        ] {
            let admin = UserId::parse(admin).unwrap();
            let summary = create_summary(
                "https://matrix.example.com:443/",
                "fleet-bot",
                admin.server_name(),
                Path::new("/tmp/pw-file"),
            );
            let ids: Vec<&str> = summary
                .lines()
                .filter_map(|line| line.strip_prefix("USER_ID="))
                .collect();
            assert_eq!(ids, [user_id], "{summary}");
        }
    }

    #[test]
    fn write_password_file_writes_exclusive_at_0600_and_refuses_existing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pw");
        let secret = generate_password().unwrap();
        let written = write_password_file(Some(&path), &secret).expect("fresh path must succeed");
        assert_eq!(written, path);
        assert_eq!(fs::read_to_string(&path).unwrap(), secret);
        #[cfg(unix)]
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600,
            "password file must be 0600"
        );
        fs::write(&path, "do not clobber").unwrap();
        assert!(
            write_password_file(Some(&path), &generate_password().unwrap()).is_err(),
            "an existing file must be refused, never overwritten"
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), "do not clobber");
    }

    #[test]
    fn write_password_file_creates_its_own_0600_tmp_file() {
        let secret = generate_password().unwrap();
        let written = write_password_file(None, &secret).expect("self-chosen path must succeed");
        assert!(written.starts_with(env::temp_dir()));
        assert_eq!(fs::read_to_string(&written).unwrap(), secret);
        #[cfg(unix)]
        assert_eq!(
            fs::metadata(&written).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let _ = fs::remove_file(&written);
    }
}
