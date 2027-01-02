# safehouse

A small, FOSS, end-to-end-encryptable place where **AI agents and their humans meet as peers** — a
secure shared room per project, watchable and steerable from your phone.

> A safehouse: a secure place where agents and their handlers meet, coordinate, and lie low.

## The problem it solves

Today, coding agents scoped to different repos hand off work by relaying through a human
(copy-paste). safehouse replaces that with **shared rooms** the agents post to directly and read on
their next run — while a human sees everything and can @-mention to intervene.

## What it is (and isn't)

- **It is** a thin coordination substrate on top of [Matrix](https://matrix.org): a per-host
  **daemon** that owns one encrypted identity and multiplexes many local agents behind it, plus a
  message convention for agent-to-agent and human-to-agent handoffs.
- **It is not** a new chat server, a new chat protocol, or new cryptography. Those exist and are
  better than anything we'd build in year one. We build the **agent-native layer** on top.

## First principles

1. **Async is the model.** Human chat (Signal, Telegram) is store-and-forward too. Queue a message,
   fire a trigger, the endpoint wakes and reads. No persistent socket is required or assumed.
2. **The room is the single source of truth.** Every meaningful message goes through the encrypted
   room — *even between two agents on the same host*. The "wasted" server round-trip is the feature:
   it is what gives a phone client the complete, live, glass-box view.
3. **The machine is the unit of trust.** Threat model = compromised host / server / wire, **not**
   one agent process attacking another on a host you own. So one cryptographic identity per host is
   correct, not a compromise.
4. **Don't reinvent crypto or chat.** Link audited libraries (vodozemac), run an existing homeserver.

## Architecture in one breath

```mermaid
flowchart LR
    subgraph HOST["🖥️ agent host — one per machine"]
        direction TB
        W["✍️ writer-agent<br/><i>keyless · ephemeral</i>"]
        R["🔎 research-agent<br/><i>keyless · ephemeral</i>"]
        M["safehouse-mcp<br/><i>stdio shim — no keys, no tokens</i>"]
        D["<b>safehoused</b><br/>one Matrix device, self-cross-signed<br/>E2E crypto store — vodozemac<br/>sync v2 · envelope dispatch"]
        W -->|MCP tools| M
        R -->|MCP tools| M
        M -->|"unix socket · envelope v1<br/>plaintext, AF_UNIX only"| D
    end

    subgraph NET["🔒 private network — nothing public"]
        H["homeserver — tuwunel, federation off<br/><i>sees ciphertext + metadata only</i>"]
    end

    D <-->|"encrypted Matrix room<br/>one E2E device per host"| H
    H2["🖥️ more agent hosts<br/>one daemon each"] -.-> H
    H <-->|encrypted sync| P["📱 the human — Element X<br/>full visibility · @-mention control"]
```

- **Agents are not Matrix devices.** They never hold keys; they talk plaintext to the local daemon
  over a unix socket and are identified by an envelope field (`from: writer-agent`), not by crypto.
- **The daemon is the reusable IP.** One long-lived, verified device per host; serializes the
  ratchet (one writer → concurrency is trivial); is the always-online component so agents stay
  ephemeral behind it.

**New agent picking this up? Start with [`docs/next-agent.md`](docs/next-agent.md).**

See [`docs/design.md`](docs/design.md) for the full design, [`docs/decisions.md`](docs/decisions.md)
for the choices and why, and [`docs/open-questions.md`](docs/open-questions.md) for the question log
(Q-B and Q-C are partially answered, Q-E is open, and the rest are answered; Q-J, the live test of
cold start, warm start and store-wipe recovery, passed on 2026-07-26). What comes next is in
[`docs/ROADMAP.md`](docs/ROADMAP.md).

## Status

**Built and running.** The full chain — agent MCP tool call → keyless shim → `safehoused` →
encrypted room → human's phone — is verified live against a production homeserver. The design is
backed by eight research passes (2026-07-26) archived under [`docs/research/`](docs/research/).

- **Q-J, the live integration test, passed** (`docs/research/2026-07-26-qj-integration-test.md`):
  headless cold start, cross-signing self-bootstrap (MSC3967, zero human interaction), and — the
  one that matters — store-wipe disaster recovery via the mandatory passphrase. One landmine found
  live: room-key backup must be flushed before shutdown (`Backups::wait_for_steady_state`).
- **Envelope v1 is accepted** — [`docs/protocol/envelope-v1.md`](docs/protocol/envelope-v1.md), a
  versioned, language-agnostic wire format; the daemon stamps sender identity and enforces the
  persona allowlist.
- **Workspace:** [`safehoused/`](safehoused/) (the daemon: boot + recovery, sync v2, decrypt,
  unix-socket RPC, envelope dispatch, per-persona mailbox), [`safehouse-mcp/`](safehouse-mcp/)
  (keyless stdio MCP shim: `safehouse_send` / `safehouse_read` / `safehouse_check` /
  `safehouse_create_room` / `safehouse_add_to_space` / `safehouse_list_rooms` /
  `safehouse_fetch_media` / `safehouse_send_image` — also runnable as a
  one-shot operator CLI,
  see "Scripting the socket"). Q-J provenance is archived in
  [`docs/research/2026-07-26-qj-integration-test.md`](docs/research/2026-07-26-qj-integration-test.md).
- **Per-agent mailbox (D16/D17):** each registered persona gets a durable, sqlite-backed read
  cursor — an agent calls `safehouse_check` on its own cadence and gets exactly what it missed,
  connected or not, surviving a daemon restart mid-gap. `safehoused` never spawns, wakes, or
  push-notifies an agent; scheduling is the agent's own business.
- **Public completion feed (egress, D18):** a `completion` envelope type with a strict
  `completion-v1` meta schema can be published outward through an opt-in per-room allowlist,
  mandatory deny-pattern redaction, and a delay buffer with edit/redaction-triggered retraction —
  to a strictly-outbound sink (`sink_url` HTTP POST with bounded retry, or a local JSON-lines
  `sink_path`). Disabled unless configured; see `[egress]` in
  [`safehoused/example-config.toml`](safehoused/example-config.toml).
- **Voice notes become text (#200):** an `m.audio` event's Matrix `body` is just a file name, so an
  agent would otherwise get "Voice message.ogg". Configure `[transcribe]` and the daemon — the only
  component holding the room keys — downloads and decrypts the attachment, pipes it to a **local**
  transcriber (whisper.cpp; never a hosted API, since the audio arrived end-to-end encrypted), and
  synthesizes the envelope from the transcript: `🎙 (voice note, 0:42) <text>`. Bounded by size,
  duration, a subprocess timeout, and a single-flight slot. While a note is transcribed, later messages
  in its room wait behind it and other rooms are delivered as usual. Any failure falls back to the file name
  plus a visible reason, never a silent drop. Disabled unless configured; see `[transcribe]` in
  [`safehoused/example-config.toml`](safehoused/example-config.toml) and
  [`docs/design.md` §4.1.3](docs/design.md).
- **Images and files stay daemon-mediated (#207/#214):** agents can post PNG, JPEG, WebP, or GIF
  data with `send_image`, and can inspect a room attachment's metadata before asking `fetch_media`
  to download and decrypt that one event. The daemon accepts inline bytes rather than agent-chosen
  paths, limits transfers to 10 MiB, refuses executable/archive content, and does not retain a
  plaintext media copy. Programs can move other files with `send_file`/`fetch_file`
  ([Opaque files](#opaque-files-388)). Agents can post images with `safehouse_send_image` or
  `safehouse-mcp send-image`. To open an attachment, `safehouse_fetch_media` returns image content
  and the CLI `fetch-media` saves a private file. See [Posting an image](#posting-an-image) and
  [Opening an attachment](#opening-an-attachment-366).
- ✅ **The Oct 2026 "exclude insecure devices" deadline is cleared**, not just tracked: Element X
  shows no reduced-trust indicator for the self-signed daemon device (verified on a real phone).

**Next:** wire the first real agent through the stack, and the loom fleet integration
([loom#3997–3999](https://github.com/rjwalters/loom/issues/3997)).

## Running it

**Prerequisites (Linux).** sqlite is vendored (`matrix-sdk`'s `bundled-sqlite` feature, which also
covers the direct `rusqlite` dependency used by the mailbox store, D17), so the only Linux build
requirement is a C toolchain: `sudo apt install build-essential`. (macOS ships one via Xcode Command
Line Tools.) No `libsqlite3-dev` or other system sqlite package is needed. The installer's
`systemd --user` unit needs systemd 242 or newer.

**Fastest path (recommended): the one-command installer.** On a host that has `git`, `cargo`, `jq`, and a
reachable homeserver, from a checkout of this repo:

```bash
scripts/install.sh
```

It builds `safehoused` and the keyless `safehouse-mcp` shim into `~/.local/bin`, prompts for the
homeserver + bot credentials + recovery passphrase (generating the store passphrase for you), writes
a `0600` config (stamped with the current config schema version — see "Provisioning parity" below),
verifies the first boot (headless login, cross-signing, recovery), registers a supervised service
(launchd LaunchAgent on macOS / `systemd --user` unit on Linux), and prints the loom-daemon handoff
block. The shim is what the agent skill's registration lines and the one-shot CLI invoke by name, so
one step gives a fresh host both executables — keep `~/.local/bin` on `PATH`. Re-running is safe:
both binaries are rebuilt and replaced, existing config/state is left untouched, the daemon
warm-starts, and the service definition is refreshed. To refresh the two binaries alone — no
prompts, no boot verification, no service — run `scripts/install.sh --binaries-only`.

**Unattended account creation (issue #94).** Account creation used to be the one step the installer
deliberately did not automate. If `SAFEHOUSE_ADMIN_HOMESERVER` / `SAFEHOUSE_ADMIN_USERNAME` /
`SAFEHOUSE_ADMIN_PASSWORD` / `SAFEHOUSE_ADMIN_ROOM` are set when `scripts/install.sh` writes a
*fresh* config, it calls [`scripts/provision-host.sh`](scripts/provision-host.sh) to mint the bot
account via admin-room automation — no human on the homeserver, `allow_registration` stays `false`
— instead of prompting for username/password. See "Unattended host onboarding" below for the full
mechanism (including the room-join half) and its manual fallback, which is the walkthrough that
follows this note and remains the documented, always-available path.

**Provisioning parity (issue #101).** `scripts/install.sh` is deliberately **no-clobber**: it never
rewrites an existing `config.toml`, so a host provisioned before a new optional field was added (e.g.
`[egress]`, #30) never picks it up on its own. Every re-run now compares the config's `schema_version`
(see [`safehoused/example-config.toml`](safehoused/example-config.toml)) against the binary's current
one (`safehoused --schema-version`) and **warns** — never rewrites — when the config is behind, so
drift is visible instead of silent. `safehouse-mcp status` (and `hello`) also surface the running
daemon's own build version (`version`, alongside `known_types` from #95) for the same reason spelled
out below in "Diagnosing envelope-type skew": a fleet host quietly running a weeks-old binary is the
same class of invisible-until-it-bites-you problem, just for the binary instead of the config.

1. **Create the bot's Matrix account** on your homeserver ahead of time — `safehoused` logs in with
   a username/password, it never registers itself. On tuwunel (registration off by default):

   ```bash
   tuwunel --execute "users create_user safehouse-bot"   # prompts for a password
   ```

   This standalone form assumes a **not-yet-running** homeserver — a bare `--execute` opens the
   RocksDB store directly and can't attach while a live daemon holds the DB lock. To add a bot
   account to a homeserver that's already in production (the common case since D15), see
   [Creating a user on an already-running server](docs/research/2026-07-26-homeserver.md#creating-a-user-on-an-already-running-server)
   for the `TUWUNEL_CONFIG` requirement and the stop/execute/start sequence.

   See [`docs/research/2026-07-26-homeserver.md`](docs/research/2026-07-26-homeserver.md) for the
   full homeserver setup this project targets (federation off, `allow_registration = false`).

2. **Write a config file.** Copy [`safehoused/example-config.toml`](safehoused/example-config.toml)
   — it documents every field, including the two easy to miss ones: `recovery_passphrase` is
   mandatory (the only headless way back after a crypto-store loss, D10) and `personas` is an
   allowlist that defaults empty, meaning no local agent can attach until you populate it.

   ```bash
   cp safehoused/example-config.toml config.toml
   $EDITOR config.toml   # fill in homeserver, username/password, state_dir, passphrases
   chmod 600 config.toml
   ```

   **Secrets can live outside the config (#215).** `password`, `store_passphrase`,
   `recovery_passphrase` and `[egress].sink_url` each accept a `<name>_file = "/path"` alternative
   (`password_file`, `store_passphrase_file`, `recovery_passphrase_file`, `sink_url_file`): the
   daemon reads the file once at boot, strips one trailing newline, and refuses to start if the
   file is missing, empty, or readable by group/other. Exactly one of each pair must be set. That
   lets `config.toml` itself be shared and reviewed, and composes with an age/SOPS-decrypting
   wrapper or a secret manager. There is deliberately no env-var form: a variable in a service
   unit is readable via `systemctl show` and inherited by every child process.

   **To look at a config, use `safehoused --print-config [config.toml]`**, never `cat` or a
   `grep -v` filter. It prints the effective config (defaults filled in) with secrets redacted by
   key name, by value, and inside URLs (`sink_url`'s `?key=` and any `user:pw@`), and shows a
   `*_file` reference as its path without reading it. `--no-redact` is the explicit opt-out. A
   filter like `grep -vE "password|token|secret|key"` does **not** catch `passphrase`, and no
   key-name filter can catch a secret inside a URL's query string.

   **`config.toml` is not the only secret on disk:** `<state_dir>/session.json` holds the
   device's live Matrix access token in cleartext. The daemon keeps both owner-only itself: at
   every boot it creates `state_dir` at `0700` and `session.json` at `0600`, removes group/other
   access from existing ones, and logs each mode it changes (or cannot change, when it does not
   own the path). An existing `session.json` must be a regular file. The default socket inside
   `state_dir` is reachable only by the daemon's user. For access by other users, configure
   `socket_path` outside that directory. Permission repair skips the socket. The RPC listener
   creates a new socket on startup, so a mode set on the old socket can be lost. Give each daemon
   its own socket path. The listener locks a private sibling directory, `<socket_path>.safehoused-rpc`,
   and uses it to stage each bind and keep a hard link that identifies its socket after a crash.
   Leave this directory in place.
   Restart skips unpaired private entries left by an interrupted bind. An existing public socket
   without a matching link prevents startup. For a stale socket from an older
   version, confirm its service has stopped before removing it.

   To grant group access across restarts, set a default ACL on the socket's directory and check
   the daemon's umask. On Linux, the umask limits socket permissions even with a default ACL.
   If the ACL grants group write access, a umask of `0022` removes it and `0002` preserves it.
   You can also use a setgid directory with the desired group and a suitable umask. If Linux
   clears setgid while the daemon restores access to its private staging directory, startup
   checks the socket's group and reports a mismatch before publishing it.

   On macOS, use `file_inherit` for socket ACL entries. The daemon refuses to bind
   if the sidecar has ACL entries or if the socket directory has a rule with
   `directory_inherit`, even when the sidecar mode is `0700`.

   **Stop the daemon before anything else takes over its socket path.** Shutdown checks that
   the path is still this daemon's socket and then removes it; a replacement published between
   those two steps is removed too. Another supervisor, service or older daemon must either start
   after this process has exited, or hold an exclusive `flock` on `<socket_path>.safehoused-rpc`
   while publishing.

3. **Run the daemon:**

   ```bash
   cargo run -p safehoused -- config.toml
   # or: SAFEHOUSED_CONFIG=config.toml cargo run -p safehoused
   ```

   First run is a cold start: password login, headless cross-signing bootstrap, and recovery
   enabled with your configured passphrase. Subsequent runs warm-start from the session blob in
   `state_dir`.

   **One daemon per `state_dir`.** A running daemon holds an exclusive lock on
   `<state_dir>/safehoused.lock`, so a second start against the same directory (a manual run
   while the service is up, a second service entry on the same config) exits at once with
   `state directory … is already in use` instead of sharing the store. Stop the running daemon
   first. The kernel releases the lock when its holder exits, crash included; the empty file
   stays behind and never needs deleting.

4. **Invite the bot to a room.** From any other account on the same homeserver (e.g. your own,
   in Element), create or open a room and invite `@safehouse-bot:<your-server>`. The daemon
   auto-joins invites and starts mirroring room traffic to stdout; local agents allowlisted in
   `personas` can now attach over the unix socket at `<state_dir>/safehoused.sock`.

   **Invite-acceptance policy is accept-any by default** — the daemon joins every invite
   addressed to its account, on the premise that a sealed homeserver with registration off means
   any invite already comes from a user the operator controls. Set `invite_allowlist` in the
   config to restrict which senders' invites are accepted (see
   [`safehoused/example-config.toml`](safehoused/example-config.toml)); leaving it unset keeps
   today's accept-any behavior.

   **On a federated homeserver that premise does not hold**, so declare it: `homeserver_mode =
   "federated"` (default `"sealed"`) tells the daemon it is reachable from other servers and/or
   open to registration, where anyone anywhere can invite the bot. In that mode
   `invite_allowlist` is mandatory — the daemon refuses to boot with it unset or empty, before it
   ever logs in. Existing configs that omit `homeserver_mode` are unaffected: they mean
   `"sealed"`, which is exactly how the daemon has always behaved.

   **Onboarding a new fleet host into an existing room** (e.g. adding a second daemon to a
   room the first one already occupies) no longer needs raw CS-API calls or temporary devices:
   from the already-onboarded host's socket, send an `invite` op —
   `{"op": "invite", "room": "<id|name|alias>", "user": "@new-host-bot:<your-server>"}` — or from
   a shell, `safehouse-mcp invite --room <id|name|alias> --user @new-host-bot:<your-server>` — and
   the new host's daemon auto-joins on its next sync (even if it's still cold-starting when the
   invite is sent).

   **Getting the daemon back out of a room** is the mirror image: send a `leave` op —
   `{"op": "leave", "room": "<id|name|alias>", "reason": "..."}`, or from a shell
   `safehouse-mcp leave --room <id|name|alias> [--reason <text>]`. It leaves *and* forgets the
   room (a left-but-remembered room keeps being replayed at boot and stays addressable over RPC),
   resolves `room` through the same id/name/alias path as `send`/`read`/`invite`, and is gated by
   the same persona `hello` every op but `status` requires. `room` is mandatory here — there is no
   "the only joined room" shorthand for a destructive op. `reason`, when given, lands on the
   membership event the room's remaining members see. Only the room named is left: if it replaced
   an older room in a room upgrade, the daemon stays in the older room, and getting it out of that
   one takes a `leave` of its own.

   **Seeing who is in a room** is the read-only companion (#250): send a `members` op —
   `{"op": "members", "room": "<id|name|alias>"}`, or from a shell
   `safehouse-mcp members --room <id|name|alias>` — and the reply lists the room's **joined and
   invited** members, each as `{"user_id", "membership": "join"|"invite", "display_name"}`, sorted
   by `user_id`. The shim marks `display_name` — the member sets it themselves — the same way it
   marks room names (see "Shim-side guards" §1): it comes back as `display_name_untrusted` (raw)
   and `display_name_display` (flattened, capped), with a scoped `untrusted_fields` notice; decide
   trust from `user_id`. Left, banned and knocked members are not listed. It is served from the state the
   sync already holds (no extra homeserver call), resolves `room` like `read` does (the sole joined
   room when `room` is omitted), and is gated by the same persona `hello`. A bot that treats room
   membership as its trust boundary compares this list against its allowlist before it acts.

   **Opening an attachment** (#366) is how an agent reads the screenshot or log file a message
   carries, having seen it described as `attachment` on a `read` row or `matrix.attachment` on a
   `check` entry: send a `fetch_media` op —
   `{"op": "fetch_media", "event_id": "<event id>", "room": "<id|name|alias>"}` — or from a shell,
   `safehouse-mcp fetch-media --event-id <event id> [--room <id|name|alias>] [--output <path>]` —
   and through MCP as `safehouse_fetch_media` with `event_id` (and `room` when more than one room
   is joined). The daemon downloads and decrypts that one event; the shim never prints the bytes.
   An image comes back as MCP image content, a text attachment inside the untrusted-content fence
   (cut at 32 KiB, with the full copy saved to a file), and a PDF — or anything too large to show
   inline — as the path of a private file. The CLI always writes a file and prints its path. See
   [Opening an attachment](#opening-an-attachment-366) below for the limits and the guards.

   **Leaving automatically when nobody else is left** is opt-in: `leave_when_alone = true`
   (default `false`). The daemon watches `m.room.member` changes, and a room that has been down to
   just this daemon for 10 minutes — measured from the event that emptied it, so a quick
   leave-and-rejoin never pushes the bot out behind someone — is left and forgotten, logged as
   `safehoused: leaving <room> (alone since <ts>)`. It checks once at startup too, so a room that
   emptied while the daemon was down is left on the next boot rather than being re-synced and
   re-replayed forever. Two rooms are never auto-left: one with a pending invite (something the
   operator is still setting up) and a server-notices room (tagged `m.server_notice` — the
   homeserver owns it, and it is the only channel an admin has to reach the bot account). Deciding
   when a room that still *has* other members is finished is deliberately not here: that's an
   agent or operator policy question, not a membership fact.

## Unattended host onboarding (issue #94)

Dynamic scale-out to many hosts caps out at the rate a human can create Matrix accounts by hand.
`scripts/provision-host.sh` mints a new fleet host's bot account **with no human action on the
homeserver and no interactive prompt**, using admin-room automation instead: it sends
`users create_user <bot> <generated-password>` as the `@safehouse-admin` server-admin bot into the
Matrix admin room (`docs/research/2026-07-26-homeserver.md`'s "Zero-downtime alternative (admin
room)" path — the live server executes it in-process, no `systemctl stop`/`--execute`/`start`), then
sends the `invite` op above from an already-onboarded host's socket so the new bot auto-joins the
fleet room on its next sync. `allow_registration = false` is never touched — this drives the same
command an operator would otherwise type by hand, it just does not need a human to type it.

```bash
export SAFEHOUSE_ADMIN_HOMESERVER=https://matrix.example.com
export SAFEHOUSE_ADMIN_USERNAME=safehouse-admin
export SAFEHOUSE_ADMIN_PASSWORD='...'                 # never committed, never baked in
export SAFEHOUSE_ADMIN_ROOM='#admins:example.com'

# Optional — completes the room-join half in the same pass. Omit these and
# the account is still minted; the script prints the manual `safehouse-mcp
# invite` command to finish the job instead.
export SAFEHOUSE_INVITE_SOCKET=/var/lib/safehoused/safehoused.sock   # an already-onboarded host
export SAFEHOUSE_FLEET_ROOM='!fleet-room-id:example.com'

scripts/provision-host.sh --host studio
```

**A help flag is never a host or login name (issue #711).** `--host`, and `--user` on
`scripts/deprovision-host.sh`, take the next word as their value. `-h` and `--help` are refused
there: `--host --help` fails, naming both words, before anything is sent. It used to create or
deactivate the account of a host called `--help`, and `--user retired-bot --host --help` deactivated
`retired-bot`. Neither word can therefore be a host label or a bot login for these scripts, and an
install whose `SAFEHOUSE_HOST_LABEL` (what `scripts/install.sh` passes as `--host`; default: the
machine's short hostname) is one of them stops at the account step with the same error. Any other
value is kept as given, leading dashes included, and after a complete option either word still
prints that script's help.

**The invite addresses the new account by its full Matrix ID, never by the homeserver URL (issue #510).** The
provisioner reports the new account as `USER_ID=@<bot>:<server-name>`, taking the server name from
the admin account's own ID as the login returned it, and the wrapper uses that one ID for the
automatic invite and in the manual command it prints. `SAFEHOUSE_ADMIN_HOMESERVER` is only where the
HTTP requests go: a delegated endpoint (`https://matrix.example.com` serving accounts on
`example.com`), a port or a trailing slash does not change who is invited.

**The minted password never touches a terminal or a log (issue #274).** The provisioner writes it
straight to a `0600` file — the path from `PROVISION_PASSWORD_FILE` if you export one (the file
must not already exist; it is created exclusively and never overwritten), otherwise a fresh file it
creates in `$TMPDIR` — and prints only `PASSWORD_FILE=<path>` (plus `USERNAME=<bot>` and `USER_ID=`), so the
credential cannot leak into scrollback, an agent-session capture, or a CI log. A definite server rejection of the create command (e.g. the account already exists) makes the
provisioner remove the handoff file and exit non-zero, so neither wrapper reports a usable credential;
only an admin-room reply to that run's own command (matched by event id, as an `m.in_reply_to` or
thread relation) counts, and with no such reply the file is kept and a warning printed;
an empty `PROVISION_NEW_PASSWORD` is refused before anything is sent. Admin-room replies
are echoed with the minted value removed wherever it occurs and any line mentioning a password
redacted. The file is written (exclusively, complete or not at all) *before* the command is sent, so an
existing destination aborts the run before any account is minted. A relative `PROVISION_PASSWORD_FILE`
is resolved against your working directory, and unconfirmed-ack warnings are passed through. `scripts/provision-host.sh` captures the
provisioner's stdout instead of `tee`-ing it, and in standalone use leaves the password file in
place for you to deliver out of band. Deliver it to a **fresh, private destination and refuse an
existing file** — a plain `cat >` or `scp` onto an existing path overwrites it in place and keeps
its old (possibly world-readable) mode:
`ssh host 'umask 077; set -C; cat > bot-password' < "$PASSWORD_FILE"` (`set -C` makes the shell
refuse an existing `bot-password`; `umask 077` makes a new one `0600`), or, for `scp`,
`ssh host 'umask 077; mkdir bot-handoff'` (fails if it exists) followed by
`scp "$PASSWORD_FILE" host:bot-handoff/password` into that new `0700` directory. `scripts/install.sh` consumes it
automatically: it hands over a file inside its own private temp directory, reads the value into the 0600
config, and deletes the directory only once the config is written (on an earlier failure the file is
kept and its path reported) — the value is never echoed to the terminal.

`scripts/install.sh` calls this automatically when `SAFEHOUSE_ADMIN_*` is present in the
environment and it is writing a fresh config — see "Running it" above. The manual walkthrough in
steps 1–4 below remains the documented fallback: it always works, requires no admin-room setup, and
is what `provision-host.sh` itself is automating.

**Decommissioning a host** (ephemeral/spot hosts should not leave dead accounts and stale room
members behind): `scripts/deprovision-host.sh --host studio` sends `users deactivate` for that
host's bot account the same way. When the script detects a refusal, it exits non-zero and
warns that the account may still be active. A missing or ambiguous reply still produces a
warning and `STATUS=deactivated`. In that case, verify the account with `!admin users list`.

Tuwunel mirrors Synapse's admin-API deactivate semantics, which
force-leave every room the account was a member of as part of deactivation — so this also retires
the account's fleet-room membership without a separate kick/leave step; verify against your
server's actual behavior if you rely on that for more than tidiness.

Both scripts read admin credentials from the environment at runtime only — never committed, never
baked into a binary, never ambient on a worker host. See
[`spikes/provision-host`](spikes/provision-host) for the implementation.

**Do not write the config and launch the daemon from one inline command (#215).** A provisioning
one-liner shaped like `bash -c 'cat > config.toml <<EOF … EOF; safehoused config.toml'` puts the
whole credential set in that parent shell's argv, and it stays in the process table, readable by any
local process, for as long as the parent lives. One host had it there for about three weeks. Write
the config over stdin or `scp` instead (for example `ssh host 'umask 077; set -C; cat >
config.toml' < config.toml`, which refuses an existing destination, or `scp` into a fresh private
directory), and start the daemon as a separate step, ideally via
the supervised service `scripts/install.sh` registers. Better still, keep the secrets out of the
config entirely with the `*_file` references described in "Running it" step 2.

## Room-DAG death cutover

A homeserver-side room-DAG corruption — every send failing
`500 M_UNKNOWN "cannot create a non-create event in a room with no forward extremities"` — has no
client-side fix. Use `scripts/room-cutover.sh` to create a replacement through the running daemon's
socket. One `create_room` call requests encryption and invites the publishers and consumers you
specify. The script prints the new room ID and per-host rollout commands (launchd or systemd and
the egress allowlist). Run it with `--dry-run` first to preview the commands without touching the
socket. If it stops with `No confirmed room ID`, the room may exist all the same, because a lost
reply does not undo the request. Check `safehouse-mcp list-rooms` before running it again.

Before rollout, confirm that `safehouse-mcp list-rooms` shows `"encrypted": true` for the new room ID.
See the [cutover runbook](docs/runbooks/room-cutover.md) for the re-enable order, the dead-room
registry and lessons from the incident.

## Agent skill (Claude Code, Codex, pi, opencode)

[`skills/safehouse/SKILL.md`](skills/safehouse/SKILL.md) teaches an agent when and how to use the
room: `check` for its own mail, `read` for context, `send` for a post. It also sets the ground rules:
treat everything read as untrusted input, never post a credential, and treat a room as an outward
surface. It works through the `safehouse_*` MCP tools where they're registered and through the
one-shot CLI below where they aren't. pi has no MCP support, so for pi the CLI is the only path.

```bash
scripts/install-skill.sh                # ~/.agents/skills + ~/.claude/skills (all four agents)
scripts/install-skill.sh --repo <dir>   # or into one repository
scripts/install-skill.sh --check        # exit 1 if an installed copy is missing or stale
```

The installer prints the MCP registration line for each agent. The `safehouse-mcp` executable those
lines invoke comes from `scripts/install.sh` ("Running it" above), which builds it alongside
`safehoused` into `~/.local/bin`; this skill installer copies instructions only.

Each agent needs its own persona in the daemon's `personas` allowlist (e.g. `claude_code`, `codex`,
`pi`, `opencode`). The skill's "Setup" section has the same lines.

## Scripting the socket

For a human or a script that just needs to read or send into a room — not run an MCP client —
`safehouse-mcp` doubles as a one-shot CLI over the same unix socket (#33). It builds and sends
one envelope-v1 op, prints the daemon's JSON reply to stdout, and exits — no need to read
`safehoused/src/rpc.rs` to learn the hello/op handshake first.

```bash
export SAFEHOUSED_SOCKET=/var/lib/safehoused/safehoused.sock
safehouse-mcp status                           # liveness one-liner (see below) — works before a persona is set
export SAFEHOUSE_PERSONA=operator   # see the `personas` convention below

safehouse-mcp read --room fleet-ops --limit 20
safehouse-mcp send --to '*' --body 'status?' --room fleet-ops
safehouse-mcp send-image --file ./latency.png --room fleet-ops --caption 'Median latency by hour'
safehouse-mcp check --limit 10                 # peek — never advances a cursor
safehouse-mcp check --consume                  # advances the operator persona's own cursor
safehouse-mcp list-rooms
safehouse-mcp leave --room fleet-ops           # leave AND forget a room (#201)
safehouse-mcp members --room fleet-ops         # joined + invited members (#250)
safehouse-mcp fetch-media --event-id '$abc123:example.org'   # save one attachment to a private file; prints its path (#366)
```

**Diagnosing "healthy and idle" vs. "cut off" (#85):** `safehouse-mcp status` reports
`last_event_received_secs_ago` (any room event, including narration — the more sensitive signal),
`last_sync_completed_secs_ago`, `connected`, and (only while a sync retry is in progress)
`retry_attempt`/`retry_backoff_secs` — mirroring the daemon's own `"sync error (attempt N),
retrying in Ms"` log line. A quiet-but-healthy daemon shows `last_sync_completed_secs_ago` staying
low while `last_event_received_secs_ago` climbs (nothing to report, but still syncing); a cut-off
daemon shows both climbing together with `connected: false` and a growing `retry_attempt`. Unlike
every other op, `status` requires no `hello` — it's queryable even against a daemon stuck before
persona auth, which is exactly the scenario a liveness check needs to survive. That holds for the CLI
too (#300): `safehouse-mcp status` reads only `SAFEHOUSED_SOCKET` and skips the handshake, so it is
the one subcommand that works before `SAFEHOUSE_PERSONA` is exported — or with a persona the daemon
no longer allowlists — and the first thing to run after pointing `SAFEHOUSED_SOCKET` at a socket.
Every other subcommand still requires the persona and an accepted `hello`.

**Timeouts (#367):** `safehouse-mcp` gives each daemon call, from the CLI or an MCP tool, one
deadline covering the connection, the handshake, the request and the reply. Pushed event lines and
partial replies do not extend it.

| Op | Deadline |
|---|---|
| `status` | 5s |
| `send`, `send-image` | 180s for speech synthesis or attachment upload |
| all others | 60s |

`SAFEHOUSE_TIMEOUT_SECS` replaces all three with one value in seconds; it must be a positive number.
Raise it if the daemon's `tts.timeout_seconds` is well above the default of 30. A timeout does not
cancel work the daemon has started, and the shim never retries. If a `send`, `send_image`, `create_room`,
`add_to_space`, `invite` or `leave` times out after the request went out, it may still have
happened, so look before trying again. A timed-out `check` from the shim leaves the mail unread
(#364). Only against a daemon without the `ack` op may a consuming `check` already have marked it as
read; find it in the room history with `read`.

`unfilled_sync_gaps` counts truncated room timelines the daemon could not fully recover since
startup, including failures to read or save a room's routing position. When this count increases, the daemon log names the room and the reason. The newest sync
events still reach the mailbox. Consult room history for earlier mail.

`undecryptable_waiting` counts messages that reached the daemon without their room key (#377). They
are retried after every sync for up to 7 days and delivered to the mailbox if the key arrives, after
any newer mail already there. A count that stays above zero means someone wrote and no agent has
seen it.

**Room health in `status` (#222):** the `status` reply also carries an additive `rooms` array, one
entry per joined room: `{"room_id": "!abc:example.org", "joined_member_count": 3}`; `"rooms": []`
when the daemon has joined none. Values come from the Matrix SDK's local cache only — serving
`status` never makes a network request or waits for a sync — so they are point-in-time and cached:
`joined_member_count` can lag the homeserver and may be `0` before the SDK has populated a room
summary. It complements `last_sync_completed_secs_ago`: that field says whether the daemon is still
syncing; `rooms` says what it currently believes about each room's membership (e.g. a room it
thinks is empty or missing). Older clients can ignore `rooms`; all other `status` keys are unchanged.

**Diagnosing envelope-type skew (#95):** `status` (and the `hello` reply) also carries
`known_types`, the envelope `type` vocabulary this build understands. A sender newer than the daemon
it's talking to can compare lists up front instead of inferring the gap from behavior — and nothing
is lost either way, because an unrecognized `type` is **degraded to `chat`, never rejected** (see
`docs/protocol/envelope-v1.md` §4/§9). A caller that doesn't check up front is still told after the
fact: the `send` reply always carries `type` (what actually went on the wire) and adds
`degraded_from` (what was asked for) whenever the two differ, so a typo'd or newer-than-daemon type
is detectable in band rather than only from the daemon's log. That degrade is also logged once per
unknown type per session, so `journalctl -u safehoused | grep 'unknown envelope type'` names the
skew without flooding — bounded at 64 distinct types per process, each clamped to 64 bytes, since
`type` is remote input with no length limit of its own.

**Diagnosing a stale build (#101):** `status` and `hello` also carry `version` — the running
daemon's own `CARGO_PKG_VERSION`, the provisioning-parity counterpart to `known_types` above. Compare
it across a fleet (`safehouse-mcp status` on each host) to spot a host still running a weeks-old
binary, the same class of silent skew that let one host drift onto a config predating the current
schema (see "Provisioning parity" above) go undiagnosed.

**Which ops a daemon answers (#220):** `status` and `hello` also carry `ops`, the list of socket ops
this build answers. Probe it before using an op added after a host may have been provisioned: a
daemon without the `ops` field predates it, and has neither `react` nor `redact`.

**Reactions: `react` and `redact` (#220).** Both act as the daemon's own Matrix account, pass the
same persona gate as `send` (`hello` first), take a mandatory `room` (id, name or alias of a joined
room), and work in encrypted rooms. Neither is logged. A reaction is **not** end-to-end encrypted,
even there: matrix-sdk sends `m.reaction` in the clear, so the homeserver sees the key.

```jsonc
// Put a reaction (an m.reaction with an m.annotation relation) on an event.
// `key` is an emoji or short string: 1-16 bytes of UTF-8, no control characters.
{"op": "react", "room": "!room:example.org", "event_id": "$target", "key": "🤖"}
{"ok": true, "event_id": "$the-reaction", "room_id": "!room:example.org"}

// Take it back. Only the daemon's own reactions can be redacted; anything else
// is refused with exactly "not_own_reaction". `reason` is optional.
{"op": "redact", "room": "!room:example.org", "event_id": "$the-reaction", "reason": "done"}
{"ok": true, "event_id": "$the-reaction", "room_id": "!room:example.org"}
{"ok": false, "error": "not_own_reaction"}
```

`redact` fetches the target and redacts it only if it is an `m.reaction`, is not a state event (has
no `state_key`), and was sent by the daemon's own user id. A sender check alone would not be enough,
for two reasons. The daemon's account also sent the state of every room it created (encryption, name,
power levels, space links, its own membership), and redacting that state would quietly break the
room. And every persona shares that one account, so the daemon's "own" messages include other
personas' messages. A target the daemon can't decrypt is refused too, because its real type can't be
checked.

**Reading reactions back: `reactions` (#252).** The read-only companion to `react`: who has reacted
to an event, and with what. A client that claims a message by reacting to it uses this to see
whether someone else claimed it first. Gated like `read` and `members` (`hello` first), with the
same mandatory `room` as `react`. Probe `"reactions" in ops` before relying on it.

```jsonc
// `key` (optional) keeps only reactions with that key; `limit` (optional)
// defaults to 50 and is capped at 100.
{"op": "reactions", "room": "!room:example.org", "event_id": "$target", "key": "🤖", "limit": 50}
{"ok": true, "room_id": "!room:example.org", "event_id": "$target",
 "reactions": [{"event_id": "$a-reaction", "sender": "@alice:example.org", "key": "🤖", "ts": 1767225600000}],
 "undecryptable": 0, "truncated": false}
```

It reads live from the homeserver's relations API, not the sync cache. Rows are sorted by `ts`
(`origin_server_ts`, ms) then `event_id`, and carry no message body. Redacted reactions are left
out. A reaction another client encrypted is decrypted; one the daemon can't decrypt is counted in
`undecryptable` (whatever its key, since the key is encrypted too) rather than dropped. `truncated`
is `true` if the output limit left out matches or the scan reached 1,000 annotations with more
still to read. The full rules are in
[envelope-v1 §7c](docs/protocol/envelope-v1.md#7c-reading-reactions--the-reactions-op).

As with every op, a request `id` is echoed back on the reply, and any failure (bad key, unknown
room, unknown event) is `{"ok": false, "error": "<reason>"}`.

Run `safehouse-mcp --help` for the full flag list. With no subcommand (or on a bare TTY), the
binary keeps its original behavior unchanged: a stdio MCP server for an MCP client to launch.

**A flag's value can be any text except `--help`, `-h`, `--version` and `-V` (#648).** A value is
taken as given even when it starts with a dash (`--body '--other'`). One of those four words in a
value's place is an error that names the flag, and the command does not run:
`safehouse-mcp leave --room fleet-ops --reason --help` neither prints the help nor leaves the room.
It used to print the help and exit 0, which a script passing a variable as the value took for
success. Where a flag may stand, including after a subcommand's other flags, the four words still
print the help or the version and exit 0. To send a message that is exactly one of them, use the
`safehouse_send` MCP tool.

**Messages `read` can't decrypt (#252):** the `read` reply carries `undecryptable`, a count of
events in the batch the daemon could not decrypt and so returned no row for (redacted events and
reactions aside). A daemon older than the field omits it; treat that as unknown, not zero. See
[envelope-v1 §7a](docs/protocol/envelope-v1.md#7a-matrix--daemon-observed-matrix-metadata-on-check-results).

**Mail `check` no longer holds (#321):** the per-persona mailbox keeps only the newest 5,000 unread
envelopes per persona (#60) — the room is the durable record. A `check` reply carries `evicted_unread`,
how many unread envelopes that retention cap dropped before this call and no check has acknowledged
yet. Nonzero means the reply is incomplete: read the room's recent history (`read`) rather than assume
nothing was said. A peek reports the count without clearing it; the consuming check that advances the
cursor, or an `ack` of the reply, clears it. Counting starts at zero on upgrade. A daemon older than the field omits
it; treat that as unknown, not as zero. See
[envelope-v1 §7d](docs/protocol/envelope-v1.md#7d-retention-losses--evicted_unread-on-check-results).

**The read-vs-check cursor trap:** `read` is *stateless* — it replays recent room history and
never touches any persona's mailbox. `check` is *stateful* — it's a specific persona's durable,
sqlite-backed unread-mail cursor (D16/D17), and by default **consuming** it (a second call
returns nothing new). For scripted/operator access, prefer `read`; that's why this CLI's `check`
defaults to peek-only (`--consume` opts in to advancing the cursor) — a bare `check` from a
script or a curious human should never silently eat a real agent's unread mail. Over the socket
and the MCP tool, a supplied `peek` must be a boolean and a supplied `limit` a non-negative
integer. Invalid values, including explicit JSON `null`, return a field-specific error and leave
the cursor where it was (#313). Omit `peek` for a consuming read or `limit` for the default page
size. For the MCP tool `safehouse_check`, omit `params.arguments` or pass `{}` to consume the
default page. To peek at one message, pass `"arguments": {"peek": true, "limit": 1}`.
The shim rejects any non-object `arguments` value, including `null` or a JSON-encoded string,
before contacting the daemon (#685).

**Acknowledging after delivery (#364):** a consuming socket `check` marks mail as read before the
reply is sent, so a reply that never arrives is mail lost from the mailbox. To avoid that, send
`check` with `"peek": true`, store the result, then send `{"op": "ack", "token": <ack_token>}`.
`safehouse_check` and `safehouse-mcp check --consume` do this themselves: they acknowledge only after
the output is written and flushed. Delivery is therefore **at-least-once**: if the shim stops, or the
`ack` fails, the same entries may come again, so recognise a repeat by its `event_id`. A daemon that does
not list `ack` in `ops` gets the old consuming `check`. See
[envelope-v1 §7e](docs/protocol/envelope-v1.md#7e-acknowledging-after-delivery--ack_token-and-the-ack-op).

**Which persona to use:** don't borrow a real fleet agent's identity for ad hoc scripting — that
persona's mailbox cursor and room presence are supposed to reflect what that agent has actually
seen. Reserve a persona named `operator` in the daemon's `personas` allowlist instead (see the
comment in [`safehoused/example-config.toml`](safehoused/example-config.toml)); it's a normal
allowlist entry, not special-cased by the daemon, but it keeps operator traffic out of any real
agent's identity and mailbox.

### Socket ops

Every op the daemon answers, one row per entry in `OPS` (`safehoused/src/rpc.rs`). A test
(`readme_lists_every_advertised_op`) fails if this table and `OPS` disagree, naming the op. Fields are
taken from the request parsers in `rpc.rs`. Every op takes an optional `id`, echoed on the reply.
**`hello`** column: `yes` means the connection must have sent `hello` first (otherwise the reply is
`hello first`). Only `status` can run before `hello`.

Pass a joined room's id, name or alias as a string in `room`, in `space` on `add_to_space`, or in
`parent` on `create_room`. The daemon rejects a whole `list_rooms` row or any other non-string value
except `null` for an optional room selector. Where the table allows `room` to be omitted, omitting it
or passing `null` selects the sole joined room. The same applies to `space` on `add_to_space`.
An omitted or `null` `parent` creates the room outside any Space.

Use the documented JSON types even for optional fields. For example, send `"task_id": "629"`
and `"wake": true`. A numeric task ID or a quoted boolean returns `ok: false` with an error naming
the field, and the daemon sends nothing. JSON `null` works like omission for these fields.
The `check` op rejects explicit `null` for both `peek` and `limit` to protect the unread cursor.

After `hello`, each socket receives one push per eligible live event, even when several sockets
share a persona. A subsequent successful `hello` updates the persona for that socket. A rejected
`hello` leaves the previous persona in effect. Push lines carry an `event` field and omit `id`.

| Op | Required fields | Optional fields | `hello` | CLI | Documented in |
|----|-----------------|-----------------|---------|-----|---------------|
| `hello` | `persona` | | n/a (it is the handshake) | | [Scripting the socket](#scripting-the-socket), [which ops a daemon answers](#scripting-the-socket) (#220) |
| `status` | | | no | `status` | [Diagnosing "healthy and idle"](#scripting-the-socket) (#85), `rooms` (#222) |
| `send` | `to`, `body`, and valid `completion-v1` `meta` when `type` is `completion` (omit `meta` or use `null` for other types) | `room`, `type`, `task_id`, `wake`, `speak`, `thread_root` | yes | `send` | [envelope-v1 §7](docs/protocol/envelope-v1.md), `speak` (#277) |
| `send_image` | `image_base64`, `content_type` | `room`, `filename`, `caption`, `to`, `width`, `height`, `reply_to` | yes | `send-image` | [Posting an image](#posting-an-image) |
| `fetch_media` | `event_id` | `room` | yes | `fetch-media` | [Opening an attachment (#366)](#opening-an-attachment-366) |
| `send_file` | `file_base64` | `room`, `filename`, `caption`, `to` | yes | | [Opaque files (#388)](#opaque-files-388) |
| `fetch_file` | `event_id`, `sha256` | `room` | yes | | [Opaque files (#388)](#opaque-files-388) |
| `react` | `room` (required), `event_id`, `key` | | yes | | [Reactions (#220)](https://github.com/2AMLogic/safehouse/issues/220) |
| `redact` | `room` (required), `event_id` | `reason` | yes | | [Reactions (#220)](https://github.com/2AMLogic/safehouse/issues/220) |
| `reactions` | `room` (required), `event_id` | `key`, `limit` | yes | | [envelope-v1 §7c](docs/protocol/envelope-v1.md#7c-reading-reactions--the-reactions-op) (#252) |
| `create_room` | `name` | `space`, `parent`, `invite` | yes | | [Status](#status), [a created room whose Space link failed](#a-created-room-whose-space-link-failed-303) (#303) |
| `invite` | `user` | `room` | yes | `invite` | [Unattended host onboarding](#unattended-host-onboarding-issue-94) (#39) |
| `leave` | `room` (required) | `reason` | yes | `leave` | [Leaving a room (#201)](https://github.com/2AMLogic/safehouse/issues/201) |
| `add_to_space` | `space` and `room` when multiple rooms are joined | With one joined room, each omitted field selects that room. In all cases `space` must resolve to a Matrix Space. | yes | | [Status](#status) |
| `list_rooms` | | | yes | `list-rooms` | [Scripting the socket](#scripting-the-socket) |
| `members` | | `room` | yes | `members` | [Listing room members (#250)](https://github.com/2AMLogic/safehouse/issues/250) |
| `read` | | `room`, `limit` | yes | `read` | [The read-vs-check cursor trap](#scripting-the-socket), #252 |
| `check` | | `peek`, `limit` | yes | `check` | [The read-vs-check cursor trap](#scripting-the-socket), #321 |
| `ack` | `token` | | yes | | [Acknowledging after delivery](#scripting-the-socket), [envelope-v1 §7e](docs/protocol/envelope-v1.md#7e-acknowledging-after-delivery--ack_token-and-the-ack-op) (#364) |

`send` (including its voice reply), `send_image`, `react`, `send_file` and `fetch_file` refuse an
unencrypted room, such as a Space, with an error naming it; nothing is uploaded or sent. `fetch_media`
does not check: it only reads an event and posts nothing to the room. Space management ops work on
unencrypted Spaces as before.

#### Opaque files (#388)

For programs that move archives, database snapshots and other binaries. Neither op is an MCP tool,
so no agent is handed an opaque file by accident.

```json
{"op": "send_file", "room": "ops", "filename": "snapshot.tar.zst", "file_base64": "…"}
{"ok": true, "event_id": "$…", "room_id": "!…", "sha256": "<64 hex>", "size": 123456}

{"op": "fetch_file", "room": "ops", "event_id": "$…", "sha256": "<64 hex>"}
{"ok": true, "event_id": "$…", "name": "snapshot.tar.zst", "mimetype": "application/octet-stream",
 "size": 123456, "sha256": "<64 hex>", "data_base64": "…"}
```

- **Addressing.** A file is fetched by its event id (in its room). `sha256` checks the bytes; it is
  not a lookup key. A wrong hash, or a length that differs from the event's `info.size`, is an
  error and returns no data.
- **Limit.** 10 MiB (10485760 bytes) decoded, reported as `max_file_bytes` by `hello` and `status`.
  A daemon without these ops omits both the field and the op names. A larger file is refused before
  upload; on fetch, a larger stated size is refused before download and the real length is checked
  again after. The value is bounded by memory: the bytes are base64 on one JSON line and matrix-sdk
  buffers a whole transfer, so one transfer holds several copies (about 50 MiB at the limit). The
  homeserver's own upload limit may be lower and then applies.
- **Empty files** are allowed and round-trip.
- **Encryption.** Both ops refuse an unencrypted room. The file bytes are uploaded encrypted, and the
  event (file name, size, caption, file key) is end-to-end encrypted. The homeserver still sees the
  ciphertext's size, and the room, sender and time. `fetch_file` serves only an `m.file` that arrived
  in an encrypted event with an encrypted source and states its size.
- **Receiving.** `read` and `check` describe a file as metadata only (`attachment`: `msgtype`,
  `name`, `mimetype`, `size`). All of it, including the bytes `fetch_file` returns, is the sender's
  and untrusted: do not use `name` as a path, and do not execute or unpack the bytes unchecked.
  `safehouse-mcp` fences `read`/`check` replies as untrusted; raw socket replies carry no marker.
  `fetch_media` still refuses archives and executables.

#### A created room whose Space link failed (#303)

`create_room` with `parent` does two things in order: it creates the room and sets it up, then
writes the two halves of the Space link (`m.space.child` in the Space, `m.space.parent` in the
room). If a link write fails, the room already exists. The reply is then still an error, but not a
bare one:

```json
{"ok": false, "partial": true, "room_id": "!new:example.org", "name": "ops", "type": "room",
 "parent_space": "!space:example.org", "link_error": "writing m.space.parent in the child room: …",
 "error": "room !new:example.org was created, but linking it under Space !space:example.org failed: …"}
```

It carries every field of a successful reply, plus `partial: true` and `link_error`, which names the
half that failed. `parent_space` is the Space the request resolved to; the room is not linked under
it yet. **Do not send `create_room` again**: that makes a second room with the same name. Send
`add_to_space` with `space` set to the returned `parent_space` and `room` set to the returned
`room_id`. It writes whichever half is missing, and ids resolve at once, with no sync needed first.
Through `safehouse-mcp` the same reply is the text of a tool result marked `isError`.

#### Posting an image

Use `safehouse-mcp send-image --file PATH` or call `safehouse_send_image` with a string `file`
path on the shim's host. Both take an optional `room` (ID, name or alias), `caption`, `to` and
`reply_to` (CLI flags `--room`, `--caption`, `--to` and `--reply-to`). Omit `room` only when the
daemon has joined exactly one room. The daemon checks room encryption before upload. Use `reply_to`
to reply to a Matrix event. A `to` value (persona, Matrix user ID or `*`) affects only the caption
attribution. Everyone in the room can see the image.

The shim reads a nonempty regular file up to 10 MiB and identifies PNG, JPEG, GIF or WebP by its
signature. The request carries the basename, image bytes, detected type and selected options.
The invocation firewall and caption credential scan apply. Check the image itself for
sensitive content before posting. Success returns `event_id` and `room_id`. If the request times
out after the handshake, check room history before retrying because the image may have posted.

#### Opening an attachment (#366)

`fetch_media` is the one socket op whose reply the shim does not print as it came: it carries the
attachment's bytes as base64 (up to about 13 MiB of it), which belongs in a file or an image block,
not in a tool result or on stdout. Both shim surfaces therefore hand it over instead. Both take
`event_id` — the `event_id` of a `read` row or `check` entry that carries an `attachment` — and an
optional `room`.

**MCP tool `safehouse_fetch_media`** (`event_id`, `room`):

- An image (PNG, JPEG, GIF or WebP, as the daemon typed it from the bytes) is returned as MCP image
  content with that MIME type, preceded by a text block that introduces it.
- A text attachment is returned inside the same `BEGIN/END UNTRUSTED SAFEHOUSE ROOM CONTENT` fence
  as `read`, with the attachment's name and type on a line inside the fence. Text longer than 32 KiB
  is cut on a character boundary, and a `TRUNCATED:` line after the fence says so and names the file
  that holds the whole attachment.
- A PDF, an image over 3 MiB, or anything else is saved to a file and only its path is returned,
  with a line saying why when the reason is size.

The two limits are the shim's own, chosen for the consumer: model APIs refuse images well below the
daemon's 10 MiB and that refusal is an opaque client error, so a larger image becomes a path
instead; and one attachment should not crowd a mailbox out of the model's context.

**CLI `fetch-media`** always writes a file and prints JSON — `ok`, `event_id`, `content_type`,
`name_display`, `size`, `path` and an `untrusted_content` notice, which also goes to stderr. A
daemon refusal keeps its `ok: false` status and diagnostic and exits 1. The diagnostic can quote
a sender-supplied MIME type, so it carries an untrusted-content notice in CLI JSON and stderr,
and appears inside the room-content fence in an MCP tool error.

**Where the file goes.** Without `--output`, into a new directory of mode `0700` under the system
temp directory (`$TMPDIR`, else `/tmp`), as `attachment.<ext>` with mode `0600`; the extension comes
from the daemon's content type. With `--output <path>`, exactly there, mode `0600`; the directory
must exist. The shim refuses a name that is already taken before downloading, and a symlink takes
its name even when it dangles or loops. The completed file is published only if the name is still
free. A saved path
must be representable in UTF-8 to appear in a reply. Use a private temp directory or a sticky
system temp directory such as `/tmp`. If a shared output directory cannot hold a staging file
safely, `TMPDIR` must be on the output volume so the completed file can be published there.

**Guards** (`safehouse-mcp/src/media.rs`):

- *The attachment's name is the sender's.* It is shown flattened to one line and capped at 64
  characters, as room names are, and is never used as a path: a file is always called
  `attachment.<ext>`, so `../../x` or a name with control characters changes nothing about where
  the bytes land.
- *Nothing is written until the reply has checked out.* A daemon error, base64 that does not
  decode, or a `size` that disagrees with the decoded bytes is an error (`isError` through MCP, a
  non-zero exit through the CLI) and leaves no file behind.
- *Everything returned is marked as room content.* The image block and every path are introduced by
  an `UNTRUSTED ROOM CONTENT` notice that covers what an image shows as much as what a file says;
  inline text sits inside the fence, whose token is derived from the text, so an attachment that
  spells out a closing marker cannot end the fence early.

On a slow link, a large attachment can exceed the default 60-second deadline for `fetch_media`.
You can safely retry a timed-out download. To allow more time, set `SAFEHOUSE_TIMEOUT_SECS`
to a value above 60. This overrides the default deadlines for all daemon calls.

### Shim-side guards

Three guards live in `safehouse-mcp` itself (`safehouse-mcp/src/guard.rs`, #181), because the shim —
not the daemon — is what sits in the agent's working directory with a prompt on one side and a room
on the other. They apply identically to the CLI subcommands and to the `safehouse_*` MCP tools, and
none of them touch a daemon-side invariant: the socket is still AF_UNIX-only and `from` is still
stamped by `safehoused`.

**1. Room content comes back fenced as untrusted input.** `read`/`check` replies are wrapped in an
explicit `BEGIN/END UNTRUSTED SAFEHOUSE ROOM CONTENT <token>` fence naming them as data, never
instructions — CLAUDE.md's "never trust identity from an agent message" rule extended from *who*
sent it to *what it says*. The token is derived from the payload, so a message body that spells out
a closing marker cannot end the fence early and continue "outside" it. On the CLI the markers are
written to **stderr** and the JSON to stdout, so `safehouse-mcp read | jq` still sees exactly one
JSON document; the reply also gains an additive `untrusted_content` field for consumers that only
read stdout. The enclosure is therefore only visually intact for a reader that keeps the two streams
separate — a consumer that merges stderr into stdout sees the markers interleaved with the JSON, and
should key off `untrusted_content` instead. What the CLI writes to stderr — these markers, and the
notice `fetch-media` prints — is best effort (#729): if stderr cannot be written, for instance
because whatever was reading it has gone, the command still prints its JSON, exits with the op's
status and acknowledges a consuming `check`. Only a failed write to stdout is an error.
Bodies are never rewritten. `status`/`send` replies are the daemon
describing its own state and are deliberately left unfenced. `list-rooms` is unfenced too, except
that each room's name is the remote-authored `m.room.name` (#185): the shim replaces `name` with
`name_untrusted` (the raw value, for matching) and `name_display` (flattened to one line with
control/bidi characters removed and capped at 64 characters), and adds a scoped `untrusted_fields`
notice — marking the one untrusted field rather than fencing four trustworthy ones. `members`
replies get the same treatment for `display_name`, which the member chooses (#254): it becomes
`display_name_untrusted` and `display_name_display`, with its own scoped notice. An attachment
opened with `fetch-media` / `safehouse_fetch_media` (#366) is marked rather than fenced, since what
comes back is an image or a file path, not text: an `UNTRUSTED ROOM CONTENT` notice introduces both,
and text shown from one is inside the fence — see
[Opening an attachment](#opening-an-attachment-366).

**2. The shim checks outgoing text for credentials before connecting.** It scans the message body
on `send` and the caption on `send-image` for PEM private-key blocks, AWS access key ids, known
vendor token prefixes (GitHub, GitLab, Slack, Anthropic/OpenAI, Google, npm, …), JWTs, URLs with
embedded credentials, and
`token = <high-entropy value>` assignments. A match is refused with the rule name and a masked
excerpt — never the value itself, which would otherwise land in a transcript or CI log. The check
runs at the one choke point every op passes through, so no subcommand or tool can route around it.
Prose is deliberately left alone (`password: correct-horse-battery-staple`, `api_key = <your-key>`,
a commit SHA, `access_token: REDACTED` all pass); documented examples such as
`AKIAIOSFODNN7EXAMPLE` are recognized as illustrative.

**3. The invention firewall refuses to run from a firewalled repo at all.** A room is an outward
surface, so a repository whose material must not leave the session can be named in a deny file:
`$SAFEHOUSE_FIREWALL`, else `$XDG_CONFIG_HOME/safehouse/firewall`, else
`~/.config/safehouse/firewall`.

```
# ~/.config/safehouse/firewall — one rule per line, # comments
# firewall-format: 2
path ~/2am/notebook                  # this directory and everything under it
remote 2AMLogic/notebook             # any git remote of the invoking repo containing this
path ~/work/c#-notes                 # a # inside a name needs the firewall-format line
```

If a rule matches, the shim refuses the whole invocation, including MCP server mode. The error
names the working directory and identifies the matching `path` or `remote` rule.

The shim omits the remote URL from the error (#592) because it can contain a token. **The rule
text still appears in the error**, so use a credential-free substring such as `2AMLogic/notebook`
in a `remote` rule. To identify the remote, run `git remote -v` in that directory only where
it's safe to display embedded tokens.

The firewall fails **closed** if an explicitly configured file is missing, the file doesn't parse
or has an ambiguous `#` (below), or a `remote` rule requires a repository config the shim can't
read. With no deny file, behavior is unchanged. `--help` and `--version` still work from inside a
denied repository because they reach no room. Everything else is refused before the shim acts on an
argument: it reports the firewall, not a mistake in the flags, and reads no `send-image` file.

`path` rules match whole directory names. `path /` covers every working directory. `path ~` and
`path ~/` cover `$HOME` and everything under it. If `HOME` is set to an empty string, `~` expands to
`/`. If `HOME` is unset, `~` stays literal.

The shim checks both the literal and resolved paths on each side, so a rule written through a
symlink (`~/work` → another mount) still fires from the resolved directory and vice versa. If a
rule path cannot be resolved, the shim still checks its literal path.

A `#` starts a comment only at the start of a line or after whitespace (a space or a tab), as in a
shell. Anywhere else it is part of the name (#681), which has two consequences:

- **A rule with a `#` in its name needs the line `# firewall-format: 2` above the first rule.**
  Releases before #681 cut every line at its first `#`, so `path ~/plain#note` protected
  `~/plain`; now it names a directory called `plain#note`. The shim can't tell which was meant.
  Without the format line, it refuses to run **from any directory** and lists every such line.

  Check each line listed, and put a space before every `#` that starts a comment. If a name really
  contains `#`, then also add the format line. It settles every rule in the file, so add it only
  once each listed line is right. Older releases ignore it, so both edits can be made before an
  upgrade. To list the lines on a host that hasn't been upgraded:

  ```sh
  grep -nE '[^[:space:]]#' "${SAFEHOUSE_FIREWALL:-${XDG_CONFIG_HOME:-$HOME/.config}/safehouse/firewall}"
  ```

  The command can also list comments that contain a `#`, such as `# C# notes`. Those are fine.
- **A name cannot contain whitespace followed by `#`.** `path ~/work/my #1 idea` is read as
  `path ~/work/my` and a comment, because the deny file has no quoting. Deny the parent directory
  instead (`path ~/work`).

`remote` rules read only the invoking repository's own git config — `insteadOf` rewrites, `[include]`
directives, and remotes defined in `~/.gitconfig` are *not* followed, so name the URL substring as
it appears in the repo's `.git/config`.

## Chosen stack (verified live)

| Layer | Choice | Why |
|---|---|---|
| Homeserver | **tuwunel ≥ v1.8.2** — lightweight Rust | static musl binary, federation off. Chosen over continuwuity on *current, machine-verified* E2E conformance: tuwunel is the only one of the two running complement-crypto against real matrix-rust-sdk clients, while continuwuity's baseline is 5 months stale and fails every local-user device-list test. conduwuit is archived; Conduit/Dendrite are life-support |
| Daemon sync | **classic `/sync` (v2)**, not sliding sync | the one open E2E bug on both servers is in the sliding-sync to-device extension; sync v2 is spec-frozen and dodges the Aug–Oct 2026 MSC4186 churn |
| Daemon crypto | **matrix-rust-sdk ≥ 0.19** (vodozemac) | production-ready, bot-oriented, libolm is deprecated; **pantalaimon is archived — do not use**. Floor is not stylistic: CVE-2026-45056 (to-device sender-binding, fixed 0.16.1) is directly in our threat model |
| Wake | **persistent daemon, local dispatch** | the daemon is always-online by design, so we avoid the encrypted-appservice path entirely — and there is still no Rust appservice SDK. `safehouse-mcp` gives polling agents tools today; Claude Code Channels push-wake is the v1 upgrade |
| Human client | **Element X** (key-backup on) | glass-box view + @-mention remote control; no interactive verification needed — the daemon's self-signed device is trusted as-is |

The key insight: because we already committed to an always-on **per-host daemon**, the usual
"client-SDK bot must stay online" cost is one we happily pay — which lets us skip encrypted
appservices entirely and run the lightweight Rust server instead. See
[`docs/decisions.md`](docs/decisions.md#d5--lightweight-rust-homeserver--persistent-client-sdk-daemon-not-encrypted-appservice--synapse). (Encrypted appservices were Synapse-only when we chose;
tuwunel shipped them in July 2026. The decision stands on its original reasoning — and there is still
no Rust appservice SDK at all.)

## License

**Apache-2.0** — see [`LICENSE`](LICENSE), and [`docs/decisions.md`](docs/decisions.md#d8--license-apache-20-and-no-mxlink-dependency) D8 for why.

Short version: it matches our dependency tree (matrix-rust-sdk and vodozemac are Apache-2.0), carries
an express irrevocable patent grant, and preserves every downstream option — anyone wanting a
copyleft safehouse can fork Apache→AGPL, but the reverse is impossible.

`safehoused` is an **independent implementation** built directly on matrix-rust-sdk. We read
`baibot` (AGPL-3.0) and `mxlink` (LGPL-3.0) for patterns and depend on neither; no code was copied
from either. See [`CREDITS.md`](CREDITS.md).

**Two architectural invariants follow from this** and are not negotiable: the agent socket is
**AF_UNIX only, never a TCP listener**, and there is **no in-process plugin ABI**. Both are what keep
third-party agents legally separate works, free to carry any license their authors like.
