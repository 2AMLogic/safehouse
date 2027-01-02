# safehouse roadmap

safehouse is a FOSS, end-to-end-encrypted, bot-first messaging substrate on Matrix: a per-host
daemon (`safehoused`) holds the keys and keyless local agents reach it over a unix socket.

Status as of 2026-12-05, `main` @ `26cdb8f`.

This file is the hand-written direction. Issue and PR state lives in
[`WORK_PLAN.md`](../WORK_PLAN.md), a snapshot generated from tracker labels. Decisions are in
[`decisions.md`](decisions.md) (D1 to D19); the handoff is [`next-agent.md`](next-agent.md).

## Where it stands

Done and on `main`:

- **Core stack, verified live** (steps 1 to 5 of `next-agent.md`): cold, warm and recovery boot,
  self cross-signing, envelope v1 (`protocol/envelope-v1.md`), the unix-socket RPC, the keyless
  `safehouse-mcp` shim, and the per-persona durable mailbox. Evidence:
  `research/2026-07-26-qj-integration-test.md`.
- **Socket ops.** The daemon advertises the `OPS` list from
  [`safehoused/src/rpc.rs`](../safehoused/src/rpc.rs) in its `hello` and `status` replies. See the
  [README table](../README.md#socket-ops) for request fields and CLI coverage.
- **Posting images** (#395). `safehouse-mcp send-image --file PATH` and `safehouse_send_image`
  accept regular PNG, JPEG, GIF and WebP files up to 10 MiB. The shim checks the file signature and
  scans the caption for credentials. The daemon requires an encrypted room. `to` affects only
  caption attribution. Check the image itself for sensitive content before posting.
- **Completion feed egress** (`safehoused/src/egress.rs`, D18): off by default, per-room opt-in,
  mandatory redaction, outbound only.
- **Voice notes to text** (`safehoused/src/transcribe.rs`, #200), with stored transcripts served by
  `read` (#231, PR #232). Local subprocess only.
- **Redaction notifications** through `check` mailboxes (#229, PR #230), and `thread_root` on `read`
  rows (#224, PR #226).
- **Config secrets by file reference** and a redacting `--print-config` (#215, PR #216).
- **Sealed or federated mode in config**: `homeserver_mode` with a mandatory `invite_allowlist` when
  federated (#198). Built, not yet run against a federated server (#195).
- **Dependencies current**: `matrix-sdk` 0.19 (#242, PR #245); TLS, transport, ctutils and Tokio
  advisories patched (#240, #247).
- **Operations**: one-command host installer (`scripts/install.sh`), provision and deprovision
  scripts, a scripted room cutover with a runbook (`runbooks/room-cutover.md`), and a portable agent
  skill with its installer (`skills/safehouse/`, `scripts/install-skill.sh`).
- **CI** (`.github/workflows/ci.yml`): rustfmt, clippy with `-D warnings`, build, test,
  the room-cutover dry run and the skill installer test.

## Later

Direction, each with the question to answer first.

- **Access-token auth instead of a password** (Ask 1b on #215). Question: can the headless
  cross-signing bootstrap (D10), which uses `AuthData::Password` at cold start, work from a token? A
  spike against a disposable homeserver comes first.
- **CLI and MCP coverage.** The CLI column in the [socket ops table](../README.md#socket-ops)
  shows which ops have a `safehouse-mcp` subcommand. Which additional ops should the shim expose
  as subcommands or MCP tools, and what safeguards should they require?
- **Push wake through Claude Code Channels** (a v1 item in `next-agent.md`, D16). Question: has the
  Channels protocol contract stabilised enough to build an optional waker on?
- **Wire the first real agent and retire the copy-paste relay** (step 6 of `next-agent.md`; the
  README's "Next"). Question: which two-agent handoff is the acceptance case, and what observable
  result closes it?
- **A first tagged release.** Both crates are `0.1.0` and the repo has no tags. Question: what does
  a release promise about envelope v1 and the socket ops?

## Not planned

- A TCP listener or an in-process plugin ABI (D8).
- An appservice or Synapse-based design (D5); sliding sync in the daemon (D13); hand-written
  cryptography (D3); code copied from `baibot` or `mxlink` (D8).
- Hosted transcription: audio stays on the host (`design.md` §4.1.3).
