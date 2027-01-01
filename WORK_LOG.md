# Work Log

Chronological record of merged PRs and closed issues, maintained by the Guide
triage agent. Newest first.

## Entries

### 2027-01-01

- **PR #410**: test: share one Cargo stub between the installer suites
- **PR #409**: perf: reuse owned daemon replies in safehouse-mcp guards
- **PR #407**: Use unique event IDs in the mailbox pagination test
- **Issue #405** (closed): Share one Cargo stub between the installer tests to handle quoted paths
- **Issue #406** (closed): Avoid cloning whole daemon replies in the safehouse-mcp output guards
- **Issue #404** (closed): Reuse deliver_bodies to stop event ID collisions in the mailbox pagination test

### 2026-12-29

- **PR #400**: feat: post room images from the CLI and MCP
- **Issue #395** (closed): Let agents post an image through safehouse-mcp: a send-image subcommand and MCP tool
- **PR #399**: fix(safehoused): refuse unencrypted rooms in send, send_image and react (#396)
- **Issue #396** (closed): Refuse unencrypted rooms in send, send_image and react RPC ops
- **PR #392**: Added `send_file` and `fetch_file` for encrypted file transfers by content hash.
- **PR #391**: Kept message delivery running during voice note transcription.
- **Issue #389** (closed): Transcribe voice notes without stopping delivery in every other room
- **Issue #388** (closed): Send and fetch arbitrary files by content hash over the socket, encrypted, with a stated size limit

## Archives

- [2026-10](work_log/WORK_LOG_2026-10.md)
- [2026-09](work_log/WORK_LOG_2026-09.md)
- [2026-08](work_log/WORK_LOG_2026-08.md)
- [2026-07](work_log/WORK_LOG_2026-07.md)

### 2026-12-28

- **PR #317**: fix(install): hand off the socket path the daemon actually bound
- **Issue #304** (closed): Print the daemon’s configured socket path in the installer handoff

### 2026-12-27

- **Issue #384** (closed): Turn code scanning back on

### 2026-12-26

- **PR #381**: fix: flush room keys on fatal exits and retry temporary RPC accept errors
- **PR #380**: feat(safehouse-mcp): open attachments through fetch-media and safehouse_fetch_media (#366)
- **Issue #365** (closed): Flush the room-key backup when the daemon exits on an error, and survive temporary accept() failures
- **Issue #366** (closed): Let agents open image and file attachments through safehouse-mcp (fetch_media)

### 2026-12-25

- **PR #378**: Deliver a message whose room key arrives after it
- **Issue #278** (closed): Live-verify outbound TTS voice replies (#277) with piper on a fleet host
- **Issue #377** (closed): Deliver a message whose room key arrives after it (UNDECRYPTABLE events are dropped for good)
- **PR #375**: Deliver mail from a sync response the daemon was still routing when it stopped
- **Issue #363** (closed): Deliver mail from a sync response the daemon was still routing when it stopped
- **PR #373**: Mark mail as read only after the check reply reaches the client
- **Issue #364** (closed): Mark mail as read only after the check reply reaches the client
- **PR #371**: fix(safehouse-mcp): give daemon calls a deadline so status cannot hang
- **Issue #367** (closed): Give safehouse-mcp daemon calls a deadline so status cannot hang on a stuck daemon
- **PR #275**: fix: hand the minted bot password over by exclusive 0600 file, never a stream
- **Issue #274** (closed): provision-host prints the new bot password on stdout, and the provisioning script tees it: deliver it without the terminal

### 2026-12-24

- **PR #360**: test: stub cargo reports JSON artifacts in installer verify test
- **Issue #359** (closed): scripts/test-install-verify.sh fails on main: stub cargo emits no JSON artifact messages, so the installer dies at the build step
- **PR #350**: chore: retire the unencrypted fleet claims-room creator
- **PR #320**: fix: fail host install when the daemon exits non-zero at shutdown
- **Issue #292** (closed): Remove the unencrypted claims-room creator: Loom retired the peer-claim channel it served
- **Issue #311** (closed): Require a clean verification exit before reporting a host ready

### 2026-12-23

- **PR #306**: feat: install safehouse-mcp alongside safehoused in the host installer
- **Issue #298** (closed): Install safehouse-mcp alongside the daemon on new agent hosts

### 2026-12-22

- **PR #353**: fix: remove the unused recovery reset setting
- **Issue #331** (closed): Remove recovery_reset_allowed: no reset path exists behind it, but the recovery-failure error calls it the way out
- **PR #351**: chore: drop the obsolete reconcile lever from room-cutover tooling
- **PR #349**: docs: drop issue-status sections from the roadmap
- **Issue #301** (closed): room-cutover: drop the duplicate-burst lever Loom deleted, and keep the rollout plan in the runbook only
- **Issue #297** (closed): Remove the issue-status sections from docs/ROADMAP.md: WORK_PLAN.md already generates that state, and the hand copy is stale again
- **PR #347**: fix: read thread replies with the recipient they were delivered to
- **Issue #322** (closed): Show the original recipient when reading a thread after a handoff
- **PR #334**: fix: deliver a human's edited message as a correction of its target
- **Issue #308** (closed): Deliver a human's edited message as a correction, not a new broadcast

### 2026-12-21

- **PR #340**: fix: recover mailbox events omitted from limited sync timelines
- **PR #319**: fix: keep state_dir and the session token owner-only at every boot
- **PR #339**: fix: unlock the state directory lock explicitly when its guard drops
- **Issue #325** (closed): Deliver the mail a truncated sync response leaves out
- **Issue #310** (closed): Keep the daemon's state directory and session token owner-only on every boot
- **Issue #335** (closed): Intermittent lock reacquisition failure in parallel state_lock tests
- **PR #338**: docs: correct how the skill says to recover evicted mailbox mail
- **PR #342**: fix: join invites that arrived before the invite handler existed
- **PR #316**: fix: deliver messages received in the first sync after a restart
- **PR #324**: fix: refuse a mistyped check peek or limit instead of reading it as omitted
- **PR #330**: feat: report unread mail lost to mailbox retention on check replies
- **PR #312**: fix: return the created room id when create_room's Space link fails
- **Issue #337** (closed): Clarify how to recover mailbox messages older than the Safehouse read window
- **Issue #326** (closed): Join rooms the daemon was invited to before it started listening
- **Issue #302** (closed): Deliver handoffs received in the first sync after a daemon restart
- **Issue #313** (closed): Validate mailbox check arguments before advancing the unread cursor
- **Issue #321** (closed): Report unread messages lost to mailbox retention in check replies
- **Issue #303** (closed): Return the created room ID when linking it to a Space fails
- **PR #332**: fix: print agent setup from the installed skill
- **PR #333**: fix: preserve envelope extension fields in agent delivery
- **PR #329**: chore: replace Loom-branded issue templates with repo-neutral ones
- **PR #318**: fix: refuse a second safehoused start on a held state directory
- **PR #305**: fix: send status without a persona handshake in the MCP shim CLI
- **PR #307**: fix: keep overlapping first sends for a task in one room thread
- **Issue #315** (closed): Print agent registration instructions from the skill’s Setup section
- **Issue #323** (closed): Preserve envelope extension fields when delivering room events to agents
- **Issue #328** (closed): Replace the stale Loom-branded issue templates: the form says 'task for Loom' and questions go to Loom's Discussions
- **Issue #309** (closed): Refuse to start a second safehoused on the same state directory
- **Issue #300** (closed): Make safehouse-mcp status usable before a persona is configured
- **Issue #299** (closed): Keep concurrent sends for a new task in one room thread
- **PR #296**: fix: bound transcriber diagnostics with a shared speech runner
- **PR #295**: chore: remove the unused root package.json
- **Issue #290** (closed): Share one subprocess runner between transcribe.rs and tts.rs: the two copies have already drifted
- **Issue #291** (closed): Remove root package.json: uncustomized Loom stub whose suite scripts exit 0 without running anything
- **Issue #227** (closed): safehoused: let <font>/<span> with data-mx-color through when rendering outbound Markdown

### 2026-12-17

- **PR #286**: Bump Repo Skills 0.26.1 -> 0.29.20

### 2026-12-10

- **Issue #268** (closed): deps: resolve the 9 RustSec advisories in the locked graph (3 in vodozemac)
- **Issue #261** (closed): CI: add a RustSec advisory check for the locked dependency graph

### 2026-12-07

- **Issue #204** (closed): Live-verify voice-note transcription end to end (and measure whisper.cpp model latency)
- **Issue #184** (closed): Live cross-agent verification: Claude Code, Codex, pi and opencode read+reply using only the installed safehouse skill

### 2026-12-06

- **PR #257**: docs: add README socket-op table and a test that it matches OPS
- **PR #228**: safehoused: let validated data-mx-color <span>/<font> through outbound Markdown rendering
- **PR #279**: feat: speak agent replies as voice messages via a local [tts] engine
- **PR #276**: chore(loom): resync installed Loom to v0.20.96
- **PR #269**: docs: use past-tense counterfactual for the cleared Oct 2026 rollout warning
- **PR #256**: fix(safehouse-mcp): mark members display_name as untrusted
- **PR #270**: fix(deps): bump vodozemac, pulldown-cmark, quinn-proto, quinn-udp to patched versions
- **Issue #255** (closed): README: add a socket-op reference table and a test that it lists every op in OPS
- **Issue #277** (closed): Local text-to-speech: let an agent reply as a voice message (m.audio)
- **Issue #267** (closed): docs: next-agent.md item 1 still frames the Oct 2026 exclusion rollout as upcoming
- **Issue #254** (closed): safehouse-mcp: mark members[].display_name as untrusted, as list-rooms does for names

### 2026-12-05

- **PR #282**: docs: align matrix-sdk 0.19 floor and refresh ROADMAP Now
- **Issue #281** (closed): docs: align the matrix-sdk floor in design.md/open-questions.md with Cargo.toml and refresh ROADMAP.md "Now"

### 2026-12-02

- **PR #280**: Remove the DCO sign-off requirement
- **Issue #193** (closed): DCO sign-off recurs on Builder/Doctor's first commit despite commit.signoff:true — prompt-only enforcement has no mechanical backstop (#132, #186, #191)

### 2026-11-18

- **PR #273**: ci: qualify merge-group checks with operator DCO certification
- **Issue #271** (closed): ci: qualify PR checks for GitHub merge queues

### 2026-11-14

- **PR #265**: docs: reconcile handoff docs with decisions, matrix-sdk pin and MCP CLI
- **PR #264**: docs: record matrix-rust-sdk#5018 watch outcome in open-questions Q-B
- **PR #260**: docs: roadmap as of 2026-11-13
- **Issue #262** (closed): docs: reconcile CLAUDE.md, next-agent.md and open-questions.md with main
- **Issue #263** (closed): open-questions Q-B: record the outcome of the matrix-rust-sdk#5018 watch

### 2026-11-12

- **PR #259**: Bump Repo Skills 0.25.10 -> 0.26.1
