# Work Log

Chronological record of merged PRs and closed issues, maintained by the Guide
triage agent. Newest first.

## Entries

### 2027-01-01

- **PR #515**: rpc: build JSON only for the reactions the reply returns
- **PR #550**: Invite the account provision-host created, not one built from the homeserver URL
- **PR #541**: fix: preview an explicitly empty invite list in room-cutover.sh
- **PR #496**: Check Safehouse skill names against the shim’s CLI and MCP declarations
- **PR #519**: Check the voice queue against a threshold instead of counting it (#462)
- **PR #504**: Stop allocating twice per ordinary word in safehouse-mcp's credential scan
- **PR #532**: Remove the 30-second idle wait when safehoused restarts
- **PR #514**: perf: fill mailbox delivery flags in one pass over the timeline (#480)
- **PR #534**: perf: select one retention cutoff per query in the mailbox store
- **PR #526**: Resolve each redaction target once during safehoused dispatch
- **PR #502**: perf: move finished rows into list_rooms and members replies
- **PR #517**: Feed speech-command stdin from the runner instead of a spawned task
- **PR #508**: Keep only the first admin-room reply to the provisioner's command
- **PR #511**: Decode safehoused envelopes and completion meta without cloning the JSON tree
- **PR #522**: Stream Markdown events straight into safehoused's HTML writer
- **PR #501**: Write safehouse-mcp requests to the socket without a full-line copy (#457)
- **PR #512**: Stop copying message content and finished rows in safehoused history reads
- **PR #495**: test: bound the installer handoff run with a subprocess timeout
- **PR #472**: Release each completion payload after safehoused publishes it
- **PR #503**: refactor: share mailbox writes for messages and redactions
- **PR #499**: perf: move fetch_media replies into safehouse-mcp results
- **PR #497**: Limit whitespace normalization to the spoken prefix in safehoused
- **PR #494**: Mark untrusted room and member names with one loop in safehouse-mcp
- **PR #500**: Parse safehouse-mcp command flags with one helper instead of eight copied loops
- **PR #456**: perf: skip Matrix metadata when recovering mailbox recipients
- **PR #491**: CI: Reuse the workspace test binary for the installer socket check
- **PR #468**: perf: serialize mailbox entries once in check replies
- **PR #469**: Render each live push once and share the line between sockets (#440)
- **PR #476**: Release request buffers before safehoused uploads a file or image
- **PR #464**: Filter the joined-room list in place when resolving a room
- **PR #467**: Move MCP tool arguments into daemon requests and remove copy_fields
- **PR #459**: Keep thread roots out of safehoused's reply cache
- **PR #453**: Prepare incoming mail once per event in safehoused
- **PR #452**: Avoid copying Base64 payloads in safehoused download replies
- **PR #451**: Avoid two full text copies in fenced MCP replies
- **PR #444**: Avoid saving the last routing position twice during sync
- **PR #433**: perf: borrow room history for the voice transcript lookup
- **PR #431**: Keep one push registration per safehoused RPC socket
- **PR #432**: Drop mailbox rows past the check reply budget as they are read
- **PR #428**: refactor(safehoused): borrow timeline inputs for messages and redactions
- **PR #429**: safehoused: reuse the parsed event in the voice-note queue check
- **PR #427**: Reuse the verified SHA-256 in fetch_file replies
- **PR #424**: perf(mcp): move tool results into JSON-RPC replies without copying
- **PR #425**: perf: reuse the validated Base64 for inline images in safehouse_fetch_media
- **PR #423**: fix: send the room cutover request as one JSON line
- **Issue #460** (closed): Build JSON only for the reactions safehoused returns
- **Issue #510** (closed): Stop building fleet invite IDs from the homeserver URL in provision-host
- **Issue #520** (closed): Use one invite check so room-cutover.sh previews an empty list correctly
- **Issue #489** (closed): Remove the hard-coded command list from the Safehouse skill test
- **Issue #462** (closed): Stop recounting the whole voice queue for each message in safehoused
- **Issue #475** (closed): Stop allocating twice per ordinary word in safehouse-mcp’s credential scan
- **Issue #486** (closed): Remove the 30-second idle wait when safehoused restarts
- **Issue #480** (closed): Remove the second membership scan from safehoused mailbox routing
- **Issue #434** (closed): Replace three SQLite retention lists with one cutoff per query in safehoused
- **Issue #470** (closed): Resolve each redaction target once during safehoused dispatch
- **Issue #484** (closed): Avoid a second JSON array in safehoused’s list_rooms and members handlers
- **Issue #481** (closed): Remove the extra stdin writer task from safehoused speech commands
- **Issue #493** (closed): Remove the unbounded admin reply queue from provision-host
- **Issue #479** (closed): Deserialize safehoused envelopes and completion metadata without cloning the JSON trees
- **Issue #471** (closed): Remove two Markdown event buffers from safehoused’s message renderer
- **Issue #457** (closed): Remove the full JSON request buffer from safehouse-mcp socket writes
- **Issue #465** (closed): Stop copying message content and finished rows in safehoused history reads
- **Issue #487** (closed): Remove the one-second polling loop from the installer handoff test
- **Issue #439** (closed): Release each completion payload after safehoused publishes it
- **Issue #482** (closed): Use one mailbox write path for messages and redaction notices in safehoused
- **Issue #463** (closed): Stop copying image data and rebuilding fetch_media errors in safehouse-mcp
- **Issue #478** (closed): Remove the full word list and extra text buffer from safehoused voice replies
- **Issue #477** (closed): Use one loop to mark untrusted room and member names in safehouse-mcp
- **Issue #454** (closed): Parse safehouse-mcp command flags with one helper instead of eight copied loops
- **Issue #449** (closed): Recover the original recipient from the mailbox envelope alone
- **Issue #458** (closed): Stop recompiling safehoused in CI to rerun one installer test
- **Issue #435** (closed): Serialize mailbox entries once in safehoused check replies
- **Issue #440** (closed): Skip unused live pushes and share one JSON line across safehoused sockets
- **Issue #443** (closed): Release request buffers before safehoused uploads a file or image
- **Issue #447** (closed): Stop copying every room address on each safehoused lookup
- **Issue #446** (closed): Move MCP tool arguments into daemon requests and remove copy_fields
- **Issue #436** (closed): Omit redundant root IDs from safehoused’s thread reply cache
- **Issue #438** (closed): Prepare incoming mail once per event in safehoused
- **Issue #430** (closed): Remove the extra Base64 copy from safehoused download replies
- **Issue #437** (closed): Remove two full text copies from fenced safehouse-mcp replies
- **Issue #418** (closed): Avoid committing the last sync event’s routing position twice in safehoused
- **Issue #414** (closed): Borrow room history for voice transcript lookup in safehoused
- **Issue #421** (closed): Remove per-handshake IDs so safehoused keeps one push registration per socket
- **Issue #413** (closed): Stop buffering mailbox rows beyond the check reply budget
- **Issue #415** (closed): Remove obsolete Matrix SDK wrappers from safehoused timeline dispatch
- **Issue #422** (closed): Reuse the parsed event in safehoused’s voice-note queue check
- **Issue #408** (closed): Hash each fetch_file download once and return the verified SHA-256
- **Issue #419** (closed): Move MCP results into one JSON-RPC reply without copying the payload
- **Issue #412** (closed): Reuse validated Base64 for inline images in safehouse_fetch_media
- **Issue #417** (closed): Build the room cutover request with one compact jq call so safehouse-mcp can read it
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
