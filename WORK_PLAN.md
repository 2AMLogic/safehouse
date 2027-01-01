# Work Plan

Prioritized roadmap generated from current GitHub label state, maintained by
the Guide triage agent. Regenerated whenever label state changes.

<!-- guide:plan-body:start -->
_Generated: 2027-01-01T16:08:18Z (snapshot; compare against live labels)_
## Operator Attention: Merge-Risk-Hold Pileup

Judge-approved PRs under a hold (`loom:blocked` or `loom:operator`) — a human merge decision, or the prerequisite shown, is missing.

- **#426**: Use two queued clients in the safehouse-mcp backlog test *(held: champion critical-file hold)*
- **#450**: Preserve the fleet room in the installer’s Loom handoff with jq *(held: champion merge-risk hold)*
- **#455**: Track inbound voice history only for voice_reply in safehoused *(held: champion merge-risk hold)*
- **#492**: Stop guessing the bot's Matrix ID in the install.sh invite reminder *(held: champion merge-risk hold)*
- **#507**: Check an existing config's schema with safehoused, not grep, in install.sh *(held: champion merge-risk hold)*
- **#543**: Filter Cargo output before the installer captures binary paths *(held: champion merge-risk hold)*

## Very Important

`loom:very-important` (one counts per workspace); every stage takes these first.

_None._

## Important

`loom:important`; taken before unlabelled work.

- **#235**: provision-host: default admin-room command templates are ignored by Tuwunel v1.8.2 (missing !admin prefix) *(held)*
- **#394**: Signal a cancelled transcriber before closing its output pipes, so its cleanup trap can run
- **#441**: Let jq write install.sh's Loom handoff and delete two hand-written escapers
- **#445**: Remove the leave_when_alone membership watcher in safehoused: it can skip the 10-minute grace period
- **#466**: Remove safehoused's loom_claim mailbox filter: current Loom no longer sends those messages *(held)*
- **#473**: Replace install.sh’s grep for schema versions with safehoused’s TOML check
- **#483**: Drop the systemctl requirement from install.sh --binaries-only *(held)*
- **#488**: Stop guessing the bot’s Matrix ID in the install.sh invite reminder
- **#498**: Build the Matrix SDK once when install.sh provisions a new host
- **#513**: Stop buffering Cargo’s full JSON output in install.sh
- **#521**: Encrypt new rooms in the create request instead of a second call in safehoused
- **#527**: Remove the inherited username override from deprovision-host.sh --host *(held)*
- **#529**: Generate the installer’s store passphrase with one bounded read
- **#535**: Remove the room check that lets safehoused publish redacted completions
- **#536**: Stop deprovision-host.sh from reusing the create-user command override *(held)*

## Ready

Human-approved issues (`loom:issue`) ready for implementation — excluding held (`loom:blocked`/`loom:operator`/`loom:frozen`), `loom:building`, and issues with an open linked PR (native admission `OPEN_PR`; listed under Issues with Open PRs).

_None._

## Issues with Open PRs (Not Dispatchable)

`loom:issue` issues an open linked PR already holds — native admission would refuse them (`OPEN_PR`); listed with the PR and its stage, not counted above.

_None._

## In Progress

Issues currently being built (`loom:building`).

- **#394**: Signal a cancelled transcriber before closing its output pipes, so its cleanup trap can run
- **#416**: Use two queued clients in the safehouse-mcp deadline test to avoid exhausting file descriptors
- **#441**: Let jq write install.sh's Loom handoff and delete two hand-written escapers
- **#442**: Use event IDs to bound thread replay in safehoused
- **#445**: Remove the leave_when_alone membership watcher in safehoused: it can skip the 10-minute grace period
- **#448**: Initialize voice state once and skip unused reply tracking in safehoused
- **#473**: Replace install.sh’s grep for schema versions with safehoused’s TOML check
- **#485**: Reuse the egress SQLite migration helper for all three mailbox columns in safehoused
- **#488**: Stop guessing the bot’s Matrix ID in the install.sh invite reminder
- **#490**: Write safehoused's sync retry loop directly instead of passing five functions to a helper
- **#498**: Build the Matrix SDK once when install.sh provisions a new host
- **#505**: Release safehoused’s reply object before waiting on the socket
- **#509**: Remove the grep wrapper from the installer’s early-exit test
- **#513**: Stop buffering Cargo’s full JSON output in install.sh
- **#516**: Stop safehoused's catch-up tests from waiting a second for an extra empty poll
- **#521**: Encrypt new rooms in the create request instead of a second call in safehoused
- **#523**: Build safehouse-mcp’s capped display names in one pass
- **#524**: Build safehoused’s status.rooms directly from cached membership counts
- **#525**: Stop rescanning the boot log while install.sh waits for the RPC socket
- **#528**: Type-check instead of building unused debug programs in CI
- **#529**: Generate the installer’s store passphrase with one bounded read
- **#530**: Free the image in safehouse-mcp as soon as the upload request is written
- **#531**: Remove the full message content clone from safehoused’s fetch_media handler
- **#533**: Render image and file captions without building a temporary Envelope in safehoused
- **#535**: Remove the room check that lets safehoused publish redacted completions
- **#537**: Stop copying message bodies inside replay_thread_events
- **#538**: Delete read mail in the same transaction as the new delivery in safehoused
- **#539**: Remove three redundant reinstalls so the handoff test catches one-time config edits
- **#554**: Return freed image buffers to the system in a long-lived safehouse-mcp server

## PRs Awaiting Review

PRs waiting on Judge (`loom:review-requested`).

- **#461**: Stop leave_when_alone from skipping the 10-minute grace period (#445)
- **#518**: Write safehoused's sync retry loop directly in resilient_sync
- **#557**: Reuse the installer’s release build for host provisioning
- **#563**: Release idle image buffers in safehouse-mcp on glibc
- **#565**: perf: drop read mail in the delivery's own transaction (#538)

## Approved (Awaiting Merge)

PRs that passed review (`loom:pr`); unmarked PRs are queued for Champion auto-merge, PRs marked `*(held …)*` are not (the hold decides), and PRs marked `*(draft: not queued)*` are drafts the Champion queue skips.

- **#426**: Use two queued clients in the safehouse-mcp backlog test — closes #416 *(held: champion critical-file hold)*
- **#450**: Preserve the fleet room in the installer’s Loom handoff with jq — closes #441 *(held: champion merge-risk hold)*
- **#455**: Track inbound voice history only for voice_reply in safehoused — closes #448 *(held: champion merge-risk hold)*
- **#474**: Bound thread replay with queued event IDs in safehoused — closes #442
- **#492**: Stop guessing the bot's Matrix ID in the install.sh invite reminder — closes #488 *(held: champion merge-risk hold)*
- **#506**: refactor: share SQLite column migrations between mailbox and egress — closes #485
- **#507**: Check an existing config's schema with safehoused, not grep, in install.sh — closes #473 *(held: champion merge-risk hold)*
- **#542**: test: snapshot each existing config before its first reinstall (#539) — closes #539
- **#543**: Filter Cargo output before the installer captures binary paths — closes #513 *(held: champion merge-risk hold)*
- **#544**: perf: build safehouse-mcp's capped display names in one pass — closes #523
- **#546**: fix: request encryption when creating Matrix message rooms — closes #521
- **#547**: Retract redacted completions whose room left the egress list — closes #535
- **#548**: Choose install.sh's boot-failure message from the daemon's final output — closes #525
- **#549**: fix(install): read the store passphrase once and check it before anything is created — closes #529
- **#551**: Move each event's content into thread replay instead of copying it — closes #537
- **#552**: Borrow the event content in fetch_media instead of cloning it — closes #531
- **#553**: test: remove the grep wrapper from the installer's early-exit test — closes #509
- **#555**: Free the image in safehouse-mcp once the upload request is written — closes #530
- **#556**: Render image and file captions without building a temporary Envelope — closes #533
- **#558**: perf: build status.rooms directly from cached membership counts (#524) — closes #524
- **#559**: Release safehoused's reply object before waiting on the socket — closes #505

## Proposed

Issues carrying `loom:curated`.

- **#195**: Run safehoused against a federated homeserver (matrix.org or an org's server) *(curated)* *(held)*
- **#235**: provision-host: default admin-room command templates are ignored by Tuwunel v1.8.2 (missing !admin prefix) *(curated)* *(held)*
- **#394**: Signal a cancelled transcriber before closing its output pipes, so its cleanup trap can run *(curated)*
- **#538**: Delete read mail in the same transaction as the new delivery in safehoused *(curated)*
- **#554**: Return freed image buffers to the system in a long-lived safehouse-mcp server *(curated)*

## Proposed (Architect / Hermit)

- **#466**: Remove safehoused's loom_claim mailbox filter: current Loom no longer sends those messages *(hermit)* *(held)*
- **#483**: Drop the systemctl requirement from install.sh --binaries-only *(hermit)* *(held)*
- **#527**: Remove the inherited username override from deprovision-host.sh --host *(hermit)* *(held)*
- **#536**: Stop deprovision-host.sh from reusing the create-user command override *(hermit)* *(held)*
- **#538**: Delete read mail in the same transaction as the new delivery in safehoused *(hermit)*
- **#540**: Ask git for remotes in safehouse-mcp's firewall instead of parsing .git/config by hand *(hermit)* *(held)*
- **#545**: Remove the temporary copy of m.new_content when safehoused applies edits *(hermit)*
- **#560**: Drop install.sh’s stderr filter to preserve invite timeout diagnostics *(hermit)*
- **#561**: Borrow SQLite rows to avoid filling the mailbox route map with unused entries *(hermit)*
- **#562**: Reuse the plain text and HTML strings in to_event_content *(hermit)*
- **#564**: Stop leaving a server thread running after each provision-host reply test *(hermit)*
- **#566**: Build safehoused's simple envelopes through one Envelope::new *(hermit)*

## Epics

_None._

## Backlog Balance

| Bucket | Count |
|------|-------|
| Operator merge-risk holds | 6 |
| Very important | 0 |
| Important | 15 |
| Ready (`loom:issue`, net of holds/building/open-linked-PRs) | 0 |
| In Progress (`loom:building`) | 29 |
| Held, no other bucket | 1 |
| PRs awaiting review | 5 |
| Approved PRs awaiting merge | 21 |
| Curated | 5 |
| Architect / Hermit proposals | 12 |
| Active epics | 0 |
<!-- guide:plan-body:end -->
