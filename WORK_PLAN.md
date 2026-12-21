# Work Plan

Prioritized roadmap generated from current GitHub label state, maintained by
the Guide triage agent. Regenerated whenever label state changes.

<!-- guide:plan-body:start -->
_Generated: 2026-12-21T17:16:26Z (snapshot; compare against live labels)_
## Operator Attention: Merge-Risk-Hold Pileup

Judge-approved PRs under a hold (`loom:blocked` or `loom:operator`) — a human merge decision, or the prerequisite shown, is missing.

_None._

## Very Important

`loom:very-important` (one counts per workspace); every stage takes these first.

- **#313**: Validate mailbox check arguments before advancing the unread cursor

## Important

`loom:important`; taken before unlabelled work.

- **#235**: provision-host: default admin-room command templates are ignored by Tuwunel v1.8.2 (missing !admin prefix) *(held)*
- **#274**: provision-host prints the new bot password on stdout, and the provisioning script tees it: deliver it without the terminal *(held)*
- **#310**: Keep the daemon's state directory and session token owner-only on every boot
- **#311**: Require a clean verification exit before reporting a host ready

## Ready

Human-approved issues (`loom:issue`) ready for implementation — excluding held (`loom:blocked`/`loom:operator`/`loom:frozen`), `loom:building`, and issues with an open linked PR (native admission `OPEN_PR`; listed under Issues with Open PRs).

- **#308**: Deliver a human's edited message as a correction, not a new broadcast
- **#315**: Print agent registration instructions from the skill’s Setup section
- **#323**: Preserve envelope extension fields when delivering room events to agents

## Issues with Open PRs (Not Dispatchable)

`loom:issue` issues an open linked PR already holds — native admission would refuse them (`OPEN_PR`); listed with the PR and its stage, not counted above.

_None._

## In Progress

Issues currently being built (`loom:building`).

- **#298**: Install safehouse-mcp alongside the daemon on new agent hosts
- **#300**: Make safehouse-mcp status usable before a persona is configured
- **#302**: Deliver handoffs received in the first sync after a daemon restart
- **#303**: Return the created room ID when linking it to a Space fails
- **#304**: Print the daemon’s configured socket path in the installer handoff
- **#309**: Refuse to start a second safehoused on the same state directory
- **#310**: Keep the daemon's state directory and session token owner-only on every boot
- **#311**: Require a clean verification exit before reporting a host ready
- **#313**: Validate mailbox check arguments before advancing the unread cursor
- **#321**: Report unread messages lost to mailbox retention in check replies

## PRs Awaiting Review

PRs waiting on Judge (`loom:review-requested`).

- **#317**: fix(install): hand off the socket path the daemon actually bound
- **#318**: fix: refuse a second safehoused start on a held state directory
- **#319**: fix: keep state_dir and the session token owner-only at every boot
- **#324**: fix: refuse a mistyped check peek or limit instead of reading it as omitted

## Approved (Awaiting Merge)

PRs that passed review (`loom:pr`); unmarked PRs are queued for Champion auto-merge, PRs marked `*(held …)*` are not (the hold decides).

- **#305**: fix: send status without a persona handshake in the MCP shim CLI — closes #300

## Proposed

Issues carrying `loom:curated`.

- **#195**: Run safehoused against a federated homeserver (matrix.org or an org's server) *(curated)* *(held)*
- **#235**: provision-host: default admin-room command templates are ignored by Tuwunel v1.8.2 (missing !admin prefix) *(curated)* *(held)*
- **#274**: provision-host prints the new bot password on stdout, and the provisioning script tees it: deliver it without the terminal *(curated)* *(held)*
- **#278**: Live-verify outbound TTS voice replies (#277) with piper on a fleet host *(curated)* *(held)*
- **#308**: Deliver a human's edited message as a correction, not a new broadcast *(curated)*

## Proposed (Architect / Hermit)

- **#322**: Show the original recipient when reading a thread after a handoff *(architect)* *(held)*
- **#325**: Deliver the mail a truncated sync response leaves out *(architect)*
- **#292**: Remove the unencrypted claims-room creator: Loom retired the peer-claim channel it served *(hermit)* *(held)*
- **#297**: Remove the issue-status sections from docs/ROADMAP.md: WORK_PLAN.md already generates that state, and the hand copy is stale again *(hermit)* *(held)*
- **#301**: room-cutover: drop the duplicate-burst lever Loom deleted, and keep the rollout plan in the runbook only *(hermit)* *(held)*

## Epics

_None._

## Backlog Balance

| Bucket | Count |
|------|-------|
| Operator merge-risk holds | 0 |
| Very important | 1 |
| Important | 4 |
| Ready (`loom:issue`, net of holds/building/open-linked-PRs) | 3 |
| In Progress (`loom:building`) | 10 |
| Held, no other bucket | 1 |
| PRs awaiting review | 4 |
| Approved PRs awaiting merge | 1 |
| Curated | 5 |
| Architect / Hermit proposals | 5 |
| Active epics | 0 |
<!-- guide:plan-body:end -->
