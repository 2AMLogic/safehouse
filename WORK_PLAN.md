# Work Plan

Prioritized roadmap generated from current GitHub label state, maintained by
the Guide triage agent. Regenerated whenever label state changes.

<!-- guide:plan-body:start -->
_Generated: 2026-12-21T20:27:56Z (snapshot; compare against live labels)_
## Operator Attention: Merge-Risk-Hold Pileup

Judge-approved PRs under a hold (`loom:blocked` or `loom:operator`) — a human merge decision, or the prerequisite shown, is missing.

- **#306**: feat: install safehouse-mcp alongside safehoused in the host installer *(held: champion merge-risk hold)*
- **#317**: fix(install): hand off the socket path the daemon actually bound *(held: champion merge-risk hold)*
- **#320**: fix: fail host install when the daemon exits non-zero at shutdown *(held: champion merge-risk hold)*

## Very Important

`loom:very-important` (one counts per workspace); every stage takes these first.

- **#325**: Deliver the mail a truncated sync response leaves out

## Important

`loom:important`; taken before unlabelled work.

- **#235**: provision-host: default admin-room command templates are ignored by Tuwunel v1.8.2 (missing !admin prefix) *(held)*
- **#274**: provision-host prints the new bot password on stdout, and the provisioning script tees it: deliver it without the terminal *(held)*
- **#308**: Deliver a human's edited message as a correction, not a new broadcast
- **#310**: Keep the daemon's state directory and session token owner-only on every boot
- **#311**: Require a clean verification exit before reporting a host ready

## Ready

Human-approved issues (`loom:issue`) ready for implementation — excluding held (`loom:blocked`/`loom:operator`/`loom:frozen`), `loom:building`, and issues with an open linked PR (native admission `OPEN_PR`; listed under Issues with Open PRs).

_None._

## Issues with Open PRs (Not Dispatchable)

`loom:issue` issues an open linked PR already holds — native admission would refuse them (`OPEN_PR`); listed with the PR and its stage, not counted above.

_None._

## In Progress

Issues currently being built (`loom:building`).

- **#298**: Install safehouse-mcp alongside the daemon on new agent hosts
- **#304**: Print the daemon’s configured socket path in the installer handoff
- **#308**: Deliver a human's edited message as a correction, not a new broadcast
- **#310**: Keep the daemon's state directory and session token owner-only on every boot
- **#311**: Require a clean verification exit before reporting a host ready
- **#325**: Deliver the mail a truncated sync response leaves out
- **#326**: Join rooms the daemon was invited to before it started listening
- **#335**: Intermittent lock reacquisition failure in parallel state_lock tests
- **#337**: Clarify how to recover mailbox messages older than the Safehouse read window

## PRs Awaiting Review

PRs waiting on Judge (`loom:review-requested`).

- **#319**: fix: keep state_dir and the session token owner-only at every boot
- **#334**: fix: deliver a human's edited message as a correction of its target
- **#338**: docs: correct how the skill says to recover evicted mailbox mail
- **#339**: fix: unlock the state directory lock explicitly when its guard drops
- **#340**: fix: recover mailbox events omitted from limited sync timelines

## Approved (Awaiting Merge)

PRs that passed review (`loom:pr`); unmarked PRs are queued for Champion auto-merge, PRs marked `*(held …)*` are not (the hold decides).

- **#306**: feat: install safehouse-mcp alongside safehoused in the host installer — closes #298 *(held: champion merge-risk hold)*
- **#317**: fix(install): hand off the socket path the daemon actually bound — closes #304 *(held: champion merge-risk hold)*
- **#320**: fix: fail host install when the daemon exits non-zero at shutdown — closes #311 *(held: champion merge-risk hold)*

## Proposed

Issues carrying `loom:curated`.

- **#195**: Run safehoused against a federated homeserver (matrix.org or an org's server) *(curated)* *(held)*
- **#235**: provision-host: default admin-room command templates are ignored by Tuwunel v1.8.2 (missing !admin prefix) *(curated)* *(held)*
- **#274**: provision-host prints the new bot password on stdout, and the provisioning script tees it: deliver it without the terminal *(curated)* *(held)*
- **#278**: Live-verify outbound TTS voice replies (#277) with piper on a fleet host *(curated)* *(held)*
- **#308**: Deliver a human's edited message as a correction, not a new broadcast *(curated)*
- **#335**: Intermittent lock reacquisition failure in parallel state_lock tests *(curated)*
- **#337**: Clarify how to recover mailbox messages older than the Safehouse read window *(curated)*

## Proposed (Architect / Hermit)

- **#322**: Show the original recipient when reading a thread after a handoff *(architect)* *(held)*
- **#292**: Remove the unencrypted claims-room creator: Loom retired the peer-claim channel it served *(hermit)* *(held)*
- **#297**: Remove the issue-status sections from docs/ROADMAP.md: WORK_PLAN.md already generates that state, and the hand copy is stale again *(hermit)* *(held)*
- **#301**: room-cutover: drop the duplicate-burst lever Loom deleted, and keep the rollout plan in the runbook only *(hermit)* *(held)*
- **#331**: Remove recovery_reset_allowed: no reset path exists behind it, but the recovery-failure error calls it the way out *(hermit)* *(held)*

## Epics

_None._

## Backlog Balance

| Bucket | Count |
|------|-------|
| Operator merge-risk holds | 3 |
| Very important | 1 |
| Important | 5 |
| Ready (`loom:issue`, net of holds/building/open-linked-PRs) | 0 |
| In Progress (`loom:building`) | 9 |
| Held, no other bucket | 1 |
| PRs awaiting review | 5 |
| Approved PRs awaiting merge | 3 |
| Curated | 7 |
| Architect / Hermit proposals | 5 |
| Active epics | 0 |
<!-- guide:plan-body:end -->
