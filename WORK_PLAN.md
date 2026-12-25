# Work Plan

Prioritized roadmap generated from current GitHub label state, maintained by
the Guide triage agent. Regenerated whenever label state changes.

<!-- guide:plan-body:start -->
_Generated: 2026-12-25T01:15:37Z (snapshot; compare against live labels)_
## Operator Attention: Merge-Risk-Hold Pileup

Judge-approved PRs under a hold (`loom:blocked` or `loom:operator`) — a human merge decision, or the prerequisite shown, is missing.

- **#275**: fix: hand the minted bot password over by exclusive 0600 file, never a stream *(held: champion merge-risk hold)*
- **#317**: fix(install): hand off the socket path the daemon actually bound *(held: champion merge-risk hold)*

## Very Important

`loom:very-important` (one counts per workspace); every stage takes these first.

_None._

## Important

`loom:important`; taken before unlabelled work.

- **#235**: provision-host: default admin-room command templates are ignored by Tuwunel v1.8.2 (missing !admin prefix) *(held)*
- **#274**: provision-host prints the new bot password on stdout, and the provisioning script tees it: deliver it without the terminal *(held)*

## Ready

Human-approved issues (`loom:issue`) ready for implementation — excluding held (`loom:blocked`/`loom:operator`/`loom:frozen`), `loom:building`, and issues with an open linked PR (native admission `OPEN_PR`; listed under Issues with Open PRs).

- **#365**: Flush the room-key backup when the daemon exits on an error, and survive temporary accept() failures

## Issues with Open PRs (Not Dispatchable)

`loom:issue` issues an open linked PR already holds — native admission would refuse them (`OPEN_PR`); listed with the PR and its stage, not counted above.

_None._

## In Progress

Issues currently being built (`loom:building`).

- **#304**: Print the daemon’s configured socket path in the installer handoff

## PRs Awaiting Review

PRs waiting on Judge (`loom:review-requested`).

_None._

## Approved (Awaiting Merge)

PRs that passed review (`loom:pr`); unmarked PRs are queued for Champion auto-merge, PRs marked `*(held …)*` are not (the hold decides).

- **#275**: fix: hand the minted bot password over by exclusive 0600 file, never a stream — closes #274 *(held: champion merge-risk hold)*
- **#317**: fix(install): hand off the socket path the daemon actually bound — closes #304 *(held: champion merge-risk hold)*

## Proposed

Issues carrying `loom:curated`.

- **#195**: Run safehoused against a federated homeserver (matrix.org or an org's server) *(curated)* *(held)*
- **#235**: provision-host: default admin-room command templates are ignored by Tuwunel v1.8.2 (missing !admin prefix) *(curated)* *(held)*
- **#274**: provision-host prints the new bot password on stdout, and the provisioning script tees it: deliver it without the terminal *(curated)* *(held)*
- **#278**: Live-verify outbound TTS voice replies (#277) with piper on a fleet host *(curated)* *(held)*
- **#365**: Flush the room-key backup when the daemon exits on an error, and survive temporary accept() failures *(curated)*
- **#366**: Let agents open image and file attachments through safehouse-mcp (fetch_media) *(curated)*

## Proposed (Architect / Hermit)

_None._

## Epics

_None._

## Backlog Balance

| Bucket | Count |
|------|-------|
| Operator merge-risk holds | 2 |
| Very important | 0 |
| Important | 2 |
| Ready (`loom:issue`, net of holds/building/open-linked-PRs) | 1 |
| In Progress (`loom:building`) | 1 |
| Held, no other bucket | 1 |
| PRs awaiting review | 0 |
| Approved PRs awaiting merge | 2 |
| Curated | 6 |
| Architect / Hermit proposals | 0 |
| Active epics | 0 |
<!-- guide:plan-body:end -->
