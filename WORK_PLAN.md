# Work Plan

Prioritized roadmap generated from current GitHub label state, maintained by
the Guide triage agent. Regenerated whenever label state changes.

<!-- guide:plan-body:start -->
_Generated: 2026-12-29T21:25:00Z (snapshot; compare against live labels)_
## Operator Attention: Merge-Risk-Hold Pileup

Judge-approved PRs under a hold (`loom:blocked` or `loom:operator`) — a human merge decision, or the prerequisite shown, is missing.

_None._

## Very Important

`loom:very-important` (one counts per workspace); every stage takes these first.

_None._

## Important

`loom:important`; taken before unlabelled work.

- **#235**: provision-host: default admin-room command templates are ignored by Tuwunel v1.8.2 (missing !admin prefix) *(held)*
- **#394**: Signal a cancelled transcriber before closing its output pipes, so its cleanup trap can run
- **#396**: Refuse unencrypted rooms in send, send_image and react RPC ops

## Ready

Human-approved issues (`loom:issue`) ready for implementation — excluding held (`loom:blocked`/`loom:operator`/`loom:frozen`), `loom:building`, and issues with an open linked PR (native admission `OPEN_PR`; listed under Issues with Open PRs).

_None._

## Issues with Open PRs (Not Dispatchable)

`loom:issue` issues an open linked PR already holds — native admission would refuse them (`OPEN_PR`); listed with the PR and its stage, not counted above.

_None._

## In Progress

Issues currently being built (`loom:building`).

- **#394**: Signal a cancelled transcriber before closing its output pipes, so its cleanup trap can run
- **#396**: Refuse unencrypted rooms in send, send_image and react RPC ops

## PRs Awaiting Review

PRs waiting on Judge (`loom:review-requested`).

- **#397**: fix: signal a stopped transcriber before closing its output pipes *(held)*

## Approved (Awaiting Merge)

PRs that passed review (`loom:pr`); unmarked PRs are queued for Champion auto-merge, PRs marked `*(held …)*` are not (the hold decides), and PRs marked `*(draft: not queued)*` are drafts the Champion queue skips.

_None._

## Proposed

Issues carrying `loom:curated`.

- **#195**: Run safehoused against a federated homeserver (matrix.org or an org's server) *(curated)* *(held)*
- **#235**: provision-host: default admin-room command templates are ignored by Tuwunel v1.8.2 (missing !admin prefix) *(curated)* *(held)*
- **#394**: Signal a cancelled transcriber before closing its output pipes, so its cleanup trap can run *(curated)*
- **#396**: Refuse unencrypted rooms in send, send_image and react RPC ops *(curated)*

## Proposed (Architect / Hermit)

_None._

## Epics

_None._

## Backlog Balance

| Bucket | Count |
|------|-------|
| Operator merge-risk holds | 0 |
| Very important | 0 |
| Important | 3 |
| Ready (`loom:issue`, net of holds/building/open-linked-PRs) | 0 |
| In Progress (`loom:building`) | 2 |
| Held, no other bucket | 2 |
| PRs awaiting review | 1 |
| Approved PRs awaiting merge | 0 |
| Curated | 4 |
| Architect / Hermit proposals | 0 |
| Active epics | 0 |
<!-- guide:plan-body:end -->
