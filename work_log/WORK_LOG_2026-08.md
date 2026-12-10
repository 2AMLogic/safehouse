# Work Log Archive — 2026-08

Sections moved byte-for-byte from [WORK_LOG.md](../WORK_LOG.md) by `loom-daemon work-docs archive`.

### 2026-08-23

- **PR #160**: fix: replace invalid gh --json field 'merged' with 'mergedAt'
- **Issue #158** (closed): verdict-staleness-guard.sh: 'merged' is not a valid gh pr view JSON field, breaks entire Stale-Verdict Sweep
- **Issue #157** (closed): verdict-staleness-guard.sh fails on every invocation: invalid gh --json field 'merged'

### 2026-08-20

- **PR #156**: egress: gate the public completion feed on repo visibility (fail closed on an absent tag)
- **Issue #155** (closed): egress: gate the public completion feed on repo visibility (fail closed on an absent tag)

### 2026-08-17

- **PR #154**: fix: add ThrottleInterval to macOS LaunchAgent plist
- **Issue #153** (closed): macOS LaunchAgent has no KeepAlive — a clean exit on a transient sqlite failure left safehoused down 24h (parity with systemd Restart=always)
- **PR #151**: refactor: deduplicate completion_meta() test helper into test_support
- **Issue #149** (closed): Deduplicate identical completion_meta() test helper (egress.rs + rpc.rs)

### 2026-08-16

- **PR #147**: refactor: consolidate exponential-backoff formula into shared backoff module
- **Issue #146** (closed): Consolidate duplicated exponential-backoff formula (egress.rs + main.rs)
- **Issue #144** (closed): Guard false positive: worktree-write-confinement denies a read-only python3 heredoc with no file writes
- **Issue #143** (closed): Guard false positive: worktree-write-confinement-unresolved-var denies mktemp-scoped scratch dirs
- **PR #142**: refactor: consolidate test-only Envelope builders into test_support::envelope
- **Issue #140** (closed): Deduplicate five test-only Envelope-builder helpers scattered across rpc.rs, egress.rs, envelope.rs, mailbox.rs
- **Issue #138** (closed): Guard false-positive: worktree-write-confinement-unresolved-var blocks the standard mktemp-scoped-cleanup smoke-test idiom
- **Issue #137** (closed): Guard false-positive: worktree-write-confinement denies read/no-op Python heredocs

### 2026-08-15

- **Issue #134** (closed): Guard false-positive: worktree-write-confinement denies python3 heredocs that write nothing
- **Issue #133** (closed): Guard false-positive: worktree-write-confinement-unresolved-var denies mktemp -d smoke-test idiom
- **PR #132**: docs: drop stale spikes/ workspace reference from CLAUDE.md
- **Issue #129** (closed): Fix stale spikes/ reference in CLAUDE.md after #127 removed it
- **Issue #131** (closed): Guard friction: worktree-write-confinement-unresolved-var repeatedly blocks mktemp-based scratch config files for safehoused smoke tests
- **Issue #130** (closed): Guard false positive: write-confinement misparses Python comparison operators in heredocs as shell redirects
- **PR #127**: chore: remove spikes/qj-coldstart, drop it from workspace members
- **Issue #125** (closed): Remove spikes/qj-coldstart: throwaway spike whose validation work is done and archived
- **Issue #123** (closed): Auditor: guard false-positive on read-only python3 heredoc (worktree-write-confinement)
- **Issue #122** (closed): Auditor: guard false-positive on mktemp -d + heredoc write (worktree-write-confinement-unresolved-var)
- **Issue #120** (closed): Guard false positive: worktree-write-confinement blocks read-only python heredocs
- **Issue #119** (closed): Guard false positive: worktree-write-confinement-unresolved-var blocks mktemp+rm -rf idiom
- **Issue #117** (closed): Guard false-positive: read-only python3 heredoc denied as catastrophic worktree-write-confinement
- **Issue #116** (closed): Guard false-positive: mktemp -d smoke-test tmpdirs denied as worktree-write-confinement-unresolved-var
- **Issue #114** (closed): Guard-decision review: worktree-write-confinement-unresolved-var on mktemp-based scratch dirs — confirm keep-flagged
- **Issue #113** (closed): Guard: worktree-write-confinement misfires on quoted heredocs containing Python comparison operators (>)
- **Issue #109** (closed): Recurring DCO sign-off failures: commit.signoff knob unset + Guide's --signoff regressed
- **PR #110**: fix: set commit.signoff knob, restore Guide --signoff, wire regression test
- **Issue #105** (closed): Deduplicate the test-only tempdir() helper in mailbox.rs and egress.rs
- **PR #106**: refactor: dedupe test-only tempdir() helper into shared test_support module
- **PR #103**: feat: add config schema-version drift check and daemon version in RPC status

### 2026-08-10

- **Issue #95** (closed): loom emits a "digest" envelope type that no safehoused version knows — and unknown types are rejected rather than degraded to chat
- **PR #96**: feat(envelope): accept `digest` and degrade unknown types to chat

### 2026-08-07

- **Issue #91** (closed): PreToolUse wiring bypasses the guard-destructive.sh dispatcher, contradicting its own design doc
- **PR #92**: fix: wire PreToolUse Bash guard through the Loom dispatcher

### 2026-08-06

- **Issue #85** (closed): safehoused cannot distinguish 'room is quiet' from 'cut off' — expose last_event_received_at over the RPC socket
- **PR #87**: feat: expose sync liveness/staleness over the RPC socket
- **Issue #82** (closed): Guide role docs-maintenance commits missing --signoff again (regressed by fa2751d)
- **PR #83**: fix(loom): re-apply --signoff to Guide's docs-maintenance commit
- **Issue #79** (closed): safehoused wedges silently on a hung Matrix sync — 11h pulse outage, launchd cannot detect it
- **PR #78**: fix: block Guide docs-maintenance commits with excluded WORK_LOG entries
- **Issue #76** (closed): Guide docs-maintenance PR #75 regressed the #72 self-referential WORK_LOG fix
- **PR #74**: docs: Guide document maintenance update
- **Issue #72** (closed): Guide's docs-maintenance PR creates a self-referential churn loop with no fixed point
- **PR #73**: fix(loom): sign off Guide role's docs-maintenance commit
- **Issue #71** (closed): Guide role docs-maintenance commits fail the DCO sign-off check
- **PR #70**: docs: Guide document maintenance update
- **PR #69**: docs: Guide document maintenance update
- **PR #67**: docs: Guide document maintenance update

### 2026-08-05

- **PR #66**: docs: Guide document maintenance update
- **PR #65**: docs: Guide document maintenance update
- **PR #64**: docs: Guide document maintenance update
- **PR #63**: docs: update WORK_LOG and WORK_PLAN
- **PR #62**: docs: Guide document maintenance update
