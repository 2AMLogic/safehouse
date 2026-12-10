# Work Log Archive — 2026-09

Sections moved byte-for-byte from [WORK_LOG.md](../WORK_LOG.md) by `loom-daemon work-docs archive`.

### 2026-09-30

- **PR #182**: skills: portable safehouse agent skill + installer (#181)

### 2026-09-29

- **PR #191**: fix: bound safehouse_check replies by size, not just row count (#190)
- **PR #189**: fix: cap safehouse_check backlog by default, signal more_available
- **Issue #190** (closed): safehouse_check default cap is count-based, not size-based — 200 envelopes may still exceed a bounded client's tool-output budget
- **Issue #188** (closed): safehouse_check with no --limit returns unbounded backlog that exceeds MCP client token limits

### 2026-09-27

- **PR #186**: fix(shim): mark and flatten remote-authored room name in list_rooms
- **Issue #185** (closed): list-rooms reply is unfenced, but m.room.name in it is remote-authored untrusted text

### 2026-09-26

- **PR #183**: feat(shim): fence untrusted room content, refuse secret bodies, add invention firewall

### 2026-09-18

- **Issue #176** (closed): Clean up leftover test room loom-room-cutover-scripttest-DELETE-ME on production homeserver
- **PR #175**: feat: script the room-DAG-death cutover (room-cutover.sh)
- **Issue #172** (closed): Room-DAG death is now a recurring failure shape: capture server-side forensics for upstream, and script the room cutover so the third wedge is minutes not days

### 2026-09-15

- **Issue #94** (closed): Host onboarding needs a human on the homeserver, which caps the fleet at the rate an operator can mint Matrix accounts — blocks dynamic scale-out to hundreds of hosts
- **Issue #112** (closed): Guard decision: 'worktree-write-confinement' denies a read-only python heredoc (no writes at all)
- **Issue #24** (closed): Retire the Studio rollback backup once the EC2 homeserver is proven stable
- **Issue #108** (closed): Guard decision: 'worktree-write-confinement-unresolved-var' denies rm -rf on a mktemp-scoped tempdir
- **PR #177**: feat: unattended host onboarding via Matrix admin-room automation (#94)
- **PR #174**: chore(repo-skills): update installed Repo Skills to 0.11.12
- **Issue #159** (closed): verdict-staleness-guard.sh errors on every run: gh pr view has no 'merged' JSON field

### 2026-09-11

- **Issue #101** (closed): Unencrypted claims room + client-side provisioning parity — E2EE black-holed the fleet's peer-claim channel

### 2026-09-09

- **Issue #169** (closed): Narration room v2 rejects all sends: 500 M_UNKNOWN 'no forward extremities' — peer-coordination liveness unknowable

### 2026-09-06

- **PR #171**: fix: normalize operator-premise state before hashing (CLOSED/MERGED churn)
- **Issue #170** (closed): dep-recheck-fingerprint.sh operator-premise: CLOSED vs MERGED state string causes spurious hash churn

### 2026-09-02

- **PR #167**: fix(check-promotion-landed): parse tolerance-window timestamps portably on BSD/macOS date
- **Issue #166** (closed): check-promotion-landed.sh's tolerance-window date math silently degrades on macOS/BSD date
- **PR #165**: fix: check-promotion-landed.sh timeline comparison is direction-insensitive within a tolerance window
- **Issue #164** (closed): check-promotion-landed.sh: timeline comparison is backwards, misdiagnoses legitimately-parked promotions as MISMATCH
