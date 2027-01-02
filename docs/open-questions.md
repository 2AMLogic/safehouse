# safehouse — open questions

The question log. Every question ID stays (other files cite them); each answered one gives its
outcome and a link to where the answer lives. **Q-J, the live integration test, passed on
2026-07-26** — nothing blocks building `safehoused` v0.
Still live: **Q-E**, the `matrix-rust-sdk#5018` watch and store invariant under **Q-B**, **Q-C**, and
the **tuwunel#525** churn watch.

## ✅ Answered

### Q-A. Prior art — BUILD FRESH
Nobody built "one device, many keyless personas, local dispatch"; build fresh on matrix-rust-sdk.
Correction banner: mxlink is **LGPL-3.0** at `etkecc/rust-mxlink`, not AGPL.
→ [Prior-art scan](research/2026-07-26-prior-art.md)

### Q-D. Daemon language / SDK — Rust on matrix-rust-sdk ≥ 0.19
No wrapper crate. matrix-nio (Python) stays ruled out for the crypto-holding daemon
(non-core-team, libolm-era). Agents remain any-language.
→ [D8](decisions.md#d8--license-apache-20-and-no-mxlink-dependency), [Chosen stack](../README.md#chosen-stack-verified-live)

### Q-F. Envelope schema — accepted
An `m.room.message` carrying a namespaced `org.safehouse.envelope` key; `from` is daemon-stamped,
never agent-supplied. → [Envelope v1](protocol/envelope-v1.md)

### Q-G. Headless login + cross-signing — SOLVED
The biggest technical risk is retired: **MSC3967** lets a user's first-ever cross-signing upload skip
user-interactive auth (MSC4190 is appservice-only).
→ [Headless login](research/2026-07-26-headless-login.md),
[D9](decisions.md#d9--safehoused-is-its-own-matrix-user-never-a-device-on-the-humans-account),
[D10](decisions.md#d10--headless-self-bootstrap-no-human-verification-step)

### Q-H. Matrix MCP server — COMPLEMENT, not v0
~30 Matrix MCP repos exist; none proxies to a keyless client. Claude Code Channels is a research
preview — keep it off the v0 critical path; the v1 plan is `safehoused-channel`, a keyless stdio shim.
→ [MCP and Channels](research/2026-07-26-mcp-and-channels.md), [design](design.md)

### Q-I. License — Apache-2.0
mxlink is **LGPL-3.0**, not AGPL as our docs said — the work delta to AGPL was zero. Apache-2.0 with
**no `mxlink` dependency**; the boot and key-custody path is written in-house.
→ [Licensing](research/2026-07-26-licensing.md), [D8](decisions.md#d8--license-apache-20-and-no-mxlink-dependency)

### Q-J. Live integration test — PASSED
Cold start, cross-signing self-bootstrap, warm start and **store-wipe disaster recovery** all passed
live (tuwunel v1.8.2 + matrix-sdk 0.18.0). Landmine: the shutdown path MUST call
`Backups::wait_for_steady_state()`.
→ [Q-J integration test](research/2026-07-26-qj-integration-test.md)

**Phone check addendum (2026-07-26, production stack — recorded only here).** Element X on Android →
tailnet → production homeserver: the human's encrypted message was decrypted and printed by
`safehoused` end-to-end, and the bot's post-join messages decrypt on the phone. Pre-join history is
undecryptable there as expected — **MSC4268** historic-key-bundles remains the open item (only
matters if pre-join history should be readable). Shield check (observed by Robb): **Element X shows
no reduced-trust indicator at all** for the self-signed, never-interactively-verified bot — better
than the "gray shield at worst" prediction. Cosmetic: tuwunel appends a 💕 display-name suffix to
new users by default — disabled via `new_user_displayname_suffix = ""`.

## 🔴 Open

### Q-E. Wake-without-Synapse reliability *(only if the daemon ever sleeps)*
Not needed while the daemon is always-on. If we ever want it to sleep: is Sygnal / UnifiedPush
push-wake of a client-SDK bot reliable and low-footprint at ≤20 users, or does it force staying
online anyway?

## 🟡 Partially answered

### Q-B. Ephemeral-agent history visibility
Largely dissolved by Q-G: the daemon accumulates Megolm keys, stays online, and — with
`BackupDownloadStrategy::OneShot` plus a recovery passphrase — recovers all room keys after a store
loss. Two landmines to watch during Q-J:
- **matrix-rust-sdk#5018**, "Megolm session retrieved from backup incorrectly marked as insecure"
  (<https://github.com/matrix-org/matrix-rust-sdk/issues/5018>). **Outcome, checked 2026-11-14:
  still open** (opened 2025-05-09), with no linked branch or PR and no fixing release. So the fix is
  **not** included in the `matrix-sdk` `0.19.1` pinned in `Cargo.lock`, and the bug stays open here;
  re-check when upgrading `matrix-sdk`. Upstream symptom: a session restored from backup is first
  labelled as from an unknown device with `legacy_session: true`; after a `keys/query` update for the
  sender it flips to `legacy_session: false`, and with "hide messages from insecure devices" enabled
  the message is then hidden. **What to look for in the daemon** (inferred from that report, not
  observed): after a store-loss recovery (`BackupDownloadStrategy::OneShot` plus the recovery
  passphrase), old messages decrypt at first but their `EncryptionInfo`/shield state degrades to
  unverified-sender or insecure once the sender's device keys are fetched, and a strict
  insecure-device filter would drop them. A live store-wipe check (Q-J) should compare shield state
  before and after the first `keys/query`.
- The session-file/database consistency invariant: if the session blob is missing but the SQLite
  store exists, the store is undecryptable — purge and cold-start. A half-written state here is the
  most likely way to brick the daemon.

### Q-C. Human phone client history + key backup
Enable server-side key backup from day one (D10 makes `auto_enable_backups` mandatory anyway).
Still worth confirming hands-on that Element's own verification + backup flow is as smooth as
assumed against our chosen homeserver.

## Churn watch

**tuwunel#525 (ours, filed 2026-07-26):** feature request for MSC4108 QR-code login on top of
tuwunel's native OIDC server (#342). If it lands, phones onboard by QR instead of typed passwords —
but only adoptable if password `/login` keeps coexisting, since the daemon's headless path (D10)
depends on it. Until then: manual sign-in on phones; Element X QR login is impossible on tuwunel.
The lightweight-homeserver landscape moves fast (conduwuit died 2025; continuwuity/tuwunel are young,
~weekly releases; MSC3202 superseded by MSC4326). Because safehouse rides the **client-SDK** path, not
encrypted appservices, we're insulated from the churniest part — and Q-G added two independent
reasons that was the right call: tuwunel's appservice path is **broken** (issue #327, unresolved since
2026-02-22) and **no Rust appservice SDK exists at all** (`matrix-sdk-appservice` on crates.io is a
2022 name placeholder).

**Homeserver recheck (done) → D12, D13** ([research](research/2026-07-26-homeserver.md)): reversed the
provisional pick to **tuwunel ≥ v1.8.2** over continuwuity and produced **D13: sync v2, not sliding sync**.

**Element's "exclude insecure devices" rollout (~Oct 2026): cleared** — a daemon missing the
`EncryptionSettings` non-defaults would have silently stopped working; see the Q-J phone check.
