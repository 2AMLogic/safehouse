# Work Log Archive — 2026-10

Sections moved byte-for-byte from [WORK_LOG.md](../WORK_LOG.md) by `loom-daemon work-docs archive`.

### 2026-10-03

- **PR #217**: docs: new-thread voice notes cannot address a persona (#206)
- **Issue #206** (closed): envelope §5.1: a transcribed voice note can never explicitly address a persona (the 🎙 prefix defeats the leading-@token match)
- **Issue #192** (closed): Guard friction: worktree-write-confinement/rm-scope-unresolved-var deny a function-scoped mktemp+rm/redirect idiom (read_ci_checks, PR #102, 2026-08-18..20)

### 2026-10-02

- **PR #216**: safehoused: *_file credential references and redacting --print-config (#215)
- **Issue #215** (closed): config.toml holds four cleartext secrets with no credential-reference or token-auth option, and no redaction-safe way to read it

### 2026-10-01

- **PR #214**: feat(safehoused): describe attachments; fetch_media serves one on request
- **PR #213**: Sanitize Markdown link/image URL schemes in envelope rendering
- **PR #207**: feat(safehoused): send_image op — post an image as m.image
- **PR #211**: docs(config): trim with ffmpeg -t in the whisper wrapper example, not whisper-cli -d
- **PR #199**: feat(safehoused): render envelope bodies' Markdown into formatted_body, escaped
- **PR #210**: docs(safehoused): state transcription's real resource bounds
- **PR #208**: feat(safehoused): leave a room when alone; add a leave socket op (#201)
- **PR #203**: feat(safehoused): transcribe m.audio voice notes locally before envelope synthesis
- **PR #202**: feat: refuse to boot a federated homeserver without an invite allowlist
- **PR #197**: feat: surface Matrix addressing metadata on check; send thread_root (#194)
- **PR #196**: feat(safehoused): make the unknown-persona ack switchable (#195)
- **Issue #212** (closed): markdown_html: filter link and image URLs (javascript:, remote <img>) instead of relying on clients
- **Issue #209** (closed): transcribe: whisper.cpp -d pads short audio — the documented '-d {max_millis}' makes every note cost max_seconds
- **Issue #205** (closed): safehoused: transcription's resource bounds are weaker than documented (sync-loop stall, post-hoc size cap)
- **Issue #201** (closed): Leave a room when the daemon is its only member; add a leave socket op
- **Issue #200** (closed): Transcribe voice notes (m.audio) to text for agents, locally (whisper.cpp)
- **Issue #198** (closed): Add `homeserver_mode` config (sealed/federated): mandatory invite_allowlist + configurable persona-ack
- **Issue #194** (closed): Surface Matrix addressing metadata on mailbox entries (mentions, pills, reply-to, thread root)
