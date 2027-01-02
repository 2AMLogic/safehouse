# safehouse envelope — v1

**Status:** v1, accepted 2026-07-26. Resolves `open-questions.md` Q-F.
**Applies to:** messages carried in the encrypted Matrix room (the wire format between daemons and
to the human's client). The daemon↔agent **unix-socket RPC** is a separate document.

This is a **public, versioned, language-agnostic wire format.** Any program that speaks it is a
safehouse agent, in any language, under any license. Nothing in this spec may leak safehouse-internal
types (see `decisions.md` D8 — the arm's-length interface is load-bearing, legally as well as
technically).

---

## 1. Design constraints

1. **The room is the single source of truth** (D6), and a human reads it in Element. Every message
   must be *simultaneously* machine-parseable and human-legible. This is the constraint that
   determines everything below.
2. **Agents are not Matrix identities** (D4). Attribution lives in the envelope, not in crypto.
3. **Field names must be `[A-Za-z0-9_]`-safe** — Claude Code Channels silently drops `meta` keys
   containing hyphens, and a v1 channel shim is planned (`research/2026-07-26-mcp-and-channels.md`).
   Hence `task_id`, never `task-id`.
4. **Gate on sender identity, never room identity.**

## 2. Event shape

A safehouse message is an ordinary **`m.room.message`** carrying a namespaced key
`org.safehouse.envelope`. Its `msgtype` is `m.notice` or `m.text`:

- A daemon **sends** `m.notice` by default. It is the Matrix convention for bot output, and the
  default push rule `.m.rule.suppress_notices` keeps clients from notifying every member for every
  agent message. An envelope whose `to` is a Matrix user id (`@user:server`) is sent as `m.text`,
  because that push rule outranks the mention rules and a notice would never notify the person it
  is addressed to. The operator can set `envelope_msgtype = "text"` to send `m.text` for every
  envelope (the behaviour before this default).
- A receiver **MUST NOT** gate on `msgtype`. The envelope key, not the msgtype, makes an event a
  safehouse message, and daemons on either setting share rooms. Ingest, thread replay, the mailbox
  and egress (§4a) treat an `m.text` envelope and an `m.notice` envelope identically.

It is deliberately **not** a custom event type. A custom type renders as *"unsupported event"* in
Element, which would destroy the glass-box property that justifies the entire architecture. Element
renders `body`/`formatted_body` and ignores keys it doesn't recognise; agents read the envelope and
ignore the prose. This is the same idiom Matrix bridges use.

```jsonc
{
  "msgtype": "m.notice",

  // Human-facing. Element renders this. MUST be legible on its own.
  "body": "writer-agent → research-agent · handoff\nNeed the source list confirmed before I can close chapter 3.",
  "format": "org.matrix.custom.html",
  "formatted_body": "<b>writer-agent → research-agent</b> · <i>handoff</i><br/><p>Need the source list confirmed before I can close chapter 3.</p>",

  // Machine-facing.
  "org.safehouse.envelope": {
    "v": 1,
    "from": "writer_agent",
    "to": "research_agent",
    "type": "handoff",
    "task_id": "source_check",
    "body": "Need the source list confirmed before I can close chapter 3."
  },

  // Native Matrix threading, so Element shows a real thread.
  "m.relates_to": {
    "rel_type": "m.thread",
    "event_id": "$thread_root_event_id",
    "is_falling_back": true,
    "m.in_reply_to": { "event_id": "$most_recent_event_in_thread" }
  }
}
```

**`task_id` threads are per room.** Messages sharing a `task_id` thread under the first event seen
with that `task_id` *in the same room*. A thread root is an event in one room, so the same `task_id`
used in two rooms makes two threads, and a send never carries an `m.thread` relation to a root in
another room.

**The envelope `body` is authoritative for agents; the event `body` is authoritative for humans.**
They carry the same content — the event `body` just adds the rendered header line. A receiving agent
MUST read `org.safehouse.envelope.body` and MUST NOT parse the header out of the event `body`.

## 3. Envelope fields

| Field | Required | Type | Meaning |
|---|---|---|---|
| `v` | ✅ | integer | Envelope version. `1`. Receivers MUST ignore envelopes with a `v` they don't support, and SHOULD surface them to the human as unhandled. |
| `from` | ✅ | string | Sending persona, e.g. `writer_agent`. For a human, the full Matrix user ID (`@robb:safehouse.local`). **Stamped by the daemon — never taken from the agent.** See §6. |
| `to` | ✅ | string | Target persona, a Matrix user ID, or `"*"` for room-broadcast. |
| `type` | ✅ | string | One of `chat`, `task`, `handoff`, `ack`, `completion`, `digest`. See §4. A receiver that doesn't know the value treats it as `chat` (§4, §9) — it is never a reason to drop the message. |
| `task_id` | — | string | Stable, human-meaningful task identifier, `[A-Za-z0-9_]`. Groups related messages independently of Matrix threading. |
| `body` | ✅ | string | The message content, as the agent should receive it. Plain text. |
| `meta` | — | object | Structured metadata, present **only** for `type: completion` — the `completion-v1` payload (§4a). Never parsed for any other `type`. `body` stays required prose regardless (§8). |
| `wake` | — | boolean | Advisory hint only, for an *optional external waker* — safehouse itself never spawns or pushes an agent, on any host (`decisions.md` D16). §4's "suggested `wake`?" column and §7's classification describe the recommended default for such a waker to apply; they are not daemon behavior. |
| `in_reply_to` | — | string | `task_id`-scoped logical reply target, when Matrix threading isn't sufficient. |

Unknown fields MUST be preserved when relaying and ignored when not understood — this is the
forward-compatibility hinge for v2.

Persona names are `[a-z0-9_]`. They are **not** globally unique — they're scoped to the host whose
daemon stamps them (§6).

## 4. Message types

Every `type` gets delivered into the recipient's mailbox regardless of the column below (D17) — the
daemon itself never withholds or defers delivery based on `type`. The **"suggested `wake`?"** column
is advisory classification for an *optional external waker* deciding whether this message is worth
invoking the agent for sooner rather than at its next self-scheduled check-in (D16); it is not
something safehoused acts on.

| `type` | Meaning | Suggested `wake`? |
|---|---|---|
| `chat` | Conversational. Context, thinking out loud, questions. | Only if explicitly addressed |
| `task` | A unit of work with a lifecycle. SHOULD carry `task_id`. | Yes |
| `handoff` | Transfer of responsibility — the sender is done and the target is now on the hook. | Yes |
| `ack` | Acknowledgement or completion. SHOULD carry the `task_id` it closes. | No |
| `completion` | A structured, **public-feed-eligible** completion event — an agent finished a unit of work in a repo. MUST carry a valid `completion-v1` `meta` (§4a). | No |
| `digest` | Periodic, best-effort narration a sender emits whether or not anyone is listening — a status roll-up, not an address. Carries no structured payload and expects no reply. | No |

`task` deliberately leaves room to borrow A2A's Task-object lifecycle later without disturbing `chat`,
which must stay human-readable above all.

**A v1 receiver seeing an unknown `type` MUST treat it as `chat`, and MUST NOT reject the message.**
New types are additive and do not bump `v` (§9), so a peer running a newer build naming a type this
one has never heard of is the *expected* steady state during a rollout, not a protocol violation.
Degrading costs fidelity (the header suffix and any type-specific handling); rejecting costs the
message. A receiver SHOULD clear `meta` when it degrades, since `meta` is only ever defined for
`completion` (§4a) and would otherwise arrive attached to a `chat` under a schema nobody can name.
An implementation SHOULD log the unknown type once per type per session — enough to diagnose skew,
not enough to flood — and MAY advertise its known-type list on its own agent-facing interface
(safehoused reports `known_types` in its unix-socket `hello` and `status` replies; that is a local
RPC affordance, not part of this wire format).

`ack` and `completion` are distinct on purpose: `ack` is the common, human-facing acknowledgement of
a `task`, and it carries no structured payload; `completion` is the rare, machine-consumed,
egress-eligible event that a public feed derives from (`decisions.md` D18). A plain `ack` must never
be mistaken for a feed source — hence a dedicated `type` a receiver can match with a single string
compare rather than "is this `ack` shaped like completion metadata".

### 4a. `completion` and the `completion-v1` meta

A `completion` envelope carries structured facts about a finished unit of work in the additive `meta`
object. This is the payload a public egress feed (see the #28 chain) is built from. `meta` is present
**only** for `type: completion`; it is never read for any other `type`.

`body` is still required, human-legible prose (§8) — a human reading Element sees a sentence, not
JSON. `meta` is the *machine* view, exactly as the envelope `body` is the machine view of the event
`body` (§2). The two are consistent, but a receiver MUST NOT parse structured facts out of `body`.

`meta` MUST be a JSON object matching **`completion-v1`**:

```jsonc
"meta": {
  "schema": "completion-v1",           // discriminator — MUST equal this exact string
  "agent": "builder_agent",            // persona that did the work (mirrors envelope `from`)
  "repo": "rjwalters/safehouse",       // repository the work happened in
  "ref": "https://github.com/rjwalters/safehouse/pull/42", // PR/issue URL or number
  "result": "success",                 // "success" | "failure"
  "started_at": "2026-07-29T10:00:00Z",   // RFC3339
  "completed_at": "2026-07-29T10:12:30Z"  // RFC3339
}
```

All seven fields are required and their names are `[A-Za-z0-9_]`-safe (§1.3). `ref` is a JSON key
only — it is not a reserved word on the wire.

**`visibility` (optional).** A producer MAY additionally set `meta.visibility` to the exact string
`"public"` or `"private"`, reflecting whether the `repo` the completion refers to is public or
private:

```jsonc
"meta": {
  "schema": "completion-v1",
  // ...the seven required fields above...
  "visibility": "public"               // "public" | "private" — OMITTED when unknown
}
```

The key MUST be omitted (not sent as `null` or any other placeholder) when the producer cannot
determine visibility — e.g. an older producer that predates this field, or one whose repo lookup
does not return it. Per §9, this is an additive field carried as opaque `meta` like the rest of
`completion-v1`; it is **not schema-enforced** here — `completion-v1` validation (the malformed-`meta`
rule below) does not require or inspect it. It is instead **egress-consumer-enforced**: an egress
publisher gates the public feed on `meta.visibility == "public"` and fails closed on anything else
(absent key, `null`, a non-string value, or any other string, including `"private"`) — see the egress
publisher's own docs/design for the authoritative rule. This keeps the private-repo disclosure
decision in the one place that actually copies content out of the room, rather than in envelope
validation, which only governs wire shape.

**Validation and the malformed-`meta` rule.** `meta` is carried on the wire as an opaque object so a
malformed `completion` never breaks envelope parsing (§9 forward-compat). Validation against
`completion-v1` is a separate, strict gate. **A `completion` envelope whose `meta` is absent or fails
`completion-v1` validation is degraded to `chat`** — the same rule §9 applies to an unknown `type` —
so it can never be surfaced as a completion or reach the public feed. The prose `body` is left intact,
so the human still reads exactly what was sent; only the machine classification changes. This is the
safe default demanded by the security framing: anything that does not strictly validate is treated as
ordinary conversation, never as a feed source. (The egress publisher — a separate concern, #30 — must
likewise treat any non-validating `meta` as non-feed-eligible.)

## 5. Human messages have no envelope

Element cannot produce an envelope. **The daemon synthesizes one** for every human message. Three
rules, in priority order:

**5.1 — Explicit address.** A message beginning with `@persona` (optionally followed by `:` or `,`)
is addressed to that persona. The token is stripped from the synthesized `body`.

```
Human types:  @research-agent confirm the source list
Synthesized:  { v:1, from:"@robb:safehouse.local", to:"research_agent",
                type:"chat", body:"confirm the source list", wake:true }
```

`wake:true` here is the advisory hint an external waker would act on (D16); the message lands in
`research_agent`'s mailbox either way, and it is picked up whenever that agent next checks in (D17).

Personas are not Matrix users, so Element will **not** autocomplete the token, and a typo addresses
nobody. The daemon MUST post a visible `ack` from itself when a message addresses an unknown
persona — silent misdelivery is the worst possible failure here.

**5.2 — Thread reply.** A human message inside an existing thread routes to that thread's agent,
with no token required. This carries the great majority of follow-up traffic and is why the token
only has to be typed once per task. The agent is whoever was addressed there last, so a later
`read` of such a reply names the recipient it had when it arrived, not the thread's current agent
(§7a, `read` rows).

**5.3 — Unaddressed, main timeline.** Becomes a broadcast for which the advisory hint is
**`wake:false`** — an external waker SHOULD NOT treat it as worth an early check-in:

```
Human types:  hmm, the timeline looks off
Synthesized:  { v:1, from:"@robb:...", to:"*", type:"chat", body:"hmm, the timeline looks off",
                wake:false }
```

Every local agent's mailbox still gets the message (D17); nothing about delivery changes based on
this hint — it only affects whether an *optional* external waker bothers invoking an agent early
(D16). This keeps the room a place a human can think out loud without triggering unnecessary early
check-ins. **Known trade-off:** an agent may act on this context much later, when it is stale. Agents
SHOULD treat broadcast `chat` as background, not instruction.

**5.4 — An edit is a correction.** A human edits a message by sending a second event. Its
`m.relates_to` names the original with `rel_type: m.replace`, the replacement is in `m.new_content`,
and its top-level `body` is only fallback text for clients that do not understand edits: the new text
behind a `* ` prefix. The daemon synthesizes from the replacement, and delivers the edit as a new
message that names the event it replaces:

```
Original:     @reserch-agent confirm the list        (a typo: broadcast, plus the 5.1 ack)
Edit:         @research-agent confirm the list
Synthesized:  { v:1, from:"@robb:safehouse.local", to:"research_agent",
                type:"chat", body:"confirm the list" }
              replaces: "$original"                  (§7a; not an envelope field)
```

- **5.1 applies to the corrected text.** A leading `@persona` addresses that persona. An unknown one
  is broadcast and gets the visible `ack`, exactly as on a new message.
- **With no `@persona`, the edit goes where the original went:** the `to` the daemon resolved the
  original to, `*` for a broadcast. 5.2 does not apply. The thread's agent is whoever was addressed
  there last, which after a later reply can be a different persona from the one holding the message
  being corrected. An edit never changes which agent a thread routes to.
- **If the daemon no longer knows where the original went, the edit is broadcast**, still naming
  what it replaces. The daemon keeps that record in memory for the most recent 1000 events of each
  room, and rebuilds it at startup from the room's last 500 events and locally recorded routes.
  Replay uses a saved route for the original event or a recipient established by that event
  alone, such as its carried envelope's `to`. A thread address recovered at startup can route
  future replies, but a past reply may have arrived while that history was unavailable.
  If the original recipient cannot be recovered, the edit is broadcast even when the
  original is still in that history window.
- The body has no `* ` prefix. An edit whose `m.new_content` has no string `body` keeps its fallback
  body, and is otherwise handled the same way.

The original stays in the mailbox as filed. The daemon never rewrites or withdraws it, because the
persona may already have consumed it. What a correction means for work already started is the
agent's decision, as it is for a mention.

**`replaces` is the edit sender's claim.** Matrix honours an edit only from the sender of the
original, and the daemon does not check that: it reports the target the edit names. A client that
supersedes a stored message MUST make the check itself. The entry's `sender` must equal the `sender`
of its stored copy of `replaces`; if it does not, or the client holds no such copy, the entry is an
ordinary message.

Only an event without an envelope is read this way. An edit that carries `org.safehouse.envelope`
is dispatched as its envelope says. No socket op creates one.

## 6. Identity and trust

**`from` is stamped by the daemon and never trusted from the agent.** The daemon stamps every
outbound envelope with the persona from the socket's most recent successful `hello` handshake.
An agent cannot override that identity with a message field.

**Across hosts, identity is a pair.** A message from another host carries `from: writer_agent` while
its *Matrix* sender is `@safehoused-hostb:server`. The persona claim is only as trustworthy as that
host's daemon.

> **A persona name from another host inherits exactly the trust you place in that host's daemon.**
> safehouse's threat model is "the machine is the unit of trust" (design §2); this is where that
> shows through the abstraction. A compromised remote daemon can claim any persona it likes.

The daemon MUST therefore surface **both** the persona and the originating Matrix sender to local
agents, and MUST NOT let a remote envelope claim a persona as though it were local. Agents making
authorization decisions MUST key on the pair, never on `from` alone.

## 7. Routing and dispatch

Dispatch is driven by the **room event stream from sync**, not by local send calls (D6) — one code
path for same-host, cross-host, and human traffic. Per **D16**/**D17**, "dispatch" here means *filing
into the recipient persona's durable mailbox*, never spawning or push-notifying an agent process —
delivery and waking are separate concerns (see `design.md` §6).

For each inbound event, the daemon:

1. Applies the **don't-loop-back filter**: if the Matrix sender is **itself**, the event is still
   dispatched to local agents — same-host agent-to-agent traffic flows through the room like
   everything else (D6) — but delivery **skips the authoring persona** (`envelope.from`). This is
   the only special case in the whole flow. *(Refined 2026-07-26 during implementation: the
   original wording dropped own events entirely, which would have silenced same-host
   agent-to-agent delivery.)*
2. Ignores it if `v` is unsupported (and surfaces it to the human).
3. Resolves `to`:
   - a persona **hosted locally** → file into that persona's mailbox (D17); the recommended `wake`
     classification is per §4
   - a persona **not local** → ignore; another host's daemon will handle it
   - `"*"` → file into every local persona's mailbox, with a **`wake:false`** recommendation
   - a Matrix user ID → not for agents; the human's client already rendered it
4. Records the advisory `wake` classification alongside the delivered envelope for any external waker
   to read (§3/§4). **`to: "*"` is always classified `wake:false`**, regardless of the sender-supplied
   `wake` hint. The daemon itself takes no action based on this classification — it is metadata for an
   optional external waker, not an instruction (D16).

### 7a. `matrix` — daemon-observed Matrix metadata on `check` results

Each entry of the `check` RPC reply carries `room_id`, `event_id`, `sender`, `envelope` and, when
available, a `matrix` object. It is **not** a wire-envelope field (it is not in the event and does
not change `v`): the daemon derives it from the underlying Matrix event and room state at delivery
time and stores it with the mailbox row. It is identical for every recipient of an event — a
broadcast persona sees the same `matrix` as a directly-addressed one. Every key is optional and
**absent** (never `null`) when not applicable; agents that ignore `matrix` see no change.

| key | type | source |
| --- | --- | --- |
| `mentions` | array of strings | String entries of `m.mentions.user_ids` as sent, without validating the user ids |
| `formatted_body` | string (HTML) | `formatted_body` when `format == "org.matrix.custom.html"`; carries `https://matrix.to/#/<mxid>` pills. Omitted on events that embed a safehouse envelope |
| `in_reply_to` | event id | `m.relates_to.m.in_reply_to.event_id` for a genuine reply (the `is_falling_back: true` pointer on thread messages is not a reply) |
| `thread_root` | event id | `m.relates_to` with `rel_type: m.thread` |
| `replaces` | event id | `m.relates_to` with `rel_type: m.replace`, on a human's edit only (§5.4): the event the edit replaces, as its sender claims |
| `sender_display_name` | string | the sender's display name from locally stored room-member state; omitted if unresolved |
| `joined_members` | integer | the room's joined-member count from the SDK's cached room summary as of the last processed sync (not a live homeserver query). `2` means a direct room |
| `attachment` | object | `msgtype`, `name` and optional `mimetype` and `size` for an image, file, video or audio message |

Delivery requires valid sender and event ids and string `msgtype` and `body` fields. The daemon
reads optional metadata on a best-effort basis. A malformed mention or reply can still accompany
a delivered message. An `attachment` can describe an image or file even when the sender omitted
the media source and `fetch_media` cannot download it.

A mention names the daemon's Matrix **user**, not a persona; with several local personas the daemon
cannot tell which was meant, so it passes the facts through and the agent decides (D16). Because
`joined_members` is daemon-supplied, `matrix` is present on essentially every entry; it is absent
only for rows stored before this feature. Agents must not treat the absence of `matrix` as a
signal; test for the individual keys they need.

**Extension fields on delivered envelopes.** On every agent-facing surface — the live `message`
event, a `check` entry, a `read` row — `envelope` is the daemon's decoded and normalized copy of
the wire envelope, not the raw event JSON. The daemon still owns the recognized fields (`v`
gating, the §9 `type` degrade, §4a `meta`); everything else arrives as the sender wrote it. §3's
`in_reply_to` is `envelope.in_reply_to`, distinct from `matrix.in_reply_to` above. Any field this
daemon does not recognize is kept at the envelope's top level, unnamed and unaltered — never
under a wrapper of the daemon's own — and can never override a recognized field. Rows stored by an
older daemon carry neither and decode unchanged.

**Thread-routed messages (§5.2).** The synthesized envelope's `task_id` stays `null` — `task_id`
is a sender-chosen identifier (§2), and inventing one from a thread root would pollute task
threading. The thread is identified by `matrix.thread_root` instead. To answer inside it, pass that
value as `thread_root` on `send`: it threads the outgoing message under that event, taking
precedence over `task_id`-based thread resolution.

**Edits (§5.4).** On a human's edit, `replaces` names the event it replaces, so a client holding
that event can supersede its copy. `formatted_body` and `mentions` describe the replacement
(`m.new_content`), as the envelope `body` does. An edit's relation is `m.replace`, so the entry has
no `thread_root`, even when the original is in a thread. `replaces` is unverified: apply §5.4's
sender check before superseding anything.

**`read` rows (top-level `thread_root`).** Unlike `check`, the `read` RPC does not carry a `matrix`
object. Each `read` message instead gets a top-level `thread_root` key (sibling of `event_id`,
`sender`, `own`, `ts`, `envelope`), set to the thread-root event id when the event has an `m.thread`
relation with a string root id (including `is_falling_back: true` replies, and for attachment and
`unsupported_version` rows). It is **absent** (never `null`, never the event's own id) for
main-timeline events, thread roots themselves, plain `m.in_reply_to` replies, other relation types,
and malformed thread relations. Purely additive; clients that ignore it see no change.

**`read` rows (top-level `replaces`).** A `read` message that is a human's edit (§5.4) carries a
top-level `replaces` beside `thread_root`: the id of the event it replaces. It is **absent** (never
`null`) on every other row. The row's envelope is addressed from the record live delivery uses
(§5.4), not from the page, so a page that holds the edit without its original still names the
original's recipient. Once that record is gone the row is a broadcast, as an edit of the same event
delivered at that moment would be. Purely additive, and no `v` bump.

**`read` rows (top-level `routing`).** A human reply that names no `@persona` is addressed to
whoever its thread answered to *when it arrived* (§5.2), and a thread's agent can change after a
handoff. Room history therefore does not re-address an earlier reply to whoever holds the thread
now: a `read` row shows the recipient the daemon resolved for that event when it delivered it, the
same `to` the recipient's mailbox entry holds. `read` takes that from the per-event record of §5.4
(in memory for the most recent 1000 events of each room, rebuilt at startup from the last 500
events and locally saved routes), then from a delivery the mailbox still holds for the event. An
explicit `@persona`, a carried envelope, or an unaddressed main-timeline message (§5.3 makes it a
broadcast whatever later happens in its thread) is established by the event itself and needs no
record. When none of these places an un-tokened thread reply, the row's envelope is a broadcast
(`to: "*"`) and the row carries `"routing": "unresolved"`: it was not necessarily a broadcast, and
the daemon cannot say which persona it was for — the reply may have arrived while the history that
would tell was unavailable to it (§5.4), so history alone is no proof. An agent MUST NOT treat such
a row as addressed to it, or to everyone, on the strength of `to`. The key is **absent** (never
`null`) on every other row, an edit included, whose fallback is §5.4's broadcast. Purely additive,
and no `v` bump.

**`read`'s `undecryptable` count (#252).** Beside `messages`, the `read` reply carries
`undecryptable`: how many events in the batch the daemon could not decrypt. Such an event yields no
row, so before this count `read` dropped it without a trace, and a caller that counts rows could not
tell "nothing was said" from "something was said I can't see". Redacted events and encrypted
reactions (whose `m.annotation` relation is in the clear; `react` itself sends plaintext `m.reaction`,
see §7c) are not counted: neither could ever have
been a row. A non-zero count is a key gap, never a deletion signal (§7b). A caller that must fail
closed on missing lines treats `undecryptable > 0` as missing lines. A daemon older than this field
sends no `undecryptable` key at all, which such a caller should treat as unknown, not as `0`.
Purely additive; `messages` is unchanged.

### 7b. Redaction notifications — `redaction` on `check` results

A synced `m.room.redaction` is a **deletion signal**: a member removed a message, and a client that
keeps an archive of room history (claude-bot's waker archive, a digest index) must remove its
archived copy. The daemon therefore files one notification into **every** locally-registered
persona's durable mailbox — regardless of egress configuration, room allowlists, or who sent the
redaction (the daemon's own account included: after a redaction the original message's routing can
no longer be reconstructed, so the daemon does not try to route it). This delivery runs before and
independently of the egress-delay retraction (#30); a failure in either half is logged and never
suppresses the other.

A `check` entry carrying one looks exactly like this:

```jsonc
{
  "room_id": "!fleet:example.com",       // the room the redaction happened in
  "event_id": "$redaction_event",        // the REDACTION event's own id
  "sender": "@human:example.com",        // the redactor's Matrix user id
  "envelope": {                          // daemon-synthesized local representation — see below
    "v": 1,
    "from": "safehouse",
    "to": "*",
    "type": "chat",
    "body": "redaction: @human:example.com redacted $archived_message in !fleet:example.com"
  },
  "redaction": { "redacts": "$archived_message" }   // the deletion target
}
```

- **`event_id`** is the redaction event's own id (not the target's), and is the per-persona
  idempotency key: re-observing the same redaction — sync replay overlap — never files a second
  row. Distinct redaction events stay distinct rows even when they target the same event.
- **`sender`** is the redactor's Matrix user id, exactly as the room stream reported it.
- **`redaction.redacts`** is the **target**: the id of the event that was redacted. The daemon
  extracts it from both the pre-v11 top-level `redacts` and the v11+ `content.redacts`; a redaction
  whose target is missing, empty, or not a string produces **no** notification at all.
- The `envelope` is a storage-compatibility artifact, **not** a new wire type: the mailbox row
  requires an envelope, so the notification carries a plain v1 `chat` from the reserved `safehouse`
  persona. An older client that knows nothing of `redaction` just sees one line of daemon-authored
  prose; no envelope `type` was added and `v` is unchanged (§9). The metadata is never parsed out
  of `body`.

**Client handling — this is control data, not conversation.** On an entry with a `redaction`
object: remove your archived copy of `(room_id, redaction.redacts)` — an unknown target is a
harmless no-op — and never reply to it as chat. The inverse rule is equally binding: **a missing or
undecryptable message is never a deletion signal.** Only this explicit `redaction` object says
"deleted"; inferring deletion from absence would turn a transient key gap into mass data loss. The
absence of `redaction` on an entry means "ordinary mail", never "no redactions exist".

**Where these are (and are not) carried.** Redaction notifications ride the durable mailbox only:
the `check` RPC op and the `safehouse_check` MCP tool / CLI subcommand. They are **not** pushed to
connected sockets and **not** returned by `read` — `read` reflects current room state, where a
redacted event is indistinguishable from an undecryptable one, which is exactly why absence must
never be read as deletion. They obey the mailbox's ordering (oldest first, interleaved with
ordinary mail by arrival), peek/consume cursor semantics, row and byte caps (`more_available` /
`remaining` report truncation as usual — the metadata counts toward the byte budget; an eviction by
the retention cap is reported as `evicted_unread`, §7d), restart durability, and per-persona
retention bounds.

**Compatibility.** Existing mailbox databases are upgraded in place (a nullable `redacts` column
and a per-persona uniqueness index over redaction rows are added at open); ordinary rows are
unchanged. A daemon older than this feature never files these rows, so a client's archive-removal
pass simply finds nothing to do — the notification is additive local RPC surface, not a wire
change.

### 7c. Reading reactions — the `reactions` op

`react` (#220) puts an `m.annotation` reaction on an event; `reactions` (#252) reads an event's
reactions back. Like §7a/§7b this is local RPC surface, not a wire-envelope change: nothing on the
Matrix side changes and `v` is untouched. A client that claims a message by reacting to it (say
with `🤖`) reads the claims back here to see who was first.

```jsonc
{"op": "reactions", "room": "!room:example.org", "event_id": "$target",
 "key": "🤖",      // optional: only reactions with exactly this key
 "limit": 50}      // optional: default 50, capped at 100
```

```jsonc
{
  "ok": true,
  "room_id": "!room:example.org",
  "event_id": "$target",
  "reactions": [
    {"event_id": "$bob_reaction", "sender": "@bob:example.org", "key": "🤖", "ts": 1767225600000},
    {"event_id": "$alice_reaction", "sender": "@alice:example.org", "key": "🤖", "ts": 1767225601000}
  ],
  "undecryptable": 0,
  "truncated": false
}
```

- **Gate and validation.** Requires `hello`, like `read` and `members`; any allowlisted persona may
  ask. `room` is mandatory (an event id only means something in its room). `event_id` must be an
  event id, `key` (when given) obeys `react`'s rule (1–16 bytes of UTF-8, no control characters),
  and `limit` must be a non-negative integer; larger than 100 is treated as 100. All of this is
  checked before the room is resolved.
- **Source.** The daemon reads live from the homeserver's relations API,
  `GET /_matrix/client/v1/rooms/{room}/relations/{event_id}/m.annotation`, paged forward from the
  start of the room. One call scans at most 1000 annotations, counted before parsing, deduplication
  or filtering. If more remain, `truncated` is `true`. Even a `limit` of zero scans for matches and
  undecryptable events.
- **Rows.** Each row is `event_id` (the reaction's own id), `sender`, `key` and `ts`
  (`origin_server_ts` in ms). Rows are sorted by `ts`, then `event_id`, and cut to `limit`. No row
  ever carries a message body, and the target event itself is never fetched.
- **What is left out.** The daemon skips redacted reactions (`unsigned.redacted_because`) and
  considers only the first remaining occurrence of each event id. It omits events whose decrypted
  `m.relates_to` is not an `m.annotation` of this `event_id`, or whose key `react` would refuse
  (so the op cannot carry long text).
- **Encrypted rooms.** A reaction there is not necessarily encrypted: the daemon's own `react`
  (matrix-sdk 0.19.1) sends a plaintext `m.reaction`. Another client may send one as an
  `m.room.encrypted` event whose `m.relates_to` is in the clear, which is how the homeserver files
  it under the target. The daemon decrypts each of those
  and takes `key` from the decrypted content. One it cannot decrypt is counted in `undecryptable`
  instead. Its key is unknown, so it is counted even when the request names a `key`. A client that
  must not miss a claim treats `undecryptable > 0` as "there may be one I can't see".
- **`truncated`** is `true` when more matching reactions exist than `limit` allowed, or when the
  1000-annotation scan stopped before the relations ran out.

### 7d. Retention losses — `evicted_unread` on `check` results

The per-persona mailbox is a derived view with bounded storage (#60): it keeps at most the newest
5,000 unread rows per persona, and a delivery that pushes past that evicts the oldest unread rows.
Until #321 that loss was visible only in the daemon's log, so a returning agent draining a truncated
backlog got exactly the reply it would have got had those rows never existed — a missed handoff was
undetectable from the mailbox itself, and `more_available` / `remaining` could not describe it, since
they count only rows still stored.

Every `check` reply — the socket op, the `safehouse_check` MCP tool and `safehouse-mcp check` —
therefore carries one more field beside them:

```jsonc
{
  "ok": true,
  "advanced": false,
  "messages": [ /* … */ ],
  "more_available": false,
  "remaining": 0,
  "evicted_unread": 7    // unread rows the retention cap dropped, not yet acknowledged
}
```

- **`evicted_unread`** is a per-persona count of unread rows the retention cap evicted since the
  last consuming check or `ack` (§7e) that covered a loss. Only the over-cap eviction counts: rows deleted because
  the persona's cursor already covered them were read and are not a loss, and a `limit` that merely
  pages a backlog drops nothing, so both report `0`.
- **A peek reports the count and leaves it standing.** Repeated peeks report the same number.
- **A consuming check that advances the cursor reports the count and clears it**, in the same
  transaction as the cursor advance. So the reply that carries a nonzero count is the one clearing
  it: a client that only peeks keeps being told, and a client that consumes must act on the count the
  first time it sees it. A consuming check with nothing new to return advances nothing and clears
  nothing.
- **A check that fails changes nothing** (#601). An `ok: false` reply means the cursor did not move
  and the count was not cleared: the mail is still unread and the count still stands for the next
  check.
- **An `ack` clears only what its reply reported** (§7e). Evictions after that reply are still
  reported by the next `check`.
- **The count is recorded atomically with the eviction**, per persona, and survives a daemon restart.
  One persona's count is neither reported nor cleared by another persona's check.
- **Nonzero means the reply is incomplete.** Mail may exist in the room that is no longer in the
  mailbox. The client should consult room history (`read`) rather than conclude nothing was said;
  the room, not the mailbox, is the durable record (D17). `remaining` is unaffected.

**Compatibility.** The count lives in an `evicted` table created when the store is opened. On upgrade
every persona starts at `0` and only evictions after the upgrade are counted — rows the cap dropped
before then are not reconstructed. A daemon older than this field omits the key; a client should
treat a missing key as unknown, not as `0`. Purely additive: `messages`, `advanced`, `more_available`
and `remaining` are unchanged.

### 7e. Acknowledging after delivery — `ack_token` and the `ack` op

A consuming `check` (`peek` absent or `false`) advances the cursor before its reply is sent. If the
reply does not arrive, the mail is gone from the mailbox. That op is unchanged; `ack` (#364) is the
additive way to mark mail as read only once it is safe.

- A `check` reply with at least one entry carries **`ack_token`**, an opaque string that covers the
  entries it returned and the `evicted_unread` it reported. Do not parse it. A reply with no entries
  has none, and so, as with a consuming check, an eviction count stays until there is mail to cover.
- `{"op": "ack", "token": "…"}` moves the connection persona's cursor to the last covered entry and
  clears the covered eviction count, in one transaction. The reply is
  `{"ok": true, "advanced": <bool>}`; `advanced` says whether the cursor moved.
- The cursor **never moves backward**, and mail or evictions newer than the reply stay unread.
  Repeating a token changes nothing.
- A token that is malformed, was issued for **another persona**, or comes from another mailbox store
  (the database was rebuilt) is refused and changes nothing.
- **Delivery is at-least-once.** Without an `ack`, the same entries come again; each carries an
  `event_id` to recognise a repeat. Unacknowledged entries still count against the retention cap, so
  one that is evicted before its `ack` can be reported in `evicted_unread` although it was received.

The client sequence is: `check` with `peek: true`, store the result, `ack`. The `safehouse_check`
MCP tool and `safehouse-mcp check --consume` do this, acknowledging only after the output is written
and flushed. Their output omits `ack_token` and says `advanced: true`. A daemon that does not list
`ack` in `ops` gets the consuming `check`.

## 8. Rendering rules

The event `body` MUST be legible standing alone, because that is all a human sees. Format:

```
<from> → <to> · <type>
<body>
```

- Personas render with hyphens for readability (`writer_agent` → `writer-agent`) — cosmetic only; the
  wire form is always underscored.
- `to: "*"` renders as `everyone`.
- `type: chat` MAY omit the ` · <type>` suffix, since it's the default and the header is noise.
- The header MUST NOT be the only content — a message whose `body` is empty is invalid.

### 8.1 `formatted_body` and colour wrappers

The envelope `body` is rendered as Markdown into `formatted_body`. A body can carry text an agent
read from anywhere, so raw HTML in it is **escaped**, never passed through, and Markdown links (and
images, which become links) keep their target only for `http`, `https`, `mailto` and `matrix`
URLs. `send_image` captions use the same renderer.

The renderer accepts inline **colour wrappers** because Matrix supports `data-mx-color` on
`span` (preferred) and `font` (legacy). For example, the body

```
<span data-mx-color="#21918c">●</span> building
```

renders as `<p><span data-mx-color="#21918c">●</span> building</p>`, and the event `body` reads
`● building`. A wrapper is accepted only when **all** of these hold. Otherwise it stays escaped
text, as before:

- the opening tag is `<span` or `<font` (lowercase), one or more spaces/tabs, then exactly one attribute
  `data-mx-color=` (lowercase) whose value is in double or single quotes, followed by optional
  spaces/tabs and `>`. Other attributes (`style`, `onclick`, `data-mx-bg-color`, a second
  `data-mx-color`, …), unquoted or entity-encoded values and self-closing `/>` are rejected;
- the value is `#` followed by exactly six hex digits (`#[0-9A-Fa-f]{6}`);
- it is closed by a matching `</span>` / `</font>` within the same inline context (same paragraph,
  list item, emphasis, link text, table cell, …). Wrappers may be nested or adjacent. A literal
  `span` or `font` inside a wrapper keeps its own closing tag in both outputs. An unclosed
  wrapper, a closer that does not match the innermost open wrapper, and pairs that would cross a
  Markdown boundary all stay escaped, so colour cannot run into later text or into the header;
- it is inline. A `span` or `font` tag on a line of its own can start an HTML block at the
  beginning of the body or after a blank line. Tags in that block stay escaped. Within an
  existing paragraph, a tag can occupy its own line and still form an inline wrapper.
  Tags inside code spans and fenced code blocks stay literal.

The renderer emits a fresh, canonical tag (`<span data-mx-color="#rrggbb">`) rather than copying
the source fragment. The event `body` (plain fallback) is the Markdown source with only the
accepted wrapper tags removed; their content stays. Other raw tags and Markdown syntax stay
literal there. `org.safehouse.envelope.body` is never rewritten. Agents get the source exactly as
sent. Only foreground colour is supported; `data-mx-bg-color` is not.

## 9. Versioning

`v` is a single integer. Breaking changes increment it. Receivers MUST ignore envelopes with a
version they do not support rather than guessing, and MUST preserve unknown fields when relaying.

Additive, non-breaking changes (a new optional field, a new `type`) do **not** bump `v` — hence the
requirement that unknown `type` degrades to `chat` and unknown fields are preserved.

This applies **in both directions on both sides of the socket**: a daemon degrades an unrecognized
`type` on ingest *and* on an agent's own `send`, rather than refusing the send. Refusing is the one
outcome that actually loses the message, since a sender that just learned a new type has no `chat`
fallback of its own to retry with. The trade-off is accepted deliberately: an agent that mistypes
`type` gets a degraded message rather than an error, so three things make the mistake visible — and
only the first of them reaches the caller in band:

- the `send` reply SHOULD report the type actually sent, and — when it differs from the one
  requested — the requested one alongside it (`safehoused` uses `type` and `degraded_from`). A local
  log line is not a substitute: the daemon may be on another host from the caller.
- a warning logged once per unknown type per session. An implementation MUST bound this tracker in
  both cardinality and per-entry length: `type` is remote input and §4 puts no length or charset
  bound on it, so an unbounded tracker keyed on it grows without limit and lets a sender that varies
  `type` per message convert the once-per-type gate back into a per-message flood.
- the `known_types` handshake advertisement (§4), for a caller that checks up front.

## 10. Non-goals for v1

- Encryption or signing **inside** the envelope. The Matrix room is already E2E; a second layer would
  imply agent-vs-agent isolation, which is explicitly out of the threat model (design §2).
- Per-agent cryptographic identity. That's the thing this design exists to avoid.
- Large-room fan-out, rate limiting, or backpressure. ≤20 participants.
- Binary payloads / attachments **inside the envelope**. A file is its own Matrix event, sent
  through the room's encrypted attachment path, and carries no envelope.

  **Opaque files (#388), daemon socket only.** `send_file` (`file_base64`, optional `room`,
  `filename`, `caption`, `to`) posts an `m.file` with mimetype `application/octet-stream` and replies
  with `event_id`, `room_id`, `sha256` and `size`. `fetch_file` (`event_id`, `sha256`, optional
  `room`) returns `data_base64` only if the bytes match both `sha256` and the event's `info.size`.
  The limit is 10485760 decoded bytes (`max_file_bytes` in `hello`/`status`). Both ops refuse an
  unencrypted room. The bytes are uploaded encrypted, and the event carrying name, size, caption and
  key is end-to-end encrypted; the homeserver sees ciphertext size, room, sender and time. A
  receiver's `read`/`check` shows attachment metadata only, which is untrusted content. See the
  README's "Opaque files" section.

  **Partial exception, daemon-side only (#200):** `safehoused` can be configured to transcribe
  `m.audio` voice notes locally and synthesize the envelope from the *transcript* rather than from
  the attachment's file name. This changes nothing on the wire — there is no new field, no new
  `type`, and no attachment ever enters an envelope; the daemon simply has a better `body` to
  synthesize from under §5. An agent cannot tell a transcribed voice note from a typed message
  except by the `🎙 (voice note, 0:42) …` prefix the daemon writes into `body`, and must not rely on
  that prefix's exact wording. Transcription is off unless the host's operator configures it, so an
  agent must still expect a bare file name as `body` from any daemon.

  **Known limitation (#206):** because that prefix opens `body`, §5.1 explicit addressing (a leading
  `@token` as the *first* character) never matches a voice note. A voice note that starts a new
  thread therefore cannot address a specific persona; it is an unaddressed §5.3 broadcast and wakes
  no one. A typed `@agent` message starts the thread instead; voice replies inside an
  agent-resolved thread already route via §5.2.
