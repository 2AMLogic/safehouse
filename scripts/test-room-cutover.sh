#!/usr/bin/env bash
# Tests for how scripts/room-cutover.sh reads the create_room reply (issue
# #722): the rollout commands are printed only for a reply that confirms the
# room, and every other outcome ends with "No confirmed room ID" — never with
# a claim that the create failed, because a lost reply does not mean that.
#
# Hermetic: a stub `cargo` stands in for `cargo run -p safehouse-mcp`. It
# records the frame it is handed and the directory it ran in, and answers with
# the case's canned reply and exit status, so nothing is compiled, no socket is
# opened and no room is made.
#
#   scripts/test-room-cutover.sh
#
# The single-quoted strings below are jq programs ($id is a jq variable) and
# messages that quote a command in literal backticks; none is meant to expand.
# shellcheck disable=SC2016
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CUTOVER="$HERE/room-cutover.sh"
T=$(mktemp -d)
trap 'rm -rf "$T"' EXIT
fail() {
	echo "FAIL: $*" >&2
	exit 1
}
pass() { echo "ok - $*"; }

command -v jq >/dev/null 2>&1 || fail "jq not found (the script and these tests both need it)"

# The stub reads its whole stdin before answering, as the shim does, so the
# script's write into the pipe can never race the stub's exit.
mkdir -p "$T/bin"
cat >"$T/bin/cargo" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >>"$STUB_DIR/calls"
pwd -P >>"$STUB_DIR/cwd"
cat >>"$STUB_DIR/frames"
cat "$STUB_DIR/reply"
exit "$STUB_STATUS"
STUB
chmod +x "$T/bin/cargo"

ROOM='loom-fleet "v4"'
INVITE='@cutover-a:example.org @cutover-b:example.org'
ROOM_ID='!Qx7cutoverTest:example.org'
SENTENCE='fail: No confirmed room ID. If the request may have gone out, check `safehouse-mcp list-rooms` before retrying.'

# tool_reply IS_ERROR TEXT — the one line safehouse-mcp prints for a tool call
# (tool_text in safehouse-mcp/src/main.rs).
tool_reply() {
	jq -cn --argjson is_error "$1" --arg text "$2" \
		'{jsonrpc: "2.0", id: 1, result: {content: [{type: "text", text: $text}], isError: $is_error}}'
}
# daemon JQ_EXPRESSION — a daemon reply as the shim renders it into that text:
# pretty-printed JSON. $id is the room ID under test.
daemon() { jq -n --arg id "$ROOM_ID" "$1"; }

# run_cutover REPLY [CARGO_STATUS] [ARG...] — one run against the stub, started
# in FROM and naming the script SCRIPT (by default the direct path). Without
# ARGs it is the live run under test: --yes, a room name and two invitees.
# Leaves the exit status in RC, the streams in OUT and ERR, and what the stub
# saw in $CASE.
SCRIPT="$CUTOVER"
FROM=.
CASES=0
run_cutover() {
	local reply="$1" status="${2:-0}"
	shift
	[ $# -eq 0 ] || shift
	[ $# -gt 0 ] || set -- --yes --room-name "$ROOM" --invite "$INVITE"
	CASES=$((CASES + 1))
	CASE="$T/case-$CASES"
	mkdir "$CASE"
	printf '%s' "$reply" >"$CASE/reply"
	: >"$CASE/calls"
	: >"$CASE/frames"
	: >"$CASE/cwd"
	RC=0
	(cd "$FROM" && STUB_DIR="$CASE" STUB_STATUS="$status" PATH="$T/bin:$PATH" \
		SAFEHOUSED_SOCKET="$T/safehoused.sock" SAFEHOUSE_PERSONA=operator \
		"$SCRIPT" "$@") >"$CASE/stdout" 2>"$CASE/stderr" </dev/null || RC=$?
	OUT=$(cat "$CASE/stdout")
	ERR=$(cat "$CASE/stderr")
}

# The request went to the shim exactly once and was the one create_room frame:
# a reply the script cannot use must never make it ask again.
sent_once() {
	[ "$(cat "$CASE/calls")" = "run --quiet -p safehouse-mcp" ] ||
		fail "$1: expected one 'cargo run --quiet -p safehouse-mcp', got: $(cat "$CASE/calls")"
	jq -es --arg name "$ROOM" '. == [{
		jsonrpc: "2.0", id: 1, method: "tools/call",
		params: {
			name: "safehouse_create_room",
			arguments: {name: $name, invite: ["@cutover-a:example.org", "@cutover-b:example.org"]}
		}
	}]' "$CASE/frames" >/dev/null ||
		fail "$1: expected exactly one create_room frame, the stub read: $(cat "$CASE/frames")"
}

# ran_in NAME DIR — every call the stub received ran in DIR.
ran_in() {
	if [ ! -s "$CASE/cwd" ] || [ "$(sort -u "$CASE/cwd")" != "$2" ]; then
		fail "$1: the shim ran in $(tr '\n' ' ' <"$CASE/cwd"), expected $2"
	fi
}

# confirmed NAME REPLY ID — the reply confirms room ID, so the rollout commands
# are printed with it.
confirmed() {
	local name="$1" id="$3" marker
	run_cutover "$2"
	[ "$RC" -eq 0 ] || fail "$name: expected exit 0, got $RC: $ERR"
	[ -z "$ERR" ] || fail "$name: expected nothing on stderr, got: $ERR"
	sent_once "$name"
	for marker in \
		"created $id" \
		"New room: $id" \
		"export LOOM_SAFEHOUSE_ROOM='$id'" \
		"Environment=LOOM_SAFEHOUSE_ROOM=$id\\n" \
		"[egress] rooms = [\"$id\", ...]" \
		'docs/runbooks/room-cutover.md'; do
		grep -qF -- "$marker" <<<"$OUT" || fail "$name: missing from the rollout output: $marker"
	done
	pass "confirmed: $name"
}

# unconfirmed NAME REPLY DIAGNOSTIC [CARGO_STATUS] — the reply confirms no
# room, so the run stops: non-zero exit (cargo's own status when it failed),
# no rollout commands, what came back shown, and the advice to look first.
unconfirmed() {
	local name="$1" diagnostic="$3" status="${4:-0}" want=1 word
	[ "$status" -eq 0 ] || want="$status"
	run_cutover "$2" "$status"
	[ "$RC" -eq "$want" ] || fail "$name: expected exit $want, got $RC: $ERR"
	sent_once "$name"
	for word in 'New room' 'LOOM_SAFEHOUSE_ROOM' 'Rollout' 'created' "$ROOM_ID"; do
		! grep -qF -- "$word" <<<"$OUT" || fail "$name: stdout reads as a created room ($word): $OUT"
	done
	[ "$(tail -n 1 <<<"$ERR")" = "$SENTENCE" ] ||
		fail "$name: stderr must end with the advice to check list-rooms, got: $ERR"
	grep -qF -- 'fail: create_room was not confirmed: ' <<<"$ERR" ||
		fail "$name: stderr does not report an unconfirmed create_room: $ERR"
	grep -qF -- "$diagnostic" <<<"$ERR" || fail "$name: stderr lost the diagnostic '$diagnostic': $ERR"
	# Nothing may claim the room was not made: that is the claim a lost reply
	# turns into a second room.
	for word in 'create_room failed' 'nothing was created'; do
		! grep -qiF -- "$word" <<<"$ERR" || fail "$name: stderr claims '$word': $ERR"
	done
	pass "unconfirmed: $name"
}

# --- a confirmed room ---------------------------------------------------------
OK_TEXT=$(daemon '{ok: true, room_id: $id, name: "loom-fleet", type: "room", parent_space: null}')
OK_REPLY=$(tool_reply false "$OK_TEXT")
confirmed "the shim's success reply" "$OK_REPLY" "$ROOM_ID"
# Room version 12 IDs carry no server name.
V12_ID='!31hneApxJ_1o-63DmFrpeqnkFfWppnzWso1JvH3ogLM'
confirmed "a room ID with no server name" \
	"$(tool_reply false "$(jq -n --arg id "$V12_ID" '{ok: true, room_id: $id}')")" "$V12_ID"
# Key order and extra fields are the daemon's business.
confirmed "a reply with extra fields, in any order" \
	"$(jq -cn --arg text "$(daemon '{type: "room", room_id: $id, later: [1], ok: true}')" \
		'{result: {isError: false, _meta: {}, content: [{text: $text, type: "text"}]}, id: 1, jsonrpc: "2.0"}')" \
	"$ROOM_ID"

# --- the reply was lost, or the shim could not say ----------------------------
# These are the shim's own messages (safehouse-mcp/src/deadline.rs, read_reply).
unconfirmed "the reply timed out after the request went out" \
	"$(tool_reply true "timed out after 0.5s talking to safehoused at $T/safehoused.sock: connected, but got no reply. The result is unknown: \`create_room\` may have happened. Look (list-rooms, members) before trying again. (SAFEHOUSE_TIMEOUT_SECS changes the limit.)")" \
	'The result is unknown: `create_room` may have happened.'
unconfirmed "the daemon closed the connection" \
	"$(tool_reply true 'daemon closed the connection')" \
	'create_room was not confirmed: daemon closed the connection'
unconfirmed "the request timed out before it was sent" \
	"$(tool_reply true "timed out after 0.5s talking to safehoused at $T/safehoused.sock: could not connect. The \`create_room\` request was not sent. (SAFEHOUSE_TIMEOUT_SECS changes the limit.)")" \
	'The `create_room` request was not sent.'

# --- the daemon refused -------------------------------------------------------
unconfirmed "an invalid invite ID is refused by the daemon" \
	"$(tool_reply true "$(daemon '{ok: false, error: "invalid user id in invite: leading sigil is incorrect or missing"}')")" \
	'invalid user id in invite: leading sigil is incorrect or missing'
unconfirmed "the shim refuses the tool call" \
	'{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"unknown tool: safehouse_create_room"}}' \
	'unknown tool: safehouse_create_room'
# An error result is never a confirmation, whatever it carries: this is the
# daemon's reply for a room it made but could not link (#303).
unconfirmed "an error result that names a room" \
	"$(tool_reply true "$(daemon '{ok: false, partial: true, room_id: $id, error: "room was created, but linking it failed"}')")" \
	'room was created, but linking it failed'
unconfirmed "a success result around a refusal" \
	"$(tool_reply false "$(daemon '{ok: false, room_id: $id, error: "refused"}')")" \
	'"error": "refused"'

# --- a success result with no usable room ID ----------------------------------
unconfirmed "a missing room ID" \
	"$(tool_reply false "$(daemon '{ok: true, name: "loom-fleet"}')")" '"name": "loom-fleet"'
unconfirmed "a null room ID" \
	"$(tool_reply false "$(daemon '{ok: true, room_id: null}')")" '"room_id": null'
unconfirmed "an empty room ID" \
	"$(tool_reply false "$(daemon '{ok: true, room_id: ""}')")" '"room_id": ""'
# This one used to reach the printed `export LOOM_SAFEHOUSE_ROOM=` line.
unconfirmed "an object for a room ID" \
	"$(tool_reply false "$(daemon '{ok: true, room_id: {id: $id}}')")" '"room_id": {'
unconfirmed "a list for a room ID" \
	"$(tool_reply false "$(daemon '{ok: true, room_id: [$id]}')")" '"room_id": ['
unconfirmed "a room alias for a room ID" \
	"$(tool_reply false "$(daemon '{ok: true, room_id: "#loom-fleet:example.org"}')")" '#loom-fleet:example.org'
unconfirmed "a missing ok" \
	"$(tool_reply false "$(daemon '{room_id: $id}')")" '"room_id"'
unconfirmed "an ok that is not the boolean true" \
	"$(tool_reply false "$(daemon '{ok: "true", room_id: $id}')")" '"ok": "true"'

# --- a reply that is not the shim's success wrapping ---------------------------
unconfirmed "a missing isError" \
	"$(jq -cn --arg text "$OK_TEXT" '{jsonrpc: "2.0", id: 1, result: {content: [{type: "text", text: $text}]}}')" \
	'"ok": true'
unconfirmed "a null isError" "$(tool_reply null "$OK_TEXT")" '"ok": true'
unconfirmed "an isError that is not the boolean false" "$(tool_reply '"false"' "$OK_TEXT")" '"ok": true'
unconfirmed "a text that is not JSON" "$(tool_reply false "created $ROOM_ID")" 'create_room was not confirmed: created'
unconfirmed "a text that is a bare JSON string" \
	"$(tool_reply false "$(jq -n --arg id "$ROOM_ID" '$id')")" 'create_room was not confirmed: "!'
unconfirmed "a text that is a JSON list" \
	"$(tool_reply false "$(daemon '[{ok: true, room_id: $id}]')")" '"ok": true'
unconfirmed "a text that is not a string" \
	"$(jq -cn --arg id "$ROOM_ID" '{jsonrpc: "2.0", id: 1, result: {content: [{type: "text", text: {ok: true, room_id: $id}}], isError: false}}')" \
	'"ok": true'
unconfirmed "no content" '{"jsonrpc":"2.0","id":1,"result":{"content":[],"isError":false}}' '"isError": false'
unconfirmed "a content that is not a list" \
	"$(jq -cn --arg text "$OK_TEXT" '{jsonrpc: "2.0", id: 1, result: {content: {type: "text", text: $text}, isError: false}}')" \
	'create_room was not confirmed: {"jsonrpc":"2.0","id":1,"result":{"content":{"type":"text",'
unconfirmed "a result that is not an object" '{"jsonrpc":"2.0","id":1,"result":"ok"}' \
	'create_room was not confirmed: {"jsonrpc":"2.0","id":1,"result":"ok"}'
unconfirmed "a reply that is a bare room ID" "\"$ROOM_ID\"" "create_room was not confirmed: \"$ROOM_ID\""
unconfirmed "a reply that is a list" "[$OK_REPLY]" 'create_room was not confirmed: ['
unconfirmed "a reply that is null" 'null' 'create_room was not confirmed: null'

# --- not exactly one well-formed reply -----------------------------------------
unconfirmed "no reply at all" '' 'create_room was not confirmed: safehouse-mcp printed no reply'
unconfirmed "a reply that is only a blank line" $'\n' 'create_room was not confirmed: safehouse-mcp printed no reply'
unconfirmed "a reply cut off part-way" "${OK_REPLY:0:$((${#OK_REPLY} - 40))}" \
	'create_room was not confirmed: {"jsonrpc":"2.0","id":1,"result":{"content":'
unconfirmed "a reply that is not JSON" 'thread main panicked' 'create_room was not confirmed: thread main panicked'
unconfirmed "two success replies" "$OK_REPLY"$'\n'"$OK_REPLY" '"ok": true'
unconfirmed "a success reply followed by an error reply" \
	"$OK_REPLY"$'\n'"$(tool_reply true 'daemon closed the connection')" 'daemon closed the connection'
unconfirmed "a success reply followed by something that is not JSON" \
	"$OK_REPLY"$'\n''thread main panicked' 'thread main panicked'

# --- cargo itself failed: its status is the script's status --------------------
unconfirmed "cargo fails and prints nothing" '' \
	'create_room was not confirmed: the safehouse-mcp run exited with status 101' 101
unconfirmed "cargo fails after an error reply" "$(tool_reply true 'daemon closed the connection')" \
	'the safehouse-mcp run exited with status 2: daemon closed the connection' 2
# A success reply from a run that then failed is shown, not acted on.
unconfirmed "cargo fails after a success reply" "$OK_REPLY" \
	'the safehouse-mcp run exited with status 137: {' 137

# --- the preview and the confirmation gate still stop before the shim -----------
run_cutover "$OK_REPLY" 0 --room-name "$ROOM" --invite "$INVITE"
[ "$RC" -eq 1 ] || fail "no --yes and no terminal: expected exit 1, got $RC"
grep -qF -- 'refusing to create a live room without confirmation' <<<"$ERR" ||
	fail "no --yes and no terminal: expected the confirmation refusal, got: $ERR"
[ ! -s "$CASE/calls" ] || fail "no --yes and no terminal: the shim was run anyway: $(cat "$CASE/calls")"
! grep -qF -- 'LOOM_SAFEHOUSE_ROOM' <<<"$OUT" || fail "no --yes and no terminal: rollout commands were printed"
pass "without --yes and without a terminal nothing is sent"

run_cutover "$OK_REPLY" 0 --dry-run --yes --room-name "$ROOM" --invite "$INVITE"
[ "$RC" -eq 0 ] || fail "--dry-run: expected exit 0, got $RC: $ERR"
[ ! -s "$CASE/calls" ] || fail "--dry-run: the shim was run: $(cat "$CASE/calls")"
grep -qF -- "export LOOM_SAFEHOUSE_ROOM='!DRY-RUN-PLACEHOLDER-ROOM-ID:example.com'" <<<"$OUT" ||
	fail "--dry-run: expected the rollout preview with the placeholder room ID, got: $OUT"
pass "--dry-run previews the rollout and sends nothing"

# --- the shim is run from the checkout the script's path leads to (#764) ------
# The script used to find its workspace with two logical cds: run as
# `link/../scripts/room-cutover.sh`, it cancelled that pair and chose the
# caller's directory (bash's logical cd goes there when it exists), and with
# CDPATH set the first cd printed into the second lookup, so the run failed
# before the request. The stub records where it ran.
ROOT=$(unset CDPATH; cd -P -- "$HERE/.." && pwd)
mkdir -p "$T/caller/scripts"
ln -s "$ROOT/docs" "$T/caller/link"

SCRIPT='link/../scripts/room-cutover.sh' FROM="$T/caller"
confirmed "run as link/../scripts/room-cutover.sh" "$OK_REPLY" "$ROOM_ID"
ran_in "run as link/../scripts/room-cutover.sh" "$ROOT"
pass "run as link/../scripts/room-cutover.sh, the shim runs in the checkout the path leads to"

SCRIPT=scripts/room-cutover.sh FROM="$ROOT"
export CDPATH=.
confirmed "with CDPATH set" "$OK_REPLY" "$ROOM_ID"
ran_in "with CDPATH set" "$ROOT"
pass "with CDPATH set, the live run still reaches the shim in the checkout"

# The preview under CDPATH is the plain preview, and calls no shim.
run_cutover "$OK_REPLY" 0 --dry-run --room-name "$ROOM" --invite "$INVITE"
[ "$RC" -eq 0 ] || fail "CDPATH set, --dry-run: expected exit 0, got $RC: $ERR"
[ ! -s "$CASE/calls" ] || fail "CDPATH set, --dry-run: the shim was run: $(cat "$CASE/calls")"
cp "$CASE/stdout" "$T/cdpath-preview"
unset CDPATH
run_cutover "$OK_REPLY" 0 --dry-run --room-name "$ROOM" --invite "$INVITE"
cmp -s "$T/cdpath-preview" "$CASE/stdout" ||
	fail "with CDPATH set the preview differs: $(diff "$T/cdpath-preview" "$CASE/stdout")"
pass "with CDPATH set, --dry-run prints the same request and sends nothing"

echo "all room-cutover reply tests passed ($CASES runs)"
