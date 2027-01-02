#!/usr/bin/env bash
# Tests for scripts/room-cutover.sh, all of it in this one script (issue #769):
#
#   - how it reads the create_room reply (issue #722): the rollout commands are
#     printed only for a reply that confirms the room, and every other outcome
#     ends with "No confirmed room ID" — never with a claim that the create
#     failed, because a lost reply does not mean that;
#   - the request: one line, the same in a preview and in the live run;
#   - what is refused before anything is sent: an omitted option, an unknown
#     argument, a flag where a value belongs, a live run nobody confirmed.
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
unset CDPATH
HERE=$(cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ROOT=${HERE%/*}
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

# Every run inherits an INVITE_LIST, as from a shell that exported one. It is
# not an --invite: no request below may carry it, and a run without --invite
# is still a run without an invite list.
export INVITE_LIST='@inherited:example.org'
# A run finds SOCKET in SAFEHOUSED_SOCKET and a persona beside it. While SOCKET
# is empty it finds neither: the caller's own are dropped here, so such a run
# is one made before anything is configured.
unset SAFEHOUSED_SOCKET SAFEHOUSE_PERSONA
SOCKET="$T/safehoused.sock"

# The room name is quoted and the identities are not the script's samples, so
# neither an unescaped name nor the sample fallback can pass for this request.
ROOM='loom-fleet "v4"'
INVITE='@cutover-a:example.org @cutover-b:example.org'
INVITE_JSON='["@cutover-a:example.org", "@cutover-b:example.org"]'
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

# run_cutover REPLY [CARGO_STATUS] [ARG...] — one run against the stub. Without
# ARGs it is the live run under test: --yes, a room name and two invitees.
# Leaves the exit status in RC, the streams in OUT and ERR, and what the stub
# saw in $CASE. The stub is on PATH for every run, with or without a SOCKET.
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
	RC=0
	STUB_DIR="$CASE" STUB_STATUS="$status" PATH="$T/bin:$PATH" \
		env ${SOCKET:+"SAFEHOUSED_SOCKET=$SOCKET" SAFEHOUSE_PERSONA=operator} \
		"$CUTOVER" "$@" >"$CASE/stdout" 2>"$CASE/stderr" </dev/null || RC=$?
	OUT=$(cat "$CASE/stdout")
	ERR=$(cat "$CASE/stderr")
}

# one_request ROOM_NAME INVITE_JSON — stdin is one line and that line is the
# create_room request for that room name and invite array. The shim parses
# each line on its own (serve_stdio in safehouse-mcp/src/main.rs), so a request
# spread over several lines reaches no daemon. A preview and a live run are
# held to this one check: what is previewed is what is sent.
one_request() {
	jq -Rne --arg name "$1" --argjson invite "$2" '
		[inputs] | length == 1 and (.[0] | fromjson) == {
			jsonrpc: "2.0", id: 1, method: "tools/call",
			params: {name: "safehouse_create_room", arguments: {name: $name, invite: $invite}}
		}' >/dev/null
}

# sent_once NAME [ROOM_NAME INVITE_JSON] — the request went to the shim exactly
# once and was the one create_room frame: a reply the script cannot use must
# never make it ask again. Without a room name it is the live run under test.
sent_once() {
	[ "$(cat "$CASE/calls")" = "run --quiet -p safehouse-mcp" ] ||
		fail "$1: expected one 'cargo run --quiet -p safehouse-mcp', got: $(cat "$CASE/calls")"
	[ "$(cat "$CASE/cwd")" = "$ROOT" ] ||
		fail "$1: the shim ran in $(cat "$CASE/cwd"), expected $ROOT"
	one_request "${2-$ROOM}" "${3-$INVITE_JSON}" <"$CASE/frames" ||
		fail "$1: expected exactly one create_room frame, the stub read: $(cat "$CASE/frames")"
}

# nothing_sent NAME — the stub, which would have answered, was never run.
nothing_sent() {
	[ ! -s "$CASE/calls" ] ||
		fail "$1: nothing may be sent, but the stub cargo was run and read: $(cat "$CASE/frames")"
}

# rollout NAME ID — stdout carries the per-host rollout commands for room ID.
# The re-enable order, the traps and the dead-room registry live in the runbook
# only, so the output has to name it.
rollout() {
	local marker
	for marker in \
		"New room: $2" \
		"export LOOM_SAFEHOUSE_ROOM='$2'" \
		'launchd hosts (macOS)' \
		'systemd hosts (Linux)' \
		"Environment=LOOM_SAFEHOUSE_ROOM=$2\\n" \
		'Egress allowlist' \
		"[egress] rooms = [\"$2\", ...]" \
		'docs/runbooks/room-cutover.md'; do
		grep -qF -- "$marker" <<<"$OUT" || fail "$1: missing from the rollout output: $marker"
	done
}

# confirmed NAME REPLY ID — the reply confirms room ID, so the rollout commands
# are printed with it.
confirmed() {
	local name="$1" id="$3"
	run_cutover "$2"
	[ "$RC" -eq 0 ] || fail "$name: expected exit 0, got $RC: $ERR"
	[ -z "$ERR" ] || fail "$name: expected nothing on stderr, got: $ERR"
	sent_once "$name"
	grep -qF -- "created $id" <<<"$OUT" || fail "$name: missing from the output: created $id"
	rollout "$name" "$id"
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

# preview NAME ROOM_NAME INVITE_JSON WARNINGS ARG... — a dry run with those
# ARGs sends nothing and prints the one request a live run would send, exactly
# the WARNINGS about options that were not given (one per line, or '' for
# none) and the rollout commands for the placeholder room ID. A preview needs
# no daemon, so it runs with SAFEHOUSED_SOCKET and SAFEHOUSE_PERSONA unset.
PLACEHOLDER_ID='!DRY-RUN-PLACEHOLDER-ROOM-ID:example.com'
preview() {
	local name="$1" room="$2" invite="$3" warnings="$4" SOCKET=''
	shift 4
	run_cutover "$OK_REPLY" 0 "$@"
	nothing_sent "$name"
	[ "$RC" -eq 0 ] || fail "$name: expected exit 0, got $RC: $ERR"
	[ -z "$ERR" ] || fail "$name: expected nothing on stderr, got: $ERR"
	grep -- '^{' "$CASE/stdout" | one_request "$room" "$invite" ||
		fail "$name: expected one request line, for room '$room' inviting $invite, got: $OUT"
	[ "$(grep -F -- 'not given' <<<"$OUT" || true)" = "$warnings" ] ||
		fail "$name: expected the 'not given' warnings to be '$warnings', got: $OUT"
	rollout "$name" "$PLACEHOLDER_ID"
	pass "preview: $name"
}

# refused NAME ERROR ARG... — a run with those ARGs stops on ERROR, and only
# on ERROR, before anything is sent. The run has a daemon socket and a stub
# that would confirm a room, and the ARGs carry --yes, so a check that goes
# missing shows up as a request. Exit status cannot show it: without a socket
# the run fails anyway, later, and a test that accepts any failure stays green.
refused() {
	local name="$1" error="$2"
	shift 2
	run_cutover "$OK_REPLY" 0 "$@"
	nothing_sent "$name"
	[ "$ERR" = "fail: $error" ] || fail "$name: expected only 'fail: $error' on stderr, got: $ERR"
	[ "$RC" -eq 1 ] || fail "$name: expected exit 1, got $RC"
	[ -z "$OUT" ] || fail "$name: expected nothing on stdout, got: $OUT"
	pass "refused: $name"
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

# --- the request: one line, the same in a preview and in the live run -----------
# Every confirmed case above sent this same request for these same arguments.
preview "a quoted room name and two invitees" "$ROOM" "$INVITE_JSON" '' \
	--dry-run --room-name "$ROOM" --invite "$INVITE"
PLAIN_PREVIEW="$CASE/stdout"

# --invite "" is the runbook's scratch room (docs/runbooks/room-cutover.md):
# zero invitees in the preview and zero in the request, never the samples an
# omitted --invite falls back to.
SCRATCH='loom-cutover-scratch-test'
preview "an explicitly empty --invite" "$SCRATCH" '[]' '' --dry-run --room-name "$SCRATCH" --invite ''
run_cutover "$OK_REPLY" 0 --yes --room-name "$SCRATCH" --invite ''
[ "$RC" -eq 0 ] || fail "a live run with an explicitly empty --invite: expected exit 0, got $RC: $ERR"
sent_once "a live run with an explicitly empty --invite" "$SCRATCH" '[]'
rollout "a live run with an explicitly empty --invite" "$ROOM_ID"
pass "a live run with an explicitly empty --invite sends zero invitees"

# --- an omitted option: a marked sample in a preview, a refusal in a live run ---
SAMPLE_ROOM='loom-fleet-v4'
SAMPLE_INVITE_JSON='["@safehouse-bot:example.com", "@safehoused-worker1:example.com"]'
NO_ROOM_NAME="warn --room-name not given — using sample value '$SAMPLE_ROOM' for this dry run"
NO_INVITE='warn --invite not given — using sample identities for this dry run'
NEEDS_ROOM_NAME='--room-name is required (or pass --dry-run)'
NEEDS_INVITE='--invite is required (or pass --dry-run)'

# Only an omitted option is replaced by a sample, and each replacement is
# announced. The inherited INVITE_LIST is not a replacement either.
SAMPLE_WARNINGS="$NO_ROOM_NAME"$'\n'"$NO_INVITE"
preview "no arguments" "$SAMPLE_ROOM" "$SAMPLE_INVITE_JSON" "$SAMPLE_WARNINGS" --dry-run
preview "no --invite" x "$SAMPLE_INVITE_JSON" "$NO_INVITE" --dry-run --room-name x
preview "no --room-name" "$SAMPLE_ROOM" '[]' "$NO_ROOM_NAME" --dry-run --invite ''

# A live run never falls back to a sample: Matrix has no way to delete the room
# it would create for one.
refused "a live run with no --room-name" "$NEEDS_ROOM_NAME" --yes --invite ''
refused "a live run with an empty --room-name" "$NEEDS_ROOM_NAME" --yes --room-name '' --invite "$INVITE"
refused "a live run with no --invite" "$NEEDS_INVITE" --yes --room-name "$ROOM"
refused "a live run with neither option" "$NEEDS_ROOM_NAME" --yes

# --- arguments the script does not take ----------------------------------------
# An argument that is ignored is how a mistyped --dry-run goes live under --yes.
refused "a mistyped --dry-run next to --yes" 'unknown argument: --dryrun (try --help)' \
	--yes --dryrun --room-name "$ROOM" --invite "$INVITE"

# `--yes --room-name --dry-run --invite ""` used to confirm a live create_room
# for a room named "--dry-run": a preview or help flag is never an option's value.
for word in --dry-run --help -h; do
	refused "--room-name followed by $word" \
		"--room-name requires a value, but the next argument is the flag $word — nothing was sent" \
		--yes --room-name "$word" --invite ''
	refused "--invite followed by $word" \
		"--invite requires a value, but the next argument is the flag $word — nothing was sent" \
		--yes --invite "$word" --room-name ops
done
refused "--room-name as the last word" '--room-name requires a value' --yes --invite '' --room-name
refused "--invite as the last word" '--invite requires a value' --yes --room-name "$ROOM" --invite

# --- the help, the confirmation gate and --dry-run stop before the shim ---------
for word in --help -h; do
	run_cutover "$OK_REPLY" 0 --yes --room-name "$ROOM" --invite "$INVITE" "$word"
	nothing_sent "$word"
	[ "$RC" -eq 0 ] || fail "$word: expected exit 0, got $RC: $ERR"
	grep -qF -- 'scripts/room-cutover.sh --room-name NAME --invite' <<<"$OUT" ||
		fail "$word: expected the usage, got: $OUT"
	pass "$word prints the usage and sends nothing"
done

run_cutover "$OK_REPLY" 0 --room-name "$ROOM" --invite "$INVITE"
nothing_sent "no --yes and no terminal"
[ "$RC" -eq 1 ] || fail "no --yes and no terminal: expected exit 1, got $RC"
grep -qF -- 'refusing to create a live room without confirmation' <<<"$ERR" ||
	fail "no --yes and no terminal: expected the confirmation refusal, got: $ERR"
! grep -qF -- 'LOOM_SAFEHOUSE_ROOM' <<<"$OUT" || fail "no --yes and no terminal: rollout commands were printed"
pass "without --yes and without a terminal nothing is sent"

# Unlike the previews above, this one has a daemon socket and --yes to go live with.
run_cutover "$OK_REPLY" 0 --dry-run --yes --room-name "$ROOM" --invite "$INVITE"
nothing_sent "--dry-run"
[ "$RC" -eq 0 ] || fail "--dry-run: expected exit 0, got $RC: $ERR"
rollout "--dry-run" "$PLACEHOLDER_ID"
pass "--dry-run previews the rollout and sends nothing"

# A logical cd would cancel link/.. and run the shim in the caller's checkout
# (#764). sent_once checks the physical directory recorded by the stub.
mkdir -p "$T/caller/scripts"
ln -s "$ROOT/docs" "$T/caller/link"
cd "$T/caller"
CUTOVER=link/../scripts/room-cutover.sh
confirmed "run as $CUTOVER" "$OK_REPLY" "$ROOM_ID"

# With a relative path, CDPATH=. used to add a line to the directory lookup.
# Both previews must still print the same requests without calling the shim.
cd "$ROOT"
CUTOVER=scripts/room-cutover.sh
export CDPATH=.
confirmed "with CDPATH set" "$OK_REPLY" "$ROOM_ID"
preview "no arguments with CDPATH set" "$SAMPLE_ROOM" "$SAMPLE_INVITE_JSON" "$SAMPLE_WARNINGS" --dry-run
preview "explicit options with CDPATH set" "$ROOM" "$INVITE_JSON" '' \
	--dry-run --room-name "$ROOM" --invite "$INVITE"
cmp -s "$PLAIN_PREVIEW" "$CASE/stdout" || fail "CDPATH changed the preview"

echo "all room-cutover tests passed ($CASES runs)"
