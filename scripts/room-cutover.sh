#!/usr/bin/env bash
#
# room-cutover.sh — scripted room-DAG-death cutover (issue #172, following #169).
#
# Two narration rooms have now died the same way: a homeserver-side
# "cannot create a non-create event in a room with no forward extremities"
# wedge that no client can repair (see the dead-room registry in the runbook,
# docs/runbooks/room-cutover.md). When it happens a third time, the fix is not
# a hand-run incident response — it is this script.
#
# See docs/protocol/envelope-v1.md and README "Scripting the socket" for
# the wire format `safehouse-mcp` implements.
#
# What it does, against ONE already-onboarded host's daemon socket:
#   1. create_room — requests encryption for the replacement room and
#      invites every publisher/consumer identity you pass in the same call
#      (safehoused's create_room op takes an `invite` array — the same
#      mechanism #169's incident response used). Every invited bot's own
#      daemon auto-joins on its next sync.
#   2. Prints the new room ID and the per-host rollout commands — the env
#      layer (launchd vs systemd) and the egress-allowlist step, rendered
#      with the real room ID — then points at the runbook for the re-enable
#      order, the traps and the dead-room registry. Only a reply that
#      confirms the room gets this far (see "No confirmed room ID" below).
#
# It reads NO baked secrets or identities: the hosting persona/socket come
# from the SAFEHOUSED_SOCKET / SAFEHOUSE_PERSONA env vars already documented
# in README "Scripting the socket" (unchanged from how every other
# safehouse-mcp invocation is configured), and the room name / invite list
# are passed explicitly per run — the fleet roster lives with the operator,
# not in this repo.
#
# A user id that fails Matrix user-id validation aborts create_room entirely
# (before any room is created) — safe to just fix the list and re-run.
#
# No confirmed room ID: create_room is sent once and never retried, and the
# rollout commands are printed only for a reply that says the room exists and
# carries its ID. Anything else stops with "No confirmed room ID" and a
# non-zero exit, and that is NOT the same as "nothing was created": when the
# reply is lost (a timeout, a closed connection) the daemon may already have
# made the room. Check `safehouse-mcp list-rooms` before re-running, or the
# fleet gets a second room and a second round of invites (see the runbook).
#
# Usage:
#   scripts/room-cutover.sh --room-name NAME --invite "@bot-a:example.com @bot-b:example.com" [--dry-run]
#   scripts/room-cutover.sh --dry-run                 # renders the rollout commands with sample data, sends nothing
#
# Flags:
#   --room-name NAME   Name for the replacement room (required unless --dry-run).
#   --invite LIST      Space-separated Matrix user IDs to invite — the known
#                       publisher/consumer identities. Required unless --dry-run,
#                       but an explicitly empty value (--invite "") is accepted —
#                       a scratch room with zero invitees is a legitimate live-run
#                       test. Omitting the flag entirely still fails outside
#                       --dry-run, so a live run always requires a deliberate choice.
#   --dry-run          Render every command that would run, without opening the
#                       daemon socket. Omitted --room-name/--invite fall back to
#                       clearly-marked sample values so this is safe to run with
#                       no arguments at all (this is what CI exercises). A given
#                       --invite is previewed as given, so --invite "" previews
#                       zero invitees, exactly as the live run would send it.
#   --yes               Skip the interactive live-run confirmation prompt (for
#                       scripted/non-interactive use). Only affects a real,
#                       non-dry-run invocation.
#   -h, --help         Show this help.
#
# --room-name and --invite take the next word as their value. The words
# --dry-run, --help and -h are refused there: `--room-name --dry-run` is an
# error that names both, not a room called "--dry-run", so a scripted call that
# loses a value cannot go live under --yes in place of the preview it asked
# for. Any other value is kept as given, leading dashes included.
#
# Safety gate on the live path: a non-dry-run invocation prints the exact
# SAFEHOUSED_SOCKET / SAFEHOUSE_PERSONA / room name it is about to act
# against and then requires you to type the room name back before
# create_room is called — this is irreversible (Matrix has no room-deletion
# RPC) and an already-exported env var pointing at production is easy to
# miss. Pass --yes to skip the prompt for scripted use; a non-interactive
# shell (no tty on stdin) without --yes aborts rather than silently
# proceeding.
#
# Requires: jq (to build/parse the JSON-RPC frames — needed even for
# --dry-run, since it renders the exact frame that would be sent) and, for a
# live run only, cargo (to run the safehouse-mcp shim).

set -euo pipefail

if [ -t 1 ]; then
	C_BOLD=$(printf '\033[1m')
	C_BLUE=$(printf '\033[34m')
	C_GREEN=$(printf '\033[32m')
	C_YELLOW=$(printf '\033[33m')
	C_RESET=$(printf '\033[0m')
else
	C_BOLD=""
	C_BLUE=""
	C_GREEN=""
	C_YELLOW=""
	C_RESET=""
fi

step() { printf '%s==>%s %s\n' "$C_BLUE$C_BOLD" "$C_RESET" "$*"; }
ok() { printf '%s ok %s %s\n' "$C_GREEN" "$C_RESET" "$*"; }
warn() { printf '%swarn%s %s\n' "$C_YELLOW" "$C_RESET" "$*"; }
die() {
	printf 'fail: %s\n' "$*" >&2
	exit 1
}

usage() {
	awk 'NR > 1 { if (!/^#/) exit; sub(/^# ?/, ""); print }' "$0"
	exit 0
}

DRY_RUN=0
ROOM_NAME=""
# INVITE_LIST stays unset until --invite is given: that is how an omitted
# --invite is told apart from an explicitly empty --invite "" further down.
# Unsetting it here also drops an INVITE_LIST inherited from the environment,
# which would otherwise pass for a list the operator chose.
unset INVITE_LIST
CONFIRMED=0

while [ $# -gt 0 ]; do
	case "$1" in
	-h | --help) usage ;;
	--dry-run)
		DRY_RUN=1
		shift
		;;
	--yes)
		CONFIRMED=1
		shift
		;;
	--room-name | --invite)
		# Both options take the next word as their value, so both go through
		# the one check. A word that asks for a preview or for help is never
		# that value: taking it literally would turn
		# `--yes --room-name --dry-run --invite ""` into a live create_room
		# for a room named "--dry-run". Any other value is kept as given,
		# leading dashes included.
		[ $# -ge 2 ] || die "$1 requires a value"
		case "$2" in
		--dry-run | --help | -h)
			die "$1 requires a value, but the next argument is the flag $2 — nothing was sent"
			;;
		esac
		if [ "$1" = "--room-name" ]; then
			ROOM_NAME="$2"
		else
			INVITE_LIST="$2"
		fi
		shift 2
		;;
	*) die "unknown argument: $1 (try --help)" ;;
	esac
done

# Each option is checked once, the same way in both modes, so a dry run
# previews exactly the request a live run with the same arguments would send.
# A missing option fails a live run and falls back to a sample in a dry run.
if [ -z "$ROOM_NAME" ]; then
	[ "$DRY_RUN" -eq 1 ] || die "--room-name is required (or pass --dry-run)"
	ROOM_NAME="loom-fleet-v4"
	warn "--room-name not given — using sample value '$ROOM_NAME' for this dry run"
fi
# Only an omitted --invite is missing. An explicitly empty --invite "" is the
# operator's choice of zero invitees (a scratch room is a legitimate live-run
# test) and is kept as given, in the preview too.
if [ -z "${INVITE_LIST+x}" ]; then
	[ "$DRY_RUN" -eq 1 ] || die "--invite is required (or pass --dry-run)"
	INVITE_LIST="@safehouse-bot:example.com @safehoused-worker1:example.com"
	warn "--invite not given — using sample identities for this dry run"
fi

command -v jq >/dev/null 2>&1 ||
	die "jq not found — install it (e.g. 'brew install jq' / 'apt install jq') and re-run."

# The checkout is the one this script's own path leads to on the filesystem
# (#764): a logical cd cancels `link/..` before following the link and so
# picked the caller's directory, and a set CDPATH made cd print into the lookup.
# CDPATH is unset rather than blanked: dash takes an empty CDPATH as "." and prints.
SCRIPT_DIR=$(dirname -- "${BASH_SOURCE[0]}")
REPO_ROOT=$(unset CDPATH; cd -P -- "$SCRIPT_DIR/.." && pwd)

# ---------------------------------------------------------------------------
# Step 1: create_room (with invite) — over the socket.
# ---------------------------------------------------------------------------

# safehouse-mcp reads one JSON-RPC frame per line. Split the invite list in
# jq so the shell never expands user IDs as filename patterns.
CREATE_FRAME=$(jq -cn --arg name "$ROOM_NAME" --arg ids "$INVITE_LIST" '{
	jsonrpc: "2.0", id: 1, method: "tools/call",
	params: {
		name: "safehouse_create_room",
		arguments: {name: $name, invite: [$ids | scan("[^ \t\n]+")]}
	}
}')
ROOM_ID=""

if [ "$DRY_RUN" -eq 1 ]; then
	step "[dry-run] create_room (with invite) — would send over SAFEHOUSED_SOCKET as \$SAFEHOUSE_PERSONA:"
	printf '%s\n' "$CREATE_FRAME"
	ROOM_ID="!DRY-RUN-PLACEHOLDER-ROOM-ID:example.com"
	ok "[dry-run] would create room '$ROOM_NAME' inviting: $INVITE_LIST"
else
	command -v cargo >/dev/null 2>&1 ||
		die "cargo not found — install Rust from https://rustup.rs and re-run."
	[ -n "${SAFEHOUSED_SOCKET:-}" ] ||
		die "SAFEHOUSED_SOCKET must be set — the running daemon's socket path (see README \"Scripting the socket\")."
	[ -n "${SAFEHOUSE_PERSONA:-}" ] ||
		die "SAFEHOUSE_PERSONA must be set — the persona this script authenticates as."

	warn "About to create a room FOR REAL — this cannot be undone (Matrix has no room-deletion RPC):"
	printf '    socket:  %s\n' "$SAFEHOUSED_SOCKET"
	printf '    persona: %s\n' "$SAFEHOUSE_PERSONA"
	printf '    room:    %s\n' "$ROOM_NAME"
	printf '    invite:  %s\n' "$INVITE_LIST"
	if [ "$CONFIRMED" -eq 1 ]; then
		ok "--yes given — skipping interactive confirmation."
	elif [ -t 0 ]; then
		printf 'Type the room name above to confirm: '
		read -r CONFIRM_REPLY
		[ "$CONFIRM_REPLY" = "$ROOM_NAME" ] ||
			die "confirmation did not match room name '$ROOM_NAME' — aborting, nothing was created."
	else
		die "stdin is not a terminal and --yes was not given — refusing to create a live room without confirmation. Re-run with --yes if this is intentional."
	fi

	step "Creating replacement room '$ROOM_NAME' via $SAFEHOUSED_SOCKET as $SAFEHOUSE_PERSONA, inviting: $INVITE_LIST"
	CREATE_STATUS=0
	CREATE_REPLY=$(printf '%s\n' "$CREATE_FRAME" | (cd "$REPO_ROOT" && cargo run --quiet -p safehouse-mcp)) ||
		CREATE_STATUS=$?
	# One filter decides whether a room is confirmed, and it yields an ID for
	# nothing less than the shim's success wrapping (safehouse-mcp tool_result):
	# exactly one response whose result.isError is false, whose text decodes to
	# the daemon's reply, with ok true and a string room_id starting with "!".
	# Every other outcome — an error result, a missing or non-string ID, a cut-off
	# or malformed reply, no reply, two replies — leaves ROOM_ID unconfirmed.
	if [ "$CREATE_STATUS" -ne 0 ] || ! ROOM_ID=$(printf '%s' "$CREATE_REPLY" | jq -ers '
		select(length == 1) | .[0]
		| select(type == "object") | .result
		| select(type == "object" and .isError == false)
		| .content[0].text | fromjson
		| select(type == "object" and .ok == true)
		| .room_id | select(type == "string" and startswith("!"))' 2>/dev/null); then
		# Unconfirmed is not "failed": the daemon may have created the room and
		# only the reply was lost (a timeout, a closed connection), so this must
		# never read as "nothing was created" (#722). Show what came back — the
		# shim's or daemon's own words when there are any — and send the operator
		# to look before a retry makes a second room and invites everyone twice.
		CREATE_DETAIL=$(printf '%s' "$CREATE_REPLY" | jq -r '.result.content[0].text // .' 2>/dev/null) ||
			CREATE_DETAIL=$CREATE_REPLY
		if [ "$CREATE_STATUS" -ne 0 ]; then
			CREATE_DETAIL="the safehouse-mcp run exited with status $CREATE_STATUS${CREATE_DETAIL:+: $CREATE_DETAIL}"
		elif [ -z "$CREATE_DETAIL" ]; then
			CREATE_DETAIL="safehouse-mcp printed no reply"
		fi
		printf 'fail: create_room was not confirmed: %s\n' "$CREATE_DETAIL" >&2
		# shellcheck disable=SC2016 # the backticks are literal, not a command substitution
		printf 'fail: No confirmed room ID. If the request may have gone out, check `safehouse-mcp list-rooms` before retrying.\n' >&2
		# cargo's own failure status passes through; anything else is 1.
		[ "$CREATE_STATUS" -ne 0 ] || CREATE_STATUS=1
		exit "$CREATE_STATUS"
	fi
	ok "created $ROOM_ID"
fi

# ---------------------------------------------------------------------------
# Step 2: the room ID, the per-host rollout commands, and the runbook pointer.
# ---------------------------------------------------------------------------

printf '\n'
step "New room: $ROOM_ID"
printf '\n'

cat <<EOF
${C_BOLD}Rollout — per-host env layer (env overrides config; do the right layer per host)${C_RESET}

Every host addresses the room by ID ONLY. Never an alias or name lookup —
the dead rooms in the registry (docs/runbooks/room-cutover.md) can never be
left, so name/alias resolution is permanently ambiguous on this homeserver.

Set on EVERY host in the fleet (publishers AND consumers):

    export LOOM_SAFEHOUSE_ROOM='$ROOM_ID'

${C_BOLD}launchd hosts (macOS)${C_RESET} — a plain \`restart\` does not re-read the plist.
Re-render the plist with the new env first (loom-daemon-start.sh, or hand-edit
the EnvironmentVariables block), THEN reload:

    # preferred, if this daemon build has it (added after #169's incident;
    # older builds — e.g. 0.18.121 — predate the flag entirely):
    loom-daemon restart --reload-supervisor

    # always works, and is what #169 had to fall back to on one host where
    # --reload-supervisor left the OLD process running with stale env:
    launchctl bootout gui/\$(id -u)/com.rjwalters.loom-daemon
    launchctl bootstrap gui/\$(id -u) ~/Library/LaunchAgents/com.rjwalters.loom-daemon.plist

Verify the new env actually took (a bootout is asynchronous — don't trust a
"success" exit alone):

    launchctl print gui/\$(id -u)/com.rjwalters.loom-daemon | grep LOOM_SAFEHOUSE_ROOM

${C_BOLD}systemd hosts (Linux)${C_RESET} — a drop-in, then \`daemon-reload\`, then a DRAINED
restart (the systemd stop job reaps the whole cgroup, unlike launchd's
reparenting — always drain here, never on launchd):

    mkdir -p ~/.config/systemd/user/loom-daemon.service.d
    printf '[Service]\\nEnvironment=LOOM_SAFEHOUSE_ROOM=$ROOM_ID\\n' \\
        > ~/.config/systemd/user/loom-daemon.service.d/safehouse-room.conf
    systemctl --user daemon-reload
    loom-daemon restart --drain

${C_BOLD}Egress allowlist${C_RESET} — on every host with \`[egress]\` publishing enabled, add the
new room id to the \`rooms\` allowlist in safehoused's config and restart
safehoused so it takes effect:

    # safehoused config: [egress] rooms = ["$ROOM_ID", ...]
    systemctl --user restart safehoused   # or the launchd equivalent bootout/bootstrap above

Full runbook — the re-enable order, the traps from #169's incident, and the
dead-room registry (never reuse or alias-resolve a dead room ID):
docs/runbooks/room-cutover.md
EOF

if [ "$DRY_RUN" -eq 1 ]; then
	printf '\n'
	ok "[dry-run] nothing was sent — no socket was opened. Re-run without --dry-run (with real"
	ok "[dry-run] --room-name/--invite and SAFEHOUSED_SOCKET/SAFEHOUSE_PERSONA set) to cut over for real."
fi
