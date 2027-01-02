#!/usr/bin/env bash
#
# provision-host.sh — unattended fleet-host onboarding via Matrix
# admin-room automation (issue #94).
#
# Mints a new bot account for a fleet host with NO human action on the
# homeserver: it sends `users create_user <bot> <generated-password>` as
# the `@safehouse-admin` server-admin bot into the Matrix admin room (the
# zero-downtime "run it in the admin room" path documented in
# docs/research/2026-07-26-homeserver.md), waits best-effort for an ack,
# then (if an already-onboarded host's daemon socket is available) sends
# the existing `invite` op so the new bot's daemon auto-joins the fleet
# room on its next sync.
#
# `allow_registration = false` stays untouched — this never opens
# registration; it drives the same admin-room command an operator would
# type by hand.
#
# Credentials are read from the environment at runtime and never baked in,
# committed, or left in shell history:
#
#   SAFEHOUSE_ADMIN_HOMESERVER   homeserver base URL (e.g. https://matrix.example.com)
#   SAFEHOUSE_ADMIN_USERNAME     @safehouse-admin's login (no @, no :server)
#   SAFEHOUSE_ADMIN_PASSWORD     @safehouse-admin's password
#   SAFEHOUSE_ADMIN_ROOM         admin room id or #alias (e.g. #admins:example.com)
#
# Optional, to also complete the room-join half in one pass (requires an
# already-onboarded host's daemon socket — this cannot come from the new
# host itself, which is not a room member yet):
#
#   SAFEHOUSE_INVITE_SOCKET      an onboarded host's SAFEHOUSED_SOCKET
#   SAFEHOUSE_INVITE_PERSONA     persona to send the invite op as (default: operator)
#   SAFEHOUSE_FLEET_ROOM         fleet room id/alias to invite the new bot into
#
# If SAFEHOUSE_INVITE_SOCKET/SAFEHOUSE_FLEET_ROOM are not set, the account
# is still minted — this script prints the manual `safehouse-mcp invite`
# command to finish the room-join step (README "Running it" step 4).
#
# Either way the invitee is the new account's full Matrix ID as the
# provisioner reports it (`USER_ID=`: the bot's localpart on the admin
# account's server name, taken from the login). It is never built from
# SAFEHOUSE_ADMIN_HOMESERVER, which is only the HTTP endpoint and need not be
# the Matrix server name (issue #510).
#
# The minted bot password never touches a terminal or a log (issue #274):
# the provisioner writes it to a 0600 file — `PROVISION_PASSWORD_FILE` if
# you export one (the file must not already exist; it is never overwritten),
# else a fresh file it creates in `$TMPDIR` — and prints only its path. This
# script captures the provisioner's stdout (it is not teed), reads
# `USERNAME=`/`USER_ID=`/`PASSWORD_FILE=` from it, and leaves the password file in
# place for you to deliver out of band (a fresh private destination; never overwrite an existing file). The value itself is
# never printed by either the binary or this script.
#
# Usage:  scripts/provision-host.sh --host <name> [--help]
#
# --host takes the next word as its value. -h and --help are refused there:
# `--host --help` is an error that names both, not a host called "--help", so
# a call that loses its host name sends nothing. Any other value is kept as
# given, leading dashes included. scripts/install.sh passes SAFEHOUSE_HOST_LABEL
# (default: the machine's short hostname) as that value, so neither word can be
# a host label there either.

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
warn() { printf '%swarn%s %s\n' "$C_YELLOW" "$C_RESET" "$*" >&2; }
die() {
	printf 'fail: %s\n' "$*" >&2
	exit 1
}

usage() {
	awk 'NR > 1 { if (!/^#/) exit; sub(/^# ?/, ""); print }' "$0"
	exit 0
}

# The checkout is the one this script's own path leads to on the filesystem
# (#764): a logical cd cancels `link/..` before following the link and so
# picked the caller's directory, and a set CDPATH made cd print into the lookup.
# CDPATH is unset rather than blanked: dash takes an empty CDPATH as "." and prints.
SCRIPT_DIR=$(dirname -- "${BASH_SOURCE[0]}")
REPO_ROOT=$(unset CDPATH; cd -P -- "$SCRIPT_DIR/.." && pwd)

# The command line is read by the parser shared with deprovision-host.sh
# (issue #711), which sets HOST. This wrapper has no --user.
# shellcheck source-path=SCRIPTDIR source=host-args.sh
. "$SCRIPT_DIR/host-args.sh"
parse_host_args "--host" "$@"
[ -n "$HOST" ] || die "--host <name> is required (e.g. --host studio)"

command -v cargo >/dev/null 2>&1 ||
	die "cargo not found — install Rust from https://rustup.rs and re-run."
[ -f "$REPO_ROOT/spikes/provision-host/Cargo.toml" ] ||
	die "spikes/provision-host/ not found under $REPO_ROOT — run this from a safehouse checkout."

: "${SAFEHOUSE_ADMIN_HOMESERVER:?SAFEHOUSE_ADMIN_HOMESERVER must be set}"
: "${SAFEHOUSE_ADMIN_USERNAME:?SAFEHOUSE_ADMIN_USERNAME must be set}"
: "${SAFEHOUSE_ADMIN_PASSWORD:?SAFEHOUSE_ADMIN_PASSWORD must be set}"
: "${SAFEHOUSE_ADMIN_ROOM:?SAFEHOUSE_ADMIN_ROOM must be set}"

step "Minting a bot account for host '$HOST' via the admin room (no human on the homeserver)"

export PROVISION_HOMESERVER="$SAFEHOUSE_ADMIN_HOMESERVER"
export PROVISION_ADMIN_USERNAME="$SAFEHOUSE_ADMIN_USERNAME"
export PROVISION_ADMIN_PASSWORD="$SAFEHOUSE_ADMIN_PASSWORD"
export PROVISION_ADMIN_ROOM="$SAFEHOUSE_ADMIN_ROOM"
export PROVISION_HOST="$HOST"

# The minted password travels by file, never by stream (issue #274): the
# binary writes it to a 0600 file and prints only its path. Capture the
# binary's stdout here — NOT teed — so nothing credential-bearing can reach
# a terminal or a captured log. Stderr (progress, warnings) still flows
# through live.
#
# A caller-supplied handoff path is resolved against the CALLER's directory
# before we cd into the checkout, so a relative path means the same thing to
# the binary, to this script's check, and to the caller reading the result.
if [ -n "${PROVISION_PASSWORD_FILE:-}" ]; then
	case "$PROVISION_PASSWORD_FILE" in
	/*) ;;
	*) PROVISION_PASSWORD_FILE="$PWD/$PROVISION_PASSWORD_FILE" ;;
	esac
	export PROVISION_PASSWORD_FILE
fi
STATUS=0
OUT=$( cd "$REPO_ROOT" && cargo run --quiet -p provision-host -- create ) || STATUS=$?

unset SAFEHOUSE_ADMIN_PASSWORD PROVISION_ADMIN_PASSWORD

[ "$STATUS" -eq 0 ] || {
	# The captured stdout carries no credential, so echoing it for context
	# is safe — and the binary's progress lines only appear in it.
	if [ -n "$OUT" ]; then
		printf '%s\n' "$OUT" >&2
	fi
	die "account creation failed — see output above."
}

# One pass over the captured output: each field keeps its last value, split at
# the first `=` only. The same pass carries the provisioner's own
# (credential-free) warnings, e.g. a missing or unmatched admin-room ack,
# through to the caller on stderr: a minted account that could not be
# confirmed must not look like a clean success.
NEW_USERNAME=""
NEW_USER_ID=""
PASSWORD_FILE=""
while IFS= read -r line; do
	case "$line" in
	USERNAME=*) NEW_USERNAME=${line#*=} ;;
	USER_ID=*) NEW_USER_ID=${line#*=} ;;
	PASSWORD_FILE=*) PASSWORD_FILE=${line#*=} ;;
	"provision-host: warning:"*) warn "$line" ;;
	esac
done <<<"$OUT"
[ -n "$NEW_USERNAME" ] || die "could not find USERNAME in provision-host output."
[ -n "$NEW_USER_ID" ] || die "could not find USER_ID in provision-host output."
[ -n "$PASSWORD_FILE" ] || die "could not find PASSWORD_FILE in provision-host output."
[ -f "$PASSWORD_FILE" ] || die "password file $PASSWORD_FILE missing — the provisioner did not write it."

# Machine-readable lines for callers (scripts/install.sh greps USERNAME=
# from this script's stdout). The password is only ever at $PASSWORD_FILE.
printf 'USERNAME=%s\n' "$NEW_USERNAME"
printf 'PASSWORD_FILE=%s\n' "$PASSWORD_FILE"

if [ -n "${SAFEHOUSE_INVITE_SOCKET:-}" ] && [ -n "${SAFEHOUSE_FLEET_ROOM:-}" ]; then
	step "Inviting $NEW_USER_ID to the fleet room via an already-onboarded host's socket"
	INVITE_STATUS=0
	(
		export SAFEHOUSED_SOCKET="$SAFEHOUSE_INVITE_SOCKET"
		export SAFEHOUSE_PERSONA="${SAFEHOUSE_INVITE_PERSONA:-operator}"
		cd "$REPO_ROOT" && cargo run --quiet -p safehouse-mcp -- invite \
			--room "$SAFEHOUSE_FLEET_ROOM" --user "$NEW_USER_ID"
	) || INVITE_STATUS=$?
	if [ "$INVITE_STATUS" -eq 0 ]; then
		ok "invited $NEW_USER_ID to $SAFEHOUSE_FLEET_ROOM"
	else
		warn "invite failed — invite $NEW_USER_ID to the fleet room manually (see below)."
	fi
else
	warn "SAFEHOUSE_INVITE_SOCKET/SAFEHOUSE_FLEET_ROOM not set — account minted, but the new"
	warn "host still needs an invite. From an already-onboarded host's socket, run:"
	warn "  safehouse-mcp invite --room <fleet-room> --user $NEW_USER_ID"
fi

printf '\n'
ok "done — account minted for host '$HOST': USERNAME=$NEW_USERNAME, password in the 0600"
ok "file at $PASSWORD_FILE. Deliver that file to the host out of band into a fresh private destination — the"
ok "password value itself never appears on this terminal."
ok "That host's scripts/install.sh consumes them as its username/password config fields."
