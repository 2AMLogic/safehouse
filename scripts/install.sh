#!/usr/bin/env bash
#
# install.sh — one-command host setup for safehoused.
#
# Brings a brand-new host into the safehouse fleet with no manual Matrix steps:
#
#   1. Builds `safehoused` and the `safehouse-mcp` agent shim from this checked-out
#      repo into ~/.local/bin.
#   2. Writes a 0600 config.toml (prompts for homeserver + bot credentials +
#      recovery passphrase; generates the store passphrase for you — 32 bytes
#      read from /dev/urandom with `od`).
#   3. Verifies the first boot in the foreground — password login, headless
#      cross-signing, recovery enable, then a clean shutdown — and surfaces the
#      daemon's own error verbatim if anything is wrong (bad password, wrong
#      recovery passphrase, unreachable homeserver, a failed backup flush).
#   4. Registers a supervised service (launchd LaunchAgent on macOS, systemd
#      --user unit on Linux) that keeps the daemon alive across crashes/reboots.
#   5. Prints the loom-side handoff block to wire loom-daemon at it.
#
# All the Matrix logic already lives in the daemon's cold-start boot path
# (safehoused/src/main.rs::boot). This script is pure host orchestration.
#
# It contains ZERO Matrix logic and stores no secret in any file looser than
# 0600, echoes none to the terminal, and leaves none in shell history.
#
# Account creation (issue #94): if SAFEHOUSE_ADMIN_HOMESERVER/SAFEHOUSE_ADMIN_USERNAME/
# SAFEHOUSE_ADMIN_PASSWORD/SAFEHOUSE_ADMIN_ROOM are set when writing a FRESH config, this
# script calls scripts/provision-host.sh to mint the bot account via Matrix admin-room
# automation instead of prompting for one — no human action on the homeserver, and
# allow_registration stays false throughout. The minted password is handed over via a
# 0600 file (PROVISION_PASSWORD_FILE, created exclusively by the provisioner inside an installer-owned
# temp dir, removed here once the value is written into the config) — never via the terminal or the captured
# log (issue #274). Without that env, account creation is still
# a manual admin action on the server — see the pointer printed near the top of a run, or
# docs/research/2026-07-26-homeserver.md#creating-a-user-on-an-already-running-server
#
# Idempotent: re-running on an already-set-up host rebuilds and replaces both
# binaries, leaves the config/state untouched, warm-starts to re-verify, and
# refreshes the service definition.
#
# Usage:  scripts/install.sh [--help]
#         scripts/install.sh --binaries-only
#
#   --binaries-only   Build and install both binaries into ~/.local/bin, then
#                     stop: no config prompt, no boot verification, no service.
#                     Safe to use at any time to refresh an installed pair.

set -euo pipefail
# Bash options can also arrive from the caller (SHELLOPTS, BASHOPTS, BASH_ENV,
# `bash -a`). Two of them would undo guarantees made below: allexport exports
# every variable as it is assigned, secrets included, and nocasematch makes the
# store passphrase check accept uppercase.
set +a
shopt -u nocasematch

# ---------------------------------------------------------------------------
# Cosmetics + small helpers
# ---------------------------------------------------------------------------

if [ -t 1 ]; then
	C_BOLD=$(printf '\033[1m')
	C_BLUE=$(printf '\033[34m')
	C_GREEN=$(printf '\033[32m')
	C_YELLOW=$(printf '\033[33m')
	C_RED=$(printf '\033[31m')
	C_RESET=$(printf '\033[0m')
else
	C_BOLD=""
	C_BLUE=""
	C_GREEN=""
	C_YELLOW=""
	C_RED=""
	C_RESET=""
fi

step() { printf '%s==>%s %s\n' "$C_BLUE$C_BOLD" "$C_RESET" "$*"; }
info() { printf '    %s\n' "$*"; }
ok() { printf '%s ok %s %s\n' "$C_GREEN" "$C_RESET" "$*"; }
warn() { printf '%swarn%s %s\n' "$C_YELLOW" "$C_RESET" "$*" >&2; }
die() {
	printf '%sfail%s %s\n' "$C_RED" "$C_RESET" "$*" >&2
	exit 1
}

usage() {
	# Print the header comment block (lines after the shebang, up to the first
	# non-comment line), stripping the leading "# " from each line.
	awk 'NR > 1 { if (!/^#/) exit; sub(/^# ?/, ""); print }' "$0"
	exit 0
}

BINARIES_ONLY=0
case "${1:-}" in
-h | --help) usage ;;
--binaries-only) BINARIES_ONLY=1 ;;
"") ;;
*) die "unknown argument: $1 (try --help)" ;;
esac

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------

PROV_DIR=
PROV_PENDING=0
VERIFY_DIR=
# Cleanup is limited to what this run created: PROV_DIR is set only by the
# provisioning branch and starts empty here, so an inherited environment value
# can never name something to delete. A handoff whose password is not yet in the config
# (PROV_PENDING=1) is kept so the operator can recover it.
cleanup() {
	[ -z "$VERIFY_DIR" ] || rm -rf "$VERIFY_DIR"
	if [ -n "${PROV_DIR:-}" ]; then
		if [ "${PROV_PENDING:-0}" = 1 ]; then
			warn "the minted password is not yet in the config — its handoff was kept in $PROV_DIR (0700); delete it once recovered."
		else
			rm -rf "$PROV_DIR"
		fi
	fi
}
trap cleanup EXIT

# The checkout is the one this script's own path leads to on the filesystem
# (#764): a logical cd cancels `link/..` before following the link and so
# picked the caller's directory, and a set CDPATH made cd print into the lookup.
# CDPATH is unset rather than blanked: dash takes an empty CDPATH as "." and prints.
SCRIPT_DIR=$(dirname -- "${BASH_SOURCE[0]}")
REPO_ROOT=$(unset CDPATH; cd -P -- "$SCRIPT_DIR/.." && pwd)

BIN_DIR="$HOME/.local/bin"
BIN="$BIN_DIR/safehoused"
MCP_BIN="$BIN_DIR/safehouse-mcp"
CONFIG_DIR="$HOME/.config/safehoused"
CONFIG="$CONFIG_DIR/config.toml"
STATE_DIR="$HOME/.local/state/safehoused"
SERVICE_LABEL="com.safehouse.safehoused"

OS=$(uname -s)

# ---------------------------------------------------------------------------
# 0. Prerequisites
# ---------------------------------------------------------------------------

step "Checking prerequisites"

command -v cargo >/dev/null 2>&1 ||
	die "cargo not found — install Rust from https://rustup.rs and re-run."
command -v jq >/dev/null 2>&1 ||
	die "jq not found — install it (e.g. 'brew install jq' / 'apt install jq') and re-run."
[ -f "$REPO_ROOT/Cargo.toml" ] ||
	die "run this from a safehouse checkout (no Cargo.toml at $REPO_ROOT)."
[ -f "$REPO_ROOT/safehoused/Cargo.toml" ] ||
	die "safehoused/ crate not found under $REPO_ROOT."

case "$OS" in
Darwin) ok "macOS host — will supervise via launchd" ;;
Linux)
	command -v systemctl >/dev/null 2>&1 ||
		die "systemd (systemctl) not found — this installer supervises the
     daemon with 'systemd --user'. On a non-systemd host, build with
     'cargo build --release -p safehoused -p safehouse-mcp' and run the
     daemon under your own supervisor instead."
	ok "Linux host — will supervise via systemd --user"
	;;
*) die "unsupported OS '$OS' — only macOS (launchd) and Linux (systemd) are supported." ;;
esac

printf '\n'
if [ -n "${SAFEHOUSE_ADMIN_HOMESERVER:-}" ] && [ -n "${SAFEHOUSE_ADMIN_USERNAME:-}" ] &&
	[ -n "${SAFEHOUSE_ADMIN_PASSWORD:-}" ] && [ -n "${SAFEHOUSE_ADMIN_ROOM:-}" ]; then
	ok "SAFEHOUSE_ADMIN_* env present — will mint the bot account via admin-room automation"
	info "(scripts/provision-host.sh, issue #94) if this is a fresh config, no admin step needed."
else
	info "Reminder: this installer does NOT create the bot's Matrix account unless"
	info "SAFEHOUSE_ADMIN_HOMESERVER/SAFEHOUSE_ADMIN_USERNAME/SAFEHOUSE_ADMIN_PASSWORD/"
	info "SAFEHOUSE_ADMIN_ROOM are set (see scripts/provision-host.sh, issue #94). Without"
	info "those, it is a homeserver-admin action — if the bot user does not exist yet,"
	info "create it first — see:"
	info "  docs/research/2026-07-26-homeserver.md#creating-a-user-on-an-already-running-server"
fi
printf '\n'

# ---------------------------------------------------------------------------
# 1. Build the binaries
# ---------------------------------------------------------------------------

step "Building safehoused + safehouse-mcp (cargo build --release)"
# Install what this build produced, from wherever Cargo put it. CARGO_TARGET_DIR,
# build.target-dir and build.target each move the output away from
# $REPO_ROOT/target/release, where an earlier build's pair may still be sitting.
# So ask Cargo rather than assume: its JSON messages (stdout, one object per
# line) name each binary's "executable", rebuilt or already fresh. Progress and
# compiler diagnostics still render on stderr.
BUILD_MESSAGES=$(cd "$REPO_ROOT" && cargo build --release -p safehoused -p safehouse-mcp \
	--message-format=json-render-diagnostics)

# Print the decoded path from the requested binary's compiler-artifact message.
built_executable() {
	local exe
	exe=$(jq -r --arg bin "$1" '
		select(.reason == "compiler-artifact" and .target.kind == ["bin"] and .target.name == $bin)
		| .executable | strings
	' <<<"$BUILD_MESSAGES") || die "could not decode Cargo build messages."
	if [ -z "$exe" ] || [ ! -f "$exe" ]; then
		die "cargo build did not report a usable path for the $1 executable — nothing installed for it."
	fi
	printf '%s\n' "$exe"
}
BUILT_BIN=$(built_executable safehoused)
BUILT_MCP_BIN=$(built_executable safehouse-mcp)

mkdir -p "$BIN_DIR"
install -m 0755 "$BUILT_BIN" "$BIN"
ok "installed $BIN"
install -m 0755 "$BUILT_MCP_BIN" "$MCP_BIN"
ok "installed $MCP_BIN"

case ":$PATH:" in
*":$BIN_DIR:"*) ;;
*) warn "$BIN_DIR is not on your PATH — add it so 'safehoused' and 'safehouse-mcp' are runnable directly." ;;
esac

# Single source of truth for the config schema version (issue #101,
# provisioning parity): read from the binary we just built rather than
# hand-duplicating the number here, so this script can never drift from
# safehoused/src/main.rs::CONFIG_SCHEMA_VERSION.
CURRENT_SCHEMA_VERSION=$("$BIN" --schema-version)

if [ "$BINARIES_ONLY" = 1 ]; then
	printf '\n'
	ok "binaries only — no config written, no boot verification, no service installed"
	exit 0
fi

# ---------------------------------------------------------------------------
# 2. Config
# ---------------------------------------------------------------------------
#
# No-clobber: an existing config is left exactly as is (idempotent re-run =
# re-verify, not re-login). Secrets are read with `read -s` and written straight
# into a 0600 file; nothing is echoed or command-substituted.

# TOML basic-string escaper (backslash + double-quote only; pure bash, no
# subprocess, so the secret never reaches argv or history).
toml_escape() {
	local s=$1
	s=${s//\\/\\\\}
	s=${s//\"/\\\"}
	printf '%s' "$s"
}

# JSON string-body escaper (RFC 8259 §7): backslash, double-quote and every
# C0 control. Same shape as toml_escape — pure bash, no subprocess.
json_escape() {
	local s=$1 i raw esc
	s=${s//\\/\\\\}
	s=${s//\"/\\\"}
	s=${s//$'\n'/\\n}
	s=${s//$'\r'/\\r}
	s=${s//$'\t'/\\t}
	for ((i = 1; i < 32; i++)); do
		case $i in 9 | 10 | 13) continue ;; esac
		printf -v raw '\\x%02x' "$i"
		printf -v raw '%b' "$raw"
		printf -v esc '\\u%04x' "$i"
		s=${s//"$raw"/$esc}
	done
	printf '%s' "$s"
}

# POSIX single-quote escaper for a shell value: ' becomes '\'' and the whole
# is wrapped in '...'. Evaluates back to the exact string in sh, bash and zsh.
shell_quote() {
	local s=$1
	s=${s//\'/\'\\\'\'}
	printf "'%s'" "$s"
}

if [ -f "$CONFIG" ]; then
	step "Config already present — keeping it (idempotent re-run)"

	# Provisioning-parity check (issue #101): warn — never rewrite — when an
	# existing config predates the binary's current schema. This is the
	# no-clobber block, so the only allowed action here is a warning; a
	# stale config keeps booting exactly as before until an operator
	# chooses to hand-edit it (see safehoused/example-config.toml).
	CONFIG_SCHEMA_VERSION=$(grep -E '^schema_version[[:space:]]*=' "$CONFIG" | head -1 | grep -oE '[0-9]+' || true)
	CONFIG_SCHEMA_VERSION=${CONFIG_SCHEMA_VERSION:-0}
	if [ "$CONFIG_SCHEMA_VERSION" -lt "$CURRENT_SCHEMA_VERSION" ]; then
		warn "$CONFIG has schema_version=$CONFIG_SCHEMA_VERSION, behind the current"
		warn "schema_version=$CURRENT_SCHEMA_VERSION. A newer optional field may exist that this"
		warn "config predates (e.g. [egress], #30) and will never appear on its own —"
		warn "compare against safehoused/example-config.toml and hand-edit $CONFIG"
		warn "if you want it. This installer never rewrites an existing config."
	else
		ok "$CONFIG schema_version=$CONFIG_SCHEMA_VERSION is current"
	fi

	ok "$CONFIG left untouched"
else
	step "Writing config ($CONFIG)"

	HOMESERVER_DEFAULT=${SAFEHOUSE_ADMIN_HOMESERVER:-https://matrix.example.com}
	printf 'Homeserver base URL [%s]: ' "$HOMESERVER_DEFAULT"
	read -r HOMESERVER
	HOMESERVER=${HOMESERVER:-$HOMESERVER_DEFAULT}

	# The store passphrase is 32 bytes from the kernel, written as 64 lowercase
	# hex digits. It is generated and checked here, before this run creates
	# anything — no account on the homeserver, no config on disk — so a read
	# that fails or comes back short stops the install instead of reaching the
	# config. One bounded read, no pipeline: od's own exit status is the one
	# tested. -v stops od folding a repeated line into "*". Existing configs and
	# --binaries-only never get here, so only a fresh config needs od.
	#
	# Un-export first: if the caller's environment exported a variable of this
	# name, the assignment would otherwise hand the new value to every child
	# process below, the provisioner included. (allexport would do the same; it
	# is turned off at the top.)
	export -n STORE_PASSPHRASE
	STORE_PASSPHRASE=$(LC_ALL=C od -A n -v -N 32 -t x1 /dev/urandom) ||
		die "could not generate the store passphrase — 'od' must be able to read
     32 bytes from /dev/urandom. No account or config was created; fix that
     and re-run."
	STORE_PASSPHRASE=${STORE_PASSPHRASE//[[:space:]]/}
	# The digits are listed rather than given as ranges, so no locale's
	# collation can widen what passes.
	if [ "${#STORE_PASSPHRASE}" -ne 64 ] || [[ $STORE_PASSPHRASE == *[!0123456789abcdef]* ]]; then
		die "could not generate the store passphrase — 'od' did not return 32 bytes
     as 64 lowercase hex digits. No account or config was created; fix that
     and re-run."
	fi

	if [ -n "${SAFEHOUSE_ADMIN_HOMESERVER:-}" ] && [ -n "${SAFEHOUSE_ADMIN_USERNAME:-}" ] &&
		[ -n "${SAFEHOUSE_ADMIN_PASSWORD:-}" ] && [ -n "${SAFEHOUSE_ADMIN_ROOM:-}" ]; then
		step "Minting the bot account via admin-room automation (scripts/provision-host.sh, #94)"
		HOST_LABEL=${SAFEHOUSE_HOST_LABEL:-$(hostname -s 2>/dev/null || hostname)}
		# The minted password travels by 0600 file, never by a stream or a
		# captured log (issue #274). The handoff lives in an installer-owned
		# private directory (never a caller-supplied path), so cleanup can only
		# ever remove what this run created. The captured provisioner output
		# holds no credential, so `cat`-ing it on failure is safe.
		PROV_DIR=$(mktemp -d "${TMPDIR:-/tmp}/safehoused-provision.XXXXXX")
		PROV_PENDING=1
		PASSWORD_FILE="$PROV_DIR/password"
		export PROVISION_PASSWORD_FILE="$PASSWORD_FILE"
		PROV_OUT="$PROV_DIR/output"
		# SCRIPT_DIR is the script's path as invoked; the installer never
		# changes directory, so the sibling still resolves from it.
		if "$SCRIPT_DIR/provision-host.sh" --host "$HOST_LABEL" >"$PROV_OUT" 2>&1; then
			USERNAME=$(grep -E '^USERNAME=' "$PROV_OUT" | tail -1 | cut -d= -f2- || true)
			[ -n "$USERNAME" ] || die "provision-host.sh did not print USERNAME — see $PROV_OUT (handoff kept in $PROV_DIR)."
			[ -f "$PASSWORD_FILE" ] || die "provision-host.sh did not write the password file $PASSWORD_FILE — see $PROV_OUT."
			[ -s "$PASSWORD_FILE" ] || die "password file $PASSWORD_FILE is empty — see $PROV_OUT."
			PASSWORD=$(cat "$PASSWORD_FILE")
			ok "minted bot account $USERNAME via admin-room automation"
			info "(password came in via a 0600 file; it is kept until the config below is written)"
			# Surface what the wrapper reported on success: unconfirmed-ack
			# warnings and the manual invite instructions (credential-free).
			grep -E '^warn ' "$PROV_OUT" >&2 || true
		else
			cat "$PROV_OUT" >&2
			die "admin-room account creation failed — see output above. If the account may have been
     created, its password handoff (if any) is kept in $PROV_DIR; otherwise unset
     SAFEHOUSE_ADMIN_* to fall back to manual entry."
		fi
		unset PROVISION_PASSWORD_FILE
	else
		printf 'Bot username (login only — no @, no :server) [safehouse-bot]: '
		read -r USERNAME
		USERNAME=${USERNAME:-safehouse-bot}

		printf 'Bot password: '
		read -r -s PASSWORD
		printf '\n'
		[ -n "$PASSWORD" ] || die "password must not be empty."
	fi

	info "The recovery passphrase is the ONLY headless way back after a crypto-"
	info "store loss (decisions.md D10). Store it OFF this host. On first-ever"
	info "boot for this account it is minted into secret storage; re-use the"
	info "same value on every future host/reinstall for this account."
	printf 'Recovery passphrase: '
	read -r -s RECOVERY
	printf '\n'
	[ -n "$RECOVERY" ] || die "recovery passphrase must not be empty."

	# Soft reachability probe — the daemon surfaces the authoritative error, but
	# catching an obviously-wrong URL here saves a confusing boot failure.
	if command -v curl >/dev/null 2>&1; then
		if curl -fsS --max-time 10 "$HOMESERVER/_matrix/client/versions" >/dev/null 2>&1; then
			ok "homeserver reachable"
		else
			warn "could not reach $HOMESERVER/_matrix/client/versions — continuing;"
			warn "the daemon boot below will fail with the real error if it is wrong."
		fi
	fi

	mkdir -p "$CONFIG_DIR" "$STATE_DIR"
	chmod 700 "$STATE_DIR"

	# Create the file empty at 0600 BEFORE writing any secret into it.
	( umask 077 && : >"$CONFIG" )
	chmod 600 "$CONFIG"

	{
		printf '# Generated by scripts/install.sh — see safehoused/example-config.toml\n'
		printf '# for the full documented field reference. Permissions: 0600.\n\n'
		printf 'homeserver = "%s"\n' "$(toml_escape "$HOMESERVER")"
		printf 'username = "%s"\n' "$(toml_escape "$USERNAME")"
		printf 'password = "%s"\n' "$(toml_escape "$PASSWORD")"
		printf 'state_dir = "%s"\n' "$(toml_escape "$STATE_DIR")"
		printf 'store_passphrase = "%s"\n' "$(toml_escape "$STORE_PASSPHRASE")"
		printf 'recovery_passphrase = "%s"\n' "$(toml_escape "$RECOVERY")"
		printf '\n'
		printf '# Personas allowed to attach over the unix socket. The loom-daemon\n'
		printf '# integration attaches as "loom_daemon". The allowlist is read once at\n'
		printf '# boot (not hot-reloaded), so it is baked in here before first start.\n'
		printf 'personas = ["loom_daemon"]\n'
		printf '\n'
		printf '# Config schema this file was written against (issue #101) — lets a\n'
		printf '# future re-run of this installer warn if this config falls behind.\n'
		printf 'schema_version = %s\n' "$CURRENT_SCHEMA_VERSION"
	} >>"$CONFIG"

	# Scrub secrets from the shell as soon as they are on disk.
	unset PASSWORD RECOVERY STORE_PASSPHRASE

	# The config now holds the password: only now is the handoff disposable.
	PROV_PENDING=0

	ok "wrote $CONFIG (0600)"
fi

# ---------------------------------------------------------------------------
# 3. First-run / warm-start verification
# ---------------------------------------------------------------------------
#
# Run the daemon in the foreground and watch for its own boot-success line,
# then stop it and require a clean exit — both, or the host is not ready.
# Only one process may hold the encrypted store at a time, so if the service
# is already installed we stop it first, verify, then (re)start it below.

stop_service() {
	case "$OS" in
	Darwin)
		launchctl bootout "gui/$(id -u)/$SERVICE_LABEL" >/dev/null 2>&1 || true
		;;
	Linux)
		systemctl --user stop safehoused.service >/dev/null 2>&1 || true
		;;
	esac
}

step "Verifying boot (login, cross-signing, recovery)"
stop_service

VERIFY_DIR=$(mktemp -d "${TMPDIR:-/tmp}/safehoused-verify.XXXXXX")
VERIFY_LOG="$VERIFY_DIR/boot.log"
VERIFY_SOCKET="$VERIFY_DIR/socket"

SAFEHOUSED_INSTALL_SOCKET_REPORT="$VERIFY_SOCKET" "$BIN" "$CONFIG" >"$VERIFY_LOG" 2>&1 &
VERIFY_PID=$!

boot_ok=0
rpc_ok=0
deadline=$((SECONDS + 180))
# The RPC task can bind after the sync loop starts. Read its NUL-terminated
# report directly so even a trailing newline in the bound name survives.
while kill -0 "$VERIFY_PID" 2>/dev/null; do
	if grep -q "entering sync loop" "$VERIFY_LOG"; then
		boot_ok=1
	fi
	if [ -f "$VERIFY_SOCKET" ] && IFS= read -r -d '' SOCKET_PATH <"$VERIFY_SOCKET"; then
		rpc_ok=1
	fi
	if [ "$boot_ok" -eq 1 ] && [ "$rpc_ok" -eq 1 ]; then
		break
	fi
	if [ "$SECONDS" -gt "$deadline" ]; then
		break
	fi
	sleep 1
done

if [ "$boot_ok" -eq 1 ] && [ "$rpc_ok" -eq 1 ]; then
	# Show the load-bearing "device ... cross-signed; backup ..." line.
	grep "cross-signed" "$VERIFY_LOG" | sed 's/^/    /' || true
	# Reaching the sync loop is only half the check. The daemon can still fail
	# on the way out — its final room-key backup flush turns an error into a
	# failing exit — so ask it to stop and require a clean exit before calling
	# the host ready. The request has to land, too: a daemon that is already
	# gone when the signal is sent was never asked to stop, so its exit status,
	# zero included, is not the result of a requested shutdown.
	signal_ok=1
	kill -INT "$VERIFY_PID" 2>/dev/null || signal_ok=0
	verify_rc=0
	wait "$VERIFY_PID" 2>/dev/null || verify_rc=$?
	if [ "$signal_ok" -ne 1 ]; then
		printf '\n%s--- daemon reached the sync loop, then exited on its own with status %s before it was asked to stop ---%s\n' "$C_RED" "$verify_rc" "$C_RESET" >&2
		sed 's/^/    /' "$VERIFY_LOG" >&2
		die "boot verification failed at shutdown — service NOT installed. The
     shutdown request could not be delivered: the daemon booted, then exited
     on its own (exit status $verify_rc) before it was asked to stop, so no
     requested shutdown was verified. Its output is shown above. Fix the
     cause and re-run."
	fi
	if [ "$verify_rc" -ne 0 ]; then
		printf '\n%s--- daemon reached the sync loop, then exited with status %s when asked to stop ---%s\n' "$C_RED" "$verify_rc" "$C_RESET" >&2
		sed 's/^/    /' "$VERIFY_LOG" >&2
		die "boot verification failed at shutdown — service NOT installed. The
     daemon booted, but did not exit cleanly when asked to stop (exit status
     $verify_rc); its own error is shown above. Fix the cause and re-run."
	fi
	if [ -z "$SOCKET_PATH" ]; then
		sed 's/^/    /' "$VERIFY_LOG" >&2
		die "daemon reported an empty rpc socket path — service NOT installed."
	fi
	case "$SOCKET_PATH" in
	/*) ;;
	*) die "relative rpc socket path — use an absolute path for socket_path (or for state_dir if socket_path is unset) in $CONFIG and re-run." ;;
	esac
	ok "boot verified (device cross-signed, recovery enabled)"
else
	# Failed or timed out — reproduce the daemon's own error and stop.
	running=0
	if kill -0 "$VERIFY_PID" 2>/dev/null; then
		running=1
		kill -INT "$VERIFY_PID" 2>/dev/null || true
		wait "$VERIFY_PID" 2>/dev/null || true
	fi
	if [ "$boot_ok" -eq 0 ]; then
		if [ "$running" -eq 1 ]; then
			printf '\n%s--- daemon did not reach the sync loop within 180s ---%s\n' "$C_RED" "$C_RESET" >&2
		else
			printf '\n%s--- daemon exited before boot completed ---%s\n' "$C_RED" "$C_RESET" >&2
		fi
	else
		printf '\n%s--- daemon reached the sync loop but never reported its rpc socket ---%s\n' "$C_RED" "$C_RESET" >&2
	fi
	sed 's/^/    /' "$VERIFY_LOG" >&2
	die "boot verification failed — service NOT installed. Fix the config
     ($CONFIG) and re-run. Common causes: wrong bot password, wrong recovery
     passphrase, unreachable homeserver."
fi

# ---------------------------------------------------------------------------
# 4. Supervised service
# ---------------------------------------------------------------------------

install_launchd() {
	local plist="$HOME/Library/LaunchAgents/$SERVICE_LABEL.plist"
	local logdir="$HOME/Library/Logs"
	mkdir -p "$(dirname "$plist")" "$logdir"

	# launchd must start exactly what boot verification just ran: the same
	# executable, with the same config as its first argument. Those paths are
	# data, not markup, so nothing is pasted into the XML by the shell. jq takes
	# each value as an --arg and `@html` escapes it where it is interpolated
	# (& < > ' "), leaving the template's own tags alone: a home directory named
	# `R&D` stays well-formed, and one literally named `R&amp;D` is not decoded
	# into a different directory. The template is one jq string, so its lines
	# start at the margin: indentation here would end up in the file. The
	# label's variable is not called $label because jq before 1.7 reserves that
	# word and fails to compile the template.
	jq -nr --arg service "$SERVICE_LABEL" --arg bin "$BIN" --arg config "$CONFIG" \
		--arg logdir "$logdir" '@html "<?xml version=\"1.0\" encoding=\"UTF-8\"?>
<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">
<plist version=\"1.0\">
<dict>
    <key>Label</key>
    <string>\($service)</string>
    <key>ProgramArguments</key>
    <array>
        <string>\($bin)</string>
        <string>\($config)</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>ThrottleInterval</key>
    <integer>5</integer>
    <key>ProcessType</key>
    <string>Background</string>
    <key>StandardOutPath</key>
    <string>\($logdir)/safehoused.out.log</string>
    <key>StandardErrorPath</key>
    <string>\($logdir)/safehoused.err.log</string>
</dict>
</plist>"' >"$plist"
	chmod 644 "$plist"

	# bootout is a no-op if not loaded (stop_service already ran); bootstrap
	# (re)loads the refreshed definition, kickstart -k forces a fresh start.
	launchctl bootout "gui/$(id -u)/$SERVICE_LABEL" >/dev/null 2>&1 || true
	launchctl bootstrap "gui/$(id -u)" "$plist"
	launchctl kickstart -k "gui/$(id -u)/$SERVICE_LABEL" >/dev/null 2>&1 || true
	ok "launchd agent installed: $plist"
	info "logs: $logdir/safehoused.{out,err}.log"
	info "status: launchctl print gui/$(id -u)/$SERVICE_LABEL | head"
}

install_systemd() {
	local unitdir="$HOME/.config/systemd/user"
	local unit="$unitdir/safehoused.service"
	mkdir -p "$unitdir"

	# The unit is the same text on every host: the quoted delimiter keeps the
	# shell from expanding anything in it. ExecStart names $BIN and $CONFIG
	# through %h instead — both sit under $HOME, and the user manager that
	# finds this unit under $HOME resolves %h to that same directory. Pasting
	# the two paths in as text made systemd parse them a second time, so a
	# home directory with a space in it named a different executable than the
	# one just verified (#763).
	cat >"$unit" <<-'UNIT'
		[Unit]
		Description=safehoused — per-host Matrix daemon (safehouse)
		After=network-online.target
		Wants=network-online.target

		[Service]
		Type=simple
		# %h is this user's home directory. systemd fills it in after it has
		# split the line into arguments, so a space or a "%" in that path
		# stays part of the argument. The leading ":" (systemd 242 or newer)
		# turns off $VARIABLE substitution, so a "$" in it is kept as well.
		ExecStart=:%h/.local/bin/safehoused %h/.config/safehoused/config.toml
		Restart=always
		RestartSec=5
		# Stop with SIGINT so the daemon runs its clean-shutdown path (socket
		# cleanup + room-key backup flush) instead of dying on the default
		# SIGTERM. The daemon also handles SIGTERM identically, so this is
		# belt-and-braces; the generous timeout covers wait_for_steady_state's
		# network I/O before systemd escalates to SIGKILL.
		KillSignal=SIGINT
		TimeoutStopSec=120

		[Install]
		WantedBy=default.target
	UNIT
	chmod 644 "$unit"

	systemctl --user daemon-reload
	systemctl --user enable --now safehoused.service
	ok "systemd --user unit installed: $unit"

	# Without lingering the unit stops when the login session ends.
	if command -v loginctl >/dev/null 2>&1; then
		if ! loginctl show-user "$(id -un)" -p Linger 2>/dev/null | grep -q 'Linger=yes'; then
			warn "user lingering is off — the daemon stops when you log out."
			warn "enable persistence with:  sudo loginctl enable-linger $(id -un)"
		fi
	fi
	info "status: systemctl --user status safehoused.service"
	info "logs:   journalctl --user -u safehoused.service -f"
}

step "Installing supervised service"
case "$OS" in
Darwin) install_launchd ;;
Linux) install_systemd ;;
esac

# ---------------------------------------------------------------------------
# 5. Loom handoff
# ---------------------------------------------------------------------------

printf '\n'
printf 'Fleet room (id or #alias:server) to show in the loom block [optional]: '
read -r FLEET_ROOM
FLEET_ROOM=${FLEET_ROOM:-"!your-fleet-room:your-server"}

printf '\n%s================= safehoused is up — loom handoff =================%s\n\n' "$C_BOLD" "$C_RESET"

printf 'Wire loom-daemon at this host by adding to its .loom/config.json:\n\n'
cat <<-JSON
	  "safehouse": {
	    "enabled": true,
	    "socket": "$(json_escape "$SOCKET_PATH")",
	    "room": "$FLEET_ROOM",
	    "persona": "loom_daemon"
	  }
JSON

printf '\nEquivalently, loom resolves the socket from (first match wins):\n'
# shellcheck disable=SC2016  # literal env-var names, must not expand
printf '    config safehouse.socket  ->  $LOOM_SAFEHOUSE_SOCKET  ->  $SAFEHOUSED_SOCKET\n'
printf 'so you can instead export:\n\n'
printf '    export SAFEHOUSED_SOCKET=%s\n' "$(shell_quote "$SOCKET_PATH")"

printf '\n%sBefore it works end-to-end:%s\n' "$C_BOLD" "$C_RESET"
printf '  1. The persona allowlist already includes "loom_daemon" in your\n'
printf '     config (it is read once at boot — do not add it after start).\n'
printf '  2. Invite the bot to the fleet room from a human Element session:\n'
printf '     invite  @%s:<your-server>  to  %s\n' "${USERNAME:-safehouse-bot}" "$FLEET_ROOM"
printf '     (the daemon auto-joins invites; it never provisions rooms itself).\n'
printf '  3. Restart loom-daemon so it picks up the new config.\n'
printf '  4. Verify: send a message to the fleet room and watch it arrive on\n'
printf '     the human Element client, then have a loom agent read it back.\n'

printf '\n%sAgents on this host:%s the safehouse-mcp shim is installed at\n' "$C_BOLD" "$C_RESET"
printf '  %s\n' "$MCP_BIN"
printf '  Register it per agent with scripts/install-skill.sh (prints each line).\n'
printf '  Each agent needs its own persona in the daemon'"'"'s allowlist (the\n'
printf '  personas key in %s, read once at boot — add it, then restart the\n' "$CONFIG"
printf '  service). See README "Agent skill".\n'

printf '\n%s==================================================================%s\n\n' "$C_BOLD" "$C_RESET"
ok "done"
