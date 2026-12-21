#!/usr/bin/env bash
# Tests for scripts/install.sh's loom handoff (issue #304): the installer must
# hand clients the socket the DAEMON reported for the config it just verified —
# never a path derived from the installer's own defaults — rendered as a JSON
# string in the loom block and as a shell-quoted export.
#
# Hermetic: a temp HOME, a temp fake checkout, stub
# cargo/systemctl/launchctl/loginctl/curl on PATH and a stub daemon standing in
# for safehoused (no homeserver, no build). Needs jq and python3.
#
#   scripts/test-install.sh
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
INSTALL="$HERE/install.sh"
RPC_SRC="$HERE/../safehoused/src/rpc.rs"
for tool in jq python3; do
	command -v "$tool" >/dev/null 2>&1 || { echo "FAIL: $tool is required" >&2; exit 1; }
done
T=$(mktemp -d)
trap 'rm -rf "$T"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok - $*"; }

# --- the daemon line install.sh parses is still the one rpc.rs prints --------
# The stub daemon below and install.sh's extractor both key on this literal; a
# rename in rpc.rs must fail here, not on a real host's handoff.
grep -qF 'safehoused: rpc listening on {}' "$RPC_SRC" ||
	fail "rpc.rs no longer prints 'safehoused: rpc listening on {}' — install.sh parses that line for the handoff"
pass "rpc.rs still prints the 'rpc listening on' line install.sh parses"

# --- fixture: fake checkout, stubs, stub daemon ------------------------------
mkdir -p "$T/repo/scripts" "$T/repo/safehoused" "$T/bin" "$T/home"
cp "$INSTALL" "$T/repo/scripts/install.sh"
: >"$T/repo/Cargo.toml"
: >"$T/repo/safehoused/Cargo.toml"

cat >"$T/stub-daemon" <<'EOF'
#!/usr/bin/env python3
# Stand-in for safehoused, driven by test-install.sh. Answers
# --schema-version; otherwise prints the boot lines install.sh waits on,
# naming $FAKE_DAEMON_SOCKET as the socket it bound. install.sh starts the
# daemon with `&` from a non-interactive shell, so SIGINT arrives IGNORED —
# a shell stub could never react to its kill -INT (bash cannot trap a signal
# ignored on entry); this one does, like the real daemon. Like the real
# daemon's spawned rpc task, the listening line lands AFTER the sync-loop
# line — 1.5s later here, longer than the installer's 1s poll, so an
# installer that stops waiting at the sync-loop line races ahead of the
# socket it needs. Never outlives the installer that started it.
import os
import signal
import sys
import time

if sys.argv[1:2] == ["--schema-version"]:
    print(7)
    sys.exit(0)
signal.signal(signal.SIGINT, lambda *_: sys.exit(0))
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
print("safehoused: device STUB cross-signed; backup Ok(())", flush=True)
print("safehoused: entering sync loop (sync v2); ctrl-c to stop", flush=True)
time.sleep(1.5)
print("safehoused: rpc listening on " + os.environ.get("FAKE_DAEMON_SOCKET", ""), flush=True)
parent = os.getppid()
while True:
    try:
        os.kill(parent, 0)
    except OSError:
        sys.exit(0)
    time.sleep(1)
EOF
chmod 0755 "$T/stub-daemon"

cat >"$T/bin/cargo" <<'EOF'
#!/usr/bin/env bash
# install.sh runs `cargo build --release -p safehoused` from the repo root and
# then installs target/release/safehoused: publish the stub daemon there.
mkdir -p target/release
cp "$STUB_DAEMON" target/release/safehoused
EOF
for cmd in systemctl launchctl; do
	printf '#!/usr/bin/env bash\nexit 0\n' >"$T/bin/$cmd"
done
printf '#!/usr/bin/env bash\necho Linger=yes\n' >"$T/bin/loginctl"
printf '#!/usr/bin/env bash\nexit 22\n' >"$T/bin/curl"
chmod 0755 "$T/bin/"*

CONFIG="$T/home/.config/safehoused/config.toml"
STDIN=$'https://matrix.example.com\nstub-bot\nstub-password\nstub-recovery\n\n'

# run_installer <socket the stub daemon reports> — prints the installer's
# stdout, or dumps its stderr and returns 1. A watchdog caps the run so a
# regression can never hang the suite.
run_installer() {
	local pid secd=0
	env -i HOME="$T/home" PATH="$T/bin:/usr/bin:/bin" STUB_DAEMON="$T/stub-daemon" \
		FAKE_DAEMON_SOCKET="$1" bash "$T/repo/scripts/install.sh" <<<"$STDIN" >"$T/out" 2>"$T/err" &
	pid=$!
	while kill -0 "$pid" 2>/dev/null; do
		if [ "$secd" -ge 120 ]; then
			kill -TERM "$pid" 2>/dev/null
			fail "installer did not exit within 120s; last output: $(tail -n 5 "$T/out" "$T/err")"
		fi
		sleep 1
		secd=$((secd + 1))
	done
	wait "$pid" || { cat "$T/out" "$T/err" >&2; return 1; }
	cat "$T/out"
}

# json_socket <installer stdout> — the loom block's safehouse.socket, parsed
json_socket() {
	local frag
	frag=$(sed -n '/^  "safehouse": {/,/^  }$/p' <<<"$1")
	[ -n "$frag" ] || fail "no loom JSON block in the handoff"
	printf '{%s}\n' "$frag" | jq -e -r '.safehouse.socket' 2>/dev/null ||
		fail "the loom block is not valid JSON with a safehouse.socket: $frag"
}

# export_socket <shell> <installer stdout> — SAFEHOUSED_SOCKET after the printed
# export line is evaluated in that shell with an empty environment
export_socket() {
	local line
	line=$(sed -n 's/^[[:space:]]*\(export SAFEHOUSED_SOCKET=.*\)$/\1/p' <<<"$2")
	[ -n "$line" ] || fail "no 'export SAFEHOUSED_SOCKET=' line in the handoff"
	env -i "$1" -c "$line
printf '%s' \"\$SAFEHOUSED_SOCKET\""
}

# check_handoff <label> <expected socket> <installer stdout>
check_handoff() {
	local got sh
	got=$(json_socket "$3")
	[ "$got" = "$2" ] || fail "$1: loom block socket is '$got', want '$2'"
	for sh in /bin/sh bash; do
		got=$(export_socket "$sh" "$3") || fail "$1: the export line does not evaluate in $sh"
		[ "$got" = "$2" ] || fail "$1: export evaluates to '$got' in $sh, want '$2'"
	done
}

# scenario <label> <socket the stub daemon reports> — run the installer, check
# both handoff values, re-run and check the config survived byte-for-byte
scenario() {
	local out
	out=$(run_installer "$2") || fail "$1: installer run failed (output above)"
	check_handoff "$1" "$2" "$out"
	cp "$CONFIG" "$T/config.before"
	out=$(run_installer "$2") || fail "$1: installer re-run failed (output above)"
	cmp -s "$CONFIG" "$T/config.before" || fail "$1: re-run modified the existing config"
	check_handoff "$1 (re-run)" "$2" "$out"
	pass "$1: JSON + export carry the daemon's socket; re-run left the config intact"
}

# --- 1. default config, written by the installer itself ----------------------
DEFAULT_SOCKET="$T/home/.local/state/safehoused/safehoused.sock"
scenario "default config" "$DEFAULT_SOCKET"
grep -q "^state_dir = \"$T/home/.local/state/safehoused\"$" "$CONFIG" ||
	fail "fresh run did not write the default state_dir"

# --- 2. custom state_dir (operator-edited config, with a space and a ') ------
# The daemon puts the socket under the configured state_dir when socket_path
# is unset (safehoused/src/main.rs::run).
CUSTOM_STATE="$T/home/local's state/safehoused"
cat >"$CONFIG" <<EOF
homeserver = "https://matrix.example.com"
username = "stub-bot"
password = "stub-password"
state_dir = "$CUSTOM_STATE"
schema_version = 7
EOF
scenario "custom state_dir" "$CUSTOM_STATE/safehoused.sock"

# --- 3. explicit socket_path, unlike either default, with a space, " and \ ---
OVERRIDE="$T/home/agent sock \"end\\point\"/safehoused.sock"
printf "socket_path = '%s'\n" "$OVERRIDE" >>"$CONFIG"
scenario "explicit socket_path" "$OVERRIDE"

# --- a daemon that reports no socket stops the installer: no handoff ---------
if out=$(run_installer "" 2>/dev/null); then
	fail "installer succeeded although the daemon reported an empty rpc socket"
fi
grep -q "loom handoff" <<<"$out" && fail "handoff printed although the daemon reported an empty rpc socket"
grep -q "rpc socket" "$T/err" || fail "failure did not name the missing rpc socket: $(cat "$T/err")"
pass "empty daemon rpc socket: installer fails before the handoff"

echo "all install.sh handoff tests passed"
