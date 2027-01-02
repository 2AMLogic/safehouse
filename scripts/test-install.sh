#!/usr/bin/env bash
# Tests for scripts/install.sh's loom handoff (issue #304): the installer must
# hand clients the socket the DAEMON reported for the config it just verified —
# never a path derived from the installer's own defaults — rendered as a JSON
# string in the loom block and as a shell-quoted export.
#
# Hermetic: a temp HOME, a temp fake checkout, stub
# cargo/systemctl/launchctl/loginctl/curl on PATH and a stub daemon standing in
# for safehoused (no homeserver, no build). Needs jq and Python 3.11+ (tomllib).
#
#   scripts/test-install.sh
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
INSTALL="$HERE/install.sh"
RPC_SRC="$HERE/../safehoused/src/rpc.rs"
for tool in jq python3; do
	command -v "$tool" >/dev/null 2>&1 || { echo "FAIL: $tool is required" >&2; exit 1; }
done
fixture=$(mktemp -d)
# A short alias keeps AF_UNIX names within the platform limit. Binaries still
# live on the caller's executable temp volume, even if /tmp is noexec.
short_dir=$(mktemp -d /tmp/safehouse.XXXXXX)
trap 'rm -rf "$fixture" "$short_dir"' EXIT
T="$short_dir/t"
ln -s "$fixture" "$T"
fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok - $*"; }

# Keep the stub and installer in step with the real daemon's report interface.
grep -qF 'std::env::var_os("SAFEHOUSED_INSTALL_SOCKET_REPORT")' "$RPC_SRC" ||
	fail "rpc.rs no longer supports the installer's socket report"

# --- fixture: fake checkout, stubs, stub daemon ------------------------------
mkdir -p "$T/repo/scripts" "$T/repo/safehoused" "$T/bin" "$T/home" "$T/service" "$T/client"
cp "$INSTALL" "$T/repo/scripts/install.sh"
: >"$T/repo/Cargo.toml"
: >"$T/repo/safehoused/Cargo.toml"

cat >"$T/stub-daemon" <<'EOF'
#!/usr/bin/env python3
# Stand-in for safehoused, driven by test-install.sh. Answers
# --schema-version and binds the socket selected by the fixture config.
# install.sh starts the daemon with `&`, so SIGINT arrives ignored —
# a shell stub could never react to its kill -INT (bash cannot trap a signal
# ignored on entry); this one does, like the real daemon. Like the real
# daemon's spawned RPC task, the listener can become ready after the sync loop.
import os
from pathlib import Path
import signal
import socket
import sys
import time
import tomllib

if sys.argv[1:2] == ["--schema-version"]:
    print(7)
    sys.exit(0)
signal.signal(signal.SIGINT, lambda *_: sys.exit(0))
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
print("safehoused: device STUB cross-signed; backup Ok(())", flush=True)
print("safehoused: entering sync loop (sync v2); ctrl-c to stop", flush=True)
with open(sys.argv[1], "rb") as config_file:
    config = tomllib.load(config_file)
path = Path(config.get("socket_path", Path(config["state_dir"]) / "safehoused.sock"))
path.parent.mkdir(parents=True, exist_ok=True)
parent = os.getppid()
with socket.socket(socket.AF_UNIX) as listener:
    listener.bind(str(path))
    try:
        listener.listen()
        time.sleep(1.5)
        print("safehoused: rpc listening on " + str(path), flush=True)
        report = Path(os.environ["SAFEHOUSED_INSTALL_SOCKET_REPORT"])
        record = os.fsencode(path) + b"\0"
        mode = os.environ.get("TEST_REPORT")
        if mode == "empty":
            record = b"\0"
        elif mode == "partial":
            report.write_bytes(record[:-1])
            sys.exit(0)
        report.write_bytes(record)
        while os.getppid() == parent:
            time.sleep(0.1)
    finally:
        path.unlink()
EOF
chmod 0755 "$T/stub-daemon"

# install.sh installs whatever Cargo's JSON messages name. The stub cargo shared
# with test-install-verify.sh reports one binary per requested package, with
# the stub daemon (STUB_DAEMON, set by run_installer) as safehoused.
cp "$HERE/fixtures/stub-cargo.sh" "$T/bin/cargo"
for cmd in systemctl launchctl; do
	printf '#!/usr/bin/env bash\necho "%s $*" >>"%s"\n' "$cmd" "$T/service-calls" >"$T/bin/$cmd"
done
printf '#!/usr/bin/env bash\necho Linger=yes\n' >"$T/bin/loginctl"
# The reachability probe is unreachable (exit 22). Given TEST_SAVE_CONFIG, it
# first stands in for an operator who saved a config while the installer's
# prompts were open: it runs after them and before the config write.
cat >"$T/bin/curl" <<'STUB'
#!/usr/bin/env bash
if [ -n "${TEST_SAVE_CONFIG:-}" ]; then
	mkdir -p "$HOME/.config/safehoused"
	cp "$TEST_SAVE_CONFIG" "$HOME/.config/safehoused/config.toml"
	chmod 600 "$HOME/.config/safehoused/config.toml"
fi
exit 22
STUB
chmod 0755 "$T/bin/"*
ln -s "$(command -v python3)" "$T/bin/python3"

CONFIG="$T/home/.config/safehoused/config.toml"
STDIN=$'https://matrix.example.com\nstub-bot\nstub-password\nstub-recovery\n\n'

# Watchdog for run_installer: runs its arguments as a command for at most 120s.
# Exits 0 if the command succeeded, 1 if it failed in any way, and 124 only if
# it was still running at the limit, after killing and reaping it.
WATCHDOG='import subprocess, sys
try:
    rc = subprocess.call(sys.argv[1:], timeout=120)
except subprocess.TimeoutExpired:
    sys.exit(124)
sys.exit(0 if rc == 0 else 1)'

# run_installer [stub report mode] [NAME=value ...] — prints the installer's
# stdout, or dumps its stdout and stderr and returns 1. Further arguments
# are added to its environment.
# The watchdog caps the run so a regression can never hang the suite. It kills
# a stalled installer outright, which skips the installer's EXIT trap, so TMPDIR
# keeps the boot verification directory inside the fixture this suite removes
# itself.
run_installer() {
	local rc=0
	(cd "$T/service" && exec env -i HOME="$T/home" PATH="$T/bin:/usr/bin:/bin" TMPDIR="$T" \
		STUB_DAEMON="$T/stub-daemon" TEST_REPORT="${1:-}" "${@:2}" \
		python3 -c "$WATCHDOG" bash "$T/repo/scripts/install.sh") <<<"$STDIN" >"$T/out" 2>"$T/err" || rc=$?
	if [ "$rc" -eq 124 ]; then
		fail "installer did not exit within 120s; last output: $(tail -n 5 "$T/out" "$T/err")"
	fi
	[ "$rc" -eq 0 ] || { cat "$T/out" "$T/err" >&2; return 1; }
	cat "$T/out"
}

# json_socket <installer stdout> — the loom block's safehouse.socket, parsed
json_socket() {
	local frag
	frag=$(sed -n '/^  "safehouse": {/,/^  }$/p' <<<"$1")
	[ -n "$frag" ] || fail "no loom JSON block in the handoff"
	printf '{%s}\n' "$frag" | jq -e -j '.safehouse.socket' 2>/dev/null ||
		fail "the loom block is not valid JSON with a safehouse.socket: $frag"
}

# export_socket <shell> <installer stdout> — SAFEHOUSED_SOCKET after the printed
# export line is evaluated in that shell with an empty environment
export_socket() {
	local command
	# The quoted value may span lines. The installer ends the export with a
	# blank line followed by its next heading.
	command=$(sed -n '/^    export SAFEHOUSED_SOCKET=/,/^Before it works end-to-end:/{ /^Before it works end-to-end:/d; p; }' <<<"$2")
	[ -n "$command" ] || fail "no 'export SAFEHOUSED_SOCKET=' in the handoff"
	(cd "$T/client" && env -i "$1" -c "$command
printf '%s' \"\$SAFEHOUSED_SOCKET\"")
}

# check_handoff <label> <expected socket> <installer stdout>
check_handoff() {
	local sh
	json_socket "$3" >"$T/json-path" || fail "$1: invalid JSON handoff"
	printf '%s' "$2" >"$T/expected"
	cmp "$T/expected" "$T/json-path" || fail "$1: JSON socket path differs"
	for sh in /bin/sh bash; do
		export_socket "$sh" "$3" >"$T/shell-path" || fail "$1: invalid export in $sh"
		cmp "$T/expected" "$T/shell-path" || fail "$1: export in $sh differs"
	done

	# Simulate the service rebinding after verification. A client starting in
	# another directory must reach it with either handoff.
	python3 - "$2" "$T/client" "$T/json-path" "$T/shell-path" <<'PYCLIENT'
import os
from pathlib import Path
import socket
import sys

endpoint, client_dir, *outputs = sys.argv[1:]
with socket.socket(socket.AF_UNIX) as service:
    service.bind(endpoint)
    try:
        service.listen()
        os.chdir(client_dir)
        for output in outputs:
            with socket.socket(socket.AF_UNIX) as client:
                client.connect(Path(output).read_bytes())
            conn, _ = service.accept()
            conn.close()
    finally:
        os.unlink(endpoint)
PYCLIENT
}

# scenario <label> <expected socket> — run the installer, check
# both handoff values, re-run and check the config survived byte-for-byte
scenario() {
	local out
	out=$(run_installer) || fail "$1: installer run failed (output above)"
	check_handoff "$1" "$2" "$out"
	cp "$CONFIG" "$T/config.before"
	out=$(run_installer) || fail "$1: installer re-run failed (output above)"
	cmp -s "$CONFIG" "$T/config.before" || fail "$1: re-run modified the existing config"
	check_handoff "$1 (re-run)" "$2" "$out"
	pass "$1: JSON + export carry the daemon's socket; re-run left the config intact"
}

# --- 1. default config, written by the installer itself ----------------------
DEFAULT_SOCKET="$T/home/.local/state/safehoused/safehoused.sock"
scenario "default config" "$DEFAULT_SOCKET"
grep -q "^state_dir = \"$T/home/.local/state/safehoused\"$" "$CONFIG" ||
	fail "fresh run did not write the default state_dir"
[ "$(ls -A "${CONFIG%/*}")" = config.toml ] || fail "fresh run left more than config.toml in ${CONFIG%/*}"
[ -n "$(find "$CONFIG" -perm 600)" ] || fail "fresh run did not write $CONFIG at 0600"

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

# --- embedded and trailing LF must survive the report, JSON and shell ---------
sed '/^socket_path =/d' "$CONFIG" >"$T/state-config"
cp "$T/state-config" "$CONFIG"
printf '%s\n' "socket_path = \"$T/home/agent\\nrpc.sock\\n\"" >>"$CONFIG"
scenario "newline socket_path" "$T/home/"$'agent\nrpc.sock\n'

expect_rejected() {
	local label=$1 diagnostic=$2
	cp "$CONFIG" "$T/config.before"
	if run_installer "${3:-}" >/dev/null 2>&1; then
		fail "$label: installer succeeded"
	fi
	grep -q "$diagnostic" "$T/err" || fail "$label: wrong diagnostic: $(cat "$T/err")"
	if grep -Eq 'Installing supervised service|loom handoff|export SAFEHOUSED_SOCKET=' "$T/out"; then
		fail "$label: installer proceeded to service installation or handoff"
	fi
	cmp "$T/config.before" "$CONFIG" || fail "$label: installer modified the config"
	pass "$label: rejected before service installation or handoff"
}

# --- relative paths would point a client at its own working directory --------
cp "$T/state-config" "$CONFIG"
printf 'socket_path = "agent.sock"\n' >>"$CONFIG"
expect_rejected "relative socket_path" "absolute path"
sed 's|^state_dir = .*|state_dir = "relative state"|' "$T/state-config" >"$CONFIG"
expect_rejected "relative state_dir" "absolute path"

cp "$T/state-config" "$CONFIG"
expect_rejected "empty report" "empty rpc socket" empty
expect_rejected "unterminated report" "never reported its rpc socket" partial

# --- a config write that cannot complete stops the installer there -----------
# expect_write_refused <label> [run_installer arguments] — a fresh run must fail
# at the config write, before any service call or boot verification.
expect_write_refused() {
	local label=$1
	shift
	rm -f "$CONFIG" "$T/service-calls"
	if run_installer "$@" >/dev/null 2>&1; then
		fail "$label: installer succeeded"
	fi
	if grep -q 'Verifying boot' "$T/out" || [ -e "$T/service-calls" ]; then
		fail "$label: installer went on to boot verification"
	fi
	grep -qF "$CONFIG" "$T/err" || fail "$label: no diagnostic names $CONFIG: $(cat "$T/err")"
}
SAVED="$T/saved-config"
cat >"$SAVED" <<EOF
homeserver = "https://matrix.example.com"
username = "preserve-me"
password = "saved-password"
state_dir = "$T/home/saved-state"
store_passphrase = "saved-store"
recovery_passphrase = "saved-recovery"
schema_version = 7
EOF

# The rerun check sees only what is there when the installer starts; the
# reachability probe runs after the prompts and before the write, so its stub
# stands in for a config saved in that window (#737).
expect_write_refused "config saved during setup" "" TEST_SAVE_CONFIG="$SAVED"
[ "$(ls -A "${CONFIG%/*}")" = config.toml ] || fail "config saved during setup: staging files left behind"
cmp "$SAVED" "$CONFIG" || fail "config saved during setup: installer modified the saved config"
pass "config saved during setup: refused before boot verification, left as saved"

# On automated setup the handoff may be the only copy of the minted password.
cat >"$T/repo/scripts/provision-host.sh" <<'STUB'
#!/usr/bin/env bash
(umask 077 && printf 'minted-password\n' >"$PROVISION_PASSWORD_FILE")
echo USERNAME=minted-bot
STUB
chmod 0755 "$T/repo/scripts/provision-host.sh"

STDIN=$'\nstub-recovery\n\n'
PROVISION_ENV=(
	SAFEHOUSE_HOST_LABEL=stub-host SAFEHOUSE_ADMIN_HOMESERVER=https://matrix.example.com
	SAFEHOUSE_ADMIN_USERNAME=stub-admin SAFEHOUSE_ADMIN_PASSWORD=stub-admin-password SAFEHOUSE_ADMIN_ROOM=stub-room
)
rm -f "$CONFIG"
run_installer "" "${PROVISION_ENV[@]}" >/dev/null || fail "automated setup failed"
grep -qx 'password = "minted-password"' "$CONFIG" || fail "automated setup: missing minted password"
if compgen -G "$T/safehoused-provision.*" >/dev/null; then
	fail "automated setup: handoff kept after writing the password"
fi
pass "automated setup: minted password installed, handoff removed"

# Intercept commands at known points in the write. Keep them external:
# Bash 3.2 applies errexit differently inside shell functions.
cat >"$T/bin/config-hook" <<'STUB'
#!/usr/bin/env bash
set -eu
cmd=${0##*/}
config="$HOME/.config/safehoused/config.toml"
if [ "$cmd" = chmod ] && [ "$1" != 600 ]; then
	command -p chmod "$@"
	exit
fi
case "$cmd:$TEST_CHANGE" in
	chmod:chmod-fails) exit 1 ;;
	ln:directory) mkdir "$config" ;;
	rm:cleanup-fails)
		# Simulate losing write access even when the suite runs as root.
		: >"$HOME/cleanup-failed"
		exit 1
		;;
esac
command -p "$cmd" "$@"
case "$cmd:$TEST_CHANGE" in
	chmod:rename-after-chmod | chmod:cleanup-fails | ln:rename-after-ln)
		cp "$TEST_SAVED" "$HOME/saving"
		mv "$HOME/saving" "$config"
		;;
	chmod:unlink-after-chmod) command -p rm "$2" ;;
	chmod:rotate-after-chmod)
		mv "${config%/*}" "$HOME/rotated"
		mkdir "${config%/*}"
		;;
	ln:edit-in-place) cat "$TEST_SAVED" >"$config" ;;
esac
STUB
chmod 0755 "$T/bin/config-hook"
for cmd in chmod ln rm; do
	ln -s config-hook "$T/bin/$cmd"
done

for change in rename-after-chmod rename-after-ln edit-in-place unlink-after-chmod \
	rotate-after-chmod chmod-fails directory cleanup-fails; do
	expect_write_refused "$change" "" "${PROVISION_ENV[@]}" TEST_CHANGE="$change" TEST_SAVED="$SAVED"
	handoff=$(sed -n 's/.*its handoff was kept in \(.*\) (0700).*/\1/p' "$T/err")
	[ -n "$handoff" ] || fail "$change: no warning names the kept handoff: $(cat "$T/err")"
	[ "$(cat "$handoff/password")" = minted-password ] || fail "$change: the minted password was lost"
	case "$change" in
		unlink-after-chmod | rotate-after-chmod | chmod-fails)
			[ -z "$(ls -A "${CONFIG%/*}")" ] || fail "$change: installer left a config or staging file"
			;;
		directory)
			[ -d "$CONFIG" ] || fail "$change: installer replaced the directory"
			[ -z "$(ls -A "$CONFIG")" ] || fail "$change: installer left a file inside $CONFIG"
			rmdir "$CONFIG"
			;;
		*)
			cmp "$SAVED" "$CONFIG" || fail "$change: installer modified the saved config"
			;;
	esac
	if [ "$change" = rotate-after-chmod ]; then
		[ -d "$T/home/rotated" ] || fail "$change: directory was not moved"
		[ -z "$(find "$T/home/rotated" -type f -size +0c)" ] || fail "$change: wrote into the moved directory"
	fi
	if [ "$change" = cleanup-fails ]; then
		[ -e "$T/home/cleanup-failed" ] || fail "$change: cleanup did not run"
	elif grep -rEq 'minted-password|stub-recovery' "${CONFIG%/*}"; then
		fail "$change: secret left in ${CONFIG%/*}"
	fi
	pass "$change: refused before boot verification, minted password kept"
done

echo "all install.sh handoff tests passed"
