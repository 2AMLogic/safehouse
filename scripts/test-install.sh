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
MAIN_SRC="$HERE/../safehoused/src/main.rs"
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
# Likewise the check of an existing config's schema version (issue #473).
grep -qF 'Some("--check-schema")' "$MAIN_SRC" ||
	fail "main.rs no longer supports the installer's schema check"

# --- fixture: fake checkout, stubs, stub daemon ------------------------------
mkdir -p "$T/repo/scripts" "$T/repo/safehoused" "$T/bin" "$T/home" "$T/service" "$T/client"
cp "$INSTALL" "$T/repo/scripts/install.sh"
: >"$T/repo/Cargo.toml"
: >"$T/repo/safehoused/Cargo.toml"

cat >"$T/stub-daemon" <<'EOF'
#!/usr/bin/env python3
# Stand-in for safehoused, driven by test-install.sh. Answers
# --schema-version and --check-schema, and binds the socket selected by the
# fixture config.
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
if sys.argv[1:2] == ["--check-schema"]:
    # The installer's check of an existing config (issue #473). Each call is
    # recorded, one line of arguments per call. The verdict is the real
    # daemon's, in its words and on its streams: the file is read as TOML, an
    # absent key is 0, an older schema is warned about on stderr and still
    # succeeds, and a config that cannot be loaded fails.
    with open(os.environ["TEST_SCHEMA_CHECKS"], "a") as calls:
        calls.write("\t".join(sys.argv[2:]) + "\n")
    try:
        with open(sys.argv[2], "rb") as config_file:
            version = tomllib.load(config_file).get("schema_version", 0)
        if type(version) is not int:
            raise ValueError("invalid type for schema_version, expected u32")
    except (OSError, ValueError) as err:
        sys.exit(f"safehoused: fatal: parsing {sys.argv[2]}: {err}")
    if version < 7:
        print(f"safehoused: warning: config schema_version={version} is behind current 7", file=sys.stderr)
    else:
        print(f"safehoused: config schema_version={version} is current")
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
	printf '#!/usr/bin/env bash\nexit 0\n' >"$T/bin/$cmd"
done
printf '#!/usr/bin/env bash\necho Linger=yes\n' >"$T/bin/loginctl"
printf '#!/usr/bin/env bash\nexit 22\n' >"$T/bin/curl"
chmod 0755 "$T/bin/"*
ln -s "$(command -v python3)" "$T/bin/python3"

CONFIG="$T/home/.config/safehoused/config.toml"
SCHEMA_CHECKS="$T/schema-checks"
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

# run_installer [stub report mode] — prints the installer's
# stdout, or dumps its stdout and stderr and returns 1. The watchdog caps the
# run so a regression can never hang the suite. It kills a stalled installer
# outright, which skips the installer's EXIT trap, so TMPDIR keeps the boot
# verification directory inside the fixture this suite removes itself.
# SCHEMA_CHECKS records only this run's --check-schema calls.
run_installer() {
	local rc=0
	: >"$SCHEMA_CHECKS"
	(cd "$T/service" && exec env -i HOME="$T/home" PATH="$T/bin:/usr/bin:/bin" TMPDIR="$T" \
		STUB_DAEMON="$T/stub-daemon" TEST_REPORT="${1:-}" TEST_SCHEMA_CHECKS="$SCHEMA_CHECKS" \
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

# check_schema_calls <label> <existing: 0|1> — the last run asked the daemon to
# check a config that was already there, exactly once and by its path alone,
# and did not ask about one it had just written itself (issue #473)
check_schema_calls() {
	if [ "$2" = 1 ]; then
		printf '%s\n' "$CONFIG" | cmp -s - "$SCHEMA_CHECKS" ||
			fail "$1: expected one 'safehoused --check-schema $CONFIG', got: $(cat "$SCHEMA_CHECKS")"
	else
		[ ! -s "$SCHEMA_CHECKS" ] ||
			fail "$1: a config the installer just wrote was schema-checked: $(cat "$SCHEMA_CHECKS")"
	fi
}

# scenario <label> <expected socket> — run the installer, check
# both handoff values, re-run and check the config survived byte-for-byte
scenario() {
	local out existing=0
	[ ! -f "$CONFIG" ] || existing=1
	out=$(run_installer) || fail "$1: installer run failed (output above)"
	check_schema_calls "$1" "$existing"
	check_handoff "$1" "$2" "$out"
	cp "$CONFIG" "$T/config.before"
	out=$(run_installer) || fail "$1: installer re-run failed (output above)"
	check_schema_calls "$1 (re-run)" 1
	cmp -s "$CONFIG" "$T/config.before" || fail "$1: re-run modified the existing config"
	check_handoff "$1 (re-run)" "$2" "$out"
	pass "$1: JSON + export carry the daemon's socket; re-run left the config intact"
}

# --- 1. default config, written by the installer itself ----------------------
DEFAULT_SOCKET="$T/home/.local/state/safehoused/safehoused.sock"
scenario "default config" "$DEFAULT_SOCKET"
grep -qxF 'schema_version = 7' "$CONFIG" ||
	fail "fresh run did not stamp the daemon's schema version"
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
	check_schema_calls "$label" 1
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

# --- the schema verdict on an existing config is the daemon's (issue #473) ---
# The installer used to grep the key out of the file, and got valid TOML wrong:
# a number in a trailing comment made the comparison fail ("integer expression
# expected") and report the config current, and an indented key was not found
# at all. Now it asks the daemon and shows what the daemon says.
#
# schema_case <label> <schema_version line> <behind|current> <version>
schema_case() {
	local label=$1 line=$2 verdict=$3 version=$4
	{
		grep -v 'schema_version' "$T/state-config"
		[ -z "$line" ] || printf '%s\n' "$line"
	} >"$CONFIG"
	cp "$CONFIG" "$T/config.before"
	run_installer >/dev/null || fail "$label: installer run failed (output above)"
	check_schema_calls "$label" 1
	cmp -s "$CONFIG" "$T/config.before" || fail "$label: the installer modified the config"
	if grep -q 'integer expression expected' "$T/out" "$T/err"; then
		fail "$label: the installer compared the version itself: $(cat "$T/err")"
	fi
	if [ "$verdict" = behind ]; then
		grep -qF "safehoused: warning: config schema_version=$version is behind current 7" "$T/err" ||
			fail "$label: the daemon's warning is not shown: $(cat "$T/err")"
		if grep -q 'is current' "$T/out"; then
			fail "$label: a config behind the schema was reported current: $(cat "$T/out")"
		fi
	else
		grep -qxF "safehoused: config schema_version=$version is current" "$T/out" ||
			fail "$label: the daemon's report is not shown: $(cat "$T/out")"
		if grep -q 'is behind' "$T/out" "$T/err"; then
			fail "$label: a current config was warned about: $(cat "$T/err")"
		fi
	fi
	pass "$label: the installer shows the daemon's verdict ($verdict, $version) and keeps the config"
}
schema_case "older schema, a year in a trailing comment" 'schema_version = 6 # from 2026' behind 6
schema_case "current schema, indented key" '  schema_version = 7' current 7
schema_case "no schema_version key" '' behind 0

# A config the daemon cannot load stops the run at the check.
{
	grep -v 'schema_version' "$T/state-config"
	printf 'schema_version = "seven"\n'
} >"$CONFIG"
expect_rejected "schema_version of the wrong type" "safehoused cannot load"
if grep -q 'Verifying boot' "$T/out"; then
	fail "a config the daemon rejected still reached boot verification"
fi
pass "a config the daemon rejects is reported with the daemon's error, before boot verification"

echo "all install.sh handoff tests passed"
