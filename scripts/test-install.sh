#!/usr/bin/env bash
# Tests for scripts/install.sh's loom handoff (issue #304): the installer must
# hand clients the socket the DAEMON reported for the config it just verified —
# never a path derived from the installer's own defaults — rendered as a JSON
# string in the loom block and as a shell-quoted export.
#
# Also covers the store passphrase a fresh config gets (issue #529): 32 bytes
# from `od`, read and checked before the installer creates an account, a config
# or a service, and kept out of its output and its children's environment.
#
# Hermetic: a temp HOME, a temp fake checkout, stub
# cargo/systemctl/launchctl/loginctl/curl on PATH, a stub provisioner and a stub
# daemon standing in for safehoused (no homeserver, no build). Needs jq and
# Python 3.11+ (tomllib).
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
# The service managers do nothing but record the call, so a case can show that
# the installer never reached them.
for cmd in systemctl launchctl; do
	cat >"$T/bin/$cmd" <<'EOF'
#!/usr/bin/env bash
printf '%s %s\n' "${0##*/}" "$*" >>"${0%/*}/../service-calls"
EOF
done
printf '#!/usr/bin/env bash\necho Linger=yes\n' >"$T/bin/loginctl"
printf '#!/usr/bin/env bash\nexit 22\n' >"$T/bin/curl"
chmod 0755 "$T/bin/"*
ln -s "$(command -v python3)" "$T/bin/python3"

# Stand-in for scripts/provision-host.sh, which the installer runs only when
# SAFEHOUSE_ADMIN_* are set. It records the call and the environment it was
# given, then hands a minted account over the way the real wrapper does: the
# password in the 0600 file the installer named, the username on stdout.
cat >"$T/repo/scripts/provision-host.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
record=${0%/*}/../..
printf '%s\n' "$*" >>"$record/provision-calls"
env >"$record/provision-env"
(umask 077 && printf 'minted-password' >"$PROVISION_PASSWORD_FILE")
printf 'USERNAME=minted-bot\n'
EOF
chmod 0755 "$T/repo/scripts/provision-host.sh"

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

# Extra NAME=VALUE words for the installer's otherwise empty environment. A
# PATH= here replaces the default one.
EXTRA_ENV=()

# run_installer [stub report mode] — prints the installer's
# stdout, or dumps its stdout and stderr and returns 1. The watchdog caps the
# run so a regression can never hang the suite. It kills a stalled installer
# outright, which skips the installer's EXIT trap, so TMPDIR keeps the boot
# verification directory inside the fixture this suite removes itself.
run_installer() {
	local rc=0
	(cd "$T/service" && exec env -i HOME="$T/home" PATH="$T/bin:/usr/bin:/bin" TMPDIR="$T" \
		STUB_DAEMON="$T/stub-daemon" TEST_REPORT="${1:-}" ${EXTRA_ENV[@]+"${EXTRA_ENV[@]}"} \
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

# check_generated_config <label> — the config is a 0600 file holding exactly one
# store passphrase of 64 lowercase hex digits, and the run that just finished
# printed that value nowhere. Leaves the value in GENERATED.
check_generated_config() {
	[ -n "$(find "$CONFIG" -perm 600)" ] || fail "$1: the config is not 0600"
	[ "$(grep -c '^store_passphrase' "$CONFIG")" = 1 ] ||
		fail "$1: the config does not hold exactly one store passphrase"
	GENERATED=$(LC_ALL=C sed -n 's/^store_passphrase = "\([0-9a-f]\{64\}\)"$/\1/p' "$CONFIG")
	[ -n "$GENERATED" ] || fail "$1: the store passphrase is not 64 lowercase hex digits"
	if grep -qF -- "$GENERATED" "$T/out" "$T/err"; then
		fail "$1: the installer printed the store passphrase"
	fi
}

# scenario <label> <expected socket> [check] — run the installer, check
# both handoff values, re-run and check the config survived byte-for-byte.
# The optional check runs against the config and output of each of the two runs.
scenario() {
	local out
	out=$(run_installer) || fail "$1: installer run failed (output above)"
	check_handoff "$1" "$2" "$out"
	[ -z "${3:-}" ] || "$3" "$1"
	cp "$CONFIG" "$T/config.before"
	out=$(run_installer) || fail "$1: installer re-run failed (output above)"
	cmp -s "$CONFIG" "$T/config.before" || fail "$1: re-run modified the existing config"
	[ -z "${3:-}" ] || "$3" "$1 (re-run)"
	check_handoff "$1 (re-run)" "$2" "$out"
	pass "$1: JSON + export carry the daemon's socket; re-run left the config intact"
}

# --- 1. default config, written by the installer itself ----------------------
DEFAULT_SOCKET="$T/home/.local/state/safehoused/safehoused.sock"
scenario "default config" "$DEFAULT_SOCKET" check_generated_config
grep -q "^state_dir = \"$T/home/.local/state/safehoused\"$" "$CONFIG" ||
	fail "fresh run did not write the default state_dir"
pass "default config: 0600, one store passphrase of 64 lowercase hex digits, printed by neither run"
FIRST_GENERATED=$GENERATED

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

# --- store passphrase generation (issue #529) --------------------------------
# A fresh config needs 32 bytes from `od`. Whatever goes wrong with that read,
# the installer has to stop right there: before it creates an account, a config
# or a service.

# fresh_home — a host with no config, and no record of an earlier run's calls
fresh_home() {
	rm -rf "${T:?}/home" "$T/service-calls" "$T/provision-calls" "$T/provision-env"
	mkdir "$T/home"
}

# stub_od <body> — put a stand-in od ahead of the real one for the runs that follow
stub_od() {
	printf '#!/usr/bin/env bash\n%s\n' "$1" >"$T/bin/od"
	chmod 0755 "$T/bin/od"
}

# Each install draws its own value: a second fresh host, a different passphrase.
fresh_home
run_installer >/dev/null || fail "second fresh install: installer run failed (output above)"
check_generated_config "second fresh install"
[ "$GENERATED" != "$FIRST_GENERATED" ] || fail "two fresh installs generated the same store passphrase"
pass "second fresh install: a different store passphrase"

# The rest runs as automated onboarding, where creating the account is the
# first step that cannot be undone, and under a caller that exports a variable
# with the passphrase's own name. The prompts left are the homeserver (default
# taken), the recovery passphrase and the optional fleet room.
ADMIN_ENV=(SAFEHOUSE_ADMIN_HOMESERVER=https://matrix.example.com SAFEHOUSE_ADMIN_USERNAME=stub-admin
	SAFEHOUSE_ADMIN_PASSWORD=stub-admin-password SAFEHOUSE_ADMIN_ROOM='#admins:example.com'
	SAFEHOUSE_HOST_LABEL=stub-host STORE_PASSPHRASE=exported-by-the-caller)
STDIN=$'\nstub-recovery\n\n'

# expect_nothing_created <label> <diagnostic> — on a fresh host the installer
# fails with that diagnostic having created no account, config or service, and
# without printing what od gave it (the stand-ins all print "ab" pairs).
expect_nothing_created() {
	local label=$1 diagnostic=$2 left
	fresh_home
	if run_installer >/dev/null 2>&1; then
		fail "$label: installer succeeded"
	fi
	grep -q "$diagnostic" "$T/err" || fail "$label: wrong diagnostic: $(cat "$T/err")"
	[ ! -e "$T/provision-calls" ] || fail "$label: the installer created an account first"
	[ ! -e "$T/service-calls" ] ||
		fail "$label: the installer called the service manager: $(cat "$T/service-calls")"
	# The binaries are installed before the config step; nothing else may exist.
	if [ "$(ls -A "$T/home")" != .local ] || [ "$(ls -A "$T/home/.local")" != bin ]; then
		fail "$label: the installer wrote more than its binaries: $(find "$T/home")"
	fi
	for left in "$T"/safehoused-provision.* "$T"/safehoused-verify.*; do
		[ ! -e "$left" ] || fail "$label: the installer left $left behind"
	done
	if grep -qi abababab "$T/out" "$T/err"; then
		fail "$label: the installer printed what od returned"
	fi
	pass "$label: stopped before any account, config or service"
}

# A PATH holding every system tool except od, for a host that does not have it.
mkdir "$T/no-od"
python3 - "$T/no-od" <<'PYFARM'
import os
import sys

for directory in ("/usr/bin", "/bin"):
    for name in os.listdir(directory):
        link = os.path.join(sys.argv[1], name)
        if name != "od" and not os.path.lexists(link):
            os.symlink(os.path.join(directory, name), link)
PYFARM
NO_OD_PATH="$T/bin:$T/no-od"
if PATH="$NO_OD_PATH" command -v od >/dev/null; then
	fail "test setup: od is still reachable on the od-less PATH"
fi

EXTRA_ENV=("${ADMIN_ENV[@]}" PATH="$NO_OD_PATH")
expect_nothing_created "od not installed" "must be able to read"

EXTRA_ENV=("${ADMIN_ENV[@]}")
# The shape of the original bug: the output looks complete, the command failed.
stub_od "printf ' ab%.0s' {1..32}; exit 23"
expect_nothing_created "od fails after printing 32 bytes" "must be able to read"
stub_od "exit 0"
expect_nothing_created "od prints nothing" "did not return 32 bytes"
stub_od "printf ' ab%.0s' {1..31}"
expect_nothing_created "od prints 31 bytes" "did not return 32 bytes"
stub_od "printf ' ab%.0s' {1..33}"
expect_nothing_created "od prints 33 bytes" "did not return 32 bytes"
stub_od "printf ' ab%.0s' {1..31}; printf ' AB'"
expect_nothing_created "od prints uppercase hex" "did not return 32 bytes"
# The same bytes under a caller whose Bash matches patterns case-insensitively.
# BASH_ENV rather than BASHOPTS, which macOS's Bash 3.2 does not read.
printf 'shopt -s nocasematch\n' >"$T/nocasematch.sh"
EXTRA_ENV=("${ADMIN_ENV[@]}" BASH_ENV="$T/nocasematch.sh")
expect_nothing_created "od prints uppercase hex, nocasematch inherited" "did not return 32 bytes"

# The real od, given the installer's own arguments but a source of 32 equal
# bytes in place of the device it names last. Without -v od would print the
# second of the two identical lines as "*". The passphrase is therefore known
# here, so its value can be searched for, not only its name. The caller also
# has allexport on, which exports a variable each time it is assigned.
printf 'a%.0s' {1..32} >"$T/repeated"
REPEATED=$(printf '61%.0s' {1..32})
# shellcheck disable=SC2016  # the stand-in expands these, not this suite
stub_od 'exec "$REAL_OD" "${@:1:$#-1}" "$OD_SOURCE"'
EXTRA_ENV=("${ADMIN_ENV[@]}" SHELLOPTS=allexport REAL_OD="$(command -v od)" OD_SOURCE="$T/repeated")
fresh_home
run_installer >/dev/null || fail "automated onboarding: installer run failed (output above)"
check_generated_config "automated onboarding"
[ "$GENERATED" = "$REPEATED" ] ||
	fail "automated onboarding: the config does not hold the 32 bytes od read"
pass "automated onboarding: 32 equal bytes reach the config as 64 hex digits (od -v)"

[ "$(cat "$T/provision-calls")" = "--host stub-host" ] ||
	fail "automated onboarding: expected one provisioner call, got: $(cat "$T/provision-calls")"
grep -q '^SAFEHOUSE_ADMIN_ROOM=' "$T/provision-env" ||
	fail "test setup: the provisioner's environment was not recorded"
if grep -q -e '^STORE_PASSPHRASE=' -e "$REPEATED" "$T/provision-env"; then
	fail "automated onboarding: the store passphrase reached the provisioner's environment"
fi
for line in 'username = "minted-bot"' 'password = "minted-password"' 'recovery_passphrase = "stub-recovery"'; do
	grep -qxF -- "$line" "$CONFIG" || fail "automated onboarding: the config lacks: $line"
done
for left in "$T"/safehoused-provision.*; do
	[ ! -e "$left" ] || fail "automated onboarding: the password handoff $left outlived the config write"
done
pass "automated onboarding: account minted once, passphrase absent from the provisioner's environment"

# Only a fresh config needs od: a re-run on this host and --binaries-only both
# work on the PATH that lacks it.
rm "$T/bin/od"
EXTRA_ENV=("${ADMIN_ENV[@]}" PATH="$NO_OD_PATH")
cp "$CONFIG" "$T/config.before"
run_installer >/dev/null || fail "re-run without od: installer run failed (output above)"
cmp -s "$CONFIG" "$T/config.before" || fail "re-run without od: the existing config was modified"
(cd "$T/service" && exec env -i HOME="$T/home" PATH="$NO_OD_PATH" STUB_DAEMON="$T/stub-daemon" \
	bash "$T/repo/scripts/install.sh" --binaries-only) </dev/null >"$T/out" 2>"$T/err" ||
	fail "--binaries-only without od failed: $(cat "$T/out" "$T/err")"
pass "a re-run on an existing config and --binaries-only need no od"

# A failure after the account exists still keeps the minted password's handoff:
# an empty recovery passphrase stops the run before the config is written.
EXTRA_ENV=("${ADMIN_ENV[@]}")
STDIN=$'\n\n'
fresh_home
if run_installer >/dev/null 2>&1; then
	fail "empty recovery passphrase: installer succeeded"
fi
grep -q "recovery passphrase must not be empty" "$T/err" ||
	fail "empty recovery passphrase: wrong diagnostic: $(cat "$T/err")"
[ ! -e "$CONFIG" ] || fail "empty recovery passphrase: a config was written"
handoff=("$T"/safehoused-provision.*)
[ "$(cat "${handoff[0]}/password")" = minted-password ] ||
	fail "empty recovery passphrase: the minted password's handoff was not kept"
grep -qF "handoff was kept in ${handoff[0]}" "$T/err" ||
	fail "empty recovery passphrase: the kept handoff was not reported: $(cat "$T/err")"
pass "empty recovery passphrase: no config, and the minted password's handoff is kept"

echo "all install.sh handoff tests passed"
