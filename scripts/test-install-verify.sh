#!/usr/bin/env bash
# Tests for provisioning and boot verification in scripts/install.sh. A
# host is reported ready only when the daemon reaches the sync loop AND then
# exits cleanly after the installer asks it to stop. Also covers what the macOS
# branch then registers (issue #781): the launchd agent must name the verified
# daemon and config, whatever characters the home directory's name holds.
#
# Hermetic: each case runs a copy of the installer from a throwaway checkout
# with a temp HOME, a stub `cargo` that "builds" a stand-in daemon, and stub
# service managers that only record how they were called. Nothing is compiled,
# no real service manager is touched, and no network is used.
#
#   scripts/test-install-verify.sh
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
INSTALL="$HERE/install.sh"
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok - $*"; }

# The stand-in has to take SIGINT the way the real daemon does, and a shell
# script cannot: the installer starts the daemon as a background job, which
# inherits SIGINT as ignored, and a shell may not trap a signal that was
# ignored when it started. perl (like the daemon) installs its handler anyway.
command -v perl >/dev/null 2>&1 || fail "perl not found (the stand-in daemon is a perl script)"
command -v jq >/dev/null 2>&1 || fail "jq not found (the installer and the stub cargo both need it)"
command -v python3 >/dev/null 2>&1 || fail "python3 not found (its plistlib decodes the launchd agent)"

# Every case's throwaway checkout is named with a space and double quotes. The
# build step hands the installer its binaries' paths as JSON, and a path like
# this one is where pasting a path into JSON, on either side, stops working.
# The leading ./ exercises the same path normalization as TMPDIR=/tmp/.
CHECKOUT='./checkout "A"'

# setup_case NAME [fresh] — a throwaway checkout + HOME for one installer run.
# By default an existing config takes us straight to boot verification.
setup_case() {
	local dir="$T/$1"
	mkdir -p "$dir/$CHECKOUT/scripts" "$dir/$CHECKOUT/safehoused" "$dir/stubs" "$dir/tmp" \
		"$dir/home/.config/safehoused"
	cp "$INSTALL" "$dir/$CHECKOUT/scripts/install.sh"
	: >"$dir/$CHECKOUT/Cargo.toml"
	: >"$dir/$CHECKOUT/safehoused/Cargo.toml"
	if [ "${2:-}" != fresh ]; then
		printf 'schema_version = 1\n' >"$dir/home/.config/safehoused/config.toml"
	fi
	# The only prompt on a rerun is the optional fleet room at the handoff.
	printf '\n' >"$dir/stdin"

	# Stand-in daemon: prints the real boot lines, waits for the installer's
	# SIGINT, then exits STANDIN_SHUTDOWN_RC — with the daemon's fatal-error
	# shape on stderr when that is non-zero. USR1 ends it with exit 0 instead,
	# the way the daemon would if its sync loop returned: no shutdown was
	# requested.
	cat >"$dir/standin-daemon" <<'PERL'
#!/usr/bin/env perl
use strict;
use warnings;
$| = 1;

if (@ARGV && $ARGV[0] eq '--schema-version') { print "1\n"; exit 0; }

my $shutdown_rc = $ENV{STANDIN_SHUTDOWN_RC} // 0;
if (defined $ENV{STANDIN_PIDFILE}) {
	open(my $fh, '>', $ENV{STANDIN_PIDFILE}) or die "stand-in: $ENV{STANDIN_PIDFILE}: $!\n";
	print $fh "$$\n";
	close($fh);
}
$SIG{INT} = sub {
	print "safehoused: shutdown requested\n";
	if ($shutdown_rc) {
		print STDERR "safehoused: fatal: stand-in room-key backup flush failed\n";
	} else {
		print "safehoused: room-key backup flushed; bye\n";
	}
	exit $shutdown_rc;
};
$SIG{USR1} = sub {
	print "safehoused: room-key backup flushed; bye\n";
	exit 0;
};

# The installer also waits for the bound socket's NUL-terminated report. It is
# written before the boot lines, so it is already there when the installer's
# startup probe finds the sync loop.
open(my $report, '>', $ENV{SAFEHOUSED_INSTALL_SOCKET_REPORT})
	or die "stand-in: socket report: $!\n";
print $report "/run/standin/safehoused.sock\0";
close($report);

print "safehoused: \@bot:example.org device STANDIN cross-signed; backup Enabled\n";
print "safehoused: entering sync loop (sync v2); ctrl-c to stop\n";
# Bounded (120s), so a missed signal can never leave a stand-in running.
sleep 120;
print STDERR "stand-in: no SIGINT within 120s\n";
exit 97;
PERL
	chmod +x "$dir/standin-daemon"

	# Stub cargo, shared with test-install.sh: "builds" each requested package
	# (-p NAME) into ./target/release and reports it the way cargo does, as a
	# JSON compiler-artifact message naming the executable's path. The installer
	# reads its binaries' paths from those messages. safehoused is the stand-in
	# above, which run_case names in STUB_DAEMON.
	cp "$HERE/fixtures/stub-cargo.sh" "$dir/stubs/cargo"

	# Stub service managers: record the call, do nothing.
	cat >"$dir/stubs/systemctl" <<'STUB'
#!/usr/bin/env bash
printf '%s %s\n' "$(basename "$0")" "$*" >>"$(dirname "$0")/../service-calls.log"
STUB
	cp "$dir/stubs/systemctl" "$dir/stubs/launchctl"
	cp "$dir/stubs/systemctl" "$dir/stubs/loginctl"
	chmod +x "$dir/stubs/cargo" "$dir/stubs/systemctl" "$dir/stubs/launchctl" "$dir/stubs/loginctl"
}

# exit_before_shutdown_request NAME — write the case's BASH_ENV file, which the
# installer's bash sources before its first statement. It makes the stand-in
# end on its own in the gap between the installer seeing the startup line and
# the installer asking it to stop. That gap is a few shell statements wide, so
# it is hooked rather than timed: the file replaces `kill` in the installer's
# own shell, and the stand-in is ended just before the shutdown request is
# forwarded. run_case hands the file to the installer through BASH_ENV.
exit_before_shutdown_request() {
	cat >"$T/$1/bash-env" <<'HOOK'
# Read once, by the installer's bash: unset first, so the installer's child
# shells — the stub cargo, the stub service managers — do not load this too.
unset BASH_ENV
kill() {
	# Only the shutdown request is intercepted, and only when it targets the
	# stand-in; the installer's `kill -0` liveness probes are only forwarded.
	if [ "${1:-}" = -INT ] && [ "$(cat "${STANDIN_PIDFILE:-}" 2>/dev/null)" = "${2:-}" ]; then
		# Signal 0 still reaches an exited child until its parent — the
		# installer's shell, which is this shell — has collected it, so waiting
		# for `kill -0` to fail waits for exactly the state in which the
		# installer's own signal cannot be delivered. Collecting it here is
		# what leaves its exit status for the installer's own `wait`.
		builtin kill -USR1 "$2"
		i=0
		while builtin kill -0 "$2" 2>/dev/null && [ "$i" -lt 1000 ]; do
			sleep 0.01
			i=$((i + 1))
		done
		# The proof the case's setup guard looks for, next to the PID file.
		builtin kill -0 "$2" 2>/dev/null || : >"${STANDIN_PIDFILE%/*}/standin-gone"
	fi
	builtin kill "$@"
}
HOOK
}

# run_installer NAME SHUTDOWN_RC [BASH_ENV_FILE] — run the case's installer against
# a stand-in that exits SHUTDOWN_RC when asked to stop. BASH_ENV_FILE, when
# given, is sourced by the installer's own shell. Sets RC, OUT, ERR, CALLS,
# CASE_HOME.
run_installer() {
	local dir="$T/$1"
	OUT="$dir/stdout" ERR="$dir/stderr" CALLS="$dir/service-calls.log" CASE_HOME="$dir/home"
	: >"$CALLS"
	RC=0
	(
		[ -z "${3:-}" ] || export BASH_ENV="$3"
		STANDIN_SHUTDOWN_RC="$2" STANDIN_PIDFILE="$dir/standin.pid" \
			STUB_DAEMON="$dir/standin-daemon" HOME="$CASE_HOME" TMPDIR="$dir/tmp" PATH="$dir/stubs:$PATH" \
			"$dir/$CHECKOUT/scripts/install.sh" <"$dir/stdin" >"$OUT" 2>"$ERR"
	) || RC=$?
}

# Only a failure before the minted password reaches the config keeps a handoff.
run_case() {
	run_installer "$@"
	[ -z "$(ls -A "$T/$1/tmp")" ] ||
		fail "the installer left temporary files behind: $(ls -A "$T/$1/tmp")$(transcript)"
}

# What the run printed, for a failure message.
transcript() { printf '\n--- stdout ---\n%s\n--- stderr ---\n%s\n' "$(cat "$OUT")" "$(cat "$ERR")"; }

# The last run stopped before service registration and the loom handoff.
assert_not_installed() {
	if grep -q "Installing supervised service" "$OUT" || grep -q "loom handoff" "$OUT"; then
		fail "installer went on to service registration or the loom handoff$(transcript)"
	fi
	if [ -e "$CASE_HOME/.config/systemd" ] || [ -e "$CASE_HOME/Library" ]; then
		fail "a service definition was written after a failed verification"
	fi
	# The only service-manager call allowed is the stop that precedes verification.
	if grep -vE '^(systemctl --user stop |launchctl bootout )' "$CALLS"; then
		fail "the service manager was asked to do more than the pre-verification stop (calls above)"
	fi
}

# --- the stub cargo builds and reports only what it is asked for --------------
# The cases below, and test-install.sh, rely on both halves: the installer
# decides which binaries exist by asking for them, and it can read back the
# path of each one.
setup_case one-package
(
	# Compare against the same logical path the stub sees after cd.
	cd "$T/one-package/$CHECKOUT"
	built=$(STUB_DAEMON=../standin-daemon ../stubs/cargo build --release -p safehoused \
		--message-format=json-render-diagnostics) ||
		fail "the stub cargo failed to build one package"
	names=$(jq -r '.target.name' <<<"$built") || fail "the stub cargo's output is not JSON: $built"
	[ "$names" = safehoused ] ||
		fail "asked to build safehoused alone, the stub cargo reported: $names"
	files=$(ls -A target/release)
	[ "$files" = safehoused ] ||
		fail "asked to build safehoused alone, the stub cargo built: $files"
	[ "$(jq -r '.executable' <<<"$built")" = "$PWD/target/release/safehoused" ] ||
		fail "the stub cargo did not report the path it built into: $built"
	cmp -s ../standin-daemon target/release/safehoused ||
		fail "the stub cargo did not build the stand-in daemon as safehoused"
)
pass "the stub cargo builds one binary per requested package and reports its path, double quotes included"

# --- the daemon boots, then fails its shutdown --------------------------------
setup_case failed-shutdown
run_case failed-shutdown 23
[ "$RC" -ne 0 ] ||
	fail "installer exited 0 although the daemon exited 23 after the shutdown request$(transcript)"
if grep -q "boot verified" "$OUT"; then
	fail "installer reported the boot verified after a failed shutdown$(transcript)"
fi
pass "a daemon that exits 23 after the shutdown request fails the installer (exit $RC)"

grep -q "exited with status 23" "$ERR" ||
	fail "the failure does not report the daemon's exit status$(transcript)"
grep -q "boot verification failed at shutdown" "$ERR" ||
	fail "the failure does not name the verification stage$(transcript)"
# The stand-in prints this line only from its SIGINT handler, so seeing it also
# proves the 23 came from the shutdown the installer requested.
grep -qF "safehoused: fatal: stand-in room-key backup flush failed" "$ERR" ||
	fail "the daemon's own error is not shown$(transcript)"
pass "the failure names the shutdown stage, the exit status, and the daemon's own error"

assert_not_installed
pass "no service is registered and no handoff is printed after a failed shutdown"

# --- the daemon boots, then exits cleanly before it is asked to stop ----------
setup_case early-clean-exit
exit_before_shutdown_request early-clean-exit
run_case early-clean-exit 0 "$T/early-clean-exit/bash-env"
# Guard the case itself: without this the stand-in would simply take the SIGINT
# and the run would be a second clean-shutdown case.
[ -e "$T/early-clean-exit/standin-gone" ] ||
	fail "test setup: the stand-in was still running when the installer asked it to stop$(transcript)"
[ "$RC" -ne 0 ] ||
	fail "installer exited 0 although the daemon exited before it could be asked to stop$(transcript)"
if grep -q "boot verified" "$OUT"; then
	fail "installer reported the boot verified without a requested shutdown$(transcript)"
fi
pass "a daemon that exits 0 before the shutdown request fails the installer (exit $RC)"

grep -q "boot verification failed at shutdown" "$ERR" ||
	fail "the failure does not name the verification stage$(transcript)"
grep -q "shutdown request could not be delivered" "$ERR" ||
	fail "the failure does not say that the shutdown request failed$(transcript)"
grep -q "exit status 0" "$ERR" ||
	fail "the failure does not report the daemon's exit status$(transcript)"
grep -qF "safehoused: room-key backup flushed; bye" "$ERR" ||
	fail "the daemon's log is not shown$(transcript)"
if grep -qF "safehoused: shutdown requested" "$ERR"; then
	fail "test setup: the stand-in received the shutdown request after all$(transcript)"
fi
pass "the failure says the shutdown request failed and shows the daemon's exit status and log"

assert_not_installed
pass "no service is registered and no handoff is printed after an exit that was not requested"

# --- the daemon boots, then shuts down cleanly --------------------------------
setup_case clean-shutdown
run_case clean-shutdown 0
[ "$RC" -eq 0 ] || fail "installer failed (exit $RC) although the daemon shut down cleanly$(transcript)"
grep -q "boot verified" "$OUT" || fail "installer did not report the boot verified$(transcript)"
case "$(uname -s)" in
Darwin)
	[ -f "$CASE_HOME/Library/LaunchAgents/com.safehouse.safehoused.plist" ] ||
		fail "launchd agent was not written$(transcript)"
	grep -q '^launchctl bootstrap ' "$CALLS" || fail "launchd agent was not bootstrapped: $(cat "$CALLS")"
	;;
*)
	[ -f "$CASE_HOME/.config/systemd/user/safehoused.service" ] ||
		fail "systemd unit was not written$(transcript)"
	grep -qxF 'systemctl --user enable --now safehoused.service' "$CALLS" ||
		fail "systemd unit was not enabled: $(cat "$CALLS")"
	;;
esac
grep -q "loom handoff" "$OUT" || fail "the loom handoff was not printed$(transcript)"
pass "a daemon that shuts down cleanly is verified, registered as a service, and handed off"

# --- macOS: launchd is given the executable and config that were verified -----
# The launchd agent is an XML plist, and every path in it starts with $HOME. A
# home whose name holds XML markup is where pasting a path into that file stops
# working (issue #781): `R&D <lab>` leaves it malformed, and a directory
# literally named `R&amp;D` leaves it well-formed but naming `R&D` — a different
# directory, so launchd would be pointed at a daemon and a config other than the
# pair that was just verified. So the plist is decoded, by a plist parser, and
# the decoded values are what is compared.
#
# launchd_case NAME — a clean-shutdown run whose HOME is under a directory
# called NAME (the case's own), on the installer's macOS branch: a stub `uname`
# answers Darwin on any host, and the stub launchctl only records its calls.
launchd_case() {
	local name=$1 label=com.safehouse.safehoused plist decoded expected domain
	setup_case "$name"
	printf '#!/usr/bin/env bash\necho Darwin\n' >"$T/$name/stubs/uname"
	chmod +x "$T/$name/stubs/uname"
	run_case "$name" 0
	[ "$RC" -eq 0 ] || fail "installer failed (exit $RC) on its macOS branch, home under '$name'$(transcript)"

	plist="$CASE_HOME/Library/LaunchAgents/$label.plist"
	[ -f "$plist" ] || fail "launchd agent was not written, home under '$name'$(transcript)"
	decoded=$(python3 -c 'import json, plistlib, sys
with open(sys.argv[1], "rb") as agent:
    json.dump(plistlib.load(agent), sys.stdout)' "$plist" | jq -cS .) ||
		fail "the launchd agent is not a well-formed plist, home under '$name': $(cat "$plist")"
	# All eight keys, with their types: the two arguments are the installed
	# daemon and the config it was verified with, in that order.
	expected=$(jq -cnS --arg service "$label" --arg home "$CASE_HOME" '{
		Label: $service,
		ProgramArguments: [$home + "/.local/bin/safehoused", $home + "/.config/safehoused/config.toml"],
		RunAtLoad: true,
		KeepAlive: true,
		ThrottleInterval: 5,
		ProcessType: "Background",
		StandardOutPath: ($home + "/Library/Logs/safehoused.out.log"),
		StandardErrorPath: ($home + "/Library/Logs/safehoused.err.log")
	}')
	[ "$decoded" = "$expected" ] ||
		fail "the launchd agent does not decode to the verified paths, home under '$name':
  decoded:  $decoded
  expected: $expected"
	[ "$(find "$plist" -perm 0644)" = "$plist" ] || fail "the launchd agent is not 0644, home under '$name'"

	# The stop that precedes verification, then the agent's (re)registration.
	domain="gui/$(id -u)"
	printf 'launchctl %s\n' "bootout $domain/$label" "bootout $domain/$label" \
		"bootstrap $domain $plist" "kickstart -k $domain/$label" >"$T/$name/expected-calls"
	cmp -s "$T/$name/expected-calls" "$CALLS" ||
		fail "unexpected service-manager calls, home under '$name': $(cat "$CALLS")"
	[ ! -e "$CASE_HOME/.config/systemd" ] || fail "a systemd unit was written on the macOS branch"
	pass "macOS, home under '$name': the launchd agent decodes to the verified daemon and config"
}
launchd_case 'R&amp;D'
launchd_case 'R&D <lab>'

# --- fresh install through the real provisioning wrapper (issue #560) ---------
setup_provisioning() {
	local dir="$T/$1"
	setup_case "$1" fresh
	cp "$HERE/provision-host.sh" "$HERE/host-args.sh" "$dir/$CHECKOUT/scripts/"
	mkdir -p "$dir/$CHECKOUT/spikes/provision-host"
	: >"$dir/$CHECKOUT/spikes/provision-host/Cargo.toml"
	printf '\nfixture-recovery\n\n' >"$dir/stdin"
	printf '#!/bin/sh\nexit 0\n' >"$dir/stubs/curl"

	# Delegate the build to the shared stub. For cargo run, record each
	# operation and stand in for the provisioner and the invite CLI.
	mv "$dir/stubs/cargo" "$dir/stubs/build"
	cat >"$dir/stubs/cargo" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
if [ "$1" = build ]; then exec "${0%/*}/build" "$@"; fi
shift 5 # run --quiet -p PACKAGE --
printf '%s\n' "$*" >>"$HOME/operations"
case "$1" in
create)
	if [ "$STUB_REJECT_CREATE" = 1 ]; then
		echo "provision-host: account already exists" >&2
		exit 1
	fi
	(umask 077 && set -C && printf 'fixture-password' >"$PROVISION_PASSWORD_FILE")
	printf 'USERNAME=bot\nUSER_ID=@bot:example.test\nPASSWORD_FILE=%s\n' "$PROVISION_PASSWORD_FILE"
	;;
invite)
	printf '%s\n' "$DEADLINE_ERROR" >&2
	exit 1
	;;
*) exit 64 ;;
esac
STUB
	chmod +x "$dir/stubs/cargo" "$dir/stubs/curl"
}

export SAFEHOUSE_ADMIN_HOMESERVER=https://matrix.example.test SAFEHOUSE_ADMIN_USERNAME=admin
export SAFEHOUSE_ADMIN_PASSWORD=fixture-admin SAFEHOUSE_ADMIN_ROOM='!admins:example.test'
export SAFEHOUSE_INVITE_SOCKET="$T/socket" SAFEHOUSE_FLEET_ROOM='!fleet:example.test'
export DEADLINE_ERROR="Error: safehouse-mcp invite

Caused by:
    timed out talking to safehoused. The result is unknown: \`invite\` may have happened."

setup_provisioning invite-timeout
STUB_REJECT_CREATE=0 run_case invite-timeout 0
[ "$RC" -eq 0 ] || fail "an invite timeout stopped setup$(transcript)"
grep -q 'loom handoff' "$OUT" || fail "the loom handoff was not printed$(transcript)"
grep -qxF 'username = "bot"' "$CASE_HOME/.config/safehoused/config.toml" ||
	fail "the provisioned username did not reach the config"
[ "$(cat "$CASE_HOME/operations")" = 'create
invite --room !fleet:example.test --user @bot:example.test' ] ||
	fail "expected one invite to the new account: $(cat "$CASE_HOME/operations")"
[ "$(grep -F -A3 'Error: safehouse-mcp invite' "$ERR")" = "$DEADLINE_ERROR" ] ||
	fail "expected the complete invite diagnostic exactly once on stderr$(transcript)"
grep -qF 'check membership' "$ERR" || fail "missing membership advice$(transcript)"
if grep -qF 'Error: safehouse-mcp invite' "$OUT"; then fail "invite error reached stdout"; fi
if grep -qF 'fixture-password' "$OUT" "$ERR"; then fail "the password reached a stream"; fi
pass "a single invite timeout reaches stderr intact and setup completes"

setup_provisioning rejected
STUB_REJECT_CREATE=1 run_installer rejected 0
[ "$RC" -ne 0 ] || fail "setup succeeded despite a rejected account$(transcript)"
[ "$(cat "$CASE_HOME/operations")" = create ] || fail "unexpected invite after rejection$(transcript)"
[ "$(grep -cxF 'provision-host: account already exists' "$ERR")" = 1 ] ||
	fail "expected the account rejection once on stderr$(transcript)"
# The installer keeps the handoff on this path. Only stdout belongs in it.
captured=("$T/rejected/tmp"/safehoused-provision.*/output)
[ -s "${captured[0]}" ] || fail "missing provisioning output after rejection"
if grep -qF 'account already exists' "${captured[0]}"; then fail "stderr was saved with stdout"; fi
[ ! -e "$CASE_HOME/.config/safehoused/config.toml" ] || fail "config written after rejection"
[ ! -s "$CALLS" ] || fail "service manager called after rejection"
assert_not_installed
pass "a rejected account stops setup before the invite, config and service"

echo "all passed"
