#!/usr/bin/env bash
# Tests for the boot-verification step of scripts/install.sh (issue #311): a
# host is reported ready only when the daemon reaches the sync loop AND then
# exits cleanly after the installer asks it to stop. Also covers what each
# branch then registers when the home directory has an awkward name: the systemd
# unit (issue #763) and the launchd agent (issue #781) must each lead to the
# verified daemon and config.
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

# setup_case NAME — a throwaway checkout + HOME for one installer run. The
# config already exists, so the installer takes its no-prompt re-run path and
# goes straight from the "build" to boot verification.
setup_case() {
	local dir="$T/$1"
	mkdir -p "$dir/$CHECKOUT/scripts" "$dir/$CHECKOUT/safehoused" "$dir/stubs" "$dir/tmp" \
		"$dir/home/.config/safehoused"
	cp "$INSTALL" "$dir/$CHECKOUT/scripts/install.sh"
	: >"$dir/$CHECKOUT/Cargo.toml"
	: >"$dir/$CHECKOUT/safehoused/Cargo.toml"
	printf 'schema_version = 1\n' >"$dir/home/.config/safehoused/config.toml"
	# The one prompt on this path: the optional fleet room, asked at the handoff.
	printf '\n' >"$dir/stdin"

	# Stand-in daemon: prints the real boot lines, waits for the installer's
	# SIGINT, then exits STANDIN_SHUTDOWN_RC — with the daemon's fatal-error
	# shape on stderr when that is non-zero. USR1, or STANDIN_EXIT_AFTER_BOOT
	# as soon as it has booted, ends it with exit 0 instead, the way the daemon
	# would if its sync loop returned: no shutdown was requested.
	cat >"$dir/standin-daemon" <<'PERL'
#!/usr/bin/env perl
use strict;
use warnings;
$| = 1;

if (@ARGV && $ARGV[0] eq '--schema-version') { print "1\n"; exit 0; }

my $shutdown_rc = $ENV{STANDIN_SHUTDOWN_RC} // 0;
my $late_boot = $ENV{STANDIN_LATE_BOOT} // '';
if (defined $ENV{STANDIN_PIDFILE}) {
	open(my $fh, '>', $ENV{STANDIN_PIDFILE}) or die "stand-in: $ENV{STANDIN_PIDFILE}: $!\n";
	print $fh "$$\n";
	close($fh);
}
$SIG{INT} = sub {
	report_boot() if $late_boot;
	print "safehoused: shutdown requested\n";
	if ($shutdown_rc) {
		print STDERR "safehoused: fatal: stand-in room-key backup flush failed\n";
	} else {
		print "safehoused: room-key backup flushed; bye\n";
	}
	exit $shutdown_rc;
};
sub exit_unasked {
	print "safehoused: room-key backup flushed; bye\n";
	exit 0;
}
$SIG{USR1} = \&exit_unasked;

# Write the report before the boot lines so the startup probe can find both
# together. The two late cases log the same lines and differ only in the NUL
# that tells the installer the socket report is complete.
sub report_boot {
	open(my $report, '>', $ENV{SAFEHOUSED_INSTALL_SOCKET_REPORT})
		or die "stand-in: socket report: $!\n";
	print $report "/run/standin/safehoused.sock";
	print $report "\0" unless $late_boot eq 'partial';
	close($report) or die "stand-in: socket report: $!\n";

	print "safehoused: \@bot:example.org device STANDIN cross-signed; backup Enabled\n";
	print "safehoused: entering sync loop (sync v2); ctrl-c to stop\n";
	print "safehoused: rpc listening on /run/standin/safehoused.sock\n";
}
report_boot() unless $late_boot;
exit_unasked() if $ENV{STANDIN_EXIT_AFTER_BOOT};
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

# run_case NAME SHUTDOWN_RC [BASH_ENV_FILE] — run the case's installer against
# a stand-in that exits SHUTDOWN_RC when asked to stop. BASH_ENV_FILE, when
# given, is sourced by the installer's own shell. Sets RC, OUT, ERR, CALLS,
# CASE_HOME.
run_case() {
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
	# Every exit path must remove the private directories the installer made.
	[ -z "$(ls -A "$dir/tmp")" ] ||
		fail "the installer left temporary files behind: $(ls -A "$dir/tmp")$(transcript)"
}

# What the run printed, for a failure message.
transcript() { printf '\n--- stdout ---\n%s\n--- stderr ---\n%s\n' "$(cat "$OUT")" "$(cat "$ERR")"; }

# The last run stopped at verification: no service registration, no handoff.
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

# --- the daemon writes its log and socket report after the last poll ---------
run_late_boot() {
	local name="late-$1" installer
	setup_case "$name"
	# Shorten only this copy's deadline. Writing from the SIGINT handler puts
	# the output after the timeout and before wait returns, without a race.
	installer="$T/$name/$CHECKOUT/scripts/install.sh"
	sed 's/^boot_timeout=.*/boot_timeout=1/' "$INSTALL" >"$installer"
	grep -qx 'boot_timeout=1' "$installer" || fail "could not shorten the boot deadline"
	STANDIN_LATE_BOOT="$1" run_case "$name" 0
	if [ "$RC" -eq 0 ] || grep -qF "boot verified" "$OUT"; then
		fail "installer accepted a late $1 report$(transcript)"
	fi
	grep -qF "safehoused: rpc listening on" "$ERR" ||
		fail "test setup: missing daemon output after timeout$(transcript)"
	assert_not_installed
}

run_late_boot complete
grep -qF "boot verification timed out after 1s" "$ERR" ||
	fail "the failure does not report the boot timeout$(transcript)"
if grep -qF "never reported its rpc socket" "$ERR"; then
	fail "installer called a complete late socket report missing$(transcript)"
fi
pass "readiness reported during shutdown still fails as a boot timeout"

run_late_boot partial
grep -qF "never reported its rpc socket" "$ERR" ||
	fail "installer accepted an unterminated late socket report as complete$(transcript)"
pass "an unterminated late report still fails as a missing socket"

# --- the daemon boots, then exits on its own between two installer polls ------
setup_case exit-between-polls
# The stand-in ends as soon as it has booted, long before the installer (which
# polls once a second) looks again. The installer can judge it only by what it
# left behind.
STANDIN_EXIT_AFTER_BOOT=1 run_case exit-between-polls 0
[ "$RC" -ne 0 ] ||
	fail "installer exited 0 although the daemon exited without being asked to stop$(transcript)"
grep -q "exited on its own with status 0 before it was asked to stop" "$ERR" ||
	fail "the failure does not say that the daemon booted, then exited on its own$(transcript)"
if grep -qF "safehoused: shutdown requested" "$ERR"; then
	fail "test setup: the stand-in was still running when the installer asked it to stop$(transcript)"
fi
assert_not_installed
pass "a daemon that boots and exits between two polls fails as an exit that was not requested"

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
# This case goes on to register the host's own kind of service, so its home is
# awkward for systemd (issue #763): a space, which a command line is split on,
# and "%u", which systemd replaces with the user's name wherever it expands
# specifiers. The launchd cases below do the same for XML markup.
CLEAN='clean shutdown%u'
setup_case "$CLEAN"
run_case "$CLEAN" 0
[ "$RC" -eq 0 ] || fail "installer failed (exit $RC) although the daemon shut down cleanly$(transcript)"
grep -q "boot verified" "$OUT" || fail "installer did not report the boot verified$(transcript)"
case "$(uname -s)" in
Darwin)
	[ -f "$CASE_HOME/Library/LaunchAgents/com.safehouse.safehoused.plist" ] ||
		fail "launchd agent was not written$(transcript)"
	grep -q '^launchctl bootstrap ' "$CALLS" || fail "launchd agent was not bootstrapped: $(cat "$CALLS")"
	;;
*)
	unit="$CASE_HOME/.config/systemd/user/safehoused.service"
	[ -f "$unit" ] || fail "systemd unit was not written$(transcript)"
	grep -qxF 'systemctl --user enable --now safehoused.service' "$CALLS" ||
		fail "systemd unit was not enabled: $(cat "$CALLS")"

	# The unit reaches both paths through %h, the user manager's own home, and
	# carries no path from this host for a shell or systemd to split or rewrite.
	exec_start=$(grep '^ExecStart' "$unit") || fail "the unit has no ExecStart: $(cat "$unit")"
	[ "$exec_start" = 'ExecStart=:%h/.local/bin/safehoused %h/.config/safehoused/config.toml' ] ||
		fail "the unit does not start the daemon by its home-relative paths: $exec_start"
	if grep -qF "$CASE_HOME" "$unit"; then
		fail "the unit carries this host's home directory: $(grep -F "$CASE_HOME" "$unit")"
	fi
	# Those two paths are the binary the installer installed and the config it
	# verified the boot with.
	[ -x "$CASE_HOME/.local/bin/safehoused" ] ||
		fail "the unit's executable is not where the installer installed the daemon"
	[ -f "$CASE_HOME/.config/safehoused/config.toml" ] ||
		fail "the unit's config argument is not the config the installer verified"
	for setting in Restart=always RestartSec=5 KillSignal=SIGINT TimeoutStopSec=120 WantedBy=default.target; do
		grep -qxF "$setting" "$unit" || fail "the unit lost its $setting setting: $(cat "$unit")"
	done
	pass "the unit is the same text on every host and keeps its restart and shutdown settings"

	# systemd's own reading of the unit, with the case's home as the user
	# manager's home. verify loads the unit and checks that ExecStart names an
	# executable file; it starts nothing. The environment is emptied and the
	# runtime directory is private, so nothing of this session reaches it.
	if command -v systemd-analyze >/dev/null 2>&1; then
		mkdir "$T/$CLEAN/runtime" "$T/$CLEAN/empty-home"
		analyze() {
			env -i PATH="$PATH" HOME="$1" XDG_RUNTIME_DIR="$T/$CLEAN/runtime" \
				systemd-analyze --user --generators=no verify "$unit" 2>&1
		}
		verdict=$(analyze "$CASE_HOME") ||
			fail "systemd rejects the unit when the home directory is '$CASE_HOME': $verdict"
		# The same unit under a home with no daemon in it must be refused, or
		# the run above proved nothing about where %h led.
		if verdict=$(analyze "$T/$CLEAN/empty-home"); then
			fail "systemd accepts the unit under a home with no daemon installed: $verdict"
		fi
		pass "systemd finds the daemon through %h in a home directory named with a space and %u"
	else
		echo "skip - systemd-analyze not found, so systemd itself did not read the unit"
	fi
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

echo "all passed"
