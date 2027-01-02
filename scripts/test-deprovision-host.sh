#!/usr/bin/env bash
# Tests for how scripts/deprovision-host.sh finds its checkout (issue #764):
# its one Cargo call, `cargo run -p provision-host -- deactivate`, must run in
# the checkout the script's own path leads to — called by its path, through a
# symlink followed by `..`, or with CDPATH set. The script used to resolve its
# workspace with two logical cds, which cancelled that pair and chose the
# caller's directory (bash's logical cd goes there when it exists), or took
# the directory cd printed as a second lookup and failed before anything ran.
#
# Hermetic: a stub `cargo` records how it is called and where it ran, so
# nothing is compiled and no homeserver is contacted.
#
#   scripts/test-deprovision-host.sh
set -euo pipefail
unset CDPATH
HERE=$(cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ROOT=${HERE%/*}
DEPROVISION="$HERE/deprovision-host.sh"
T=$(mktemp -d)
trap 'rm -rf "$T"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok - $*"; }

mkdir -p "$T/bin" "$T/caller/scripts" "$T/caller/spikes/provision-host"
cat >"$T/bin/cargo" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >>"$STUB_DIR/calls"
pwd -P >>"$STUB_DIR/cwd"
echo "stub: provisioner summary"
STUB
chmod +x "$T/bin/cargo"
# The caller has a manifest and a scripts directory. The wrapper must find
# both host-args.sh and the workspace in the linked checkout.
: >"$T/caller/spikes/provision-host/Cargo.toml"
ln -s "$ROOT/docs" "$T/caller/link"

# run_case NAME [VAR=value ...] — one run for host `t`, started in DIR and
# naming the script SCRIPT (the suite's directory and the direct path by
# default), in an empty environment plus the admin credentials; a later
# VAR=value is added to it. Leaves the exit status in RC, stdout in OUT,
# and both streams and the stub's records in $CASE.
DIR=.
SCRIPT=$DEPROVISION
run_case() {
	CASE="$T/$1"
	shift
	mkdir "$CASE"
	: >"$CASE/calls"
	: >"$CASE/cwd"
	RC=0
	(cd "$DIR" && env -i PATH="$T/bin:/usr/bin:/bin" STUB_DIR="$CASE" \
		SAFEHOUSE_ADMIN_HOMESERVER=https://matrix.example.test \
		SAFEHOUSE_ADMIN_USERNAME=admin SAFEHOUSE_ADMIN_PASSWORD=admin-fixture \
		SAFEHOUSE_ADMIN_ROOM='!admins:example.test' \
		"$@" bash "$SCRIPT" --host t) >"$CASE/stdout" 2>"$CASE/stderr" </dev/null || RC=$?
	OUT=$(cat "$CASE/stdout")
}

# deactivated LABEL — the run succeeded, and its one Cargo call was the
# deactivation, run in the checkout. The provisioner's summary ends the
# output: the wrapper cannot tell from a zero exit whether the server confirmed
# the deactivation, so it must not add a claim of its own.
deactivated() {
	[ "$RC" -eq 0 ] || { cat "$CASE/stdout" "$CASE/stderr" >&2; fail "$1: the wrapper exited $RC"; }
	[ "$(cat "$CASE/calls")" = "run --quiet -p provision-host -- deactivate" ] ||
		fail "$1: expected one 'cargo run --quiet -p provision-host -- deactivate', got: $(cat "$CASE/calls")"
	[ "$(cat "$CASE/cwd")" = "$ROOT" ] ||
		fail "$1: cargo ran in $(cat "$CASE/cwd"), expected $ROOT"
	[ "${OUT##*$'\n'}" = "stub: provisioner summary" ] ||
		fail "$1: the output does not end with the provisioner's summary: $OUT"
}

run_case direct
deactivated "called by its path"
pass "called by its path: the deactivation runs in the checkout"

DIR="$T/caller" SCRIPT='link/../scripts/deprovision-host.sh'
run_case linked
deactivated "run as link/../scripts/deprovision-host.sh"
pass "run as link/../scripts/deprovision-host.sh: the deactivation runs in the checkout the path leads to, not the caller's"

DIR="$ROOT" SCRIPT=scripts/deprovision-host.sh
run_case cdpath CDPATH=.
deactivated "with CDPATH set"
pass "with CDPATH set: the deactivation still runs in the checkout"

echo "all deprovision-host.sh checkout tests passed"
