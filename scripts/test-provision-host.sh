#!/usr/bin/env bash
# Tests for the fleet-room invite in scripts/provision-host.sh (issue #510):
# the account it invites — over an onboarded host's socket, or in the manual
# command it prints — must be the one the homeserver created, whatever the
# homeserver URL looks like.
#
# Each case runs the real wrapper with the real `provision-host` and
# `safehouse-mcp` binaries between two stand-ins: a homeserver on a loopback
# port, whose accounts live on a server name unlike the address it is reached
# at, and a unix socket playing an onboarded host's daemon, which records what
# the shim sends. The wrapper's `cargo run -p <package>` reaches a stub that
# execs the binary built below and records the directory it ran in, so nothing
# is compiled during a case, and each case gets an empty environment, so no
# real socket or account can be reached.
#
# The last section covers the command line provision-host.sh shares with
# deprovision-host.sh (issue #711): a help flag is never an option's value. It
# needs no homeserver, only a cargo that records how it was called.
#
# Needs cargo (one workspace build, reused if already fresh), jq and python3.
#
#   scripts/test-provision-host.sh
set -euo pipefail
unset CDPATH
HERE=$(cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ROOT=${HERE%/*}
WRAPPER="$HERE/provision-host.sh"
TEARDOWN="$HERE/deprovision-host.sh"
fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok - $*"; }
for tool in cargo jq python3; do
	command -v "$tool" >/dev/null 2>&1 || fail "$tool is required"
done
PYTHON=$(command -v python3)

T=$(mktemp -d)
# AF_UNIX names are short; a deep TMPDIR would not fit one.
SHORT=$(mktemp -d /tmp/safehouse.XXXXXX)
trap 'rm -rf "$T" "$SHORT"' EXIT

# --- the real binaries, from wherever Cargo puts them -------------------------
# The whole workspace, as `cargo build`/`cargo test` select it: naming the two
# packages instead would resolve other dependency features and rebuild them.
(cd "$ROOT" && cargo build --locked --workspace --message-format=json-render-diagnostics) >"$T/cargo.json"
mkdir -p "$T/bin" "$T/built"
for bin in provision-host safehouse-mcp; do
	exe=$(jq -r --arg bin "$bin" '
		select(.reason == "compiler-artifact" and .target.kind == ["bin"] and .target.name == $bin)
		| .executable | strings' <"$T/cargo.json")
	if [ -z "$exe" ] || [ ! -x "$exe" ]; then
		fail "cargo build reported no $bin executable"
	fi
	ln -s "$exe" "$T/built/$bin"
done

# `cargo run --quiet -p PACKAGE -- ARGS...`, the only form the wrapper uses.
cat >"$T/bin/cargo" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
if [ $# -lt 5 ] || [ "$1 $2 $3 $5" != "run --quiet -p --" ]; then
	echo "stub cargo: unexpected invocation: $*" >&2
	exit 64
fi
package=$4
shift 5
pwd -P >>"${STUB_CWD_LOG:?set it to the file recording where each call ran}"
exec "${0%/*}/../built/$package" "$@"
EOF
chmod 0755 "$T/bin/cargo"

# --- the two stand-ins, around one run of a command ---------------------------
cat >"$T/run-case.py" <<'EOF'
#!/usr/bin/env python3
"""usage: run-case.py OUT_DIR COMMAND...

Runs COMMAND with SAFEHOUSE_ADMIN_HOMESERVER naming a stand-in homeserver on a
loopback port, and leaves its stdout, stderr and exit status in OUT_DIR. If
SAFEHOUSE_INVITE_SOCKET is set, a stand-in daemon listens there and appends
every request it receives to OUT_DIR/socket.

FIXTURE_LOGIN       the Matrix ID the homeserver logs the admin in as
FIXTURE_URL_SUFFIX  appended to the homeserver URL
FIXTURE_REPLY       the admin room's answer to the command: created, rejected,
                    unrelated or none
FIXTURE_INVITE      the daemon's answer to an invite: accept or refuse
"""
import http.server
import json
import os
import socket
import subprocess
import sys
import threading

out_dir, *command = sys.argv[1:]
LOGIN = os.environ["FIXTURE_LOGIN"]
SERVER_NAME = LOGIN.split(":", 1)[1]
REPLY = os.environ["FIXTURE_REPLY"]
ROOM = os.environ["SAFEHOUSE_ADMIN_ROOM"]
lock = threading.Lock()
state = {"account": None, "secret": None, "answered": False, "batch": 0}


def admin_room_reply():
    """The event answering the create command, as Tuwunel words it."""
    if REPLY == "created":
        body = "Created user with user_id: {account} and password: `{secret}`"
    elif REPLY == "rejected":
        body = "Command failed with error:\n```\nUser {account} already exists\n```"
    else:
        body = "pong"
    return {
        "type": "m.room.message",
        "event_id": "$reply",
        "sender": "@server:" + SERVER_NAME,
        "origin_server_ts": 1,
        "content": {
            "msgtype": "m.notice",
            "body": body.format(**state),
            "m.relates_to": {"m.in_reply_to": {"event_id": "$command"}},
        },
    }


class Homeserver(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def answer(self):
        request = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        path = self.path.split("?")[0]
        status, reply = 200, {}
        with lock:
            if path.endswith("/versions"):
                reply = {"versions": ["v1.11"]}
            elif path.endswith("/login"):
                reply = {"user_id": LOGIN, "access_token": "t", "device_id": "D"}
            elif "/send/m.room.message/" in path:
                # `!admin users create_user <localpart> <password>`: the
                # account exists on this server's name, not on the URL's host.
                _, _, _, localpart, secret = json.loads(request)["body"].split()
                state["account"] = "@" + localpart + ":" + SERVER_NAME
                state["secret"] = secret
                reply = {"event_id": "$command"}
            elif path.endswith("/sync"):
                events = []
                if state["account"] and not state["answered"] and REPLY != "none":
                    state["answered"] = True
                    events = [admin_room_reply()]
                state["batch"] += 1
                reply = {
                    "next_batch": "s%d" % state["batch"],
                    "rooms": {"join": {ROOM: {"timeline": {"events": events}}}},
                }
            else:
                status = 404
                reply = {"errcode": "M_NOT_FOUND", "error": "not in this fixture"}
        data = json.dumps(reply).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_PUT = answer


def daemon(listener):
    """Answers `hello`, then accepts or refuses whatever op follows."""
    while True:
        conn, _ = listener.accept()
        with conn, conn.makefile("rw") as lines:
            for line in lines:
                request = json.loads(line)
                with open(os.path.join(out_dir, "socket"), "a") as log:
                    log.write(line)
                reply = {"id": request["id"], "ok": True}
                if request["op"] == "hello":
                    reply["ops"] = ["invite"]
                elif os.environ["FIXTURE_INVITE"] == "refuse":
                    reply = {"id": request["id"], "ok": False, "error": "refused by the stand-in"}
                lines.write(json.dumps(reply) + "\n")
                lines.flush()


homeserver = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Homeserver)
threading.Thread(target=homeserver.serve_forever, daemon=True).start()
open(os.path.join(out_dir, "socket"), "w").close()
if os.environ.get("SAFEHOUSE_INVITE_SOCKET"):
    listener = socket.socket(socket.AF_UNIX)
    listener.bind(os.environ["SAFEHOUSE_INVITE_SOCKET"])
    listener.listen()
    threading.Thread(target=daemon, args=(listener,), daemon=True).start()

env = {k: v for k, v in os.environ.items() if not k.startswith("FIXTURE_")}
env["SAFEHOUSE_ADMIN_HOMESERVER"] = "http://127.0.0.1:%d%s" % (
    homeserver.server_address[1],
    os.environ["FIXTURE_URL_SUFFIX"],
)
with open(os.path.join(out_dir, "stdout"), "wb") as out, open(os.path.join(out_dir, "stderr"), "wb") as err:
    status = subprocess.run(command, env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=err).returncode
with open(os.path.join(out_dir, "status"), "w") as file:
    file.write("%d\n" % status)
EOF

ADMIN_ROOM='!admins:example.test'
FLEET_ROOM='!fleet:example.test'

# run_case NAME [VAR=value ...] — one wrapper run for host `t`, in an empty
# environment plus the defaults below; a later VAR=value replaces a default.
# The outcome lands in $CASE: stdout, stderr, status, socket (the requests the
# stand-in daemon received), cwd (where each cargo call ran) and, if the
# provisioner kept it, password.
run_case() {
	CASE="$T/$1"
	mkdir -p "$CASE/tmp"
	local name=$1
	shift
	env -i PATH="$T/bin:/usr/bin:/bin" TMPDIR="$CASE/tmp" \
		FIXTURE_LOGIN='@admin:example.test' FIXTURE_URL_SUFFIX='' \
		FIXTURE_REPLY=created FIXTURE_INVITE=accept \
		SAFEHOUSE_ADMIN_USERNAME=admin SAFEHOUSE_ADMIN_PASSWORD=admin-fixture \
		SAFEHOUSE_ADMIN_ROOM="$ADMIN_ROOM" PROVISION_PASSWORD_FILE="$CASE/password" \
		SAFEHOUSE_INVITE_SOCKET="$SHORT/$name.sock" SAFEHOUSE_FLEET_ROOM="$FLEET_ROOM" \
		STUB_CWD_LOG="$CASE/cwd" \
		"$@" \
		"$PYTHON" "$T/run-case.py" "$CASE" bash "$WRAPPER" --host t ||
		fail "$name: the fixture itself failed"
}

show() { tail -n +1 "$CASE/stdout" "$CASE/stderr" "$CASE/socket" >&2; }

# minted LABEL LOCALPART [HANDOFF] — the run succeeded and handed the caller the
# localpart and the private password file (the case's own unless HANDOFF names
# it), whose value reached neither stream.
minted() {
	local handoff=${3:-$CASE/password}
	[ "$(cat "$CASE/status")" = 0 ] || { show; fail "$1: the wrapper exited $(cat "$CASE/status")"; }
	[ "$(grep -E '^(USERNAME|PASSWORD_FILE)=' "$CASE/stdout")" = "USERNAME=$2
PASSWORD_FILE=$handoff" ] || { show; fail "$1: wrong machine-readable lines for the caller"; }
	[ -s "$handoff" ] || fail "$1: no password was handed off"
	[ "$(find "$handoff" -perm 0600)" = "$handoff" ] || fail "$1: the password file is not 0600"
	if grep -qF -f "$handoff" "$CASE/stdout" "$CASE/stderr"; then
		fail "$1: the password reached a stream"
	fi
}

# ran_in LABEL N — each of the stub's N calls ran in the checkout, ROOT.
ran_in() {
	if [ "$(wc -l <"$CASE/cwd")" -ne "$2" ] || [ "$(sort -u "$CASE/cwd")" != "$ROOT" ]; then
		show
		fail "$1: cargo ran in $(tr '\n' ' ' <"$CASE/cwd"), expected $ROOT for all $2 calls"
	fi
}

# invited LABEL USER_ID — the stand-in daemon was asked for exactly one thing
# beyond `hello`: to invite USER_ID into the fleet room.
invited() {
	local sent want
	sent=$(jq -cs '[.[] | select(.op != "hello") | {op, room, user}]' "$CASE/socket")
	want=$(jq -cn --arg room "$FLEET_ROOM" --arg user "$2" '[{op: "invite", room: $room, user: $user}]')
	[ "$sent" = "$want" ] || { show; fail "$1: the daemon received $sent, expected $want"; }
}

# nothing_sent LABEL — no request of any kind reached the stand-in daemon.
nothing_sent() {
	[ ! -s "$CASE/socket" ] || { show; fail "$1: the daemon was contacted"; }
}

# --- 1. the invitee comes from the login, not from the homeserver URL ---------
# The homeserver is reached at http://127.0.0.1:<port> throughout, and its
# accounts are on example.test.
label="server name unlike the URL host"
run_case plain
minted "$label" safehoused-t
invited "$label" '@safehoused-t:example.test'
ran_in "$label" 2
grep -qF "invited @safehoused-t:example.test to $FLEET_ROOM" "$CASE/stdout" ||
	{ show; fail "$label: the wrapper did not report the invite"; }
pass "$label: the account the homeserver created is the one invited"

# One run covers the three inputs that shape the invitee: the URL's trailing
# slash, the port in the admin's server name and the username override.
label="trailing slash, server name with its own port, PROVISION_NEW_USERNAME override"
run_case variants FIXTURE_URL_SUFFIX=/ FIXTURE_LOGIN='@admin:example.test:8448' \
	PROVISION_NEW_USERNAME=fleet-bot
minted "$label" fleet-bot
invited "$label" '@fleet-bot:example.test:8448'
pass "$label: the overridden localpart is invited on the server name, port included"

# --- 2. an unconfirmed account is still invited, under the same ID ------------
label="no admin-room reply"
run_case silent FIXTURE_REPLY=none PROVISION_ACK_TIMEOUT_SECS=0
minted "$label" safehoused-t
invited "$label" '@safehoused-t:example.test'
grep -q '^warn provision-host: warning: no reply observed' "$CASE/stderr" ||
	{ show; fail "$label: the provisioner's warning was not passed through"; }
pass "$label: warning passed through, one invite"

label="unrelated admin-room reply"
run_case unrelated FIXTURE_REPLY=unrelated
minted "$label" safehoused-t
invited "$label" '@safehoused-t:example.test'
grep -q '^warn provision-host: warning: reply does not mention' "$CASE/stderr" ||
	{ show; fail "$label: the provisioner's warning was not passed through"; }
pass "$label: warning passed through, one invite"

# --- 3. a rejected creation invites nobody -------------------------------------
label="rejected creation"
run_case rejected FIXTURE_REPLY=rejected
[ "$(cat "$CASE/status")" != 0 ] || { show; fail "$label: the wrapper succeeded"; }
nothing_sent "$label"
if grep -Eq '^(USERNAME|PASSWORD_FILE)=' "$CASE/stdout"; then
	show
	fail "$label: the wrapper reported a usable account"
fi
[ ! -e "$CASE/password" ] || fail "$label: the password handoff was kept"
pass "$label: non-zero exit, no invite, no handoff"

# --- 4. when the invite is not sent, the operator is given the same ID --------
label="invite refused by the daemon"
run_case refused FIXTURE_INVITE=refuse
minted "$label" safehoused-t
invited "$label" '@safehoused-t:example.test'
grep -qF 'invite failed — invite @safehoused-t:example.test to the fleet room manually' "$CASE/stderr" ||
	{ show; fail "$label: the failed invite does not name the account"; }
pass "$label: the account is still minted and the warning names it"

# A fleet room spelled like one of the shim's flags (issue #648). The shim used
# to answer the flag and exit 0, so the wrapper reported an invite that was
# never sent. The stand-in daemon here would accept one. One spelling covers the
# wrapper; safehouse-mcp/tests/arguments.rs gives the shim all four.
label="fleet room '--version'"
run_case flag-room SAFEHOUSE_FLEET_ROOM=--version
minted "$label" safehoused-t
nothing_sent "$label"
grep -qF 'invite failed — invite @safehoused-t:example.test to the fleet room manually' "$CASE/stderr" ||
	{ show; fail "$label: the wrapper did not warn that the invite failed"; }
grep -qF -- 'invite: --room cannot take "--version" as its value' "$CASE/stderr" ||
	{ show; fail "$label: the shim's refusal does not name the flag"; }
if grep -q 'invited @safehoused-t' "$CASE/stdout"; then
	show
	fail "$label: the wrapper reported an invite that was never sent"
fi
pass "$label: the account is still minted, nothing is sent and the wrapper warns"

label="no invite socket, trailing slash on the URL"
run_case manual SAFEHOUSE_INVITE_SOCKET= FIXTURE_URL_SUFFIX=/
minted "$label" safehoused-t
nothing_sent "$label"
grep -qF -- 'safehouse-mcp invite --room <fleet-room> --user @safehoused-t:example.test' "$CASE/stderr" ||
	{ show; fail "$label: the manual command does not name the account"; }
if grep -q 'your-server' "$CASE/stdout" "$CASE/stderr"; then
	show
	fail "$label: the manual command still leaves the server name to the operator"
fi
pass "$label: the manual command names the account in full"

# --- 5. the checkout is the one the script's path leads to ---------------------
# A logical cd would cancel `link/..` and find the caller's scripts directory
# (#764). The shared parser and both cargo calls belong to the linked checkout.
# A relative password file still belongs to the caller.
mkdir -p "$T/caller/scripts" "$T/caller/spikes/provision-host" "$T/caller/handoff"
: >"$T/caller/spikes/provision-host/Cargo.toml"
ln -s "$ROOT/docs" "$T/caller/link"
(
	cd -P "$T/caller"
	linked=link/../scripts/provision-host.sh
	label="run as $linked"
	WRAPPER="$linked" run_case linked PROVISION_PASSWORD_FILE=handoff/password
	minted "$label" safehoused-t "$PWD/handoff/password"
	invited "$label" '@safehoused-t:example.test'
	ran_in "$label" 2
	pass "$label: both cargo calls run in the linked checkout and the caller gets the handoff"
)

# --- 6. a help flag is never an option's value (issue #711) -------------------
# `--host --help` used to mint or deactivate an account for a host called
# "--help", and `--user retired-bot --host --help` deactivated retired-bot.
# Both wrappers run here with dummy admin settings and a cargo that only
# records each call: what it was asked to run, and for which host and login.
# An empty record means the provisioner never started, so nothing was sent.
mkdir -p "$T/recording"
cat >"$T/recording/cargo" <<'EOF'
#!/usr/bin/env bash
printf '%s host=%s user=%s\n' "${*: -1}" "${PROVISION_HOST-}" "${PROVISION_NEW_USERNAME-}" >>"$CARGO_CALLS"
EOF
chmod 0755 "$T/recording/cargo"

# args_case [VAR=value ...] COMMAND... — one wrapper run in an empty
# environment plus the dummy admin settings. The outcome lands in $CASE:
# stdout, stderr, status and cargo (one line per call of the recording cargo).
args_case() {
	CASE="$T/args"
	mkdir -p "$CASE"
	: >"$CASE/cargo"
	local status=0
	env -i PATH="$T/recording:/usr/bin:/bin" CARGO_CALLS="$CASE/cargo" \
		SAFEHOUSE_ADMIN_HOMESERVER=http://127.0.0.1:9 SAFEHOUSE_ADMIN_USERNAME=admin \
		SAFEHOUSE_ADMIN_PASSWORD=admin-fixture SAFEHOUSE_ADMIN_ROOM="$ADMIN_ROOM" \
		"$@" </dev/null >"$CASE/stdout" 2>"$CASE/stderr" || status=$?
	echo "$status" >"$CASE/status"
}

show_args() { tail -n +1 "$CASE/stdout" "$CASE/stderr" "$CASE/cargo" >&2; }

# called LABEL RECORD — cargo was called exactly once, as RECORD.
called() {
	[ "$(cat "$CASE/cargo")" = "$2" ] || { show_args; fail "$1: expected the one cargo call '$2'"; }
}

# not_called LABEL — cargo was never called.
not_called() {
	[ ! -s "$CASE/cargo" ] || { show_args; fail "$1: cargo was called"; }
}

# refused LABEL OPTION FLAG — the wrapper failed on OPTION's value before
# calling cargo, and the error naming both words is all it printed.
refused() {
	[ "$(cat "$CASE/status")" != 0 ] || { show_args; fail "$1: the wrapper succeeded"; }
	not_called "$1"
	[ "$(cat "$CASE/stderr")" = "fail: $2 requires a value, but the next argument is the flag $3 — nothing was sent" ] ||
		{ show_args; fail "$1: the error does not name $2 and $3"; }
	[ ! -s "$CASE/stdout" ] || { show_args; fail "$1: the wrapper printed more than the error"; }
}

# helped LABEL SCRIPT — the wrapper printed its own help and exited 0 without
# calling cargo.
helped() {
	[ "$(cat "$CASE/status")" = 0 ] || { show_args; fail "$1: the wrapper exited $(cat "$CASE/status")"; }
	not_called "$1"
	if ! grep -q "^$2 — " "$CASE/stdout" || ! grep -q "^Usage:  scripts/$2 " "$CASE/stdout"; then
		show_args
		fail "$1: the wrapper did not print its own help"
	fi
}

# The recording cargo does record, and teardown's --user names the account
# whichever side of --host it is on.
label="deprovision-host.sh --user retired-bot --host studio"
args_case bash "$TEARDOWN" --user retired-bot --host studio
[ "$(cat "$CASE/status")" = 0 ] || { show_args; fail "$label: the wrapper exited $(cat "$CASE/status")"; }
called "$label" 'deactivate host=studio user=retired-bot'
args_case bash "$TEARDOWN" --host studio --user retired-bot
called "deprovision-host.sh --host studio --user retired-bot" 'deactivate host=studio user=retired-bot'
pass "$label: one deactivate call for retired-bot, in either order"

# Both wrappers must still find host-args.sh through the link with CDPATH set.
(
	cd "$T/caller"
	for script in provision-host.sh deprovision-host.sh; do
		label="link/../scripts/$script --host --help with CDPATH set"
		args_case CDPATH=. bash "link/../scripts/$script" --host --help
		refused "$label" --host --help
		pass "$label: refused before cargo"
	done
)

for flag in --help -h; do
	label="provision-host.sh --host $flag"
	args_case bash "$WRAPPER" --host "$flag"
	refused "$label" --host "$flag"
	args_case PROVISION_NEW_USERNAME=fleet-bot bash "$WRAPPER" --host "$flag"
	refused "$label with PROVISION_NEW_USERNAME" --host "$flag"
	pass "$label: refused before cargo, with or without a username override"

	label="deprovision-host.sh --host $flag"
	args_case bash "$TEARDOWN" --host "$flag"
	refused "$label" --host "$flag"
	pass "$label: refused before cargo"

	label="deprovision-host.sh --user $flag"
	args_case bash "$TEARDOWN" --user "$flag"
	refused "$label" --user "$flag"
	pass "$label: refused before cargo"

	# The named login used to win over the swallowed flag and be deactivated.
	label="deprovision-host.sh --user retired-bot --host $flag"
	args_case bash "$TEARDOWN" --user retired-bot --host "$flag"
	refused "$label" --host "$flag"
	args_case bash "$TEARDOWN" --host "$flag" --user retired-bot
	refused "deprovision-host.sh --host $flag --user retired-bot" --host "$flag"
	pass "$label: refused before cargo, in either order"

	# After a complete option the same word is still a request for help.
	label="--host studio $flag"
	args_case bash "$WRAPPER" --host studio "$flag"
	helped "provision-host.sh $label" provision-host.sh
	args_case bash "$TEARDOWN" --host studio "$flag"
	helped "deprovision-host.sh $label" deprovision-host.sh
	pass "$label: each wrapper prints its own help and exits 0 without cargo"
done

# Only those two words are reserved, and --user stays teardown's alone.
label="deprovision-host.sh --host -x"
args_case bash "$TEARDOWN" --host -x
called "$label" 'deactivate host=-x user='
pass "$label: any other leading dash is still a value"

label="deprovision-host.sh --host first --host second"
args_case bash "$TEARDOWN" --host first --host second
called "$label" 'deactivate host=second user='
pass "$label: a repeated option keeps its last value"

label="provision-host.sh --user retired-bot"
args_case bash "$WRAPPER" --user retired-bot
[ "$(cat "$CASE/stderr")" = "fail: unknown argument: --user (try --help)" ] ||
	{ show_args; fail "$label: --user was not refused as an unknown argument"; }
not_called "$label"
pass "$label: --user is not an onboarding option"

# Bash's nocasematch lets the parser's case arm take --User as --user. It must
# be refused all the same, not read and ignored while onboarding goes ahead.
label="bash -O nocasematch provision-host.sh --host studio --User retired-bot"
args_case bash -O nocasematch "$WRAPPER" --host studio --User retired-bot
[ "$(cat "$CASE/status")" != 0 ] || { show_args; fail "$label: the wrapper succeeded"; }
[ "$(cat "$CASE/stderr")" = "fail: unknown argument: --User (try --help)" ] ||
	{ show_args; fail "$label: --User was not refused as an unknown argument"; }
not_called "$label"
pass "$label: refused before cargo"

echo "all provision-host.sh and deprovision-host.sh tests passed"
