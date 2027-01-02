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
# Needs cargo (one workspace build, reused if already fresh), jq and python3.
#
#   scripts/test-provision-host.sh
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(unset CDPATH; cd -P -- "$HERE/.." && pwd)
WRAPPER="$HERE/provision-host.sh"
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
MESSAGES=$(cd "$ROOT" && cargo build --locked --workspace --message-format=json-render-diagnostics)
mkdir -p "$T/bin" "$T/built"
for bin in provision-host safehouse-mcp; do
	exe=$(jq -r --arg bin "$bin" '
		select(.reason == "compiler-artifact" and .target.kind == ["bin"] and .target.name == $bin)
		| .executable | strings' <<<"$MESSAGES")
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

# run_case NAME [VAR=value ...] — one wrapper run for host `t`, started in
# CASE_DIR and naming the wrapper WRAPPER_PATH (the suite's directory and the
# direct path by default), in an empty environment plus the defaults below; a
# later VAR=value replaces a default. The outcome lands in $CASE: stdout, stderr,
# status, socket (the requests the stand-in daemon received), cwd (where each
# cargo call ran) and, if the provisioner kept it, password.
run_case() {
	CASE="$T/$1"
	mkdir -p "$CASE/tmp"
	local name=$1
	shift
	(cd "${CASE_DIR:-.}" && env -i PATH="$T/bin:/usr/bin:/bin" TMPDIR="$CASE/tmp" \
		FIXTURE_LOGIN='@admin:example.test' FIXTURE_URL_SUFFIX='' \
		FIXTURE_REPLY=created FIXTURE_INVITE=accept \
		SAFEHOUSE_ADMIN_USERNAME=admin SAFEHOUSE_ADMIN_PASSWORD=admin-fixture \
		SAFEHOUSE_ADMIN_ROOM="$ADMIN_ROOM" PROVISION_PASSWORD_FILE="$CASE/password" \
		SAFEHOUSE_INVITE_SOCKET="$SHORT/$name.sock" SAFEHOUSE_FLEET_ROOM="$FLEET_ROOM" \
		STUB_CWD_LOG="$CASE/cwd" \
		"$@" \
		"$PYTHON" "$T/run-case.py" "$CASE" bash "${WRAPPER_PATH:-$WRAPPER}" --host t) ||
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

label="trailing slash on the URL"
run_case slash FIXTURE_URL_SUFFIX=/
minted "$label" safehoused-t
invited "$label" '@safehoused-t:example.test'
pass "$label: same invitee"

label="server name with its own port"
run_case port FIXTURE_LOGIN='@admin:example.test:8448'
minted "$label" safehoused-t
invited "$label" '@safehoused-t:example.test:8448'
pass "$label: the server name's port is kept, the URL's is not used"

label="PROVISION_NEW_USERNAME override"
run_case override PROVISION_NEW_USERNAME=fleet-bot
minted "$label" fleet-bot
invited "$label" '@fleet-bot:example.test'
pass "$label: the overridden localpart is the one invited"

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

# A fleet room spelled like one of the shim's help and version flags (issue
# #648). The shim used to answer the flag and exit 0, so the wrapper reported
# an invite that was never sent. The stand-in daemon here would accept one.
n=0
for room in --version -V --help -h; do
	n=$((n + 1))
	label="fleet room '$room'"
	run_case "flag-$n" SAFEHOUSE_FLEET_ROOM="$room"
	minted "$label" safehoused-t
	nothing_sent "$label"
	grep -qF 'invite failed — invite @safehoused-t:example.test to the fleet room manually' "$CASE/stderr" ||
		{ show; fail "$label: the wrapper did not warn that the invite failed"; }
	grep -qF -- "invite: --room cannot take \"$room\" as its value" "$CASE/stderr" ||
		{ show; fail "$label: the shim's refusal does not name the flag"; }
	if grep -q 'invited @safehoused-t' "$CASE/stdout"; then
		show
		fail "$label: the wrapper reported an invite that was never sent"
	fi
	pass "$label: the account is still minted, nothing is sent and the wrapper warns"
done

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
# Run as `link/../scripts/provision-host.sh`, with `link` pointing into another
# checkout, the wrapper used to resolve its workspace the way a logical cd does
# — cancelling `link/..` — and ran cargo in the CALLER's directory (#764; bash's
# logical cd goes there when it exists). The caller looks like a checkout too,
# so such a run still mints and invites: only where the calls ran tells it
# apart. Both must run in the real checkout, and a relative handoff path must
# still be resolved against the caller's directory, where the operator reads it.
label="run as link/../scripts/provision-host.sh"
mkdir -p "$T/caller/scripts" "$T/caller/spikes/provision-host" "$T/caller/handoff"
: >"$T/caller/spikes/provision-host/Cargo.toml"
ln -s "$ROOT/docs" "$T/caller/link"
CASE_DIR="$T/caller"
WRAPPER_PATH=link/../scripts/provision-host.sh
run_case linked PROVISION_PASSWORD_FILE=handoff/password
CASE_DIR=.
WRAPPER_PATH=$WRAPPER
minted "$label" safehoused-t "$(cd -P "$T/caller/handoff" && pwd)/password"
invited "$label" '@safehoused-t:example.test'
ran_in "$label" 2
pass "$label: both cargo calls run in the real checkout; the handoff is the caller's"

echo "all provision-host.sh invite tests passed"
