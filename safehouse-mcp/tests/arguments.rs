//! #648: the built shim given `--help`, `-h`, `--version` or `-V`, as a flag's
//! value and as a flag. As a value, each one used to print its text and exit 0
//! with the command skipped, which a script reads as the command having run.

mod common;
#[path = "common/daemon.rs"]
mod daemon;

use std::{fs, os::unix::net::UnixListener, panic::catch_unwind, path::Path, process::Output};

use common::{finish, shim};
use daemon::{assert_no_connection, serve_one};
use serde_json::{json, Value};
use tempfile::tempdir;

const SPELLINGS: [&str; 4] = ["--help", "-h", "--version", "-V"];
const VERSION: &str = concat!("safehouse-mcp ", env!("CARGO_PKG_VERSION"));

fn run(socket: &Path, args: &[&str]) -> Output {
    finish(shim(socket, "3", args).spawn().unwrap())
}

fn text(stream: &[u8]) -> &str {
    std::str::from_utf8(stream).unwrap()
}

/// The usage text, on stdout, from a run that succeeded.
fn assert_help(output: &Output, args: &[&str]) {
    assert!(output.status.success(), "{args:?}: {output:?}");
    let out = text(&output.stdout);
    assert!(out.starts_with(&format!("{VERSION} — ")), "{args:?}: {out}");
    assert!(
        out.contains("\n  safehouse-mcp send --to "),
        "{args:?}: {out}"
    );
    assert_eq!(text(&output.stderr), "", "{args:?}");
}

fn assert_version(output: &Output, args: &[&str]) {
    assert!(output.status.success(), "{args:?}: {output:?}");
    assert_eq!(text(&output.stdout), format!("{VERSION}\n"), "{args:?}");
    assert_eq!(text(&output.stderr), "", "{args:?}");
}

/// The three commands of the report: a message, a destructive op, and the
/// invite that `scripts/provision-host.sh` runs with a room it was handed.
#[test]
fn a_help_or_version_word_given_as_a_value_fails_and_reaches_no_daemon() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();

    for word in SPELLINGS {
        for (flag, args) in [
            ("--body", vec!["send", "--to", "*", "--body", word]),
            (
                "--reason",
                vec!["leave", "--room", "fleet", "--reason", word],
            ),
            (
                "--room",
                vec!["invite", "--room", word, "--user", "@bot:example.test"],
            ),
            // A request that is one does not excuse it, before or after.
            (
                "--body",
                vec!["send", "--help", "--to", "*", "--body", word],
            ),
            ("--room", vec!["read", "--room", word, "--version"]),
        ] {
            let output = run(&socket, &args);
            assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
            // Neither the help nor the version: nothing says it went well.
            assert_eq!(text(&output.stdout), "", "{args:?}");
            let err = text(&output.stderr);
            assert!(
                err.contains(&format!(
                    "{}: {flag} cannot take {word:?} as its value",
                    args[0]
                )),
                "{args:?}: {err}"
            );
        }
    }
    assert_no_connection(&listener);

    // As reported: with no socket named, the refusal still comes first.
    let args = ["send", "--to", "*", "--body", "--version"];
    let mut command = shim(&socket, "3", &args);
    command.env_remove("SAFEHOUSED_SOCKET");
    let output = finish(command.spawn().unwrap());
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(text(&output.stdout), "");
    let err = text(&output.stderr);
    assert!(err.contains("--body cannot take \"--version\""), "{err}");
    assert!(!err.contains("SAFEHOUSED_SOCKET"), "{err}");
}

/// Only the four words are held back: any other value is sent as it was given,
/// leading dashes and all. A daemon for one command answers `hello`, accepts
/// the op that follows and returns it.
#[test]
fn any_other_leading_dash_value_reaches_the_daemon_as_given() {
    let hello_reply = json!({"id": 0, "ok": true});
    let accepted = json!({"id": 1, "ok": true});
    for value in ["--other", "--helpful", "-v", "--"] {
        for (args, expected) in [
            (
                ["send", "--to", "*", "--body", value],
                json!({"id": 1, "op": "send", "to": "*", "body": value}),
            ),
            (
                ["leave", "--room", "fleet", "--reason", value],
                json!({"id": 1, "op": "leave", "room": "fleet", "reason": value}),
            ),
        ] {
            let dir = tempdir().unwrap();
            let socket = dir.path().join("daemon.sock");
            let (op, output) = serve_one(&socket, &hello_reply, &format!("{accepted}\n"), || {
                run(&socket, &args)
            });
            assert_eq!(op, expected, "{args:?}");
            assert!(output.status.success(), "{args:?}: {output:?}");
            let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(reply, accepted, "{args:?}");
        }
    }
}

/// #757: a stub daemon waits for a call only as long as its command runs. A
/// command that exits without calling, whether it was answered or refused,
/// fails the test with what it printed. The wait used to have no end.
#[test]
fn a_command_that_exits_without_calling_fails_its_daemon_with_its_output() {
    for (args, printed) in [
        (&["--version"][..], VERSION),
        (
            &["send", "--to", "*", "--body", "--version"],
            "--body cannot take",
        ),
    ] {
        let dir = tempdir().unwrap();
        let socket = dir.path().join("daemon.sock");
        let failure = catch_unwind(|| {
            serve_one(&socket, &json!({"id": 0, "ok": true}), "", || {
                run(&socket, args)
            })
        })
        .unwrap_err();
        let failure = failure.downcast_ref::<String>().unwrap();
        for expected in ["the client finished without connecting", printed] {
            assert!(failure.contains(expected), "{args:?}: {failure}");
        }
    }
}

/// Where a flag may stand, each word is still the request it always was:
/// alone (as `scripts/test-install-binaries.sh` runs `--version`), after a
/// subcommand, and after that subcommand's flags.
#[test]
fn help_and_version_are_answered_wherever_a_flag_may_stand() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();

    for (word, is_help) in [
        ("--help", true),
        ("-h", true),
        ("--version", false),
        ("-V", false),
    ] {
        for args in [
            vec![word],
            vec!["leave", word],
            vec!["read", "--room", "fleet", "--limit", "5", word],
            vec!["send", "--to", "*", "--body", "--other", "--wake", word],
            // What else is wrong with the line does not matter, as before.
            vec!["send", word, "--bogus"],
            vec!["read", "--bogus", word],
            vec!["not-a-subcommand", "--room", word],
        ] {
            let output = run(&socket, &args);
            if is_help {
                assert_help(&output, &args);
            } else {
                assert_version(&output, &args);
            }
        }
    }
    assert_no_connection(&listener);
}

/// The invention firewall (#181) lets a request through, since it reaches no
/// room, and refuses everything else before a flag is acted on: it comes
/// before a mistake in the arguments is reported and before a file is read.
#[test]
fn a_denied_directory_answers_help_and_version_and_refuses_the_rest() {
    let dir = tempdir().unwrap();
    // The shim reports the directory as the kernel spells it.
    let denied = fs::canonicalize(dir.path()).unwrap().join("notebook");
    fs::create_dir(&denied).unwrap();
    let firewall = dir.path().join("firewall");
    fs::write(&firewall, format!("path {}\n", denied.display())).unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let taken = denied.join("keep.png");
    fs::write(&taken, b"original").unwrap();
    let run_denied = |args: &[&str]| {
        let mut command = shim(&socket, "3", args);
        command
            .current_dir(&denied)
            .env("SAFEHOUSE_FIREWALL", &firewall);
        finish(command.spawn().unwrap())
    };

    for args in [
        &["--help"][..],
        &["read", "--room", "fleet", "--help"],
        &["leave", "--room", "fleet", "--reason", "done", "-h"],
    ] {
        assert_help(&run_denied(args), args);
    }
    for args in [
        &["--version"][..],
        &["send", "--to", "*", "--body", "status?", "-V"],
    ] {
        assert_version(&run_denied(args), args);
    }

    for args in [
        &["status"][..],
        &["send", "--to", "*", "--body", "--version"],
        &["leave", "--room", "fleet", "--reason", "--help"],
        &["read", "--bogus"],
        &["send-image", "--file", "missing.png"],
        &["fetch-media", "--event-id", "$e:x", "--output", "keep.png"],
    ] {
        let output = run_denied(args);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        assert_eq!(text(&output.stdout), "", "{args:?}");
        let err = text(&output.stderr);
        assert!(
            err.starts_with("Error: invention firewall: refusing to run in "),
            "{args:?}: {err}"
        );
        assert!(err.contains(denied.to_str().unwrap()), "{args:?}: {err}");
    }
    assert_eq!(fs::read(&taken).unwrap(), b"original");
    assert_no_connection(&listener);
}
