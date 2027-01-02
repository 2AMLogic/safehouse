//! #656, #715: a token glued to an assignment, or to several, is refused
//! before the socket is opened, for a message and for a caption, through the
//! CLI and the MCP server alike. Every sender passes the one choke point that
//! checks the outgoing text; this pins that none of the four routes around it.

mod common;
#[path = "common/exchange.rs"]
mod exchange;

use std::{
    fs,
    io::{BufRead, BufReader, ErrorKind, Write},
    os::unix::net::UnixListener,
    path::Path,
    process::Output,
    thread,
};

use common::{finish, shim};
use serde_json::{json, Value};
use tempfile::tempdir;

const LEAK: &str = "GH_PAT=ghp_AbCdEfGhIjKlMnOpQrStUvWxYz0123456";
/// The same token behind a second `=` (#715).
const NESTED_LEAK: &str = "docker build --build-arg=GH_PAT=ghp_AbCdEfGhIjKlMnOpQrStUvWxYz0123456 .";

fn assert_no_connection(listener: &UnixListener) {
    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

/// The refusal as the CLI reports it: a failed exit, nothing on stdout and
/// the reason on stderr.
fn cli(socket: &Path, args: &[&str]) -> String {
    let output: Output = finish(shim(socket, "3", args).spawn().unwrap());
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    String::from_utf8(output.stderr).unwrap()
}

/// The refusal as the MCP server reports it: one `tools/call` answered as an
/// error, after which the server still answers a ping.
fn tool(socket: &Path, name: &str, arguments: Value) -> String {
    let (ok, text) = exchange::tool(socket, "3", name, arguments);
    assert!(!ok, "the call succeeded: {text}");
    text
}

#[test]
fn an_assigned_token_is_refused_before_any_socket_is_opened() {
    let dir = tempdir().unwrap();
    let image = dir.path().join("plot.gif");
    fs::write(&image, b"GIF89a").unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();

    for err in [
        cli(&socket, &["send", "--to", "*", "--body", LEAK]),
        cli(&socket, &["send", "--to", "*", "--body", NESTED_LEAK]),
        tool(&socket, "safehouse_send", json!({"to": "*", "body": LEAK})),
        cli(
            &socket,
            &[
                "send-image",
                "--file",
                image.to_str().unwrap(),
                "--caption",
                LEAK,
            ],
        ),
        tool(
            &socket,
            "safehouse_send_image",
            json!({"file": image, "caption": LEAK}),
        ),
    ] {
        assert!(err.contains("refusing to send"), "{err}");
        assert!(err.contains("GitHub personal access token"), "{err}");
        assert!(err.contains("ghp_… (37 chars)"), "{err}");
        assert!(!err.contains("AbCdEfGhIj"), "the token leaked into: {err}");
    }
    assert_no_connection(&listener);
}

/// The refusal is about the token, not the assignment: the same line with
/// the value redacted reaches the daemon unchanged.
#[test]
fn an_assigned_redaction_reaches_the_daemon() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let daemon = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
        let hello: Value = serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
        assert_eq!(hello, json!({"id": 0, "op": "hello", "persona": "tester"}));
        writeln!(stream, "{}", json!({"id": 0, "ok": true})).unwrap();
        let op: Value = serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
        writeln!(stream, "{}", json!({"id": 1, "ok": true})).unwrap();
        op
    });
    let body = "GH_PAT=<in 1Password>";
    let output = finish(
        shim(&socket, "3", &["send", "--to", "*", "--body", body])
            .spawn()
            .unwrap(),
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        daemon.join().unwrap(),
        json!({"id": 1, "op": "send", "to": "*", "body": body})
    );
}
