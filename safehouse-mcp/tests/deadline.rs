//! #367: the built shim against stub daemons that stop answering. Each child
//! gets its own environment, so nothing here can reach a live daemon.

use std::{
    io::{BufRead, BufReader, Read, Write},
    os::unix::net::{UnixListener, UnixStream},
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

use serde_json::{json, Value};

/// A temp socket path, removed on drop.
struct Socket(PathBuf);

impl Socket {
    fn new(tag: &str) -> Self {
        let path = std::env::temp_dir().join(format!("sh-dl-{tag}-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }

    fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }

    /// Runs `script` on each connection, on a thread the test never joins.
    fn serve(&self, script: fn(BufReader<UnixStream>, UnixStream)) {
        let listener = UnixListener::bind(&self.0).unwrap();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let stream = stream.unwrap();
                let reader = BufReader::new(stream.try_clone().unwrap());
                thread::spawn(move || script(reader, stream));
            }
        });
    }
}

impl Drop for Socket {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn request(reader: &mut impl BufRead) -> Value {
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap_or(Value::Null)
}

/// Holds the connection open until the client goes away.
fn stall(mut reader: impl Read) {
    let _ = reader.read_to_end(&mut Vec::new());
}

fn accept_hello(reader: &mut impl BufRead, writer: &mut UnixStream) {
    assert_eq!(request(reader)["op"], "hello");
    writeln!(writer, "{}", json!({"id": 0, "ok": true})).unwrap();
}

fn silent(reader: BufReader<UnixStream>, _writer: UnixStream) {
    stall(reader);
}

fn hello_then_silent(mut reader: BufReader<UnixStream>, mut writer: UnixStream) {
    accept_hello(&mut reader, &mut writer);
    stall(reader);
}

fn pushes_events_for_ever(mut reader: BufReader<UnixStream>, mut writer: UnixStream) {
    accept_hello(&mut reader, &mut writer);
    while writeln!(writer, "{}", json!({"event": "message"})).is_ok() {
        thread::sleep(Duration::from_millis(20));
    }
}

fn partial_line_then_silent(mut reader: BufReader<UnixStream>, mut writer: UnixStream) {
    accept_hello(&mut reader, &mut writer);
    let _ = writer.write_all(b"{\"ok\":");
    stall(reader);
}

fn trickles_for_ever(mut reader: BufReader<UnixStream>, mut writer: UnixStream) {
    accept_hello(&mut reader, &mut writer);
    while writer.write_all(b" ").is_ok() {
        thread::sleep(Duration::from_millis(20));
    }
}

fn answers_late(mut reader: BufReader<UnixStream>, mut writer: UnixStream) {
    accept_hello(&mut reader, &mut writer);
    request(&mut reader);
    thread::sleep(Duration::from_millis(1500));
    let _ = writeln!(writer, "{}", json!({"id": 1, "ok": true, "rooms": []}));
}

fn shim(socket: &Socket, timeout: &str, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_safehouse-mcp"));
    command
        .args(args)
        .current_dir(std::env::temp_dir())
        .env("SAFEHOUSED_SOCKET", socket.path())
        .env("SAFEHOUSE_PERSONA", "tester")
        .env("SAFEHOUSE_FIREWALL", "/dev/null")
        .env("SAFEHOUSE_TIMEOUT_SECS", timeout)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

/// Waits for `child`, failing rather than hanging if it never exits.
fn finish(mut child: Child) -> Output {
    let start = Instant::now();
    while child.try_wait().unwrap().is_none() {
        if start.elapsed() > Duration::from_secs(20) {
            child.kill().unwrap();
            panic!("the shim did not exit");
        }
        thread::sleep(Duration::from_millis(10));
    }
    child.wait_with_output().unwrap()
}

/// Runs a CLI command that must fail on its deadline, returning stderr.
fn times_out(socket: &Socket, args: &[&str]) -> String {
    let start = Instant::now();
    let output = finish(shim(socket, "0.5", args).spawn().unwrap());
    assert!(!output.status.success());
    assert!(start.elapsed() >= Duration::from_millis(500));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("timed out after 0.5s"), "{stderr}");
    assert!(stderr.contains(socket.path()), "{stderr}");
    stderr
}

#[test]
fn status_against_a_silent_daemon() {
    let socket = Socket::new("silent");
    socket.serve(silent);
    let stderr = times_out(&socket, &["status"]);
    assert!(stderr.contains("did not answer"), "{stderr}");
}

#[test]
fn status_uses_its_short_default() {
    let socket = Socket::new("default");
    socket.serve(silent);
    let mut command = shim(&socket, "", &["status"]);
    command.env_remove("SAFEHOUSE_TIMEOUT_SECS");
    let output = finish(command.spawn().unwrap());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("timed out after 5s"), "{stderr}");
}

#[test]
fn silence_after_hello() {
    let socket = Socket::new("hello");
    socket.serve(hello_then_silent);
    times_out(&socket, &["read"]);
}

#[test]
fn pushed_events_do_not_extend_the_deadline() {
    let socket = Socket::new("push");
    socket.serve(pushes_events_for_ever);
    times_out(&socket, &["read"]);
}

#[test]
fn a_partial_reply_does_not_extend_the_deadline() {
    let socket = Socket::new("partial");
    socket.serve(partial_line_then_silent);
    times_out(&socket, &["read"]);
}

#[test]
fn a_trickled_reply_does_not_extend_the_deadline() {
    let socket = Socket::new("trickle");
    socket.serve(trickles_for_ever);
    times_out(&socket, &["read"]);
}

#[test]
fn a_full_listen_backlog_does_not_block_connect_for_ever() {
    let socket = Socket::new("backlog");
    // Never accepts. Fill the backlog until a connect blocks.
    let _listener = UnixListener::bind(&socket.0).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let path = socket.0.clone();
    thread::spawn(move || {
        while let Ok(stream) = UnixStream::connect(&path) {
            if tx.send(stream).is_err() {
                break;
            }
        }
    });
    let mut held = Vec::new();
    while let Ok(stream) = rx.recv_timeout(Duration::from_millis(500)) {
        held.push(stream);
    }
    let stderr = times_out(&socket, &["status"]);
    assert!(stderr.contains("could not connect"), "{stderr}");
}

#[test]
fn a_reply_just_before_the_deadline_is_returned() {
    let socket = Socket::new("late");
    socket.serve(answers_late);
    let output = finish(shim(&socket, "3", &["list-rooms"]).spawn().unwrap());
    assert!(output.status.success(), "{output:?}");
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reply["ok"], true);
}

#[test]
fn an_invalid_override_is_refused() {
    let socket = Socket::new("invalid");
    for bad in ["", "0", "-3", "soon"] {
        let output = finish(shim(&socket, bad, &["status"]).spawn().unwrap());
        assert!(!output.status.success());
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            stderr.contains("SAFEHOUSE_TIMEOUT_SECS must be a positive number"),
            "{stderr}"
        );
    }
}

#[test]
fn mcp_reports_timed_out_calls_and_keeps_serving() {
    let socket = Socket::new("mcp");
    socket.serve(hello_then_silent);
    let mut child = shim(&socket, "0.5", &[]).spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    for (id, name, arguments) in [
        (1, "safehouse_send", json!({"to": "*", "body": "hi"})),
        (2, "safehouse_check", json!({})),
    ] {
        let call = json!({"jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": {"name": name, "arguments": arguments}});
        writeln!(stdin, "{call}").unwrap();
    }
    writeln!(
        stdin,
        "{}",
        json!({"jsonrpc": "2.0", "id": 3, "method": "ping"})
    )
    .unwrap();
    drop(stdin);

    let output = finish(child);
    let replies: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(replies.len(), 3, "{replies:?}");
    for (reply, expected) in [
        (&replies[0], "may have been sent"),
        (&replies[1], "may already be marked as read"),
    ] {
        assert_eq!(reply["result"]["isError"], true, "{reply}");
        let text = reply["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains(expected), "{text}");
    }
    assert_eq!(replies[2], json!({"jsonrpc": "2.0", "id": 3, "result": {}}));
}

/// A timed-out `send` is reported once, not tried again.
#[test]
fn a_timed_out_send_is_not_retried() {
    let socket = Socket::new("noretry");
    let listener = UnixListener::bind(&socket.0).unwrap();
    let daemon = thread::spawn(move || {
        let (mut writer, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(writer.try_clone().unwrap());
        accept_hello(&mut reader, &mut writer);
        assert_eq!(request(&mut reader)["op"], "send");
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).unwrap();
        listener.set_nonblocking(true).unwrap();
        (rest, listener.accept().is_ok())
    });
    let stderr = times_out(&socket, &["send", "--to", "*", "--body", "hi"]);
    assert!(stderr.contains("may have been sent"), "{stderr}");
    let (rest, reconnected) = daemon.join().unwrap();
    assert!(rest.is_empty());
    assert!(!reconnected);
}
