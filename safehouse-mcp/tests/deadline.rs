//! #367: the built shim against stub daemons that stop answering. Each child
//! gets its own environment, so nothing here can reach a live daemon.

use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

mod common;
use common::{finish, shim, socket_dir};
use serde_json::{json, Value};

/// A private directory holding one temp socket, both removed on drop.
struct Socket {
    socket: PathBuf,
    _dir: tempfile::TempDir,
}

impl Socket {
    fn new() -> Self {
        let (dir, socket) = socket_dir();
        Self { socket, _dir: dir }
    }

    fn path(&self) -> &str {
        self.socket.to_str().unwrap()
    }

    /// Runs `script` on each connection, on a thread the test never joins.
    fn serve(&self, script: fn(BufReader<UnixStream>, UnixStream)) {
        let listener = UnixListener::bind(&self.socket).unwrap();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let stream = stream.unwrap();
                let reader = BufReader::new(stream.try_clone().unwrap());
                thread::spawn(move || script(reader, stream));
            }
        });
    }
}

/// The guard owns what it removes: a bound socket and its directory are gone
/// once the guard drops, after a failed assertion too, and the directory was
/// private to begin with.
#[test]
fn the_socket_and_its_directory_go_with_the_guard() {
    for fails in [true, false] {
        let mut kept = None;
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let socket = Socket::new();
            // Still bound when the guard drops, as `serve` leaves it.
            let listener = UnixListener::bind(&socket.socket).unwrap();
            kept = Some((socket.socket.clone(), listener));
            let dir = socket.socket.parent().unwrap();
            let mode = fs::metadata(dir).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o700);
            assert!(!fails, "a failed assertion");
        }));
        assert_eq!(outcome.is_err(), fails);

        let (path, _listener) = kept.unwrap();
        assert!(!path.exists());
        assert!(!path.parent().unwrap().exists());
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

/// Runs a CLI command that must fail on its deadline, returning stderr.
fn times_out(socket: &Socket, args: &[&str]) -> String {
    let start = Instant::now();
    let output = finish(shim(&socket.socket, "0.5", args).spawn().unwrap());
    assert!(!output.status.success());
    assert!(start.elapsed() >= Duration::from_millis(500));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("timed out after 0.5s"), "{stderr}");
    assert!(stderr.contains(socket.path()), "{stderr}");
    stderr
}

#[test]
fn status_against_a_silent_daemon() {
    let socket = Socket::new();
    socket.serve(silent);
    let stderr = times_out(&socket, &["status"]);
    assert!(stderr.contains("did not answer"), "{stderr}");
}

#[test]
fn status_uses_its_short_default() {
    let socket = Socket::new();
    socket.serve(silent);
    let mut command = shim(&socket.socket, "", &["status"]);
    command.env_remove("SAFEHOUSE_TIMEOUT_SECS");
    let output = finish(command.spawn().unwrap());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("timed out after 5s"), "{stderr}");
}

#[test]
fn silence_after_hello() {
    let socket = Socket::new();
    socket.serve(hello_then_silent);
    times_out(&socket, &["read"]);
}

#[test]
fn pushed_events_do_not_extend_the_deadline() {
    let socket = Socket::new();
    socket.serve(pushes_events_for_ever);
    times_out(&socket, &["read"]);
}

#[test]
fn a_partial_reply_does_not_extend_the_deadline() {
    let socket = Socket::new();
    socket.serve(partial_line_then_silent);
    times_out(&socket, &["read"]);
}

#[test]
fn a_trickled_reply_does_not_extend_the_deadline() {
    let socket = Socket::new();
    socket.serve(trickles_for_ever);
    times_out(&socket, &["read"]);
}

#[test]
fn a_full_listen_backlog_does_not_block_connect_for_ever() {
    let socket = Socket::new();
    // Queue two clients before lowering the limit so setup never has to block.
    let listener = UnixListener::bind(&socket.socket).unwrap();
    let _first = UnixStream::connect(&socket.socket).unwrap();
    let _second = UnixStream::connect(&socket.socket).unwrap();
    rustix::net::listen(&listener, 1).unwrap();

    if cfg!(target_os = "macos") {
        // macOS refuses the connection as soon as it sees a full queue.
        let output = finish(shim(&socket.socket, "0.5", &["status"]).spawn().unwrap());
        assert!(!output.status.success());
        let stderr = String::from_utf8(output.stderr).unwrap();
        let connecting = format!("connecting to safehoused at {}", socket.path());
        let refused = rustix::io::Errno::CONNREFUSED.to_string();
        assert!(stderr.contains(&connecting), "{stderr}");
        assert!(stderr.contains(&refused), "{stderr}");
    } else {
        let stderr = times_out(&socket, &["status"]);
        assert!(stderr.contains("could not connect"), "{stderr}");
    }
}

#[test]
fn a_reply_just_before_the_deadline_is_returned() {
    let socket = Socket::new();
    socket.serve(answers_late);
    let output = finish(shim(&socket.socket, "3", &["list-rooms"]).spawn().unwrap());
    assert!(output.status.success(), "{output:?}");
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reply["ok"], true);
}

#[test]
fn an_invalid_override_is_refused() {
    let socket = Socket::new();
    for bad in ["", "0", "-3", "soon"] {
        let output = finish(shim(&socket.socket, bad, &["status"]).spawn().unwrap());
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
    let socket = Socket::new();
    socket.serve(hello_then_silent);
    let mut child = shim(&socket.socket, "0.5", &[]).spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut image = tempfile::NamedTempFile::new().unwrap();
    image.write_all(b"GIF89a").unwrap();
    for (id, name, arguments) in [
        (1, "safehouse_send", json!({"to": "*", "body": "hi"})),
        (2, "safehouse_check", json!({})),
        (3, "safehouse_send_image", json!({"file": image.path()})),
    ] {
        let call = json!({"jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": {"name": name, "arguments": arguments}});
        writeln!(stdin, "{call}").unwrap();
    }
    writeln!(
        stdin,
        "{}",
        json!({"jsonrpc": "2.0", "id": 4, "method": "ping"})
    )
    .unwrap();
    drop(stdin);

    let output = finish(child);
    let replies: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(replies.len(), 4, "{replies:?}");
    for (reply, expected) in [
        (&replies[0], "may have been sent"),
        (&replies[1], "may already be marked as read"),
        (&replies[2], "Check room history before retrying"),
    ] {
        assert_eq!(reply["result"]["isError"], true, "{reply}");
        let text = reply["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains(expected), "{text}");
    }
    assert_eq!(replies[3], json!({"jsonrpc": "2.0", "id": 4, "result": {}}));
}

/// #457: the daemon stops reading after `hello`, so the write of the request
/// is what runs out of time, part-way through the image. The deadline is a
/// long one because an unoptimized shim on a busy machine can take most of a
/// second to reach its first write of a request this large.
#[test]
fn a_stalled_image_upload_is_reported_and_not_retried() {
    let socket = Socket::new();
    let listener = UnixListener::bind(&socket.socket).unwrap();
    let daemon = thread::spawn(move || {
        let (mut writer, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(writer.try_clone().unwrap());
        accept_hello(&mut reader, &mut writer);
        (reader, listener)
    });
    let mut image = tempfile::NamedTempFile::new().unwrap();
    image.write_all(b"GIF89a").unwrap();
    image.as_file().set_len(10 * 1024 * 1024).unwrap();

    let mut child = shim(&socket.socket, "5", &[]).spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    for frame in [
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params":
            {"name": "safehouse_send_image", "arguments": {"file": image.path()}}}),
        json!({"jsonrpc": "2.0", "id": 2, "method": "ping"}),
    ] {
        writeln!(stdin, "{frame}").unwrap();
    }
    drop(stdin);
    let output = finish(child);

    let replies: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(replies.len(), 2, "{replies:?}");
    assert_eq!(replies[0]["result"]["isError"], true, "{}", replies[0]);
    let text = replies[0]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("timed out after 5s"), "{text}");
    assert!(text.contains("the image may have posted"), "{text}");
    assert_eq!(replies[1], json!({"jsonrpc": "2.0", "id": 2, "result": {}}));

    // What the shim left behind is the start of one request and nothing else.
    let (mut reader, listener) = daemon.join().unwrap();
    let mut sent = Vec::new();
    reader.read_to_end(&mut sent).unwrap();
    assert!(
        sent.starts_with(b"{") && !sent.contains(&b'\n'),
        "{} bytes arrived",
        sent.len()
    );
    listener.set_nonblocking(true).unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

fn assert_send_not_retried(op: &'static str, args: &[&str], warning: &str) {
    let socket = Socket::new();
    let listener = UnixListener::bind(&socket.socket).unwrap();
    let daemon = thread::spawn(move || {
        let (mut writer, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(writer.try_clone().unwrap());
        accept_hello(&mut reader, &mut writer);
        assert_eq!(request(&mut reader)["op"], op);
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).unwrap();
        (rest, listener)
    });
    let stderr = times_out(&socket, args);
    assert!(stderr.contains(warning), "{stderr}");
    let (rest, listener) = daemon.join().unwrap();
    assert!(rest.is_empty());
    listener.set_nonblocking(true).unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn a_timed_out_send_is_not_retried() {
    assert_send_not_retried(
        "send",
        &["send", "--to", "*", "--body", "hi"],
        "may have been sent",
    );
}

#[test]
fn a_timed_out_image_is_not_retried() {
    let mut image = tempfile::NamedTempFile::new().unwrap();
    image.write_all(b"GIF89a").unwrap();
    assert_send_not_retried(
        "send_image",
        &["send-image", "--file", image.path().to_str().unwrap()],
        "the image may have posted. Check room history before retrying",
    );
}
