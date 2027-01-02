//! Exercise both public image senders against a private Unix socket.

mod common;

use std::{
    fs,
    io::{BufRead, BufReader, ErrorKind, Write},
    os::unix::net::UnixListener,
    path::{Path, PathBuf},
    process::Command,
    thread,
};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use common::{finish, shim};
use serde_json::{json, Value};
use tempfile::tempdir;

/// Seconds for each daemon call, which only a call that gets no reply waits
/// out. It is what the stalled upload in `deadline.rs` gets: an unoptimized
/// shim needs a good part of a second to write a full-size request.
const DEADLINE: &str = "5";

fn cli(socket: &Path, args: &[&str]) -> (bool, String) {
    let output = finish(shim(socket, DEADLINE, args).spawn().unwrap());
    let text = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
    (output.status.success(), text)
}

/// One tool call, after which the server must still answer a ping.
fn tool(socket: &Path, arguments: Value) -> (bool, String) {
    let mut child = shim(socket, DEADLINE, &[]).spawn().unwrap();
    let call = json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": "safehouse_send_image", "arguments": arguments}
    });
    let ping = json!({"jsonrpc": "2.0", "id": 8, "method": "ping"});
    writeln!(child.stdin.take().unwrap(), "{call}\n{ping}").unwrap();
    let output = finish(child);
    assert!(output.status.success(), "{output:?}");
    let replies: Vec<Value> = serde_json::Deserializer::from_slice(&output.stdout)
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(replies.len(), 2, "{replies:?}");
    assert_eq!(replies[0]["id"], 7);
    assert_eq!(replies[1], json!({"jsonrpc": "2.0", "id": 8, "result": {}}));
    let result = &replies[0]["result"];
    (
        !result["isError"].as_bool().unwrap(),
        result["content"][0]["text"].as_str().unwrap().into(),
    )
}

fn assert_no_connection(listener: &UnixListener) {
    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

/// A daemon for one upload. It reads the request to the end of its line and
/// only then sends `answer` as given, which need not be a whole reply. The
/// shim must send nothing more. The listener comes back with the request so
/// that a second attempt can be ruled out once the shim has exited.
fn expect_upload(socket: &Path, answer: String) -> thread::JoinHandle<(Value, UnixListener)> {
    let listener = UnixListener::bind(socket).unwrap();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
        let hello: Value = serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
        assert_eq!(hello, json!({"id":0, "op":"hello", "persona":"tester"}));
        writeln!(
            stream,
            "{}",
            json!({"id":0, "ok":true, "ops":["send_image"]})
        )
        .unwrap();
        let request = lines.next().unwrap().unwrap();
        stream.write_all(answer.as_bytes()).unwrap();
        assert!(lines.next().is_none());
        (serde_json::from_str(&request).unwrap(), listener)
    })
}

/// An image of exactly the 10 MiB that the daemon accepts. Every eight-byte
/// word in it differs, so a lost, repeated or misplaced piece shows.
fn full_size_image(dir: &Path) -> (PathBuf, Vec<u8>) {
    let mut bytes = b"GIF89a\0\0".to_vec();
    for word in 1..10 * 1024 * 1024 / 8_u64 {
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    let path = dir.join("plot.gif");
    fs::write(&path, &bytes).unwrap();
    (path, bytes)
}

#[test]
fn image_calls_round_trip_through_the_persona_handshake() {
    let dir = tempdir().unwrap();
    // Every format uses the same misleading extension.
    let image = dir.path().join("plot.txt");
    for (bytes, mime, full, accepted) in [
        (
            b"\x89PNG\r\n\x1a\n\xfb\xff".as_slice(),
            "image/png",
            true,
            true,
        ),
        (b"\xff\xd8\xff\xe0", "image/jpeg", false, true),
        (b"GIF87a\x01", "image/gif", true, true),
        (b"GIF89a\x01", "image/gif", false, true),
        (b"RIFF\x04\0\0\0WEBPVP8 ", "image/webp", false, true),
        // #597: the 12 bytes that are read for the type, alone and then with
        // one and two bytes of the rest, which end in `==` and in `=`.
        (b"RIFF\x04\0\0\0WEBP", "image/webp", true, true),
        (b"RIFF\x05\0\0\0WEBPV", "image/webp", false, true),
        (b"RIFF\x06\0\0\0WEBPVP", "image/webp", false, true),
        (b"GIF89a", "image/gif", true, false),
    ] {
        fs::write(&image, bytes).unwrap();
        for via_cli in [true, false] {
            let daemon_reply = if accepted {
                json!({"id":1, "ok":true, "room_id":"!r:x", "event_id":"$plot:x"})
            } else {
                json!({"id":1, "ok":false, "error":"send_image refuses unencrypted room !r:x"})
            };
            let socket_dir = tempdir().unwrap();
            let socket = socket_dir.path().join("daemon.sock");
            let daemon = expect_upload(&socket, format!("{daemon_reply}\n"));

            let (ok, message) = if via_cli {
                let mut flags = vec!["send-image", "--file", image.to_str().unwrap()];
                if full {
                    flags.extend([
                        "--room",
                        "#ops:x",
                        "--caption",
                        "CPU use",
                        "--to",
                        "ops",
                        "--reply-to",
                        "$q:x",
                    ]);
                }
                cli(&socket, &flags)
            } else {
                let mut args = if full {
                    json!({"room":"#ops:x", "caption":"CPU use", "to":"ops", "reply_to":"$q:x"})
                } else {
                    json!({})
                };
                args["file"] = json!(image);
                tool(&socket, args)
            };
            assert_eq!(ok, accepted, "{message}");
            assert_eq!(
                serde_json::from_str::<Value>(&message).unwrap(),
                daemon_reply
            );
            let (mut request, listener) = daemon.join().unwrap();
            assert_no_connection(&listener);
            let encoded = request
                .as_object_mut()
                .unwrap()
                .remove("image_base64")
                .unwrap();
            // The text itself, and so its padding.
            assert_eq!(encoded, STANDARD.encode(bytes));
            let mut expected =
                json!({"id":1, "op":"send_image", "content_type":mime, "filename":"plot.txt"});
            if full {
                expected["room"] = json!("#ops:x");
                expected["caption"] = json!("CPU use");
                expected["to"] = json!("ops");
                expected["reply_to"] = json!("$q:x");
            }
            assert_eq!(request, expected);
        }
    }
}

#[test]
fn invalid_arguments_and_files_open_no_connection() {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let image = dir.path().join("input.png");
    let path = image.to_str().unwrap();
    fs::write(&image, b"GIF87a").unwrap();
    for field in ["file", "room", "caption", "to", "reply_to"] {
        for invalid in [Value::Null, json!(17)] {
            let mut args = json!({"file": image});
            args[field] = invalid;
            let (ok, err) = tool(&socket, args);
            assert!(!ok && err.contains(field), "{err}");
        }
    }
    for (ok, err) in [
        tool(&socket, json!({})),
        cli(&socket, &["send-image"]),
        cli(&socket, &["send-image", "--file"]),
    ] {
        assert!(!ok && err.contains("file"), "{err}");
    }
    let check_file = |path: &str, reason: &str| {
        for (ok, err) in [
            cli(&socket, &["send-image", "--file", path]),
            tool(&socket, json!({"file": path})),
        ] {
            assert!(!ok && err.contains(reason), "{path:?}: {err}");
        }
    };
    check_file("", "file");
    check_file(dir.path().join("absent").to_str().unwrap(), "file");
    check_file(dir.path().to_str().unwrap(), "regular file");
    let pipe = dir.path().join("pipe");
    assert!(Command::new("mkfifo")
        .arg(&pipe)
        .status()
        .unwrap()
        .success());
    check_file(pipe.to_str().unwrap(), "regular file");
    let bad_name = dir.path().join("bad\\name.gif");
    fs::write(&bad_name, b"GIF87a").unwrap();
    check_file(bad_name.to_str().unwrap(), "basename");
    let long_name = dir.path().join("é".repeat(128)); // 256 UTF-8 bytes
    check_file(long_name.to_str().unwrap(), "basename");

    for bytes in [
        b"text".as_slice(),
        b"%PDF-1.7",
        b"\x89PNG\r\n\x1a",
        b"\xff\xd8",
        b"GIF89",
        b"RIFFWEBP",
        b"RIFF1234WEB",
        // #597: as many bytes as the type is read from, and more.
        b"RIFF1234WEBX",
        b"RIFF1234WAVEfmt ",
    ] {
        fs::write(&image, bytes).unwrap();
        check_file(path, "PNG");
    }
    fs::write(&image, b"").unwrap();
    check_file(path, "empty");
    // The most that is read of a file that is not an image, and one byte
    // more, which is too long whatever it starts with.
    let resize = |len: u64| {
        let file = fs::OpenOptions::new().write(true).open(&image).unwrap();
        file.set_len(len).unwrap();
    };
    resize(10 * 1024 * 1024);
    check_file(path, "PNG");
    resize(10 * 1024 * 1024 + 1);
    check_file(path, "10 MiB");
    fs::write(&image, b"GIF89a").unwrap();
    resize(10 * 1024 * 1024 + 1);
    check_file(path, "10 MiB");
    assert_no_connection(&listener);
}

#[test]
fn credential_shaped_captions_are_refused_and_masked_locally() {
    let dir = tempdir().unwrap();
    let image = dir.path().join("image");
    fs::write(&image, b"GIF89a").unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let caption = "ghp_AbCdEfGhIjKlMnOpQrStUvWxYz0123456";
    for (ok, err) in [
        cli(
            &socket,
            &[
                "send-image",
                "--file",
                image.to_str().unwrap(),
                "--caption",
                caption,
            ],
        ),
        tool(&socket, json!({"file":image, "caption":caption})),
    ] {
        assert!(
            !ok && err.contains("credential") && err.contains("ghp_…"),
            "{err}"
        );
        assert!(!err.contains(&caption[4..]));
    }
    assert_no_connection(&listener);
}

#[test]
fn firewall_refuses_image_sends_from_a_denied_directory() {
    let dir = tempdir().unwrap();
    let firewall = dir.path().join("firewall");
    fs::write(&firewall, format!("path {}\n", dir.path().display())).unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    for args in [&["send-image", "--file", "missing.png"][..], &[]] {
        let output = shim(&socket, "3", args)
            .current_dir(dir.path())
            .env("SAFEHOUSE_FIREWALL", &firewall)
            .output()
            .unwrap();
        assert!(!output.status.success());
        let err = String::from_utf8(output.stderr).unwrap();
        assert!(err.contains("invention firewall: refusing"), "{err}");
    }
    assert_no_connection(&listener);
}

/// #530: the shim gives up its copy of the image as soon as the request is
/// written, and waits for the reply with the rest of the request alone. Here a
/// daemon reads a full-size request to the end of its line before it answers
/// in each of the ways it can. The image must be whole by then, and the shim
/// must report each answer as it always has, in one attempt.
///
/// Memory is not measured here, because the figure belongs to the allocator
/// as much as to the shim: see `a_sender_awaiting_its_reply_no_longer_holds_the_image`.
fn a_full_size_image_arrives_whole_before_any_answer(via_cli: bool) {
    let dir = tempdir().unwrap();
    let (image, bytes) = full_size_image(dir.path());
    let file = image.to_str().unwrap();
    let posted = json!({"id":1, "ok":true, "room_id":"!r:x", "event_id":"$plot:x"});
    let refused = json!({"id":1, "ok":false, "error":"send_image refuses unencrypted room !r:x"});
    let pushed = json!({"event":"message", "room_id":"!r:x"});
    for (answer, reply) in [
        (format!("{posted}\n"), Some(&posted)),
        (format!("{refused}\n"), Some(&refused)),
        (format!("{pushed}\n{pushed}\n{posted}\n"), Some(&posted)),
        // A reply that stops part-way leaves the call to run out of time.
        ("{\"id\":1,\"ok\":".to_owned(), None),
    ] {
        let socket_dir = tempdir().unwrap();
        let socket = socket_dir.path().join("daemon.sock");
        let daemon = expect_upload(&socket, answer);
        let (ok, message) = if via_cli {
            cli(&socket, &["send-image", "--file", file])
        } else {
            tool(&socket, json!({"file": file}))
        };
        match reply {
            Some(reply) => {
                assert_eq!(ok, reply["ok"] == true, "{message}");
                assert_eq!(serde_json::from_str::<Value>(&message).unwrap(), *reply);
            }
            None => {
                assert!(!ok, "{message}");
                for expected in [
                    &format!("timed out after {DEADLINE}s"),
                    "the image may have posted. Check room history before retrying",
                ] {
                    assert!(message.contains(expected), "{message}");
                }
            }
        }
        let (mut request, listener) = daemon.join().unwrap();
        assert_no_connection(&listener);
        let encoded = request
            .as_object_mut()
            .unwrap()
            .remove("image_base64")
            .unwrap();
        // Not `assert_eq!`, which would print both images.
        assert!(STANDARD.decode(encoded.as_str().unwrap()).unwrap() == bytes);
        assert_eq!(
            request,
            json!({"id":1, "op":"send_image", "content_type":"image/gif", "filename":"plot.gif"})
        );
    }
}

#[test]
fn the_cli_sends_a_full_size_image_whole_before_any_answer() {
    a_full_size_image_arrives_whole_before_any_answer(true);
}

#[test]
fn the_mcp_tool_sends_a_full_size_image_whole_before_any_answer() {
    a_full_size_image_arrives_whole_before_any_answer(false);
}

/// #530: what each sender still holds once a daemon has read a full-size
/// request to the end of its line and has yet to answer, as the median
/// resident memory of seven fresh processes. They are fresh because glibc's
/// default is to return a freed buffer of this size to the system only the
/// first time, and afterwards to keep it for reuse. It is not for CI, because
/// the figure depends on the allocator and the build. Run it by hand, on
/// Linux, against a release build:
///
/// `cargo test --release -p safehouse-mcp --test send_image -- --ignored --nocapture`
#[cfg(target_os = "linux")]
#[test]
#[ignore = "a memory measurement to run by hand"]
fn a_sender_awaiting_its_reply_no_longer_holds_the_image() {
    let dir = tempdir().unwrap();
    let (image, bytes) = full_size_image(dir.path());
    let file = image.to_str().unwrap();
    let call = json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": "safehouse_send_image", "arguments": {"file": file}}
    });
    let encoded_kib = bytes.len().div_ceil(3) * 4 / 1024;
    let socket = dir.path().join("daemon.sock");
    for via_cli in [true, false] {
        let mut resident_kib: Vec<usize> = Vec::new();
        for _ in 0..7 {
            let listener = UnixListener::bind(&socket).unwrap();
            let args: &[&str] = if via_cli {
                &["send-image", "--file", file]
            } else {
                &[]
            };
            let mut child = shim(&socket, "30", args).spawn().unwrap();
            // Held open, so that the MCP server stays up after its one call.
            let mut stdin = child.stdin.take().unwrap();
            if !via_cli {
                writeln!(stdin, "{call}").unwrap();
            }
            let (mut stream, _) = listener.accept().unwrap();
            let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
            lines.next().unwrap().unwrap();
            writeln!(stream, "{}", json!({"id":0, "ok":true})).unwrap();
            let request = lines.next().unwrap().unwrap();
            assert!(request.len() > encoded_kib * 1024);
            // The line can be read before the shim is back from writing it.
            thread::sleep(std::time::Duration::from_millis(120));
            let rollup = fs::read_to_string(format!("/proc/{}/smaps_rollup", child.id())).unwrap();
            let rss = rollup.lines().find_map(|line| line.strip_prefix("Rss:"));
            resident_kib.push(
                rss.and_then(|kib| kib.trim().strip_suffix("kB"))
                    .and_then(|kib| kib.trim().parse().ok())
                    .unwrap_or_else(|| panic!("no Rss in {rollup}")),
            );
            child.kill().unwrap();
            child.wait().unwrap();
            fs::remove_file(&socket).unwrap();
        }
        resident_kib.sort_unstable();
        let median = resident_kib[resident_kib.len() / 2];
        let sender = if via_cli { "CLI" } else { "MCP" };
        println!("{sender}: {median} KiB resident, of {resident_kib:?}");
        assert!(
            median < encoded_kib,
            "{sender}: {median} KiB resident could still hold the {encoded_kib} KiB of Base64"
        );
    }
}

/// #597: the most each sender ever holds while it turns a full-size image
/// into its request, as the median peak resident memory of nine fresh
/// processes. A daemon reads `hello` and leaves it unanswered, by which point
/// the whole request is built and none of it is sent. The peak must have no
/// room for the 10 MiB file beside its Base64: the file is encoded as it is
/// read. Like the measurement above, it depends on the allocator and the
/// build, so it is not for CI. Run it by hand, on Linux, against a release
/// build:
///
/// `cargo test --release -p safehouse-mcp --test send_image -- --ignored --nocapture`
#[cfg(target_os = "linux")]
#[test]
#[ignore = "a memory measurement to run by hand"]
fn a_sender_building_its_request_never_holds_the_file_beside_its_base64() {
    let dir = tempdir().unwrap();
    let (image, bytes) = full_size_image(dir.path());
    let file = image.to_str().unwrap();
    let call = json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": "safehouse_send_image", "arguments": {"file": file}}
    });
    let file_kib = bytes.len() / 1024;
    let encoded_kib = bytes.len().div_ceil(3) * 4 / 1024;
    let socket = dir.path().join("daemon.sock");
    let mut medians = Vec::new();
    for via_cli in [true, false] {
        let mut peak_kib: Vec<usize> = Vec::new();
        for _ in 0..9 {
            let listener = UnixListener::bind(&socket).unwrap();
            let args: &[&str] = if via_cli {
                &["send-image", "--file", file]
            } else {
                &[]
            };
            let mut child = shim(&socket, "30", args).spawn().unwrap();
            // Held open, so that the MCP server stays up after its one call.
            let mut stdin = child.stdin.take().unwrap();
            if !via_cli {
                writeln!(stdin, "{call}").unwrap();
            }
            // Held open as well: a sender that loses its daemon exits.
            let (stream, _) = listener.accept().unwrap();
            let hello = BufReader::new(&stream).lines().next().unwrap().unwrap();
            assert!(hello.contains("\"hello\""), "{hello}");
            let status = fs::read_to_string(format!("/proc/{}/status", child.id())).unwrap();
            let peak = status.lines().find_map(|line| line.strip_prefix("VmHWM:"));
            peak_kib.push(
                peak.and_then(|kib| kib.trim().strip_suffix("kB"))
                    .and_then(|kib| kib.trim().parse().ok())
                    .unwrap_or_else(|| panic!("no VmHWM in {status}")),
            );
            child.kill().unwrap();
            child.wait().unwrap();
            fs::remove_file(&socket).unwrap();
        }
        peak_kib.sort_unstable();
        let median = peak_kib[peak_kib.len() / 2];
        let sender = if via_cli { "CLI" } else { "MCP" };
        println!("{sender}: {median} KiB at peak, of {peak_kib:?}");
        medians.push((sender, median));
    }
    // Both figures are printed before either can fail.
    for (sender, median) in medians {
        assert!(
            median < file_kib + encoded_kib,
            "{sender}: a peak of {median} KiB could hold the {file_kib} KiB file beside its \
             {encoded_kib} KiB of Base64"
        );
    }
}
