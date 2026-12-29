//! Exercise both public image senders against a private Unix socket.

mod common;

use std::{
    fs,
    io::{BufRead, BufReader, ErrorKind, Write},
    os::unix::net::UnixListener,
    path::Path,
    process::Command,
    thread,
};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use common::{finish, shim};
use serde_json::{json, Value};
use tempfile::tempdir;

fn cli(socket: &Path, args: &[&str]) -> (bool, String) {
    let output = finish(shim(socket, "3", args).spawn().unwrap());
    let text = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
    (output.status.success(), text)
}

fn tool(socket: &Path, arguments: Value) -> (bool, String) {
    let mut child = shim(socket, "3", &[]).spawn().unwrap();
    let call = json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": "safehouse_send_image", "arguments": arguments}
    });
    writeln!(child.stdin.take().unwrap(), "{call}").unwrap();
    let output = finish(child);
    assert!(output.status.success(), "{output:?}");
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reply["id"], 7);
    let result = &reply["result"];
    (
        !result["isError"].as_bool().unwrap(),
        result["content"][0]["text"].as_str().unwrap().into(),
    )
}

fn assert_no_connection(listener: &UnixListener) {
    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

fn expect_upload(socket: &Path, reply: Value) -> thread::JoinHandle<Value> {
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
        let request: Value = serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
        writeln!(stream, "{reply}").unwrap();
        assert!(lines.next().is_none());
        assert_no_connection(&listener);
        request
    })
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
            let daemon = expect_upload(&socket, daemon_reply.clone());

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
            let mut request = daemon.join().unwrap();
            let encoded = request
                .as_object_mut()
                .unwrap()
                .remove("image_base64")
                .unwrap();
            assert_eq!(STANDARD.decode(encoded.as_str().unwrap()).unwrap(), bytes);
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
    ] {
        fs::write(&image, bytes).unwrap();
        check_file(path, "PNG");
    }
    fs::write(&image, b"").unwrap();
    check_file(path, "empty");
    fs::File::create(&image)
        .unwrap()
        .set_len(10 * 1024 * 1024 + 1)
        .unwrap();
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
