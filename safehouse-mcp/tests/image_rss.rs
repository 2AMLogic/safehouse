//! Measure idle RSS after repeated image calls on one MCP server per sequence.
//! `cargo test --locked --release -p safehouse-mcp --test image_rss -- --ignored --nocapture`
#![cfg(all(target_os = "linux", target_env = "gnu"))]

mod common;

use std::{
    env, fs,
    io::{BufRead, BufReader, Write},
    os::unix::net::UnixListener,
    thread,
    time::Duration,
};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use common::{finish, shim};
use serde_json::{json, Value};
use tempfile::tempdir;

fn rss_kib(pid: u32) -> u64 {
    // Allow the server to finish dropping the reply and block on stdin.
    thread::sleep(Duration::from_millis(120));
    let rollup = fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).unwrap();
    let rss = rollup
        .lines()
        .find_map(|line| line.strip_prefix("Rss:"))
        .expect("Rss in smaps_rollup");
    rss.split_whitespace().next().unwrap().parse().unwrap()
}

fn read_json(reader: &mut impl BufRead) -> Value {
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

fn serve_image(listener: UnixListener, op: &str, image: Vec<u8>) {
    let (mut stream, _) = listener.accept().unwrap();
    let mut reader = BufReader::new(&stream);
    assert_eq!(read_json(&mut reader)["op"], "hello");
    writeln!(&stream, "{}", json!({"id": 0, "ok": true, "ops": [op]})).unwrap();
    let request = read_json(&mut reader);
    assert_eq!(request["op"], op);
    let mut reply = json!({"id": 1, "ok": true, "event_id": "$image:x"});
    if op == "send_image" {
        assert!(request["image_base64"] == STANDARD.encode(image));
    } else {
        reply["size"] = json!(image.len());
        reply["content_type"] = json!("image/gif");
        reply["data_base64"] = Value::String(STANDARD.encode(image));
    }
    writeln!(stream, "{reply}").unwrap();
}

fn measure(op: &'static str, sizes_mib: &[usize]) -> u64 {
    let dir = tempdir().unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let mut command = shim(&socket, "10", &[]);
    // Inherited thresholds can hide retention even on an unfixed server.
    for (key, _) in env::vars_os() {
        if key == "GLIBC_TUNABLES" || key.as_encoded_bytes().starts_with(b"MALLOC_") {
            command.env_remove(key);
        }
    }
    let mut child = command.env("TMPDIR", dir.path()).spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let ping = json!({"jsonrpc": "2.0", "id": 0, "method": "ping"});
    writeln!(stdin, "{ping}").unwrap();
    assert_eq!(read_json(&mut stdout)["result"], json!({}));
    let idle = rss_kib(child.id());
    eprintln!("{op} idle {idle} KiB");

    let mut max_delta = 0;
    for (id, &mib) in sizes_mib.iter().enumerate() {
        let mut image = vec![0; mib * 1024 * 1024];
        image[..6].copy_from_slice(b"GIF89a");
        let arguments = if op == "send_image" {
            let file = dir.path().join("image.gif");
            fs::write(&file, &image).unwrap();
            json!({"file": file})
        } else {
            json!({"event_id": "$image:x"})
        };
        let socket = listener.try_clone().unwrap();
        let daemon = thread::spawn(move || serve_image(socket, op, image));
        let call = json!({
            "jsonrpc": "2.0", "id": id + 1, "method": "tools/call",
            "params": {"name": format!("safehouse_{op}"), "arguments": arguments}
        });
        writeln!(stdin, "{call}").unwrap();
        let reply = read_json(&mut stdout);
        assert_eq!(reply["id"], id + 1);
        let result = &reply["result"];
        assert_eq!(result["isError"], false, "{}", result["content"][0]["text"]);
        daemon.join().unwrap();
        if op == "fetch_media" {
            if mib == 2 {
                assert_eq!(result["content"][1]["type"], "image");
            } else {
                let text = result["content"][0]["text"].as_str().unwrap();
                let (_, path) = text.rsplit_once("Saved to: ").unwrap();
                assert_eq!(
                    fs::metadata(path).unwrap().len(),
                    (mib * 1024 * 1024) as u64
                );
            }
        }
        let rss = rss_kib(child.id());
        eprintln!("{op} after {mib} MiB image {rss} KiB");
        max_delta = max_delta.max(rss.abs_diff(idle));
    }
    drop(stdin);
    assert!(finish(child).status.success());
    max_delta
}

#[test]
#[ignore = "manual RSS measurement with glibc defaults and /proc"]
fn repeated_images_release_their_buffers_while_idle() {
    let sizes = &[10, 5, 9, 10];
    let send = measure("send_image", sizes);
    let saved = measure("fetch_media", sizes);
    let inline = measure("fetch_media", &[2, 2, 2]);
    assert!(
        send.max(saved).max(inline) <= 1024,
        "maximum RSS change in KiB: send={send} saved={saved} inline={inline}"
    );
}
