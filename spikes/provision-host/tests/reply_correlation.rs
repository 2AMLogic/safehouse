//! Runs the real `provision-host create` against a loopback fake homeserver
//! whose admin room answers two commands: this run's and another's. Only the
//! reply tagged with this run's command may decide whether the password
//! handoff file survives, in either arrival order — and when this run's
//! command is answered twice, only the first answer does.
//!
//! The fixture is reached at a loopback address but logs the admin in as
//! `@admin:example.test`, so it also pins which server name a kept handoff's
//! `USER_ID` carries (issue #510): the login's, never the URL's.

use std::{
    convert::Infallible,
    fs,
    path::PathBuf,
    process::{Output, Stdio},
};

use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::Command,
};

const ROOM: &str = "!admin:example.test";
const OURS: &str = "$ours";
const CREATED: &str =
    "Created user with user_id: @safehoused-t:example.test and password: `fixture`";
const DUPLICATE: &str =
    "Command failed with error:\n```\nUser @safehoused-t:example.test already exists\n```";
/// The account `CREATED` names: the fleet-room invitee.
const USER_ID: &str = "USER_ID=@safehoused-t:example.test";

/// A server reply: the event it answers, and its body.
type Reply = (&'static str, &'static str);

fn sync_body(since: usize, replies: &[Reply]) -> String {
    let events: Vec<_> = replies
        .iter()
        .enumerate()
        .map(|(i, (answers, body))| {
            serde_json::json!({
                "type": "m.room.message",
                "event_id": format!("$reply{i}"),
                "sender": "@server:example.test",
                "origin_server_ts": 1,
                "content": {
                    "msgtype": "m.notice",
                    "body": body,
                    "m.relates_to": {"m.in_reply_to": {"event_id": answers}},
                },
            })
        })
        .collect();
    serde_json::json!({
        "next_batch": format!("s{}", since + 1),
        "rooms": {"join": {ROOM: {"timeline": {"events": events}}}},
    })
    .to_string()
}

/// Reads one request and returns its path, or `None` if the client left first.
async fn request_path(stream: &mut BufReader<TcpStream>) -> Option<String> {
    let mut request = String::new();
    if stream.read_line(&mut request).await.unwrap_or(0) == 0 {
        return None;
    }
    let mut length = 0;
    loop {
        let mut header = String::new();
        if stream.read_line(&mut header).await.unwrap_or(0) == 0 {
            return None;
        }
        let header = header.to_ascii_lowercase();
        if let Some(value) = header.strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
        if header == "\r\n" {
            break;
        }
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.ok()?;
    Some(request.split(' ').nth(1).unwrap_or("").to_owned())
}

/// The fake homeserver. It answers one request per connection, one connection
/// at a time, so its state is plain locals; `Connection: close` tells the
/// client not to reuse a connection this loop has already left. It runs until
/// dropped, which closes the listener.
async fn serve(listener: TcpListener, mut replies: &[Reply]) -> Infallible {
    let (mut sent, mut syncs) = (false, 0);
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let mut stream = BufReader::new(stream);
        let Some(path) = request_path(&mut stream).await else {
            continue;
        };
        let (status, response) = if path.ends_with("/versions") {
            ("200 OK", r#"{"versions":["v1.11"]}"#.to_owned())
        } else if path.contains("/login") {
            (
                "200 OK",
                r#"{"user_id":"@admin:example.test","access_token":"t","device_id":"D"}"#
                    .to_owned(),
            )
        } else if path.contains("/send/m.room.message/") {
            sent = true;
            ("200 OK", format!(r#"{{"event_id":"{OURS}"}}"#))
        } else if path.contains("/sync") {
            syncs += 1;
            // The replies go out once, on the first sync after the command.
            let due = if sent {
                std::mem::take(&mut replies)
            } else {
                &[]
            };
            ("200 OK", sync_body(syncs, due))
        } else {
            (
                "404 Not Found",
                r#"{"errcode":"M_NOT_FOUND","error":"not in this fixture"}"#.to_owned(),
            )
        };
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
            response.len()
        );
        let _ = stream.write_all(response.as_bytes()).await;
    }
}

/// Runs `create` against a homeserver that answers with `replies`, in order.
/// The homeserver lasts exactly as long as the child.
fn create(name: &str, password: &str, replies: &[Reply]) -> (Output, PathBuf) {
    let file = std::env::temp_dir().join(format!("ph-reply-{}-{name}", std::process::id()));
    let _ = fs::remove_file(&file);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let output = runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let child = Command::new(env!("CARGO_BIN_EXE_provision-host"))
            .arg("create")
            .env_clear()
            .env("PROVISION_HOMESERVER", url)
            .env("PROVISION_ADMIN_USERNAME", "admin")
            .env("PROVISION_ADMIN_PASSWORD", "admin-fixture")
            .env("PROVISION_ADMIN_ROOM", ROOM)
            .env("PROVISION_HOST", "t")
            .env("PROVISION_NEW_PASSWORD", password)
            .env("PROVISION_PASSWORD_FILE", &file)
            .env("PROVISION_ACK_TIMEOUT_SECS", "20")
            // tokio would let the child inherit stdin; `std`'s `output` never did.
            .stdin(Stdio::null())
            .output();
        tokio::select! {
            output = child => output.unwrap(),
            never = serve(listener, replies) => match never {},
        }
    });
    (output, file)
}

fn assert_kept(name: &str, password: &str, replies: &[Reply]) {
    let (output, file) = create(name, password, replies);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{output:?}");
    assert!(stdout.contains("treating as success"), "{stdout}");
    let user_ids: Vec<_> = stdout
        .lines()
        .filter(|line| line.starts_with("USER_ID="))
        .collect();
    assert_eq!(user_ids, [USER_ID], "{stdout}");
    assert_eq!(fs::read_to_string(&file).unwrap(), password);
    fs::remove_file(file).unwrap();
}

fn assert_rejected(name: &str, password: &str, replies: &[Reply]) {
    let (output, file) = create(name, password, replies);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!output.status.success(), "{output:?}");
    assert!(!stdout.contains("PASSWORD_FILE="), "{stdout}");
    assert!(!stdout.contains("USER_ID="), "{stdout}");
    assert!(!file.exists(), "a rejected handoff must be removed");
}

#[test]
fn another_commands_rejection_first_keeps_our_handoff() {
    assert_kept("a", "fixture-pw", &[("$other", DUPLICATE), (OURS, CREATED)]);
}

#[test]
fn another_commands_rejection_second_keeps_our_handoff() {
    assert_kept("b", "fixture-pw", &[(OURS, CREATED), ("$other", DUPLICATE)]);
}

#[test]
fn our_rejection_after_another_commands_success_removes_the_handoff() {
    assert_rejected("c", "fixture-pw", &[("$other", CREATED), (OURS, DUPLICATE)]);
}

#[test]
fn our_rejection_before_another_commands_success_removes_the_handoff() {
    assert_rejected("d", "fixture-pw", &[(OURS, DUPLICATE), ("$other", CREATED)]);
}

#[test]
fn our_success_before_our_rejection_keeps_the_handoff() {
    assert_kept("f", "fixture-pw", &[(OURS, CREATED), (OURS, DUPLICATE)]);
}

#[test]
fn our_rejection_before_our_success_removes_the_handoff() {
    assert_rejected("g", "fixture-pw", &[(OURS, DUPLICATE), (OURS, CREATED)]);
}

#[test]
fn a_password_overlapping_the_rejection_wording_cannot_hide_it() {
    // Unwrapped, so that no other rejection phrase can carry the verdict.
    let bare = "User @safehoused-t:example.test already exists";
    assert_rejected("e", "exists", &[(OURS, bare)]);
}
