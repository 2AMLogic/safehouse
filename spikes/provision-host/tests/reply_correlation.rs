//! Runs both modes of `provision-host` against a loopback fake homeserver.
//! Only the first reply tagged with this run's command may decide whether
//! to keep a create handoff or report a successful deactivation.
//!
//! The fixture is reached at a loopback address but logs the admin in as
//! `@admin:example.test`, so it also pins which server name a kept handoff's
//! `USER_ID` carries (issue #510): the login's, never the URL's.

use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    process::{Command, Output},
    sync::{Arc, Mutex},
    time::Duration,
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

enum AfterSend {
    Replies(Vec<Reply>),
    BadGateway,
    DropConnection,
}

struct Homeserver {
    after_send: AfterSend,
    sent: bool,
    batch: usize,
    syncs_after_send: usize,
}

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

fn serve(stream: TcpStream, server: Arc<Mutex<Homeserver>>) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut stream = stream;
    loop {
        let mut request = String::new();
        if reader.read_line(&mut request).unwrap_or(0) == 0 {
            return;
        }
        let mut length = 0;
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header).unwrap_or(0) == 0 {
                return;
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
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        let path = request.split(' ').nth(1).unwrap_or("");
        let (status, response) = if path.ends_with("/versions") {
            ("200 OK", r#"{"versions":["v1.11"]}"#.to_owned())
        } else if path.contains("/login") {
            (
                "200 OK",
                r#"{"user_id":"@admin:example.test","access_token":"t","device_id":"D"}"#
                    .to_owned(),
            )
        } else if path.contains("/send/m.room.message/") {
            server.lock().unwrap().sent = true;
            ("200 OK", format!(r#"{{"event_id":"{OURS}"}}"#))
        } else if path.contains("/sync") {
            let mut state = server.lock().unwrap();
            state.batch += 1;
            if state.sent {
                state.syncs_after_send += 1;
            }
            match &state.after_send {
                AfterSend::BadGateway if state.sent => ("502 Bad Gateway", "{}".to_owned()),
                AfterSend::DropConnection if state.sent => return,
                AfterSend::Replies(replies) if state.syncs_after_send == 1 => {
                    ("200 OK", sync_body(state.batch, replies))
                }
                _ => ("200 OK", sync_body(state.batch, &[])),
            }
        } else {
            (
                "404 Not Found",
                r#"{"errcode":"M_NOT_FOUND","error":"not in this fixture"}"#.to_owned(),
            )
        };
        let written = write!(
            stream,
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{response}",
            response.len()
        );
        if written.is_err() {
            return;
        }
    }
}

/// Configures the provisioner with a homeserver that sends `replies` in order.
fn provision(mode: &str, replies: &[Reply]) -> Command {
    provision_with(mode, AfterSend::Replies(replies.to_vec())).0
}

fn provision_with(mode: &str, after_send: AfterSend) -> (Command, Arc<Mutex<Homeserver>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = Arc::new(Mutex::new(Homeserver {
        after_send,
        sent: false,
        batch: 0,
        syncs_after_send: 0,
    }));
    let shared = Arc::clone(&server);
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let server = Arc::clone(&shared);
            std::thread::spawn(move || serve(stream, server));
        }
    });
    let mut command = Command::new(env!("CARGO_BIN_EXE_provision-host"));
    command
        .arg(mode)
        .env_clear()
        .env("PROVISION_HOMESERVER", url)
        .env("PROVISION_ADMIN_USERNAME", "admin")
        .env("PROVISION_ADMIN_PASSWORD", "admin-fixture")
        .env("PROVISION_ADMIN_ROOM", ROOM)
        .env("PROVISION_HOST", "t")
        .env("PROVISION_ACK_TIMEOUT_SECS", "20");
    (command, server)
}

fn create(password: &str, replies: &[Reply]) -> (Output, io::Result<String>) {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("pw");
    let output = provision("create", replies)
        .env("PROVISION_NEW_PASSWORD", password)
        .env("PROVISION_PASSWORD_FILE", &file)
        .output()
        .unwrap();
    // Check the handoff before dropping the directory can hide a failed removal.
    (output, fs::read_to_string(file))
}

fn assert_kept(password: &str, replies: &[Reply]) {
    let (output, handoff) = create(password, replies);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{output:?}");
    assert!(stdout.contains("treating as success"), "{stdout}");
    let user_ids: Vec<_> = stdout
        .lines()
        .filter(|line| line.starts_with("USER_ID="))
        .collect();
    assert_eq!(user_ids, [USER_ID], "{stdout}");
    assert_eq!(handoff.unwrap(), password);
}

fn assert_rejected(password: &str, replies: &[Reply]) {
    let (output, handoff) = create(password, replies);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!output.status.success(), "{output:?}");
    assert!(!stdout.contains("PASSWORD_FILE="), "{stdout}");
    assert!(!stdout.contains("USER_ID="), "{stdout}");
    assert!(
        matches!(handoff, Err(e) if e.kind() == io::ErrorKind::NotFound),
        "a rejected handoff must be removed"
    );
}

/// Bound the child itself so a regression cannot leave the test waiting
/// for the SDK's full retry budget.
async fn assert_unconfirmed_create(failure: AfterSend) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("pw");
    let (command, server) = provision_with("create", failure);
    let mut command = tokio::process::Command::from(command);
    command
        .env("PROVISION_ACK_TIMEOUT_SECS", "1")
        .env("PROVISION_NEW_PASSWORD", "fixture-pw")
        .env("PROVISION_PASSWORD_FILE", &file)
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(25), command.output())
        .await
        .expect("provision-host exceeded 25s with a 1s reply wait")
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("warning: no reply observed within 1s"),
        "{stdout}"
    );
    assert_eq!(fs::read_to_string(file).unwrap(), "fixture-pw");
    let syncs = server.lock().unwrap().syncs_after_send;
    assert!(syncs > 0, "no sync attempted after the command");
    syncs
}

#[tokio::test]
async fn repeated_502s_do_not_extend_the_reply_wait_indefinitely() {
    assert_unconfirmed_create(AfterSend::BadGateway).await;
}

#[tokio::test]
async fn dropped_connections_do_not_spin_during_the_reply_wait() {
    let syncs = assert_unconfirmed_create(AfterSend::DropConnection).await;
    assert!(syncs <= 4, "sent {syncs} syncs in a one-second wait");
}

#[test]
fn another_commands_rejection_first_keeps_our_handoff() {
    assert_kept("fixture-pw", &[("$other", DUPLICATE), (OURS, CREATED)]);
}

#[test]
fn another_commands_rejection_second_keeps_our_handoff() {
    assert_kept("fixture-pw", &[(OURS, CREATED), ("$other", DUPLICATE)]);
}

#[test]
fn our_rejection_after_another_commands_success_removes_the_handoff() {
    assert_rejected("fixture-pw", &[("$other", CREATED), (OURS, DUPLICATE)]);
}

#[test]
fn our_rejection_before_another_commands_success_removes_the_handoff() {
    assert_rejected("fixture-pw", &[(OURS, DUPLICATE), ("$other", CREATED)]);
}

#[test]
fn our_success_before_our_rejection_keeps_the_handoff() {
    assert_kept("fixture-pw", &[(OURS, CREATED), (OURS, DUPLICATE)]);
}

#[test]
fn our_rejection_before_our_success_removes_the_handoff() {
    assert_rejected("fixture-pw", &[(OURS, DUPLICATE), (OURS, CREATED)]);
}

#[test]
fn a_password_overlapping_the_rejection_wording_cannot_hide_it() {
    // Unwrapped, so that no other rejection phrase can carry the verdict.
    let bare = "User @safehoused-t:example.test already exists";
    assert_rejected("exists", &[(OURS, bare)]);
}

#[test]
fn a_create_command_that_did_not_parse_removes_the_handoff() {
    let unparsed = "error: unexpected argument 'pw' found\n\n\
                    Usage: admin users create-user <USERNAME> [PASSWORD]\n\n\
                    For more information, try '--help'.\n";
    assert_rejected("fixture pw", &[(OURS, unparsed)]);
}

#[test]
fn refused_deactivation_never_reports_success() {
    for (bot, refusal) in [
        (
            "@safehoused-t:other.test",
            "Command failed with error:\n```\n\
             User \"@safehoused-t:other.test\" does not belong to our server.\n```",
        ),
        (
            "@safehoused-t",
            "Command failed with error:\n```\nThe supplied username is not a valid username.\n```",
        ),
        // Tuwunel v1.8.2 sends its argument parser's own text, unwrapped, when
        // the command line does not parse and so never ran.
        (
            "safehoused t",
            "error: unexpected argument 't' found\n\n\
             Usage: admin users deactivate [OPTIONS] <USER_ID>\n\n\
             For more information, try '--help'.\n",
        ),
        (
            "-x",
            "error: unexpected argument '-x' found\n\n  \
             tip: to pass '-x' as a value, use '-- -x'\n\n\
             Usage: admin users deactivate [OPTIONS] <USER_ID>\n\n\
             For more information, try '--help'.\n",
        ),
        (
            "--help",
            "- Deactivate a user\n\n\
             Usage: admin users deactivate [OPTIONS] <USER_ID>\n\n\
             Options:\n  -h, --help\n          Print help (see a summary with '-h')\n",
        ),
    ] {
        let output = provision("deactivate", &[(OURS, refusal)])
            .env("PROVISION_NEW_USERNAME", bot)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{output:?}");
        assert!(!stdout.contains("STATUS=deactivated"), "{stdout}");
        let warning =
            format!("the server refused to deactivate {bot:?} — the account may still be active");
        assert!(stderr.contains(&warning), "{stderr}");
    }
}

#[test]
fn acknowledged_deactivation_reports_success() {
    let ack = "User @safehoused-t:example.test has been deactivated";
    let output = provision("deactivate", &[("$other", DUPLICATE), (OURS, ack)])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{output:?}");
    assert!(stdout.contains("treating as success"), "{stdout}");
    assert!(
        stdout.lines().any(|line| line == "STATUS=deactivated"),
        "{stdout}"
    );
}
