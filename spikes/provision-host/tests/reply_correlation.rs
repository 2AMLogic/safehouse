//! Runs both modes of `provision-host` against a loopback fake homeserver.
//! Only the first reply tagged with this run's command may decide whether
//! to keep a create handoff or report a successful deactivation.
//!
//! The fixture also records the text of the command the provisioner sends,
//! so what the server would execute can be checked directly (issue #680:
//! create and deactivate must address the same account).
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
const DEACTIVATED: &str = "User @safehoused-t:example.test has been deactivated";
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
    commands: Vec<String>,
    syncs: usize,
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
            server.lock().unwrap().commands.push(sent_text(&body));
            ("200 OK", format!(r#"{{"event_id":"{OURS}"}}"#))
        } else if path.contains("/sync") {
            let mut state = server.lock().unwrap();
            state.syncs += 1;
            if !state.commands.is_empty() {
                state.syncs_after_send += 1;
            }
            // Fail every sync after the command, or deliver replies on the first one only.
            match (&state.after_send, state.syncs_after_send) {
                (AfterSend::BadGateway, 1..) => ("502 Bad Gateway", "{}".to_owned()),
                (AfterSend::DropConnection, 1..) => return,
                (AfterSend::Replies(replies), 1) => ("200 OK", sync_body(state.syncs, replies)),
                _ => ("200 OK", sync_body(state.syncs, &[])),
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

/// The message text in the body of a `/send` request.
fn sent_text(body: &[u8]) -> String {
    serde_json::from_slice::<serde_json::Value>(body)
        .expect("the provisioner sends JSON")
        .get("body")
        .and_then(|body| body.as_str())
        .expect("an m.room.message carries a body")
        .to_owned()
}

/// Configures the provisioner with a homeserver that sends `replies` in
/// order. The second item is where that homeserver records what the
/// provisioner sends.
fn provision(mode: &str, replies: &[Reply]) -> (Command, Arc<Mutex<Homeserver>>) {
    provision_with(mode, AfterSend::Replies(replies.to_vec()))
}

fn provision_with(mode: &str, after_send: AfterSend) -> (Command, Arc<Mutex<Homeserver>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = Arc::new(Mutex::new(Homeserver {
        after_send,
        commands: Vec::new(),
        syncs: 0,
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

/// The one command the provisioner sent into the admin room.
fn sent(server: &Arc<Mutex<Homeserver>>) -> String {
    let commands = &server.lock().unwrap().commands;
    assert_eq!(commands.len(), 1, "expected one command, saw {commands:?}");
    commands[0].clone()
}

fn create(password: &str, replies: &[Reply]) -> (Output, io::Result<String>) {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("pw");
    let (mut command, _) = provision("create", replies);
    let output = command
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
    // After progress messages, only the three fields read by the wrapper remain.
    let summary: Vec<_> = stdout
        .lines()
        .skip_while(|line| line.starts_with("provision-host: "))
        .collect();
    assert!(
        matches!(summary.as_slice(), ["USERNAME=safehoused-t", USER_ID, file]
            if file.starts_with("PASSWORD_FILE=")),
        "{stdout}"
    );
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
    assert_eq!(
        sent(&server),
        "!admin users create_user safehoused-t fixture-pw"
    );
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
        let (mut command, _) = provision("deactivate", &[(OURS, refusal)]);
        let output = command.env("PROVISION_NEW_USERNAME", bot).output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{output:?}");
        assert!(!stdout.contains("STATUS=deactivated"), "{stdout}");
        let warning =
            format!("the server refused to deactivate {bot:?} — the account may still be active");
        assert!(stderr.contains(&warning), "{stderr}");
    }
}

/// Runs a teardown of host `t` directly and through
/// `scripts/deprovision-host.sh`, whose `cargo` is a shim that runs the binary
/// under test. Each run has a homeserver of its own, sending `replies`.
/// Returns the entry point's name, its homeserver URL and its output.
fn teardowns(replies: &[Reply], ack_timeout_secs: &str) -> [(&'static str, String, Output); 2] {
    ["direct", "wrapped"].map(|entry| {
        let (direct, _) = provision("deactivate", replies);
        let url = direct
            .get_envs()
            .find(|(name, _)| *name == "PROVISION_HOMESERVER")
            .and_then(|(_, value)| value?.to_str())
            .unwrap()
            .to_owned();
        let mut command = if entry == "direct" {
            direct
        } else {
            let package = env!("CARGO_MANIFEST_DIR");
            let mut wrapper = Command::new("bash");
            wrapper
                .arg(format!("{package}/../../scripts/deprovision-host.sh"))
                .args(["--host", "t"])
                .env_clear()
                .env("PATH", format!("{package}/tests/shim:/usr/bin:/bin"))
                .env("PROVISION_HOST_BIN", env!("CARGO_BIN_EXE_provision-host"))
                .env("SAFEHOUSE_ADMIN_HOMESERVER", &url)
                .env("SAFEHOUSE_ADMIN_USERNAME", "admin")
                .env("SAFEHOUSE_ADMIN_PASSWORD", "admin-fixture")
                .env("SAFEHOUSE_ADMIN_ROOM", ROOM);
            wrapper
        };
        let output = command
            .env("PROVISION_ACK_TIMEOUT_SECS", ack_timeout_secs)
            .output()
            .unwrap();
        (entry, url, output)
    })
}

/// Checks what every teardown that exits zero prints, and returns its stdout
/// and the human-readable text after the structured fields.
fn teardown_summary(entry: &str, url: &str, output: &Output) -> (String, String) {
    let stdout = String::from_utf8(output.stdout.clone()).unwrap();
    assert!(output.status.success(), "{entry}: {output:?}");
    let fields = format!("\nHOMESERVER={url}\nUSERNAME=safehoused-t\nSTATUS=deactivated\n");
    let (_, summary) = stdout
        .split_once(&fields)
        .unwrap_or_else(|| panic!("{entry}: no structured fields: {stdout}"));
    assert_eq!(
        stdout.matches("member list").count(),
        1,
        "{entry}: {stdout}"
    );
    assert!(summary.contains("member list"), "{entry}: {stdout}");
    assert!(!stdout.contains("===="), "{entry}: {stdout}");
    let summary = summary.to_owned();
    (stdout, summary)
}

#[test]
fn acknowledged_teardown_is_summarized_once_at_both_entry_points() {
    for (entry, url, output) in teardowns(&[(OURS, DEACTIVATED)], "20") {
        let (stdout, summary) = teardown_summary(entry, &url, &output);
        assert!(
            summary
                .contains(r#"The server acknowledged the deactivate command for "safehoused-t"."#),
            "{entry}: {stdout}"
        );
        assert!(!stdout.contains("warning:"), "{entry}: {stdout}");
        assert!(!stdout.contains("unconfirmed"), "{entry}: {stdout}");
    }
}

#[test]
fn inconclusive_teardown_is_reported_as_unconfirmed_at_both_entry_points() {
    let missing: &[Reply] = &[("$other", DEACTIVATED)];
    let ambiguous: &[Reply] = &[(OURS, "Done.")];
    for (replies, timeout, warning) in [
        (missing, "1", "no reply observed within 1s"),
        (ambiguous, "20", r#"reply does not mention "safehoused-t""#),
    ] {
        for (entry, url, output) in teardowns(replies, timeout) {
            let (stdout, summary) = teardown_summary(entry, &url, &output);
            let warning = format!("provision-host: warning: {warning}");
            assert!(stdout.contains(&warning), "{entry}: {stdout}");
            assert!(
                summary.contains(
                    r#"The deactivate command for "safehoused-t" was sent, but deactivation is unconfirmed"#
                ),
                "{entry}: {stdout}"
            );
            assert!(summary.contains("`!admin users list`"), "{entry}: {stdout}");
            for claim in ["acknowledged", "deactivated", "credential"] {
                assert!(!summary.contains(claim), "{entry}: {stdout}");
            }
            assert!(!stdout.contains("minted credential"), "{entry}: {stdout}");
        }
    }
}

#[test]
fn refused_teardown_fails_without_a_summary_at_both_entry_points() {
    let refusal = "Command failed with error:\n```\nThe supplied username is not valid.\n```";
    for (entry, _, output) in teardowns(&[(OURS, refusal)], "20") {
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{entry}: {output:?}");
        assert!(
            stderr.contains(r#"the server refused to deactivate "safehoused-t""#),
            "{entry}: {stderr}"
        );
        for absent in ["STATUS=", "member list", "acknowledged", "unconfirmed"] {
            assert!(!stdout.contains(absent), "{entry}: {stdout}");
        }
    }
}

#[test]
fn acknowledged_deactivation_reports_success() {
    let (mut command, _) = provision("deactivate", &[("$other", DUPLICATE), (OURS, DEACTIVATED)]);
    // Tokio refuses to size a worker pool at zero, so this run also fails if
    // the provisioner goes back to starting one (issue #772).
    let output = command.env("TOKIO_WORKER_THREADS", "0").output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{output:?}");
    assert!(stdout.contains("treating as success"), "{stdout}");
    assert!(
        stdout.lines().any(|line| line == "STATUS=deactivated"),
        "{stdout}"
    );
}

/// Runs the provisioner in `mode` for the account `name` — derived from the
/// host when `None` — with `template` as its command template, and returns
/// its output and the command it sent. A create run mints `password` into a
/// handoff file in a directory of its own, removed before returning.
fn sent_command(
    mode: &str,
    name: Option<&str>,
    template: Option<&str>,
    password: &str,
    replies: &[Reply],
) -> (Output, String) {
    let (mut command, seen) = provision(mode, replies);
    let dir = tempfile::tempdir().unwrap();
    if mode == "create" {
        command
            .env("PROVISION_NEW_PASSWORD", password)
            .env("PROVISION_PASSWORD_FILE", dir.path().join("pw"));
    }
    if let Some(name) = name {
        command.env("PROVISION_NEW_USERNAME", name);
    }
    if let Some(template) = template {
        command.env("PROVISION_CREATE_CMD_TEMPLATE", template);
    }
    let output = command.output().unwrap();
    (output, sent(&seen))
}

/// #680: a `{password}` in the account name is text, not a slot. Before the
/// fix create put the password into the name and deactivate — which sends
/// none — dropped it, so the two modes addressed different accounts.
///
/// The same runs check the log line (#274, #680): create shows where the
/// password goes without carrying it; deactivate, which sends none, logs the
/// command verbatim.
#[test]
fn both_modes_address_the_same_account_whatever_the_name() {
    for name in [
        None,
        Some("fleet-bot"),
        Some("worker-{password}"),
        Some("{user}-bot"),
    ] {
        let account = name.unwrap_or("safehoused-t");
        let (output, command) =
            sent_command("create", name, None, "fixture-pw", &[(OURS, CREATED)]);
        assert!(output.status.success(), "{account}: {output:?}");
        assert_eq!(
            command,
            format!("!admin users create_user {account} fixture-pw"),
            "{account}"
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stdout.contains(&format!(
                r#"sending to !admin:example.test: "!admin users create_user {account} {{password}}""#
            )),
            "{account}: {stdout}"
        );
        assert!(
            !stdout.contains("fixture-pw"),
            "{account}: the password reached stdout: {stdout}"
        );
        assert!(
            !stderr.contains("fixture-pw"),
            "{account}: the password reached stderr: {stderr}"
        );
        let (output, command) = sent_command("deactivate", name, None, "", &[(OURS, DEACTIVATED)]);
        assert!(output.status.success(), "{account}: {output:?}");
        assert_eq!(
            command,
            format!("!admin users deactivate {account}"),
            "{account}"
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains(&format!(
                r#"sending to !admin:example.test: "!admin users deactivate {account}""#
            )),
            "{account}: {stdout}"
        );
    }
}

/// Every slot of a custom template is filled — repeated ones too — while the
/// braces the values themselves contain are sent as text (#680).
#[test]
fn every_template_slot_is_filled_and_braces_in_the_values_stay_text() {
    let (output, command) = sent_command(
        "create",
        Some("worker-{password}"),
        Some("!admin users create_user {password} {user} {password} {user}"),
        "{user}..{password}",
        &[(OURS, CREATED)],
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        command,
        "!admin users create_user {user}..{password} worker-{password} {user}..{password} \
         worker-{password}"
    );
    let (output, command) = sent_command(
        "deactivate",
        Some("worker-{password}"),
        Some("!admin users deactivate {user} {user}"),
        "",
        &[(OURS, DEACTIVATED)],
    );
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        command,
        "!admin users deactivate worker-{password} worker-{password}"
    );
}
