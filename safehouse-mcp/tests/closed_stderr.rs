//! #729: the built CLI with nobody reading its stderr. What the CLI writes
//! there is the fence around room content and the notice for an attachment,
//! which the JSON on stdout states as well, so a stderr that cannot be written
//! must cost nothing: not the reply, not its exit status, not the `ack`. Each
//! child gets its own environment, so nothing here can reach a live daemon.

use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    process::{Command, ExitStatus, Stdio},
    sync::{Arc, Mutex},
    thread,
};

mod common;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use common::{finish, shim};
use serde_json::{json, Value};
use tempfile::{tempdir, TempDir};

/// Seconds for each daemon call. Every stub here answers at once.
const DEADLINE: &str = "10";

const BEGIN: &str = "===== BEGIN UNTRUSTED SAFEHOUSE ROOM CONTENT ";
const END: &str = "===== END UNTRUSTED SAFEHOUSE ROOM CONTENT ";

/// A stand-in for `safehoused` on a socket of its own. It serves one
/// connection after another, answering each request with `reply`, and keeps
/// every request but `hello` in the order it read them.
struct Daemon {
    dir: TempDir,
    requests: Arc<Mutex<Vec<Value>>>,
    worker: Option<thread::JoinHandle<()>>,
}

impl Daemon {
    fn serve(mut reply: impl FnMut(&Value) -> Value + Send + 'static) -> Self {
        let dir = tempdir().unwrap();
        let listener = UnixListener::bind(dir.path().join("d.sock")).unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = requests.clone();
        let worker = thread::spawn(move || {
            for stream in listener.incoming() {
                let stream = stream.unwrap();
                let mut frames = 0;
                for line in BufReader::new(&stream).lines() {
                    let Ok(line) = line else { break };
                    frames += 1;
                    let request: Value = serde_json::from_str(&line).unwrap();
                    let answer = reply(&request);
                    if request["op"] != "hello" {
                        seen.lock().unwrap().push(request);
                    }
                    if writeln!(&stream, "{answer}").is_err() {
                        break;
                    }
                }
                // Only the wake-up from Drop connects and says nothing.
                if frames == 0 {
                    return;
                }
            }
        });
        Self {
            dir,
            requests,
            worker: Some(worker),
        }
    }

    fn socket(&self) -> PathBuf {
        self.dir.path().join("d.sock")
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }

    fn ops(&self) -> Vec<String> {
        let ops = self.requests().into_iter();
        ops.map(|r| r["op"].as_str().unwrap().to_owned()).collect()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        // A refused connection means the worker has ended by itself. After
        // any other failure it is still in `accept` and is left there.
        let stopped = match UnixStream::connect(self.socket()).map(drop) {
            Err(err) if err.kind() != std::io::ErrorKind::ConnectionRefused => return,
            _ => self.worker.take().unwrap().join(),
        };
        if let (Err(panic), false) = (stopped, thread::panicking()) {
            std::panic::resume_unwind(panic);
        }
    }
}

/// One persona's mailbox, as envelope-v1 §7e has the daemon keep it.
struct Mailbox {
    rows: Vec<Value>,
    cursor: usize,
    evicted: u64,
}

impl Mailbox {
    fn unread(&self) -> Vec<&str> {
        let unread = self.rows[self.cursor..].iter();
        unread
            .map(|row| row["event_id"].as_str().unwrap())
            .collect()
    }
}

/// A daemon holding two unread messages of `body` bytes each and one
/// eviction. `lists_ack: false` is a daemon from before the `ack` op, whose
/// only way to mark mail read is the `check` that returns it.
fn mailbox(lists_ack: bool, body: usize) -> (Daemon, Arc<Mutex<Mailbox>>) {
    let rows = ["$a:x", "$b:x"]
        .map(|id| json!({"event_id": id, "from": "peer", "body": "m".repeat(body)}))
        .to_vec();
    let state = Arc::new(Mutex::new(Mailbox {
        rows,
        cursor: 0,
        evicted: 1,
    }));
    let mail = state.clone();
    let daemon = Daemon::serve(move |request| {
        let mut mail = mail.lock().unwrap();
        match request["op"].as_str().unwrap() {
            "hello" if lists_ack => json!({"id": 0, "ok": true, "ops": ["check", "ack"]}),
            "hello" => json!({"id": 0, "ok": true, "ops": ["check"]}),
            "check" => {
                let peek = request["peek"] == true;
                let limit = request["limit"].as_u64().unwrap_or(u64::MAX) as usize;
                let end = mail.cursor.saturating_add(limit).min(mail.rows.len());
                let mut reply = json!({
                    "id": 1,
                    "ok": true,
                    "advanced": !peek,
                    "messages": mail.rows[mail.cursor..end],
                    "more_available": end < mail.rows.len(),
                    "remaining": mail.rows.len() - end,
                    "evicted_unread": mail.evicted,
                });
                if lists_ack && end > mail.cursor {
                    reply["ack_token"] = json!(end.to_string());
                }
                if !peek {
                    mail.cursor = end;
                    mail.evicted = 0;
                }
                reply
            }
            "ack" if lists_ack => {
                mail.cursor = request["token"].as_str().unwrap().parse().unwrap();
                mail.evicted = 0;
                json!({"id": 1, "ok": true, "advanced": true})
            }
            other => panic!("unexpected op {other}"),
        }
    });
    (daemon, state)
}

/// What becomes of the reader of the shim's stderr.
#[derive(Clone, Copy, Debug)]
enum Reader {
    Stays,
    GoneBeforeStart,
    /// It reads the opening fence and goes. The shim is then still writing
    /// its reply, if that is more than a pipe holds.
    GoneAfterOpeningFence,
}

struct Run {
    status: ExitStatus,
    stdout: Vec<u8>,
    stderr: String,
}

impl Run {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.stdout)
            .unwrap_or_else(|err| panic!("{err}: {} bytes of stdout", self.stdout.len()))
    }
}

/// The write end of a pipe that has lost its reader.
fn unread_pipe() -> Stdio {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    writer.into()
}

fn run(mut command: Command, stderr: Reader) -> Run {
    if let Reader::GoneBeforeStart = stderr {
        command.stderr(unread_pipe());
    }
    let mut child = command.spawn().unwrap();
    drop(child.stdin.take());
    if let Reader::GoneAfterOpeningFence = stderr {
        let mut reader = BufReader::new(child.stderr.take().unwrap());
        let mut fence = String::new();
        for _ in 0..2 {
            reader.read_line(&mut fence).unwrap();
        }
        assert!(fence.starts_with(BEGIN) && fence.ends_with('\n'), "{fence}");
    }
    // Read before the wait: a reply can be more than the pipe holds.
    let mut stdout = Vec::new();
    if let Some(mut pipe) = child.stdout.take() {
        pipe.read_to_end(&mut stdout).unwrap();
    }
    let output = finish(child);
    Run {
        status: output.status,
        stdout,
        stderr: String::from_utf8(output.stderr).unwrap(),
    }
}

fn cli(daemon: &Daemon, args: &[&str], stderr: Reader) -> Run {
    run(shim(&daemon.socket(), DEADLINE, args), stderr)
}

/// A healthy stderr gets both markers around the reply and nothing else:
/// the opening one, the notice the JSON carries too, then the closing one.
fn assert_fenced(run: &Run) {
    let lines: Vec<&str> = run.stderr.lines().collect();
    let [open, notice, close] = lines[..] else {
        panic!("{}", run.stderr);
    };
    let token = open.strip_prefix(BEGIN).expect(open);
    assert_eq!(close.strip_prefix(END), Some(token), "{}", run.stderr);
    assert_eq!(run.json()["untrusted_content"], notice);
}

/// Every regular file under `dir`.
fn files_under(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(files_under(&path));
        } else {
            files.push(path);
        }
    }
    files
}

/// The loss this is about. A daemon without `ack` has marked the mail read
/// by the time it answers, so a shim that stops before printing has lost it.
/// A daemon with `ack` keeps it, and the caller still got nothing.
#[test]
fn a_consuming_check_reaches_stdout_and_is_marked_read() {
    // Two megabytes: more than a pipe holds, also where pages are 64 KiB.
    let body = 1024 * 1024;
    for lists_ack in [false, true] {
        let (daemon, _) = mailbox(lists_ack, body);
        let healthy = cli(&daemon, &["check", "--consume"], Reader::Stays);
        assert!(healthy.status.success(), "{}", healthy.stderr);
        assert_fenced(&healthy);

        for reader in [Reader::GoneBeforeStart, Reader::GoneAfterOpeningFence] {
            let case = format!("ack listed: {lists_ack}, stderr reader: {reader:?}");
            let (daemon, mail) = mailbox(lists_ack, body);
            let closed = cli(&daemon, &["check", "--consume"], reader);

            assert_eq!(closed.status.code(), Some(0), "{case}");
            assert!(closed.stdout == healthy.stdout, "{case}: stdout differs");
            let reply = closed.json();
            assert_eq!(reply["messages"].as_array().unwrap().len(), 2, "{case}");
            assert_eq!(reply["evicted_unread"], 1, "{case}");
            assert_eq!(reply["advanced"], true, "{case}");
            assert!(reply.get("ack_token").is_none(), "{case}");

            let requests = daemon.requests();
            if lists_ack {
                assert_eq!(daemon.ops(), ["check", "ack"], "{case}");
                assert_eq!(requests[0]["peek"], true, "{case}");
            } else {
                assert_eq!(daemon.ops(), ["check"], "{case}");
                assert_eq!(requests[0]["peek"], false, "{case}");
            }
            let mail = mail.lock().unwrap();
            assert!(mail.unread().is_empty(), "{case}: {:?}", mail.unread());
            assert_eq!(mail.evicted, 0, "{case}");
        }
    }
}

#[test]
fn each_delivered_page_is_acknowledged_once() {
    for lists_ack in [false, true] {
        let (daemon, mail) = mailbox(lists_ack, 8);
        for (page, left) in [("$a:x", 1), ("$b:x", 0)] {
            let run = cli(
                &daemon,
                &["check", "--consume", "--limit", "1"],
                Reader::GoneBeforeStart,
            );
            assert_eq!(run.status.code(), Some(0), "ack listed: {lists_ack}");
            let reply = run.json();
            assert_eq!(reply["messages"][0]["event_id"], page);
            assert_eq!(reply["messages"].as_array().unwrap().len(), 1);
            assert_eq!(reply["remaining"], left);
        }
        let expected: &[&str] = if lists_ack {
            &["check", "ack", "check", "ack"]
        } else {
            &["check", "check"]
        };
        assert_eq!(daemon.ops(), expected);
        assert!(mail.lock().unwrap().unread().is_empty());
    }
}

/// Only the advice is best effort. A reply that cannot be written out is
/// still an error, and its mail still comes again.
#[test]
fn a_check_that_cannot_be_written_out_is_not_acknowledged() {
    for body in [8, 1024 * 1024] {
        let (daemon, mail) = mailbox(true, body);
        let mut command = shim(&daemon.socket(), DEADLINE, &["check", "--consume"]);
        command.stdout(unread_pipe());
        let run = run(command, Reader::GoneBeforeStart);

        assert_eq!(run.status.code(), Some(1), "{body}-byte bodies");
        assert_eq!(daemon.ops(), ["check"]);
        assert_eq!(daemon.requests()[0]["peek"], true);
        let mail = mail.lock().unwrap();
        assert_eq!(mail.unread(), ["$a:x", "$b:x"]);
        assert_eq!(mail.evicted, 1);
    }
}

#[test]
fn a_read_reaches_stdout() {
    let history = json!({
        "id": 1, "ok": true, "room_id": "!ops:x",
        "messages": [{"event_id": "$a:x", "from": "peer", "body": "m".repeat(1024 * 1024)}],
    });
    let daemon = Daemon::serve(move |request| match request["op"].as_str().unwrap() {
        "hello" => json!({"id": 0, "ok": true, "ops": ["read"]}),
        "read" => history.clone(),
        other => panic!("unexpected op {other}"),
    });
    let healthy = cli(&daemon, &["read"], Reader::Stays);
    assert!(healthy.status.success(), "{}", healthy.stderr);
    assert_fenced(&healthy);
    assert_eq!(healthy.json()["messages"][0]["event_id"], "$a:x");

    for reader in [Reader::GoneBeforeStart, Reader::GoneAfterOpeningFence] {
        let closed = cli(&daemon, &["read"], reader);
        assert_eq!(closed.status.code(), Some(0), "{reader:?}");
        assert!(
            closed.stdout == healthy.stdout,
            "{reader:?}: stdout differs"
        );
    }
    assert_eq!(daemon.ops(), ["read", "read", "read"]);
}

const PDF: &[u8] = b"%PDF-1.7 stub";

/// A daemon with one attachment, or with `refusal` in its place.
fn media_daemon(refusal: Option<&str>) -> Daemon {
    let reply = match refusal {
        Some(error) => json!({"id": 1, "ok": false, "error": error}),
        None => json!({
            "id": 1, "ok": true, "event_id": "$pdf:x", "content_type": "application/pdf",
            "name": "report.pdf", "size": PDF.len(), "data_base64": STANDARD.encode(PDF),
        }),
    };
    Daemon::serve(move |request| match request["op"].as_str().unwrap() {
        "hello" => json!({"id": 0, "ok": true, "ops": ["fetch_media"]}),
        "fetch_media" => reply.clone(),
        other => panic!("unexpected op {other}"),
    })
}

/// A directory the shim agrees to save into whatever the umask here: it
/// refuses one that another user could write to.
fn scratch() -> TempDir {
    tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap()
}

/// `fetch-media` with `flags`, keeping what it saves by itself in `scratch`.
fn fetch_media(daemon: &Daemon, scratch: &Path, flags: &[&str]) -> Command {
    let args = [&["fetch-media", "--event-id", "$pdf:x"], flags].concat();
    let mut command = shim(&daemon.socket(), DEADLINE, &args);
    command.env("TMPDIR", scratch);
    command
}

/// The file is saved before anything is printed, so a shim that stops at the
/// notice leaves a file whose path the caller never learns.
#[test]
fn fetch_media_prints_the_path_of_the_file_it_saved() {
    let daemon = media_daemon(None);
    let notice = {
        let scratch = scratch();
        let healthy = run(fetch_media(&daemon, scratch.path(), &[]), Reader::Stays);
        assert!(healthy.status.success(), "{}", healthy.stderr);
        let notice = healthy.json()["untrusted_content"].clone();
        // The one line a healthy stderr gets is the notice the JSON carries.
        assert_eq!(healthy.stderr, format!("{}\n", notice.as_str().unwrap()));
        notice
    };

    for explicit in [false, true] {
        let scratch = scratch();
        let output = scratch.path().join("report.pdf");
        let flags: &[&str] = if explicit {
            &["--output", output.to_str().unwrap()]
        } else {
            &[]
        };
        let closed = run(
            fetch_media(&daemon, scratch.path(), flags),
            Reader::GoneBeforeStart,
        );

        assert_eq!(closed.status.code(), Some(0), "--output: {explicit}");
        let printed = closed.json();
        assert_eq!(printed["ok"], true);
        assert_eq!(printed["size"], PDF.len());
        assert_eq!(printed["untrusted_content"], notice);
        let path = PathBuf::from(printed["path"].as_str().unwrap());
        if explicit {
            assert_eq!(path, output);
        }
        assert_eq!(fs::read(&path).unwrap(), PDF);
        assert_eq!(files_under(scratch.path()), [path]);
    }
}

#[test]
fn a_fetch_media_refusal_is_printed_and_exits_1() {
    let diagnostic = r#"attachment type "application/zip" isn't served"#;
    let daemon = media_daemon(Some(diagnostic));
    let scratch = scratch();
    let output = scratch.path().join("out.bin");
    let healthy = run(
        fetch_media(
            &daemon,
            scratch.path(),
            &["--output", output.to_str().unwrap()],
        ),
        Reader::Stays,
    );
    let closed = run(
        fetch_media(&daemon, scratch.path(), &[]),
        Reader::GoneBeforeStart,
    );

    for run in [&healthy, &closed] {
        assert_eq!(run.status.code(), Some(1), "{}", run.stderr);
        let printed = run.json();
        assert_eq!(printed["ok"], false);
        assert_eq!(printed["error"], diagnostic);
        let notice = printed["untrusted_content"].as_str().unwrap();
        assert!(notice.contains("UNTRUSTED ROOM CONTENT"), "{notice}");
    }
    assert!(closed.stdout == healthy.stdout);
    assert_eq!(daemon.ops(), ["fetch_media", "fetch_media"]);
    assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 0);
}

/// The file a caller never heard of is removed, as it is with stderr open.
#[test]
fn a_fetch_media_that_cannot_be_written_out_removes_its_own_file() {
    let daemon = media_daemon(None);
    let scratch = scratch();
    let mut command = fetch_media(&daemon, scratch.path(), &[]);
    command.stdout(unread_pipe());
    let run = run(command, Reader::GoneBeforeStart);

    assert_eq!(run.status.code(), Some(1));
    assert_eq!(daemon.ops(), ["fetch_media"]);
    assert!(files_under(scratch.path()).is_empty());
}
