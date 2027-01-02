//! A first start that fails before it has saved a session (issue #644).
//!
//! The first start creates `<state_dir>/store` before it logs in, and writes
//! `session.json` only once the login has succeeded. A store left behind by a
//! failed login used to be refused by every later start, even after the
//! password was corrected or the homeserver came back.
//!
//! These tests run the real binary. The homeserver is a loopback stub that
//! answers the login and nothing else, which is all a start needs to reach
//! the point where its session is on disk.
//!
//! The stub has no thread of its own (issue #773). It answers on the test's
//! thread while the test waits for the daemon, so a panic in the stub fails
//! the test, and its listener closes when the test drops it.

#[path = "../src/test_support/refused.rs"]
mod refused;

use std::{
    collections::BTreeMap,
    convert::Infallible,
    fs::{self, File},
    io::ErrorKind,
    path::{Path, PathBuf},
    process::Stdio,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::Command,
};

const SAFEHOUSED: &str = env!("CARGO_BIN_EXE_safehoused");

/// Every start here ends within seconds, by exiting or by being stopped at
/// the line the test waits for. This only bounds a daemon that does neither.
const EXIT_DEADLINE: Duration = Duration::from_secs(60);

/// What the daemon prints once a first login has succeeded and its session
/// is saved.
const COLD_START: &str = "cold start, new device";

/// The stub's answer to a login it refuses.
const REFUSAL: &str = "Invalid username or password";

/// A scratch directory of the test's own, removed when the test ends.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "safehoused-first-login-{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        // `create_dir`, not `create_dir_all`: never adopt a directory an
        // earlier run left under the same name.
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// A loopback homeserver that knows two endpoints: the version list the SDK
/// asks for first, and the password login. Anything else is a 404.
///
/// It answers only while [`safehoused`] is waiting for a daemon, and stops
/// listening when it is dropped.
struct Homeserver {
    url: String,
    listener: TcpListener,
    accept_logins: bool,
    logins: usize,
}

impl Homeserver {
    /// Starts out refusing every login.
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self {
            url: format!("http://{}", listener.local_addr().unwrap()),
            listener,
            accept_logins: false,
            logins: 0,
        }
    }

    fn accept_logins(&mut self) {
        self.accept_logins = true;
    }

    /// How many login requests have arrived so far.
    fn logins(&self) -> usize {
        self.logins
    }

    /// Answer one connection after another for as long as this is polled.
    async fn serve(&mut self) -> Infallible {
        loop {
            match self.listener.accept().await {
                Ok((stream, _)) => self.answer(stream).await,
                // A connection that a daemon the test stopped left waiting,
                // and that was reset before it was accepted.
                Err(error) if error.kind() == ErrorKind::ConnectionAborted => {}
                Err(error) => panic!("accepting a connection: {error}"),
            }
        }
    }

    /// Answer the one request a connection carries, then close it: the
    /// daemon opens another for its next request, and the stub is free to
    /// accept it.
    async fn answer(&mut self, stream: TcpStream) {
        let mut stream = BufReader::new(stream);
        let mut request = String::new();
        if stream.read_line(&mut request).await.unwrap_or(0) == 0 {
            return;
        }
        let mut length = 0;
        loop {
            let mut header = String::new();
            if stream.read_line(&mut header).await.unwrap_or(0) == 0 {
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
        if stream.read_exact(&mut body).await.is_err() {
            return;
        }
        let mut request = request.split(' ');
        let (method, path) = (request.next(), request.next().unwrap_or(""));
        let (status, response) = if path.ends_with("/versions") {
            ("200 OK", r#"{"versions":["v1.11"]}"#.to_owned())
        } else if method == Some("POST") && path.ends_with("/login") {
            self.logins += 1;
            if self.accept_logins {
                (
                    "200 OK",
                    r#"{"user_id":"@safehoused:stub.test","access_token":"t","device_id":"STUB"}"#
                        .to_owned(),
                )
            } else {
                (
                    "403 Forbidden",
                    format!(r#"{{"errcode":"M_FORBIDDEN","error":"{REFUSAL}"}}"#),
                )
            }
        } else {
            (
                "404 Not Found",
                r#"{"errcode":"M_NOT_FOUND","error":"not in this stub"}"#.to_owned(),
            )
        };
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
            response.len()
        );
        // A daemon that has exited or been stopped does not read its answer.
        let _ = stream.write_all(response.as_bytes()).await;
    }
}

/// A minimal valid config pointing at `state_dir` and `homeserver`.
fn write_config(dir: &Path, state_dir: &Path, homeserver: &str) -> PathBuf {
    let path = dir.join("config.toml");
    fs::write(
        &path,
        format!(
            "homeserver = \"{homeserver}\"\n\
             username = \"safehoused\"\n\
             password = \"pw\"\n\
             state_dir = \"{}\"\n\
             store_passphrase = \"sp\"\n\
             recovery_passphrase = \"rp\"\n",
            state_dir.display()
        ),
    )
    .unwrap();
    path
}

/// How one `safehoused <config>` start ended.
struct Start {
    /// `None` if the test stopped it.
    exit_code: Option<i32>,
    stdout: String,
    stderr: String,
}

/// Run `safehoused <config>` until it exits, with `homeserver` answering
/// meanwhile. With `until`, stop it as soon as it has printed that line
/// instead: a start that gets past the login goes on to sync against a stub
/// that has nothing to sync.
async fn safehoused(
    homeserver: &mut Homeserver,
    dir: &Path,
    config: &Path,
    until: Option<&str>,
) -> Start {
    let (stdout, stderr) = (dir.join("stdout"), dir.join("stderr"));
    let printed = |path: &Path| fs::read_to_string(path).unwrap();
    let mut child = Command::new(SAFEHOUSED)
        .arg(config)
        // No SAFEHOUSED_CONFIG, and no proxy between the daemon and loopback.
        .env_clear()
        .stdin(Stdio::null())
        .stdout(File::create(&stdout).unwrap())
        .stderr(File::create(&stderr).unwrap())
        // A panic in the test or in the stub does not leave the daemon running.
        .kill_on_drop(true)
        .spawn()
        .expect("spawning safehoused");
    let started = Instant::now();
    let exited = async {
        while child.try_wait().unwrap().is_none() {
            let reached = until.is_some_and(|line| printed(&stdout).contains(line));
            if reached || started.elapsed() > EXIT_DEADLINE {
                child.start_kill().unwrap();
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        child.wait().await.unwrap().code()
    };
    let exit_code = tokio::select! {
        exit_code = exited => exit_code,
        never = homeserver.serve() => match never {},
    };
    Start {
        exit_code,
        stdout: printed(&stdout),
        stderr: printed(&stderr),
    }
}

/// Every file directly inside `dir`, by name, with its contents.
fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                fs::read(entry.path()).unwrap(),
            )
        })
        .collect()
}

#[tokio::test]
async fn a_failed_first_login_does_not_block_the_next_start() {
    let scratch = Scratch::new();
    let dir = &scratch.0;
    let state_dir = dir.join("state");
    fs::create_dir(&state_dir).unwrap();
    let store = state_dir.join("store");
    let session = state_dir.join("session.json");
    // Mail from an earlier life of this state directory. Undoing a failed
    // start means removing the store it created, not wiping the directory.
    let mailbox = state_dir.join("mailbox.sqlite3");
    fs::write(&mailbox, b"mail from before").unwrap();
    let mut homeserver = Homeserver::start().await;
    let config = write_config(dir, &state_dir, &homeserver.url);

    // A wrong password: the homeserver refuses the login.
    let start = safehoused(&mut homeserver, dir, &config, None).await;
    assert_eq!(start.exit_code, Some(1), "stderr: {}", start.stderr);
    assert!(
        start.stderr.contains(REFUSAL),
        "the start reports the homeserver's refusal: {}",
        start.stderr
    );
    assert_eq!(homeserver.logins(), 1);
    assert!(
        !store.exists(),
        "a refused first login leaves no store behind"
    );

    // The homeserver is down. The start has to get as far as trying it.
    let start = {
        let (_port, url) = refused::endpoint();
        write_config(dir, &state_dir, &url);
        safehoused(&mut homeserver, dir, &config, None).await
    };
    assert_eq!(start.exit_code, Some(1), "stderr: {}", start.stderr);
    assert!(
        !start.stderr.contains("session.json is missing"),
        "the start after a refused login is not refused for a leftover store: {}",
        start.stderr
    );
    let connection_refused = std::io::Error::from_raw_os_error(libc::ECONNREFUSED);
    assert!(
        start.stderr.contains(&connection_refused.to_string()),
        "the start should report a refused connection to the homeserver: {}",
        start.stderr
    );
    assert_eq!(
        homeserver.logins(),
        1,
        "this start was pointed at a port with no homeserver"
    );
    assert_eq!(
        files(&state_dir).into_keys().collect::<Vec<_>>(),
        ["mailbox.sqlite3", "safehoused.lock"],
        "neither failed start left a store, a session or anything else behind"
    );

    // The password is right and the homeserver is back.
    homeserver.accept_logins();
    write_config(dir, &state_dir, &homeserver.url);
    let start = safehoused(&mut homeserver, dir, &config, Some(COLD_START)).await;
    assert!(
        start.stdout.contains(COLD_START),
        "after two failed first starts the third logs in; stdout: {} stderr: {}",
        start.stdout,
        start.stderr
    );
    assert_eq!(homeserver.logins(), 2);
    assert!(session.is_file(), "the session is saved");
    assert!(store.is_dir(), "and so is the store that goes with it");
    assert_eq!(
        fs::read(&mailbox).unwrap(),
        b"mail from before",
        "the mailbox is not part of what a failed start undoes"
    );

    // The session goes missing from under a store that has had one. That
    // store may hold room keys: it is refused, as before, and left alone.
    let kept = files(&store);
    assert!(!kept.is_empty());
    fs::remove_file(&session).unwrap();
    let start = safehoused(&mut homeserver, dir, &config, None).await;
    assert_eq!(start.exit_code, Some(1), "stderr: {}", start.stderr);
    assert!(
        start.stderr.contains("session.json is missing"),
        "a store that lost its session is refused: {}",
        start.stderr
    );
    assert_eq!(homeserver.logins(), 2, "and no login is attempted");
    assert!(
        files(&store) == kept,
        "a store from an earlier start is never removed or changed"
    );
    assert!(!session.exists());
    assert_eq!(fs::read(&mailbox).unwrap(), b"mail from before");
}

#[tokio::test]
async fn a_login_whose_session_cannot_be_saved_leaves_no_store_either() {
    let scratch = Scratch::new();
    let dir = &scratch.0;
    let state_dir = dir.join("state");
    fs::create_dir(&state_dir).unwrap();
    let store = state_dir.join("store");
    let session = state_dir.join("session.json");
    // The session is written under this name first. A directory there cannot
    // be replaced, so the login goes through and its session is never saved:
    // what a disk that fills up between the two looks like.
    let in_the_way = state_dir.join("session.json.tmp");
    fs::create_dir(&in_the_way).unwrap();
    let mut homeserver = Homeserver::start().await;
    homeserver.accept_logins();
    let config = write_config(dir, &state_dir, &homeserver.url);

    let start = safehoused(&mut homeserver, dir, &config, None).await;
    assert_eq!(start.exit_code, Some(1), "stderr: {}", start.stderr);
    assert!(
        start
            .stderr
            .contains(&format!("writing {}", session.display())),
        "the start reports the session it could not save: {}",
        start.stderr
    );
    assert_eq!(homeserver.logins(), 1);
    assert!(
        !store.exists(),
        "the store of a login that saved no session is removed: {}",
        start.stderr
    );
    assert!(!session.exists());

    // With the obstacle gone, the same command is a first start again.
    fs::remove_dir(&in_the_way).unwrap();
    let start = safehoused(&mut homeserver, dir, &config, Some(COLD_START)).await;
    assert!(
        start.stdout.contains(COLD_START),
        "stdout: {} stderr: {}",
        start.stdout,
        start.stderr
    );
    assert_eq!(homeserver.logins(), 2);
    assert!(session.is_file());
    assert!(store.is_dir());
}

#[tokio::test]
async fn a_store_path_the_start_did_not_create_is_not_removed() {
    let scratch = Scratch::new();
    let dir = &scratch.0;
    let state_dir = dir.join("state");
    fs::create_dir(&state_dir).unwrap();
    // The store lives on another volume, and that volume is not mounted.
    // `Path::exists` follows the link and reports nothing there, so this
    // start is taken for a first one, and it fails: the store cannot be
    // created through the link.
    let store = state_dir.join("store");
    let elsewhere = dir.join("unmounted").join("store");
    std::os::unix::fs::symlink(&elsewhere, &store).unwrap();
    let mut homeserver = Homeserver::start().await;
    let config = write_config(dir, &state_dir, &homeserver.url);

    let start = safehoused(&mut homeserver, dir, &config, None).await;

    assert_eq!(start.exit_code, Some(1), "stderr: {}", start.stderr);
    assert_eq!(
        homeserver.logins(),
        0,
        "the start fails at the store, before any login: {}",
        start.stderr
    );
    assert_eq!(
        fs::read_link(&store).ok(),
        Some(elsewhere),
        "the operator's link is still there for when the volume is back"
    );
}
