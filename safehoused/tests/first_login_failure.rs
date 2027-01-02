//! A first start that fails before it has saved a session (issue #644).
//!
//! The first start creates `<state_dir>/store` before it logs in, and writes
//! `session.json` only once the login has succeeded. A store left behind by a
//! failed login used to be refused by every later start, even after the
//! password was corrected or the homeserver came back.
//!
//! These tests run the real binary. The homeserver is a loopback stub that
//! answers the login and, so that a start which publishes keys is seen doing
//! it, the encryption endpoints. It asks for the password before it takes
//! cross-signing keys, as a homeserver without MSC3967 does.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde_json::{json, Value};

const SAFEHOUSED: &str = env!("CARGO_BIN_EXE_safehoused");

/// Every start here ends within seconds, by exiting or by being stopped at
/// the line the test waits for. This only bounds a daemon that does neither.
const EXIT_DEADLINE: Duration = Duration::from_secs(120);

/// What the daemon prints once a first login has succeeded and its session
/// is saved.
const COLD_START: &str = "cold start, new device";

/// What the daemon prints once its device is signed and its keys are backed up.
const CROSS_SIGNED: &str = "cross-signed; backup Enabled";

/// How many files `Account::fill_on_login` adds.
const FILLER_FILES: usize = 20_000;

/// The account the stub logs in.
const USER: &str = "@safehoused:stub.test";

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

/// A loopback homeserver with one account.
struct Homeserver {
    url: String,
    account: Arc<Account>,
}

#[derive(Default)]
struct Account {
    accept_logins: AtomicBool,
    /// Reply to the next authenticated upload without storing the keys.
    signing_reply: Mutex<Option<(&'static str, Value)>>,
    /// A store to fill with files when a login is accepted. Removing it then
    /// takes long enough for a start that is also publishing keys to be seen.
    fill_on_login: OnceLock<PathBuf>,
    /// Every request so far, as `METHOD /last/two` path segments.
    requests: Mutex<Vec<String>>,
    /// The published keys, in the shape `/keys/query` returns them.
    keys: Mutex<Value>,
}

impl Homeserver {
    /// Starts out refusing every login.
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let homeserver = Self {
            url: format!("http://{}", listener.local_addr().unwrap()),
            account: Arc::default(),
        };
        let account = Arc::clone(&homeserver.account);
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let account = Arc::clone(&account);
                thread::spawn(move || serve(stream, &account));
            }
        });
        homeserver
    }

    fn accept_logins(&self) {
        self.account.accept_logins.store(true, Ordering::SeqCst);
    }

    /// Every request that has arrived so far.
    fn requests(&self) -> Vec<String> {
        self.account.requests.lock().unwrap().clone()
    }

    /// How many login requests have arrived so far.
    fn logins(&self) -> usize {
        let requests = self.requests();
        requests.iter().filter(|r| *r == "POST v3/login").count()
    }

    fn assert_identity_published(&self) {
        let keys = self.account.keys.lock().unwrap();
        assert!(keys["master_keys"][USER].is_object());
        assert!(keys["self_signing_keys"][USER].is_object());
    }
}

impl Account {
    /// The status and body that answer one request.
    fn answer(&self, method: &str, path: &str, body: &Value) -> (&'static str, Value) {
        let path = path.split('?').next().unwrap();
        let mut segments = path.rsplitn(3, '/');
        let last = segments.next().unwrap_or("");
        let request = format!("{method} {}/{last}", segments.next().unwrap_or(""));
        self.requests.lock().unwrap().push(request.clone());
        let mut keys = self.keys.lock().unwrap();
        let answer = match request.as_str() {
            "GET client/versions" => json!({"versions": ["v1.11"]}),
            "POST v3/login" if self.accept_logins.load(Ordering::SeqCst) => {
                if let Some(store) = self.fill_on_login.get() {
                    for n in 0..FILLER_FILES {
                        File::create(store.join(format!("filler-{n}"))).unwrap();
                    }
                }
                json!({"user_id": USER, "access_token": "t", "device_id": "STUB"})
            }
            "POST v3/login" => {
                return (
                    "403 Forbidden",
                    json!({"errcode": "M_FORBIDDEN", "error": REFUSAL}),
                )
            }
            "GET v3/sync" => json!({"next_batch": "s"}),
            "POST keys/query" if keys.is_null() => json!({}),
            "POST keys/query" => keys.clone(),
            "POST keys/upload" => {
                if body["device_keys"].is_object() {
                    keys["device_keys"][USER]["STUB"] = body["device_keys"].clone();
                }
                json!({"one_time_key_counts": {"signed_curve25519": 50}})
            }
            "POST device_signing/upload" if body["auth"].is_null() => {
                return (
                    "401 Unauthorized",
                    json!({"flows": [{"stages": ["m.login.password"]}], "params": {}, "session": "signing"}),
                )
            }
            "POST device_signing/upload" => {
                let auth = &body["auth"];
                if auth["type"] != "m.login.password"
                    || auth["session"] != "signing"
                    || auth["password"] != "pw"
                {
                    return (
                        "403 Forbidden",
                        json!({"errcode": "M_FORBIDDEN", "error": REFUSAL}),
                    );
                }
                if let Some(reply) = self.signing_reply.lock().unwrap().take() {
                    return reply;
                }
                for key in ["master_key", "self_signing_key", "user_signing_key"] {
                    keys[format!("{key}s")][USER] = body[key].clone();
                }
                json!({})
            }
            "POST signatures/upload" => {
                // The daemon signs its own device; its new signature joins
                // the one the device made itself.
                let signed = &body[USER]["STUB"]["signatures"][USER];
                for (id, signature) in signed.as_object().into_iter().flatten() {
                    keys["device_keys"][USER]["STUB"]["signatures"][USER][id] = signature.clone();
                }
                json!({"failures": {}})
            }
            "POST room_keys/version" => json!({"version": "1"}),
            _ if method == "PUT" && path.contains("/account_data/") => json!({}),
            _ => {
                return (
                    "404 Not Found",
                    json!({"errcode": "M_NOT_FOUND", "error": "not in this stub"}),
                )
            }
        };
        ("200 OK", answer)
    }
}

/// Answer the requests on one connection until the client closes it.
fn serve(stream: TcpStream, account: &Account) {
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
        let mut request = request.split(' ');
        let (method, path) = (request.next().unwrap_or(""), request.next().unwrap_or(""));
        let body = serde_json::from_slice(&body).unwrap_or_default();
        let (status, response) = account.answer(method, path, &body);
        let response = response.to_string();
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

/// A homeserver URL nothing answers at: the port was bound, so it is a real
/// one, and then released.
fn unreachable_homeserver() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    format!("http://{}", listener.local_addr().unwrap())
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

/// Run `safehoused <config>` until it exits. With `until`, stop it as soon as
/// it has printed that line instead: a start that gets past the login goes on
/// to sync against a stub that has nothing to sync.
fn safehoused(dir: &Path, config: &Path, until: Option<&str>) -> Start {
    let (stdout, stderr) = (dir.join("stdout"), dir.join("stderr"));
    let printed = |path: &Path| fs::read_to_string(path).unwrap();
    let mut child = Command::new(SAFEHOUSED)
        .arg(config)
        // No SAFEHOUSED_CONFIG, and no proxy between the daemon and loopback.
        .env_clear()
        .stdin(Stdio::null())
        .stdout(File::create(&stdout).unwrap())
        .stderr(File::create(&stderr).unwrap())
        .spawn()
        .expect("spawning safehoused");
    let started = Instant::now();
    while child.try_wait().unwrap().is_none() {
        let reached = until.is_some_and(|line| printed(&stdout).contains(line));
        if reached || started.elapsed() > EXIT_DEADLINE {
            child.kill().unwrap();
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    Start {
        exit_code: child.wait().unwrap().code(),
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

#[test]
fn a_failed_first_login_does_not_block_the_next_start() {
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
    let homeserver = Homeserver::start();
    let config = write_config(dir, &state_dir, &homeserver.url);

    // A wrong password: the homeserver refuses the login.
    let start = safehoused(dir, &config, None);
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
    write_config(dir, &state_dir, &unreachable_homeserver());
    let start = safehoused(dir, &config, None);
    assert_eq!(start.exit_code, Some(1), "stderr: {}", start.stderr);
    assert!(
        !start.stderr.contains("session.json is missing"),
        "the start after a refused login is not refused for a leftover store: {}",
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
    let start = safehoused(dir, &config, Some(COLD_START));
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
    let start = safehoused(dir, &config, None);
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

#[test]
fn a_login_whose_session_cannot_be_saved_leaves_no_store_either() {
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
    let homeserver = Homeserver::start();
    homeserver.accept_logins();
    homeserver.account.fill_on_login.set(store.clone()).unwrap();
    let config = write_config(dir, &state_dir, &homeserver.url);

    let start = safehoused(dir, &config, None);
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
    assert!(
        !start.stderr.contains("could not be removed"),
        "successful cleanup must not ask for manual deletion: {}",
        start.stderr
    );
    assert!(!session.exists());
    // That store would have held the only private half of anything published,
    // and the account could never be started again (#771).
    let requests = homeserver.requests();
    assert!(
        requests
            .iter()
            .all(|r| ["GET client/versions", "POST v3/login"].contains(&r.as_str())),
        "a start that saved no session publishes no keys: {requests:?}"
    );

    // With the obstacle gone, the same command is a first start again.
    fs::remove_dir(&in_the_way).unwrap();
    let start = safehoused(dir, &config, Some(COLD_START));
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

#[test]
fn a_homeserver_that_wants_the_password_for_cross_signing_keys_gets_it() {
    let scratch = Scratch::new();
    let dir = &scratch.0;
    let state_dir = dir.join("state");
    fs::create_dir(&state_dir).unwrap();
    let homeserver = Homeserver::start();
    homeserver.accept_logins();
    let config = write_config(dir, &state_dir, &homeserver.url);

    let start = safehoused(dir, &config, Some(CROSS_SIGNED));

    assert!(
        start.stdout.contains(CROSS_SIGNED),
        "stdout: {} stderr: {} requests: {:?}",
        start.stdout,
        start.stderr,
        homeserver.requests()
    );
    homeserver.assert_identity_published();
}

#[test]
fn unpublished_cross_signing_keys_stop_boot_and_preserve_the_session() {
    let scratch = Scratch::new();
    let dir = &scratch.0;
    let state_dir = dir.join("state");
    fs::create_dir(&state_dir).unwrap();
    let homeserver = Homeserver::start();
    homeserver.accept_logins();
    let config = write_config(dir, &state_dir, &homeserver.url);

    // First reject the password retry, then acknowledge it without storing
    // the keys. Neither response makes the identity visible to other clients.
    let refusal = "Cross-signing upload refused";
    for (status, body, expected) in [
        (
            "403 Forbidden",
            json!({"errcode": "M_FORBIDDEN", "error": refusal}),
            refusal,
        ),
        (
            "200 OK",
            json!({}),
            "did not publish the cross-signing keys",
        ),
    ] {
        *homeserver.account.signing_reply.lock().unwrap() = Some((status, body));
        let start = safehoused(dir, &config, Some(CROSS_SIGNED));
        assert_eq!(start.exit_code, Some(1), "stdout: {}", start.stdout);
        assert!(start.stderr.contains(expected), "{}", start.stderr);
        assert!(!start.stdout.contains("cross-signed"));
        assert!(state_dir.join("session.json").is_file());
        assert!(state_dir.join("store").is_dir());
    }

    // The SDK already saved the keys and signed the device locally. The next
    // start must still publish the identity, using the same session.
    let retry = safehoused(dir, &config, Some(CROSS_SIGNED));
    assert!(retry.stdout.contains(CROSS_SIGNED), "{}", retry.stderr);
    assert_eq!(homeserver.logins(), 1);
    homeserver.assert_identity_published();
}

#[test]
fn a_store_path_the_start_did_not_create_is_not_removed() {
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
    let homeserver = Homeserver::start();
    let config = write_config(dir, &state_dir, &homeserver.url);

    let start = safehoused(dir, &config, None);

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
