//! The single-process guard on `state_dir`, seen from outside the binary
//! (issue #309): a `safehoused <config>` started against a state directory
//! another process holds exits non-zero before it touches the store, the
//! session, the mailbox, the socket or the homeserver.
//!
//! The test process plays the running daemon: it holds the same `flock` on
//! `<state_dir>/safehoused.lock` that a live `safehoused` does. No homeserver
//! is needed, because a refused start never reaches one — which is the point.

use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::ErrorKind,
    net::TcpListener,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};

const SAFEHOUSED: &str = env!("CARGO_BIN_EXE_safehoused");

/// A daemon that gets past the lock would go on to wait on a homeserver that
/// never answers. A refused start exits in milliseconds; this only bounds the
/// failure case.
const EXIT_DEADLINE: Duration = Duration::from_secs(60);

/// A unique scratch directory under the OS temp dir (no `tempfile`
/// dependency, as in `src/test_support.rs`).
fn tempdir() -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "safehoused-state-dir-lock-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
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

/// Hold the state directory the way a running `safehoused` does.
fn hold(state_dir: &Path) -> File {
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(state_dir.join("safehoused.lock"))
        .unwrap();
    file.try_lock()
        .expect("the test takes the lock no daemon holds yet");
    file
}

/// Run a safehoused command to completion, killing it at [`EXIT_DEADLINE`].
fn run(command: &mut Command) -> Output {
    let mut child = command
        .env_remove("SAFEHOUSED_CONFIG")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawning safehoused");
    let started = Instant::now();
    while child.try_wait().unwrap().is_none() {
        if started.elapsed() > EXIT_DEADLINE {
            child.kill().unwrap();
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    child.wait_with_output().unwrap()
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

/// Every entry directly inside `dir`, by file name.
fn entries(dir: &Path) -> BTreeSet<String> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

#[test]
fn a_start_against_a_held_state_dir_exits_before_touching_anything() {
    let dir = tempdir();
    let state_dir = dir.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o775)).unwrap();
    // What the running daemon has at the default socket path. A second start
    // used to unlink it and bind its own listener there.
    let socket = state_dir.join("safehoused.sock");
    fs::write(&socket, b"the running daemon's socket").unwrap();
    // A session from an older daemon. Only the lock holder may tighten it.
    let session = state_dir.join("session.json");
    fs::write(&session, b"existing session").unwrap();
    fs::set_permissions(&session, fs::Permissions::from_mode(0o664)).unwrap();
    // Stands in for the homeserver: any connection at all is a failure.
    let homeserver = TcpListener::bind("127.0.0.1:0").unwrap();
    homeserver.set_nonblocking(true).unwrap();
    let config = write_config(
        &dir,
        &state_dir,
        &format!("http://{}", homeserver.local_addr().unwrap()),
    );

    let held = hold(&state_dir);
    let mut daemon = Command::new(SAFEHOUSED);
    daemon.arg(&config);
    let out = run(&mut daemon);
    let stderr = String::from_utf8_lossy(&out.stderr);

    assert!(
        !out.status.success(),
        "a second start must exit non-zero; stderr: {stderr}"
    );
    assert_eq!(
        out.status.code(),
        Some(1),
        "it exits on its own (not killed at the deadline); stderr: {stderr}"
    );
    assert!(
        stderr.contains(&state_dir.display().to_string()) && stderr.contains("already in use"),
        "the refusal names the state directory: {stderr}"
    );
    assert_eq!(
        homeserver.accept().map(|_| ()).map_err(|err| err.kind()),
        Err(ErrorKind::WouldBlock),
        "a refused start never contacts the homeserver"
    );
    assert_eq!(
        fs::read(&socket).unwrap(),
        b"the running daemon's socket",
        "the running daemon's socket path is untouched"
    );
    assert_eq!(
        entries(&state_dir),
        BTreeSet::from([
            "safehoused.lock".to_owned(),
            "safehoused.sock".to_owned(),
            "session.json".to_owned(),
        ]),
        "no store or mailbox is created"
    );

    assert_eq!(mode(&state_dir), 0o775);
    assert_eq!(fs::read(&session).unwrap(), b"existing session");
    assert_eq!(mode(&session), 0o664);

    // Control: with the holder gone, the same command is no longer refused.
    // It gets as far as `boot`, which stops at a store with no session.json —
    // a failure that involves no homeserver either, so the test stays offline.
    drop(held);
    fs::remove_file(&session).unwrap();
    fs::create_dir(state_dir.join("store")).unwrap();
    let out = run(&mut daemon);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !stderr.contains("already in use") && stderr.contains("session.json is missing"),
        "once the holder exits, a start gets past the lock: {stderr}"
    );

    assert_eq!(mode(&state_dir), 0o700);

    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn print_config_and_schema_version_take_no_lock() {
    let dir = tempdir();
    let state_dir = dir.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let config = write_config(&dir, &state_dir, "http://127.0.0.1:1");
    let _held = hold(&state_dir);

    // Both are meant to be run next to a live daemon: the installer asks a
    // fresh binary for its schema version, and --print-config is how an
    // operator looks at a running host's config.
    // Tokio rejects zero workers at startup. Only the query subprocesses
    // get this setting so they fail if they start the daemon's runtime.
    let query = |args: &[&str]| {
        run(Command::new(SAFEHOUSED)
            .env("TOKIO_WORKER_THREADS", "0")
            .args(args))
    };
    let out = query(&["--schema-version"]);
    assert!(
        out.status.success(),
        "--schema-version: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = query(&["--print-config", config.to_str().unwrap()]);
    assert!(
        out.status.success(),
        "--print-config: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("state_dir"));

    // And neither leaves a lock file behind in a directory no daemon has
    // started in yet.
    let fresh = dir.join("fresh");
    let config = write_config(&dir, &fresh, "http://127.0.0.1:1");
    let out = query(&["--print-config", config.to_str().unwrap()]);
    assert!(out.status.success());
    assert!(!fresh.exists(), "--print-config creates no state directory");

    fs::remove_dir_all(&dir).unwrap();
}
