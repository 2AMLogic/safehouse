//! The single-process guard on `state_dir`, seen from outside the binary
//! (issue #309): a `safehoused <config>` started against a state directory
//! another process holds exits non-zero before it touches the store, the
//! session, the mailbox, the socket or the homeserver.
//!
//! The test process plays the running daemon: it holds the same `flock` on
//! `<state_dir>/safehoused.lock` that a live `safehoused` does. No homeserver
//! is needed, because a refused start never reaches one — which is the point.
//!
//! The modes that are meant to run beside a live daemon are checked here too,
//! with the lock held: `--schema-version`, `--print-config` and
//! `--check-schema` (issue #473). For the last, a refused start doubles as the
//! reference: it gets exactly as far as the schema comparison the check shares.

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
    write_config_with(dir, state_dir, homeserver, "password = \"pw\"\n")
}

/// [`write_config`] with `extra` lines in place of the literal password.
fn write_config_with(dir: &Path, state_dir: &Path, homeserver: &str, extra: &str) -> PathBuf {
    let path = dir.join("config.toml");
    fs::write(
        &path,
        format!(
            "homeserver = \"{homeserver}\"\n\
             username = \"safehoused\"\n\
             state_dir = \"{}\"\n\
             store_passphrase = \"sp\"\n\
             recovery_passphrase = \"rp\"\n\
             {extra}",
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

/// Run `safehoused <args>` to completion, killing it at [`EXIT_DEADLINE`].
fn safehoused(args: &[&str]) -> Output {
    let mut child = Command::new(SAFEHOUSED)
        .args(args)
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

/// The advisory warning lines in a daemon's stderr.
fn warnings(stderr: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(stderr)
        .lines()
        .filter(|line| line.starts_with("safehoused: warning:"))
        .map(str::to_owned)
        .collect()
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
    let out = safehoused(&[config.to_str().unwrap()]);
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
    let out = safehoused(&[config.to_str().unwrap()]);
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
    // operator looks at a running host's config. (--check-schema, the third
    // such mode, has its own test below.)
    let out = safehoused(&["--schema-version"]);
    assert!(
        out.status.success(),
        "--schema-version: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = safehoused(&["--print-config", config.to_str().unwrap()]);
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
    let out = safehoused(&["--print-config", config.to_str().unwrap()]);
    assert!(out.status.success());
    assert!(!fresh.exists(), "--print-config creates no state directory");

    fs::remove_dir_all(&dir).unwrap();
}

/// `--check-schema` (issue #473) is how `scripts/install.sh` judges an existing
/// config, so its verdict has to be the boot's, on any valid TOML spelling —
/// and it has to be safe to run beside the live daemon whose config it reads.
#[test]
fn check_schema_gives_the_boot_verdict_and_stops_there() {
    let dir = tempdir();
    let state_dir = dir.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    // Stands in for the homeserver: any connection at all is a failure.
    let homeserver = TcpListener::bind("127.0.0.1:0").unwrap();
    homeserver.set_nonblocking(true).unwrap();
    let homeserver_url = format!("http://{}", homeserver.local_addr().unwrap());
    // A running daemon holds the directory for the whole test.
    let _held = hold(&state_dir);

    let out = safehoused(&["--schema-version"]);
    let current: u32 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap();
    let behind = current - 1;
    let newer = current + 1;
    // One directory per config, so each file is written exactly once.
    let case_dir = |name: &str| {
        let case = dir.join(name);
        fs::create_dir(&case).unwrap();
        case
    };

    // (the schema_version line as written, the version it means)
    let spellings = [
        // A number in a trailing comment is not the value. The installer's
        // grep read this one as "6 2026" and called the config current.
        (format!("schema_version = {behind} # from 2026\n"), behind),
        // Leading whitespace does not hide the key. The installer's grep
        // read this one as absent and warned about version 0.
        (format!("  schema_version = {current}\n"), current),
        // Absent is 0: every config older than the versioning scheme.
        (String::new(), 0),
        (format!("schema_version = {current}\n"), current),
        (format!("schema_version={behind}\n"), behind),
        (format!("\"schema_version\" = 0x{current:x}\n"), current),
        (format!("schema_version = {newer} # was {behind}\n"), newer),
    ];
    for (index, (line, version)) in spellings.into_iter().enumerate() {
        let config = write_config_with(
            &case_dir(&format!("spelling-{index}")),
            &state_dir,
            &homeserver_url,
            &format!("password = \"pw\"\n{line}"),
        );
        let written = fs::read(&config).unwrap();
        let path = config.to_str().unwrap();

        let check = safehoused(&["--check-schema", path]);
        let stdout = String::from_utf8_lossy(&check.stdout);
        let stderr = String::from_utf8_lossy(&check.stderr);
        assert!(
            check.status.success(),
            "{line:?}: the schema version is advisory, so the check succeeds: {stderr}"
        );
        if version < current {
            assert_eq!(stderr.lines().count(), 1, "{line:?}: one warning: {stderr}");
            assert!(
                stderr.contains(&format!(
                    "warning: config schema_version={version} is behind current {current}"
                )),
                "{line:?}: {stderr}"
            );
            assert_eq!(stdout, "", "{line:?}: a warning is the whole report");
        } else {
            assert_eq!(stderr, "", "{line:?}: nothing to warn about");
            let report = if version == current {
                format!("safehoused: config schema_version={current} is current\n")
            } else {
                format!(
                    "safehoused: config schema_version={version} is newer than this \
                     binary's {current}\n"
                )
            };
            assert_eq!(stdout, report, "{line:?}");
        }

        // The same file through a real start. It is refused at the held
        // lock, which comes after the schema comparison — so its warning is
        // there to compare, and it must be the check's, word for word.
        let boot = safehoused(&[path]);
        let boot_stderr = String::from_utf8_lossy(&boot.stderr);
        assert!(
            !boot.status.success() && boot_stderr.contains("already in use"),
            "{line:?}: the start is refused at the lock: {boot_stderr}"
        );
        assert_eq!(
            warnings(&check.stderr),
            warnings(&boot.stderr),
            "{line:?}: the check and the boot agree"
        );

        assert_eq!(
            fs::read(&config).unwrap(),
            written,
            "{line:?}: the config is never rewritten"
        );
    }

    // It stops before the credential files: a reference to a file that does
    // not exist is not the check's business. (A start reads them, and fails.)
    let config = write_config_with(
        &case_dir("credential-file"),
        &state_dir,
        &homeserver_url,
        &format!(
            "password_file = \"{}\"\nschema_version = {current}\n",
            dir.join("no-such-password").display()
        ),
    );
    let check = safehoused(&["--check-schema", config.to_str().unwrap()]);
    assert!(
        check.status.success(),
        "--check-schema reads no credential file: {}",
        String::from_utf8_lossy(&check.stderr)
    );
    let boot = safehoused(&[config.to_str().unwrap()]);
    let boot_stderr = String::from_utf8_lossy(&boot.stderr);
    assert!(
        !boot.status.success() && boot_stderr.contains("password_file"),
        "control: a start does read the credential file: {boot_stderr}"
    );

    // All three commands share the parser. Check each stream independently:
    // agreement with boot alone would miss a leak in the shared diagnostic.
    for (name, line, expected) in [
        (
            "malformed",
            r#"schema_version = "SYNTHETIC-CANARY""#,
            "expected u32",
        ),
        (
            "quote",
            r#"schema_version = 'x"SYNTHETIC-CANARY'"#,
            "expected u32",
        ),
        (
            "backtick",
            r#"homeserver_mode = "x`SYNTHETIC-CANARY""#,
            "unknown variant",
        ),
    ] {
        let config = write_config_with(
            &case_dir(name),
            &state_dir,
            &homeserver_url,
            &format!("password = \"pw\"\n{line}\n"),
        );
        let path = config.to_str().unwrap();
        let check = safehoused(&["--check-schema", path]);
        let boot = safehoused(&[path]);
        let print = safehoused(&["--print-config", path]);
        for out in [&check, &boot, &print] {
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(1), "{name}: {stderr}");
            assert_eq!(out.stdout, b"", "{name}: a failed parse prints nothing");
            assert!(!stderr.contains("SYNTHETIC-CANARY"), "{name}: {stderr}");
            assert!(
                stderr.contains("line 7, column ") && stderr.contains(expected),
                "{name}: {stderr}"
            );
        }
        assert!(String::from_utf8_lossy(&check.stderr).contains(&format!("parsing {path}")));
        assert_eq!(check.stderr, boot.stderr, "{name}: check and boot agree");
    }

    let missing = dir.join("no-such-config.toml");
    let check = safehoused(&["--check-schema", missing.to_str().unwrap()]);
    let stderr = String::from_utf8_lossy(&check.stderr);
    assert_eq!(
        check.status.code(),
        Some(1),
        "an unreadable config: {stderr}"
    );
    assert!(
        stderr.contains(&format!("reading {}", missing.display())),
        "{stderr}"
    );

    // The config is named explicitly: no path is a usage error, never a
    // silent pass.
    let check = safehoused(&["--check-schema"]);
    assert_eq!(check.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&check.stderr).contains("usage: safehoused --check-schema"));

    // Every check above ran beside the lock holder, and none reached the
    // homeserver or left anything in the state directory.
    assert_eq!(
        homeserver.accept().map(|_| ()).map_err(|err| err.kind()),
        Err(ErrorKind::WouldBlock),
        "neither the check nor a refused start contacts the homeserver"
    );
    assert_eq!(
        entries(&state_dir),
        BTreeSet::from(["safehoused.lock".to_owned()])
    );

    // Nor does it create a state directory no daemon has started in yet.
    let fresh = dir.join("fresh");
    let config = write_config(&case_dir("fresh-state"), &fresh, &homeserver_url);
    let check = safehoused(&["--check-schema", config.to_str().unwrap()]);
    assert!(check.status.success());
    assert!(!fresh.exists(), "--check-schema creates no state directory");

    fs::remove_dir_all(&dir).unwrap();
}
