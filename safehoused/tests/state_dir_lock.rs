//! The single-process guard on `state_dir`, seen from outside the binary
//! (issue #309): a `safehoused <config>` started against a state directory
//! another process holds exits non-zero before it touches the store, the
//! session, the mailbox, the socket or the homeserver.
//!
//! The test process plays the running daemon: it holds the same `flock` on
//! `<state_dir>/safehoused.lock` that a live `safehoused` does. No homeserver
//! is needed, because a refused start never reaches one — which is the point.
//!
//! The same holds one step earlier (issue #687): a config the daemon can
//! reject from the file alone — a persona name, an `[egress]`, `[transcribe]`
//! or `[tts]` block that cannot work — is refused before the lock is taken,
//! so a typo neither creates the state directory nor logs in and registers a
//! device first.

use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Write},
    net::TcpListener,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

const SAFEHOUSED: &str = env!("CARGO_BIN_EXE_safehoused");

/// A daemon that gets past the lock would go on to wait on a homeserver that
/// never answers. A refused start exits in milliseconds; this only bounds the
/// failure case.
const EXIT_DEADLINE: Duration = Duration::from_secs(60);

/// The daemon's own scratch directory functions, compiled from the same file
/// its unit fixtures take them from. `tempdir` gives a directory under the OS
/// temp dir that this process made, under a name nothing else has — never one
/// that was already there.
#[path = "../src/test_support/scratch_dir.rs"]
mod scratch_dir;
use scratch_dir::tempdir;

/// The prefix [`tempdir`] gives this suite's scratch directories.
const SCRATCH: &str = "safehoused-state-dir-lock";

/// A minimal valid config pointing at `state_dir` and `homeserver`.
fn write_config(dir: &Path, state_dir: &Path, homeserver: &str) -> PathBuf {
    write_config_with(dir, state_dir, homeserver, "")
}

/// [`write_config`] with `extra` TOML appended: top-level keys first, then
/// any `[table]`.
fn write_config_with(dir: &Path, state_dir: &Path, homeserver: &str, extra: &str) -> PathBuf {
    let path = dir.join("config.toml");
    fs::write(
        &path,
        format!(
            "homeserver = \"{homeserver}\"\n\
             username = \"safehoused\"\n\
             password = \"pw\"\n\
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

/// Every entry directly inside `dir`, by file name.
fn entries(dir: &Path) -> BTreeSet<String> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

#[test]
fn a_start_against_a_held_state_dir_exits_before_touching_anything() {
    let dir = tempdir(SCRATCH);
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
    let dir = tempdir(SCRATCH);
    let state_dir = dir.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let config = write_config(&dir, &state_dir, "http://127.0.0.1:1");
    let _held = hold(&state_dir);

    // Both are meant to be run next to a live daemon: the installer asks a
    // fresh binary for its schema version, and --print-config is how an
    // operator looks at a running host's config.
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

/// A first start on a fresh host — no state directory yet — with `extra`
/// appended to an otherwise valid config (issue #687).
///
/// Everything `extra` gets wrong can be told from the config file alone, so
/// the start must be refused before the state lock and before `boot()`: exit
/// code 1, an error containing each of `names`, no connection to the
/// homeserver and no state directory. Before #687 these values were only
/// checked after `boot()` had logged in, synced and set up recovery, so a
/// typo registered a device and left a session and a store behind.
fn assert_refused_from_the_config_alone(extra: &str, names: &[&str]) {
    let dir = tempdir(SCRATCH);
    let state_dir = dir.join("state");
    // Stands in for the homeserver: any connection at all is a failure.
    let homeserver = TcpListener::bind("127.0.0.1:0").unwrap();
    homeserver.set_nonblocking(true).unwrap();
    let config = write_config_with(
        &dir,
        &state_dir,
        &format!("http://{}", homeserver.local_addr().unwrap()),
        extra,
    );

    let out = safehoused(&[config.to_str().unwrap()]);
    let stderr = String::from_utf8_lossy(&out.stderr);

    assert_eq!(
        out.status.code(),
        Some(1),
        "an invalid config exits 1 on its own (not killed at the deadline); stderr: {stderr}"
    );
    for name in names {
        assert!(
            stderr.contains(name),
            "the refusal names {name:?}; stderr: {stderr}"
        );
    }
    assert_eq!(
        homeserver.accept().map(|_| ()).map_err(|err| err.kind()),
        Err(ErrorKind::WouldBlock),
        "an invalid config never contacts the homeserver; stderr: {stderr}"
    );
    assert!(
        !state_dir.exists(),
        "an invalid config creates no state directory, lock file included; stderr: {stderr}"
    );

    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn an_invalid_persona_is_refused_before_boot() {
    // The typo the installer's "add a persona, then restart" step invites:
    // a hyphen where the wire form wants an underscore.
    assert_refused_from_the_config_alone(
        "personas = [\"lead\", \"research-agent\"]\n",
        &["invalid persona", "research-agent"],
    );
}

#[test]
fn egress_rooms_without_deny_patterns_are_refused_before_boot() {
    assert_refused_from_the_config_alone(
        "[egress]\n\
         rooms = [\"!feed:example\"]\n\
         sink_path = \"/tmp/feed.jsonl\"\n",
        &["invalid egress config", "egress.deny_patterns"],
    );
}

#[test]
fn an_egress_block_without_a_sink_is_refused_before_boot() {
    assert_refused_from_the_config_alone(
        "[egress]\n\
         rooms = [\"!feed:example\"]\n\
         deny_patterns = [\"secret\"]\n",
        &["invalid egress config", "sink_path", "sink_url"],
    );
}

#[test]
fn a_relative_transcribe_command_is_refused_before_boot() {
    assert_refused_from_the_config_alone(
        "[transcribe]\ncommand = [\"whisper-wrapper\"]\n",
        &["invalid transcribe config", "transcribe.command[0]"],
    );
}

#[test]
fn a_relative_tts_command_is_refused_before_boot() {
    assert_refused_from_the_config_alone(
        "[tts]\ncommand = [\"piper-wrapper\"]\n",
        &["invalid tts config", "tts.command[0]"],
    );
}

#[test]
fn an_unparseable_tts_content_type_is_refused_before_boot() {
    // The format allowlist rejects this before `Synthesizer::open` parses the MIME type.
    assert_refused_from_the_config_alone(
        "[tts]\n\
         command = [\"/usr/local/bin/piper-wrapper\"]\n\
         content_type = \"not a mime type\"\n",
        &["tts.content_type"],
    );
}

#[test]
fn a_federated_homeserver_without_an_allowlist_is_refused_before_boot() {
    // Control: the one config-only check that already ran before `boot()`
    // (#198), held to the same standard as the ones #687 moved next to it.
    assert_refused_from_the_config_alone(
        "homeserver_mode = \"federated\"\n",
        &["homeserver_mode", "invite_allowlist"],
    );
}

#[test]
fn a_valid_config_using_every_optional_block_reaches_boot() {
    // Control for the refusals above: the checks that moved ahead of `boot()`
    // let a config through when personas, [egress], [transcribe] and [tts]
    // are all valid. `boot` then stops at a store with no session.json, a
    // failure that involves no homeserver, so the test stays offline.
    let dir = tempdir(SCRATCH);
    let state_dir = dir.join("state");
    fs::create_dir_all(state_dir.join("store")).unwrap();
    let homeserver = TcpListener::bind("127.0.0.1:0").unwrap();
    homeserver.set_nonblocking(true).unwrap();
    let config = write_config_with(
        &dir,
        &state_dir,
        &format!("http://{}", homeserver.local_addr().unwrap()),
        &format!(
            "personas = [\"lead\", \"research_agent\"]\n\
             [egress]\n\
             rooms = [\"!feed:example\"]\n\
             deny_patterns = [\"secret\"]\n\
             sink_path = \"{}\"\n\
             [transcribe]\n\
             command = [\"/usr/local/bin/whisper-wrapper\"]\n\
             [tts]\n\
             command = [\"/usr/local/bin/piper-wrapper\"]\n",
            dir.join("feed.jsonl").display()
        ),
    );

    let out = safehoused(&[config.to_str().unwrap()]);
    let stderr = String::from_utf8_lossy(&out.stderr);

    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    assert!(
        stderr.contains("session.json is missing"),
        "a valid config gets past the config checks and the lock, into `boot`: {stderr}"
    );
    assert!(
        entries(&state_dir).contains("safehoused.lock"),
        "and it took the state lock on the way"
    );
    assert_eq!(
        homeserver.accept().map(|_| ()).map_err(|err| err.kind()),
        Err(ErrorKind::WouldBlock),
    );

    fs::remove_dir_all(&dir).unwrap();
}

/// The suite's scratch directories are ones it made (#745). The fixture that
/// used to live in this file named them `safehoused-state-dir-lock-<pid>-<n>`,
/// `n` counting up from 0, and emptied whatever was at that path before using
/// it. A run that was handed the pid of an earlier process therefore deleted
/// that process's directories, with every test still passing. A regular file
/// under one of those names could not be emptied, and failed the run in
/// setup instead.
///
/// So the rest of the suite is run again here, in a temp dir of its own, as a
/// process whose pid has both kinds of leftover. The run has to pass, leave
/// each of them as it was, and leave nothing else behind.
#[test]
fn the_suite_leaves_a_reused_pids_leftovers_alone() {
    const THIS_TEST: &str = "the_suite_leaves_a_reused_pids_leftovers_alone";
    let tmp = tempdir(SCRATCH);

    // A pid is known only once its process exists. So the process starts out
    // as a shell that waits for a line on stdin, then `exec`s this test
    // binary, which keeps the pid, to run every test but this one.
    let mut rerun = Command::new("/bin/sh")
        .args(["-c", r#"read -r _go && exec "$@""#, "sh"])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", "--skip", THIS_TEST])
        .env("TMPDIR", &tmp)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawning /bin/sh");
    let pid = rerun.id();

    // The old fixture's first ten names for that pid, one for each test in
    // the rerun. A regular file at the first; at the rest a directory with a
    // file in it.
    let leftover = |n: usize| tmp.join(format!("{SCRATCH}-{pid}-{n}"));
    let contents = |n: usize| format!("left at {n} by an earlier pid {pid}\n");
    fs::write(leftover(0), contents(0)).unwrap();
    for n in 1..10 {
        fs::create_dir(leftover(n)).unwrap();
        fs::write(leftover(n).join("marker"), contents(n)).unwrap();
    }

    rerun.stdin.take().unwrap().write_all(b"go\n").unwrap();
    // Each start in the rerun is bounded by `EXIT_DEADLINE`, as it is here.
    let out = rerun.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success() && !stdout.contains("running 0 tests"),
        "the rest of the suite passes as pid {pid}\n{stdout}\n{stderr}"
    );

    assert_eq!(
        entries(&tmp),
        (0..10).map(|n| format!("{SCRATCH}-{pid}-{n}")).collect(),
        "every leftover is still there, and the rerun removed all it made"
    );
    assert_eq!(fs::read_to_string(leftover(0)).unwrap(), contents(0));
    for n in 1..10 {
        assert_eq!(
            entries(&leftover(n)),
            BTreeSet::from(["marker".to_owned()]),
            "leftover directory {n} holds what it held"
        );
        assert_eq!(
            fs::read_to_string(leftover(n).join("marker")).unwrap(),
            contents(n)
        );
    }

    fs::remove_dir_all(&tmp).unwrap();
}
