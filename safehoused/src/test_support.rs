//! Shared `#[cfg(test)]`-only helpers used by more than one module's test
//! suite. Consolidated here so the collision-avoidance rationale below lives
//! in exactly one place instead of drifting between per-module copies (#105).

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    io::ErrorKind,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use matrix_sdk::Client;
use matrix_sdk_store_encryption::StoreCipher;
use serde_json::{json, Map, Value};
use tokio::sync::mpsc;

use crate::{
    envelope::Envelope,
    transcribe::{render_command, TranscribeConfig, Transcriber, DEFAULT_MAX_BYTES},
    transcripts::{BackfillJob, TranscriptStore, VoiceNotes},
};

/// Counts the calling thread's allocator requests, so a test can pin how
/// many a piece of work makes without seeing the tests running beside it
/// (#561). The same arrangement as `safehouse-mcp`'s guard tests.
struct CountingAllocator;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

// SAFETY: every request is forwarded unchanged to `System`; the counter
// is a thread-local `Cell` with no destructor, so touching it allocates
// nothing and is valid for the whole life of the thread.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.set(ALLOCATIONS.get() + 1);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.set(ALLOCATIONS.get() + 1);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.set(ALLOCATIONS.get() + 1);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

/// How many requests the calling thread has made of the allocator so far.
/// Read it before and after the work being measured, on a runtime that
/// keeps that work on the test's own thread (`#[tokio::test]`'s default).
pub(crate) fn allocations() -> usize {
    ALLOCATIONS.get()
}

/// A unique scratch directory under the OS temp dir, cleaned up by the
/// caller — or by a [`Scratch`], which does it on drop. Avoids pulling in a
/// `tempfile` dependency for a handful of tests.
///
/// pid + wall-clock nanos alone are not sufficient uniqueness under parallel
/// test execution: macOS/APFS's `SystemTime::now()` granularity is coarser
/// than 1ns, so two tests starting in the same burst can observe identical
/// nanos and collide on the same directory name. `create_dir_all` succeeds
/// silently on an existing dir, so the tests then share one on-disk file —
/// and whichever test finishes (and runs its trailing `remove_dir_all`)
/// first deletes the file out from under the other test's still-open
/// connection, which SQLite reports as `SQLITE_READONLY_DBMOVED` (#55). A
/// process-wide atomic counter makes each call unique regardless of clock
/// resolution.
///
/// `prefix` distinguishes callers' scratch directories (e.g.
/// `"safehoused-mailbox-test"` / `"safehoused-egress-test"`) so directories
/// from different test suites remain easy to tell apart on disk.
pub(crate) fn tempdir(prefix: &str) -> PathBuf {
    let root = std::env::temp_dir();
    std::fs::create_dir_all(&root).unwrap();
    tempdir_in(&root, prefix)
}

/// Like `tempdir`, with an explicit parent for path-length-limited fixtures.
pub(crate) fn tempdir_in(root: &Path, prefix: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = root.join(format!(
        "{prefix}-{}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        seq
    ));
    std::fs::create_dir(&dir)
        .unwrap_or_else(|err| panic!("create scratch directory {dir:?}: {err}"));
    dir
}

/// A scratch directory the test owns outright, removed with everything in it
/// when the guard drops — on the unwind from a failed assertion too.
///
/// The only way to make one is [`tempdir`] / [`tempdir_in`], which create the
/// directory and fail if the name is already taken; the path is private so a
/// test cannot wrap a directory it did not create. That is what makes the
/// recursive delete safe. The fixtures this replaced named their directory
/// after the process id alone and opened it with `create_dir_all`, so a
/// reused pid adopted whatever an earlier run had left there: a stale file
/// was read as the test's own input, and the whole directory was deleted at
/// the end (#584).
pub(crate) struct Scratch(PathBuf);

impl Scratch {
    /// A fresh directory under the OS temp dir; `prefix` as for [`tempdir`].
    pub(crate) fn new(prefix: &str) -> Self {
        Self(tempdir(prefix))
    }

    /// A fresh directory under `root`, for a fixture whose paths must stay
    /// short (a Unix socket address).
    pub(crate) fn new_in(root: &Path, prefix: &str) -> Self {
        Self(tempdir_in(root, prefix))
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }

    /// The path of `name` inside the directory. Creates nothing.
    pub(crate) fn join(&self, name: impl AsRef<Path>) -> PathBuf {
        self.0.join(name)
    }

    /// Write `contents` — text or bytes — to `name` inside the directory and
    /// set its permission bits to exactly `mode`, whatever the umask. Returns
    /// the file's path; `name` also resolves relative to [`Scratch::path`].
    pub(crate) fn write(&self, name: &str, contents: impl AsRef<[u8]>, mode: u32) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, contents).unwrap_or_else(|err| panic!("write {path:?}: {err}"));
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode))
            .unwrap_or_else(|err| panic!("chmod {mode:o} {path:?}: {err}"));
        path
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A `Client` that performs no network I/O: `homeserver_url` skips
/// server-name discovery, and `build()` does not log in or sync. Each call
/// builds a fresh client with its own in-memory stores, so nothing one test
/// stores is visible to another.
pub(crate) async fn offline_client() -> Client {
    Client::builder()
        .homeserver_url("http://127.0.0.1:1")
        .build()
        .await
        .expect("building a client does not require network access")
}

/// The test transcriber's argv (#587): it echoes the audio on stdin back as
/// the transcript. Without `runs` that is plain `cat`, which needs no scratch
/// directory. With `runs` it first appends one line to that file, so a test
/// can count the model's runs with [`model_runs`].
///
/// The script is fixed and the log path reaches the shell as `$1`, a separate
/// argument, never as script text: spliced into the script, a path with a
/// space in it (`TMPDIR="/tmp/voice logs"`) made the shell append to a sibling
/// file named `voice`, and every run went uncounted. `&&` rather than `;`, so
/// a run that could not be logged fails instead of succeeding uncounted.
fn echo_command(runs: Option<&Path>) -> Vec<String> {
    let Some(runs) = runs else {
        return vec!["/bin/cat".to_owned()];
    };
    // `display()` would swap a non-UTF-8 byte for U+FFFD and log somewhere
    // the test never looks.
    let runs = runs
        .to_str()
        .unwrap_or_else(|| panic!("the run log path {runs:?} is not UTF-8"));
    vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        r#"echo run >>"$1" && cat"#.to_owned(),
        // `$0`, then the log as `$1`.
        "sh".to_owned(),
        runs.to_owned(),
    ]
}

/// How many times the transcriber given `runs` has run: one line per run, and
/// no file until the first.
pub(crate) fn model_runs(runs: &Path) -> usize {
    match std::fs::read_to_string(runs) {
        Ok(log) => log.lines().count(),
        Err(err) if err.kind() == ErrorKind::NotFound => 0,
        Err(err) => panic!("read the run log {runs:?}: {err}"),
    }
}

/// The voice fixture behind [`live_voice_notes`] and [`read_voice_notes`]:
/// the [`echo_command`] transcriber, a transcript store in `client`'s state
/// store under a throwaway cipher, and the backfill queue's receiver.
fn echo_voice_notes(
    client: Client,
    post_transcript: bool,
    runs: Option<&Path>,
) -> (Arc<VoiceNotes>, mpsc::Receiver<BackfillJob>) {
    let config = TranscribeConfig {
        command: echo_command(runs),
        max_seconds: 600,
        timeout_seconds: 10,
        max_bytes: DEFAULT_MAX_BYTES,
        post_transcript,
        backfill_per_read: 2,
    };
    // Every argument is rendered before it runs, the log path included. A
    // path with a duration placeholder in it would be logged to under another
    // name, and a test asserting that no run happened would pass regardless.
    assert_eq!(
        render_command(&config, None),
        config.command,
        "the run log path {runs:?} contains a transcriber placeholder"
    );
    let transcriber = Transcriber::open(config).expect("the test transcriber's config is valid");
    let store = TranscriptStore::with_cipher(client, StoreCipher::new().unwrap());
    VoiceNotes::new(transcriber, store)
}

/// Voice notes as the live path (`transcribe_audio_body` in `main.rs`) holds
/// them: transcripts are kept in `client`'s own state store, the client the
/// test then hands to the live path, and `post_transcript` is on. The
/// backfill queue is not the live path's, so its receiver is dropped.
///
/// `runs` as for [`echo_command`]: `None` unless the test counts model runs.
pub(crate) fn live_voice_notes(client: &Client, runs: Option<&Path>) -> Arc<VoiceNotes> {
    echo_voice_notes(client.clone(), true, runs).0
}

/// Voice notes as the `read` op (`rpc.rs`) holds them: a store of their own
/// on a fresh [`offline_client`], `post_transcript` off, at most two notes
/// queued per read, and the backfill queue's receiver for the test to drain.
///
/// `runs` as for [`echo_command`]: `None` unless the test counts model runs.
pub(crate) async fn read_voice_notes(
    runs: Option<&Path>,
) -> (Arc<VoiceNotes>, mpsc::Receiver<BackfillJob>) {
    echo_voice_notes(offline_client().await, false, runs)
}

/// A test-fixture `Envelope` with the four fields every caller varies
/// (`from`/`to`/`kind`/`body`) parameterized and the rest defaulted —
/// `v: 1`, `task_id: None`, `wake: None`, `meta: None`. This is the shape
/// shared by `egress.rs`, `envelope.rs`, `mailbox.rs`, and `rpc.rs`'s
/// `#[cfg(test)]`-only `Envelope` builders, consolidated here (#140) so a
/// future change to `Envelope`'s shape needs updating in one place instead
/// of five.
///
/// Callers needing a non-default `task_id` or `meta` should use
/// struct-update syntax against this constructor (e.g.
/// `Envelope { meta, ..envelope(...) }`) rather than this function growing
/// more parameters.
pub(crate) fn envelope(from: &str, to: &str, kind: &str, body: &str) -> Envelope {
    Envelope {
        v: 1,
        from: from.to_owned(),
        to: to.to_owned(),
        kind: kind.to_owned(),
        task_id: None,
        body: body.to_owned(),
        wake: None,
        meta: None,
        in_reply_to: None,
        extra: Map::new(),
    }
}

/// A fixture `completion-v1` payload shared by `egress.rs`'s and `rpc.rs`'s
/// `#[cfg(test)]`-only completion-metadata tests, consolidated here (#149) so
/// the two byte-identical private copies don't drift.
pub(crate) fn completion_meta() -> Value {
    json!({
        "schema": "completion-v1",
        "agent": "writer_agent",
        "repo": "rjwalters/safehouse",
        "ref": "https://github.com/rjwalters/safehouse/pull/99",
        "result": "success",
        "started_at": "2026-07-29T10:00:00Z",
        "completed_at": "2026-07-29T10:05:00Z",
    })
}

/// The `content` of an edit as Element sends it (#308): the corrected text
/// behind a `* ` prefix at the top level, for clients that do not understand
/// edits, the real replacement in `m.new_content`, and an `m.replace`
/// relation naming the event it replaces.
pub(crate) fn element_edit(target: &str, new_body: &str) -> Value {
    json!({
        "msgtype": "m.text",
        "body": format!("* {new_body}"),
        "m.new_content": { "msgtype": "m.text", "body": new_body },
        "m.relates_to": { "rel_type": "m.replace", "event_id": target },
    })
}

mod tests {
    use super::*;
    use crate::transcribe::{self, Transcription};

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o7777
    }

    /// #584: what an earlier process with this pid left behind is neither
    /// taken over at setup nor deleted at cleanup.
    #[test]
    fn scratch_leaves_a_reused_pids_leftovers_alone() {
        let root = Scratch::new("safehoused-scratch-test");
        // The name a pid-only fixture would have picked, already in use.
        let stale = root.join(format!("fixture-{}", std::process::id()));
        std::fs::create_dir(&stale).unwrap();
        std::fs::write(stale.join("password"), "stale").unwrap();

        let scratch = Scratch::new_in(root.path(), "fixture");
        let dir = scratch.path().to_owned();
        assert_ne!(dir, stale);
        assert_eq!(dir.parent(), Some(root.path()));
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0, "not fresh");
        scratch.write("password", "mine", 0o600);
        drop(scratch);

        assert!(!dir.exists(), "the guard removes the directory it made");
        assert_eq!(
            std::fs::read_to_string(stale.join("password")).unwrap(),
            "stale"
        );
    }

    #[test]
    fn scratch_write_takes_text_or_bytes_and_sets_the_exact_mode() {
        let scratch = Scratch::new("safehoused-scratch-test");
        let text = scratch.write("text", "s3cret\n", 0o600);
        let bytes = scratch.write("bytes", b"\xffraw", 0o400);
        let shared = scratch.write("shared", String::from("loose"), 0o644);

        // Each lands under its own name, so a relative reference resolves
        // against the directory.
        assert_eq!(text, scratch.path().join("text"));
        assert_eq!(bytes, scratch.join("bytes"));
        assert_eq!(std::fs::read(&text).unwrap(), b"s3cret\n");
        assert_eq!(std::fs::read(&bytes).unwrap(), b"\xffraw");
        assert_eq!(std::fs::read(&shared).unwrap(), b"loose");
        assert_eq!(mode(&text), 0o600);
        assert_eq!(mode(&bytes), 0o400);
        assert_eq!(mode(&shared), 0o644);
    }

    /// #587: every run is counted in the log the test reads, whatever the
    /// scratch directory is called. The name here has a space, which split
    /// the old spliced-in path in two, and quotes and a `$` that must reach
    /// the shell as text.
    #[tokio::test]
    async fn the_run_log_counts_each_run_under_a_path_the_shell_would_split() {
        let parent = Scratch::new("safehoused-voice-fixture");
        let dir = parent.join(r#"voice logs "$HOME" 'quoted'"#);
        std::fs::create_dir(&dir).unwrap();
        let runs = dir.join("runs");
        let (voice, _rx) = read_voice_notes(Some(&runs)).await;
        assert_eq!(model_runs(&runs), 0, "nothing has run yet");

        let note = transcribe::audio_note_from_content(&json!({
            "msgtype": "m.audio",
            "body": "voice-message-recording.ogg",
            "info": { "duration": 41_500 },
        }))
        .unwrap();
        for expected in 1..=2 {
            let outcome = voice
                .transcriber()
                .transcribe(&note, || async { Ok(b"spoken".to_vec()) })
                .await;
            let Transcription::Transcribed { transcript, .. } = &outcome else {
                panic!("the test transcriber failed: {outcome:?}");
            };
            assert_eq!(transcript, "spoken");
            assert_eq!(model_runs(&runs), expected);
        }

        // The log is the only file written. The split path used to land in
        // a file beside the directory, named up to its first space.
        let names = |dir: &Path| -> Vec<std::ffi::OsString> {
            std::fs::read_dir(dir)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect()
        };
        assert_eq!(names(parent.path()), [dir.file_name().unwrap()]);
        assert_eq!(names(&dir), ["runs"]);
    }

    /// A log path that rendering would rewrite is refused up front, so it can
    /// never be logged to under one name and read under another.
    #[tokio::test]
    async fn a_run_log_path_with_a_transcriber_placeholder_is_refused() {
        for placeholder in ["{max_seconds}", "{max_millis}"] {
            let runs = PathBuf::from(format!("/voice logs {placeholder}/runs"));
            let refused = tokio::spawn(async move {
                read_voice_notes(Some(&runs)).await;
            })
            .await
            .expect_err("the fixture accepted a path rendering rewrites")
            .into_panic();
            let message = refused.downcast_ref::<String>().unwrap();
            assert!(
                message.contains("contains a transcriber placeholder")
                    && message.contains(placeholder),
                "{message}"
            );
        }
    }
}
