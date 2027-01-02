//! Shared `#[cfg(test)]`-only helpers used by more than one module's test
//! suite. Consolidated here so the collision-avoidance rationale in
//! [`tempdir`] lives in exactly one place instead of drifting between
//! per-module copies (#105).

pub(crate) mod refused;

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    io::ErrorKind,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
};

use matrix_sdk::Client;
use matrix_sdk_store_encryption::StoreCipher;
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt},
    net::UnixStream,
    sync::mpsc,
};

use crate::{
    envelope::Envelope,
    transcribe::{render_command, TranscribeConfig, Transcriber, DEFAULT_MAX_BYTES},
    transcripts::{BackfillJob, TranscriptStore, VoiceNotes},
};

// In a file of their own, with no imports from the daemon, so that
// `tests/state_dir_lock.rs` and `tests/first_login_failure.rs` can compile
// the same file (#745, #857).
mod scratch_dir;
pub(crate) use scratch_dir::tempdir;
use scratch_dir::tempdir_in;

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

/// Connect to the RPC socket at `path` once a just-spawned `rpc::serve` has
/// bound it (#1071). Only a missing socket is retried, yielding so the server
/// task can run; any other error panics. There is no time limit here: a test
/// that needs one wraps the call.
pub(crate) async fn connect_when_bound(path: &Path) -> UnixStream {
    loop {
        match UnixStream::connect(path).await {
            Ok(stream) => break stream,
            Err(err) if err.kind() == ErrorKind::NotFound => tokio::task::yield_now().await,
            Err(err) => panic!("connect: {err}"),
        }
    }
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
        render_command(&config),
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

/// Shared test fixture (#140) with the defaults from [`Envelope::new`].
/// Override optional fields with struct update syntax, e.g.
/// `Envelope { meta, ..envelope(...) }`.
pub(crate) fn envelope(from: &str, to: &str, kind: &str, body: &str) -> Envelope {
    Envelope::new(from, to, kind, body)
}

/// A valid `completion-v1` payload without `visibility` (#149). Egress
/// withholds it unless the sender explicitly opts in to publication.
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

/// [`completion_meta`] with the public visibility required to queue a
/// completion for publication.
pub(crate) fn public_completion_meta() -> Value {
    let mut meta = completion_meta();
    meta["visibility"] = json!("public");
    meta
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

/// Read one HTTP/1.1 request from `reader`: its head (the request line and
/// each header line, as sent) and its body, which is empty for a bodiless
/// request such as a `GET`. `None` if the peer went away before sending all
/// of it.
///
/// The one `Content-Length` framing behind the daemon's homeserver fixtures:
/// the catch-up one in `main.rs`, the RPC one in `rpc.rs` and the egress mock
/// sink (#825). It borrows the caller's buffered reader because a fixture
/// may keep reading the same stream after the request — to notice a client
/// dropped during a long poll, or to stall a send.
pub(crate) async fn read_http_request<R>(reader: &mut R) -> Option<(String, Vec<u8>)>
where
    R: AsyncBufRead + Unpin,
{
    let mut head = String::new();
    let mut content_length = 0usize;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).await.ok()?;
        // At EOF read_line can return just the '\r' of the final CRLF.
        // Require the newline before trimming the line to test for a blank.
        let trimmed = line.strip_suffix('\n')?.trim_end();
        if trimmed.is_empty() {
            break;
        }
        if let Some((name, value)) = trimmed.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().unwrap_or(0);
            }
        }
        head.push_str(&line);
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 && reader.read_exact(&mut body).await.is_err() {
        return None;
    }
    Some((head, body))
}

mod tests {
    use super::*;
    use crate::transcribe::{self, Transcription};

    #[test]
    fn refused_endpoint_reserves_the_port_and_refuses_connections() {
        use std::net::{TcpListener, TcpStream};

        let (socket, url) = refused::endpoint();
        let addr = socket.local_addr().unwrap();
        assert!(addr.ip().is_loopback());
        assert_eq!(url, format!("http://{addr}"));
        assert_eq!(
            TcpListener::bind(addr).unwrap_err().kind(),
            ErrorKind::AddrInUse
        );
        assert_eq!(
            TcpStream::connect(addr).unwrap_err().kind(),
            ErrorKind::ConnectionRefused
        );
    }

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

    #[tokio::test]
    async fn http_request_reader_returns_the_head_as_sent_and_leaves_the_caller_the_stream() {
        let mut rest = b"POST /ingest?key=probe-secret HTTP/1.1\r\nhost: sink\r\n\
                        Content-Length: 5\r\n\r\nhello\
                        GET /next HTTP/1.1\r\n\r\n"
            .as_slice();
        let (head, body) = read_http_request(&mut rest).await.unwrap();
        assert_eq!(
            head,
            "POST /ingest?key=probe-secret HTTP/1.1\r\nhost: sink\r\nContent-Length: 5\r\n"
        );
        assert_eq!(body, b"hello");

        let (head, body) = read_http_request(&mut rest).await.unwrap();
        assert_eq!(head, "GET /next HTTP/1.1\r\n");
        assert!(body.is_empty());
        assert!(rest.is_empty());
    }

    #[tokio::test]
    async fn http_request_reader_refuses_a_connection_that_closes_mid_request() {
        let partials: [&[u8]; 4] = [
            b"",
            b"GET /landing HTTP/1.1\r\nhost: sink\r\n",
            b"GET /landing HTTP/1.1\r\nhost: sink\r\n\r",
            b"PUT /send HTTP/1.1\r\nhost: sink\r\nContent-Length: 5\r\n\r\nhel",
        ];
        for partial in partials {
            let read = read_http_request(&mut std::io::Cursor::new(partial)).await;
            assert!(read.is_none(), "{:?}", String::from_utf8_lossy(partial));
        }
    }
}
