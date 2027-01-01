//! Shared `#[cfg(test)]`-only helpers used by more than one module's test
//! suite. Consolidated here so the collision-avoidance rationale below lives
//! in exactly one place instead of drifting between per-module copies (#105).

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use serde_json::{json, Map, Value};

use crate::envelope::Envelope;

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
}
