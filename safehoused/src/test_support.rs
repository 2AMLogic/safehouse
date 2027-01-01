//! Shared `#[cfg(test)]`-only helpers used by more than one module's test
//! suite. Consolidated here so the collision-avoidance rationale below lives
//! in exactly one place instead of drifting between per-module copies (#105).

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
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
/// caller. Avoids pulling in a `tempfile` dependency for a handful of tests.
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
