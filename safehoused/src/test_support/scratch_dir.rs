//! Scratch directories for tests: how a test gets a directory of its own
//! under the OS temp dir. Re-exported from `test_support`.
//!
//! Standard library only, and nothing from the rest of the daemon. The
//! integration suites `tests/state_dir_lock.rs` and
//! `tests/first_login_failure.rs` are separate crates, which cannot reach
//! `crate::test_support`; they compile this file with `#[path]` instead, so
//! their setup is the unit fixtures' rather than a second copy with rules of
//! its own (#745, #857). A `use crate::…` here would break those builds.
//!
//! The same goes for the directory's owner, [`Scratch`]: one type for all
//! three crates, holding only what each of them uses. An item an integration
//! suite never reaches is dead code in that crate, and CI refuses the warning,
//! so `tempdir`, `Scratch::join` and `Scratch::write` are in `test_support`
//! instead. Making a `Scratch` stays here, all of it, because its path must
//! stay private to this file: the parent module that `pub(super)` would open
//! it to is the whole crate in an integration suite.

use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

/// The OS temp dir, created if `TMPDIR` names a directory that is not there.
pub(crate) fn temp_root() -> PathBuf {
    let root = std::env::temp_dir();
    std::fs::create_dir_all(&root).unwrap();
    root
}

/// A unique scratch directory under `root`, cleaned up by the caller — or by
/// a [`Scratch`], which does it on drop. Avoids pulling in a `tempfile`
/// dependency for a handful of tests.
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
/// The directory is made with `create_dir`, which fails if the name is
/// taken. Whatever is already there — a directory or a file, left by an
/// earlier process that had this pid — is never adopted, emptied or
/// replaced: this panics instead, so a caller's cleanup only ever removes a
/// directory this call made.
///
/// `prefix` distinguishes callers' scratch directories (e.g.
/// `"safehoused-mailbox-test"` / `"safehoused-egress-test"`) so directories
/// from different test suites remain easy to tell apart on disk.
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
/// The only way to make one is [`Scratch::new`] / [`Scratch::new_in`], which
/// create the directory and fail if the name is already taken; the path is
/// private so a test cannot wrap a directory it did not create. That is what
/// makes the recursive delete safe. The fixtures this replaced named their
/// directory after the process id alone and opened it with `create_dir_all`,
/// so a reused pid adopted whatever an earlier run had left there: a stale
/// file was read as the test's own input, and the whole directory was deleted
/// at the end (#584).
pub(crate) struct Scratch(PathBuf);

impl Scratch {
    /// A fresh directory under the OS temp dir; `prefix` as for
    /// [`tempdir_in`].
    pub(crate) fn new(prefix: &str) -> Self {
        Self::new_in(&temp_root(), prefix)
    }

    /// A fresh directory under `root`, for a fixture whose paths must stay
    /// short (a Unix socket address).
    pub(crate) fn new_in(root: &Path, prefix: &str) -> Self {
        Self(tempdir_in(root, prefix))
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
