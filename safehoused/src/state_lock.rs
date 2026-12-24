//! The single-process guard on `state_dir` (issue #309).
//!
//! Only one `safehoused` may run against a state directory. A second one
//! would restore the same Matrix session and device, file every inbound event
//! into the same mailbox a second time, and unlink the first one's RPC socket
//! to bind its own — and neither process would report a problem. Nothing
//! below the daemon refuses that (the pinned matrix-sdk opens its sqlite
//! stores with ordinary locking), and `scripts/install.sh` can only stop the
//! one service it registered itself. So the daemon holds the rule for every
//! way of being started: an exclusive advisory lock on a file inside
//! `state_dir`, taken before anything stateful is opened.
//!
//! The lock is a `flock(2)` on the open file, not the file's existence, so it
//! cannot go stale the way a pid file does: the kernel drops it when its
//! holder exits, however it exits. A crash or `kill -9` leaves nothing to
//! clean up, which is the case supervision exists for.

use std::{
    fs::{File, OpenOptions, TryLockError},
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

use anyhow::{bail, Context, Result};

/// The lock file, inside `state_dir` next to the store it guards. It is
/// empty, and it is never removed: the lock lives on the inode, so unlinking
/// the file would let one process keep a lock on the old inode while another
/// creates and locks a new one. A leftover file means nothing by itself.
const LOCK_FILE_NAME: &str = "safehoused.lock";

/// An acquired lock on a state directory. Dropping it releases the lock; so
/// does the process exiting.
pub(crate) struct StateDirLock {
    file: File,
}

impl StateDirLock {
    /// Take the exclusive lock on `state_dir` without waiting, creating the
    /// directory at 0700 if this is the first start in it.
    ///
    /// When another process holds the lock, the error names the directory and
    /// nothing else has happened: apart from opening the lock file, this
    /// reads and writes nothing in `state_dir`. A lock that cannot be taken
    /// for any other reason (a filesystem without `flock`) is an error too,
    /// never a start without the guard.
    pub(crate) fn acquire(state_dir: &Path) -> Result<Self> {
        crate::state_dir::create_owner_only(state_dir)
            .with_context(|| format!("creating state directory {}", state_dir.display()))?;
        let path = state_dir.join(LOCK_FILE_NAME);
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&path)
            .with_context(|| format!("opening lock file {}", path.display()))?;
        match file.try_lock() {
            Ok(()) => Ok(Self { file }),
            Err(TryLockError::WouldBlock) => bail!(
                "state directory {} is already in use by another safehoused process \
                 (it holds the lock on {}) — only one process may hold the encrypted \
                 store at a time; stop the running daemon before starting another",
                state_dir.display(),
                path.display()
            ),
            Err(TryLockError::Error(err)) => {
                Err(err).with_context(|| format!("locking {}", path.display()))
            }
        }
    }
}

impl Drop for StateDirLock {
    /// Release the lock here, not when the last copy of its descriptor
    /// closes. A spawn hands the child a copy of every descriptor in this
    /// process, and the close-on-exec flag closes that copy only at `execve`;
    /// until then it keeps this lock's open file description alive, and with
    /// it the `flock`, after the guard itself is dropped (#335). `LOCK_UN`
    /// releases the lock on the description, which every copy shares.
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, fs, os::fd::AsRawFd};

    use super::*;
    use crate::test_support::tempdir;

    /// Every entry directly inside `dir`, by file name.
    fn entries(dir: &Path) -> BTreeSet<String> {
        fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect()
    }

    #[test]
    fn a_second_acquisition_is_refused_by_name_and_touches_nothing() {
        let dir = tempdir("safehoused-state-lock-test");
        // Where the running daemon's RPC socket lives by default. A refused
        // start must leave it exactly as it found it.
        let socket = dir.join("safehoused.sock");
        fs::write(&socket, b"the running daemon's socket").unwrap();

        let held = StateDirLock::acquire(&dir).expect("the first acquisition succeeds");

        let Err(err) = StateDirLock::acquire(&dir) else {
            panic!("a second acquisition on a held state directory must be refused");
        };
        let message = format!("{err:#}");
        assert!(
            message.contains(&dir.display().to_string()),
            "the refusal names the directory: {message}"
        );
        assert!(
            message.contains("already in use"),
            "the refusal says why: {message}"
        );
        assert_eq!(
            fs::read(&socket).unwrap(),
            b"the running daemon's socket",
            "the holder's socket path is untouched"
        );
        assert_eq!(
            entries(&dir),
            BTreeSet::from([LOCK_FILE_NAME.to_owned(), "safehoused.sock".to_owned()]),
            "a refused start creates nothing in the state directory"
        );

        // The lock goes with its holder; the file stays behind, as it does
        // after a crash, and is no obstacle to the next start.
        drop(held);
        assert!(dir.join(LOCK_FILE_NAME).exists());
        let again = StateDirLock::acquire(&dir).expect("the lock is free once its holder is gone");
        assert!(
            StateDirLock::acquire(&dir).is_err(),
            "and is exclusive again"
        );
        drop(again);

        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_state_dir_that_does_not_exist_yet_is_created_and_locked() {
        // The first boot ever: nothing has created `state_dir` yet, and the
        // lock is taken before the store that used to create it.
        let parent = tempdir("safehoused-state-lock-test");
        let dir = parent.join("not").join("yet");

        let held = StateDirLock::acquire(&dir).expect("a cold start can take the lock");
        assert_eq!(entries(&dir), BTreeSet::from([LOCK_FILE_NAME.to_owned()]));
        assert!(StateDirLock::acquire(&dir).is_err());
        drop(held);

        fs::remove_dir_all(&parent).unwrap();
    }

    #[test]
    fn a_child_process_does_not_keep_the_lock_alive() {
        // The daemon runs subprocesses (a transcriber, a TTS engine), and one
        // can outlive a daemon that is killed outright. If it inherited the
        // lock's descriptor, the lock would outlive the daemon with it and
        // the supervised restart would be refused.
        let dir = tempdir("safehoused-state-lock-test");
        let held = StateDirLock::acquire(&dir).unwrap();
        // The daemon forgets the guard and relies on the kernel closing its
        // descriptor at exit. Explicit unlock on drop would mask a descriptor
        // inherited across exec, so check close-on-exec before dropping it.
        // SAFETY: held owns the open descriptor; F_GETFD only reads its flags.
        let flags = unsafe { libc::fcntl(held.file.as_raw_fd(), libc::F_GETFD) };
        assert_ne!(flags, -1, "reading the lock descriptor flags");
        assert_ne!(
            flags & libc::FD_CLOEXEC,
            0,
            "the lock descriptor must close on exec"
        );
        let mut child = std::process::Command::new("/bin/sh")
            .args(["-c", "exec sleep 30"])
            .spawn()
            .expect("spawning a child while the lock is held");

        drop(held);
        let free = StateDirLock::acquire(&dir);
        child.kill().unwrap();
        child.wait().unwrap();
        free.expect("the lock is free while the former holder's child still runs");

        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn dropping_the_lock_releases_it_while_a_copy_of_its_descriptor_is_open() {
        // A spawned child gets a copy of every descriptor in this process,
        // and the close-on-exec flag closes the copy only when it execs. In
        // between, the copy keeps the lock's open file description alive
        // after the holder is dropped, and a lock that waited for the last
        // copy to close outlived the `StateDirLock` that owned it. That is
        // the intermittent failure of `a_second_acquisition_…` whenever
        // `a_child_process_…` spawned its child in the wrong microseconds
        // (#335). A duplicate is what `fork` hands the child; it is held
        // open here for good, where the real one is closed by `execve`
        // within microseconds.
        let dir = tempdir("safehoused-state-lock-test");
        let held = StateDirLock::acquire(&dir).unwrap();
        let copy = held.file.try_clone().unwrap();

        drop(held);
        let again = StateDirLock::acquire(&dir)
            .expect("the lock goes with its holder, not with the last copy of its descriptor");
        assert!(
            StateDirLock::acquire(&dir).is_err(),
            "and is exclusive again"
        );
        drop(again);
        drop(copy);

        fs::remove_dir_all(&dir).unwrap();
    }
}
