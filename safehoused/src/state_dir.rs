//! Owner-only permissions for the state the daemon writes (#310).
//!
//! `<state_dir>/session.json` holds the device's Matrix access token in
//! cleartext, and the directory also holds the mailbox's decrypted message
//! bodies. The README asks operators to keep the directory owner-only and
//! `scripts/install.sh` does that once, at first install. This module makes
//! the daemon hold the rule itself, at every boot, whatever umask it was
//! started under and whoever created the directory.
//!
//! Deliberately not a process-wide `umask`: that would also change the mode
//! of a `socket_path` the operator shares with other users and of the egress
//! `sink_path` file. Only `state_dir` itself and the session blob are touched;
//! everything else inside is covered by the directory's mode.

use std::{
    fs,
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};

/// Permission bits that give group or other any access.
const GROUP_OTHER: u32 = 0o077;

/// The session blob inside `state_dir`: the device's Matrix access token.
pub fn session_path(state_dir: &Path) -> PathBuf {
    state_dir.join("session.json")
}

/// Make `state_dir` exist and be owner-only, and take group/other access off
/// an existing session blob. Run at every boot, before the store is opened.
///
/// Returns one line for the caller to log per mode that changed or could not
/// be changed; empty when nothing needed changing. A mode that cannot be
/// changed (the daemon does not own the path) is reported, not fatal: the
/// daemon ran with that mode before, and refusing to boot would take down a
/// host over something its operator has to fix anyway.
pub fn prepare(state_dir: &Path) -> Result<Vec<String>> {
    prepare_with(state_dir, &|path, mode| {
        fs::set_permissions(path, fs::Permissions::from_mode(mode))
    })
}

/// [`prepare`] with the `chmod` injected, so the cannot-change path is
/// testable without a file some other user owns.
fn prepare_with(
    state_dir: &Path,
    chmod: &dyn Fn(&Path, u32) -> io::Result<()>,
) -> Result<Vec<String>> {
    create_owner_only(state_dir)
        .with_context(|| format!("creating state_dir {}", state_dir.display()))?;
    let mut notes = Vec::new();
    tighten(state_dir, chmod, &mut notes);
    tighten(&session_path(state_dir), chmod, &mut notes);
    Ok(notes)
}

/// Create a missing `dir` at 0700. Missing ancestors get the process default
/// instead: only the configured directory is the daemon's to restrict, and a
/// shared `socket_path` may sit beside it under the same parent.
fn create_owner_only(dir: &Path) -> io::Result<()> {
    match fs::metadata(dir) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        // Already there, or unreadable for a reason the store will report.
        _ => return Ok(()),
    }
    if let Some(parent) = dir.parent() {
        fs::create_dir_all(parent)?;
    }
    match fs::DirBuilder::new().mode(0o700).create(dir) {
        Err(err) if err.kind() != io::ErrorKind::AlreadyExists => Err(err),
        _ => Ok(()),
    }
}

/// `chmod go-rwx` an existing `path` that needs it, noting what happened.
/// Owner bits are left alone: this only ever removes access.
fn tighten(path: &Path, chmod: &dyn Fn(&Path, u32) -> io::Result<()>, notes: &mut Vec<String>) {
    let Ok(meta) = fs::metadata(path) else {
        return; // not there (a cold start's session blob), or the store's error to report
    };
    let mode = meta.permissions().mode() & 0o7777;
    if mode & GROUP_OTHER == 0 {
        return;
    }
    let tightened = mode & !GROUP_OTHER;
    let shown = path.display();
    notes.push(match chmod(path, tightened) {
        Ok(()) => format!(
            "{shown} was accessible by group/other (mode {mode:03o}); \
             tightened to {tightened:03o}"
        ),
        Err(err) => format!(
            "warning: {shown} is accessible by group/other (mode {mode:03o}) \
             and could not be tightened: {err}"
        ),
    });
}

/// Persist the session blob at `session_path`, replacing it atomically. The
/// temporary file is created at 0600 before the token is written into it, so
/// the token never sits in a file at the process umask's mode.
pub fn write_session(session_path: &Path, contents: &str) -> io::Result<()> {
    let tmp = session_path.with_extension("json.tmp");
    // `mode` below only applies to a file this call creates, so a leftover
    // from an interrupted cold start must go rather than be reused.
    match fs::remove_file(&tmp) {
        Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err),
        _ => {}
    }
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    file.write_all(contents.as_bytes())?;
    drop(file);
    fs::rename(&tmp, session_path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        os::unix::{fs::PermissionsExt, net::UnixListener},
        sync::{Mutex, MutexGuard},
    };

    /// Pins the process umask to 022 — the common default, under which the
    /// old code made a 755 directory and a 644 token file — so these tests
    /// mean the same thing whatever umask `cargo test` was started under
    /// (under 077 the creation test would pass without the fix). The umask
    /// is process-wide, so the guard also serializes the tests that pin it;
    /// a test elsewhere that creates a file meanwhile gets 022's ordinary
    /// modes, and none of them asserts a mode it did not set itself.
    struct Umask022 {
        previous: libc::mode_t,
        _serial: MutexGuard<'static, ()>,
    }

    impl Umask022 {
        fn pin() -> Self {
            static SERIAL: Mutex<()> = Mutex::new(());
            let serial = SERIAL
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            // SAFETY: `umask` only swaps the calling process's file mode
            // creation mask; it cannot fail and touches no memory.
            let previous = unsafe { libc::umask(0o022) };
            Self {
                previous,
                _serial: serial,
            }
        }
    }

    impl Drop for Umask022 {
        fn drop(&mut self) {
            // SAFETY: as in `pin`.
            unsafe { libc::umask(self.previous) };
        }
    }

    /// A scratch directory removed when the test ends.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            Self(crate::test_support::tempdir("safehoused-state-test"))
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// The permission bits in octal, so a failed assertion reads as a mode.
    fn mode(path: &Path) -> String {
        format!(
            "{:03o}",
            fs::metadata(path).unwrap().permissions().mode() & 0o7777
        )
    }

    fn chmod(path: &Path, mode: u32) {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    /// A state directory at 775 holding a session blob at 664: what a daemon
    /// started by hand under umask 002 leaves behind.
    fn loose_state(scratch: &Scratch) -> PathBuf {
        let state = scratch.0.join("state");
        fs::create_dir(&state).unwrap();
        chmod(&state, 0o775);
        let session = session_path(&state);
        fs::write(&session, "{\"access_token\":\"old\"}").unwrap();
        chmod(&session, 0o664);
        state
    }

    #[test]
    fn a_missing_state_dir_is_created_owner_only_and_the_session_written_at_0600() {
        let _umask = Umask022::pin();
        let scratch = Scratch::new();
        let parent = scratch.0.join("lib");
        let state = parent.join("safehoused");

        let notes = prepare(&state).unwrap();

        assert_eq!(notes, Vec::<String>::new(), "creating is not a mode change");
        assert_eq!(mode(&state), "700");
        // Only the configured directory is restricted: an ancestor created on
        // the way keeps the process default, since a shared `socket_path` may
        // sit beside `state_dir` under it.
        assert_eq!(mode(&parent), "755");

        let session = session_path(&state);
        write_session(&session, "{\"access_token\":\"t\"}").unwrap();

        assert_eq!(mode(&session), "600");
        assert_eq!(
            fs::read_to_string(&session).unwrap(),
            "{\"access_token\":\"t\"}"
        );
        assert!(!session.with_extension("json.tmp").exists());

        // The next boot finds nothing to change and says nothing.
        assert_eq!(prepare(&state).unwrap(), Vec::<String>::new());
        assert_eq!(mode(&state), "700");
        assert_eq!(mode(&session), "600");
    }

    #[test]
    fn a_loose_state_dir_and_session_are_tightened_with_one_line_each() {
        let _umask = Umask022::pin();
        let scratch = Scratch::new();
        let state = loose_state(&scratch);
        let session = session_path(&state);

        let notes = prepare(&state).unwrap();

        assert_eq!(mode(&state), "700");
        assert_eq!(mode(&session), "600");
        assert_eq!(
            fs::read_to_string(&session).unwrap(),
            "{\"access_token\":\"old\"}"
        );
        assert_eq!(
            notes,
            [
                format!(
                    "{} was accessible by group/other (mode 775); tightened to 700",
                    state.display()
                ),
                format!(
                    "{} was accessible by group/other (mode 664); tightened to 600",
                    session.display()
                ),
            ]
        );

        // A repeat boot changes nothing and logs nothing.
        assert_eq!(prepare(&state).unwrap(), Vec::<String>::new());
        assert_eq!(mode(&state), "700");
        assert_eq!(mode(&session), "600");
    }

    #[test]
    fn a_leftover_loose_temp_file_does_not_lend_its_mode_to_the_session() {
        let _umask = Umask022::pin();
        let scratch = Scratch::new();
        let state = scratch.0.join("state");
        prepare(&state).unwrap();
        let session = session_path(&state);
        // An interrupted cold start from before this module existed.
        let tmp = session.with_extension("json.tmp");
        fs::write(&tmp, "partial").unwrap();
        chmod(&tmp, 0o664);

        write_session(&session, "{\"access_token\":\"t\"}").unwrap();

        assert_eq!(mode(&session), "600");
        assert_eq!(
            fs::read_to_string(&session).unwrap(),
            "{\"access_token\":\"t\"}"
        );
        assert!(!tmp.exists());
    }

    #[test]
    fn a_shared_socket_outside_state_dir_keeps_its_mode() {
        let _umask = Umask022::pin();
        let scratch = Scratch::new();
        // The operator's `socket_path`, deliberately reachable by other users.
        let shared = scratch.0.join("run");
        fs::create_dir(&shared).unwrap();
        chmod(&shared, 0o755);
        let socket = shared.join("safehoused.sock");
        let _listener = UnixListener::bind(&socket).unwrap();
        chmod(&socket, 0o666);
        let state = loose_state(&scratch);

        let notes = prepare(&state).unwrap();
        write_session(&session_path(&state), "{\"access_token\":\"t\"}").unwrap();

        assert_eq!(notes.len(), 2, "{notes:?}");
        assert_eq!(mode(&socket), "666");
        assert_eq!(mode(&shared), "755");
        // And the step is not a process-wide umask in disguise: a file created
        // elsewhere afterwards (the egress `sink_path`, a socket bound later)
        // still gets the process default.
        let sink = shared.join("feed.jsonl");
        fs::write(&sink, "").unwrap();
        assert_eq!(mode(&sink), "644");
    }

    #[test]
    fn a_mode_that_cannot_be_changed_is_reported_and_the_boot_continues() {
        let _umask = Umask022::pin();
        let scratch = Scratch::new();
        let state = loose_state(&scratch);
        let session = session_path(&state);
        // What `chmod` answers for a path the daemon's user does not own.
        let not_owner = |_: &Path, _: u32| Err(io::Error::from(io::ErrorKind::PermissionDenied));

        let notes = prepare_with(&state, &not_owner).unwrap();

        assert_eq!(mode(&state), "775");
        assert_eq!(mode(&session), "664");
        assert_eq!(
            notes,
            [
                format!(
                    "warning: {} is accessible by group/other (mode 775) \
                     and could not be tightened: permission denied",
                    state.display()
                ),
                format!(
                    "warning: {} is accessible by group/other (mode 664) \
                     and could not be tightened: permission denied",
                    session.display()
                ),
            ]
        );
    }
}
