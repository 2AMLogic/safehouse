use std::{os::unix::fs::PermissionsExt, path::PathBuf};

use tempfile::TempDir;

/// A fresh mode-0700 directory under `/tmp`, and the `daemon.sock` meant to
/// be bound inside it. Keep the `TempDir` for as long as the path is in use:
/// its drop removes the directory with the socket in it, on the unwind from
/// a failed assertion too. Nothing else is removed, because the directory
/// was created here and named by nobody else.
///
/// `/tmp` rather than the caller's `TMPDIR`, which can be longer than the
/// 108 bytes `sun_path` holds (#636).
pub fn socket_dir() -> (TempDir, PathBuf) {
    let dir = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")
        .unwrap();
    let socket = dir.path().join("daemon.sock");
    (dir, socket)
}
