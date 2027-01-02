use std::{fs, os::unix::fs::PermissionsExt};

/// A private attachment directory, removed on drop. Staging checks every
/// ancestor, so avoid shared parents of TMPDIR and group access under umask 0002.
pub(crate) fn fresh_base() -> tempfile::TempDir {
    tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(fs::canonicalize("/tmp").unwrap())
        .unwrap()
}
