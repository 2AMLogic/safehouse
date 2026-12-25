//! Ownership of the listening socket's filesystem entry.

use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

use tokio::net::{UnixListener, UnixStream};

pub(crate) struct BoundListener {
    // Drop the pathname guard while the listener still holds its inode.
    _path: Option<SocketPath>,
    listener: UnixListener,
}

struct SocketPath {
    path: PathBuf,
    identity: (u64, u64),
    // Keep cooperating daemons out of both the stale-socket reclaim and the
    // check/unlink at shutdown. An explicit socket may span state directories.
    lock: File,
}

fn socket_identity(path: &Path) -> io::Result<Option<(u64, u64)>> {
    let meta = fs::symlink_metadata(path)?;
    Ok(meta
        .file_type()
        .is_socket()
        .then(|| (meta.dev(), meta.ino())))
}

// Leave the lock file in place. Removing it would let the next binder lock
// a new inode while another process still holds the old one.
fn lock_socket(path: &Path) -> io::Result<File> {
    let mut name = path.as_os_str().to_owned();
    name.push(".rpc.lock");
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(name)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "RPC socket lock must be a regular file",
        ));
    }
    file.try_lock().map_err(|err| match err {
        fs::TryLockError::WouldBlock => {
            io::Error::new(io::ErrorKind::AddrInUse, "RPC socket is already in use")
        }
        fs::TryLockError::Error(err) => err,
    })?;
    Ok(file)
}

impl BoundListener {
    pub(super) async fn accept(&self) -> io::Result<UnixStream> {
        self.listener.accept().await.map(|(stream, _)| stream)
    }

    pub(crate) async fn bind(path: &Path) -> io::Result<Self> {
        // Tokio also accepts Linux abstract addresses, which the kernel owns.
        if path.as_os_str().as_encoded_bytes().starts_with(b"\0") {
            return Ok(Self {
                listener: UnixListener::bind(path)?,
                _path: None,
            });
        }

        let lock = lock_socket(path)?;
        let listener = match UnixListener::bind(path) {
            Ok(listener) => listener,
            Err(err) if err.kind() == io::ErrorKind::AddrInUse => {
                let Some(id) = socket_identity(path)? else {
                    return Err(err);
                };
                // A listener from another application (or an older daemon)
                // may own this address without holding our lock.
                let refused = UnixStream::connect(path)
                    .await
                    .is_err_and(|e| e.kind() == io::ErrorKind::ConnectionRefused);
                if !refused || socket_identity(path)? != Some(id) {
                    return Err(err);
                }
                fs::remove_file(path)?;
                UnixListener::bind(path)?
            }
            Err(err) => return Err(err),
        };
        let identity =
            socket_identity(path)?.ok_or_else(|| io::Error::other("bound socket was replaced"))?;
        Ok(Self {
            _path: Some(SocketPath {
                path: path.to_owned(),
                identity,
                lock,
            }),
            listener,
        })
    }
}

impl Drop for SocketPath {
    fn drop(&mut self) {
        if socket_identity(&self.path).ok().flatten() == Some(self.identity) {
            if let Err(err) = fs::remove_file(&self.path) {
                eprintln!("safehoused: removing {}: {err}", self.path.display());
            }
        }
        // A forked child may still hold a copy of the descriptor until exec.
        let _ = self.lock.unlock();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bind_reclaims_only_stale_sockets() {
        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-stale");
        let path = dir.join("sock");

        // A live listener from an older daemon does not hold the socket lock.
        let original = UnixListener::bind(&path).unwrap();
        let id = socket_identity(&path).unwrap();
        assert!(
            matches!(BoundListener::bind(&path).await, Err(e) if e.kind() == io::ErrorKind::AddrInUse)
        );
        assert_eq!(socket_identity(&path).unwrap(), id);
        drop(original);

        // An unclean exit leaves a socket on disk with no listener.
        let owner = BoundListener::bind(&path).await.unwrap();
        assert!(
            matches!(BoundListener::bind(&path).await, Err(e) if e.kind() == io::ErrorKind::AddrInUse)
        );
        tokio::try_join!(UnixStream::connect(&path), owner.accept()).unwrap();
        drop(owner);
        assert!(!path.try_exists().unwrap());
        drop(BoundListener::bind(&path).await.unwrap());
        fs::remove_dir_all(dir).unwrap();
    }
}
