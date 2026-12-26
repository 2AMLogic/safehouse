//! Ownership of the listening socket's filesystem entry.

use std::{
    ffi::{OsStr, OsString},
    fs::{File, TryLockError},
    io,
    os::unix::{ffi::OsStrExt, fs::MetadataExt, net::SocketAddr},
    path::Path,
};

use rustix::fs::{
    linkat, mkdirat, openat, statat, unlinkat, AtFlags, FileType, Mode, OFlags, Stat, CWD,
};
use tokio::net::{UnixListener, UnixStream};

pub(crate) struct BoundListener {
    _path: Option<SocketPath>,
    listener: UnixListener,
}

// Bind privately, then publish a hard link without overwriting anything. The
// private link pins the socket inode even across a crash and is the evidence
// a later lock holder needs to distinguish our stale address from a live peer.
fn ownership_link(socket: &Stat) -> String {
    format!("owned-{}", socket.st_ino)
}

struct SocketPath {
    parent: File,
    name: OsString,
    private: File,
    bound: Option<(String, Stat)>,
}

impl SocketPath {
    fn acquire(path: &Path) -> io::Result<Self> {
        let bytes = path.as_os_str().as_bytes();
        let name = path
            .file_name()
            .filter(|name| bytes.ends_with(name.as_bytes()))
            .ok_or(io::ErrorKind::InvalidInput)?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let directory = OFlags::DIRECTORY | OFlags::CLOEXEC;
        // Traversing a configured socket directory requires search permission.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let search = OFlags::PATH;
        #[cfg(target_vendor = "apple")]
        let search = OFlags::from_bits_retain(libc::O_SEARCH as _);
        #[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
        let search = OFlags::RDONLY;
        let parent = File::from(openat(CWD, parent, directory | search, Mode::empty())?);
        let mut sidecar = name.to_owned();
        sidecar.push(".safehoused-rpc");
        match mkdirat(&parent, &sidecar, Mode::RWXU) {
            Ok(()) | Err(rustix::io::Errno::EXIST) => {}
            Err(e) => return Err(e.into()),
        }
        let private = File::from(openat(
            &parent,
            &sidecar,
            directory | OFlags::RDONLY | OFlags::NOFOLLOW,
            Mode::empty(),
        )?);
        let metadata = private.metadata()?;
        // SAFETY: geteuid takes no arguments and has no preconditions.
        if metadata.uid() != unsafe { libc::geteuid() } || metadata.mode() & 0o077 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "RPC ownership directory must be owner-only",
            ));
        }
        private.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => io::Error::from(io::ErrorKind::AddrInUse),
            TryLockError::Error(err) => err,
        })?;
        Ok(Self {
            parent,
            name: name.to_owned(),
            private,
            bound: None,
        })
    }

    fn reclaim(&self) -> io::Result<()> {
        let public = match statat(&self.parent, &self.name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(st) if FileType::from_raw_mode(st.st_mode) == FileType::Socket => st,
            Ok(_) => return Err(io::ErrorKind::AddrInUse.into()),
            Err(rustix::io::Errno::NOENT) => return Ok(()),
            Err(err) => return Err(err.into()),
        };
        // Only the inode-specific link installed before publication proves
        // ownership. A refused connection can still belong to a live process.
        let owned = ownership_link(&public);
        if same_entry(&self.private, OsStr::new(&owned), &public)? {
            self.remove_pair(OsStr::new(&owned), &public)
        } else {
            Err(io::ErrorKind::AddrInUse.into())
        }
    }

    fn remove_pair(&self, private_name: &OsStr, id: &Stat) -> io::Result<()> {
        // Keep the private link if unlinking the public entry fails. A restart
        // can then reclaim it once access to the socket directory is restored.
        for (dir, name) in [
            (&self.parent, self.name.as_os_str()),
            (&self.private, private_name),
        ] {
            if same_entry(dir, name, id)? {
                unlinkat(dir, name, AtFlags::empty())?;
            }
        }
        Ok(())
    }

    fn publish(&mut self) -> io::Result<UnixListener> {
        self.reclaim()?;
        // An interrupted bind or a replaced public socket can leave an
        // unpaired private entry. Leave it alone and use the next free name.
        for slot in 0_u64.. {
            let name = format!("listener-{slot}");
            let listener = match bind_private(&self.private, &name) {
                Err(err) if err.kind() == io::ErrorKind::AddrInUse => continue,
                result => result?,
            };
            let id = statat(&self.private, &name, AtFlags::SYMLINK_NOFOLLOW)?;
            let owned = ownership_link(&id);
            self.bound = Some((name.clone(), id));
            linkat(
                &self.private,
                &name,
                &self.private,
                &owned,
                AtFlags::empty(),
            )?;
            self.bound = Some((owned.clone(), id));
            unlinkat(&self.private, &name, AtFlags::empty())?;
            linkat(
                &self.private,
                &owned,
                &self.parent,
                &self.name,
                AtFlags::empty(),
            )
            .map_err(|err| match err {
                rustix::io::Errno::EXIST => io::Error::from(io::ErrorKind::AddrInUse),
                err => err.into(),
            })?;
            return Ok(listener);
        }
        Err(io::Error::other("no free private RPC socket name"))
    }
}

fn same_entry(dir: &File, name: &OsStr, expected: &Stat) -> io::Result<bool> {
    match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) => Ok((st.st_dev, st.st_ino) == (expected.st_dev, expected.st_ino)),
        Err(rustix::io::Errno::NOENT) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

impl Drop for SocketPath {
    fn drop(&mut self) {
        if let Some((private_name, id)) = &self.bound {
            if let Err(err) = self.remove_pair(OsStr::new(private_name), id) {
                eprintln!("safehoused: removing RPC socket {:?}: {err}", self.name);
            }
        }
        // A forked child may still hold a copy of the descriptor until exec.
        let _ = self.private.unlock();
    }
}

// Linux has no bindat(2). procfs resolves the directory descriptor at bind,
// including when an operator has renamed the directory in the meantime.
#[cfg(not(target_vendor = "apple"))]
fn bind_private(dir: &File, name: &str) -> io::Result<UnixListener> {
    use std::os::fd::AsRawFd;
    UnixListener::bind(format!("/proc/self/fd/{}/{name}", dir.as_raw_fd()))
}

#[cfg(target_vendor = "apple")]
fn bind_private(dir: &File, name: &str) -> io::Result<UnixListener> {
    use std::os::{fd::AsRawFd, unix::net::UnixListener as StdListener};

    unsafe extern "C" {
        fn pthread_fchdir_np(fd: libc::c_int) -> libc::c_int;
    }
    // Darwin has a per-thread working directory. Use a dedicated thread so
    // the relative bind never changes a Tokio worker's or the process's cwd.
    let listener = std::thread::scope(|s| -> io::Result<_> {
        std::thread::Builder::new()
            .spawn_scoped(s, || {
                // SAFETY: the scope keeps the open directory alive through bind.
                if unsafe { pthread_fchdir_np(dir.as_raw_fd()) } == -1 {
                    return Err(io::Error::last_os_error());
                }
                StdListener::bind(name)
            })?
            .join()
            .map_err(|_| io::Error::other("RPC bind thread panicked"))?
    })?;
    listener.set_nonblocking(true)?;
    UnixListener::from_std(listener)
}

impl BoundListener {
    pub(super) async fn accept(&self) -> io::Result<UnixStream> {
        self.listener.accept().await.map(|(stream, _)| stream)
    }

    pub(crate) fn bind(path: &Path) -> io::Result<Self> {
        // Tokio also accepts Linux abstract addresses, which the kernel owns.
        if path.as_os_str().as_encoded_bytes().starts_with(b"\0") {
            return Ok(Self {
                listener: UnixListener::bind(path)?,
                _path: None,
            });
        }
        // The published pathname must itself be a valid client address.
        SocketAddr::from_pathname(path)?;
        let mut guard = SocketPath::acquire(path)?;
        let listener = guard.publish()?;
        Ok(Self {
            _path: Some(guard),
            listener,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, future::Future, time::Duration};

    async fn assert_accepts<T>(path: &Path, accept: impl Future<Output = io::Result<T>>) {
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::try_join!(UnixStream::connect(path), accept)
        })
        .await
        .expect("the expected listener did not accept the connection")
        .unwrap();
    }

    #[tokio::test]
    async fn refused_connection_does_not_displace_a_live_owner() {
        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-refused");
        let path = dir.join("sock");
        // Between bind and listen, a live stream socket refuses connections on
        // both Linux and macOS. This gives the same errno as a full macOS queue.
        let owner = tokio::net::UnixSocket::new_stream().unwrap();
        owner.bind(&path).unwrap();
        assert_eq!(
            UnixStream::connect(&path).await.unwrap_err().kind(),
            io::ErrorKind::ConnectionRefused
        );
        assert!(
            matches!(BoundListener::bind(&path), Err(e) if e.kind() == io::ErrorKind::AddrInUse)
        );
        let listener = owner.listen(1).unwrap();
        assert_accepts(&path, listener.accept()).await;
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn bind_and_cleanup_follow_the_open_directory_across_a_handoff() {
        use std::os::unix::fs::symlink;

        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-handoff");
        let state = dir.join("state");
        let link = dir.join("current");
        fs::create_dir(&state).unwrap();
        symlink(&state, &link).unwrap();
        let owner = BoundListener::bind(&link.join("sock")).unwrap();
        let mut starting = SocketPath::acquire(&link.join("starting")).unwrap();
        let retired = dir.join("retired");
        fs::rename(&state, &retired).unwrap();
        let next = dir.join("next");
        fs::create_dir(&next).unwrap();
        fs::remove_file(&link).unwrap();
        symlink(&next, &link).unwrap();
        let replacement = UnixListener::bind(next.join("sock")).unwrap();

        let listener = starting.publish().unwrap();
        assert_accepts(&retired.join("starting"), listener.accept()).await;
        assert!(!link.join("starting").try_exists().unwrap());
        drop(starting);
        assert!(!retired.join("starting").try_exists().unwrap());

        drop(owner);
        assert!(!retired.join("sock").try_exists().unwrap());
        assert_accepts(&link.join("sock"), replacement.accept()).await;
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn a_foreign_sidecar_directory_keeps_its_listener() {
        use std::os::unix::fs::DirBuilderExt;
        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-sidecar");
        let private = dir.join("sock.safehoused-rpc");
        fs::DirBuilder::new().mode(0o700).create(&private).unwrap();
        let other = private.join("listener-0");
        let listener = UnixListener::bind(&other).unwrap();
        let path = dir.join("sock");
        fs::hard_link(&other, &path).unwrap();
        assert!(
            matches!(BoundListener::bind(&path), Err(e) if e.kind() == io::ErrorKind::AddrInUse)
        );
        assert_accepts(&path, listener.accept()).await;
        fs::remove_file(&path).unwrap();
        let owner = BoundListener::bind(&path).unwrap();
        assert_accepts(&dir.join("sock"), owner.accept()).await;
        drop(owner);
        assert_accepts(&other, listener.accept()).await;
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn restart_reclaims_only_its_own_stale_socket() {
        // Exit without running Drop, like a daemon killed by its supervisor.
        const CHILD_PATH: &str = "SAFEHOUSE_TEST_CRASH_SOCKET";
        if let Some(path) = std::env::var_os(CHILD_PATH) {
            let _owner = BoundListener::bind(Path::new(&path)).unwrap();
            std::process::exit(0);
        }

        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-stale");
        let path = dir.join("sock");
        let crash = || {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "rpc::socket::tests::restart_reclaims_only_its_own_stale_socket",
                ])
                .env(CHILD_PATH, &path)
                .status()
                .unwrap();
            assert!(status.success());
            assert!(path.exists());
        };
        crash();
        let owner = BoundListener::bind(&path).unwrap();
        assert!(
            matches!(BoundListener::bind(&path), Err(e) if e.kind() == io::ErrorKind::AddrInUse)
        );
        assert_accepts(&path, owner.accept()).await;
        drop(owner);
        assert!(!path.try_exists().unwrap());

        // Even our own crash record cannot authorize removing a replacement.
        crash();
        fs::remove_file(&path).unwrap();
        let foreign = UnixListener::bind(&path).unwrap();
        assert!(
            matches!(BoundListener::bind(&path), Err(e) if e.kind() == io::ErrorKind::AddrInUse)
        );
        assert_accepts(&path, foreign.accept()).await;
        fs::remove_dir_all(dir).unwrap();
    }
}
