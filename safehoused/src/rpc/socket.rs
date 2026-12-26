//! Ownership of the listening socket's filesystem entry.

use std::{
    ffi::{OsStr, OsString},
    fs::{File, TryLockError},
    io,
    os::unix::{ffi::OsStrExt, fs::MetadataExt, net::SocketAddr},
    path::Path,
};

use rustix::fs::{
    fstat, linkat, mkdirat, openat, statat, unlinkat, AtFlags, FileType, Mode, OFlags, Stat, CWD,
};
use tokio::net::{UnixListener, UnixStream};

pub(crate) struct BoundListener {
    _path: Option<SocketPath>,
    listener: UnixListener,
}

// Writers of the public name must be serialized. POSIX has no "unlink only if
// this is still my inode", so cleanup's check and unlink are two syscalls. A
// daemon holds an exclusive flock on `<socket>.safehoused-rpc` from before bind
// until after cleanup. Anything else that publishes at the same path must take
// that lock too, or start only after this daemon has exited.
//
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
        let parent = File::from(openat(
            CWD,
            parent,
            directory | search_access(),
            Mode::empty(),
        )?);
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
        let stage = Staging::create(&self.parent, &self.name)?;
        let listener = bind_private(&stage.dir, STAGED)?;
        let id = statat(&stage.dir, STAGED, AtFlags::SYMLINK_NOFOLLOW)?;
        let owned = ownership_link(&id);
        linkat(&stage.dir, STAGED, &self.private, &owned, AtFlags::empty())?;
        self.bound = Some((owned.clone(), id));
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
        Ok(listener)
    }
}

// Traversing a configured socket directory requires search permission only.
fn search_access() -> OFlags {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let search = OFlags::PATH;
    #[cfg(target_vendor = "apple")]
    let search = OFlags::from_bits_retain(libc::O_SEARCH as _);
    #[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
    let search = OFlags::RDONLY;
    search
}

const STAGED: &str = "listener";

/// An owner-only directory, new for each bind, where the socket inode is made.
/// A socket takes its ACL and group from the directory it is created in, and
/// keeps them when linked elsewhere. A new child of the public parent carries
/// the parent's current policy; a directory kept across restarts would not.
struct Staging<'a> {
    parent: &'a File,
    name: OsString,
    dir: File,
}

impl<'a> Staging<'a> {
    fn create(parent: &'a File, socket: &OsStr) -> io::Result<Self> {
        for slot in 0_u64.. {
            let mut name = socket.to_owned();
            name.push(format!(".safehoused-rpc-new-{slot}"));
            // Only a successful mkdir establishes ownership of this slot.
            match mkdirat(parent, &name, Mode::RWXU) {
                Ok(()) => {}
                Err(rustix::io::Errno::EXIST) => continue,
                Err(err) => return Err(err.into()),
            }
            let flags = OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
            let dir = File::from(openat(
                parent,
                &name,
                flags | search_access(),
                Mode::empty(),
            )?);
            return Ok(Self { parent, name, dir });
        }
        Err(io::Error::other("no free RPC staging directory name"))
    }
}

impl Drop for Staging<'_> {
    fn drop(&mut self) {
        let _ = unlinkat(&self.dir, STAGED, AtFlags::empty());
        let Ok(id) = fstat(&self.dir) else {
            return;
        };
        if matches!(same_entry(self.parent, &self.name, &id), Ok(true)) {
            let _ = unlinkat(self.parent, &self.name, AtFlags::REMOVEDIR);
        }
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
    async fn bind_preserves_an_existing_empty_staging_directory() {
        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-stage");
        let occupied = dir.join("sock.safehoused-rpc-new-0");
        fs::create_dir(&occupied).unwrap();
        let inode = fs::metadata(&occupied).unwrap().ino();

        let path = dir.join("sock");
        let owner = BoundListener::bind(&path).unwrap();
        assert_eq!(fs::metadata(&occupied).unwrap().ino(), inode);
        assert_accepts(&path, owner.accept()).await;
        drop(owner);
        assert_eq!(fs::metadata(&occupied).unwrap().ino(), inode);
        assert!(!dir.join("sock.safehoused-rpc-new-1").try_exists().unwrap());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn staging_cleanup_preserves_a_replacement_directory() {
        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-stage-replaced");
        let parent = File::open(&dir).unwrap();
        let stage = Staging::create(&parent, OsStr::new("sock")).unwrap();
        let path = dir.join(&stage.name);
        fs::rename(&path, dir.join("retired")).unwrap();
        fs::create_dir(&path).unwrap();
        drop(stage);
        assert!(path.is_dir());
        fs::remove_dir_all(dir).unwrap();
    }

    /// A restart must apply the parent's policy as it is now, as a direct bind
    /// would, rather than the one in force at the first boot.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn every_bind_applies_the_parents_current_default_acl() {
        // A umask is process-wide. Run each case alone so neither this test nor
        // other tests creating files can affect one another's permissions.
        const CHILD_UMASK: &str = "SAFEHOUSE_TEST_SOCKET_UMASK";
        let Ok(mask) = std::env::var(CHILD_UMASK) else {
            for mask in ["0022", "0002"] {
                let status = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "rpc::socket::tests::every_bind_applies_the_parents_current_default_acl",
                    ])
                    .env(CHILD_UMASK, mask)
                    .status()
                    .unwrap();
                assert!(status.success(), "ACL test failed under umask {mask}");
            }
            return;
        };
        let mask = u32::from_str_radix(&mask, 8).unwrap();
        // SAFETY: umask only changes file creation permissions in this child.
        unsafe { libc::umask(mask) };

        /// `system.posix_acl_default` in its on-disk form: version 2, then
        /// (tag, permissions, id) for owner, owning group and other.
        fn set_default_acl(dir: &Path, group: u16) {
            let mut acl = 2_u32.to_le_bytes().to_vec();
            for (tag, perm) in [(0x01_u16, 7_u16), (0x04, group), (0x20, 0)] {
                acl.extend(tag.to_le_bytes());
                acl.extend(perm.to_le_bytes());
                acl.extend(u32::MAX.to_le_bytes());
            }
            rustix::fs::setxattr(
                dir,
                "system.posix_acl_default",
                &acl,
                rustix::fs::XattrFlags::empty(),
            )
            .unwrap();
        }

        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-acl");
        let path = dir.join("sock");
        let direct = dir.join("direct");
        for group in [0, 7, 0] {
            set_default_acl(&dir, group);
            let reference = UnixListener::bind(&direct).unwrap();
            let expected = fs::metadata(&direct).unwrap().mode() & 0o777;
            drop(reference);
            fs::remove_file(&direct).unwrap();

            let owner = BoundListener::bind(&path).unwrap();
            let mode = fs::metadata(&path).unwrap().mode() & 0o777;
            assert_eq!(mode, expected, "umask {mask:04o}, group ACL {group:o}");
            assert_eq!(mode & 0o020 != 0, group == 7 && mask == 0o002);
            assert_accepts(&path, owner.accept()).await;
            drop(owner);
        }
        // Only the persistent ownership directory is left behind.
        let left: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(left, ["sock.safehoused-rpc"]);
        fs::remove_dir_all(dir).unwrap();
    }

    /// The handoff an external writer of the public name has to follow.
    #[tokio::test]
    async fn a_writer_holding_the_sidecar_lock_publishes_after_cleanup() {
        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-lock");
        let path = dir.join("sock");
        let owner = BoundListener::bind(&path).unwrap();
        let sidecar = File::open(dir.join("sock.safehoused-rpc")).unwrap();
        assert!(matches!(sidecar.try_lock(), Err(TryLockError::WouldBlock)));
        let writer = std::thread::spawn({
            let path = path.clone();
            move || {
                sidecar.lock().unwrap();
                // Cleanup is complete by the time the lock is granted.
                let listener = std::os::unix::net::UnixListener::bind(path).unwrap();
                (sidecar, listener)
            }
        });
        drop(owner);
        let (_lock, replacement) = writer.join().unwrap();
        replacement.set_nonblocking(true).unwrap();
        let replacement = UnixListener::from_std(replacement).unwrap();
        assert_accepts(&path, replacement.accept()).await;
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
