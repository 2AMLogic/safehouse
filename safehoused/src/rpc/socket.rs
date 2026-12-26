//! Ownership of the listening socket's filesystem entry.

use std::{
    ffi::{OsStr, OsString},
    fs::{File, TryLockError},
    io,
    os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, PermissionsExt},
        net::SocketAddr,
    },
    path::Path,
};

use rustix::fs::{
    fstat, linkat, mkdirat, openat, statat, unlinkat, AtFlags, FileType, Mode, OFlags, Stat, CWD,
};
use tokio::net::{UnixListener, UnixSocket, UnixStream};

#[cfg(target_vendor = "apple")]
mod darwin;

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
        let anchor = open_private_dir(&parent, &sidecar, 0o700)?;
        // flock needs a readable descriptor. Reopen the directory we checked.
        let private = File::from(openat(
            &anchor,
            ".",
            directory | OFlags::RDONLY,
            Mode::empty(),
        )?);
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
            unlink_if_same(dir, name, id, AtFlags::empty())?;
        }
        Ok(())
    }

    fn publish(&mut self) -> io::Result<UnixListener> {
        self.reclaim()?;
        let socket = UnixSocket::new_stream()?;
        let mut stage = Staging::create(self)?;
        let id = stage.bind(&socket)?;
        // Ask for the kernel's maximum queue, as UnixListener::bind does.
        let listener = socket.listen(i32::MAX as u32)?;
        let owned = ownership_link(&id);
        linkat(&stage.dir, STAGED, &self.private, &owned, AtFlags::empty())?;
        drop(stage);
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

/// Repair missing owner permissions only after checking the opened helper.
fn open_private_dir(parent: &File, name: &OsStr, owner_mode: u32) -> io::Result<File> {
    let flags = OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let opened = openat(parent, name, flags | search_access(), Mode::empty());
    // Darwin checks search access at open. A readable directory can still
    // be opened for fchmod when its inherited mode lacks search permission.
    #[cfg(target_vendor = "apple")]
    let opened = match opened {
        Err(rustix::io::Errno::ACCESS) => {
            openat(parent, name, flags | OFlags::RDONLY, Mode::empty())
        }
        result => result,
    };
    let dir = File::from(opened?);
    let metadata = dir.metadata()?;
    // SAFETY: geteuid takes no arguments and has no preconditions.
    if metadata.uid() != unsafe { libc::geteuid() } || metadata.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "RPC helper directory must be owner-only",
        ));
    }
    #[cfg(target_vendor = "apple")]
    darwin::require_private(&dir)?;
    if metadata.mode() & owner_mode != owner_mode {
        let permissions = std::fs::Permissions::from_mode(metadata.mode() | owner_mode);
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            // O_PATH can open even mode 0000. chmod through procfs targets
            // that inode, including on kernels that lack fchmodat2.
            std::fs::set_permissions(proc_fd_path(&dir), permissions)?;
        }
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        dir.set_permissions(permissions)?;
    }
    Ok(dir)
}

const STAGED: &str = "listener";

/// The bound inode takes its ACL and group from this fresh directory.
/// Create it in the locked sidecar so creation and cleanup share a namespace
/// that is owner-only and protected by the publisher's lock.
struct Staging<'a> {
    path: &'a SocketPath,
    name: OsString,
    id: Stat,
    dir: File,
    bound: Option<Stat>,
}

impl<'a> Staging<'a> {
    fn create(path: &'a SocketPath) -> io::Result<Self> {
        let private = &path.private;
        for slot in 0_u64.. {
            let name = OsString::from(format!("new-{slot}"));
            match mkdirat(private, &name, Mode::RWXU) {
                Ok(()) => {}
                Err(rustix::io::Errno::EXIST) => continue,
                Err(err) => return Err(err.into()),
            }
            // A failed open can still remove the slot just created using
            // the already open, locked sidecar.
            let (dir, id) = open_private_dir(private, &name, 0o300)
                .and_then(|dir| {
                    let id = fstat(&dir)?;
                    Ok((dir, id))
                })
                .inspect_err(|_| {
                    let _ = unlinkat(private, &name, AtFlags::REMOVEDIR);
                })?;
            let stage = Self {
                path,
                name,
                id,
                dir,
                bound: None,
            };
            stage.inherit_socket_policy()?;
            return Ok(stage);
        }
        Err(io::Error::other("no free RPC staging directory name"))
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn inherit_socket_policy(&self) -> io::Result<()> {
        use rustix::{buffer::spare_capacity, fs::XattrFlags, io::Errno};
        const DEFAULT_ACL: &str = "system.posix_acl_default";
        // The sidecar can predate the parent's current ACL. Copy the current
        // default ACL so the kernel applies it and the umask at bind.
        let parent = &self.path.parent;
        let stage = proc_fd_path(&self.dir);
        let mut acl = Vec::with_capacity(64 * 1024);
        match rustix::fs::getxattr(proc_fd_path(parent), DEFAULT_ACL, spare_capacity(&mut acl)) {
            Ok(_) => rustix::fs::setxattr(&stage, DEFAULT_ACL, &acl, XattrFlags::empty())?,
            Err(Errno::NODATA | Errno::NOTSUP) => {
                match rustix::fs::removexattr(&stage, DEFAULT_ACL) {
                    Ok(()) | Err(Errno::NODATA | Errno::NOTSUP) => {}
                    Err(err) => return Err(err.into()),
                }
            }
            Err(err) => return Err(err.into()),
        }

        let parent = parent.metadata()?;
        let current = self.dir.metadata()?;
        let setgid = parent.mode() & 0o2000;
        if setgid != 0 && parent.gid() != current.gid() {
            rustix::fs::chown(&stage, None, Some(rustix::fs::Gid::from_raw(parent.gid())))?;
        }
        let mode = self.dir.metadata()?.mode();
        if mode & 0o2000 != setgid {
            std::fs::set_permissions(
                stage,
                std::fs::Permissions::from_mode((mode & !0o2000) | setgid),
            )?;
        }
        Ok(())
    }

    #[cfg(target_vendor = "apple")]
    fn inherit_socket_policy(&self) -> io::Result<()> {
        let parent = &self.path.parent;
        let group = parent.metadata()?.gid();
        if self.dir.metadata()?.gid() != group {
            rustix::fs::fchown(&self.dir, None, Some(rustix::fs::Gid::from_raw(group)))?;
        }
        darwin::inherit_socket_acl(parent, &self.dir)
    }

    #[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
    fn inherit_socket_policy(&self) -> io::Result<()> {
        Ok(())
    }

    fn bind(&mut self, socket: &UnixSocket) -> io::Result<Stat> {
        bind_private(socket, &self.dir)?;
        let id = statat(&self.dir, STAGED, AtFlags::SYMLINK_NOFOLLOW)?;
        // bind created the entry. A later listen or publication failure can
        // now clean it up using the same identity check as normal shutdown.
        self.bound = Some(id);
        // chmod can clear setgid on a helper whose group the daemon does
        // not belong to. Publishing a group-writable socket with a different
        // owning group would grant access to the wrong clients.
        let parent = self.path.parent.metadata()?;
        if parent.mode() & 0o2000 != 0 && id.st_gid != parent.gid() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "RPC socket did not inherit the socket directory's group",
            ));
        }
        Ok(id)
    }
}

impl Drop for Staging<'_> {
    fn drop(&mut self) {
        if let Some(id) = &self.bound {
            let _ = unlink_if_same(&self.dir, OsStr::new(STAGED), id, AtFlags::empty());
        }
        let _ = unlink_if_same(&self.path.private, &self.name, &self.id, AtFlags::REMOVEDIR);
    }
}

fn same_inode(a: &Stat, b: &Stat) -> bool {
    (a.st_dev, a.st_ino) == (b.st_dev, b.st_ino)
}

fn same_entry(dir: &File, name: &OsStr, expected: &Stat) -> io::Result<bool> {
    match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) => Ok(same_inode(&st, expected)),
        Err(rustix::io::Errno::NOENT) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

fn unlink_if_same(dir: &File, name: &OsStr, id: &Stat, flags: AtFlags) -> io::Result<()> {
    if same_entry(dir, name, id)? {
        unlinkat(dir, name, flags)?;
    }
    Ok(())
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
fn proc_fd_path(dir: &File) -> String {
    use std::os::fd::AsRawFd;
    format!("/proc/self/fd/{}", dir.as_raw_fd())
}

#[cfg(not(target_vendor = "apple"))]
fn bind_private(socket: &UnixSocket, dir: &File) -> io::Result<()> {
    socket.bind(format!("{}/{STAGED}", proc_fd_path(dir)))
}

#[cfg(target_vendor = "apple")]
fn bind_private(socket: &UnixSocket, dir: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    unsafe extern "C" {
        fn pthread_fchdir_np(fd: libc::c_int) -> libc::c_int;
    }
    // Darwin has a per-thread working directory. Use a dedicated thread so
    // the relative bind never changes a Tokio worker's or the process's cwd.
    std::thread::scope(|s| {
        std::thread::Builder::new()
            .spawn_scoped(s, || {
                // SAFETY: the scope keeps the open directory alive through bind.
                if unsafe { pthread_fchdir_np(dir.as_raw_fd()) } == -1 {
                    return Err(io::Error::last_os_error());
                }
                socket.bind(STAGED)
            })?
            .join()
            .map_err(|_| io::Error::other("RPC bind thread panicked"))?
    })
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
    async fn staging_retries_preserve_the_occupied_slot() {
        // Exhaust descriptors only in a child, after acquiring the sidecar.
        // mkdirat can still succeed when opening the new slot fails.
        const CHILD_DIR: &str = "SAFEHOUSE_TEST_STAGE_EMFILE";
        if let Some(dir) = std::env::var_os(CHILD_DIR) {
            let path = SocketPath::acquire(&Path::new(&dir).join("sock")).unwrap();
            let limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            // SAFETY: limit is initialized and valid for the duration of the call.
            assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
            for _ in 0..3 {
                let result = Staging::create(&path);
                assert!(matches!(result, Err(e) if e.raw_os_error() == Some(libc::EMFILE)));
            }
            return;
        }

        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-emfile");
        let sidecar = dir.join("sock.safehoused-rpc");
        fs::create_dir(&sidecar).unwrap();
        fs::set_permissions(&sidecar, fs::Permissions::from_mode(0o700)).unwrap();
        let occupied = sidecar.join("new-0");
        fs::create_dir(&occupied).unwrap();
        let inode = fs::metadata(&occupied).unwrap().ino();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "rpc::socket::tests::staging_retries_preserve_the_occupied_slot",
            ])
            .env(CHILD_DIR, &dir)
            .status()
            .unwrap();
        assert!(status.success());
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
        assert_eq!(fs::read_dir(&sidecar).unwrap().count(), 1);

        let path = dir.join("sock");
        let owner = BoundListener::bind(&path).unwrap();
        assert_eq!(fs::metadata(&occupied).unwrap().ino(), inode);
        assert_accepts(&path, owner.accept()).await;
        drop(owner);
        assert_eq!(fs::metadata(&occupied).unwrap().ino(), inode);
        assert_eq!(fs::read_dir(&sidecar).unwrap().count(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn staging_acquisition_uses_only_the_locked_sidecar() {
        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-stage-private");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o770)).unwrap();
        let slot = dir.join("sock.safehoused-rpc-new-0");
        let sidecar = dir.join("sock.safehoused-rpc");
        let guard = SocketPath::acquire(&dir.join("sock")).unwrap();
        fs::create_dir(&slot).unwrap();
        fs::rename(&slot, dir.join("retired")).unwrap();
        fs::create_dir(&slot).unwrap();
        let slot_id = fs::metadata(&slot).unwrap().ino();
        let stage = Staging::create(&guard).unwrap();
        assert_eq!(
            fs::metadata(sidecar.join(&stage.name)).unwrap().ino(),
            stage.id.st_ino
        );
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 3);
        drop(stage);
        assert_eq!(fs::metadata(&slot).unwrap().ino(), slot_id);
        assert_eq!(fs::read_dir(&sidecar).unwrap().count(), 0);
        drop(guard);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn staging_cleanup_preserves_a_replacement_directory() {
        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-stage-replaced");
        let guard = SocketPath::acquire(&dir.join("sock")).unwrap();
        let stage = Staging::create(&guard).unwrap();
        let sidecar = dir.join("sock.safehoused-rpc");
        let path = sidecar.join(&stage.name);
        fs::rename(&path, sidecar.join("retired")).unwrap();
        fs::create_dir(&path).unwrap();
        drop(stage);
        assert!(path.is_dir());
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn staged_bind_skips_an_occupied_slot() {
        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-bind-occupied");
        let path = dir.join("sock");
        let mut guard = SocketPath::acquire(&path).unwrap();
        let slot = dir.join("sock.safehoused-rpc/new-0");
        fs::create_dir(&slot).unwrap();
        let occupied = slot.join(STAGED);
        let existing = UnixListener::bind(&occupied).unwrap();

        let listener = guard.publish().unwrap();
        assert_accepts(&path, listener.accept()).await;
        drop(guard);
        assert_accepts(&occupied, existing.accept()).await;
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn staged_cleanup_preserves_a_replacement_socket() {
        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-stage-socket");
        let guard = SocketPath::acquire(&dir.join("sock")).unwrap();
        let mut stage = Staging::create(&guard).unwrap();
        let path = dir
            .join("sock.safehoused-rpc")
            .join(&stage.name)
            .join(STAGED);
        let socket = UnixSocket::new_stream().unwrap();
        stage.bind(&socket).unwrap();
        fs::remove_file(&path).unwrap();
        let replacement = UnixListener::bind(&path).unwrap();

        drop(stage);
        assert_accepts(&path, replacement.accept()).await;
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn failed_listen_cleans_up_the_successful_bind() {
        let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-listen");
        let guard = SocketPath::acquire(&dir.join("sock")).unwrap();
        let mut stage = Staging::create(&guard).unwrap();
        let path = dir.join("sock.safehoused-rpc").join(&stage.name);
        let socket = UnixSocket::new_datagram().unwrap();
        stage.bind(&socket).unwrap();
        assert!(socket.listen(1).is_err());
        drop(stage);
        assert!(!path.try_exists().unwrap());
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(target_os = "macos")]
    mod macos {
        use super::*;
        use std::process::Command;

        fn add_rule(dir: &Path, rule: &str) {
            let status = Command::new("/bin/chmod")
                .args(["+a", rule])
                .arg(dir)
                .status()
                .unwrap();
            assert!(status.success(), "could not add {rule}");
        }

        fn acl(path: &Path) -> String {
            let output = Command::new("/bin/ls")
                .arg("-lde")
                .arg(path)
                .output()
                .unwrap();
            assert!(output.status.success());
            // Skip the metadata line, which includes the pathname.
            let listing = String::from_utf8(output.stdout).unwrap();
            listing.split_once('\n').unwrap().1.to_owned()
        }

        #[tokio::test]
        async fn published_socket_inherits_file_only_rules_like_a_direct_bind() {
            let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-file-acl");
            let path = dir.join("sock");
            let direct = dir.join("direct");
            // This rule applies to the parent alone. It must not reach the socket.
            add_rule(&dir, "group:everyone allow readattr");
            for (rule, effect) in [
                ("group:staff allow add_file,file_inherit", "allow"),
                (
                    "group:everyone deny add_file,file_inherit,only_inherit",
                    "deny",
                ),
            ] {
                add_rule(&dir, rule);
                let reference = UnixListener::bind(&direct).unwrap();
                let expected = acl(&direct);
                assert!(
                    expected.contains("inherited") && expected.contains(effect),
                    "{expected}"
                );

                // Even a grant active on the parent must be inheritance-only
                // on the staging directory, including before the bind.
                let guard = SocketPath::acquire(&path).unwrap();
                let stage = Staging::create(&guard).unwrap();
                let rules = acl(&dir.join("sock.safehoused-rpc").join(&stage.name));
                assert!(!rules.is_empty());
                assert!(
                    rules.lines().all(|line| line.contains("only_inherit")),
                    "{rules}"
                );
                drop(stage);
                drop(guard);

                let owner = BoundListener::bind(&path).unwrap();
                assert_eq!(acl(&path), expected);
                assert!(acl(&dir.join("sock.safehoused-rpc")).is_empty());
                drop(owner);
                drop(reference);
                fs::remove_file(&direct).unwrap();
            }
            fs::remove_dir_all(dir).unwrap();
        }

        #[tokio::test]
        async fn directory_inherited_grants_disqualify_both_helpers() {
            let dir = crate::test_support::tempdir_in(Path::new("/tmp"), "sh-dir-acl");
            let path = dir.join("sock");
            let sidecar = dir.join("sock.safehoused-rpc");
            // Start with a private sidecar so the first attempt reaches staging.
            drop(BoundListener::bind(&path).unwrap());
            add_rule(
                &dir,
                "group:everyone allow search,add_file,delete_child,directory_inherit,only_inherit",
            );
            assert!(
                matches!(BoundListener::bind(&path), Err(e) if e.kind() == io::ErrorKind::PermissionDenied)
            );
            assert!(!path.try_exists().unwrap());
            assert_eq!(fs::read_dir(&sidecar).unwrap().count(), 0);

            // A new sidecar inherits the same grant despite its owner-only mode.
            fs::remove_dir(&sidecar).unwrap();
            assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
            assert!(
                matches!(SocketPath::acquire(&path), Err(e) if e.kind() == io::ErrorKind::PermissionDenied)
            );
            assert_eq!(fs::metadata(&sidecar).unwrap().mode() & 0o077, 0);
            assert!(acl(&sidecar).contains("inherited"));
            assert!(
                matches!(BoundListener::bind(&path), Err(e) if e.kind() == io::ErrorKind::PermissionDenied)
            );
            assert!(!path.try_exists().unwrap());
            fs::remove_dir_all(dir).unwrap();
        }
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
            for mask in ["0007", "0022", "0002"] {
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
        fn set_default_acl(dir: &Path, owner: u16, group: u16) {
            let mut acl = 2_u32.to_le_bytes().to_vec();
            for (tag, perm) in [(0x01_u16, owner), (0x04, group), (0x20, 0)] {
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
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o2770)).unwrap();
        let path = dir.join("sock");
        let direct = dir.join("direct");
        // An ACL for sockets may omit directory search or even read access.
        // Exercise the first bind and a restart under the same policy.
        for (owner_acl, group) in [(6, 6), (6, 6), (2, 6), (7, 0), (7, 7), (7, 0)] {
            set_default_acl(&dir, owner_acl, group);
            let reference = UnixListener::bind(&direct).unwrap();
            let expected = fs::metadata(&direct).unwrap();
            drop(reference);
            fs::remove_file(&direct).unwrap();

            let owner = BoundListener::bind(&path).unwrap();
            let published = fs::metadata(&path).unwrap();
            let mode = published.mode() & 0o777;
            assert_eq!(
                mode,
                expected.mode() & 0o777,
                "umask {mask:04o}, ACL {owner_acl:o}/{group:o}"
            );
            assert_eq!(published.gid(), expected.gid());
            assert_eq!(mode & 0o020 != 0, group & 2 != 0 && mask & 0o020 == 0);
            assert_accepts(&path, owner.accept()).await;
            drop(owner);
        }
        // The sidecar still carries its original default ACL. A later bind
        // must also honor removal of the parent's ACL and setgid bit.
        rustix::fs::removexattr(&dir, "system.posix_acl_default").unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o770)).unwrap();
        let guard = SocketPath::acquire(&path).unwrap();
        let stage = Staging::create(&guard).unwrap();
        assert_eq!(stage.dir.metadata().unwrap().mode() & 0o2000, 0);
        drop(stage);
        drop(guard);
        let reference = UnixListener::bind(&direct).unwrap();
        let owner = BoundListener::bind(&path).unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            fs::metadata(&direct).unwrap().permissions().mode() & 0o777
        );
        assert_accepts(&path, owner.accept()).await;
        drop(owner);
        drop(reference);
        fs::remove_file(&direct).unwrap();

        // Only the persistent ownership directory is left behind.
        let sidecar = fs::metadata(dir.join("sock.safehoused-rpc")).unwrap();
        assert_eq!(sidecar.mode() & 0o777, 0o700);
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
