//! Darwin extended ACLs on the open directories used for RPC publication.

use std::{fs::File, io, os::fd::AsRawFd, ptr};

// Darwin <sys/acl.h>. libc doesn't expose the opaque ACL types or functions.
type Handle = *mut libc::c_void;
const FILE_INHERIT: libc::c_int = 1 << 5;
const DIRECTORY_INHERIT: libc::c_int = 1 << 6;
const ONLY_INHERIT: libc::c_int = 1 << 8;

unsafe extern "C" {
    fn acl_get_fd(fd: libc::c_int) -> Handle;
    fn acl_set_fd(fd: libc::c_int, acl: Handle) -> libc::c_int;
    fn acl_free(acl: Handle) -> libc::c_int;
    fn acl_get_entry(acl: Handle, index: libc::c_int, entry: *mut Handle) -> libc::c_int;
    fn acl_delete_entry(acl: Handle, entry: Handle) -> libc::c_int;
    fn acl_get_flagset_np(object: Handle, flags: *mut Handle) -> libc::c_int;
    fn acl_get_flag_np(flags: Handle, flag: libc::c_int) -> libc::c_int;
    fn acl_add_flag_np(flags: Handle, flag: libc::c_int) -> libc::c_int;
}

struct Acl(Handle);

impl Drop for Acl {
    fn drop(&mut self) {
        // SAFETY: This is the sole owner of the allocation from acl_get_fd.
        unsafe { acl_free(self.0) };
    }
}

impl Acl {
    fn read(dir: &File) -> io::Result<Option<Self>> {
        // SAFETY: dir keeps the descriptor open. Darwin returns an independent
        // ACL copy, or NULL with ENOENT when the descriptor has no ACL.
        let acl = unsafe { acl_get_fd(dir.as_raw_fd()) };
        if !acl.is_null() {
            return Ok(Some(Self(acl)));
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ENOENT) {
            Ok(None)
        } else {
            Err(err)
        }
    }

    fn entry(&mut self, index: libc::c_int) -> io::Result<Option<Handle>> {
        let mut entry = ptr::null_mut();
        // SAFETY: The ACL is live and entry is writable. Darwin accepts
        // zero-based indices and reports EINVAL at the end of a valid ACL.
        if unsafe { acl_get_entry(self.0, index, &mut entry) } == 0 {
            return Ok(Some(entry));
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINVAL) {
            Ok(None)
        } else {
            Err(err)
        }
    }
}

/// A directory ACL can grant access independently of mode 0700. Reject
/// entries on either helper before using it as proof of ownership.
pub(super) fn require_private(dir: &File) -> io::Result<()> {
    if let Some(mut acl) = Acl::read(dir)? {
        if acl.entry(0)?.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "RPC helper directory must have no ACL entries",
            ));
        }
    }
    Ok(())
}

/// Copy the public parent's file rules in order. ONLY_INHERIT keeps them from
/// granting access to staging, while Darwin applies them to the socket at bind.
/// Directory-inheritable rules would have disqualified a direct child of the
/// public parent, so enforce that policy even when the sidecar predates them.
pub(super) fn inherit_socket_acl(parent: &File, stage: &File) -> io::Result<()> {
    let Some(mut acl) = Acl::read(parent)? else {
        return Ok(());
    };
    let mut index = 0;
    while let Some(entry) = acl.entry(index)? {
        let mut flags = ptr::null_mut();
        // SAFETY: entry and its flag set belong to this private ACL copy.
        // Neither is used after deletion or after the ACL is freed.
        unsafe {
            if acl_get_flagset_np(entry, &mut flags) != 0 {
                return Err(io::Error::last_os_error());
            }
            match acl_get_flag_np(flags, DIRECTORY_INHERIT) {
                0 => {}
                1 => {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "RPC socket directory must have no directory-inheritable ACL entries",
                    ))
                }
                _ => return Err(io::Error::last_os_error()),
            }
            match acl_get_flag_np(flags, FILE_INHERIT) {
                0 => {
                    if acl_delete_entry(acl.0, entry) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    // Deletion shifts the next entry into this slot.
                }
                1 => {
                    if acl_add_flag_np(flags, ONLY_INHERIT) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    index += 1;
                }
                _ => return Err(io::Error::last_os_error()),
            }
        }
    }
    // SAFETY: Both the descriptor and ACL remain live throughout the call.
    if index != 0 && unsafe { acl_set_fd(stage.as_raw_fd(), acl.0) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
