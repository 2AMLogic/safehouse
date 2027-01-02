//! What `send_image` and `image_rss` share to measure a shim's memory by hand.
//! They include this file by path. It is kept out of `common`, which the
//! other targets include as well and would leave unused.

use std::{env, fs, path::Path, process::Command, thread, time::Duration};

use crate::common::shim;

/// `shim`, for a child whose memory is measured: it runs with glibc's own
/// allocator settings, whatever the test inherited. An inherited threshold
/// can keep a freed image resident in a shim that has let go of it, and can
/// return one that a shim without its fix would keep.
pub fn measured_shim(socket: &Path, timeout: &str, args: &[&str]) -> Command {
    let mut command = shim(socket, timeout, args);
    if cfg!(target_env = "gnu") {
        for (key, _) in env::vars_os() {
            if key == "GLIBC_TUNABLES" || key.as_encoded_bytes().starts_with(b"MALLOC_") {
                command.env_remove(key);
            }
        }
    }
    command
}

/// The resident memory of `pid`, 120 ms from now. A test can read a line
/// before the shim is back from writing it: the wait lets the shim drop what
/// it is done with and block on its next read.
pub fn rss_kib(pid: u32) -> u64 {
    thread::sleep(Duration::from_millis(120));
    proc_kib(pid, "smaps_rollup", "Rss:")
}

/// The `field` of `/proc/<pid>/<file>`, which the kernel gives in kB.
pub fn proc_kib(pid: u32, file: &str, field: &str) -> u64 {
    let text = fs::read_to_string(format!("/proc/{pid}/{file}")).unwrap();
    text.lines()
        .find_map(|line| line.strip_prefix(field))
        .and_then(|kib| kib.trim().strip_suffix("kB"))
        .and_then(|kib| kib.trim().parse().ok())
        .unwrap_or_else(|| panic!("no {field} in {text}"))
}
