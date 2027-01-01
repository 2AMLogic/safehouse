mod socket;
pub use socket::socket_dir;

use std::{
    path::Path,
    process::{Child, Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

pub fn shim(socket: &Path, timeout: &str, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_safehouse-mcp"));
    command
        .args(args)
        .current_dir(std::env::temp_dir())
        .env("SAFEHOUSED_SOCKET", socket)
        .env("SAFEHOUSE_PERSONA", "tester")
        .env("SAFEHOUSE_FIREWALL", "/dev/null")
        .env("SAFEHOUSE_TIMEOUT_SECS", timeout)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

/// Waits for `child`, failing rather than hanging if it never exits.
pub fn finish(mut child: Child) -> Output {
    let start = Instant::now();
    while child.try_wait().unwrap().is_none() {
        if start.elapsed() > Duration::from_secs(20) {
            child.kill().unwrap();
            panic!("the shim did not exit");
        }
        thread::sleep(Duration::from_millis(10));
    }
    child.wait_with_output().unwrap()
}
