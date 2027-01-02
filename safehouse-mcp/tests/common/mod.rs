use std::{
    io::Read,
    path::Path,
    process::{Child, Command, Output, Stdio},
    thread::{self, JoinHandle},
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

/// Waits for `child`, failing rather than hanging if it never exits. Its
/// output is read meanwhile, as it can be more than a pipe holds.
pub fn finish(mut child: Child) -> Output {
    let stdout = drain(child.stdout.take());
    let stderr = drain(child.stderr.take());
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if start.elapsed() > Duration::from_secs(20) {
            child.kill().unwrap();
            panic!("the shim did not exit");
        }
        thread::sleep(Duration::from_millis(10));
    };
    Output {
        status,
        stdout: stdout.join().unwrap(),
        stderr: stderr.join().unwrap(),
    }
}

/// Reads `pipe` to its end on a thread. A pipe the test took reads as empty.
fn drain(pipe: Option<impl Read + Send + 'static>) -> JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        if let Some(mut pipe) = pipe {
            pipe.read_to_end(&mut bytes).unwrap();
        }
        bytes
    })
}
