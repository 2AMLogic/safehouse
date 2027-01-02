//! The socket loop behind the stand-ins for `safehoused` that answer from a
//! closure: `SocketEnv` in the shim's unit tests and `Daemon` in
//! `closed_stderr`. Both include this file by path. Each caller owns the
//! directory and the settings, and decides what a failed shutdown means.

use std::{
    io::{self, BufRead, BufReader, ErrorKind, Write},
    os::unix::net::{UnixListener, UnixStream},
    path::Path,
    sync::{Arc, Mutex},
    thread::{self, JoinHandle},
};

use serde_json::Value;

/// Binds `socket` and starts the worker that serves it. The returned log holds
/// every request as the worker read it, `hello` included. A request is logged
/// and then answered with what `reply` returns for it, and `None` closes the
/// connection instead.
///
/// #576: a connection that closes after a request is a client that is done,
/// and the next one is accepted. Only a connection closed before its first
/// frame ends the loop, and that is how [`stop`] wakes the worker.
///
/// With `once` the first connection is the only one, and a reply that cannot
/// be written is a panic, which [`stop`] returns: the test was counting on it.
pub(crate) fn listen(
    socket: &Path,
    once: bool,
    mut reply: impl FnMut(&Value) -> Option<Value> + Send + 'static,
) -> (JoinHandle<()>, Arc<Mutex<Vec<Value>>>) {
    let listener = UnixListener::bind(socket).expect("bind fixture socket");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let worker = thread::spawn(move || {
        let mut listener = Some(listener);
        while let Some(open) = &listener {
            let (stream, _) = open.accept().expect("accept fixture connection");
            if once {
                // Closed before the first reply, so that whoever has a reply
                // finds the next connection refused.
                listener = None;
            }
            let mut reader = BufReader::new(&stream);
            let mut frames = 0;
            loop {
                let mut line = String::new();
                match reader.read_line(&mut line) {
                    Ok(0) if frames == 0 => return,
                    Ok(0) | Err(_) => break,
                    Ok(_) => frames += 1,
                }
                let request: Value = serde_json::from_str(&line).expect("fixture request is json");
                let answer = reply(&request);
                seen.lock().unwrap().push(request);
                let Some(answer) = answer else { break };
                match writeln!(&stream, "{answer}") {
                    Ok(()) => {}
                    Err(err) if once => panic!("write fixture reply: {err}"),
                    Err(_) => break,
                }
            }
        }
    });
    (worker, requests)
}

/// Wakes the worker serving `socket` and joins it, so call this before the
/// path is unlinked. Returns how the worker ended, or why it could not be
/// reached: it is then still in `accept`, and a join would never return.
pub(crate) fn stop(socket: &Path, worker: JoinHandle<()>) -> io::Result<thread::Result<()>> {
    // The connection has no frame on it, and is closed before the join so that
    // the worker reads its end. A refused one means nothing is listening: the
    // worker has ended by itself, or is a one-shot that has taken its
    // connection and ends with it, and can be joined.
    match UnixStream::connect(socket).map(drop) {
        Err(err) if err.kind() != ErrorKind::ConnectionRefused => Err(err),
        _ => Ok(worker.join()),
    }
}
