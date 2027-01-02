//! The stub daemon that `arguments`, `outbound_refusal` and `send_image` run a
//! command against, and their check that nothing called one. They include this
//! file by path. It is kept out of `common`, which the other targets include
//! as well and would leave unused.

use std::{
    fmt::Debug,
    io::{BufRead, BufReader, ErrorKind, Write},
    os::unix::net::UnixListener,
    panic::resume_unwind,
    path::Path,
    thread::{self, ScopedJoinHandle},
    time::Duration,
};

use serde_json::{json, Value};

/// Nothing has called `listener` and been left waiting.
pub fn assert_no_connection(listener: &UnixListener) {
    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

/// What `client` returned. One that panicked fails the test as itself.
fn join<T>(client: ScopedJoinHandle<'_, T>) -> T {
    client.join().unwrap_or_else(|panic| resume_unwind(panic))
}

/// A daemon at `socket` for the one request that `client` is to make, as the
/// persona `tester`. It answers `hello` with `hello_reply`, reads the request
/// to the end of its line and only then sends `answer` as given, which need
/// not be a whole reply. The client must send nothing more, and must not call
/// again: the daemon listens until `client` has returned. The request comes
/// back with what `client` returned.
///
/// Nothing here waits longer than `client` runs, so a `client` that ends by
/// itself, as a shim under `common::finish` does, cannot hang the test. One
/// that returns without calling, or hangs up early, fails it with what it
/// returned.
pub fn serve_one<T: Debug + Send>(
    socket: &Path,
    hello_reply: &Value,
    answer: &str,
    client: impl FnOnce() -> T + Send,
) -> (Value, T) {
    let listener = UnixListener::bind(socket).unwrap();
    listener.set_nonblocking(true).unwrap();
    thread::scope(|scope| {
        let client = scope.spawn(client);
        let stream = loop {
            // Asked before the attempt: a client that has finished has made
            // every connection it is going to.
            let finished = client.is_finished();
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    if finished {
                        let returned = join(client);
                        panic!("the client finished without connecting: {returned:?}");
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Err(err) => panic!("accept: {err}"),
            }
        };
        // Some systems, macOS among them, hand the listener's mode on.
        stream.set_nonblocking(false).unwrap();
        let mut lines = BufReader::new(&stream).lines();

        let Some(hello) = lines.next() else {
            let returned = join(client);
            panic!("the client hung up before its hello: {returned:?}");
        };
        let hello: Value = serde_json::from_str(&hello.unwrap()).unwrap();
        assert_eq!(hello, json!({"id": 0, "op": "hello", "persona": "tester"}));
        (&stream)
            .write_all(format!("{hello_reply}\n").as_bytes())
            .unwrap();

        let Some(request) = lines.next() else {
            let returned = join(client);
            panic!("the client hung up before its request: {returned:?}");
        };
        let request = request.unwrap();
        (&stream).write_all(answer.as_bytes()).unwrap();
        assert!(
            lines.next().is_none(),
            "the client sent more than its one request"
        );

        let returned = join(client);
        assert_no_connection(&listener);
        (serde_json::from_str(&request).unwrap(), returned)
    })
}
