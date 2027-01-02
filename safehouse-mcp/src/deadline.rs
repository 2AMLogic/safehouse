//! One overall deadline per daemon call (#367).
//!
//! A daemon that stops answering must produce an error, not a hang. The limit
//! covers connecting, the handshake, the request and the reply together. A
//! per-read socket timeout would not do that: `read_line` keeps reading as long
//! as bytes arrive, so pushed event lines or a trickled partial reply would
//! restart it for ever. Instead every `read` and `write` gets only the time
//! that is left.
//!
//! Timing out does not cancel anything in the daemon, which finishes the op it
//! is running whether or not the client is still there. The error therefore
//! says what is and is not known, and nothing is retried here.

use std::{
    io::{self, Read, Write},
    os::unix::net::UnixStream,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use anyhow::{anyhow, Context, Result};
use serde_json::Value;

use crate::daemon_env;

/// Overrides every default below, in seconds.
pub const ENV_VAR: &str = "SAFEHOUSE_TIMEOUT_SECS";
/// The daemon answers `status` from local state.
pub const STATUS: Duration = Duration::from_secs(5);
/// A `send` may wait for speech synthesis and its upload after the text is in
/// the room, up to ~3x the daemon's `tts.timeout_seconds` (default 30). The
/// daemon's policy can ask for speech on a `send` with no `speak` field, so
/// every `send` gets this room. Image uploads use the same limit.
pub const SEND: Duration = Duration::from_secs(180);
/// Every other op, most of which wait on the homeserver.
pub const OTHER: Duration = Duration::from_secs(60);

/// The most one `write` call is handed. The kernel applies the socket's send
/// timeout to each wait for buffer space, so a large write to a slowly
/// draining peer could otherwise outlast it many times over.
const WRITE_CHUNK: usize = 4096;

/// How far the call had got when it failed.
#[derive(Clone, Copy)]
pub enum Phase {
    Connect,
    Hello,
    /// The op itself was being written or awaited, so the daemon may have it.
    Request,
}

#[derive(Clone, Copy)]
pub struct Deadline {
    at: Instant,
    limit: Duration,
}

impl Deadline {
    /// Starts the clock for `op`.
    pub fn for_op(op: &Value) -> Result<Self> {
        let limit = match daemon_env::var_os(ENV_VAR) {
            Some(raw) => parse_override(&raw.to_string_lossy())?,
            None => default_limit(op),
        };
        let at = Instant::now()
            .checked_add(limit)
            .with_context(|| format!("{ENV_VAR} is too large"))?;
        Ok(Self { at, limit })
    }

    fn remaining(&self) -> io::Result<Duration> {
        self.at
            .checked_duration_since(Instant::now())
            .filter(|left| !left.is_zero())
            .ok_or_else(|| io::ErrorKind::TimedOut.into())
    }

    /// `UnixStream::connect` blocks while the daemon's listen backlog is full,
    /// and std has no timed form, so it runs on its own thread. A thread that
    /// is abandoned only ever connects: its stream is dropped unused.
    pub fn connect(&self, socket: &str) -> Result<UnixStream> {
        let (tx, rx) = mpsc::channel();
        let path = socket.to_owned();
        thread::spawn(move || {
            let _ = tx.send(UnixStream::connect(path));
        });
        match rx.recv_timeout(self.remaining()?) {
            Ok(result) => result.with_context(|| {
                format!("connecting to safehoused at {socket} — is the daemon running?")
            }),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                Err(io::Error::from(io::ErrorKind::TimedOut).into())
            }
            Err(err) => Err(err.into()),
        }
    }

    pub fn wrap<'a>(&self, stream: &'a UnixStream) -> Timed<'a> {
        Timed {
            stream,
            deadline: *self,
        }
    }

    /// Replaces a timeout with what the caller needs to know about it. Any
    /// other error is returned unchanged.
    pub fn explain(
        &self,
        err: anyhow::Error,
        op: &Value,
        socket: &str,
        phase: Phase,
    ) -> anyhow::Error {
        // An expired socket timeout surfaces as `WouldBlock` on Linux.
        let timed_out = err.downcast_ref::<io::Error>().is_some_and(|e| {
            matches!(
                e.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            )
        });
        if !timed_out {
            return err;
        }
        let name = op.get("op").and_then(Value::as_str).unwrap_or("");
        let what = match phase {
            Phase::Connect => "could not connect",
            Phase::Hello | Phase::Request => "connected, but got no reply",
        };
        let known = match (phase, name) {
            (_, "status") => "The daemon did not answer; it may be stuck.".to_owned(),
            (Phase::Connect | Phase::Hello, _) => {
                format!("The `{name}` request was not sent.")
            }
            (Phase::Request, "send") => "The result is unknown: the message may have been \
                 sent. Read the room before trying again."
                .to_owned(),
            (Phase::Request, "send_image") => "The result is unknown: the image may have posted. \
                 Check room history before retrying."
                .to_owned(),
            (Phase::Request, "ack") => "The result is unknown: the delivered mail may \
                 come again."
                .to_owned(),
            // The daemon consumes unless `peek` is true.
            (Phase::Request, "check") if op.get("peek") != Some(&Value::Bool(true)) => {
                "The result is unknown: the mail may already be marked as read. Look in \
                 the room history (read) for it."
                    .to_owned()
            }
            (Phase::Request, "check" | "read" | "list_rooms" | "members" | "fetch_media") => {
                format!("`{name}` changes nothing, so it can be tried again.")
            }
            (Phase::Request, _) => format!(
                "The result is unknown: `{name}` may have happened. Look (list-rooms, \
                 members) before trying again."
            ),
        };
        anyhow!(
            "timed out after {}s talking to safehoused at {socket}: {what}. {known} \
             ({ENV_VAR} changes the limit.)",
            self.limit.as_secs_f64()
        )
    }
}

fn default_limit(op: &Value) -> Duration {
    match op.get("op").and_then(Value::as_str) {
        Some("status") => STATUS,
        Some("send" | "send_image") => SEND,
        _ => OTHER,
    }
}

fn parse_override(raw: &str) -> Result<Duration> {
    raw.parse::<f64>()
        .ok()
        .filter(|secs| *secs > 0.0)
        .and_then(|secs| Duration::try_from_secs_f64(secs).ok())
        .ok_or_else(|| anyhow!("{ENV_VAR} must be a positive number of seconds, got {raw:?}"))
}

/// A stream on which each call may block only until the deadline.
pub struct Timed<'a> {
    stream: &'a UnixStream,
    deadline: Deadline,
}

impl Read for Timed<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.stream
            .set_read_timeout(Some(self.deadline.remaining()?))?;
        self.stream.read(buf)
    }
}

impl Write for Timed<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.stream
            .set_write_timeout(Some(self.deadline.remaining()?))?;
        self.stream.write(&buf[..buf.len().min(WRITE_CHUNK)])
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn defaults_depend_on_the_op() {
        assert_eq!(default_limit(&json!({"op": "status"})), STATUS);
        // With or without `speak`: the daemon's policy may add speech.
        assert_eq!(default_limit(&json!({"op": "send"})), SEND);
        assert_eq!(default_limit(&json!({"op": "send", "speak": false})), SEND);
        assert_eq!(default_limit(&json!({"op": "send_image"})), SEND);
        assert_eq!(default_limit(&json!({"op": "read"})), OTHER);
    }

    #[test]
    fn override_must_be_a_positive_number() {
        assert_eq!(parse_override("2").unwrap(), Duration::from_secs(2));
        assert_eq!(parse_override("0.5").unwrap(), Duration::from_millis(500));
        for bad in ["", "0", "-1", "abc", "5s", "nan", "inf", "1e300"] {
            let err = parse_override(bad).unwrap_err().to_string();
            assert!(err.contains(ENV_VAR), "{bad:?}: {err}");
        }
    }

    #[test]
    fn a_timeout_message_claims_only_what_is_known() {
        let deadline = Deadline {
            at: Instant::now(),
            limit: Duration::from_secs(1),
        };
        let explain = |op: Value, phase| {
            let err = io::Error::from(io::ErrorKind::WouldBlock).into();
            deadline.explain(err, &op, "/s.sock", phase).to_string()
        };
        for (op, phase, expected) in [
            (json!({"op": "send"}), Phase::Connect, "was not sent"),
            (json!({"op": "send"}), Phase::Hello, "was not sent"),
            (json!({"op": "send"}), Phase::Request, "may have been sent"),
            (json!({"op": "send_image"}), Phase::Connect, "was not sent"),
            (json!({"op": "send_image"}), Phase::Hello, "was not sent"),
            (json!({"op": "leave"}), Phase::Request, "may have happened"),
            (
                json!({"op": "create_room"}),
                Phase::Request,
                "may have happened",
            ),
            (json!({"op": "check"}), Phase::Request, "marked as read"),
            (
                json!({"op": "check", "peek": false}),
                Phase::Request,
                "marked as read",
            ),
            (
                json!({"op": "check", "peek": true}),
                Phase::Request,
                "changes nothing",
            ),
            (json!({"op": "status"}), Phase::Request, "did not answer"),
        ] {
            let message = explain(op.clone(), phase);
            assert!(message.contains(expected), "{op}: {message}");
            assert!(message.contains("/s.sock"), "{message}");
        }
    }
}
