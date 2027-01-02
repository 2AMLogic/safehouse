//! Stored voice-note transcripts (#231), so the `read` op returns the same
//! body for an `m.audio` row that the live path put in the mailbox.
//!
//! The live path (`on_message` → `transcribe_audio_body`) rewrites a voice
//! note's body to `🎙 (voice note, 0:42) <transcript>` (or the file name plus
//! a failure note) before envelope synthesis. `read` rebuilds each row from
//! the raw timeline event instead, so without this module a voice note in
//! room history is only its file name. Here the live outcome is kept,
//! keyed by event id, and `read` folds it back in.
//!
//! - **Where.** In the matrix-sdk state store the daemon already opens with
//!   `store_passphrase` (`<state_dir>/store`), as custom values. That store
//!   hashes a custom value's *key* but writes the *value* in the clear, so
//!   every entry is sealed here with a [`StoreCipher`] of our own (XChaCha20-
//!   Poly1305, the same crate matrix-sdk-sqlite uses for its own tables). The
//!   cipher is itself stored in that state store, exported under
//!   `store_passphrase` (PBKDF2), at [`CIPHER_KEY`]. Entry keys are
//!   `hash_key(TABLE, event_id)`, so an event id is not readable from the
//!   key either.
//! - **What.** Text only: the body the live path delivered. Audio is never
//!   written anywhere (the download uses `get_file(.., use_cache: false)`).
//! - **Kept, not expired.** Room history is not deleted (claude-bot#282), so a
//!   stored transcript is not removed when the voice note is redacted. A
//!   redacted event carries no `msgtype`, so `read` never looks it up anyway.
//! - **Backfill.** A voice note `read` meets with nothing stored (older than
//!   transcription being switched on, or from before the daemon joined) is
//!   queued for transcription, at most `backfill_per_read` per `read`, and
//!   transcribed one at a time by [`VoiceNotes::run_backfill`]. The `read`
//!   never waits: it returns the file name until the transcript is stored.
//!   The backfill yields to live notes: a run starts only while no live
//!   transcription is in flight, and a live note cancels one in progress
//!   (`Transcriber::transcribe_backfill`), so it never delays a live note.
//!   A `read` can queue a note that is still being transcribed live, and the
//!   worker then waits for that very note. So a run begins, after the wait,
//!   by looking the note up: a body the live path stored meanwhile is the
//!   one the mailbox got, and it is kept, with nothing downloaded or run
//!   (#678).
//! - **Only final outcomes are stored.** A transcript, or a failure that a
//!   retry cannot change (over a cap, empty or undecodable audio, no text;
//!   `FailureKind::is_final`). A failure that might pass (download error or
//!   timeout, slot timeout, a killed, crashed or missing transcriber, a
//!   preempted backfill) is delivered live with its note but not stored, so a
//!   later `read` queues the note again. To keep a note that never stops
//!   failing from taking the per-read budget forever, it is retried at most
//!   [`MAX_BACKFILL_ATTEMPTS`] times per daemon run (a preempted run does not
//!   count; a restart starts the count again). The count and the "queued or
//!   running" flag are one record per note under one lock ([`BackfillState`]), so a
//!   `read` that overlaps the end of a run cannot queue the note past that
//!   bound (#589).

use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use matrix_sdk::Client;
use matrix_sdk_store_encryption::StoreCipher;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;

use crate::{
    transcribe::{self, FailureKind, Transcriber, Transcription},
    tts,
};

/// State-store custom key holding the passphrase-exported [`StoreCipher`].
const CIPHER_KEY: &[u8] = b"safehoused.transcripts.cipher.v1";

/// Table name mixed into every entry's key hash. Versioned so a future change
/// to the entry shape can start a fresh keyspace.
const TABLE: &str = "safehoused.transcripts.v1";

/// How many backfill runs a note may fail transiently before `read` stops
/// queueing it, until the daemon restarts.
pub const MAX_BACKFILL_ATTEMPTS: u32 = 3;

/// One stored transcript. A struct rather than a bare string so a field can be
/// added later without a new keyspace.
#[derive(Debug, Serialize, Deserialize)]
struct Entry<Body> {
    /// The body the live path delivered: the transcript body, or the file
    /// name plus the failure note.
    body: Body,
}

/// Encrypted per-event transcript store, backed by the client's state store.
pub struct TranscriptStore {
    client: Client,
    cipher: StoreCipher,
}

impl TranscriptStore {
    /// Open the store, creating its cipher on first use. Runs PBKDF2 once
    /// (import or export), so it costs a fraction of a second at boot.
    pub async fn open(client: Client, passphrase: &str) -> Result<Self> {
        let store = client.state_store();
        let existing = store
            .get_custom_value(CIPHER_KEY)
            .await
            .context("reading the transcript store key")?;
        let cipher = match existing {
            Some(exported) => StoreCipher::import(passphrase, &exported)
                .context("unlocking the transcript store key with store_passphrase")?,
            None => {
                let cipher = StoreCipher::new().context("creating the transcript store key")?;
                let exported = cipher
                    .export(passphrase)
                    .context("sealing the transcript store key")?;
                store
                    .set_custom_value_no_read(CIPHER_KEY, exported)
                    .await
                    .context("saving the transcript store key")?;
                cipher
            }
        };
        Ok(Self { client, cipher })
    }

    /// A store with a caller-supplied cipher, skipping the PBKDF2 round trip.
    #[cfg(test)]
    pub fn with_cipher(client: Client, cipher: StoreCipher) -> Self {
        Self { client, cipher }
    }

    fn key(&self, event_id: &str) -> [u8; 32] {
        self.cipher.hash_key(TABLE, event_id.as_bytes())
    }

    /// The stored body for `event_id`, if any.
    pub async fn get(&self, event_id: &str) -> Result<Option<String>> {
        let Some(sealed) = self
            .client
            .state_store()
            .get_custom_value(&self.key(event_id))
            .await
            .context("reading a stored transcript")?
        else {
            return Ok(None);
        };
        let entry: Entry<String> = self
            .cipher
            .decrypt_value(&sealed)
            .context("decrypting a stored transcript")?;
        Ok(Some(entry.body))
    }

    /// Store `body` for `event_id`, replacing any earlier entry.
    pub async fn put(&self, event_id: &str, body: &str) -> Result<()> {
        // Let a test poll a waiting backfill during the write (#678).
        // The in-memory store can otherwise complete in a single poll.
        #[cfg(test)]
        tokio::task::yield_now().await;
        let sealed = self
            .cipher
            .encrypt_value(&Entry { body })
            .context("encrypting a transcript")?;
        self.client
            .state_store()
            .set_custom_value_no_read(&self.key(event_id), sealed)
            .await
            .context("writing a stored transcript")
    }
}

/// One voice note waiting for a backfill transcription.
#[derive(Clone, Debug)]
pub struct BackfillJob {
    pub event_id: String,
    /// The raw (decrypted) event `content`, from which the worker reads the
    /// audio's metadata and media source.
    pub content: Value,
}

/// What the backfill knows about one voice note, this daemon run. Both facts
/// decide whether a `read` may queue the note, so they are one record: a
/// `read` reads them together and the worker changes them together (#589).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct BackfillState {
    /// A job for the note is in the queue or being transcribed, so
    /// overlapping reads do not queue it twice.
    pending: bool,
    /// Runs that failed transiently. A note at [`MAX_BACKFILL_ATTEMPTS`] is
    /// not queued again.
    failures: u32,
}

/// What [`VoiceNotes::admit`] did with one note.
enum Admission {
    /// Sent to the worker: one slot of the read's budget is spent.
    Queued,
    /// Already queued or running, or out of retries. No slot is spent, so it
    /// stays free for an older note.
    Passed,
    /// The queue had no room (or the worker is gone). The note is not marked
    /// pending, so a later `read` tries again.
    Full,
}

/// What one backfill job means for its note's failure count.
enum Attempt {
    /// Nothing ran (a body was stored meanwhile), or a live note cut the run
    /// short: the count stays as it was.
    Uncounted,
    /// A transient failure: one more toward [`MAX_BACKFILL_ATTEMPTS`].
    Failed,
    /// A final outcome: the count starts again.
    Final,
}

impl Attempt {
    fn of(outcome: &Transcription) -> Self {
        match outcome {
            Transcription::Fallback {
                kind: FailureKind::Preempted,
                ..
            } => Attempt::Uncounted,
            o if o.is_final() => Attempt::Final,
            _ => Attempt::Failed,
        }
    }
}

/// The transcription runtime as `on_message` and `read` see it: the
/// [`Transcriber`], the store, and the backfill queue. Built only when
/// `[transcribe]` is configured.
pub struct VoiceNotes {
    transcriber: Arc<Transcriber>,
    store: TranscriptStore,
    /// Bounded to `backfill_per_read` slots (at least one): a `read` that
    /// finds the queue full queues nothing, and a later `read` retries.
    queue: mpsc::Sender<BackfillJob>,
    /// One record per event id that is queued, being transcribed, or has
    /// failed transiently. A record that is neither pending nor has a
    /// failure is removed. Locked only inside [`Self::admit`] and
    /// [`Self::finish`], neither of which awaits.
    backfill: Mutex<HashMap<String, BackfillState>>,
}

impl VoiceNotes {
    /// Build the runtime. The receiver goes to [`Self::run_backfill`].
    pub fn new(
        transcriber: Arc<Transcriber>,
        store: TranscriptStore,
    ) -> (Arc<Self>, mpsc::Receiver<BackfillJob>) {
        let (queue, rx) = mpsc::channel(transcriber.backfill_per_read().max(1));
        (
            Arc::new(Self {
                transcriber,
                store,
                queue,
                backfill: Mutex::new(HashMap::new()),
            }),
            rx,
        )
    }

    pub fn transcriber(&self) -> &Arc<Transcriber> {
        &self.transcriber
    }

    /// The stored body for `event_id`. A store error is logged and read as
    /// "nothing stored": the caller falls back to what it would have done
    /// without this module.
    pub async fn stored(&self, event_id: &str) -> Option<String> {
        match self.store.get(event_id).await {
            Ok(body) => body,
            Err(err) => {
                eprintln!("safehoused: transcript lookup for {event_id} failed: {err:#}");
                None
            }
        }
    }

    /// Store one transcription outcome if it is final (a transcript, or a
    /// failure a retry cannot change); a transient failure is not stored, so
    /// a later `read` backfills the note. Returns whether it was stored.
    /// Errors are logged, never fatal: the message has already been delivered.
    pub async fn persist(&self, event_id: &str, outcome: &Transcription) -> bool {
        if !outcome.is_final() {
            return false;
        }
        if let Err(err) = self.store.put(event_id, outcome.body()).await {
            eprintln!("safehoused: storing the transcript for {event_id} failed: {err:#}");
            return false;
        }
        true
    }

    /// The `read` op's lookup. `events` are the page's timeline events in
    /// **chronological** order, as `read` holds them. They are walked newest
    /// first, so the backfill budget goes to the most recent notes.
    /// Returns the stored body of every `m.audio` event that has one, keyed
    /// by event id. Each `m.audio` event without one is queued for backfill,
    /// up to `backfill_per_read` per call. Never transcribes inline, so it
    /// never stalls the read.
    ///
    /// The events are only borrowed (#414): a page with no audio on it, which
    /// is most pages, is skimmed without copying anything. Content is cloned
    /// for a [`BackfillJob`] alone, which outlives the read. An event with no
    /// string `event_id` or no `content` is passed over.
    pub async fn bodies_for_read(&self, events: &[Value]) -> HashMap<String, String> {
        let mut bodies = HashMap::new();
        let mut budget = self.transcriber.backfill_per_read();
        for event in events.iter().rev() {
            let Some(event_id) = event.get("event_id").and_then(Value::as_str) else {
                continue;
            };
            let Some(content) = event.get("content") else {
                continue;
            };
            // #277: a TTS voice reply is this daemon's own output (or a peer
            // daemon's), a copy of text that was already delivered — never
            // something to transcribe back.
            if tts::is_tts_event(content) {
                continue;
            }
            // Only the worker needs the audio metadata and owned filename.
            if content["msgtype"] != "m.audio" {
                continue;
            }
            if let Some(body) = self.stored(event_id).await {
                bodies.insert(event_id.to_owned(), body);
                continue;
            }
            if budget == 0 {
                continue;
            }
            match self.admit(event_id, content) {
                Admission::Queued => budget -= 1,
                Admission::Passed => {}
                // The worker is behind. Stop queueing, but keep looking up
                // stored bodies for the remaining events.
                Admission::Full => budget = 0,
            }
        }
        bodies
    }

    /// Queue `event_id` for backfill, unless it is already queued or running
    /// or has used up its retries. The whole decision is made under the one
    /// lock [`Self::finish`] takes (#589): a read that overlaps the end of a
    /// run finds the note either still pending or with that run counted,
    /// never in between. The send is non-blocking and inside the lock, so
    /// the worker cannot finish the job before it is marked pending.
    fn admit(&self, event_id: &str, content: &Value) -> Admission {
        let mut backfill = self.backfill.lock().expect("backfill lock");
        if backfill
            .get(event_id)
            .is_some_and(|note| note.pending || note.failures >= MAX_BACKFILL_ATTEMPTS)
        {
            return Admission::Passed;
        }
        // Reserve before copying potentially large waveforms under the lock.
        let Ok(slot) = self.queue.try_reserve() else {
            return Admission::Full;
        };
        slot.send(BackfillJob {
            event_id: event_id.to_owned(),
            content: content.clone(),
        });
        backfill.entry(event_id.to_owned()).or_default().pending = true;
        Admission::Queued
    }

    /// Close a backfill job: clear the note's pending flag and settle its
    /// failure count in one step, the counterpart of [`Self::admit`]. Called
    /// after the outcome is stored (or found not storable), so a `read` that
    /// starts once the note is no longer pending finds its stored body or
    /// its counted failure.
    fn finish(&self, event_id: String, attempt: Attempt) {
        let mut backfill = self.backfill.lock().expect("backfill lock");
        let mut note = backfill.remove(&event_id).unwrap_or_default();
        note.pending = false;
        match attempt {
            Attempt::Uncounted => {}
            Attempt::Failed => note.failures += 1,
            Attempt::Final => note.failures = 0,
        }
        // Kept only while it still says something: the map stays as small as
        // the notes that are in flight or have failed.
        if note.failures > 0 {
            backfill.insert(event_id, note);
        }
    }

    /// Transcribe one queued note at backfill priority and store the outcome
    /// if it is final. `fetch` downloads and decrypts the audio from the
    /// event content. A transient failure is left unstored for a later
    /// `read`; a preempted run does not count as an attempt.
    ///
    /// Nothing is downloaded, run or written when a body is already stored:
    /// a live delivery got there first, and that body is what the mailbox
    /// was given. The store is looked up only after the wait for live notes
    /// (#678), inside [`Transcriber::transcribe_backfill`]: the note waited
    /// for may be this one, with its body stored during the wait. Looked up
    /// before the wait, the worker went on to transcribe the note a second
    /// time and wrote that outcome over the delivered one.
    pub async fn backfill_one<F, Fut>(&self, job: BackfillJob, fetch: F)
    where
        F: FnOnce(Value) -> Fut,
        Fut: Future<Output = std::result::Result<Vec<u8>, String>>,
    {
        let BackfillJob { event_id, content } = job;
        let mut attempt = Attempt::Uncounted;
        if let Some(note) = transcribe::audio_note_from_content(&content) {
            let outcome = self
                .transcriber
                .transcribe_backfill(
                    &note,
                    async { self.stored(&event_id).await.is_none() },
                    || fetch(content),
                )
                .await;
            if let Some(outcome) = outcome {
                attempt = Attempt::of(&outcome);
                match &outcome {
                    Transcription::Transcribed { .. } => {
                        println!("safehoused: backfilled the transcript of {event_id}")
                    }
                    Transcription::Fallback { reason, .. } => {
                        let retry = if matches!(attempt, Attempt::Failed) {
                            " (not stored; a later read retries)"
                        } else {
                            ""
                        };
                        eprintln!(
                            "safehoused: backfill of {event_id} not transcribed: {reason}{retry}"
                        )
                    }
                }
                self.persist(&event_id, &outcome).await;
            }
        }
        self.finish(event_id, attempt);
    }

    /// The backfill worker: one note at a time, for the life of the process.
    pub async fn run_backfill<F, Fut>(
        self: Arc<Self>,
        mut rx: mpsc::Receiver<BackfillJob>,
        fetch: F,
    ) where
        F: Fn(Value) -> Fut,
        Fut: Future<Output = std::result::Result<Vec<u8>, String>>,
    {
        while let Some(job) = rx.recv().await {
            self.backfill_one(job, &fetch).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        path::Path,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use futures_util::FutureExt;
    use serde_json::json;

    use super::*;
    use crate::{
        test_support::{offline_client, Scratch},
        transcribe::{TranscribeConfig, DEFAULT_MAX_BYTES},
    };

    fn config(command: &[&str], backfill_per_read: usize) -> TranscribeConfig {
        TranscribeConfig {
            command: command.iter().map(|s| (*s).to_owned()).collect(),
            max_seconds: 600,
            timeout_seconds: 10,
            max_bytes: DEFAULT_MAX_BYTES,
            post_transcript: false,
            backfill_per_read,
        }
    }

    async fn voice_notes(
        command: &[&str],
        backfill_per_read: usize,
    ) -> (Arc<VoiceNotes>, mpsc::Receiver<BackfillJob>) {
        let store =
            TranscriptStore::with_cipher(offline_client().await, StoreCipher::new().unwrap());
        let transcriber = Transcriber::open(config(command, backfill_per_read)).unwrap();
        VoiceNotes::new(transcriber, store)
    }

    fn audio(filename: &str) -> Value {
        json!({
            "msgtype": "m.audio",
            "body": filename,
            "info": { "duration": 41_500 },
            "org.matrix.msc3245.voice": {},
        })
    }

    /// A timeline event as `read` holds it. The lookup reads only its
    /// `event_id` and `content`.
    fn event(event_id: &str, content: Value) -> Value {
        json!({
            "type": "m.room.message",
            "event_id": event_id,
            "content": content,
        })
    }

    /// The backfill's record of `event_id`, if it keeps one.
    fn record(voice: &VoiceNotes, event_id: &str) -> Option<BackfillState> {
        voice.backfill.lock().unwrap().get(event_id).copied()
    }

    #[tokio::test]
    async fn a_stored_body_round_trips_and_is_encrypted_at_rest() {
        let client = offline_client().await;
        let store = TranscriptStore::with_cipher(client.clone(), StoreCipher::new().unwrap());
        assert_eq!(store.get("$a").await.unwrap(), None);
        let body = "🎙 (voice note, 0:42) ship it";
        store.put("$a", body).await.unwrap();
        assert_eq!(store.get("$a").await.unwrap().as_deref(), Some(body));
        // What the state store holds is neither the text nor keyed by the id.
        let raw = client
            .state_store()
            .get_custom_value(&store.key("$a"))
            .await
            .unwrap()
            .expect("entry stored under the hashed key");
        assert!(!String::from_utf8_lossy(&raw).contains("ship it"));
        assert!(client
            .state_store()
            .get_custom_value(b"$a")
            .await
            .unwrap()
            .is_none());
        // Older readers expect a "body" field in the decrypted object.
        let entry: Value = store.cipher.decrypt_value(&raw).unwrap();
        assert_eq!(entry["body"], body);
    }

    /// Each open gets a client of its own on one SQLite directory, as a daemon
    /// restart does, so the key can only come back from disk.
    #[tokio::test]
    async fn the_store_key_survives_a_reopen_under_the_same_passphrase() {
        async fn client(dir: &Path) -> Client {
            Client::builder()
                .homeserver_url("http://127.0.0.1:1")
                .sqlite_store(dir, None)
                .build()
                .await
                .expect("client")
        }
        let dir = Scratch::new("safehoused-transcripts-reopen");

        let first = TranscriptStore::open(client(dir.path()).await, "pass")
            .await
            .unwrap();
        first.put("$a", "hello").await.unwrap();
        drop(first);

        let second = TranscriptStore::open(client(dir.path()).await, "pass")
            .await
            .unwrap();
        assert_eq!(second.get("$a").await.unwrap().as_deref(), Some("hello"));
        drop(second);

        assert!(TranscriptStore::open(client(dir.path()).await, "wrong")
            .await
            .is_err());
    }

    #[tokio::test]
    async fn read_queues_at_most_n_and_newest_first() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 2).await;
        // Oldest first, as `read` holds the page: `$note4` is the newest.
        let events: Vec<Value> = (0..5)
            .map(|i| event(&format!("$note{i}"), audio("Voice message.ogg")))
            .collect();
        let bodies = voice.bodies_for_read(&events).await;
        assert!(bodies.is_empty(), "nothing is transcribed inline");
        let queued: Vec<String> = std::iter::from_fn(|| rx.try_recv().ok())
            .map(|j| j.event_id)
            .collect();
        assert_eq!(queued, vec!["$note4", "$note3"]);
    }

    #[tokio::test]
    async fn a_full_queue_still_returns_stored_bodies_for_older_rows() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 2).await;
        voice.store.put("$old", "stored transcript").await.unwrap();
        let mut note = audio("new.ogg");
        note["url"] = json!("mxc://example.org/abc");
        let events = [event("$old", audio("old.ogg")), event("$new", note)];
        voice.bodies_for_read(&events).await;
        voice
            .backfill_one(rx.try_recv().expect("first attempt"), |_| async {
                Err("try again".to_owned())
            })
            .await;

        // Fill both slots before the retry. Being turned away must leave
        // the failed note eligible and the older transcript visible.
        voice
            .bodies_for_read(&[event("$p0", audio("p0.ogg")), event("$p1", audio("p1.ogg"))])
            .await;
        let bodies = voice.bodies_for_read(&events).await;
        assert_eq!(
            bodies.get("$old").map(String::as_str),
            Some("stored transcript")
        );
        assert_eq!(
            record(&voice, "$new"),
            Some(BackfillState {
                pending: false,
                failures: 1
            })
        );

        // Free one slot, then read again while the retry is in flight.
        assert_eq!(rx.try_recv().unwrap().event_id, "$p1");
        voice.bodies_for_read(&events).await;
        assert_eq!(rx.try_recv().unwrap().event_id, "$p0");
        let retry = rx.try_recv().expect("queued once there was room");
        assert_eq!(retry.event_id, "$new");
        assert_eq!(retry.content, events[1]["content"]);
        voice.bodies_for_read(&events).await;
        assert!(rx.try_recv().is_err(), "queued the retry twice");
    }

    #[tokio::test]
    async fn a_closed_queue_leaves_the_retry_record_unchanged() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 1).await;
        voice.store.put("$old", "stored transcript").await.unwrap();
        let events = [
            event("$old", audio("old.ogg")),
            event("$new", audio("new.ogg")),
        ];
        voice.bodies_for_read(&events).await;
        voice.finish(rx.try_recv().unwrap().event_id, Attempt::Failed);
        let failed = record(&voice, "$new").unwrap();

        rx.close();
        let bodies = voice.bodies_for_read(&events).await;
        assert_eq!(bodies["$old"], "stored transcript");
        assert_eq!(record(&voice, "$new"), Some(failed));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_note_already_queued_is_not_queued_again() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 3).await;
        let events = vec![event("$a", audio("a.ogg"))];
        voice.bodies_for_read(&events).await;
        voice.bodies_for_read(&events).await;
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_err(), "queued twice");
    }

    #[tokio::test]
    async fn zero_backfill_queues_nothing() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 0).await;
        voice.store.put("$old", "stored transcript").await.unwrap();
        let events = [
            event("$old", json!({ "msgtype": "m.audio" })),
            event("$a", audio("a.ogg")),
        ];
        assert_eq!(
            voice.bodies_for_read(&events).await["$old"],
            "stored transcript"
        );
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn non_audio_rows_are_never_looked_up_or_queued() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 2).await;
        let events = vec![event("$t", json!({ "msgtype": "m.text", "body": "hi" }))];
        assert!(voice.bodies_for_read(&events).await.is_empty());
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn events_without_an_id_or_content_are_passed_over() {
        // One slot: anything newer than `$ok` that took it would keep `$ok`
        // out of the queue.
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 1).await;
        let events = vec![
            event("$ok", audio("ok.ogg")),
            json!({ "content": audio("no-id.ogg") }),
            json!({ "event_id": 7, "content": audio("numeric-id.ogg") }),
            json!({ "event_id": "$no-content" }),
        ];
        assert!(voice.bodies_for_read(&events).await.is_empty());
        let queued: Vec<String> = std::iter::from_fn(|| rx.try_recv().ok())
            .map(|j| j.event_id)
            .collect();
        assert_eq!(queued, vec!["$ok"]);
    }

    #[tokio::test]
    async fn a_tts_voice_reply_is_neither_looked_up_nor_queued() {
        // #277: the marker is checked here, before the audio check, so the
        // newer voice reply neither takes the one slot nor reads the store.
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 1).await;
        let mut reply = audio("reply.ogg");
        reply[tts::TTS_KEY] = json!({ "v": 1, "from": "writer_agent" });
        voice.store.put("$reply", "never folded in").await.unwrap();
        let events = vec![event("$human", audio("human.ogg")), event("$reply", reply)];
        assert!(voice.bodies_for_read(&events).await.is_empty());
        let queued: Vec<String> = std::iter::from_fn(|| rx.try_recv().ok())
            .map(|j| j.event_id)
            .collect();
        assert_eq!(queued, vec!["$human"]);
    }

    #[tokio::test]
    async fn a_queued_job_carries_the_events_content() {
        // The event's `content`, not the event around it: that is what the
        // worker reads the audio's metadata and media source from.
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 1).await;
        voice.bodies_for_read(&[event("$a", audio("a.ogg"))]).await;
        let job = rx.try_recv().expect("queued");
        assert_eq!(job.event_id, "$a");
        assert_eq!(job.content, audio("a.ogg"));
    }

    #[tokio::test]
    async fn backfill_transcribes_once_and_stores_the_outcome() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 2).await;
        let events = vec![event("$old", audio("Voice message.ogg"))];
        voice.bodies_for_read(&events).await;
        let fetches = AtomicUsize::new(0);
        let fetch = |_content: Value| {
            fetches.fetch_add(1, Ordering::SeqCst);
            async { Ok(b"from the archive".to_vec()) }
        };
        voice.backfill_one(rx.try_recv().unwrap(), &fetch).await;

        let bodies = voice.bodies_for_read(&events).await;
        assert_eq!(
            bodies.get("$old").map(String::as_str),
            Some("🎙 (voice note, 0:42) from the archive")
        );
        assert!(rx.try_recv().is_err(), "a stored note is not queued again");
        // A stale duplicate job does not run the model a second time.
        voice
            .backfill_one(
                BackfillJob {
                    event_id: "$old".to_owned(),
                    content: audio("Voice message.ogg"),
                },
                &fetch,
            )
            .await;
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_transient_backfill_failure_is_not_stored_and_is_retried() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 2).await;
        let events = vec![event("$old", audio("Voice message.ogg"))];
        voice.bodies_for_read(&events).await;
        // A homeserver hiccup: nothing is stored...
        voice
            .backfill_one(rx.try_recv().unwrap(), |_| async {
                Err("M_UNKNOWN: try again".to_owned())
            })
            .await;
        assert_eq!(voice.stored("$old").await, None);
        // ...so the next read queues the note again, and that run succeeds.
        assert!(voice.bodies_for_read(&events).await.is_empty());
        voice
            .backfill_one(rx.try_recv().expect("re-queued"), |_| async {
                Ok(b"second time lucky".to_vec())
            })
            .await;
        assert_eq!(
            voice
                .bodies_for_read(&events)
                .await
                .get("$old")
                .map(String::as_str),
            Some("🎙 (voice note, 0:42) second time lucky")
        );
    }

    #[tokio::test]
    async fn a_missing_transcriber_is_not_stored_as_the_notes_outcome() {
        // An operator-fixable condition, not a fact about the note.
        let (voice, mut rx) = voice_notes(&["/nonexistent/whisper-cli"], 2).await;
        let events = vec![event("$old", audio("Voice message.ogg"))];
        voice.bodies_for_read(&events).await;
        voice
            .backfill_one(rx.try_recv().unwrap(), |_| async { Ok(b"audio".to_vec()) })
            .await;
        assert!(voice.bodies_for_read(&events).await.is_empty());
        assert!(rx.try_recv().is_ok(), "queued again for a later run");
    }

    #[tokio::test]
    async fn a_final_backfill_failure_is_stored_and_not_retried() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 2).await;
        // Twenty minutes, over the 600s cap with no placeholder to trim with.
        let mut long = audio("Voice message.ogg");
        long["info"]["duration"] = json!(20 * 60 * 1000);
        let events = vec![event("$long", long)];
        voice.bodies_for_read(&events).await;
        voice
            .backfill_one(rx.try_recv().unwrap(), |_| async { Ok(b"audio".to_vec()) })
            .await;
        let body = voice
            .bodies_for_read(&events)
            .await
            .remove("$long")
            .unwrap();
        assert!(body.contains("Voice message.ogg"), "{body}");
        assert!(body.contains("max_seconds"), "{body}");
        assert!(rx.try_recv().is_err(), "a final outcome is not retried");
    }

    #[tokio::test]
    async fn a_note_that_keeps_failing_stops_being_queued() {
        // One slot per read, and two notes with nothing stored. `$newest` is
        // met first, so it gets the slot for as long as it may be queued.
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 1).await;
        let events = vec![
            event("$older", audio("older.ogg")),
            event("$newest", audio("newest.ogg")),
        ];
        let fetched = Mutex::new(Vec::new());
        let fail = |content: Value| {
            let name = content["body"].as_str().unwrap().to_owned();
            fetched.lock().unwrap().push(name);
            async { Err("M_NOT_FOUND".to_owned()) }
        };

        for _ in 0..MAX_BACKFILL_ATTEMPTS - 1 {
            voice.bodies_for_read(&events).await;
            let job = rx.try_recv().expect("queued");
            assert_eq!(job.event_id, "$newest");
            assert!(rx.try_recv().is_err(), "one slot, two notes queued");
            voice.backfill_one(job, &fail).await;
        }
        // The third run is off the queue but has not failed yet.
        voice.bodies_for_read(&events).await;
        let third = rx.try_recv().expect("queued a third time");
        assert_eq!(third.event_id, "$newest");

        // Before the third failure `$newest` is pending: it is passed over
        // without spending the slot, which goes to the older note (#589).
        voice.bodies_for_read(&events).await;
        let job = rx
            .try_recv()
            .expect("a pending note kept the slot from the older one");
        assert_eq!(job.event_id, "$older");
        assert!(rx.try_recv().is_err(), "a pending note was queued again");
        voice.backfill_one(job, &fail).await;

        // After it `$newest` is out of retries, and the slot is again the
        // older note's.
        voice.backfill_one(third, &fail).await;
        voice.bodies_for_read(&events).await;
        let job = rx
            .try_recv()
            .expect("an exhausted note kept the slot from the older one");
        assert_eq!(job.event_id, "$older");
        assert!(rx.try_recv().is_err(), "retried past the attempt bound");
        voice.backfill_one(job, &fail).await;

        assert_eq!(
            *fetched.lock().unwrap(),
            [
                "newest.ogg",
                "newest.ogg",
                "older.ogg",
                "newest.ogg",
                "older.ogg"
            ]
        );
        assert_eq!(voice.stored("$newest").await, None, "still not stored");
    }

    #[tokio::test]
    async fn a_preempted_run_keeps_the_failures_already_counted() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 1).await;
        let events = vec![event("$old", audio("Voice message.ogg"))];
        let fail = |_: Value| async { Err("M_UNKNOWN: try again".to_owned()) };
        for _ in 0..MAX_BACKFILL_ATTEMPTS - 1 {
            voice.bodies_for_read(&events).await;
            voice
                .backfill_one(rx.try_recv().expect("queued"), &fail)
                .await;
        }

        // The third run is in its download when a live note arrives.
        voice.bodies_for_read(&events).await;
        let job = rx.try_recv().expect("queued a third time");
        let (started, in_fetch) = tokio::sync::oneshot::channel();
        let backfill = {
            let voice = voice.clone();
            tokio::spawn(async move {
                voice
                    .backfill_one(job, |_| async move {
                        let _ = started.send(());
                        std::future::pending::<std::result::Result<Vec<u8>, String>>().await
                    })
                    .await
            })
        };
        in_fetch.await.expect("the backfill run never started");
        let note = transcribe::audio_note_from_content(&audio("live.ogg")).unwrap();
        let live = voice
            .transcriber()
            .transcribe(&note, || async {
                // Held until the backfill run has given way to this note.
                backfill.await.unwrap();
                Ok(b"fast".to_vec())
            })
            .await;
        assert!(
            matches!(live, Transcription::Transcribed { .. }),
            "{live:?}"
        );

        // The cancelled run is neither a failure nor a fresh start.
        assert_eq!(
            record(&voice, "$old"),
            Some(BackfillState {
                pending: false,
                failures: MAX_BACKFILL_ATTEMPTS - 1
            })
        );
        voice.bodies_for_read(&events).await;
        voice
            .backfill_one(
                rx.try_recv().expect("a preempted run used up an attempt"),
                &fail,
            )
            .await;
        voice.bodies_for_read(&events).await;
        assert!(
            rx.try_recv().is_err(),
            "a preempted run wiped the failures before it"
        );
    }

    #[tokio::test]
    async fn a_note_turned_away_by_a_full_queue_is_queued_by_a_later_read() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 1).await;
        voice.bodies_for_read(&[event("$a", audio("a.ogg"))]).await;
        // The one-slot queue is full, so `$b` is not sent. It must not be
        // marked pending either: no job would ever clear that.
        let events = vec![event("$b", audio("b.ogg"))];
        voice.bodies_for_read(&events).await;
        assert_eq!(record(&voice, "$b"), None);
        assert_eq!(rx.try_recv().expect("queued").event_id, "$a");
        assert!(rx.try_recv().is_err(), "the queue holds one job");
        // With room again it is queued like any other note.
        voice.bodies_for_read(&events).await;
        assert_eq!(
            rx.try_recv().expect("queued once there was room").event_id,
            "$b"
        );
    }

    #[tokio::test]
    async fn a_body_stored_while_a_job_waits_ends_the_job_without_a_run() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 1).await;
        let events = vec![event("$late", audio("Voice message.ogg"))];
        voice.bodies_for_read(&events).await;
        voice
            .backfill_one(rx.try_recv().expect("queued"), |_| async {
                Err("M_UNKNOWN: try again".to_owned())
            })
            .await;
        voice.bodies_for_read(&events).await;
        let job = rx.try_recv().expect("queued again");
        // The live path delivers the note and stores its transcript first.
        let live = Transcription::Transcribed {
            body: "🎙 (voice note, 0:42) live".to_owned(),
            transcript: "live".to_owned(),
        };
        assert!(voice.persist("$late", &live).await);
        let fetches = AtomicUsize::new(0);
        voice
            .backfill_one(job, |_| {
                fetches.fetch_add(1, Ordering::SeqCst);
                async { Ok(b"backfill".to_vec()) }
            })
            .await;
        assert_eq!(fetches.load(Ordering::SeqCst), 0, "ran over a stored body");
        // The job is closed, and the earlier failure is neither counted
        // twice nor forgotten.
        assert_eq!(
            record(&voice, "$late"),
            Some(BackfillState {
                pending: false,
                failures: 1
            })
        );
        let bodies = voice.bodies_for_read(&events).await;
        assert_eq!(
            bodies.get("$late").map(String::as_str),
            Some("🎙 (voice note, 0:42) live")
        );
        assert!(rx.try_recv().is_err(), "a stored note is not queued again");
    }

    #[tokio::test]
    async fn a_body_stored_while_a_job_waits_for_a_live_note_is_not_overwritten() {
        // #678: a `read` queued the note while its live transcription was
        // still in flight, so the worker has to wait for it. What the live
        // path stores during that wait is what the mailbox got, and the job
        // must end there: no second download, no second model run, and no
        // other body written over it.
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 1).await;
        let events = vec![event("$late", audio("Voice message.ogg"))];
        voice.bodies_for_read(&events).await;
        voice
            .backfill_one(rx.try_recv().expect("queued"), |_| async {
                Err("M_UNKNOWN: try again".to_owned())
            })
            .await;
        voice.bodies_for_read(&events).await;
        let job = rx.try_recv().expect("queued again");

        let live_note = voice.transcriber().hold_backfill();
        let fetches = AtomicUsize::new(0);
        let mut worker = Box::pin(voice.backfill_one(job, |_| {
            fetches.fetch_add(1, Ordering::SeqCst);
            async { Ok(b"backfill".to_vec()) }
        }));
        assert!(worker.as_mut().now_or_never().is_none());
        assert_eq!(voice.transcriber().backfill_runs(), 1);

        // The live path delivers the note and stores its transcript, and
        // only then lets the backfill go (`deferred.rs`).
        let live = Transcription::Transcribed {
            body: "🎙 (voice note, 0:42) live".to_owned(),
            transcript: "live".to_owned(),
        };
        assert!(voice.persist("$late", &live).await);
        drop(live_note);
        worker.await;

        assert_eq!(fetches.load(Ordering::SeqCst), 0, "ran over a stored body");
        assert_eq!(
            voice.stored("$late").await.as_deref(),
            Some("🎙 (voice note, 0:42) live"),
            "the body the mailbox got was replaced"
        );
        // The job is closed, and the earlier failure is neither counted
        // twice nor forgotten.
        assert_eq!(
            record(&voice, "$late"),
            Some(BackfillState {
                pending: false,
                failures: 1
            })
        );
        let bodies = voice.bodies_for_read(&events).await;
        assert_eq!(
            bodies.get("$late").map(String::as_str),
            Some("🎙 (voice note, 0:42) live")
        );
        assert!(rx.try_recv().is_err(), "a stored note is not queued again");
    }

    #[tokio::test]
    async fn a_job_that_waited_for_a_live_note_runs_if_nothing_was_stored() {
        // The other side of #678: the live transcription failed in passing,
        // so nothing was stored and the waiting job is the retry.
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 1).await;
        let events = vec![event("$late", audio("Voice message.ogg"))];
        voice.bodies_for_read(&events).await;
        let job = rx.try_recv().expect("queued");

        let live_note = voice.transcriber().hold_backfill();
        let fetches = AtomicUsize::new(0);
        let mut worker = Box::pin(voice.backfill_one(job, |_| {
            fetches.fetch_add(1, Ordering::SeqCst);
            async { Ok(b"backfill".to_vec()) }
        }));
        assert!(worker.as_mut().now_or_never().is_none());
        assert_eq!(voice.transcriber().backfill_runs(), 1);

        let note = transcribe::audio_note_from_content(&audio("Voice message.ogg")).unwrap();
        let live = Transcription::abandoned(&note, "transcription failed: killed".to_owned());
        assert!(
            !voice.persist("$late", &live).await,
            "a transient failure was stored"
        );
        drop(live_note);
        worker.await;

        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        assert_eq!(
            voice.stored("$late").await.as_deref(),
            Some("🎙 (voice note, 0:42) backfill")
        );
        assert_eq!(record(&voice, "$late"), None);
    }

    #[tokio::test]
    async fn a_note_with_a_final_outcome_leaves_no_backfill_record() {
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 1).await;
        let events = vec![event("$a", audio("Voice message.ogg"))];
        voice.bodies_for_read(&events).await;
        assert_eq!(
            record(&voice, "$a"),
            Some(BackfillState {
                pending: true,
                failures: 0
            })
        );
        voice
            .backfill_one(rx.try_recv().expect("queued"), |_| async {
                Err("M_UNKNOWN: try again".to_owned())
            })
            .await;
        assert_eq!(
            record(&voice, "$a"),
            Some(BackfillState {
                pending: false,
                failures: 1
            })
        );
        voice.bodies_for_read(&events).await;
        assert_eq!(
            record(&voice, "$a"),
            Some(BackfillState {
                pending: true,
                failures: 1
            })
        );
        voice
            .backfill_one(rx.try_recv().expect("queued again"), |_| async {
                Ok(b"second time lucky".to_vec())
            })
            .await;
        assert!(
            voice.backfill.lock().unwrap().is_empty(),
            "a settled note is still on record"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn overlapping_reads_never_fetch_a_note_a_fourth_time() {
        // #589, without a scheduling hook: readers keep reading a note while
        // a worker fails it, the way connection tasks share one `VoiceNotes`
        // with the backfill worker. The end of every run is met by reads on
        // both sides of it, and to each of them the third must leave the
        // note pending or out of retries. A read that finds it neither
        // queues a fourth run, which the per-note count shows. With the
        // count and the pending set behind separate locks, 3 to 12 notes in
        // a hundred got that fourth run here, so 1,000 notes do not miss it.
        const NOTES: usize = 1_000;
        const READERS: usize = 8;
        let page = |i: usize| [event(&format!("${i}"), audio("Voice message.ogg"))];
        let (voice, mut rx) = voice_notes(&["/bin/cat"], 1).await;
        // Per note: downloads started, and runs finished. One more of each
        // for the note that marks the end of the queue, below.
        let counters = || Arc::new((0..=NOTES).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>());
        let (fetched, settled) = (counters(), counters());

        let worker = {
            let (voice, fetched, settled) = (voice.clone(), fetched.clone(), settled.clone());
            tokio::spawn(async move {
                while let Some(job) = rx.recv().await {
                    let i: usize = job.event_id[1..].parse().unwrap();
                    voice
                        .backfill_one(job, |_| async {
                            fetched[i].fetch_add(1, Ordering::SeqCst);
                            // A failing download of varying length, so runs
                            // end at different points in the readers' loops.
                            for _ in 0..i % 4 {
                                tokio::task::yield_now().await;
                            }
                            Err("M_UNKNOWN: try again".to_owned())
                        })
                        .await;
                    settled[i].fetch_add(1, Ordering::SeqCst);
                }
            })
        };
        let readers: Vec<_> = (0..READERS)
            .map(|_| {
                let (voice, settled) = (voice.clone(), settled.clone());
                tokio::spawn(async move {
                    for i in 0..NOTES {
                        let events = page(i);
                        // Through the note's three failures, and once more
                        // after the last of them.
                        loop {
                            let exhausted =
                                settled[i].load(Ordering::SeqCst) >= MAX_BACKFILL_ATTEMPTS as usize;
                            voice.bodies_for_read(&events).await;
                            tokio::task::yield_now().await;
                            if exhausted {
                                break;
                            }
                        }
                    }
                })
            })
            .collect();
        let reads = async {
            for reader in readers {
                reader.await.unwrap();
            }
            // The worker takes jobs in order: once it has run a note queued
            // after the last read above, it has run all those reads queued.
            let last = page(NOTES);
            while settled[NOTES].load(Ordering::SeqCst) == 0 {
                voice.bodies_for_read(&last).await;
                tokio::task::yield_now().await;
            }
        };
        // A note stuck short of three failures would keep its readers going.
        tokio::time::timeout(std::time::Duration::from_secs(60), reads)
            .await
            .expect("a note was never failed three times");
        worker.abort();

        let wrong: Vec<(usize, usize)> = fetched[..NOTES]
            .iter()
            .map(|n| n.load(Ordering::SeqCst))
            .enumerate()
            .filter(|(_, n)| *n != MAX_BACKFILL_ATTEMPTS as usize)
            .collect();
        assert!(
            wrong.is_empty(),
            "{} of {NOTES} notes were not fetched exactly {MAX_BACKFILL_ATTEMPTS} times; \
             the first (note, fetches): {:?}",
            wrong.len(),
            &wrong[..wrong.len().min(5)]
        );
    }

    #[tokio::test]
    async fn a_live_note_preempts_a_running_backfill() {
        // The backfill's transcriber would run for 30s; the live note's own
        // timeout is 5s. The live note is transcribed at once, and the
        // cancelled backfill is left unstored and queued again by a later read.
        let dir = Scratch::new("safehoused-backfill-preempt");
        let started = dir.join("started");
        // `started` is the script's `$1`.
        let script = "if [ \"$(cat)\" = slow ]; then touch \"$1\"; sleep 30; fi; echo live text";
        let store =
            TranscriptStore::with_cipher(offline_client().await, StoreCipher::new().unwrap());
        let mut cfg = config(
            &["/bin/sh", "-c", script, "sh", started.to_str().unwrap()],
            2,
        );
        cfg.timeout_seconds = 5;
        let (voice, mut rx) = VoiceNotes::new(Transcriber::open(cfg).unwrap(), store);

        let events = vec![event("$old", audio("Voice message.ogg"))];
        voice.bodies_for_read(&events).await;
        let job = rx.try_recv().unwrap();
        let backfill = {
            let voice = voice.clone();
            tokio::spawn(async move {
                voice
                    .backfill_one(job, |_| async { Ok(b"slow".to_vec()) })
                    .await
            })
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !started.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the backfill's transcriber never started");

        let begun = std::time::Instant::now();
        let note = transcribe::audio_note_from_content(&audio("live.ogg")).unwrap();
        let live = voice
            .transcriber()
            .transcribe(&note, || async { Ok(b"fast".to_vec()) })
            .await;
        assert!(
            matches!(live, Transcription::Transcribed { .. }),
            "{live:?}"
        );
        assert!(begun.elapsed() < std::time::Duration::from_secs(3));

        backfill.await.unwrap();
        assert_eq!(voice.stored("$old").await, None);
        voice.bodies_for_read(&events).await;
        assert!(rx.try_recv().is_ok(), "the preempted note is queued again");
    }
}
