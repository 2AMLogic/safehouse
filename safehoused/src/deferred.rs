//! Keep delivering while a voice note is transcribed (#389).
//!
//! Only the transcription runs in its own task. Routing stays on the sync
//! task, so nothing here routes concurrently with anything else. A note that
//! needs transcribing, and everything that follows it in its room, waits in
//! the mailbox database ([`Mailbox::defer`](crate::mailbox::Mailbox::defer))
//! and is routed from there, in order, once the note is ready. Other rooms
//! are routed as they arrive, and later sync responses and the RPC socket
//! (at a warm boot too) are not held up.
//!
//! - **Durable.** An event is committed to the queue before the room's
//!   routing position moves past it, and leaves only after it has been
//!   routed. A restart routes what is left, however far back it is. Queued
//!   events are stored decrypted, like mailbox envelopes, and include the
//!   attachment's media key.
//! - **Late room keys (#377).** When an event decrypts late and needs to wait
//!   in the queue, the daemon appends it before clearing its pending-key
//!   record. It goes behind what is already queued, not back to its place in
//!   the timeline. An event that does not need to wait is routed directly,
//!   after that record is cleared, so a stop in between can lose it.
//! - **One at a time.** Only one live note is being transcribed at any
//!   moment, the oldest waiting one, so notes never time out on each other.
//! - **Bounded.** Once a sync response has been routed, at most
//!   [`MAX_WAITING_PER_ROOM`] events wait in a room. Beyond that the note at
//!   the front is delivered untranscribed (a later `read` backfills it).
//! - **One writer.** Only [`Deferred::defer`] adds to the queue and only
//!   [`Deferred::pump`] takes from it, between sync responses. So one read of
//!   a room's queue answers for all of its events in a response (#625).
//! - **Leaving a room** does not discard what arrived while the daemon was in
//!   it, unless the room is forgotten *and* the daemon restarts before it has
//!   been delivered.
//! - **Redactions and edits** keep their place behind the event they target.
//!   Their egress retraction, and dropping a redacted event's wait for a room
//!   key, happen as soon as they arrive. The event they target is not then
//!   published or echoed as a transcript: routing looks for them once, and
//!   only when one of those two is about to happen (#738).

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use matrix_sdk::{
    ruma::{events::AnySyncTimelineEvent, serde::Raw, OwnedRoomId, RoomId},
    Client, Room,
};
use serde::Deserialize;
use serde_json::Value;
use tokio::task::{AbortHandle, JoinHandle};

use crate::{
    envelope, fetch_audio, redaction_target, route_timeline_event, stop_waiting_for_key,
    timeline::observe_thread,
    transcribe::{self, AudioNote, LiveGuard, Transcription},
    transcripts::VoiceNotes,
    tts, HandlerContexts, Turn,
};

/// See the module docs.
pub const MAX_WAITING_PER_ROOM: usize = 500;

type Event = Raw<AnySyncTimelineEvent>;

#[derive(Deserialize)]
struct Shape {
    #[serde(rename = "type")]
    event_type: String,
    event_id: String,
    state_key: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    content: Value,
    #[serde(default)]
    unsigned: serde_json::Map<String, Value>,
}

impl Shape {
    /// Corrections can change the filename but leave the outer msgtype intact.
    /// Only the queue head needs the corrected content and an AudioNote.
    async fn needs_transcription(&self, voice: &VoiceNotes) -> bool {
        self.event_type == "m.room.message"
            && self.state_key.is_none()
            && !self.unsigned.contains_key("redacted_because")
            && self.content["msgtype"] == "m.audio"
            && !tts::is_tts_event(&self.content)
            && voice.stored(&self.event_id).await.is_none()
    }
}

/// Check again at the queue head: a transcript may have been stored while waiting.
async fn untranscribed_note(contexts: &HandlerContexts, raw: &Event) -> Option<(AudioNote, Value)> {
    let voice = contexts.transcriber.as_ref()?;
    let shape: Shape = serde_json::from_str(raw.json().get()).ok()?;
    if !shape.needs_transcription(voice).await {
        return None;
    }
    let mut content = shape.content;
    envelope::apply_correction(&mut content);
    let note = transcribe::audio_note_from_content(&content)?;
    Some((note, content))
}

struct Job {
    room_id: OwnedRoomId,
    event_id: String,
    handle: JoinHandle<Transcription>,
}

/// `Err` is the `transcription failed: …` reason; the fallback body is built
/// from the note the pump reads at the queue head, only when it can use it.
struct Done {
    room_id: OwnedRoomId,
    event_id: String,
    outcome: Result<Transcription, String>,
}

/// Cancels the transcription in progress from outside the sync loop.
#[derive(Clone, Default)]
pub struct Stop(Arc<Mutex<Option<AbortHandle>>>);

impl Stop {
    pub fn stop(&self) {
        if let Some(job) = self.0.lock().unwrap_or_else(|e| e.into_inner()).take() {
            job.abort();
        }
    }

    fn watch(&self, job: AbortHandle) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(job);
    }
}

/// The in-memory side of the queue.
pub struct Deferred {
    job: Option<Job>,
    done: Option<Done>,
    stop: Stop,
    /// Handles of rooms with waiting events: a room left and forgotten is no
    /// longer in the SDK store.
    rooms: HashMap<OwnedRoomId, Room>,
    /// Holds the `read` backfill off while any note is waiting.
    live: Option<LiveGuard>,
    pub limit: usize,
}

impl Default for Deferred {
    fn default() -> Self {
        Self {
            job: None,
            done: None,
            stop: Stop::default(),
            rooms: HashMap::new(),
            live: None,
            limit: MAX_WAITING_PER_ROOM,
        }
    }
}

impl Drop for Deferred {
    fn drop(&mut self) {
        self.stop.stop();
    }
}

impl Deferred {
    pub fn stopper(&self) -> Stop {
        self.stop.clone()
    }

    /// Queue `raw` if it has to wait: it is a note to transcribe, or its room
    /// already has events waiting. `false` means the caller routes it now.
    /// `deliver` is false for history that only seeds thread state.
    ///
    /// `waiting` is what the caller already knows about the room's queue:
    /// `None` until a read of it has succeeded, then whether anything waits
    /// there. One read answers for every event of a room in a sync response
    /// (#625), because nothing else changes the queue meanwhile: routing is
    /// serial, only this function adds to the queue, and only [`Self::pump`]
    /// takes from it, between responses. Anywhere else, pass a fresh `None`.
    pub async fn defer(
        &mut self,
        room: &Room,
        contexts: &HandlerContexts,
        raw: &Event,
        deliver: bool,
        waiting: &mut Option<bool>,
    ) -> bool {
        // Only mail can be a note to transcribe.
        let voice = contexts.transcriber.as_ref().filter(|_| deliver);
        // Nothing waits and this cannot start a queue: routed now, unparsed.
        if *waiting == Some(false) && voice.is_none() {
            return false;
        }
        let Ok(shape) = serde_json::from_str::<Shape>(raw.json().get()) else {
            return false;
        };
        let kind = shape.event_type.as_str();
        if shape.state_key.is_some()
            || !matches!(
                kind,
                "m.room.message" | "m.room.redaction" | "m.room.encrypted"
            )
        {
            return false;
        }
        let event_id = shape.event_id.as_str();
        let room_id = room.room_id().as_str();
        let mailbox = &contexts.registry.mailbox;
        // The durable queue decides, not this run's settings: what a previous
        // run left waiting is not overtaken with transcription turned off.
        let queued = match *waiting {
            Some(queued) => queued,
            None => match mailbox.deferred_exceeds(room_id, 0).await {
                Ok(queued) => {
                    *waiting = Some(queued);
                    queued
                }
                // Still unknown, so the next event asks again.
                Err(err) => {
                    eprintln!(
                        "safehoused: reading the waiting events of {room_id} failed: {err:#}"
                    );
                    false
                }
            },
        };
        if !queued {
            let Some(voice) = voice else {
                return false;
            };
            if !shape.needs_transcription(voice).await {
                return false;
            }
        }
        let target = match kind {
            "m.room.redaction" => redaction_target(raw.json().get()),
            "m.room.message" => envelope::edit_target(&shape.content),
            _ => None,
        }
        .filter(|_| deliver);
        // Before queueing, so a stop in between repeats it. A retraction
        // cannot wait: the publish delay keeps running behind a note.
        if let (Some(egress), Some(target)) = (contexts.egress.as_ref(), target.as_deref()) {
            if let Err(err) = egress.retract(room_id, target).await {
                eprintln!("safehoused: egress retract of {target} in {room_id} failed: {err:#}");
            }
        }
        if let Err(err) = mailbox
            .defer(
                room_id,
                event_id,
                raw.json().get(),
                deliver,
                target.as_deref(),
            )
            .await
        {
            // Routed now instead: out of order, or stalling, but not lost.
            eprintln!("safehoused: could not queue {event_id} in {room_id}: {err:#}");
            // Whatever the write left behind, the next event reads it.
            *waiting = None;
            return false;
        }
        *waiting = Some(true);
        match (kind, target.as_deref()) {
            ("m.room.message", _) if deliver => {
                stop_waiting_for_key(mailbox, room_id, event_id).await
            }
            ("m.room.redaction", Some(target)) => {
                stop_waiting_for_key(mailbox, room_id, target).await
            }
            _ => {}
        }
        self.rooms.insert(room.room_id().to_owned(), room.clone());
        true
    }

    /// Wait for the transcription in progress; pending forever without one.
    /// Cancel-safe. [`Self::pump`] delivers the result.
    pub async fn finished(&mut self) {
        let Some(job) = self.job.as_mut() else {
            return std::future::pending().await;
        };
        let result = (&mut job.handle).await;
        let Some(job) = self.job.take() else {
            return;
        };
        let outcome = result.map_err(|err| format!("transcription failed: {err}"));
        self.done = Some(Done {
            room_id: job.room_id,
            event_id: job.event_id,
            outcome,
        });
    }

    /// Route everything that no longer has to wait, then start transcribing
    /// the oldest note still waiting. Never waits for a transcription.
    pub async fn pump(&mut self, client: &Client, contexts: &HandlerContexts) {
        let mailbox = &contexts.registry.mailbox;
        let rooms = match mailbox.deferred_rooms().await {
            Ok(rooms) => rooms,
            Err(err) => {
                eprintln!("safehoused: reading the waiting events failed: {err:#}");
                return;
            }
        };
        let mut next: Option<(i64, OwnedRoomId, String, AudioNote, Value)> = None;
        for room_id in rooms {
            let Ok(room_id) = RoomId::parse(&room_id) else {
                continue;
            };
            let id = room_id.as_str();
            loop {
                let head = match mailbox.deferred_head(id).await {
                    Ok(Some(head)) => head,
                    Ok(None) => {
                        self.rooms.remove(&room_id);
                        break;
                    }
                    Err(err) => {
                        eprintln!("safehoused: reading the waiting events of {id} failed: {err:#}");
                        break;
                    }
                };
                let room = client
                    .get_room(&room_id)
                    .or_else(|| self.rooms.get(&room_id).cloned());
                let raw = Raw::<AnySyncTimelineEvent>::from_json_string(head.event);
                match (room, raw) {
                    (Some(room), Ok(raw)) => {
                        let mut ready = None;
                        let note = if head.deliver {
                            untranscribed_note(contexts, &raw).await
                        } else {
                            None
                        };
                        if let Some((note, content)) = note {
                            let is_this = |room: &RoomId, event: &str| {
                                room == room_id && event == head.event_id
                            };
                            if self
                                .done
                                .as_ref()
                                .is_some_and(|d| is_this(&d.room_id, &d.event_id))
                            {
                                ready = self.done.take().map(|d| match d.outcome {
                                    Ok(transcription) => transcription,
                                    Err(reason) => Transcription::abandoned(&note, reason),
                                });
                            } else if mailbox
                                .deferred_exceeds(id, self.limit)
                                .await
                                .unwrap_or(false)
                            {
                                if self
                                    .job
                                    .as_ref()
                                    .is_some_and(|j| is_this(&j.room_id, &j.event_id))
                                {
                                    self.stop.stop();
                                    self.job = None;
                                }
                                ready = Some(Transcription::abandoned(
                                    &note,
                                    format!(
                                        "not transcribed: more than {} events were waiting \
                                         behind it",
                                        self.limit
                                    ),
                                ));
                            } else {
                                if next.as_ref().is_none_or(|n| head.seq < n.0) {
                                    next = Some((
                                        head.seq,
                                        room_id.clone(),
                                        head.event_id,
                                        note,
                                        content,
                                    ));
                                }
                                break;
                            }
                        }
                        if head.deliver {
                            // Whether a redaction or edit waits behind it is
                            // for routing to ask, if it needs to know (#738).
                            let turn = Turn {
                                ready,
                                queued_id: Some(head.event_id),
                            };
                            route_timeline_event(client, &room, contexts, &raw, turn).await;
                        } else {
                            let recorded = contexts
                                .registry
                                .recorded_thread_targets(
                                    id,
                                    std::iter::once(head.event_id.as_str()),
                                )
                                .await;
                            observe_thread(&room, contexts, &raw, &recorded).await;
                        }
                    }
                    _ => eprintln!(
                        "safehoused: dropping {} waiting in {id}: the room was forgotten or the \
                         event is unreadable",
                        head.event_id
                    ),
                }
                if let Err(err) = mailbox.remove_deferred(id, head.seq).await {
                    eprintln!("safehoused: a waiting event of {id} may be routed again: {err:#}");
                    break;
                }
            }
        }
        self.done = None;
        let Some(voice) = contexts.transcriber.as_ref() else {
            return;
        };
        if self.job.is_none() {
            if let Some((_, room_id, event_id, note, content)) = next {
                let transcriber = voice.transcriber().clone();
                let client = client.clone();
                let handle = tokio::spawn(async move {
                    transcriber
                        .transcribe(&note, || fetch_audio(client, content))
                        .await
                });
                self.stop.watch(handle.abort_handle());
                self.job = Some(Job {
                    room_id,
                    event_id,
                    handle,
                });
            }
        }
        match (self.job.is_some(), self.live.is_some()) {
            (true, false) => self.live = Some(voice.transcriber().hold_backfill()),
            (false, true) => self.live = None,
            _ => {}
        }
    }
}
