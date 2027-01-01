//! Keep delivering while a voice note is transcribed (#389).
//!
//! Only the transcription runs in its own task. Routing stays on the sync
//! task, so nothing here routes concurrently with anything else. A note that
//! needs transcribing, and everything that follows it in its room, waits in
//! the mailbox database ([`Mailbox::defer`](crate::mailbox::Mailbox::defer))
//! and is routed from there, in order, once the note is ready. Other rooms
//! are routed as they arrive.
//!
//! - **Never inline.** A note the queue cannot take is delivered
//!   untranscribed at once (a later `read` backfills it).
//! - **Durable.** An event is committed to the queue before the room's
//!   routing position moves past it, and leaves only after it has been
//!   routed. A restart routes what is left, however far back it is.
//! - **One at a time.** Only one live note is being transcribed at any
//!   moment, the oldest waiting one, so notes never time out on each other.
//! - **Bounded.** Once a sync response has been routed, at most
//!   [`MAX_WAITING_PER_ROOM`] events wait in a room. Beyond that the note at
//!   the front is delivered untranscribed (a later `read` backfills it).
//! - **Leaving a room** does not discard what arrived while the daemon was in
//!   it, unless the room is forgotten *and* the daemon restarts before it has
//!   been delivered.
//! - **Redactions and edits** keep their place behind the event they target.
//!   Their egress retraction, and dropping a redacted event's wait for a room
//!   key, happen as soon as they arrive.

use std::collections::HashMap;

use matrix_sdk::{
    ruma::{events::AnySyncTimelineEvent, serde::Raw, OwnedRoomId, RoomId},
    Client, Room,
};
use serde::Deserialize;
use serde_json::Value;
use tokio::task::JoinHandle;

use crate::{
    egress, envelope, fetch_audio, redaction_target, route_timeline_event, stop_waiting_for_key,
    timeline::observe_thread,
    transcribe::{self, AudioNote, LiveGuard, Transcription},
    tts, HandlerContexts, Turn,
};

/// See the module docs.
pub const MAX_WAITING_PER_ROOM: usize = 500;

type Event = Raw<AnySyncTimelineEvent>;

#[derive(Deserialize)]
struct Shape {
    #[serde(rename = "type")]
    event_type: String,
    event_id: Option<String>,
    state_key: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    content: Value,
    #[serde(default)]
    unsigned: serde_json::Map<String, Value>,
}

/// The note `raw` is, when routing it now would mean running the transcriber.
async fn untranscribed_note(contexts: &HandlerContexts, raw: &Event) -> Option<(AudioNote, Value)> {
    let voice = contexts.transcriber.as_ref()?;
    let shape: Shape = serde_json::from_str(raw.json().get()).ok()?;
    if shape.event_type != "m.room.message"
        || shape.state_key.is_some()
        || shape.unsigned.contains_key("redacted_because")
    {
        return None;
    }
    let mut content = shape.content;
    if tts::is_tts_event(&content) {
        return None;
    }
    envelope::apply_correction(&mut content);
    let note = transcribe::audio_note_from_content(&content)?;
    if voice.stored(&shape.event_id?).await.is_some() {
        return None;
    }
    Some((note, content))
}

struct Job {
    room_id: OwnedRoomId,
    event_id: String,
    note: AudioNote,
    handle: JoinHandle<Transcription>,
}

struct Done {
    room_id: OwnedRoomId,
    event_id: String,
    outcome: Transcription,
}

/// The in-memory side of the queue.
pub struct Deferred {
    job: Option<Job>,
    done: Option<Done>,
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
            rooms: HashMap::new(),
            live: None,
            limit: MAX_WAITING_PER_ROOM,
        }
    }
}

impl Drop for Deferred {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Deferred {
    /// Leave the note queued. Shutdown can join the aborted task to know
    /// its future has been dropped before waiting for subprocess cleanup.
    pub fn stop(&mut self) -> Option<JoinHandle<Transcription>> {
        let job = self.job.take()?;
        job.handle.abort();
        Some(job.handle)
    }

    /// Abort the job and join it, so it cannot start a command later. The
    /// subprocess reaper still runs independently. Cancel-safe: the job stays
    /// here until joined, so a shutdown that drops this can still join it.
    async fn cancel_job(&mut self) {
        let Some(job) = self.job.as_mut() else {
            return;
        };
        job.handle.abort();
        let _ = (&mut job.handle).await;
        self.job = None;
    }

    /// Queue `raw` if it has to wait: it is a note to transcribe, or its room
    /// already has events waiting. `None` means it was queued. Otherwise
    /// the caller routes it now, carrying the returned turn through delivery.
    /// `deliver` is false for history that only seeds thread state.
    pub async fn defer<'a>(
        &mut self,
        room: &Room,
        contexts: &'a HandlerContexts,
        raw: &Event,
        deliver: bool,
    ) -> Option<Turn<'a>> {
        let Ok(shape) = serde_json::from_str::<Shape>(raw.json().get()) else {
            return Some(Turn::default());
        };
        let kind = shape.event_type.as_str();
        if shape.state_key.is_some()
            || !matches!(
                kind,
                "m.room.message" | "m.room.redaction" | "m.room.encrypted"
            )
        {
            return Some(Turn::default());
        }
        let Some(event_id) = shape.event_id.as_deref() else {
            return Some(Turn::default());
        };
        let room_id = room.room_id().as_str();
        let mailbox = &contexts.registry.mailbox;
        let backlog = mailbox.deferred_count(room_id).await.unwrap_or_else(|err| {
            eprintln!("safehoused: reading the waiting events of {room_id} failed: {err:#}");
            0
        });
        if backlog == 0 && !(deliver && untranscribed_note(contexts, raw).await.is_some()) {
            return Some(Turn::default());
        }
        let target = match kind {
            "m.room.redaction" => redaction_target(raw.json().get()),
            "m.room.message" => egress::edit_target(&shape.content),
            _ => None,
        }
        .filter(|_| deliver);
        // Before queueing, so a stop in between repeats it. A retraction
        // cannot wait: the publish delay keeps running behind a note.
        if let (Some(egress), Some(target)) = (contexts.egress.as_ref(), target.as_deref()) {
            if egress.is_egress_room(room_id) {
                if let Err(err) = egress.retract(room_id, target).await {
                    eprintln!(
                        "safehoused: egress retract of {target} in {room_id} failed: {err:#}"
                    );
                }
            }
        }
        // A failed insert leaves the message in our hands. Hold the guard
        // before attempting it, so there is no cancellable wait between a
        // refusal and taking responsibility for the mailbox write.
        let filing = if deliver && kind == "m.room.message" {
            Some(contexts.filing.lock().await)
        } else {
            None
        };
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
            eprintln!("safehoused: could not queue {event_id} in {room_id}: {err:#}");
            return Some(Turn {
                filing,
                ..Turn::default()
            });
        }
        drop(filing);
        match (kind, target.as_deref()) {
            ("m.room.message", _) if deliver => {
                stop_waiting_for_key(room, contexts, event_id).await
            }
            ("m.room.redaction", Some(target)) => {
                stop_waiting_for_key(room, contexts, target).await
            }
            _ => {}
        }
        self.rooms.insert(room.room_id().to_owned(), room.clone());
        None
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
        let outcome = result.unwrap_or_else(|err| {
            Transcription::abandoned(&job.note, format!("transcription failed: {err}"))
        });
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
                                ready = self.done.take().map(|d| d.outcome);
                            } else if mailbox.deferred_count(id).await.unwrap_or(0) > self.limit {
                                if self
                                    .job
                                    .as_ref()
                                    .is_some_and(|j| is_this(&j.room_id, &j.event_id))
                                {
                                    self.cancel_job().await;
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
                            let superseded = mailbox
                                .deferred_targets(id, &head.event_id)
                                .await
                                .unwrap_or(false);
                            let turn = Turn {
                                ready,
                                superseded,
                                ..Turn::default()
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
                let job_note = note.clone();
                let handle = tokio::spawn(async move {
                    transcriber
                        .transcribe(&job_note, || fetch_audio(client, content))
                        .await
                });
                self.job = Some(Job {
                    room_id,
                    event_id,
                    note,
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

#[cfg(test)]
mod tests {
    use futures_util::FutureExt;

    use super::*;

    #[tokio::test]
    async fn a_dropped_cancel_leaves_the_job_for_shutdown() {
        let mut deferred = Deferred::default();
        deferred.job = Some(Job {
            room_id: RoomId::parse("!room:example.org").expect("room id"),
            event_id: "$note".to_owned(),
            note: AudioNote::default(),
            handle: tokio::spawn(std::future::pending()),
        });
        // On this single-threaded runtime the aborted task has not run yet,
        // so the join is still pending when the future is dropped.
        assert!(deferred.cancel_job().now_or_never().is_none());
        let job = deferred.stop().expect("shutdown lost the job");
        assert!(job.await.expect_err("not aborted").is_cancelled());
    }
}
