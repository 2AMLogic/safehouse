//! Order and bound mailbox delivery independently of the homeserver's /sync page size.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use anyhow::{bail, Context, Result};
use matrix_sdk::{
    config::SyncSettings,
    room::MessagesOptions,
    ruma::{events::AnySyncTimelineEvent, serde::Raw, OwnedRoomId, UserId},
    store::StateStoreDataKey,
    sync::{SyncResponse, Timeline},
    Client, Room, RoomState,
};

use crate::{
    deferred::Deferred, replay_room_history, replay_thread_events, route_timeline_event,
    HandlerContexts, Turn,
};

type Event = Raw<AnySyncTimelineEvent>;

/// What routing carries from one sync response to the next.
#[derive(Default)]
pub struct RoomTracking {
    /// Rooms the daemon was joined to as of the last routed response.
    pub joined: HashSet<OwnedRoomId>,
    /// Routing positions the mailbox database refused to take. They stand in
    /// for the stale stored ones, so a later fill cannot refile mail.
    unsaved: HashMap<OwnedRoomId, Option<String>>,
    /// Events waiting on a voice note (#389).
    pub deferred: Deferred,
}

/// Keep the membership from *before* the SDK applies the first response.
/// This also distinguishes known rooms on the first run after a mailbox schema upgrade.
pub struct InitialSync {
    pub rooms: RoomTracking,
    /// The response resumes a saved sync position, so it is not a page of history.
    pub resumed: bool,
    pub response: SyncResponse,
}

pub async fn initial_sync(client: &Client) -> Result<InitialSync> {
    let mut rooms = RoomTracking::default();
    let mut settings = SyncSettings::default();
    let resumed = client
        .state_store()
        .get_kv_data(StateStoreDataKey::SyncToken)
        .await?
        .is_some();
    if resumed {
        rooms.joined.extend(
            client
                .joined_rooms()
                .iter()
                .map(|room| room.room_id().to_owned()),
        );
        // With nothing missed the homeserver would hold this request for the
        // default 30 s long poll, while `boot` waits on it with no socket
        // open (#486). `sync_once` ignores `ignore_timeout_on_first_sync`.
        // A cold start is answered at once anyway and keeps the default,
        // which also leaves its full room state the longer request deadline
        // the SDK derives from the timeout.
        settings = settings.timeout(Duration::ZERO);
    }
    let response = client.sync_once(settings).await.context("initial sync")?;
    Ok(InitialSync {
        rooms,
        resumed,
        response,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Pass {
    /// The first sync of a store with no saved position: history, never mail.
    ColdBoot,
    /// The first sync after a restart.
    WarmBoot,
    Live,
}

/// Process a sync response before requesting the next. At boot the replay
/// for each room ends before its first deliverable event, including backfill.
///
/// An event that has to wait for a voice note is queued rather than routed
/// (`deferred.rs`); the caller then pumps the queue.
///
/// The routing position advances after each event, and a warm boot pages every
/// known room back to it, so a stop part way through a response loses nothing
/// (#363).
///
/// Infallible on purpose: the SDK has already saved the sync position, so
/// giving up on one room would lose the mail of every room after it.
pub async fn route_response(
    client: &Client,
    contexts: &HandlerContexts,
    response: SyncResponse,
    rooms: &mut RoomTracking,
    pass: Pass,
) {
    let at_boot = pass != Pass::Live;
    let mailbox = &contexts.registry.mailbox;
    // An incremental response can omit an unchanged room altogether, including
    // one the daemon had not finished routing when it last stopped.
    let mut omitted = Vec::new();
    if at_boot {
        for room in client.joined_rooms() {
            let id = room.room_id();
            if response.rooms.joined.contains_key(id) || response.rooms.left.contains_key(id) {
                continue;
            }
            if pass == Pass::WarmBoot && rooms.joined.contains(id) {
                omitted.push((id.to_owned(), Timeline::default(), true));
            } else {
                replay_room_history(&room, &contexts.registry, None, &[]).await;
            }
        }
    }
    let next_batch = response.next_batch;
    let joining = response
        .rooms
        .joined
        .into_iter()
        .map(|(id, r)| (id, r.timeline, true));
    let leaving = response
        .rooms
        .left
        .into_iter()
        .map(|(id, r)| (id, r.timeline, false));
    for (id, timeline, is_joined) in omitted.into_iter().chain(joining).chain(leaving) {
        let previously_joined = if is_joined {
            !rooms.joined.insert(id.clone())
        } else {
            rooms.joined.remove(&id)
        };
        let Some(room) = client.get_room(&id) else {
            eprintln!("safehoused: skipping timeline for {id}: room is absent from the SDK store");
            continue;
        };
        let own = client.user_id();
        let mut batch = RoomBatch::new(timeline);
        // The SDK saves the sync position before the response is routed, so
        // after a restart even a short response can start past unrouted mail.
        let resuming = pass == Pass::WarmBoot && previously_joined && !batch.limited;
        if pass != Pass::ColdBoot && is_joined && (batch.limited || resuming) {
            // A room joined since the last response is mail from the join on.
            let filled = if previously_joined {
                let marker = match rooms.unsaved.get(&id) {
                    Some(position) => Ok(position.clone()),
                    None => mailbox.routing_position(id.as_str()).await,
                };
                match marker {
                    // No position to resume from, and the server skipped nothing.
                    Ok(None) if resuming => Ok(()),
                    Ok(marker) => {
                        if resuming {
                            // A room left out of the response has no
                            // `prev_batch`; page from where the response ends.
                            batch.before.get_or_insert_with(|| next_batch.clone());
                        }
                        batch.fill_gap(&room, own, Boundary::Marker(marker)).await
                    }
                    Err(err) => Err(err),
                }
            } else if batch.events.iter().any(|e| is_own_join(e, own)) {
                Ok(())
            } else {
                batch.fill_gap(&room, own, Boundary::Join).await
            };
            if let Err(err) = filled {
                contexts.registry.record_unfilled_sync_gap(&id, &err);
            }
        }
        // A room first seen now has no thread state yet.
        if (at_boot || !previously_joined) && room.state() == RoomState::Joined {
            // What is still queued is routed later, like this batch.
            let mut unrouted: Vec<Event> = mailbox
                .deferred_events(id.as_str())
                .await
                .unwrap_or_default()
                .into_iter()
                .filter_map(|json| Event::from_json_string(json).ok())
                .collect();
            unrouted.extend(batch.events.iter().cloned());
            replay_room_history(&room, &contexts.registry, batch.before.clone(), &unrouted).await;
        }
        let deliverable = if pass == Pass::ColdBoot {
            vec![false; batch.events.len()]
        } else {
            sent_while_member(&batch.events, own, previously_joined || is_joined)
        };
        // Snapshot saved routes for the history on this sync page before
        // filing any new mail, which can collect consumed delivery rows.
        let history_ids: Vec<_> = batch
            .events
            .iter()
            .zip(&deliverable)
            .filter(|(_, deliver)| !**deliver)
            .filter_map(|(event, _)| event_id(event))
            .collect();
        let recorded = contexts
            .registry
            .recorded_thread_targets(id.as_str(), history_ids.iter().map(String::as_str))
            .await;
        let mut position = None;
        let mut last_saved = false;
        for (event, deliver) in batch.events.iter().zip(deliverable) {
            if rooms.deferred.defer(&room, contexts, event, deliver).await {
                // Held durably, so the position may pass it.
            } else if deliver {
                route_timeline_event(client, &room, contexts, event, Turn::default()).await;
            } else {
                observe_thread(&room, contexts, event, &recorded).await;
            }
            if !is_joined {
                continue;
            }
            let Some(event_id) = event_id(event) else {
                // The batch save still uses the last usable ID.
                last_saved = false;
                continue;
            };
            position = Some(event_id);
            // A restart can resume here, except on a cold boot where the
            // remaining history would be mistaken for new mail.
            last_saved = pass != Pass::ColdBoot
                && mailbox
                    .set_routing_position(id.as_str(), position.as_deref())
                    .await
                    .is_ok();
        }
        // A quiet room keeps its position. A leave or empty first join clears it.
        if is_joined && previously_joined && position.is_none() {
            continue;
        }
        // Retry a failed final write, or save a position the loop didn't cover.
        if !last_saved {
            if let Err(err) = mailbox
                .set_routing_position(id.as_str(), position.as_deref())
                .await
            {
                let err = err.context(
                    "saving the routing position (a restart may redeliver this room's mail)",
                );
                contexts.registry.record_unfilled_sync_gap(&id, &err);
                rooms.unsaved.insert(id, position);
                continue;
            }
        }
        rooms.unsaved.remove(&id);
    }
}

/// Seed §5.2 thread routing from an event that is not mail for this daemon.
pub async fn observe_thread(
    room: &Room,
    contexts: &HandlerContexts,
    event: &Event,
    recorded: &HashMap<String, crate::mailbox::ThreadTarget>,
) {
    let Ok(parsed) = event.deserialize_as_unchecked::<serde_json::Value>() else {
        return;
    };
    replay_thread_events(
        &mut *contexts.registry.threads.lock().await,
        &contexts.registry.personas,
        room.client().user_id().map(|id| id.as_str()),
        room.room_id().as_str(),
        &[parsed],
        recorded,
    );
}

/// The daemon's own `m.room.member` event: the membership it set, and the one
/// it replaced when the server says.
fn own_membership(event: &Event, own: Option<&UserId>) -> Option<(String, Option<String>)> {
    #[derive(serde::Deserialize)]
    struct Member {
        #[serde(rename = "type")]
        event_type: String,
        state_key: Option<String>,
        content: Content,
        #[serde(default)]
        unsigned: Unsigned,
    }
    #[derive(serde::Deserialize)]
    struct Content {
        membership: Option<String>,
    }
    #[derive(Default, serde::Deserialize)]
    struct Unsigned {
        prev_content: Option<Content>,
    }
    let member: Member = serde_json::from_str(event.json().get()).ok()?;
    if member.event_type != "m.room.member" || member.state_key.as_deref() != Some(own?.as_str()) {
        return None;
    }
    let previous = member.unsigned.prev_content.and_then(|c| c.membership);
    Some((member.content.membership?, previous))
}

/// A transition into the room, as opposed to a profile change while in it.
fn is_own_join(event: &Event, own: Option<&UserId>) -> bool {
    own_membership(event, own)
        .is_some_and(|(now, previous)| now == "join" && previous.as_deref() != Some("join"))
}

/// For each event of a timeline, whether the daemon was in the room to receive
/// it. `otherwise` applies when the timeline itself does not say.
fn sent_while_member(events: &[Event], own: Option<&UserId>, otherwise: bool) -> Vec<bool> {
    let mut member = events
        .iter()
        .find_map(|event| own_membership(event, own))
        .map_or(otherwise, |(now, previous)| match previous {
            Some(previous) => previous == "join",
            None => now != "join" && otherwise,
        });
    events
        .iter()
        .map(|event| {
            if let Some((now, _)) = own_membership(event, own) {
                member = now == "join";
            }
            member
        })
        .collect()
}

fn event_id(event: &Event) -> Option<String> {
    event.get_field("event_id").ok().flatten()
}

const MAX_GAP_PAGES: usize = 10;

struct RoomBatch {
    events: Vec<Event>,
    limited: bool,
    /// Cursor for boot thread replay. After a fill this points at the page
    /// containing the marker, even if the gap exceeded the replay window.
    before: Option<String>,
}

impl RoomBatch {
    fn new(timeline: Timeline) -> Self {
        Self {
            events: timeline
                .events
                .into_iter()
                .map(|event| event.into_raw())
                .collect(),
            limited: timeline.limited,
            before: timeline.prev_batch,
        }
    }

    /// Prepend what a limited timeline left out, back to `boundary`.
    async fn fill_gap(
        &mut self,
        room: &Room,
        own: Option<&UserId>,
        boundary: Boundary,
    ) -> Result<()> {
        let marker = match &boundary {
            Boundary::Marker(marker) => {
                Some(marker.as_deref().context("no saved routing position")?)
            }
            Boundary::Join => None,
        };
        if let Some(at) = marker.and_then(|marker| {
            self.events
                .iter()
                .position(|e| event_id(e).as_deref() == Some(marker))
        }) {
            // The server's limited timeline itself overlaps the saved position.
            self.events.drain(..=at);
            // The overlap still belongs in the boot replay. Its beginning
            // precedes the first deliverable event.
            self.before = None;
            return Ok(());
        }
        let mut from = self
            .before
            .clone()
            .context("limited timeline has no prev_batch")?;
        let mut seen: HashSet<_> = self.events.iter().filter_map(event_id).collect();
        let mut recovered = Vec::new();
        // How much of `recovered` (newest first) follows the daemon's latest join.
        let mut since_join = None;
        let filled: Result<()> = async {
            for _ in 0..MAX_GAP_PAGES {
                let mut options = MessagesOptions::backward();
                options.from = Some(from.clone());
                options.limit = 100u32.into();
                let page = room
                    .messages(options)
                    .await
                    .context("reading room history")?;
                for event in page.chunk {
                    let raw = event.into_raw();
                    if let Some(id) = event_id(&raw) {
                        if marker == Some(id.as_str()) {
                            self.before = Some(from.clone());
                            return Ok(());
                        }
                        let joined_here = is_own_join(&raw, own);
                        if seen.insert(id) {
                            recovered.push(raw);
                        }
                        if joined_here {
                            since_join.get_or_insert(recovered.len());
                            if marker.is_none() {
                                self.before = Some(from.clone());
                                return Ok(());
                            }
                        }
                    }
                }
                let next = page
                    .end
                    .context("history ended before the routing boundary")?;
                anyhow::ensure!(next != from, "history pagination did not advance");
                from = next;
            }
            // Without the boundary, history might include already-consumed mail.
            bail!("routing boundary not found in {MAX_GAP_PAGES} history pages")
        }
        .await;
        if filled.is_err() {
            // Whatever followed a rejoin was never routed, even if the older
            // position is out of reach.
            recovered.truncate(since_join.unwrap_or(0));
        }
        recovered.reverse();
        recovered.append(&mut self.events);
        self.events = recovered;
        // Deliver what there is and report the gap once for this room.
        filled
    }
}

/// How far back a fill has to read.
enum Boundary {
    /// The last event routed in a room the daemon was already in.
    Marker(Option<String>),
    /// The daemon's join, in a room it was not in at the last response.
    Join,
}
