//! Order and bound mailbox delivery independently of the homeserver's /sync page size.

use std::collections::HashSet;

use anyhow::{bail, Context, Result};
use matrix_sdk::{
    config::SyncSettings,
    room::MessagesOptions,
    ruma::{events::AnySyncTimelineEvent, serde::Raw, OwnedRoomId},
    store::StateStoreDataKey,
    sync::{SyncResponse, Timeline},
    Client, Room, RoomState,
};

use crate::{replay_room_history, route_timeline_event, HandlerContexts};

type Event = Raw<AnySyncTimelineEvent>;
pub type JoinedRooms = HashSet<OwnedRoomId>;

/// Keep the membership from *before* the SDK applies the first response.
/// This also distinguishes known rooms on the first run after a mailbox schema upgrade.
pub struct InitialSync {
    pub joined: JoinedRooms,
    pub response: SyncResponse,
}

pub async fn initial_sync(client: &Client) -> Result<InitialSync> {
    let mut joined = JoinedRooms::new();
    if client
        .state_store()
        .get_kv_data(StateStoreDataKey::SyncToken)
        .await?
        .is_some()
    {
        joined.extend(
            client
                .joined_rooms()
                .iter()
                .map(|room| room.room_id().to_owned()),
        );
    }
    let response = client
        .sync_once(SyncSettings::default())
        .await
        .context("initial sync")?;
    Ok(InitialSync { joined, response })
}

/// Process a sync response before requesting the next. At boot the replay
/// for each room ends before its first deliverable event, including backfill.
pub async fn route_response(
    client: &Client,
    contexts: &HandlerContexts,
    response: SyncResponse,
    joined: &mut JoinedRooms,
    at_boot: bool,
) -> Result<()> {
    if at_boot {
        // An incremental response can omit an unchanged room altogether.
        for room in client.joined_rooms() {
            if !response.rooms.joined.contains_key(room.room_id()) {
                replay_room_history(&room, &contexts.registry, None, &[]).await;
            }
        }
    }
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
    for (id, timeline, is_joined) in joining.chain(leaving) {
        let previously_joined = if is_joined {
            !joined.insert(id.clone())
        } else {
            joined.remove(&id)
        };
        let Some(room) = client.get_room(&id) else {
            eprintln!("safehoused: skipping timeline for {id}: room is absent from the SDK store");
            continue;
        };
        let mut batch = RoomBatch::new(timeline);
        if previously_joined && is_joined && batch.limited {
            let marker = contexts
                .registry
                .mailbox
                .routing_position(id.as_str())
                .await?;
            if let Err(err) = batch.fill_gap(&room, marker.as_deref()).await {
                contexts.registry.record_unfilled_sync_gap(&id, &err);
            }
        }
        if at_boot && room.state() == RoomState::Joined {
            if previously_joined {
                replay_room_history(
                    &room,
                    &contexts.registry,
                    batch.before.clone(),
                    &batch.events,
                )
                .await;
            } else {
                replay_room_history(&room, &contexts.registry, None, &[]).await;
            }
        }
        if previously_joined {
            for event in &batch.events {
                route_timeline_event(client, &room, contexts, event).await;
            }
        }
        let latest = batch.events.iter().rev().find_map(event_id);
        if !is_joined || !previously_joined || latest.is_some() {
            let position = if is_joined { latest.as_deref() } else { None };
            contexts
                .registry
                .mailbox
                .set_routing_position(id.as_str(), position)
                .await
                .with_context(|| format!("saving routing position for {id}"))?;
        }
    }
    Ok(())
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

    async fn fill_gap(&mut self, room: &Room, marker: Option<&str>) -> Result<()> {
        let marker = marker.context("no saved routing position")?;
        if let Some(at) = self
            .events
            .iter()
            .position(|e| event_id(e).as_deref() == Some(marker))
        {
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
                    if id == marker {
                        recovered.reverse();
                        recovered.append(&mut self.events);
                        self.events = recovered;
                        self.before = Some(from);
                        return Ok(());
                    }
                    if seen.insert(id) {
                        recovered.push(raw);
                    }
                }
            }
            let next = page
                .end
                .context("history ended before the routing position")?;
            anyhow::ensure!(next != from, "history pagination did not advance");
            from = next;
        }
        // Without the marker, history might include already-consumed mail.
        // Deliver the sync response and report the gap once for this room.
        bail!("routing position not found in {MAX_GAP_PAGES} history pages")
    }
}
