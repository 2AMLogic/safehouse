//! Leaving rooms (#201): the `leave` RPC op's shared leave+forget path, and
//! the optional `leave_when_alone` sweep.
//!
//! Two callers, one exit path. [`leave_and_forget`] is what the `leave` socket
//! op (`rpc.rs`) and the sweep below both use, so an operator-driven leave
//! and an automatic one leave the daemon in exactly the same state: not in the
//! room, and not carrying it in the store either (a left-but-remembered room is
//! the #57 stale-entry hazard all over again — it keeps being replayed at boot
//! and stays addressable over RPC).
//!
//! The sweep ([`sweep_alone_rooms`], once at boot and then on a timer) keeps
//! no record of when a room emptied. Every pass asks the room itself
//! ([`alone_since`]), and the store holds only each member's *latest* event —
//! so someone who left, came back and left again is timed from the last
//! departure, however those events arrived. A start time remembered from an
//! earlier look could outlive the rejoin that should have reset it, and did
//! (#445): that is what made the grace period skippable.
//!
//! The store only picks the rooms worth asking about. Any caller's `/members`
//! reply can leave an outdated departure in it, so the homeserver has the last
//! word before a room is left ([`alone_since_on_server`]).

use std::{
    collections::HashSet,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use matrix_sdk::{
    config::RequestConfig,
    deserialized_responses::MemberEvent,
    ruma::{
        api::client::membership::{get_member_events, leave_room},
        events::{
            room::member::MembershipState,
            tag::{TagName, Tags},
        },
        OwnedRoomId, UserId,
    },
    store::StateStoreDataKey,
    Client, Room, RoomMemberships, RoomState,
};

/// How long a room must have been continuously down to just this daemon before
/// `leave_when_alone` acts on it. Long enough that someone leaving and coming
/// straight back (a client restart, a deliberate re-join to reset a thread)
/// does not push the bot out behind them.
pub const ALONE_GRACE: Duration = Duration::from_secs(600);

/// How often the sweep runs. This only bounds how late a *due* leave happens:
/// when a room emptied is read from the room, never from when a sweep first
/// saw it empty.
pub const ALONE_SWEEP_INTERVAL: Duration = Duration::from_secs(60);

/// The leave reason recorded on the daemon's own `m.room.member` event when the
/// sweep — not an operator — is what left the room. Anyone who returns to the
/// room's history sees why the bot is gone.
pub const ALONE_LEAVE_REASON: &str = "no other members remained (safehoused leave_when_alone)";

/// Whether an alone run that started at `since` has outlived `grace` as of
/// `now`. A `since` in the future (clock skew between this host and the
/// homeserver stamping membership events) is never elapsed — the conservative
/// answer, since the cost of waiting another sweep is nothing and the cost of
/// leaving early is a bot that walks out of a live room.
pub fn grace_elapsed(since: SystemTime, now: SystemTime, grace: Duration) -> bool {
    now.duration_since(since)
        .is_ok_and(|elapsed| elapsed >= grace)
}

/// Whether `tags` carry the spec's `m.server_notice` tag — the mechanism a
/// client is told to identify a server-notices room by.
pub fn tagged_server_notice(tags: Option<&Tags>) -> bool {
    tags.is_some_and(|tags| tags.contains_key(&TagName::ServerNotice))
}

/// Render `at` as an RFC 3339 UTC timestamp (second precision), the format
/// `envelope.rs` already validates for `completion-v1`'s `started_at` /
/// `completed_at`. Hand-rolled because the daemon has no date dependency and
/// one log line does not justify adding one; the civil-from-days arithmetic is
/// the standard (Howard Hinnant) algorithm and is unit-tested below.
pub fn rfc3339_utc(at: SystemTime) -> String {
    let secs = at
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let days = secs.div_euclid(86_400);
    let secs_of_day = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let (hour, minute, second) = (
        secs_of_day / 3600,
        (secs_of_day % 3600) / 60,
        secs_of_day % 60,
    );
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

/// Days since 1970-01-01 -> (year, month, day). Hinnant's `civil_from_days`.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097); // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Leave `room` and then forget it, optionally recording `reason` on the
/// membership event.
///
/// `Room::leave()` in matrix-sdk 0.18 sends no reason, and the reason is
/// exactly what remaining members see in the `m.room.member` event — so when
/// one is given, the reasoned CS-API leave goes out first. `Room::leave()` then
/// drives the store's `Joined -> Left` transition (tolerating the 403 a
/// server that already considers us gone may answer with, see the SDK's
/// `leave_impl`), which is the precondition `Room::forget()` enforces.
pub async fn leave_and_forget(client: &Client, room: &Room, reason: Option<&str>) -> Result<()> {
    if let Some(reason) = reason {
        let mut request = leave_room::v3::Request::new(room.room_id().to_owned());
        request.reason = Some(reason.to_owned());
        client
            .send(request)
            .await
            .with_context(|| format!("leaving {} (with reason)", room.room_id()))?;
    }
    // Skip when a concurrent sync already processed the leave above: `leave()`
    // errors on an already-`Left` room, and all we still need from it is the
    // store transition that has then already happened.
    if room.state() != RoomState::Left {
        room.leave()
            .await
            .with_context(|| format!("leaving {}", room.room_id()))?;
    }
    room.forget()
        .await
        .with_context(|| format!("forgetting {}", room.room_id()))
}

async fn sync_token(client: &Client) -> Result<String> {
    client
        .state_store()
        .get_kv_data(StateStoreDataKey::SyncToken)
        .await?
        .and_then(|value| value.into_sync_token())
        .context("missing sync token")
}

/// The SDK can overwrite a newer synced join with an older `/members` reply
/// (matrix-rust-sdk#1205). Only trust a full fetch if the store's sync token
/// was unchanged while the SDK fetched and saved the list.
async fn sync_members_for_sweep(room: &Room) -> Result<bool> {
    if room.are_members_synced() {
        return Ok(true);
    }
    let client = room.client();
    let before = sync_token(&client).await?;
    // The SDK can fail after saving the list, so check even on error.
    let fetched = room.sync_members().await;
    let unchanged = sync_token(&client).await.map(|after| after == before);
    if !matches!(unchanged, Ok(true)) {
        discard_member_list(room).await?;
    }
    fetched?;
    unchanged
}

/// Have the next sweep fetch the member list again, even if the daemon
/// restarts before then.
async fn discard_member_list(room: &Room) -> Result<()> {
    // In memory first, in case the store write fails.
    room.mark_members_missing();
    room.update_and_save_room_info(|mut info| {
        info.mark_members_missing();
        (info, Default::default())
    })
    .await?;
    Ok(())
}

/// When the daemon became the only member, if the stored list establishes it.
/// That list can be outdated: [`alone_since_on_server`] decides.
pub async fn alone_since(room: &Room, own_user: &UserId) -> Result<Option<SystemTime>> {
    if !sync_members_for_sweep(room).await? {
        return Ok(None);
    }
    // No implicit fetch outside the token check. An empty filter includes
    // unknown membership states so those, too, can veto leaving.
    let members = room.members_no_sync(RoomMemberships::empty()).await?;
    if !room.are_members_synced() {
        return Ok(None); // a limited sync invalidated the list during the read
    }
    Ok(alone_since_events(
        members.iter().map(|member| member.event().as_ref()),
        own_user,
    ))
}

/// [`alone_since`] as the homeserver sees it now. The SDK saves a `/members`
/// reply over newer synced events and then calls the list complete, whoever
/// asked for it: the `members` op, or the SDK itself before an encrypted send.
/// So the stored list alone must never end in a leave.
///
/// This reply is only read, never saved. It counts for nothing if sync
/// advanced in the meantime, as it may predate what sync brought.
async fn alone_since_on_server(room: &Room, own_user: &UserId) -> Result<Option<SystemTime>> {
    let client = room.client();
    let before = sync_token(&client).await?;
    let response = client
        .send(get_member_events::v3::Request::new(
            room.room_id().to_owned(),
        ))
        // As the SDK's own member fetch: the list can be slow to load, and the
        // default is to retry without limit, which would hold up the boot.
        .with_request_config(
            RequestConfig::new()
                .timeout(Duration::from_secs(60))
                .retry_limit(3),
        )
        .await?;
    if sync_token(&client).await? != before {
        return Ok(None);
    }
    let events = response
        .chunk
        .iter()
        .map(|event| Ok(MemberEvent::Sync(event.deserialize()?.into())))
        .collect::<Result<Vec<_>>>()?;
    Ok(alone_since_events(events.iter(), own_user))
}

/// There is one event per user, the latest. A knock can replace a recent
/// leave, so use the knock as the conservative start of the grace period.
fn alone_since_events<'a>(
    events: impl Iterator<Item = &'a MemberEvent>,
    own_user: &UserId,
) -> Option<SystemTime> {
    let mut joined = false;
    let mut newest = UNIX_EPOCH;
    for event in events {
        match (event.membership(), event.user_id() == own_user) {
            (MembershipState::Join, true) => joined = true,
            (MembershipState::Leave | MembershipState::Ban | MembershipState::Knock, false) => {}
            // A pending invite also keeps the room while the operator sets it up.
            _ => return None,
        }
        // Redactions preserve origin_server_ts. A stripped event has no
        // timestamp, so we cannot establish the grace period at all.
        newest = newest.max(event.origin_server_ts()?.to_system_time()?);
    }
    joined.then_some(newest)
}

/// Why a room that is otherwise due to be left must be kept anyway, as a phrase
/// for the log line — `None` meaning "nothing vetoes leaving it".
///
/// Two vetoes, both of which describe rooms where "the daemon is the only
/// member" is a *normal steady state* rather than an abandoned conversation:
///
/// * A **Space** (`m.space`, #27): a container of rooms that carries no
///   messages. The fleet's own "2AM Fleet" Space has exactly one member — this
///   bot — by design, and auto-leaving it would dismantle the hierarchy
///   `list_rooms`/`add_to_space` build on.
/// * A **server-notices room**: the homeserver owns it and it is the only
///   channel an admin has to reach the bot account.
pub fn auto_leave_veto(is_space: bool, is_server_notice: bool) -> Option<&'static str> {
    if is_space {
        Some("Space (m.space) — a container, not a conversation")
    } else if is_server_notice {
        Some("server-notices room")
    } else {
        None
    }
}

/// Whether `room` is a server-notices room, which `leave_when_alone` must never
/// touch: the homeserver owns it, re-creates it at will, and it is the only
/// channel an admin has to reach this account.
///
/// Detection is the spec's own mechanism — the `m.server_notice` room tag the
/// homeserver applies and clients are told to look for. There is no other
/// portable signal: the notices account's user id is per-homeserver
/// configuration, not a well-known localpart.
///
/// The usual shape of a notices room (the daemon plus the notices account, both
/// joined) is already excluded by [`alone_since`] — two joined members is
/// not alone. The tag covers the case that *is* reachable: a notices account
/// that has left, leaving the daemon alone in a room the server still owns.
///
/// A failed tag read answers `true`. Declining to leave a room we could not
/// classify costs an operator one `leave` op; the opposite mistake costs the
/// account its only admin channel.
pub async fn is_server_notice_room(room: &Room) -> bool {
    match room.tags().await {
        Ok(tags) => tagged_server_notice(tags.as_ref()),
        Err(err) => {
            eprintln!(
                "safehoused: could not read tags of {} ({err:#}) — not auto-leaving a room \
                 that may be a server-notices room",
                room.room_id()
            );
            true
        }
    }
}

/// One pass of the `leave_when_alone` sweep over every joined room, as of now:
/// leave+forget the ones the daemon has been alone in for the whole grace
/// period.
///
/// `declined` is all a sweep carries over to the next: the rooms it has
/// already said it will not leave (a Space, server notices), so each is
/// reported once per process rather than once a minute.
///
/// Also the boot-time pass (`main.rs` calls it once before the sync loop), so a
/// daemon restarting into a room that emptied while it was down acts on the
/// room's own last departure rather than starting the clock over.
pub async fn sweep_alone_rooms(client: &Client, declined: &mut HashSet<OwnedRoomId>) {
    let mut print = |line| println!("{line}");
    sweep_at(client, SystemTime::now(), declined, &mut print).await;
}

/// [`sweep_alone_rooms`] with the clock and the log handed in, so the
/// homeserver-fixture tests in `main.rs` can place `now` exactly and read what
/// was logged.
///
/// Best-effort per room, like `reconcile_left_rooms` and
/// `replay_thread_history`: a membership read or a leave that fails is logged
/// and skipped, never fatal and never retried in a tight loop (the next sweep
/// is the retry).
pub async fn sweep_at(
    client: &Client,
    now: SystemTime,
    declined: &mut HashSet<OwnedRoomId>,
    log: &mut impl FnMut(String),
) {
    let Some(own_user) = client.user_id() else {
        return;
    };
    for room in client.joined_rooms() {
        if let Err(err) = sweep_room(&room, own_user, now, declined, log).await {
            eprintln!(
                "safehoused: alone-check for {} skipped: {err:#}",
                room.room_id()
            );
        }
    }
}

/// [`sweep_at`] for one room.
async fn sweep_room(
    room: &Room,
    own_user: &UserId,
    now: SystemTime,
    declined: &mut HashSet<OwnedRoomId>,
    log: &mut impl FnMut(String),
) -> Result<()> {
    let room_id = room.room_id();
    let due = |since: &SystemTime| grace_elapsed(*since, now, ALONE_GRACE);
    if alone_since(room, own_user).await?.filter(due).is_none() {
        return Ok(()); // not alone, or not for long enough yet
    }
    // Before asking the homeserver, which would otherwise be asked about every
    // Space once a minute. Short-circuited rather than evaluating both: a Space
    // needs no tag read (and must not produce that read's failure log).
    let veto = if room.is_space() {
        auto_leave_veto(true, false)
    } else {
        auto_leave_veto(false, is_server_notice_room(room).await)
    };
    if let Some(veto) = veto {
        if declined.insert(room_id.to_owned()) {
            log(format!(
                "safehoused: not leaving {room_id} despite being its only member ({veto})"
            ));
        }
        return Ok(());
    }
    let Some(since) = alone_since_on_server(room, own_user).await?.filter(due) else {
        // The stored list is outdated, or sync has just moved past it.
        return discard_member_list(room).await;
    };
    log(format!(
        "safehoused: leaving {room_id} (alone since {})",
        rfc3339_utc(since)
    ));
    if let Err(err) = leave_and_forget(&room.client(), room, Some(ALONE_LEAVE_REASON)).await {
        eprintln!("safehoused: leaving {room_id} failed: {err:#}");
    }
    Ok(())
}

/// [`sweep_alone_rooms`] on a timer, for the life of the daemon. Spawned only
/// when `leave_when_alone` is on, so with the default config no sweep ever
/// runs.
pub async fn watch_alone_rooms(client: Client, mut declined: HashSet<OwnedRoomId>) {
    loop {
        tokio::time::sleep(ALONE_SWEEP_INTERVAL).await;
        sweep_alone_rooms(&client, &mut declined).await;
    }
}

/// The parts of the `leave_when_alone` decision that need no room: the grace
/// arithmetic, the vetoes and the log timestamp. Who is in a room, and since
/// when, is tested against the homeserver fixture in `main.rs`.
#[cfg(test)]
mod tests {
    use matrix_sdk::ruma::{
        events::tag::{TagInfo, Tags},
        user_id,
    };
    use serde_json::json;

    use super::*;

    fn at(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    const GRACE: Duration = Duration::from_secs(600);

    #[test]
    fn an_untimed_departure_cannot_fall_back_to_the_daemons_join() {
        let bot = user_id!("@safehoused:x");
        let join = MemberEvent::Sync(
            serde_json::from_value(json!({
                "type": "m.room.member", "state_key": bot, "sender": bot,
                "event_id": "$join", "origin_server_ts": 1000, "content": {"membership": "join"},
            }))
            .unwrap(),
        );
        let leave = MemberEvent::Stripped(
            serde_json::from_value(json!({
                "type": "m.room.member", "state_key": "@human:x", "sender": "@human:x",
                "content": {"membership": "leave"},
            }))
            .unwrap(),
        );
        assert_eq!(alone_since_events([&join].into_iter(), bot), Some(at(1)));
        assert_eq!(alone_since_events([&join, &leave].into_iter(), bot), None);
    }

    #[test]
    fn the_grace_period_elapses_at_its_full_length_and_not_before() {
        assert!(!grace_elapsed(at(1_000), at(1_000), GRACE));
        assert!(
            !grace_elapsed(at(1_000), at(1_599), GRACE),
            "one second short"
        );
        assert!(grace_elapsed(at(1_000), at(1_600), GRACE));
    }

    #[test]
    fn a_future_alone_since_is_never_elapsed() {
        // Clock skew between this host and the homeserver that stamped the
        // membership event must not read as "elapsed long ago".
        assert!(!grace_elapsed(at(2_000), at(1_000), GRACE));
    }

    #[test]
    fn a_space_is_never_auto_left() {
        // #27's fleet Space has exactly one member — this bot — by design.
        // "Alone in it" is its steady state, not an abandoned room.
        assert_eq!(
            auto_leave_veto(true, false),
            Some("Space (m.space) — a container, not a conversation")
        );
        assert_eq!(
            auto_leave_veto(true, true),
            Some("Space (m.space) — a container, not a conversation")
        );
    }

    #[test]
    fn a_server_notices_room_is_never_auto_left() {
        assert_eq!(auto_leave_veto(false, true), Some("server-notices room"));
    }

    #[test]
    fn an_ordinary_empty_room_has_no_veto() {
        assert_eq!(auto_leave_veto(false, false), None);
    }

    #[test]
    fn the_server_notice_tag_is_detected() {
        let mut tags = Tags::new();
        tags.insert(TagName::ServerNotice, TagInfo::new());
        assert!(tagged_server_notice(Some(&tags)));
    }

    #[test]
    fn other_tags_and_no_tags_are_not_server_notices() {
        assert!(!tagged_server_notice(None));
        assert!(!tagged_server_notice(Some(&Tags::new())));
        let mut tags = Tags::new();
        tags.insert(TagName::Favorite, TagInfo::new());
        tags.insert(TagName::User("u.fleet".parse().unwrap()), TagInfo::new());
        assert!(!tagged_server_notice(Some(&tags)));
    }

    #[test]
    fn rfc3339_utc_renders_known_instants() {
        assert_eq!(rfc3339_utc(UNIX_EPOCH), "1970-01-01T00:00:00Z");
        assert_eq!(rfc3339_utc(at(1_790_944_496)), "2026-10-02T12:34:56Z");
        // A leap day, and the last second of a year.
        assert_eq!(rfc3339_utc(at(1_583_020_800)), "2020-03-01T00:00:00Z");
        assert_eq!(rfc3339_utc(at(1_767_225_599)), "2025-12-31T23:59:59Z");
    }
}
