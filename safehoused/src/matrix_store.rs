//! Keep a new invitation when forgetting an earlier membership (#760).
//!
//! In matrix-sdk 0.19, `Room::forget` checks membership before the HTTP
//! request. Sync can then save an invitation and advance its token before
//! the response arrives. Deleting the room would lose that invitation for
//! good, even if the daemon hasn't yet tried to accept it.
//!
//! The SDK's `SaveLockedStateStore` holds the same lock for sync and for
//! `remove_room`. Checking here covers the whole interval up to deletion
//! without blocking sync on a network request.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt,
    path::Path,
};

use matrix_sdk::{
    cross_process_lock::CrossProcessLockConfig,
    deserialized_responses::{DisplayName, RawAnySyncOrStrippedState},
    ruma::{
        events::{
            presence::PresenceEvent,
            receipt::{Receipt, ReceiptThread, ReceiptType},
            AnyGlobalAccountDataEvent, AnyRoomAccountDataEvent, GlobalAccountDataEventType,
            RoomAccountDataEventType, StateEventType,
        },
        profile::UserProfile,
        serde::Raw,
        EventId, MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId, OwnedTransactionId,
        OwnedUserId, RoomId, TransactionId, UserId,
    },
    store::{
        ChildTransactionId, DependentQueuedRequest, DependentQueuedRequestKind, QueueWedgeError,
        QueuedRequest, QueuedRequestKind, RoomLoadSettings, SentRequestKey, StateStoreDataKey,
        StateStoreDataValue, StoreConfig, StoredThreadSubscription,
    },
    RoomInfo, RoomMemberships, RoomState, SqliteCryptoStore, SqliteEventCacheStore,
    SqliteMediaStore, SqliteStateStore, SqliteStoreConfig, StateChanges, StateStore, StoreError,
};
use matrix_sdk_base::MinimalRoomMemberEvent;

use crate::leave::InviteMarkers;

/// Match `ClientBuilder::sqlite_store`'s four stores and default lock holder.
/// Keep a clone of the open crypto store so leaving can clear an invite
/// marker without retaining the passphrase or opening the database again.
pub async fn open(
    dir: &Path,
    passphrase: Option<&str>,
) -> anyhow::Result<(StoreConfig, InviteMarkers)> {
    let config = SqliteStoreConfig::new(dir).passphrase(passphrase);
    let (state, events, media, crypto) = tokio::try_join!(
        SqliteStateStore::open_with_config(&config),
        SqliteEventCacheStore::open_with_config(&config),
        SqliteMediaStore::open_with_config(&config),
        SqliteCryptoStore::open_with_config(&config),
    )?;
    let stores = StoreConfig::new(CrossProcessLockConfig::multi_process("main"))
        .state_store(InvitePreservingStore(state))
        .event_cache_store(events)
        .media_store(media)
        .crypto_store(crypto.clone());
    Ok((stores, InviteMarkers::new(crypto)))
}

#[derive(Debug)]
struct InvitePreservingStore(SqliteStateStore);

/// Returning success from `remove_room` would also evict the in-memory
/// room. Stop that step with a distinct error only the leave path handles.
#[derive(Debug)]
struct NewInvite;

impl fmt::Display for NewInvite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a new invitation superseded the membership being forgotten")
    }
}

impl std::error::Error for NewInvite {}

pub fn kept_invite(err: &StoreError) -> bool {
    matches!(err, StoreError::Backend(cause) if cause.is::<NewInvite>())
}

impl InvitePreservingStore {
    async fn remove_unless_invited(&self, room_id: &RoomId) -> Result<(), StoreError> {
        let one = RoomLoadSettings::One(room_id.to_owned());
        let rooms = self.0.get_room_infos(&one).await?;
        if rooms.iter().any(|room| room.state() == RoomState::Invited) {
            return Err(StoreError::backend(NewInvite));
        }
        self.0.remove_room(room_id).await?;
        Ok(())
    }
}

// Only removal changes. Forward the rest of StateStore to the SDK's SQLite
// implementation, including its optimized overrides of default methods.
macro_rules! delegate_state_store {
    ($($name:ident $(<$life:lifetime>)? ($($arg:ident: $ty:ty),*) -> $out:ty;)*) => {
        #[matrix_sdk::async_trait]
        impl StateStore for InvitePreservingStore {
            type Error = StoreError;

            async fn remove_room(&self, room_id: &RoomId) -> Result<(), StoreError> {
                self.remove_unless_invited(room_id).await
            }

            $(
                async fn $name $(<$life>)? (&self, $($arg: $ty),*) -> Result<$out, StoreError> {
                    self.0.$name($($arg),*).await.map_err(Into::into)
                }
            )*
        }
    };
}

delegate_state_store! {
    get_kv_data(key: StateStoreDataKey<'_>) -> Option<StateStoreDataValue>;
    set_kv_data(key: StateStoreDataKey<'_>, value: StateStoreDataValue) -> ();
    remove_kv_data(key: StateStoreDataKey<'_>) -> ();
    save_changes(changes: &StateChanges) -> ();
    get_presence_event(user: &UserId) -> Option<Raw<PresenceEvent>>;
    get_presence_events(users: &[OwnedUserId]) -> Vec<Raw<PresenceEvent>>;
    get_state_event(room: &RoomId, kind: StateEventType, key: &str)
        -> Option<RawAnySyncOrStrippedState>;
    get_state_events(room: &RoomId, kind: StateEventType) -> Vec<RawAnySyncOrStrippedState>;
    get_state_events_for_keys(room: &RoomId, kind: StateEventType, keys: &[&str])
        -> Vec<RawAnySyncOrStrippedState>;
    get_profile(room: &RoomId, user: &UserId) -> Option<MinimalRoomMemberEvent>;
    get_profiles<'a>(room: &RoomId, users: &'a [OwnedUserId])
        -> BTreeMap<&'a UserId, MinimalRoomMemberEvent>;
    get_user_ids(room: &RoomId, memberships: RoomMemberships) -> Vec<OwnedUserId>;
    get_room_infos(settings: &RoomLoadSettings) -> Vec<RoomInfo>;
    get_users_with_display_name(room: &RoomId, name: &DisplayName) -> BTreeSet<OwnedUserId>;
    get_users_with_display_names<'a>(room: &RoomId, names: &'a [DisplayName])
        -> HashMap<&'a DisplayName, BTreeSet<OwnedUserId>>;
    get_account_data_event(kind: GlobalAccountDataEventType)
        -> Option<Raw<AnyGlobalAccountDataEvent>>;
    get_room_account_data_event(room: &RoomId, kind: RoomAccountDataEventType)
        -> Option<Raw<AnyRoomAccountDataEvent>>;
    get_user_room_receipt_event(
        room: &RoomId,
        kind: ReceiptType,
        thread: &ReceiptThread,
        user: &UserId
    ) -> Option<(OwnedEventId, Receipt)>;
    get_event_room_receipt_events(
        room: &RoomId,
        kind: ReceiptType,
        thread: &ReceiptThread,
        event: &EventId
    ) -> Vec<(OwnedUserId, Receipt)>;
    get_custom_value(key: &[u8]) -> Option<Vec<u8>>;
    set_custom_value(key: &[u8], value: Vec<u8>) -> Option<Vec<u8>>;
    set_custom_value_no_read(key: &[u8], value: Vec<u8>) -> ();
    remove_custom_value(key: &[u8]) -> Option<Vec<u8>>;
    save_send_queue_request(
        room: &RoomId,
        txn: OwnedTransactionId,
        at: MilliSecondsSinceUnixEpoch,
        request: QueuedRequestKind,
        priority: usize
    ) -> ();
    update_send_queue_request(room: &RoomId, txn: &TransactionId, request: QueuedRequestKind)
        -> bool;
    remove_send_queue_request(room: &RoomId, txn: &TransactionId) -> bool;
    load_send_queue_requests(room: &RoomId) -> Vec<QueuedRequest>;
    update_send_queue_request_status(
        room: &RoomId,
        txn: &TransactionId,
        error: Option<QueueWedgeError>
    ) -> ();
    load_rooms_with_unsent_requests() -> Vec<OwnedRoomId>;
    save_dependent_queued_request(
        room: &RoomId,
        parent: &TransactionId,
        own: ChildTransactionId,
        at: MilliSecondsSinceUnixEpoch,
        request: DependentQueuedRequestKind
    ) -> ();
    mark_dependent_queued_requests_as_ready(
        room: &RoomId,
        parent: &TransactionId,
        key: SentRequestKey
    ) -> usize;
    update_dependent_queued_request(
        room: &RoomId,
        own: &ChildTransactionId,
        request: DependentQueuedRequestKind
    ) -> bool;
    remove_dependent_queued_request(room: &RoomId, own: &ChildTransactionId) -> bool;
    load_dependent_queued_requests(room: &RoomId) -> Vec<DependentQueuedRequest>;
    upsert_thread_subscriptions(updates: Vec<(&RoomId, &EventId, StoredThreadSubscription)>) -> ();
    remove_thread_subscription(room: &RoomId, thread: &EventId) -> ();
    load_thread_subscription(room: &RoomId, thread: &EventId) -> Option<StoredThreadSubscription>;
    get_global_profile(user: &UserId) -> Option<UserProfile>;
    get_global_profiles<'a>(users: &'a [OwnedUserId]) -> BTreeMap<&'a UserId, UserProfile>;
    close() -> ();
    reopen() -> ();
    optimize() -> ();
    get_size() -> Option<usize>;
}
