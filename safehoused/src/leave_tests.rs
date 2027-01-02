// #760: a leave takes the daemon out of the room it names and no other.
// Included in `catch_up_tests` in main.rs, whose homeserver and daemon it
// drives.

/// The `m.room.create` of [`OTHER_ROOM`], which makes it the room [`ROOM`] was
/// upgraded to: it names [`ROOM`] as its predecessor.
fn created_to_replace_fleet() -> Value {
    json!({
        "type": "m.room.create", "state_key": "", "sender": BOT,
        "event_id": "$upgraded", "origin_server_ts": 1,
        "content": {
            "room_version": "10", "creator": BOT,
            "predecessor": {"room_id": ROOM, "event_id": "$last"},
        },
    })
}

/// The daemon's account joining [`OTHER_ROOM`] again, as `/sync` reports it.
fn rejoined() -> Value {
    json!({
        "type": "m.room.member", "state_key": BOT, "sender": BOT,
        "event_id": "$rejoined", "origin_server_ts": 4,
        "content": {"membership": "join"},
    })
}

fn other_room() -> &'static RoomId {
    <&RoomId>::try_from(OTHER_ROOM).expect("room id")
}

/// The store's membership of [`ROOM`] and of [`OTHER_ROOM`], `None` for a
/// room it does not hold.
fn memberships(client: &Client) -> (Option<RoomState>, Option<RoomState>) {
    let state = |room: &str| {
        let room_id = <&RoomId>::try_from(room).expect("room id");
        client.get_room(room_id).map(|room| room.state())
    };
    (state(ROOM), state(OTHER_ROOM))
}

/// Who invited the daemon to [`OTHER_ROOM`], while the SDK holds a marker for
/// it: the user it accepts that room's older keys from.
async fn invite_marker(client: &Client) -> Option<String> {
    client
        .get_pending_key_bundle_details_for_room(other_room())
        .await
        .expect("invite marker")
        .map(|details| details.inviter.to_string())
}

/// A daemon in [`ROOM`] and in [`OTHER_ROOM`], the room [`ROOM`] was upgraded
/// to, with its homeserver and state directory.
async fn in_an_upgraded_room() -> (Homeserver, PathBuf, Daemon) {
    let hs = Homeserver::start().await;
    let dir = test_support::tempdir("safehoused-leave-test");
    hs.post(human("$one", None, "hello"));
    hs.log.lock().unwrap().beside = Some(created_to_replace_fleet());
    let daemon = Daemon::start(&hs, &dir).await;
    let replaced = daemon
        .client
        .get_room(other_room())
        .and_then(|room| room.predecessor_room())
        .map(|room| room.room_id.to_string());
    assert_eq!(replaced.as_deref(), Some(ROOM), "the premise: an upgrade");
    assert_eq!(
        memberships(&daemon.client),
        (Some(RoomState::Joined), Some(RoomState::Joined)),
        "the premise: in both rooms"
    );
    (hs, dir, daemon)
}

/// A daemon in [`ROOM`], with its homeserver and state directory, that has
/// just accepted `inviter`'s invite to [`OTHER_ROOM`].
async fn invited_to_the_other_room(inviter: &str) -> (Homeserver, PathBuf, Daemon) {
    let hs = Homeserver::start().await;
    let dir = test_support::tempdir("safehoused-leave-test");
    let mut daemon = Daemon::start(&hs, &dir).await;
    daemon.sync_until_caught_up(&hs).await;
    daemon
        .accept_invite_to_the_other_room(&hs, inviter, 1)
        .await;
    (hs, dir, daemon)
}

impl Daemon {
    /// `inviter` invites the account to [`OTHER_ROOM`] and the daemon joins,
    /// which is the `joins`th join the homeserver has seen. The SDK now holds
    /// a marker naming `inviter`.
    async fn accept_invite_to_the_other_room(
        &mut self,
        hs: &Homeserver,
        inviter: &str,
        joins: usize,
    ) {
        hs.invite(OTHER_ROOM, inviter);
        self.sync_until_caught_up(hs).await;
        hs.wait_for_joins(joins).await;
        // The store follows the answer to `/join`.
        tokio::time::timeout(Duration::from_secs(30), async {
            while memberships(&self.client).1 != Some(RoomState::Joined) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the daemon never joined");
        assert_eq!(
            invite_marker(&self.client).await.as_deref(),
            Some(inviter),
            "the premise: the SDK recorded whose invite the daemon accepted"
        );
    }

    /// Run the live sync loop for as long as `work` takes. The loop waits for
    /// the handler that accepts an invite, so a join that is held up has to
    /// be looked at while the loop runs. What `work` needs from `/sync` must
    /// be there already: a poll the homeserver holds does not wake for it.
    async fn sync_during(&mut self, work: impl std::future::Future<Output = ()>) {
        tokio::select! {
            result = resilient_sync(&self.client, &self.contexts, &mut self.rooms) => {
                panic!("the sync loop exited: {result:?}")
            }
            () = work => {}
        }
    }
}

/// The store in `dir`, opened again by a client that never syncs.
async fn reopened(hs: &Homeserver, dir: &Path) -> Client {
    open_store(hs, dir).await.0
}

/// An agent on a daemon's socket, past `hello`.
struct Agent {
    stream: BufReader<tokio::net::UnixStream>,
    server: tokio::task::JoinHandle<Result<()>>,
    /// Dropped with the agent, which ends its connection's task.
    _stop: tokio::sync::watch::Sender<()>,
    socket_dir: PathBuf,
}

impl Agent {
    async fn connect(daemon: &Daemon) -> Self {
        // A long TMPDIR can exceed the Unix socket address limit.
        let socket_dir = test_support::tempdir_in(Path::new("/tmp"), "leave");
        let socket = socket_dir.join("sock");
        let (stop_sender, stop) = tokio::sync::watch::channel(());
        let server = tokio::spawn(rpc::serve(
            daemon.client.clone(),
            daemon.contexts.registry.clone(),
            socket.clone(),
            stop,
        ));
        let stream = loop {
            match tokio::net::UnixStream::connect(&socket).await {
                Ok(stream) => break stream,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    tokio::task::yield_now().await
                }
                Err(err) => panic!("connect: {err}"),
            }
        };
        let mut agent = Agent {
            stream: BufReader::new(stream),
            server,
            _stop: stop_sender,
            socket_dir,
        };
        let hello = agent
            .ask(json!({"op": "hello", "persona": "writer_agent"}))
            .await;
        assert_eq!(hello["ok"], true, "{hello}");
        agent
    }

    /// The reply to `request`. A line the daemon pushes meanwhile is not it.
    async fn ask(&mut self, request: Value) -> Value {
        let line = format!("{request}\n");
        self.stream.write_all(line.as_bytes()).await.expect("ask");
        loop {
            let mut line = String::new();
            tokio::time::timeout(Duration::from_secs(60), self.stream.read_line(&mut line))
                .await
                .expect("a reply")
                .expect("read");
            let line: Value = serde_json::from_str(&line).expect("a JSON line");
            if line.get("event").is_none() {
                return line;
            }
        }
    }

    /// The `leave` op on [`OTHER_ROOM`].
    async fn leave_the_other_room(&mut self, reason: Option<&str>) -> Value {
        let mut request = json!({"op": "leave", "room": OTHER_ROOM});
        if let Some(reason) = reason {
            request["reason"] = json!(reason);
        }
        self.ask(request).await
    }
}

impl Drop for Agent {
    fn drop(&mut self) {
        self.server.abort();
        let _ = std::fs::remove_dir_all(&self.socket_dir);
    }
}

/// The `/leave` the homeserver should have seen for [`OTHER_ROOM`].
fn leave_of_the_other_room(reason: Option<&str>) -> Exit {
    let body = match reason {
        Some(reason) => json!({"reason": reason}),
        None => json!({}),
    };
    ("leave", OTHER_ROOM.to_owned(), body)
}

/// #760: the `leave` op on a room that replaced another in an upgrade leaves
/// and forgets that room, with one request each, and the daemon stays in the
/// older room. `already_gone` has the homeserver refuse the leave the way it
/// does for an account it no longer counts as a member.
async fn leave_takes_the_daemon_out_of_the_named_room_only(
    reason: Option<&str>,
    already_gone: bool,
) {
    let (hs, dir, daemon) = in_an_upgraded_room().await;
    if already_gone {
        hs.refuse_leaves(
            403,
            json!({"errcode": "M_FORBIDDEN", "error": "not in the room"}),
        );
    }
    let mut agent = Agent::connect(&daemon).await;

    let reply = agent.leave_the_other_room(reason).await;

    assert_eq!(
        reply,
        json!({
            "ok": true, "id": null, "room_id": OTHER_ROOM, "reason": reason, "forgotten": true,
        })
    );
    assert_eq!(
        hs.exits(),
        [
            leave_of_the_other_room(reason),
            ("forget", OTHER_ROOM.to_owned(), json!({})),
        ],
        "one leave and one forget, both for the room named"
    );
    let only_the_older_room = (Some(RoomState::Joined), None);
    assert_eq!(memberships(&daemon.client), only_the_older_room);
    drop(agent);
    drop(daemon);
    assert_eq!(
        memberships(&reopened(&hs, &dir).await),
        only_the_older_room,
        "and the store holds the same once reopened"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn leaving_an_upgraded_room_keeps_the_daemon_in_the_older_room() {
    leave_takes_the_daemon_out_of_the_named_room_only(None, false).await;
}

#[tokio::test]
async fn leaving_an_upgraded_room_with_a_reason_sends_one_leave_that_carries_it() {
    leave_takes_the_daemon_out_of_the_named_room_only(Some("moving on"), false).await;
}

#[tokio::test]
async fn a_leave_refused_as_forbidden_still_forgets_the_room_and_only_it() {
    leave_takes_the_daemon_out_of_the_named_room_only(None, true).await;
}

#[tokio::test]
async fn a_leave_with_a_reason_refused_as_forbidden_still_forgets_the_room_and_only_it() {
    leave_takes_the_daemon_out_of_the_named_room_only(Some("moving on"), true).await;
}

/// #760: only the Matrix error code `M_FORBIDDEN` says the daemon is already
/// out of the room. Any other refusal fails the op, with or without a reason,
/// and leaves the daemon in both rooms.
#[tokio::test]
async fn a_leave_refused_for_another_reason_fails_and_changes_nothing() {
    let (hs, dir, daemon) = in_an_upgraded_room().await;
    let mut agent = Agent::connect(&daemon).await;
    let in_both_rooms = (Some(RoomState::Joined), Some(RoomState::Joined));

    let mut sent = Vec::new();
    for refusal in [
        json!({"errcode": "M_USER_SUSPENDED", "error": "account suspended"}),
        json!({"errcode": "M_UNKNOWN", "error": "refused"}),
        // Not a Matrix error at all: something in front of the homeserver.
        json!({"detail": "blocked"}),
    ] {
        hs.refuse_leaves(403, refusal.clone());
        for reason in [None, Some("moving on")] {
            let reply = agent.leave_the_other_room(reason).await;

            assert_eq!(reply["ok"], false, "{refusal}: {reply}");
            let error = reply["error"].as_str().expect("an error");
            assert!(
                error.starts_with(&format!("leaving {OTHER_ROOM}: ")),
                "{refusal}: {error}"
            );
            sent.push(leave_of_the_other_room(reason));
            assert_eq!(
                hs.exits(),
                sent,
                "{refusal}: one leave of the room named, and no forget"
            );
            assert_eq!(memberships(&daemon.client), in_both_rooms, "{refusal}");
        }
    }
    drop(agent);
    drop(daemon);
    assert_eq!(
        memberships(&reopened(&hs, &dir).await),
        in_both_rooms,
        "and the store holds the same once reopened"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// #760: boot cleanup of a room the homeserver no longer lists is local. It
/// asks the homeserver for nothing, and the daemon stays in the room the
/// evicted one replaced.
#[tokio::test]
async fn boot_cleanup_of_an_upgraded_room_keeps_the_daemon_in_the_older_room() {
    let (hs, dir, daemon) = in_an_upgraded_room().await;
    drop(daemon);
    hs.leave_elsewhere(OTHER_ROOM);

    let daemon = Daemon::start(&hs, &dir).await;

    assert_eq!(hs.exits(), [], "no leave and no forget");
    let left_the_other_room = (Some(RoomState::Joined), Some(RoomState::Left));
    assert_eq!(memberships(&daemon.client), left_the_other_room);
    drop(daemon);
    assert_eq!(
        memberships(&reopened(&hs, &dir).await),
        left_the_other_room,
        "and the store holds the same once reopened"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// #760: leaving a room ends the SDK's willingness to take that room's older
/// keys from whoever invited the daemon to it. Another client on the account
/// rejoining the same day does not bring it back, and a later invite is
/// recorded under its own sender.
#[tokio::test]
async fn leaving_a_room_clears_the_record_of_who_invited_the_daemon_to_it() {
    let (hs, dir, mut daemon) = invited_to_the_other_room(INVITER).await;
    let mut agent = Agent::connect(&daemon).await;

    let reply = agent.leave_the_other_room(None).await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(invite_marker(&daemon.client).await, None, "after leaving");
    assert_eq!(
        invite_marker(&reopened(&hs, &dir).await).await,
        None,
        "and in the store as another client opens it"
    );

    // Another client on the account joins the room again.
    hs.join_other_elsewhere(rejoined());
    hs.post(human("$meanwhile", None, "meanwhile"));
    daemon.sync_until_caught_up(&hs).await;
    assert_eq!(
        memberships(&daemon.client).1,
        Some(RoomState::Joined),
        "the premise: in the room again"
    );
    assert_eq!(
        invite_marker(&daemon.client).await,
        None,
        "after a rejoin the earlier inviter had no part in"
    );

    let reply = agent.leave_the_other_room(None).await;
    assert_eq!(reply["ok"], true, "{reply}");
    daemon.accept_invite_to_the_other_room(&hs, HUMAN, 2).await;
    drop(agent);
    drop(daemon);
    assert_eq!(
        invite_marker(&reopened(&hs, &dir).await).await.as_deref(),
        Some(HUMAN),
        "the new inviter, in the store once reopened"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// #760: boot cleanup ends it too.
#[tokio::test]
async fn boot_cleanup_clears_the_record_of_who_invited_the_daemon_to_the_room() {
    let (hs, dir, daemon) = invited_to_the_other_room(INVITER).await;
    drop(daemon);
    hs.leave_elsewhere(OTHER_ROOM);

    let daemon = Daemon::start(&hs, &dir).await;

    assert_eq!(hs.exits(), [], "no leave and no forget");
    let left_the_other_room = (Some(RoomState::Joined), Some(RoomState::Left));
    assert_eq!(memberships(&daemon.client), left_the_other_room);
    assert_eq!(invite_marker(&daemon.client).await, None);
    drop(daemon);
    let store = reopened(&hs, &dir).await;
    assert_eq!(memberships(&store), left_the_other_room);
    assert_eq!(invite_marker(&store).await, None, "once reopened");
    let _ = std::fs::remove_dir_all(dir);
}

/// #760: a room is marked left only once its marker is gone. A daemon that
/// cannot clear it sends nothing, and one that fails to after the leave keeps
/// the room joined in the store, where the leave can be tried again.
#[tokio::test]
async fn a_room_whose_invite_marker_cannot_be_cleared_stays_joined_in_the_store() {
    let (hs, dir, daemon) = invited_to_the_other_room(INVITER).await;
    let room = daemon.client.get_room(other_room()).expect("the room");
    let in_both_rooms = (Some(RoomState::Joined), Some(RoomState::Joined));

    let err = leave::leave_and_forget(&daemon.client, &room, None, None)
        .await
        .expect_err("nothing to clear the marker with");
    assert!(
        format!("{err:#}").contains("no crypto store handle"),
        "{err:#}"
    );
    assert_eq!(hs.exits(), [], "refused before the leave was sent");
    assert_eq!(memberships(&daemon.client), in_both_rooms);

    // A handle on some other database deletes nothing the client reads.
    let elsewhere = InviteMarkers::new(
        matrix_sdk::SqliteCryptoStore::open(dir.join("another-store"), None)
            .await
            .expect("another store"),
    );
    let err = leave::leave_and_forget(&daemon.client, &room, None, Some(&elsewhere))
        .await
        .expect_err("the marker survives");
    assert!(format!("{err:#}").contains("is still set"), "{err:#}");
    assert_eq!(
        hs.exits(),
        [leave_of_the_other_room(None)],
        "the leave went out, and no forget"
    );
    assert_eq!(memberships(&daemon.client), in_both_rooms);
    assert_eq!(
        invite_marker(&daemon.client).await.as_deref(),
        Some(INVITER)
    );
    drop(daemon);
    let _ = std::fs::remove_dir_all(dir);
}

/// #760: one `/leave` goes out however the server refuses it. The client here
/// has the daemon's own request settings, under which the SDK sends a request
/// again after any of these refusals; the second `/leave` would succeed.
#[tokio::test]
async fn a_refused_leave_is_not_sent_again() {
    let (hs, dir, daemon) = in_an_upgraded_room().await;
    drop(daemon);
    // What `boot`'s client has: it sets no request configuration.
    let (client, markers) =
        open_store_with(&hs, &dir, matrix_sdk::config::RequestConfig::new()).await;
    let room = client.get_room(other_room()).expect("the room");
    let in_both_rooms = (Some(RoomState::Joined), Some(RoomState::Joined));

    let mut sent = Vec::new();
    for (status, errcode) in [
        (403, "M_LIMIT_EXCEEDED"),
        (429, "M_LIMIT_EXCEEDED"),
        (503, "M_UNKNOWN"),
    ] {
        hs.refuse_next_leave(status, json!({"errcode": errcode, "error": "refused"}));

        let left = leave::leave_and_forget(&client, &room, None, Some(&markers)).await;

        sent.push(leave_of_the_other_room(None));
        assert_eq!(hs.exits(), sent, "{status} {errcode}: one leave, no forget");
        assert!(left.is_err(), "{status} {errcode}: the leave fails");
        assert_eq!(memberships(&client), in_both_rooms, "{status} {errcode}");
    }
    drop((room, client));
    assert_eq!(
        memberships(&reopened(&hs, &dir).await),
        in_both_rooms,
        "and the store holds the same once reopened"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// #760: a leave that overlaps the accepting of an invite to the same room
/// still ends with no record of the inviter. The join is caught between the
/// server's answer and the SDK's write of the marker, where a leave that did
/// not wait for it would find no marker to clear.
#[tokio::test]
async fn a_leave_during_a_join_clears_the_record_of_who_invited_the_daemon() {
    let hs = Homeserver::start().await;
    let dir = test_support::tempdir("safehoused-leave-test");
    let mut daemon = Daemon::start(&hs, &dir).await;
    daemon.sync_until_caught_up(&hs).await;
    let client = daemon.client.clone();
    let registry = daemon.contexts.registry.clone();
    hs.hold("join");
    hs.invite(OTHER_ROOM, INVITER);
    let overlap = async {
        hs.wait_for_joins(1).await;
        // The marker is a write to this database, so it waits for this one.
        let crypto_store = dir.join("store").join("matrix-sdk-crypto.sqlite3");
        let writer = rusqlite::Connection::open(crypto_store).expect("the crypto store");
        writer.execute_batch("BEGIN IMMEDIATE").expect("a write");
        hs.release();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            memberships(&client).1,
            Some(RoomState::Invited),
            "the premise: the join is not in the store yet"
        );

        let room = client.get_room(other_room()).expect("the room");
        let markers = registry.invite_markers().map(Arc::as_ref);
        let ((), left) = tokio::join!(
            async {
                // Long enough for a leave that does not wait to get past its
                // marker check.
                tokio::time::sleep(Duration::from_millis(500)).await;
                let sent_during_the_join = hs.exits();
                writer.execute_batch("ROLLBACK").expect("the write ends");
                assert_eq!(sent_during_the_join, [], "the leave waits for the join");
            },
            leave::leave_and_forget(&client, &room, None, markers),
        );
        left.expect("left");
    };
    daemon.sync_during(overlap).await;

    assert_eq!(invite_marker(&client).await, None, "after leaving");
    assert_eq!(memberships(&client).1, None);
    assert_eq!(
        hs.exits(),
        [
            leave_of_the_other_room(None),
            ("forget", OTHER_ROOM.to_owned(), json!({})),
        ]
    );
    drop((client, daemon));
    let store = reopened(&hs, &dir).await;
    assert_eq!(invite_marker(&store).await, None, "once reopened");
    assert_eq!(memberships(&store).1, None, "once reopened");
    let _ = std::fs::remove_dir_all(dir);
}

/// Sync stores a fresh invitation before the server answers the old
/// membership's `/leave` or `/forget`. Only the join must wait for the leave.
async fn invite_during_exit(
    held: &'static str,
    refuse_join: bool,
) -> (Homeserver, PathBuf, Daemon) {
    let (hs, dir, mut daemon) = invited_to_the_other_room(INVITER).await;
    let mut agent = Agent::connect(&daemon).await;
    let client = daemon.client.clone();
    hs.hold(held);
    let leaving = tokio::spawn(async move { agent.leave_the_other_room(None).await });
    hs.wait_for_exits(if held == "leave" { 1 } else { 2 }).await;
    if refuse_join {
        hs.refuse_joins(503);
    }
    hs.invite(OTHER_ROOM, HUMAN);
    let overlap = async {
        tokio::time::timeout(Duration::from_secs(30), async {
            while memberships(&client).1 != Some(RoomState::Invited) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the new invite never reached the store");
        assert_eq!(hs.joins().len(), 1, "the new join waits for the leave");
        hs.release();
        let reply = leaving.await.expect("the leave");
        assert_eq!(reply["ok"], true, "{reply}");
        hs.wait_until_caught_up().await;
    };
    daemon.sync_during(overlap).await;
    assert_eq!(hs.joins(), [OTHER_ROOM, OTHER_ROOM]);
    assert_eq!(
        hs.exits(),
        [
            leave_of_the_other_room(None),
            ("forget", OTHER_ROOM.to_owned(), json!({})),
        ]
    );
    (hs, dir, daemon)
}

async fn assert_new_inviter(client: &Client) {
    assert_eq!(memberships(client).1, Some(RoomState::Joined));
    assert_eq!(invite_marker(client).await.as_deref(), Some(HUMAN));
}

/// #760: the SDK needs the new invite to know whose history to accept.
async fn check_inviter_after_exit(held: &'static str) {
    let (hs, dir, mut daemon) = invite_during_exit(held, false).await;
    assert_new_inviter(&daemon.client).await;

    hs.join_other_elsewhere(rejoined());
    hs.post(human("$meanwhile", None, "meanwhile"));
    daemon.sync_until_caught_up(&hs).await;
    assert_new_inviter(&daemon.client).await;
    drop(daemon);
    assert_new_inviter(&reopened(&hs, &dir).await).await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn an_invite_during_a_leave_is_accepted_after_it() {
    check_inviter_after_exit("leave").await;
}

#[tokio::test]
async fn an_invite_during_forget_records_the_new_inviter() {
    check_inviter_after_exit("forget").await;
}

/// #760, #326: the sync token has already advanced past the invite. The
/// next boot can only retry the failed join if the invitation is on disk.
#[tokio::test]
async fn an_invite_during_forget_survives_a_failed_join_and_is_retried_at_boot() {
    let (hs, dir, daemon) = invite_during_exit("forget", true).await;
    assert_eq!(memberships(&daemon.client).1, Some(RoomState::Invited));
    assert_eq!(invite_marker(&daemon.client).await, None);
    drop(daemon);

    let store = reopened(&hs, &dir).await;
    let room = store
        .get_room(other_room())
        .expect("pending invite on disk");
    let invite = room.invite_details().await.expect("invite details");
    assert_eq!(invite.inviter_id.as_str(), HUMAN);
    assert_eq!(invite_marker(&store).await, None);
    drop((room, store));

    hs.allow_joins();
    let daemon = Daemon::start(&hs, &dir).await;
    assert_eq!(hs.joins(), [OTHER_ROOM, OTHER_ROOM, OTHER_ROOM]);
    assert_new_inviter(&daemon.client).await;
    drop(daemon);
    let _ = std::fs::remove_dir_all(dir);
}

/// A restart must release the old registry and its crypto store even
/// when the registry's transcript store has its own clone of the client.
#[tokio::test]
async fn membership_handlers_release_the_invite_store_on_shutdown() {
    let (_hs, dir, gate, daemon) = voice_daemon("safehoused-invite-store").await;
    let markers = Arc::downgrade(daemon.contexts.registry.invite_markers().expect("markers"));
    finish(daemon, &gate, &dir);
    assert!(
        markers.upgrade().is_none(),
        "the invite store is still held"
    );
}
