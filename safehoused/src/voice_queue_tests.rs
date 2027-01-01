// #389: delivery while a voice note is transcribed. Included in
// `catch_up_tests` in main.rs, whose homeserver and daemon it drives.

/// A transcriber that runs until the test releases it.
struct Gate {
    dir: PathBuf,
}

impl Gate {
    fn new(dir: &Path) -> Self {
        Gate {
            dir: dir.to_owned(),
        }
    }

    fn release(&self) {
        std::fs::write(self.dir.join("release"), "").expect("release");
    }

    /// Wait for the transcriber a stopped daemon was running to exit, as it
    /// has by the time a real restart gets going.
    async fn idle(&self) {
        tokio::time::timeout(Duration::from_secs(30), async {
            while self.dir.join("running").exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the transcriber never stopped")
    }

    /// Whether two transcribers ever ran at once.
    fn overlapped(&self) -> bool {
        self.dir.join("overlap").exists()
    }

    fn config(&self) -> TranscribeConfig {
        let dir = self.dir.display();
        TranscribeConfig {
            command: vec![
                "/bin/sh".into(),
                "-c".into(),
                format!(
                    "trap 'sleep 0.2; rmdir {dir}/running; exit 1' TERM; cat >/dev/null; \
                     mkdir {dir}/running 2>/dev/null || touch {dir}/overlap; \
                     while [ ! -f {dir}/release ]; do sleep 0.02; done; \
                     rmdir {dir}/running; echo words"
                ),
            ],
            max_seconds: 600,
            timeout_seconds: 60,
            max_bytes: transcribe::DEFAULT_MAX_BYTES,
            post_transcript: true,
            backfill_per_read: 2,
        }
    }
}

fn note(event_id: &str) -> Value {
    json!({
        "type": "m.room.message", "event_id": event_id, "sender": HUMAN,
        "origin_server_ts": 3,
        "content": {"msgtype": "m.audio", "body": "voice.ogg", "url": "mxc://example.org/a"},
    })
}

fn redaction(event_id: &str, target: &str) -> Value {
    json!({
        "type": "m.room.redaction", "event_id": event_id, "sender": HUMAN,
        "origin_server_ts": 4, "redacts": target, "content": {"redacts": target},
    })
}

const HEARD: &str = "🎙 (audio) words";

impl Homeserver {
    /// `beside` arrives in [`OTHER_ROOM`] with the message `event` in [`ROOM`].
    fn post_with(&self, event: Value, beside: Value) {
        let mut log = self.log.lock().unwrap();
        log.beside = Some(beside);
        log.items.push(Item::Event(event));
    }
}

impl Daemon {
    async fn start_voice(hs: &Homeserver, dir: &Path, gate: &Gate, egress: EgressHandle) -> Self {
        Self::start_with(hs, dir, personas(), egress, None, Some(gate)).await
    }

    /// Run the sync loop until `writer_agent` has `count` unread entries.
    async fn sync_until_mail(&mut self, count: usize) {
        let registry = self.contexts.registry.clone();
        let arrived = async {
            tokio::time::timeout(Duration::from_secs(30), async {
                while registry
                    .check("writer_agent", false, None)
                    .await
                    .expect("check")
                    .entries
                    .len()
                    < count
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the mail never arrived")
        };
        tokio::select! {
            result = resilient_sync(&self.client, &self.contexts, &mut self.rooms) => {
                panic!("the sync loop exited: {result:?}")
            }
            () = arrived => {}
        }
    }

    async fn bodies(&self) -> Vec<(String, String)> {
        self.check("writer_agent")
            .await
            .into_iter()
            .map(|(id, _, body, _)| (id, body))
            .collect()
    }
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(id, body)| ((*id).to_owned(), (*body).to_owned()))
        .collect()
}

/// A daemon that has caught up with a room holding one old message.
async fn voice_daemon(name: &str) -> (Homeserver, PathBuf, Gate, Daemon) {
    let hs = Homeserver::start().await;
    let dir = test_support::tempdir(name);
    let gate = Gate::new(&dir);
    hs.post(human("$old", None, "before startup"));
    let daemon = Daemon::start_voice(&hs, &dir, &gate, None).await;
    (hs, dir, gate, daemon)
}

fn finish(daemon: Daemon, gate: &Gate, dir: &Path) {
    assert!(!gate.overlapped(), "two transcribers ran at once");
    drop(daemon);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn a_note_holds_up_its_own_room_only() {
    let (hs, dir, gate, mut daemon) = voice_daemon("safehoused-voice-other-rooms").await;
    hs.post_with(note("$note"), human("$there", None, "same response"));
    hs.post(human("$after", None, "after"));
    daemon.sync_until_caught_up(&hs).await;
    assert_eq!(daemon.bodies().await, pairs(&[("$there", "same response")]));
    hs.post_with(
        human("$later", None, "later"),
        human("$there2", None, "later response"),
    );
    daemon.sync_until_caught_up(&hs).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$there2", "later response")])
    );

    gate.release();
    daemon.sync_until_mail(3).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$note", HEARD), ("$after", "after"), ("$later", "later")])
    );
    finish(daemon, &gate, &dir);
}

#[tokio::test]
async fn waiting_events_survive_a_stop_and_do_not_delay_the_next_start() {
    let (hs, dir, gate, mut daemon) = voice_daemon("safehoused-voice-restart").await;
    hs.post(note("$note"));
    daemon.sync_until_caught_up(&hs).await;
    for id in ["$a", "$b", "$c"] {
        hs.post(human(id, None, "behind"));
        daemon.sync_until_caught_up(&hs).await;
    }
    assert!(daemon.bodies().await.is_empty());
    drop(daemon);
    gate.idle().await;

    hs.post(human("$down", None, "while down"));
    // Returning at all is the point: the gate is still shut, and the RPC
    // server starts once this does.
    let mut daemon = Daemon::start_voice(&hs, &dir, &gate, None).await;
    hs.post_with(
        human("$up", None, "up again"),
        human("$there", None, "elsewhere"),
    );
    daemon.sync_until_caught_up(&hs).await;
    assert_eq!(daemon.bodies().await, pairs(&[("$there", "elsewhere")]));

    gate.release();
    daemon.sync_until_mail(6).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[
            ("$note", HEARD),
            ("$a", "behind"),
            ("$b", "behind"),
            ("$c", "behind"),
            ("$down", "while down"),
            ("$up", "up again"),
        ])
    );
    finish(daemon, &gate, &dir);
}

#[tokio::test]
async fn a_note_in_the_warm_boot_catch_up_does_not_delay_the_start() {
    let (hs, dir, gate, daemon) = voice_daemon("safehoused-voice-catch-up").await;
    drop(daemon);

    hs.post_with(note("$note"), human("$there", None, "elsewhere"));
    hs.post(human("$after", None, "after"));
    // The gate is shut, and the RPC server starts once this returns.
    let mut daemon = Daemon::start_voice(&hs, &dir, &gate, None).await;
    assert_eq!(daemon.bodies().await, pairs(&[("$there", "elsewhere")]));

    gate.release();
    daemon.sync_until_mail(2).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$note", HEARD), ("$after", "after")])
    );
    finish(daemon, &gate, &dir);
}

/// Stopped with a queued event filed but still queued: not filed again, even
/// once it has been consumed and the room's position has moved on.
#[tokio::test]
async fn a_stop_while_the_queue_drains_files_nothing_twice() {
    let (hs, dir, gate, mut daemon) = voice_daemon("safehoused-voice-drain-stop").await;
    hs.post(note("$note"));
    hs.post(human("$stop", None, "@nobody hi"));
    hs.post(human("$tail", None, "tail"));
    daemon.sync_until_caught_up(&hs).await;
    // The transcript notice goes through; the ack of `$stop` does not.
    daemon.contexts.unknown_persona_ack = UnknownPersonaAck(true);
    hs.log.lock().unwrap().stall_send_containing = Some("@nobody".to_owned());
    gate.release();
    daemon.sync_until_stalled(&hs).await;
    let first = daemon.check("writer_agent").await;
    assert_eq!(first.len(), 2);
    drop(daemon);

    hs.post(human("$new", None, "new"));
    let mut daemon = Daemon::start_voice(&hs, &dir, &gate, None).await;
    daemon.sync_until_mail(2).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$tail", "tail"), ("$new", "new")])
    );
    finish(daemon, &gate, &dir);
}

#[tokio::test]
async fn a_late_key_message_behind_a_note_survives_a_stop() {
    let (hs, dir, gate, mut daemon) = voice_daemon("safehoused-voice-late-key").await;
    let key = dir.join("key");
    hs.post(encrypted(&human("$late", None, "secret"), &key));
    daemon.sync_until_caught_up(&hs).await;
    hs.post(note("$note"));
    daemon.sync_until_caught_up(&hs).await;
    daemon.receive_key(&key).await;
    hs.post(human("$next", None, "next"));
    daemon.sync_until_caught_up(&hs).await;
    assert_eq!(daemon.waiting(), 0);
    assert!(daemon.bodies().await.is_empty());
    drop(daemon);
    gate.idle().await;

    gate.release();
    let mut daemon = Daemon::start_voice(&hs, &dir, &gate, None).await;
    daemon.sync_until_mail(3).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$note", HEARD), ("$next", "next"), ("$late", "secret")])
    );
    finish(daemon, &gate, &dir);
}

#[tokio::test]
async fn a_full_queue_delivers_the_note_untranscribed() {
    let (hs, dir, gate, mut daemon) = voice_daemon("safehoused-voice-bound").await;
    daemon.rooms.deferred.limit = 3;
    hs.post(note("$note"));
    hs.post(human("$a", None, "a"));
    hs.post(human("$b", None, "b"));
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());
    hs.post(human("$c", None, "c"));
    daemon.sync_until_mail(4).await;
    let bodies = daemon.bodies().await;
    assert_eq!(bodies[0].0, "$note");
    assert!(bodies[0].1.contains("more than 3 events"), "{bodies:?}");
    assert_eq!(bodies[1..], pairs(&[("$a", "a"), ("$b", "b"), ("$c", "c")]));
    finish(daemon, &gate, &dir);
}

#[tokio::test]
async fn notes_waiting_in_two_rooms_are_both_transcribed() {
    let (hs, dir, gate, mut daemon) = voice_daemon("safehoused-voice-two-rooms").await;
    hs.post_with(note("$one"), note("$two"));
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());
    gate.release();
    daemon.sync_until_mail(2).await;
    let mut bodies = daemon.bodies().await;
    bodies.sort();
    assert_eq!(bodies, pairs(&[("$one", HEARD), ("$two", HEARD)]));
    finish(daemon, &gate, &dir);
}

#[tokio::test]
async fn an_edit_and_a_redaction_of_a_waiting_note_follow_it() {
    let (hs, dir, gate, mut daemon) = voice_daemon("safehoused-voice-redacted").await;
    hs.post(note("$note"));
    daemon.sync_until_caught_up(&hs).await;
    let mut edit = human("$edit", None, "* typed instead");
    edit["content"]["m.new_content"] = json!({"msgtype": "m.text", "body": "typed instead"});
    edit["content"]["m.relates_to"] = json!({"rel_type": "m.replace", "event_id": "$note"});
    hs.post(edit);
    hs.post(redaction("$redaction", "$note"));
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());

    gate.release();
    daemon.sync_until_mail(3).await;
    let mail = daemon.check("writer_agent").await;
    assert_eq!(event_ids(&mail), ["$note", "$edit", "$redaction"]);
    assert_eq!(mail[0].2, HEARD);
    assert_eq!(mail[2].3.as_deref(), Some("$note"));
    // The transcript of something taken back is not posted to the room.
    assert_eq!(hs.log.lock().unwrap().sends, 0);
    finish(daemon, &gate, &dir);
}

#[tokio::test]
async fn leaving_and_rejoining_keep_what_was_waiting_in_order() {
    let (hs, dir, gate, mut daemon) = voice_daemon("safehoused-voice-leave").await;
    hs.post(note("$note"));
    daemon.sync_until_caught_up(&hs).await;
    hs.log.lock().unwrap().leaving = true;
    hs.post(human("$last", None, "before leaving"));
    hs.post(membership("$leave", "leave", Some("join")));
    daemon.sync_until_caught_up(&hs).await;
    hs.log.lock().unwrap().leaving = false;
    hs.post(membership("$rejoin", "join", Some("leave")));
    hs.post(human("$back", None, "back"));
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());

    gate.release();
    daemon.sync_until_mail(3).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[
            ("$note", HEARD),
            ("$last", "before leaving"),
            ("$back", "back"),
        ])
    );
    finish(daemon, &gate, &dir);
}

#[tokio::test]
async fn a_redaction_behind_a_note_retracts_egress_at_once() {
    let hs = Homeserver::start().await;
    let dir = test_support::tempdir("safehoused-voice-egress");
    let gate = Gate::new(&dir);
    let sink = dir.join("feed.jsonl");
    let egress = Egress::open(
        EgressConfig {
            rooms: vec![ROOM.to_owned()],
            sink_path: Some(sink),
            sink_url: None,
            sink_url_file: None,
            delay_seconds: 0,
            deny_patterns: vec!["secret".to_owned()],
        },
        &dir.join("egress.sqlite3"),
    )
    .expect("egress");
    hs.post(human("$old", None, "before startup"));
    let mut daemon = Daemon::start_voice(&hs, &dir, &gate, Some(egress.clone())).await;
    let mut meta = test_support::completion_meta();
    meta["visibility"] = json!("public");
    let completion = envelope::Envelope {
        meta: Some(meta),
        ..test_support::envelope("writer_agent", "*", "completion", "done")
    };
    // Queued after startup, so the background publisher's first poll is past.
    egress
        .consider(ROOM, "$done", &completion)
        .await
        .expect("consider");
    hs.post(note("$note"));
    hs.post(redaction("$redaction", "$done"));
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());
    assert!(egress
        .publish_due(i64::MAX)
        .await
        .expect("publish")
        .is_empty());
    finish(daemon, &gate, &dir);
}

fn refuse_queue_writes(dir: &Path) -> rusqlite::Connection {
    let mailbox = rusqlite::Connection::open(dir.join("mailbox.sqlite3")).expect("mailbox");
    mailbox
        .execute_batch(
            "CREATE TRIGGER no_queue BEFORE INSERT ON deferred \
             BEGIN SELECT RAISE(ABORT, 'queue unavailable'); END",
        )
        .expect("trigger");
    mailbox
}

/// A note the queue cannot take is filed during catch-up without running the
/// transcriber, and is not filed again on restart.
#[tokio::test]
async fn a_note_the_queue_refuses_is_filed_once_without_transcribing() {
    let (hs, dir, gate, mut daemon) = voice_daemon("safehoused-voice-refused").await;
    daemon.sync_until_caught_up(&hs).await;
    drop(daemon);
    let mailbox = refuse_queue_writes(&dir);
    hs.post(note("$note"));

    // The gate stays shut: an inline run would hold catch-up until it timed out.
    let daemon = Daemon::start_voice(&hs, &dir, &gate, None).await;
    let bodies = daemon.bodies().await;
    assert_eq!(bodies.len(), 1, "{bodies:?}");
    assert_eq!(bodies[0].0, "$note");
    assert!(bodies[0].1.contains("could not be queued"), "{bodies:?}");
    drop(daemon);

    mailbox
        .execute_batch("DROP TRIGGER no_queue")
        .expect("drop trigger");
    hs.post(human("$next", None, "next"));
    let mut daemon = Daemon::start_voice(&hs, &dir, &gate, None).await;
    daemon.sync_until_caught_up(&hs).await;
    assert_eq!(daemon.bodies().await, pairs(&[("$next", "next")]));
    assert!(!dir.join("running").exists(), "the transcriber ran");
    finish(daemon, &gate, &dir);
}

pub(super) async fn interrupt_delivery(signal: libc::c_int) {
    // Wait for Tokio to receive the real signal, then give the biased
    // stop branch a turn before the fallback can write to the mailbox.
    let mut received = tokio::signal::unix::signal(SignalKind::from_raw(signal)).unwrap();
    // SAFETY: kill(2) on this process has no memory-safety preconditions.
    assert_eq!(unsafe { libc::kill(libc::getpid(), signal) }, 0);
    received.recv().await.expect("signal");
    tokio::task::yield_now().await;
}

/// Neither case can recover the note from the room's routing position. The
/// SDK has already saved the sync token, and a late key arrives after the
/// position has passed the encrypted event.
async fn stop_after_refusal(signal: libc::c_int, late_key: bool) {
    let hs = Homeserver::start().await;
    let dir = test_support::tempdir("safehoused-voice-refused-stop");
    let gate = Gate::new(&dir);
    let mut daemon = Daemon::start_voice(&hs, &dir, &gate, None).await;
    if late_key {
        let key = dir.join("key");
        hs.post(encrypted(&note("$note"), &key));
        daemon.sync_until_caught_up(&hs).await;
        assert_eq!(daemon.waiting(), 1);
        daemon.receive_key(&key).await;
    } else {
        hs.post(note("$note"));
    }
    assert_eq!(
        daemon
            .contexts
            .registry
            .mailbox
            .routing_position(ROOM)
            .await
            .unwrap()
            .as_deref(),
        late_key.then_some("$note")
    );
    drop(daemon);

    let mailbox = refuse_queue_writes(&dir);
    let (client, mut contexts, catch_up) =
        Daemon::boot(&hs, &dir, personas(), None, None, Some(&gate)).await;
    assert!(catch_up.resumed);
    contexts.interrupt_delivery = Some(signal);
    let started = start_unless_stopped(
        start_routing(&client, &contexts, catch_up),
        &contexts.filing,
    )
    .await
    .expect("signal handlers");
    assert!(started.is_none(), "catch-up ran on through the stop");
    drop(contexts);
    drop(client);
    mailbox
        .execute_batch("DROP TRIGGER no_queue")
        .expect("drop trigger");
    drop(mailbox);

    hs.post(human("$next", None, "next"));
    let mut daemon = Daemon::start_voice(&hs, &dir, &gate, None).await;
    daemon.sync_until_caught_up(&hs).await;
    for persona in personas() {
        let mail = daemon.check(&persona).await;
        assert_eq!(
            event_ids(&mail),
            ["$note", "$next"],
            "late_key={late_key}: {mail:?}"
        );
        assert!(mail[0].2.contains("could not be queued"), "{mail:?}");
        assert_eq!(mail[1].2, "next");
    }
    finish(daemon, &gate, &dir);
}

/// A stop that arrives during catch-up is handled. It runs in a child process,
/// which signals itself: without handlers in place the signal kills it, and no
/// other test sees the signal.
#[tokio::test]
async fn a_stop_during_catch_up_is_handled() {
    const CHILD: &str = "SAFEHOUSED_TEST_STOP_SIGNAL";
    if let Ok(signal) = std::env::var(CHILD) {
        let signal: libc::c_int = signal.parse().expect("signal number");
        match std::env::var("SAFEHOUSED_TEST_STOP_CASE").as_deref() {
            Ok("first") => return stop_after_refusal(signal, false).await,
            Ok("late") => return stop_after_refusal(signal, true).await,
            Ok("pending") => {}
            _ => panic!("unknown stop case"),
        }
        let catch_up = async {
            // SAFETY: kill(2) on this process has no memory-safety preconditions.
            assert_eq!(unsafe { libc::kill(libc::getpid(), signal) }, 0);
            std::future::pending::<RoomTracking>().await
        };
        let started = start_unless_stopped(catch_up, &Default::default())
            .await
            .expect("signal handlers");
        assert!(started.is_none(), "catch-up ran on through the stop");
        return;
    }
    for signal in [libc::SIGINT, libc::SIGTERM] {
        for case in ["pending", "first", "late"] {
            let output =
                tokio::process::Command::new(std::env::current_exe().expect("test binary"))
                    .args(["--exact", "--nocapture"])
                    .arg("catch_up_tests::a_stop_during_catch_up_is_handled")
                    .env(CHILD, signal.to_string())
                    .env("SAFEHOUSED_TEST_STOP_CASE", case)
                    .output()
                    .await
                    .expect("child test");
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "signal {signal}, {case}: {output:?}"
            );
        }
    }
}
