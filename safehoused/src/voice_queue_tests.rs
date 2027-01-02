// #389: delivery while a voice note is transcribed. Included in
// `catch_up_tests` in main.rs, whose homeserver and daemon it drives.

/// A transcriber that runs until the test releases it, and the directory it
/// leaves its markers in. The daemon under test keeps its state there too, so
/// a test has one path for all of it across restarts, removed when the gate
/// drops: on the unwind from a failed assertion as well.
struct Gate {
    dir: test_support::Scratch,
    /// Whether each transcript is also posted to the room as a notice.
    post_transcript: bool,
    /// The exported transcript store key; see [`Self::cipher`].
    cipher: Vec<u8>,
}

impl Gate {
    /// Seals the exported transcript store key. Any 32 bytes will do.
    const EXPORT_KEY: [u8; 32] = [0; 32];

    /// The directory is the script's `$1` and, from the `cd` on, where its
    /// three markers are; it is never spliced into the text (#688). Pasted in
    /// unquoted, a directory with a space in its path split every filename:
    /// the wait for `release` ended at once and no overlap was ever recorded.
    ///
    /// stderr is closed before SIGTERM arrives, and the shell reporting its
    /// killed child there would die of SIGPIPE.
    const SCRIPT: &'static str = "exec 2>/dev/null; cd \"$1\" || exit 1; \
         trap 'rmdir running; exit 1' TERM; cat >/dev/null; \
         mkdir running 2>/dev/null || touch overlap; \
         while [ ! -f release ]; do sleep 0.02; done; \
         rmdir running; echo words";

    /// A shut gate in a fresh directory; `name` as for [`test_support::tempdir`].
    fn new(name: &str) -> Self {
        Gate {
            dir: test_support::Scratch::new(name),
            post_transcript: true,
            cipher: StoreCipher::new()
                .and_then(|cipher| cipher.export_with_key(&Self::EXPORT_KEY))
                .expect("transcript store key"),
        }
    }

    /// The default configuration: transcripts reach the agents only.
    fn without_notices(name: &str) -> Self {
        Gate {
            post_transcript: false,
            ..Gate::new(name)
        }
    }

    /// The transcript store key, the same at every start, so a restarted
    /// daemon reads what the last one stored. Opening the store with a
    /// passphrase would run PBKDF2 each time, over a second in a test build
    /// (#730); a test in `transcripts.rs` covers that reopen from disk.
    fn cipher(&self) -> StoreCipher {
        StoreCipher::import_with_key(&Self::EXPORT_KEY, &self.cipher).expect("transcript store key")
    }

    /// Where the markers are, and where the daemon's state goes.
    fn dir(&self) -> &Path {
        self.dir.path()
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

    /// `sh -c SCRIPT sh <the directory>`.
    fn config(&self) -> TranscribeConfig {
        let dir = self.dir.path().to_str().expect("a UTF-8 directory");
        TranscribeConfig {
            command: ["/bin/sh", "-c", Self::SCRIPT, "sh", dir]
                .map(String::from)
                .to_vec(),
            max_seconds: 600,
            timeout_seconds: 60,
            max_bytes: transcribe::DEFAULT_MAX_BYTES,
            post_transcript: self.post_transcript,
            backfill_per_read: 2,
        }
    }

    /// The end of a test: no two transcribers ran at once. The daemon goes
    /// before the directory its store and its transcriber are in.
    fn finish(self, daemon: Daemon) {
        assert!(!self.overlapped(), "two transcribers ran at once");
        drop(daemon);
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

/// A peer agent's completion that the public feed would take.
fn public_completion(event_id: &str) -> Value {
    let mut event = handoff(event_id, "*", "done");
    let mut meta = test_support::completion_meta();
    meta["visibility"] = json!("public");
    let env = &mut event["content"][envelope::ENVELOPE_KEY];
    env["type"] = json!("completion");
    env["meta"] = meta;
    event
}

/// Every event that has entered the public feed's queue, in that order:
/// published or not, retracted or not.
fn feed_queue(dir: &Path) -> Vec<String> {
    let db = rusqlite::Connection::open(dir.join("egress.sqlite3")).expect("egress db");
    let mut rows = db
        .prepare("SELECT event_id FROM pending_publish ORDER BY id")
        .expect("pending_publish");
    let rows = rows.query_map([], |row| row.get(0)).expect("rows");
    rows.map(|row| row.expect("row")).collect()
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
    /// A daemon that keeps its state in `gate`'s directory and transcribes
    /// through it.
    async fn start_voice(hs: &Homeserver, gate: &Gate, egress: EgressHandle) -> Self {
        Self::start_with(hs, gate.dir(), personas(), egress, None, Some(gate)).await
    }

    /// Wait for `writer_agent` to have `count` unread entries.
    fn mail_arrives(&self, count: usize) -> impl Future<Output = ()> {
        let registry = self.contexts.registry.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(30), async {
                while registry
                    .mailbox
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
        }
    }

    /// Run the sync loop until `writer_agent` has `count` unread entries.
    async fn sync_until_mail(&mut self, count: usize) {
        let arrived = self.mail_arrives(count);
        tokio::select! {
            result = resilient_sync(&self.client, &self.contexts, &mut self.rooms) => {
                panic!("the sync loop exited: {result:?}")
            }
            () = arrived => {}
        }
    }

    /// Run the sync loop until nothing waits in [`ROOM`]. An event leaves the
    /// queue once its routing has returned, so by then the last one has been
    /// through every output, not just the mailbox.
    async fn sync_until_drained(&mut self) {
        let registry = self.contexts.registry.clone();
        let drained = tokio::time::timeout(Duration::from_secs(60), async move {
            let mailbox = &registry.mailbox;
            while mailbox.deferred_head(ROOM).await.expect("head").is_some() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        tokio::select! {
            result = resilient_sync(&self.client, &self.contexts, &mut self.rooms) => {
                panic!("the sync loop exited: {result:?}")
            }
            drained = drained => drained.expect("the queue never drained"),
        }
    }

    async fn bodies(&self) -> Vec<(String, String)> {
        self.check("writer_agent")
            .await
            .into_iter()
            .map(|(id, _, body, _)| (id, body))
            .collect()
    }

    /// Peek at the delivered note and read the same event from history (#643).
    async fn assert_note_attachment(&self, event: &Value, name: &str) {
        let mailbox = &self.contexts.registry.mailbox;
        let mail = mailbox.check("writer_agent", false, None).await.unwrap();
        let entry = mail
            .entries
            .iter()
            .find(|entry| event["event_id"] == entry.event_id)
            .expect("note in mailbox");
        let row = read_one(self, event).await;
        assert_eq!(row["envelope"]["body"], entry.envelope.body);
        assert_eq!(row["attachment"]["name"], name);
        assert_eq!(
            entry.matrix.as_ref().and_then(|m| m.attachment.as_ref()),
            Some(&row["attachment"])
        );
    }

    /// [`Self::bodies`] of all the unread mail, however many `check` replies
    /// it takes to carry it.
    async fn all_bodies(&self) -> Vec<(String, String)> {
        let mut all = Vec::new();
        loop {
            let page = self.bodies().await;
            if page.is_empty() {
                return all;
            }
            all.extend(page);
        }
    }

    /// How often this run has asked the database whether a redaction or an
    /// edit waits behind an event it is routing from the queue (#738).
    fn superseded_reads(&self) -> usize {
        let mailbox = &self.contexts.registry.mailbox;
        mailbox.deferred_targets_reads()
    }

    /// How often this run has asked the database how many events wait in a
    /// room: once to decide whether arriving events wait (#625), and once
    /// each time the queue is pumped with an untranscribed note at its head.
    async fn queue_reads(&self) -> i32 {
        let mailbox = &self.contexts.registry.mailbox;
        mailbox.deferred_exceeds_runs().await
    }

    /// The IDs of what waits in [`ROOM`], the head first.
    async fn queued(&self) -> (Option<String>, std::collections::HashSet<String>) {
        let mailbox = &self.contexts.registry.mailbox;
        let head = mailbox.deferred_head(ROOM).await.expect("queue head");
        let all = mailbox.deferred_event_ids(ROOM).await.expect("queue");
        (head.map(|head| head.event_id), all)
    }

    /// Where a restart would resume routing [`ROOM`].
    async fn position(&self) -> Option<String> {
        let mailbox = &self.contexts.registry.mailbox;
        mailbox.routing_position(ROOM).await.expect("position")
    }

    /// Offer a message arriving in [`ROOM`] to the queue, as routing does for
    /// each event of a sync response. `waiting` is what that pass knows so
    /// far. `false` leaves the event with the caller, who routes it.
    async fn defer(&mut self, event_id: &str, waiting: &mut Option<bool>) -> bool {
        let room_id = RoomId::parse(ROOM).expect("room ID");
        let room = self.client.get_room(&room_id).expect("room");
        let event = human(event_id, None, "offered").to_string();
        let raw = Raw::from_json_string(event).expect("event");
        let deferred = &mut self.rooms.deferred;
        deferred
            .defer(&room, &self.contexts, &raw, true, waiting)
            .await
    }
}

fn ids(expected: &[&str]) -> std::collections::HashSet<String> {
    expected.iter().map(|id| (*id).to_owned()).collect()
}

/// Make every read of, and write to, the voice queue fail until the returned
/// guard is dropped. The queued events are kept.
struct QueueFault(rusqlite::Connection);

impl QueueFault {
    fn inject(dir: &Path) -> Self {
        let db = rusqlite::Connection::open(dir.join("mailbox.sqlite3")).expect("mailbox");
        db.execute_batch("ALTER TABLE deferred RENAME TO deferred_out_of_reach")
            .expect("hide the queue");
        QueueFault(db)
    }
}

impl Drop for QueueFault {
    fn drop(&mut self) {
        self.0
            .execute_batch("ALTER TABLE deferred_out_of_reach RENAME TO deferred")
            .expect("restore the queue");
    }
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(id, body)| ((*id).to_owned(), (*body).to_owned()))
        .collect()
}

/// A daemon that has caught up with a room holding one old message.
async fn voice_daemon(name: &str) -> (Homeserver, Gate, Daemon) {
    let hs = Homeserver::start().await;
    let gate = Gate::new(name);
    hs.post(human("$old", None, "before startup"));
    let daemon = Daemon::start_voice(&hs, &gate, None).await;
    (hs, gate, daemon)
}

#[tokio::test]
async fn a_note_holds_up_its_own_room_only() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-other-rooms").await;
    let audio = note("$note");
    hs.post_with(audio.clone(), human("$there", None, "same response"));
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
    daemon.assert_note_attachment(&audio, "voice.ogg").await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$note", HEARD), ("$after", "after"), ("$later", "later")])
    );
    gate.finish(daemon);
}

/// #678: a `read` that meets a note while it is being transcribed queues it
/// for the backfill, and the worker waits for the live note. That is the same
/// note, so once it is delivered the job ends there: the audio is not
/// downloaded or transcribed a second time, and history keeps the body the
/// mailbox got. The job is run as `run_backfill` runs it.
#[tokio::test]
async fn a_read_during_a_live_transcription_does_not_transcribe_the_note_again() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-read-live").await;
    let audio = note("$note");
    hs.post(audio.clone());
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());

    // The transcriber is running. A `read` of the room gets the file name
    // and queues the note, and the worker takes the job.
    let voice = daemon.contexts.transcriber.clone().unwrap();
    let row = read_one(&daemon, &audio).await;
    assert_eq!(row["envelope"]["body"], "voice.ogg");
    let queue = daemon.backfill.as_mut().unwrap();
    let job = queue.try_recv().expect("the read queued the note");
    let worker = {
        let (voice, client) = (voice.clone(), daemon.client.clone());
        tokio::spawn(async move {
            voice
                .backfill_one(job, |content| fetch_audio(client, content))
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        while voice.transcriber().backfill_runs() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker never got to waiting for the live note");
    assert!(!worker.is_finished(), "the job ran beside the live note");

    gate.release();
    daemon.sync_until_mail(1).await;
    assert_eq!(daemon.bodies().await, pairs(&[("$note", HEARD)]));
    // The sync loop lets the backfill go once the note has been delivered.
    tokio::select! {
        result = resilient_sync(&daemon.client, &daemon.contexts, &mut daemon.rooms) => {
            panic!("the sync loop exited: {result:?}")
        }
        done = tokio::time::timeout(Duration::from_secs(30), worker) => {
            done.expect("the backfill job never ended").expect("the backfill job");
        }
    }

    assert_eq!(
        hs.log.lock().unwrap().downloads,
        1,
        "the note was downloaded again"
    );
    assert_eq!(voice.stored("$note").await.as_deref(), Some(HEARD));
    let row = read_one(&daemon, &audio).await;
    assert_eq!(row["envelope"]["body"], HEARD);
    assert_eq!(row["attachment"]["name"], "voice.ogg");
    let queue = daemon.backfill.as_mut().unwrap();
    assert!(queue.try_recv().is_err(), "a delivered note was queued again");
    gate.finish(daemon);
}

/// The wait after a failed sync is far longer than the test, so the note can
/// only arrive during it.
#[tokio::test]
async fn a_note_that_finishes_during_a_backoff_is_delivered_before_it_ends() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-backoff").await;
    hs.post(note("$note"));
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());

    gate.release();
    let arrived = daemon.mail_arrives(1);
    let wait = Duration::from_secs(3600);
    tokio::select! {
        () = back_off(&daemon.client, &daemon.contexts, &mut daemon.rooms, wait) => {
            panic!("the wait ended")
        }
        () = arrived => {}
    }
    assert_eq!(daemon.bodies().await, pairs(&[("$note", HEARD)]));
    gate.finish(daemon);
}

#[tokio::test]
async fn waiting_events_survive_a_stop_and_do_not_delay_the_next_start() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-restart").await;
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
    let mut daemon = Daemon::start_voice(&hs, &gate, None).await;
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
    gate.finish(daemon);
}

/// #442: the thread replay at a restart stops before what is still queued,
/// so a handoff waiting there cannot claim the reply queued ahead of it.
#[tokio::test]
async fn a_queued_handoff_does_not_redirect_the_reply_queued_before_it() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-replay").await;
    hs.post(human("$root", None, "@reviewer_agent please review"));
    daemon.sync_until_caught_up(&hs).await;
    hs.post(note("$note"));
    hs.post(human("$first", Some("$root"), "one more thing"));
    hs.post(human("$handoff", Some("$root"), "@writer_agent your turn"));
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());
    drop(daemon);
    gate.idle().await;

    hs.post(human("$second", Some("$root"), "go ahead"));
    let mut daemon = Daemon::start_voice(&hs, &gate, None).await;
    gate.release();
    daemon.sync_until_mail(3).await;
    assert_eq!(
        event_ids(&daemon.check("reviewer_agent").await),
        ["$root", "$note", "$first"]
    );
    assert_eq!(
        event_ids(&daemon.check("writer_agent").await),
        ["$note", "$handoff", "$second"]
    );
    gate.finish(daemon);
}

/// #462: what waits is decided by the durable queue, not by this run's
/// settings. A daemon restarted with transcription turned off still delivers
/// what the previous run left waiting before anything newer.
///
/// #625: the queue is read once for a room's events in a sync response, not
/// once per event. The note arrives part way through one, after that read
/// found nothing waiting, and what follows it still waits behind it.
#[tokio::test]
async fn a_restart_without_transcription_delivers_the_queue_before_new_mail() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-disabled").await;
    hs.post(human("$one", None, "one"));
    hs.post(human("$two", None, "two"));
    let audio = note("$note");
    hs.post(audio.clone());
    hs.post(human("$behind", None, "behind"));
    hs.post(human("$last", None, "last"));
    let reads = daemon.queue_reads().await;
    daemon.sync_until_caught_up(&hs).await;
    // One read for the five arrivals, and the pump's one of the depth behind
    // the note it then starts on.
    assert_eq!(daemon.queue_reads().await - reads, 2);
    // What arrived ahead of the note did not wait for it.
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$one", "one"), ("$two", "two")])
    );
    // The rest is held durably, so the position has passed all of it.
    assert_eq!(
        daemon.queued().await,
        (
            Some("$note".to_owned()),
            ids(&["$note", "$behind", "$last"])
        )
    );
    assert_eq!(daemon.position().await.as_deref(), Some("$last"));
    drop(daemon);
    gate.idle().await;

    hs.post(human("$down", None, "while down"));
    hs.post(human("$down2", None, "still down"));
    // No transcriber this time, and the gate stays shut.
    let mut daemon = Daemon::start(&hs, gate.dir()).await;
    // The first event found the queue; the second did not have to ask.
    assert_eq!(daemon.queue_reads().await, 1);
    daemon.assert_note_attachment(&audio, "voice.ogg").await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[
            ("$note", "voice.ogg"),
            ("$behind", "behind"),
            ("$last", "last"),
            ("$down", "while down"),
            ("$down2", "still down"),
        ])
    );
    assert_eq!(daemon.queued().await, (None, ids(&[])));
    assert_eq!(daemon.position().await.as_deref(), Some("$down2"));
    // #738: with no feed and no transcript to post, nothing it routed from
    // the queue had to ask whether it had been redacted or edited.
    assert_eq!(daemon.superseded_reads(), 0);
    // Nothing is left waiting, so the room is back to routing on arrival.
    hs.post(human("$up", None, "up again"));
    hs.post(human("$up2", None, "and again"));
    daemon.sync_until_caught_up(&hs).await;
    assert_eq!(daemon.queue_reads().await, 2);
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$up", "up again"), ("$up2", "and again")])
    );
    assert_eq!(daemon.position().await.as_deref(), Some("$up2"));
    gate.finish(daemon);
}

/// #625: a read of the queue that fails is not an answer. The event is routed
/// now, as before, and the next one in the same response asks again.
#[tokio::test]
async fn a_failed_queue_read_is_retried_for_the_next_event() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-read-retry").await;
    hs.post(note("$note"));
    daemon.sync_until_caught_up(&hs).await;
    assert_eq!(daemon.queued().await.1, ids(&["$note"]));

    let mut waiting = None;
    let fault = QueueFault::inject(gate.dir());
    assert!(!daemon.defer("$unread", &mut waiting).await);
    assert_eq!(waiting, None);
    drop(fault);
    // Read this time: the note is found, and this and the next wait for it.
    assert!(daemon.defer("$found", &mut waiting).await);
    assert_eq!(waiting, Some(true));
    let reads = daemon.queue_reads().await;
    assert!(daemon.defer("$next", &mut waiting).await);
    assert_eq!(daemon.queue_reads().await, reads);

    // A write the database refuses leaves the queue unknown again.
    let fault = QueueFault::inject(gate.dir());
    assert!(!daemon.defer("$refused", &mut waiting).await);
    assert_eq!(waiting, None);
    drop(fault);
    assert!(daemon.defer("$tail", &mut waiting).await);
    assert_eq!(waiting, Some(true));

    gate.release();
    daemon.sync_until_mail(4).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[
            ("$note", HEARD),
            ("$found", "offered"),
            ("$next", "offered"),
            ("$tail", "offered"),
        ])
    );
    gate.finish(daemon);
}

/// #625: with nothing waiting and transcription off, no event can start a
/// queue, so one read lets the rest of a room's events through. A failed
/// read is retried here too, and each room is asked about itself.
#[tokio::test]
async fn an_empty_queue_is_read_once_for_each_room_in_a_sync_response() {
    let hs = Homeserver::start().await;
    let dir = test_support::tempdir("safehoused-voice-empty-queue");
    hs.post(human("$old", None, "before startup"));
    let mut daemon = Daemon::start(&hs, &dir).await;
    let reads = daemon.queue_reads().await;
    hs.post_with(human("$a", None, "a"), human("$there", None, "elsewhere"));
    hs.post(human("$b", None, "b"));
    hs.post(human("$c", None, "c"));
    daemon.sync_until_caught_up(&hs).await;
    // One for the three events of this room, and one for the other room's.
    assert_eq!(daemon.queue_reads().await - reads, 2);
    let there = ("$there", "elsewhere");
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$a", "a"), ("$b", "b"), ("$c", "c"), there])
    );

    let mut waiting = None;
    let fault = QueueFault::inject(&dir);
    assert!(!daemon.defer("$unread", &mut waiting).await);
    assert_eq!(waiting, None);
    drop(fault);
    assert!(!daemon.defer("$read", &mut waiting).await);
    assert_eq!(waiting, Some(false));
    // Known to be empty: not asked again.
    let reads = daemon.queue_reads().await;
    assert!(!daemon.defer("$known", &mut waiting).await);
    assert_eq!(waiting, Some(false));
    assert_eq!(daemon.queue_reads().await, reads);
    drop(daemon);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn a_note_in_the_warm_boot_catch_up_does_not_delay_the_start() {
    let (hs, gate, daemon) = voice_daemon("safehoused-voice-catch-up").await;
    drop(daemon);

    hs.post_with(note("$note"), human("$there", None, "elsewhere"));
    hs.post(human("$after", None, "after"));
    // The gate is shut, and the RPC server starts once this returns.
    let mut daemon = Daemon::start_voice(&hs, &gate, None).await;
    assert_eq!(daemon.bodies().await, pairs(&[("$there", "elsewhere")]));

    gate.release();
    daemon.sync_until_mail(2).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$note", HEARD), ("$after", "after")])
    );
    gate.finish(daemon);
}

/// Stopped with a queued event filed but still queued: not filed again, even
/// once it has been consumed and the room's position has moved on.
#[tokio::test]
async fn a_stop_while_the_queue_drains_files_nothing_twice() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-drain-stop").await;
    hs.post(note("$note"));
    hs.post(human("$stop", None, "@nobody hi"));
    hs.post(human("$tail", None, "tail"));
    daemon.sync_until_caught_up(&hs).await;
    // The transcript notice goes through; the ack of `$stop` does not.
    daemon.contexts.unknown_persona_ack = true;
    hs.log.lock().unwrap().stall_send_containing = Some("@nobody".to_owned());
    gate.release();
    daemon.sync_until_stalled(&hs).await;
    let first = daemon.check("writer_agent").await;
    assert_eq!(first.len(), 2);
    drop(daemon);

    hs.post(human("$new", None, "new"));
    let mut daemon = Daemon::start_voice(&hs, &gate, None).await;
    daemon.sync_until_mail(2).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$tail", "tail"), ("$new", "new")])
    );
    gate.finish(daemon);
}

#[tokio::test]
async fn a_late_key_message_behind_a_note_survives_a_stop() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-late-key").await;
    let key = gate.dir().join("key");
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
    let mut daemon = Daemon::start_voice(&hs, &gate, None).await;
    daemon.sync_until_mail(3).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$note", HEARD), ("$next", "next"), ("$late", "secret")])
    );
    gate.finish(daemon);
}

#[tokio::test]
async fn a_full_queue_delivers_the_note_untranscribed() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-bound").await;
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
    gate.finish(daemon);
}

/// A worker cancelled while the daemon keeps running: its task fails to join,
/// and the fallback is built from the note the pump reads at the queue head,
/// with the edit's file name and its duration. Not stored, so a later `read`
/// backfills it, and not posted to the room.
#[tokio::test]
async fn a_cancelled_worker_delivers_the_edited_note_with_its_corrected_filename() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-cancelled").await;
    let mut edit = note("$edit");
    edit["content"]["m.relates_to"] = json!({"rel_type": "m.replace", "event_id": "$old"});
    edit["content"]["m.new_content"] = json!({
        "msgtype": "m.audio", "body": "corrected.ogg", "url": "mxc://example.org/a"
    });
    edit["content"]["info"] = json!({"duration": 41_500});
    hs.post(edit);
    hs.post(human("$after", None, "after"));
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());
    assert_eq!(
        daemon.queued().await,
        (
            Some("$edit".to_owned()),
            ids(&["$edit", "$after"])
        )
    );
    tokio::time::timeout(Duration::from_secs(30), async {
        while !gate.dir().join("running").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the transcriber never got going");

    // Stopped as a shutdown stops it, but the sync loop goes on to deliver.
    daemon.rooms.deferred.stopper().stop();
    daemon.sync_until_mail(2).await;
    let bodies = daemon.bodies().await;
    assert_eq!(bodies[1..], pairs(&[("$after", "after")]));
    assert_eq!(bodies[0].0, "$edit");
    let fallback = &bodies[0].1;
    assert!(
        fallback.starts_with("🎙 (audio, 0:42 — transcription failed: task "),
        "{fallback}"
    );
    assert!(fallback.ends_with(" was cancelled) corrected.ogg"), "{fallback}");
    assert_eq!(daemon.queued().await, (None, ids(&[])));
    let voice = daemon.contexts.transcriber.as_ref().unwrap();
    assert!(voice.stored("$edit").await.is_none(), "a cancelled note was stored");
    assert_eq!(hs.log.lock().unwrap().sends, 0, "the fallback was posted as a notice");
    gate.finish(daemon);
}

#[tokio::test]
async fn notes_waiting_in_two_rooms_are_both_transcribed() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-two-rooms").await;
    hs.post_with(note("$one"), note("$two"));
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());
    gate.release();
    daemon.sync_until_mail(2).await;
    let mut bodies = daemon.bodies().await;
    bodies.sort();
    assert_eq!(bodies, pairs(&[("$one", HEARD), ("$two", HEARD)]));
    gate.finish(daemon);
}

#[tokio::test]
async fn a_note_with_a_malformed_mention_is_transcribed_and_delivered() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-mention").await;
    let mut audio = note("$note");
    audio["content"]["m.mentions"] = json!({"user_ids": ["robb"]});
    hs.post(audio);
    gate.release();
    daemon.sync_until_mail(1).await;
    assert_eq!(daemon.bodies().await, pairs(&[("$note", HEARD)]));
    gate.finish(daemon);
}

#[tokio::test]
async fn queued_audio_keeps_the_edit_and_rechecks_for_stored_transcripts() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-edit").await;
    let mut edit = note("$edit");
    edit["content"]["m.relates_to"] = json!({"rel_type": "m.replace", "event_id": "$old"});
    edit["content"]["m.new_content"] = json!({
        "msgtype": "m.audio", "body": "corrected.ogg", "url": "mxc://example.org/a"
    });
    // The worker reports the filename it received when the file is too large.
    edit["content"]["info"] = json!({"size": transcribe::DEFAULT_MAX_BYTES + 1});
    hs.post(edit.clone());
    let audio = note("$saved");
    hs.post(audio.clone());
    hs.post(human("$after", None, "after"));

    // Stop between routing the response and pumping the queue.
    let response = daemon
        .client
        .sync_once(SyncSettings::default())
        .await
        .expect("sync");
    route_response(
        &daemon.client,
        &daemon.contexts,
        response,
        &mut daemon.rooms,
        Pass::Live,
    )
    .await;
    let mailbox = &daemon.contexts.registry.mailbox;
    let head = mailbox.deferred_head(ROOM).await.unwrap().unwrap();
    assert_eq!(head.event, edit.to_string());
    assert!(mailbox.deferred_targets(ROOM, "$old").await.unwrap());
    assert!(daemon.bodies().await.is_empty());

    // A backfill completed while the second note waited. The gate stays shut.
    let voice = daemon.contexts.transcriber.as_ref().unwrap();
    let saved = Transcription::Transcribed {
        body: "🎙 (audio) already done".into(),
        transcript: "already done".into(),
    };
    assert!(voice.persist("$saved", &saved).await);
    daemon.sync_until_mail(3).await;
    daemon.assert_note_attachment(&edit, "corrected.ogg").await;
    daemon.assert_note_attachment(&audio, "voice.ogg").await;
    let bodies = daemon.bodies().await;
    assert_eq!(bodies[0].0, "$edit");
    assert!(bodies[0].1.ends_with(") corrected.ogg"), "{bodies:?}");
    assert_eq!(
        bodies[1..],
        pairs(&[("$saved", saved.body()), ("$after", "after")])
    );
    assert_eq!(hs.log.lock().unwrap().sends, 0);
    gate.finish(daemon);
}

/// An edited note at the size cap is downloaded, where one over it (above)
/// is not. The download uses the outer audio source.
#[tokio::test]
async fn an_edited_note_within_the_size_cap_is_transcribed_in_order() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-edit-heard").await;
    let mut edit = note("$edit");
    edit["content"]["m.relates_to"] = json!({"rel_type": "m.replace", "event_id": "$old"});
    edit["content"]["m.new_content"] = json!({
        "msgtype": "m.audio", "body": "corrected.ogg", "url": "mxc://example.org/a"
    });
    edit["content"]["info"] = json!({"size": transcribe::DEFAULT_MAX_BYTES});
    hs.post(edit);
    hs.post(human("$after", None, "after"));
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());

    gate.release();
    daemon.sync_until_mail(2).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$edit", HEARD), ("$after", "after")])
    );
    gate.finish(daemon);
}

/// #707: the duration cap is exact for a note that waits in the queue. One
/// 250 ms over it reads 10:00 like one exactly at it, but is delivered as its
/// file name and the reason, with no download, no transcriber run and no post
/// to the room. The command here has no placeholder to trim with.
#[tokio::test]
async fn a_queued_note_just_over_the_duration_cap_is_not_downloaded() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-over-cap").await;
    let mut over = note("$over");
    over["content"]["info"] = json!({"duration": 600_250});
    hs.post(over.clone());
    // The gate stays shut: a transcriber run would hold the note here.
    daemon.sync_until_mail(1).await;
    let skipped = "🎙 (audio, 10:00 — not transcribed: 10:00.250 is longer than the 10:00 \
                   transcribe.max_seconds cap, and transcribe.command has no \
                   {max_seconds}/{max_millis} placeholder to trim with) voice.ogg";
    // History reuses the final skip and keeps the original attachment name.
    daemon.assert_note_attachment(&over, "voice.ogg").await;
    assert_eq!(daemon.bodies().await, pairs(&[("$over", skipped)]));
    let queue = daemon.backfill.as_mut().unwrap();
    assert!(queue.try_recv().is_err(), "a skipped note was queued again");
    {
        let log = hs.log.lock().unwrap();
        assert_eq!((log.downloads, log.sends), (0, 0));
    }

    let mut at = note("$at");
    at["content"]["info"] = json!({"duration": 600_000});
    hs.post(at);
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());
    gate.release();
    daemon.sync_until_mail(1).await;
    assert_eq!(
        daemon.bodies().await,
        pairs(&[("$at", "🎙 (audio, 10:00) words")])
    );
    assert_eq!(hs.log.lock().unwrap().downloads, 1);
    gate.finish(daemon);
}

#[tokio::test]
async fn an_edit_and_a_redaction_of_a_waiting_note_follow_it() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-redacted").await;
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
    gate.finish(daemon);
}

/// #738: a note and the 99 texts that arrive behind it, with no public feed.
/// Whether a redaction or an edit waits behind an event matters only to the
/// transcript notice, so the queue is asked once, for the note, when notices
/// are on, and not at all when they are off. The pump used to ask for each
/// of the 100. All of them still arrive, in order.
async fn a_note_and_99_texts_drain(post_transcript: bool) {
    let hs = Homeserver::start().await;
    let name = "safehoused-voice-lookups";
    let gate = if post_transcript {
        Gate::new(name)
    } else {
        Gate::without_notices(name)
    };
    hs.post(human("$old", None, "before startup"));
    let mut daemon = Daemon::start_voice(&hs, &gate, None).await;

    let mut expected = pairs(&[("$note", HEARD)]);
    expected.extend((1..=99).map(|n| (format!("$text{n}"), format!("text {n}"))));
    hs.post(note("$note"));
    for (id, body) in &expected[1..] {
        hs.post(human(id, None, body));
    }
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());
    assert_eq!(daemon.queued().await.1.len(), 100);

    gate.release();
    daemon.sync_until_drained().await;
    assert_eq!(daemon.all_bodies().await, expected);
    let notices = usize::from(post_transcript);
    assert_eq!(daemon.superseded_reads(), notices);
    assert_eq!(hs.log.lock().unwrap().sends, notices);
    gate.finish(daemon);
}

#[tokio::test]
async fn a_queue_drained_without_a_feed_or_notices_never_asks_what_was_taken_back() {
    a_note_and_99_texts_drain(false).await;
}

#[tokio::test]
async fn a_queue_drained_without_a_feed_asks_once_for_the_note_whose_transcript_it_posts() {
    a_note_and_99_texts_drain(true).await;
}

/// #738: with a public feed and transcript notices both on, what was redacted
/// or edited while it waited stays out of both, on the one answer read for
/// it. What nobody touched goes to the feed, and all of it reaches the
/// mailbox, in order.
#[tokio::test]
async fn what_was_taken_back_while_waiting_reaches_neither_the_feed_nor_the_room() {
    let hs = Homeserver::start().await;
    let gate = Gate::new("safehoused-voice-superseded");
    let egress = delay_buffer(gate.dir(), "egress.sqlite3", ROOM);
    hs.post(human("$old", None, "before startup"));
    let mut daemon = Daemon::start_voice(&hs, &gate, Some(egress)).await;
    // Routed as it arrives: nothing can be waiting behind it to ask about.
    hs.post(public_completion("$direct"));
    daemon.sync_until_caught_up(&hs).await;
    assert_eq!(event_ids(&daemon.check("writer_agent").await), ["$direct"]);
    assert_eq!(feed_queue(gate.dir()), ["$direct"]);
    assert_eq!(daemon.superseded_reads(), 0);

    hs.post(note("$note"));
    for id in ["$kept", "$edited", "$redacted"] {
        hs.post(public_completion(id));
    }
    let mut edit = human("$edit", None, "* not done");
    edit["content"]["m.new_content"] = json!({"msgtype": "m.text", "body": "not done"});
    edit["content"]["m.relates_to"] = json!({"rel_type": "m.replace", "event_id": "$edited"});
    hs.post(edit);
    hs.post(redaction("$redaction", "$redacted"));
    hs.post(redaction("$unsaid", "$note"));
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());
    assert_eq!(daemon.superseded_reads(), 0);

    gate.release();
    daemon.sync_until_drained().await;
    let mail = daemon.check("writer_agent").await;
    assert_eq!(
        event_ids(&mail),
        ["$note", "$kept", "$edited", "$redacted", "$edit", "$redaction", "$unsaid"]
    );
    assert_eq!(mail[0].2, HEARD);
    // The transcript of the note that was taken back is not posted.
    assert_eq!(hs.log.lock().unwrap().sends, 0);
    // Neither completion that was taken back ever entered the feed's queue.
    assert_eq!(feed_queue(gate.dir()), ["$direct", "$kept"]);
    // One read for each message routed from the queue: the note, the three
    // completions and the edit. A redaction is not one.
    assert_eq!(daemon.superseded_reads(), 5);
    gate.finish(daemon);
}

/// A peer daemon's edit of its own completion. Like every daemon message it
/// carries an envelope, at the top level where the daemon reads it.
fn enveloped_edit(event_id: &str, target: &str, to: &str, body: &str) -> Value {
    let mut event = handoff(event_id, to, body);
    event["content"]["body"] = json!(format!("* {body}"));
    event["content"]["m.new_content"] = json!({"msgtype": "m.text", "body": body});
    event["content"]["m.relates_to"] = json!({"rel_type": "m.replace", "event_id": target});
    event
}

/// #846: an edit that carries an envelope is an edit to the feed either way
/// it arrives, and what its envelope says to the agents. Of two pending
/// completions only the one it does not replace publishes: routed as it
/// arrives, and waiting behind a note with its retraction already done and
/// its place in the queue taken against its source. Its body and recipient
/// reach the mailbox both times.
async fn an_enveloped_edit_retracts_its_source(behind_a_note: bool) {
    let hs = Homeserver::start().await;
    let gate = Gate::new("safehoused-voice-enveloped-edit");
    let egress = delay_buffer(gate.dir(), "egress.sqlite3", ROOM);
    hs.post(human("$old", None, "before startup"));
    let mut daemon = Daemon::start_voice(&hs, &gate, Some(egress)).await;
    for id in ["$kept", "$edited"] {
        hs.post(public_completion(id));
    }
    if behind_a_note {
        hs.post(note("$note"));
    }
    hs.post(enveloped_edit(
        "$edit",
        "$edited",
        "writer_agent",
        "not done after all",
    ));
    daemon.sync_until_caught_up(&hs).await;

    let feed = daemon.contexts.egress.as_ref().unwrap();
    if behind_a_note {
        // The edit waits behind the note, queued against its source, and
        // has retracted it already.
        assert_eq!(
            daemon.queued().await,
            (
                Some("$note".to_owned()),
                ids(&["$note", "$edit"])
            )
        );
        let mailbox = &daemon.contexts.registry.mailbox;
        assert!(mailbox.deferred_targets(ROOM, "$edited").await.unwrap());
        assert!(!mailbox.deferred_targets(ROOM, "$kept").await.unwrap());
    }
    // Either way, only the completion it does not replace would publish.
    let published = feed.publish_due(i64::MAX).await.unwrap();
    assert_eq!(published.len(), 1, "{published:?}");
    assert_eq!(published[0].event_id, "$kept");
    assert_eq!(feed_queue(gate.dir()), ["$kept", "$edited"]);

    let mut expected = vec![
        mail("$kept", "*", "done"),
        mail("$edited", "*", "done"),
    ];
    if behind_a_note {
        gate.release();
        daemon.sync_until_drained().await;
        expected.push(mail("$note", "*", HEARD));
    }
    expected.push(mail("$edit", "writer_agent", "not done after all"));
    assert_eq!(daemon.check("writer_agent").await, expected);
    let heard_by_the_reviewer: &[&str] = if behind_a_note {
        &["$kept", "$edited", "$note"]
    } else {
        &["$kept", "$edited"]
    };
    assert_eq!(
        event_ids(&daemon.check("reviewer_agent").await),
        heard_by_the_reviewer
    );
    gate.finish(daemon);
}

#[tokio::test]
async fn an_enveloped_edit_routed_as_it_arrives_retracts_its_source() {
    an_enveloped_edit_retracts_its_source(false).await;
}

#[tokio::test]
async fn an_enveloped_edit_waiting_behind_a_note_retracts_its_source() {
    an_enveloped_edit_retracts_its_source(true).await;
}

#[tokio::test]
async fn leaving_and_rejoining_keep_what_was_waiting_in_order() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-leave").await;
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
    gate.finish(daemon);
}

#[tokio::test]
async fn an_absence_within_a_response_keeps_its_bounds_while_waiting() {
    let (hs, gate, mut daemon) = voice_daemon("safehoused-voice-absence").await;
    hs.post(note("$note"));
    daemon.sync_until_caught_up(&hs).await;
    for event in absence_within_a_response() {
        hs.post(event);
    }
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());

    gate.release();
    let mut expected = vec![("$note", HEARD)];
    expected.extend(MAIL_AROUND_AN_ABSENCE);
    // The last of the writer's mail is also the last event waiting.
    daemon.sync_until_mail(expected.len()).await;
    assert_eq!(daemon.bodies().await, pairs(&expected));
    assert_eq!(
        daemon.check("reviewer_agent").await,
        [
            mail("$note", "*", HEARD),
            mail("$reply", "reviewer_agent", "any news"),
        ]
    );
    gate.finish(daemon);
}

#[tokio::test]
async fn a_redaction_behind_a_note_retracts_egress_at_once() {
    let hs = Homeserver::start().await;
    let gate = Gate::new("safehoused-voice-egress");
    let egress = pending_completions(gate.dir(), "egress.sqlite3").await;
    hs.post(human("$old", None, "before startup"));
    let mut daemon = Daemon::start_voice(&hs, &gate, Some(egress)).await;
    for id in ["$top", "$nested"] {
        hs.post(encrypted(&human(id, None, "waiting"), &gate.dir().join(id)));
    }
    daemon.sync_until_caught_up(&hs).await;
    assert_eq!(daemon.waiting(), 2);

    hs.post(note("$note"));
    hs.post(conflicting_redaction());
    daemon.sync_until_caught_up(&hs).await;
    assert!(daemon.bodies().await.is_empty());
    assert_only_top_level_target_remains(&daemon).await;

    gate.release();
    daemon.sync_until_mail(2).await;
    let mail = daemon.check("writer_agent").await;
    assert_eq!(event_ids(&mail), ["$note", "$redaction"]);
    assert_eq!(mail[0].2, HEARD);
    assert_eq!(mail[1].3.as_deref(), Some("$nested"));
    gate.finish(daemon);
}

#[tokio::test]
async fn a_redaction_behind_a_note_retracts_a_room_taken_off_the_list() {
    let hs = Homeserver::start().await;
    let gate = Gate::new("safehoused-voice-egress-unlisted");
    // #535: queued while the room was listed, then the restart that applies
    // a list without it. The rows are still there and would still publish.
    drop(pending_completions(gate.dir(), "egress.sqlite3").await);
    let egress = delay_buffer(gate.dir(), "egress.sqlite3", OTHER_ROOM);
    hs.post(human("$old", None, "before startup"));
    let mut daemon = Daemon::start_voice(&hs, &gate, Some(egress)).await;

    hs.post(note("$note"));
    hs.post(redaction("$redaction", "$nested"));
    daemon.sync_until_caught_up(&hs).await;
    // The redaction is still waiting behind the note; its retraction is not.
    assert!(daemon.bodies().await.is_empty());
    let egress = daemon.contexts.egress.as_ref().unwrap();
    let published = egress.publish_due(i64::MAX).await.unwrap();
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].event_id, "$top");
    gate.finish(daemon);
}

/// #688: a directory name the shell would split at the space and unbalance
/// at the quote, so these hold whatever `TMPDIR` is.
const SPLIT_AND_QUOTED: &str = "safehoused-voice gate's";

/// `gate`'s transcriber as the daemon starts it, with no audio to read.
fn transcriber(gate: &Gate) -> tokio::process::Child {
    let command = gate.config().command;
    tokio::process::Command::new(&command[0])
        .args(&command[1..])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("start the transcriber")
}

/// Wait for a transcriber nobody has released to leave `marker` in the
/// gate's directory, then see that it is still there some turns of its wait
/// loop later.
async fn holds(gate: &Gate, child: &mut tokio::process::Child, marker: &str) {
    let marker = gate.dir().join(marker);
    tokio::time::timeout(Duration::from_secs(30), async {
        while !marker.exists() {
            if let Some(status) = child.try_wait().expect("try_wait") {
                panic!("the transcriber left unreleased, before {marker:?}: {status}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the transcriber never got going");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let left = child.try_wait().expect("try_wait");
    assert!(left.is_none(), "the transcriber left unreleased: {left:?}");
}

/// The exit code and the transcript of a transcriber on its way out.
async fn outcome(child: tokio::process::Child) -> (Option<i32>, String) {
    let output = tokio::time::timeout(Duration::from_secs(30), child.wait_with_output())
        .await
        .expect("the transcriber never left")
        .expect("wait");
    let transcript = String::from_utf8(output.stdout).expect("a UTF-8 transcript");
    (output.status.code(), transcript)
}

#[tokio::test]
async fn the_gate_stays_shut_until_released_in_a_directory_the_shell_would_split() {
    let gate = Gate::new(SPLIT_AND_QUOTED);
    let mut child = transcriber(&gate);
    holds(&gate, &mut child, "running").await;

    gate.release();
    assert_eq!(outcome(child).await, (Some(0), "words\n".to_owned()));
    assert!(!gate.dir().join("running").exists(), "still marked running");
    assert!(!gate.overlapped(), "one transcriber is not an overlap");
}

#[tokio::test]
async fn the_gate_sees_an_overlap_in_a_directory_the_shell_would_split() {
    let gate = Gate::new(SPLIT_AND_QUOTED);
    // Another transcriber is already at work.
    std::fs::create_dir(gate.dir().join("running")).expect("running");
    let mut child = transcriber(&gate);
    holds(&gate, &mut child, "overlap").await;
    assert!(gate.overlapped());

    gate.release();
    assert_eq!(outcome(child).await, (Some(0), "words\n".to_owned()));
}

/// What [`Gate::idle`] waits for when a daemon stops mid-note.
#[tokio::test]
async fn a_stopped_transcriber_clears_its_marker_in_a_directory_the_shell_would_split() {
    let gate = Gate::new(SPLIT_AND_QUOTED);
    let mut child = transcriber(&gate);
    holds(&gate, &mut child, "running").await;

    let pid = libc::pid_t::try_from(child.id().expect("a running transcriber")).expect("a pid");
    // SAFETY: `kill` takes plain integers; the target is this test's own
    // child, not yet reaped, so the id is still its own.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
    assert_eq!(outcome(child).await, (Some(1), String::new()));
    assert!(!gate.dir().join("running").exists(), "still marked running");
}
