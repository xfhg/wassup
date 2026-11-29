//! Archive writes that commit together (#839): tests that batching files
//! the same rows, and a benchmark of what a first sync writes.
//!
//! Run the encrypted WAL comparison with
//! `cargo test --lib history_write_bench -- --ignored --nocapture`.
//! The fixture uses temporary archives and synthetic messages.

use super::*;

const ME_IN_GROUPS: &str = "15550000000@s.whatsapp.net";

/// A deterministic stand-in for random bytes.
fn filler(seed: usize, len: usize) -> Vec<u8> {
    let mut state = seed as u64 ^ 0x9e37_79b9_7f4a_7c15;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

fn entry(
    chat: &str,
    n: usize,
    participant: Option<String>,
    from_me: bool,
    recipients: &[String],
) -> wa::HistorySyncMsg {
    let timestamp = 1_700_000_000 + n as u64 * 37;
    let message = {
        let mut proto = wa::Message::default();
        match n % 20 {
            // A photo with its preview, as most chats have now and then.
            0 | 1 => {
                proto.image_message = MessageField::some({
                    let mut image = wa::message::ImageMessage::default();
                    image.url = Some(format!("https://mmg.example.invalid/{n}"));
                    image.direct_path = Some(format!("/v/t62/{n}"));
                    image.mimetype = Some("image/jpeg".into());
                    image.media_key = Some(filler(n, 32));
                    image.file_sha256 = Some(filler(n + 1, 32));
                    image.file_enc_sha256 = Some(filler(n + 2, 32));
                    image.file_length = Some(180_000);
                    image.width = Some(1280);
                    image.height = Some(960);
                    image.jpeg_thumbnail = Some(filler(n + 3, 6_000));
                    image
                });
            }
            // A reply quoting an earlier message.
            2..=4 => {
                proto.extended_text_message = MessageField::some({
                    let mut text = wa::message::ExtendedTextMessage::default();
                    text.text = Some(format!("a reply number {n} with a few more words in it"));
                    text.context_info = MessageField::some({
                        let mut context = wa::ContextInfo::default();
                        context.stanza_id = Some(format!("M{}", n.saturating_sub(3)));
                        context.participant = Some(chat.to_owned());
                        context.quoted_message = MessageField::some({
                            let mut quoted = wa::Message::default();
                            quoted.conversation = Some("the message replied to".into());
                            quoted
                        });
                        context
                    });
                    text
                });
            }
            _ => {
                proto.conversation = Some(format!(
                    "synthetic message {n}: a line of ordinary chat text of ordinary length"
                ));
            }
        }
        proto
    };
    let mut proto = wa::HistorySyncMsg::default();
    proto.msg_order_id = Some(n as u64);
    proto.message = MessageField::some({
        let mut info = wa::WebMessageInfo::default();
        info.key = MessageField::some({
            let mut key = wa::MessageKey::default();
            key.remote_jid = Some(chat.into());
            key.from_me = Some(from_me);
            key.id = Some(format!("M{n}"));
            key.participant = participant;
            key
        });
        info.message = MessageField::some(message);
        info.message_timestamp = Some(timestamp);
        if !from_me {
            info.push_name = Some(format!("Person {}", n % 97));
        }
        info.status = Some(if from_me {
            wa::web_message_info::Status::READ
        } else {
            wa::web_message_info::Status::DELIVERY_ACK
        });
        info.user_receipt = recipients
            .iter()
            .map(|recipient| {
                let mut receipt = wa::UserReceipt::default();
                receipt.user_jid = recipient.clone();
                receipt.receipt_timestamp = Some(timestamp as i64 + 2);
                receipt.read_timestamp = Some(timestamp as i64 + 60);
                receipt
            })
            .collect();
        info
    });
    proto
}

/// A sync of `chats` chats holding `messages` messages between them, a
/// quarter of them groups, in chunks of `per_chunk` chats.
fn synthetic_history(chats: usize, messages: usize, per_chunk: usize) -> Vec<ParsedHistory> {
    // Some chats are busy and most are quiet, as on a real phone.
    let weights: Vec<usize> = (0..chats).map(|i| 1 + 40 / (1 + i % 50)).collect();
    let total: usize = weights.iter().sum();
    let mut n = 0;
    let mut parsed = Vec::new();
    for (i, weight) in weights.iter().enumerate() {
        let group = i % 4 == 0;
        let id = if group {
            format!("1203630{i:08}@g.us")
        } else {
            format!("4915{i:08}@s.whatsapp.net")
        };
        let members: Vec<String> = (0..if group { 25 } else { 0 })
            .map(|m| format!("4917{i:04}{m:04}@s.whatsapp.net"))
            .collect();
        let count = (messages * weight / total).max(1);
        let mut conversation = wa::Conversation::default();
        conversation.id = id.clone();
        conversation.name = Some(format!("Chat {i}"));
        conversation.messages = (0..count)
            .map(|k| {
                n += 1;
                let from_me = k % 3 == 0;
                let participant = (group && !from_me).then(|| members[k % members.len()].clone());
                let recipients: &[String] = if group && from_me { &members } else { &[] };
                entry(&id, n, participant, from_me, recipients)
            })
            .collect();
        // History lists newest first.
        conversation.messages.reverse();
        conversation.conversation_timestamp = Some(1_700_000_000 + n as u64 * 37);
        parsed.push(parse_conversation(conversation));
    }
    let mut chunks = Vec::new();
    let mut parsed = parsed.into_iter().peekable();
    while parsed.peek().is_some() {
        chunks.push(ParsedHistory {
            chats: parsed.by_ref().take(per_chunk).collect(),
            push_names: Vec::new(),
            lids: Vec::new(),
            stickers: Vec::new(),
        });
    }
    chunks
}

/// The phone's "delete for me" of `id`, as the runtime queues it.
pub(super) fn deletion(worker: &Worker, chat: &str, id: &str) -> RuntimeEvent {
    RuntimeEvent::MessageRemoval {
        generation: worker.privacy_generation,
        event: Arc::new(wa_events::Event::DeleteMessageForMeUpdate(
            wa_events::DeleteMessageForMeUpdate::builder()
                .chat_jid(chat.parse().unwrap())
                .message_id(id.to_owned())
                .from_me(false)
                .timestamp(std::time::SystemTime::now().into())
                .action(Box::default())
                .from_full_sync(true)
                .build(),
        )),
    }
}

/// A nonzero database size in a WAL frame header marks the end of a transaction.
fn wal_commits(path: &Path) -> u64 {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).unwrap();
    if file.metadata().unwrap().len() == 0 {
        return 0;
    }
    let mut header = [0; 32];
    file.read_exact(&mut header).unwrap();
    let page = u32::from_be_bytes(header[8..12].try_into().unwrap());
    let mut frame = [0; 24];
    let mut commits = 0;
    while file.read_exact(&mut frame).is_ok() {
        if frame[4..8] != [0; 4] {
            commits += 1;
        }
        file.seek(SeekFrom::Current(i64::from(page))).unwrap();
    }
    commits
}

/// WAL growth counts encrypted SQLite page writes, including repeated writes of one page.
/// Disabling automatic checkpoints makes the same measurement available on macOS and Linux.
#[test]
#[ignore = "a benchmark: run alone with --ignored --nocapture"]
fn history_write_bench() {
    for batch in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("archive.db");
        let wal = path.with_extension("db-wal");
        let (mut worker, events) = test_worker();
        worker.archive = Archive::open_encrypted_for_test(&path, &[7; 32]).unwrap();
        worker
            .archive
            .execute_for_tests("PRAGMA wal_autocheckpoint=0; PRAGMA wal_checkpoint(TRUNCATE)");
        let written = || std::fs::metadata(&wal).unwrap().len();
        for stage in ["history", "replay"] {
            let chunks = synthetic_history(50, 900, 10);
            let rows: usize = chunks
                .iter()
                .flat_map(|chunk| &chunk.chats)
                .map(|chat| chat.messages.len())
                .sum();
            let bytes = written();
            let commits = wal_commits(&wal);
            let start = Instant::now();
            for chunk in chunks {
                worker.file_history(chunk, true, batch).unwrap();
                while events.try_recv().is_ok() {}
            }
            assert_eq!(
                worker.archive.count_messages_for_test().unwrap() as usize,
                rows
            );
            println!(
                "{stage} batched={batch} rows={rows} elapsed={:?} committed_transactions={} WAL_bytes={}",
                start.elapsed(),
                wal_commits(&wal) - commits,
                written() - bytes
            );
        }
        let (sender, mut inbox) = mpsc::unbounded_channel();
        for i in 0..500 {
            sender
                .send(deletion(
                    &worker,
                    "491500000000@s.whatsapp.net",
                    &format!("GONE{i}"),
                ))
                .unwrap();
        }
        drop(sender);
        let bytes = written();
        let commits = wal_commits(&wal);
        let start = Instant::now();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                while let Some(event) = inbox.recv().await {
                    if batch {
                        worker.runtime_events(event, &mut inbox).await;
                    } else {
                        worker.runtime_event(event).await;
                    }
                    while events.try_recv().is_ok() {}
                }
            });
        println!(
            "deletions batched={batch} rows=500 elapsed={:?} committed_transactions={} WAL_bytes={}",
            start.elapsed(),
            wal_commits(&wal) - commits,
            written() - bytes
        );
    }
}

fn test_worker() -> (Worker, std::sync::mpsc::Receiver<Event>) {
    let (mut worker, events, _commands, _wa) = super::receipt_tests::worker();
    worker.me_pn = Some(ME_IN_GROUPS.to_owned());
    (worker, events)
}

/// A chunk committed at once files exactly the rows that committing each
/// write on its own did, a replay of it included.
#[test]
fn batched_history_files_what_unbatched_filing_did() {
    let (mut batched, _batched_events) = test_worker();
    let (mut unbatched, _unbatched_events) = test_worker();
    for _ in 0..2 {
        for chunk in synthetic_history(30, 900, 7) {
            batched.apply_history(chunk, true);
        }
        for chunk in synthetic_history(30, 900, 7) {
            unbatched.file_history(chunk, true, false).unwrap();
        }
    }
    assert!(
        !batched.archive.in_batch_for_test(),
        "every chunk committed"
    );
    let filed = crate::archive::tests::dump(&batched.archive);
    let expected: usize = synthetic_history(30, 900, 7)
        .iter()
        .flat_map(|chunk| &chunk.chats)
        .map(|chat| chat.messages.len())
        .sum();
    let messages = filed.iter().filter(|row| row.starts_with("messages:"));
    assert_eq!(messages.count(), expected);
    assert!(filed.iter().any(|row| row.starts_with("group_receipts:")));
    assert_eq!(filed, crate::archive::tests::dump(&unbatched.archive));
}

/// A bad row keeps its page eligible for retry. Other chats can finish.
#[test]
fn a_message_that_cannot_be_filed_leaves_the_rest_of_its_chunk() {
    let (mut worker, events) = test_worker();
    let page = || {
        let mut page = synthetic_history(3, 30, 3).pop().unwrap();
        for chat in &mut page.chats {
            chat.more_on_phone = Some(false);
        }
        page
    };
    let fixture = page();
    let total: usize = fixture.chats.iter().map(|chat| chat.messages.len()).sum();
    let bad = fixture.chats[0].id.clone();
    let good = fixture.chats[1].id.clone();
    // An old copy of M6 must not cause a queued read to be consumed when
    // storing its replacement fails. M5 has never been filed at all.
    let mut old = page();
    old.chats.truncate(1);
    old.chats[0].messages.retain(|row| row.id == "M6");
    assert_eq!(old.chats[0].messages.len(), 1);
    old.chats[0].more_on_phone = None;
    worker.apply_history(old, true);
    worker.archive.execute_for_tests(
        "CREATE TRIGGER reject_message BEFORE INSERT ON messages
        WHEN NEW.id IN ('M5', 'M6') BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;",
    );
    assert!(worker.file_history(fixture, true, true).is_none());
    worker.early.wait_read(&bad, "M6", true);
    let filed = worker.file_history(page(), true, false).unwrap();
    assert!(!filed.iter().any(|(chat, _, _)| chat == &bad));
    assert!(filed.iter().any(|(chat, _, _)| chat == &good));
    assert!(!worker.archive.history_start(&bad).unwrap());
    assert!(worker.archive.history_start(&good).unwrap());
    assert!(worker.early.has_pending_for(&bad));
    assert!(!worker.archive.in_batch_for_test());
    let stored = worker.archive.count_messages_for_test().unwrap() as usize;
    assert_eq!(stored, total - 1);
    assert!(
        events
            .try_iter()
            .any(|event| matches!(event, Event::Error(_)))
    );
    worker
        .archive
        .execute_for_tests("DROP TRIGGER reject_message");
    let filed = worker.file_history(page(), true, true).unwrap();
    assert!(
        filed
            .iter()
            .any(|(chat, _, more)| chat == &bad && *more == Some(false))
    );
    assert!(worker.archive.history_start(&bad).unwrap());
    assert!(!worker.early.has_pending_for(&bad));
    assert_eq!(
        worker.archive.count_messages_for_test().unwrap() as usize,
        total
    );
}

/// Events already queued commit together, up to the batch's limit; the
/// rest wait for the next turn of the loop.
#[tokio::test]
async fn queued_events_commit_together_up_to_the_batch_limit() {
    let (mut worker, _events) = test_worker();
    let chat = "491500000001@s.whatsapp.net";
    let (sender, mut waiting) = mpsc::unbounded_channel();
    let total = EVENT_BATCH + 10;
    for i in 0..total {
        sender
            .send(deletion(&worker, chat, &format!("GONE{i}")))
            .unwrap();
    }
    let first = waiting.recv().await.unwrap();
    worker.runtime_events(first, &mut waiting).await;
    assert!(!worker.archive.in_batch_for_test(), "the batch committed");
    let left = waiting.len();
    assert!(left >= 10, "a batch takes at most {EVENT_BATCH} events");
    for i in 0..total {
        assert_eq!(
            worker
                .archive
                .message_removed(chat, &format!("GONE{i}"))
                .unwrap(),
            i < total - left,
            "deletion {i}"
        );
    }
}

#[test]
fn a_failed_outer_commit_cannot_publish_history_events() {
    let (mut worker, events) = test_worker();
    worker.archive.execute_for_tests("PRAGMA foreign_keys=ON;
        CREATE TABLE parent_test (key INTEGER PRIMARY KEY);
        CREATE TABLE child_test (key INTEGER REFERENCES parent_test(key) DEFERRABLE INITIALLY DEFERRED);");
    assert!(worker.begin_write_batch());
    worker
        .archive
        .execute_for_tests("INSERT INTO child_test VALUES(1)");
    worker.emit(Event::Drafts(Vec::new()));
    assert!(events.try_recv().is_err());
    assert!(!worker.commit_write_batch());
    assert!(matches!(events.try_recv(), Ok(Event::Error(_))));
    assert!(events.try_recv().is_err());
    assert!(!worker.archive.in_batch_for_test());
}

#[test]
fn quit_waits_for_a_queued_draft_before_detaching_a_stalled_worker() {
    use crate::backend::Backend;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("fixture.db");
    let db = path.clone();
    let mut page = synthetic_history(2, 24, 2).pop().unwrap();
    // A lock snapshot commits the first chat while the second is still pending.
    page.chats[1].locked = Some(false);
    let expected: Vec<_> = page
        .chats
        .iter()
        .flat_map(|chat| {
            chat.messages
                .iter()
                .map(|message| (chat.id.clone(), message.id.clone(), message.raw.clone()))
        })
        .collect();
    let committed_prefix = page.chats[0].messages.len();
    let draft_chat = page.chats[1].id.clone();
    let (mut backend, mut commands) = Backend::recording();
    let (published, syncing) = std::sync::mpsc::channel::<()>();
    let (release, stalled) = std::sync::mpsc::channel::<()>();
    let (finish, stopping) = std::sync::mpsc::channel::<()>();
    let (closed, ended) = std::sync::mpsc::channel::<()>();
    backend.thread = Some(std::thread::spawn(move || {
        let (mut worker, _) = test_worker();
        worker.archive = Archive::open_encrypted_for_test(&db, &[11; 32]).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // Stop inside apply_history when the first committed event wakes the
        // window. The worker still owns the rest of this same history page.
        let pause = std::sync::Mutex::new(Some((published, stalled)));
        let ctx = egui::Context::default();
        ctx.set_request_repaint_callback(move |_| {
            if let Some((published, stalled)) = pause.lock().unwrap().take() {
                published.send(()).unwrap();
                stalled.recv().unwrap();
            }
        });
        worker.waker.attach(&ctx);
        worker.apply_history(page, true);
        while let Some(command) = commands.blocking_recv() {
            if matches!(command, Command::Shutdown) {
                break;
            }
            runtime.block_on(worker.handle_command(command));
        }
        stopping.recv().unwrap();
        drop(worker);
        closed.send(()).unwrap();
    }));
    syncing.recv_timeout(Duration::from_secs(10)).unwrap();
    {
        let stored = Archive::open_encrypted_for_test(&path, &[11; 32]).unwrap();
        assert_eq!(
            stored.count_messages_for_test().unwrap() as usize,
            committed_prefix
        );
        assert!(stored.chat(&draft_chat).unwrap().is_none());
    }
    backend.send(Command::SaveDraft {
        chat: draft_chat.clone(),
        text: "synthetic draft".into(),
    });
    backend.request_shutdown();
    let (started, starting) = std::sync::mpsc::channel();
    let (reported, result) = std::sync::mpsc::channel();
    let waiter = std::thread::spawn(move || {
        started.send(()).unwrap();
        let drafts_safe = backend.settle_quit_writes();
        reported
            .send(backend.wait_for_shutdown(Instant::now(), drafts_safe))
            .unwrap();
    });
    starting.recv().unwrap();
    assert_eq!(
        result.recv_timeout(Duration::from_millis(50)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    );
    release.send(()).unwrap();
    assert!(
        !result.recv().unwrap(),
        "the busy runtime detached after writing the draft"
    );
    let archive = Archive::open_encrypted_for_test(&path, &[11; 32]).unwrap();
    assert_eq!(
        archive.count_messages_for_test().unwrap() as usize,
        expected.len()
    );
    for (chat, id, raw) in expected {
        assert_eq!(
            archive.raw(&chat, &id).unwrap(),
            Some(raw),
            "history row {chat}/{id}"
        );
    }
    assert_eq!(
        archive.drafts().unwrap(),
        vec![(draft_chat, "synthetic draft".into())]
    );
    finish.send(()).unwrap();
    ended.recv().unwrap();
    waiter.join().unwrap();
}

#[tokio::test]
async fn a_failed_or_retired_draft_never_reports_a_durable_write() {
    let (mut worker, events) = test_worker();
    worker.archive.execute_for_tests("CREATE TRIGGER reject_draft BEFORE INSERT ON drafts BEGIN SELECT RAISE(ABORT, 'synthetic'); END;");
    let (stored, result) = std::sync::mpsc::channel();
    worker
        .handle_command(Command::WriteDraft {
            ticket: 1,
            chat: "1@s.whatsapp.net".into(),
            text: "fixture".into(),
            stored,
        })
        .await;
    assert_eq!(result.try_recv(), Ok(crate::backend::DraftWrite::Failed));
    assert!(matches!(events.try_recv(), Ok(Event::Error(_))));
    assert!(matches!(
        events.try_recv(),
        Ok(Event::DraftStored {
            ticket: 1,
            digest: None,
            ..
        })
    ));
    worker
        .archive
        .execute_for_tests("DROP TRIGGER reject_draft");
    worker.unlink_pending = true;
    let (stored, result) = std::sync::mpsc::channel();
    worker
        .handle_command(Command::WriteDraft {
            ticket: 1,
            chat: "1@s.whatsapp.net".into(),
            text: "retired fixture".into(),
            stored,
        })
        .await;
    assert_eq!(result.try_recv(), Ok(crate::backend::DraftWrite::Retired));
    assert!(worker.archive.drafts().unwrap().is_empty());
    assert!(events.try_recv().is_err());
    worker.unlink_pending = false;
    let (stored, result) = std::sync::mpsc::channel();
    worker
        .handle_command(Command::WriteDraft {
            chat: "1@s.whatsapp.net".into(),
            text: "new fixture".into(),
            ticket: 2,
            stored,
        })
        .await;
    assert_eq!(result.try_recv(), Ok(crate::backend::DraftWrite::Saved));
    assert!(
        matches!(events.try_recv(), Ok(Event::DraftStored { chat, ticket: 2, digest: Some(digest) })
        if chat == "1@s.whatsapp.net" && digest == crate::backend::draft_digest("new fixture"))
    );
}

#[test]
fn a_committed_history_prefix_refreshes_shared_media_even_if_a_later_commit_fails() {
    let (mut worker, events) = test_worker();
    let mut chunk = synthetic_history(4, 100, 4).pop().unwrap();
    let visible = chunk.chats[0].id.clone();
    assert!(chunk.chats[0].messages.iter().any(|m| m.content.listable()));
    // This chat's lock snapshot causes the previous history run to commit.
    chunk.chats[1].locked = Some(false);
    let failed = &chunk.chats[2].id;
    worker.archive.execute_for_tests(&format!("PRAGMA foreign_keys=ON;
        CREATE TABLE parent_fixture (key INTEGER PRIMARY KEY);
        CREATE TABLE child_fixture (key INTEGER REFERENCES parent_fixture(key) DEFERRABLE INITIALLY DEFERRED);
        CREATE TRIGGER fail_segment AFTER INSERT ON messages WHEN NEW.chat='{failed}'
            BEGIN INSERT INTO child_fixture VALUES(1); END;"));
    assert!(worker.file_history(chunk, true, true).is_none());
    assert!(worker.archive.chat(&visible).unwrap().is_some());
    assert!(
        events
            .try_iter()
            .any(|event| matches!(event, Event::ChatSharedChanged(chat) if chat == visible))
    );
}

#[test]
fn quit_reports_failed_and_missing_draft_acknowledgements() {
    use crate::backend::{Backend, DraftWrite, PendingDraft};
    for (answer, safe) in [
        (Some(DraftWrite::Saved), true),
        (Some(DraftWrite::Retired), true),
        (Some(DraftWrite::Failed), false),
        (None, false),
    ] {
        let (mut backend, _) = Backend::detached();
        backend.thread = Some(std::thread::spawn(|| ()));
        let (send, receipt) = std::sync::mpsc::channel();
        if let Some(result) = answer {
            send.send(result).unwrap();
        }
        drop(send);
        backend
            .pending_drafts
            .get_mut()
            .insert("fixture".into(), PendingDraft::Writing(receipt));
        let drafts_safe = backend.settle_quit_writes();
        assert_eq!(drafts_safe, safe);
        assert_eq!(
            backend.wait_for_shutdown(Instant::now() + Duration::from_secs(2), drafts_safe),
            safe
        );
    }
}

#[test]
fn an_unrelated_pending_receipt_keeps_ordinary_history_batched() {
    let (mut worker, _) = test_worker();
    worker
        .early
        .wait_read("other@s.whatsapp.net", "absent", true);
    let chunk = synthetic_history(1, 30, 1).pop().unwrap();
    let messages = &chunk.chats[0].messages;
    // The first row needs the second row to commit. Separate transactions would lose it.
    let first = &messages[0].id;
    let second = &messages[1].id;
    worker.archive.execute_for_tests(&format!("PRAGMA foreign_keys=ON;
        CREATE TABLE parent_fixture (key INTEGER PRIMARY KEY);
        CREATE TABLE child_fixture (key INTEGER REFERENCES parent_fixture(key) DEFERRABLE INITIALLY DEFERRED);
        CREATE TRIGGER need_later AFTER INSERT ON messages WHEN NEW.id='{first}'
            BEGIN INSERT INTO child_fixture VALUES(7); END;
        CREATE TRIGGER satisfy_later AFTER INSERT ON messages WHEN NEW.id='{second}'
            BEGIN INSERT INTO parent_fixture VALUES(7); END;"));
    let count = messages.len();
    worker.file_history(chunk, true, true).unwrap();
    assert_eq!(
        worker.archive.count_messages_for_test().unwrap() as usize,
        count
    );
    assert_eq!(
        worker.early.take_read("other@s.whatsapp.net", "absent"),
        Some(true)
    );
}

#[test]
fn quit_drains_the_outgoing_capture_of_a_preceding_send_before_detaching() {
    use crate::backend::Backend;
    use crate::capture::Capture;
    let root = tempfile::tempdir().unwrap();
    let (mut backend, mut commands) = Backend::recording();
    let writes = backend.journal_writes.clone();
    let capture = Capture::open_with_writes(root.path(), "outgoing", writes.clone()).unwrap();
    let db = rusqlite::Connection::open(capture.root().join("journal.sqlite3")).unwrap();
    let db = crate::archive::encryption::unlock(db, capture.key()).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (release, start) = std::sync::mpsc::channel();
    let (release_network, network) = std::sync::mpsc::channel();
    let original = capture.clone();
    backend.thread = Some(std::thread::spawn(move || {
        let (mut worker, _) = test_worker();
        worker.capture = Some(original);
        start.recv().unwrap();
        // Supply the connected sender's envelope locally. Exercise the same
        // store_message path used by SendText before its network task starts.
        let Some(Command::SendText { chat, text, .. }) = commands.blocking_recv() else {
            panic!("the send precedes shutdown");
        };
        let mut row = super::receipt_tests::own_message("queued-send", 1700000000);
        row.chat = chat;
        row.status = Delivery::Pending;
        assert!(worker.store_message(row, Some(wa::Message::text(&text).encode_to_vec()), None));
        let fence = commands.blocking_recv().unwrap();
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(worker.handle_command(fence));
        assert!(matches!(commands.blocking_recv(), Some(Command::Shutdown)));
        network.recv().unwrap();
    }));
    backend.send(Command::SendText {
        chat: "1@s.whatsapp.net".into(),
        text: "fixture".into(),
        quoting: None,
        mentions: vec![],
        preview: None,
    });
    backend.request_shutdown();
    let (started, ready) = std::sync::mpsc::channel();
    let (report, done) = std::sync::mpsc::channel();
    let waiter = std::thread::spawn(move || {
        started.send(()).unwrap();
        let safe = backend.settle_quit_writes();
        report
            .send(backend.wait_for_shutdown(Instant::now(), safe))
            .unwrap();
    });
    ready.recv().unwrap();
    // The send is still behind an earlier worker command. No journal task exists yet.
    assert_eq!(writes.active(), 0);
    assert_eq!(
        done.recv_timeout(Duration::from_millis(50)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    );
    release.send(()).unwrap();
    let limit = Instant::now() + Duration::from_secs(4);
    while writes.active() == 0 {
        assert!(
            Instant::now() < limit,
            "queued send never reached the journal"
        );
        std::thread::yield_now();
    }
    assert_eq!(
        done.recv_timeout(Duration::from_millis(50)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    );
    db.execute_batch("COMMIT").unwrap();
    assert!(
        !done.recv().unwrap(),
        "the network worker detached after capture completed"
    );
    release_network.send(()).unwrap();
    waiter.join().unwrap();
    assert!(capture.record_event(Default::default()).is_err());
    let reopened = Capture::open(root.path(), "outgoing").unwrap();
    let rows = reopened.saved_messages(None, 10).unwrap().messages;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].message_id, "queued-send");
}

#[test]
fn an_unconfirmed_draft_requires_a_full_join_past_the_deadline() {
    let (mut backend, _) = crate::backend::Backend::detached();
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (reported, done) = std::sync::mpsc::channel();
    let (started, ready) = std::sync::mpsc::channel();
    backend.thread = Some(std::thread::spawn(move || held.recv().unwrap()));
    let waiter = std::thread::spawn(move || {
        started.send(()).unwrap();
        reported
            .send(backend.wait_for_shutdown(Instant::now(), false))
            .unwrap();
    });
    ready.recv().unwrap();
    assert_eq!(
        done.recv_timeout(Duration::from_millis(50)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    );
    release.send(()).unwrap();
    assert!(!done.recv().unwrap());
    waiter.join().unwrap();
}
