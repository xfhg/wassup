//! Connects the independent receipt journal to this account's lifecycle.

use super::*;
use crate::capture::{Capture, CaptureEvent, CaptureStatus};

mod gate;
pub(super) use gate::CaptureGate;

/// The device store supplies authenticated identity. The archive's PN (or an
/// older LID-only record) is the owner whose private rows it contains.
struct ArchiveOwner {
    pn: Option<String>,
    lid: Option<String>,
}

impl ArchiveOwner {
    fn read(archive: &Archive) -> anyhow::Result<Self> {
        Ok(Self {
            pn: archive.meta("me_pn")?,
            lid: archive.meta("me_lid")?,
        })
    }

    fn known(&self) -> bool {
        self.pn.is_some() || self.lid.is_some()
    }

    fn matches(&self, pn: Option<&Jid>, lid: Option<&Jid>) -> bool {
        let canonical = |value: &str| value.parse::<Jid>().ok().map(|jid| jid.to_non_ad_string());
        if let Some(expected) = self.pn.as_ref() {
            return pn.is_some_and(|actual| {
                canonical(expected).as_deref() == Some(&actual.to_non_ad_string())
            });
        }
        if let Some(expected) = self.lid.as_ref() {
            return pn.is_some()
                && lid.is_some_and(|actual| {
                    canonical(expected).as_deref() == Some(&actual.to_non_ad_string())
                });
        }
        true
    }
}

pub(super) const OWNER_MISMATCH: &str = "The paired device does not match this archive. Restore its original session or unlink this slot.";

pub(super) async fn verify_saved_owner(
    archive: Archive,
    session: PathBuf,
) -> anyhow::Result<Archive> {
    use whatsapp_rust::wacore::store::traits::DeviceStore;
    let owner = ArchiveOwner::read(&archive)?;
    if !owner.known() {
        anyhow::ensure!(
            !archive.has_account_data()?,
            "This archive contains account data but has no stored owner. Restore its matching backup or unlink this slot."
        );
        return Ok(archive);
    }
    {
        anyhow::ensure!(session.is_file(), OWNER_MISMATCH);
        let store = device_store::open(&session).await.map_err(|_| {
            anyhow::anyhow!("Cannot verify the paired device. Check storage access and retry.")
        })?;
        let device = store
            .load()
            .await
            .map_err(|_| anyhow::anyhow!("Cannot read the paired device identity."))?;
        let valid = device
            .as_ref()
            .is_some_and(|d| owner.matches(d.pn.as_ref(), d.lid.as_ref()));
        anyhow::ensure!(valid, OWNER_MISMATCH);
    }
    Ok(archive)
}

impl Worker {
    pub(super) fn archive_owner_matches(&self, pn: Option<&Jid>, lid: Option<&Jid>) -> bool {
        ArchiveOwner::read(&self.archive).is_ok_and(|owner| owner.matches(pn, lid))
    }

    /// The owner becomes durable before the first capture namespace can be allocated.
    pub(super) fn remember_paired_owner(&self, pn: &Jid) -> rusqlite::Result<()> {
        let owner = pn.to_non_ad_string();
        if self.archive.meta("me_pn")?.as_deref() != Some(&owner) {
            self.archive.set_meta_durable("me_pn", &owner)?;
        }
        Ok(())
    }

    pub(super) async fn prepare_capture_for_device(&mut self, linked: bool) -> bool {
        if !linked {
            if let Some(gate) = self.capture_gate.take() {
                gate.retire();
            }
            if let Some(media) = self.capture_media.take() {
                media.stop().await;
            }
            if let Some(monitor) = self.capture_monitor.take() {
                monitor.abort();
            }
            self.deleted_context.cancel();
            self.emit(Event::DeletedUnavailable);
            self.capture = None;
            self.backroom_ready = false;
            if self.archive.reset_capture_identity_durable().is_err() {
                self.emit(Event::CaptureStatus(CaptureStatus {
                    paused: true,
                    error: Some(
                        "Cannot reset the archive identity. Check storage access and reconnect."
                            .into(),
                    ),
                    root: self.capture_root.clone(),
                    ..Default::default()
                }));
                self.set_status(LinkStatus::Failed(
                    "Capture paused: the previous archive identity could not be reset".into(),
                ));
                return false;
            }
            self.load_backroom();
            // An unused account slot must not create another namespace and
            // Keychain item on every launch or QR refresh. The installed gate
            // waits for pairing before the first receipt can be committed.
            self.emit(Event::CaptureStatus(CaptureStatus {
                root: self.capture_root.clone(),
                ..Default::default()
            }));
            return true;
        }
        self.prepare_capture().await
    }

    pub(super) async fn gated_whatsapp_event(
        &mut self,
        session: u64,
        gate: &Arc<CaptureGate>,
        event: Arc<wa_events::Event>,
    ) {
        let current = self.capture_gate.as_ref().is_some_and(|current| {
            Arc::ptr_eq(current, gate) && gate.belongs_to(self.account_session)
        });
        // Queued account data can be one-shot even without a committed hook:
        // PDO recovery, history and app-state changes are acknowledged on other
        // SDK paths. Keep their prior same-account behavior across Relink, but
        // never let old connection controls initialize or retire the new bot.
        let retained_data = survives_bot_replacement(&event)
            && gate.belongs_to(self.account_session)
            && self
                .capture
                .as_ref()
                .is_some_and(|capture| gate.owns_capture(capture));
        if current || retained_data {
            self.whatsapp_event(session, event).await;
        }
    }

    /// Only the account worker initializes capture. No hook can retry a denied
    /// Keychain read, and callbacks from a retired bot cannot open a new journal.
    pub(super) async fn activate_paired_capture(&mut self, expected: Option<&Jid>) -> bool {
        let Some(gate) = self.capture_gate.clone() else {
            // Direct event fixtures and already-committed recovery retain the
            // existing capture requirement. Production callbacks are gated.
            return self.capture.is_some();
        };
        if !gate.belongs_to(self.account_session) {
            return false;
        }
        let Some(client) = self.client.clone() else {
            return false;
        };
        let Some(pn) = client.pn() else {
            return false;
        };
        if expected.is_some_and(|expected| expected != &pn) {
            return false;
        }
        if !self.archive_owner_matches(Some(&pn), client.lid().as_ref()) {
            gate.fail();
            self.privacy_ready = false;
            self.set_status(LinkStatus::Failed(OWNER_MISMATCH.into()));
            self.stop_bot().await;
            return false;
        }
        if gate.is_ready() {
            return true;
        }
        if !gate.is_waiting() {
            return false;
        }
        // PairSuccess publishes an in-memory identity before its background
        // save. Flush must finish before capture can acknowledge a first batch,
        // so a crash cannot leave that batch in an apparently unlinked slot.
        if client.persistence_manager().flush().await.is_err() {
            gate.fail();
            self.emit(Event::CaptureStatus(CaptureStatus {
                paused: true,
                error: Some(
                    "Cannot save the paired device. Check storage access and reconnect.".into(),
                ),
                root: self.capture_root.clone(),
                ..Default::default()
            }));
            self.set_status(LinkStatus::Failed(
                "Capture paused: the paired device could not be saved".into(),
            ));
            self.stop_bot().await;
            return false;
        }
        if self.remember_paired_owner(&pn).is_err() {
            gate.fail();
            self.set_status(LinkStatus::Failed(
                "Cannot record the paired device identity. Check storage access and retry.".into(),
            ));
            self.stop_bot().await;
            return false;
        }
        if !self.prepare_capture().await {
            gate.fail();
            self.stop_bot().await;
            return false;
        }
        let capture = self.capture.as_ref().expect("capture initialized").clone();
        if !gate.ready(capture) {
            return false;
        }
        self.start_capture_media();
        true
    }

    pub(super) fn start_capture_media(&mut self) {
        if self.capture_media.is_none()
            && let (Some(capture), Some(client)) = (&self.capture, &self.client)
        {
            self.capture_media = Some(crate::capture::media::start(
                capture.clone(),
                client.clone(),
            ));
        }
    }

    pub(super) async fn prepare_capture(&mut self) -> bool {
        if self.capture.is_none() {
            let identity = (|| -> anyhow::Result<String> {
                if let Some(id) = self.archive.meta(crate::archive::CAPTURE_ACCOUNT_KEY)? {
                    anyhow::ensure!(
                        id.len() == 32 && id.bytes().all(|c| c.is_ascii_hexdigit()),
                        "Invalid permanent archive identity"
                    );
                    return Ok(id);
                }
                let mut bytes = [0u8; 16];
                getrandom::fill(&mut bytes)
                    .map_err(|_| anyhow::anyhow!("Cannot create archive identity"))?;
                let id: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
                self.archive
                    .set_meta_durable(crate::archive::CAPTURE_ACCOUNT_KEY, &id)?;
                Ok(id)
            })();
            let root = self.capture_root.clone();
            let writes = self.journal_writes.clone();
            let opened = match identity {
                Ok(id) => tokio::task::spawn_blocking(move || {
                    Capture::open_with_writes(&root, &id, writes)
                })
                .await
                .map_err(anyhow::Error::from)
                .and_then(|result| result),
                Err(error) => Err(error),
            };
            match opened {
                Ok(capture) => self.capture = Some(capture),
                Err(_) => {
                    self.emit(Event::CaptureStatus(CaptureStatus {
                        paused: true,
                        error: Some("Cannot unlock or migrate the permanent archive. Approve Keychain access, check free space and folder permissions, then reconnect.".into()),
                        root: self.capture_root.clone(),
                        ..Default::default()
                    }));
                    self.set_status(LinkStatus::Failed(
                        "Capture paused: the permanent archive is unavailable".into(),
                    ));
                    return false;
                }
            }
        }
        let capture = self.capture.as_ref().expect("capture initialized").clone();
        self.emit(Event::CaptureStatus(capture.status()));
        if let Some(monitor) = self.capture_monitor.take() {
            monitor.abort();
        }
        let events = self.events.clone();
        let waker = self.waker.clone();
        self.capture_monitor = Some(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            let mut previous = None;
            loop {
                interval.tick().await;
                let status = capture.status();
                if previous.as_ref() != Some(&status) {
                    previous = Some(status.clone());
                    if events.send(Event::CaptureStatus(status)).is_err() {
                        break;
                    }
                    waker.wake();
                }
            }
        }));
        true
    }

    pub(super) fn capture_outgoing(&self, message: &Message, raw: &[u8]) -> bool {
        let result = self
            .capture
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Capture is unavailable"))
            .and_then(|capture| capture.record_outgoing(message, raw));
        if result.is_err() {
            self.capture_failure();
            false
        } else {
            true
        }
    }

    pub(super) fn capture_failure(&self) {
        if let Some(capture) = &self.capture {
            self.emit(Event::CaptureStatus(capture.status()));
        }
        self.emit(Event::Error("Capture paused: the permanent archive could not save this operation. Check free space and folder permissions.".into()));
    }

    pub(super) fn capture_action(
        &self,
        kind: &str,
        chat: &str,
        id: &str,
        text: String,
        raw: Vec<u8>,
    ) -> bool {
        let Some(capture) = &self.capture else {
            self.capture_failure();
            return false;
        };
        let result = capture.record_event(action_event(kind, chat, id, text, raw));
        if result.is_err() {
            self.capture_failure();
        }
        result.is_ok()
    }
}

fn survives_bot_replacement(event: &wa_events::Event) -> bool {
    use wa_events::Event as E;
    !matches!(
        event,
        E::PairingQrCode(_)
            | E::PairingCode(_)
            | E::PairingCodeRefresh(_)
            | E::PairingCodeError(_)
            | E::PairingQrCodesExhausted(_)
            | E::QrScannedWithoutMultidevice(_)
            | E::PairSuccess(_)
            | E::PairError(_)
            | E::Connected(_)
            | E::Disconnected(_)
            | E::LoggedOut(_)
            | E::ConnectFailure(_)
            | E::StreamReplaced(_)
            | E::TemporaryBan(_)
            | E::ClientOutdated(_)
            | E::IncomingCall(_)
            | E::CallEndedElsewhere(_)
            | E::ChatPresence(_)
            | E::Presence(_)
    )
}

pub(super) fn action_event(
    kind: &str,
    chat: &str,
    id: &str,
    text: String,
    raw: Vec<u8>,
) -> CaptureEvent {
    CaptureEvent {
        event_id: format!("{kind}:{id}:{}", jiff::Timestamp::now().as_nanosecond()),
        chat: chat.to_owned(),
        message_id: id.to_owned(),
        target_id: Some(id.to_owned()),
        kind: kind.to_owned(),
        text,
        raw,
        timestamp: crate::util::now(),
        direction: "outgoing".into(),
        source: "local_action".into(),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::super::receipt_tests::{own_message, worker};
    use super::*;

    async fn paired_fixture(worker: &mut Worker, root: &Path) -> (Bot, Arc<CaptureGate>, Jid) {
        // A first pairing starts after the synthetic receipt account has unlinked.
        worker.archive.clear().unwrap();
        worker.me_pn = None;
        worker.me_lid = None;
        assert!(worker.prepare_capture_for_device(false).await);
        worker.capture_root = root.join("capture");
        let store =
            whatsapp_rust::store::SqliteStore::open(root.join("session.db").to_str().unwrap())
                .await
                .unwrap();
        let gate = Arc::new(CaptureGate::new(worker.account_session));
        let bot = Bot::builder()
            .with_backend(store)
            .with_inbound_durability_hook_arc(gate.clone())
            .build()
            .await
            .unwrap();
        let client = bot.client();
        let pn: Jid = "15550001@s.whatsapp.net".parse().unwrap();
        client
            .persistence_manager()
            .modify_device(|device| device.pn = Some(pn.clone()))
            .await;
        worker.client = Some(client);
        worker.capture_gate = Some(gate.clone());
        (bot, gate, pn)
    }

    #[tokio::test]
    async fn f032_saved_session_identity_precedes_offline_archive_and_favorite_sync() {
        let root = tempfile::tempdir().unwrap();
        let (mut worker, _, _, _) = worker();
        let (_bot, _, pn) = paired_fixture(&mut worker, root.path()).await;
        let client = worker.client.clone().unwrap();
        client.persistence_manager().flush().await.unwrap();
        let session = root.path().join("session.db");
        let make_owned = |owner: &str| {
            let archive = Archive::in_memory().unwrap();
            archive.set_meta("me_pn", owner).unwrap();
            archive
                .set_favorite_sticker("synthetic", true, 1, None, false)
                .unwrap();
            archive
        };
        let own = verify_saved_owner(make_owned(&pn.to_non_ad_string()), session.clone())
            .await
            .unwrap();
        assert_eq!(own.unpushed_favorite_stickers().unwrap().len(), 1);
        assert!(
            verify_saved_owner(make_owned("9999@s.whatsapp.net"), session.clone())
                .await
                .is_err()
        );
        assert!(
            verify_saved_owner(
                make_owned(&pn.to_non_ad_string()),
                root.path().join("missing")
            )
            .await
            .is_err()
        );
        let unknown = Archive::in_memory().unwrap();
        unknown
            .ensure_chat("9999@s.whatsapp.net", "Existing")
            .unwrap();
        assert!(verify_saved_owner(unknown, session.clone()).await.is_err());
        assert!(
            verify_saved_owner(Archive::in_memory().unwrap(), root.path().join("fresh"))
                .await
                .is_ok()
        );
        let draft = Archive::in_memory().unwrap();
        draft
            .set_draft("9988@s.whatsapp.net", "private fixture", 1)
            .unwrap();
        assert!(verify_saved_owner(draft, session.clone()).await.is_err());
        let favorite = Archive::in_memory().unwrap();
        favorite.set_favorite("9988@s.whatsapp.net", true).unwrap();
        assert!(verify_saved_owner(favorite, session.clone()).await.is_err());
        let capture = Archive::in_memory().unwrap();
        capture
            .set_meta(crate::archive::CAPTURE_ACCOUNT_KEY, "earlier-journal")
            .unwrap();
        assert!(verify_saved_owner(capture, session.clone()).await.is_err());
        let empty = Archive::in_memory().unwrap();
        empty
            .set_meta("verified_media_cache_paths_v1", "1")
            .unwrap();
        assert!(
            verify_saved_owner(empty, root.path().join("fresh"))
                .await
                .is_ok()
        );
        worker
            .archive
            .set_meta("me_pn", "9999@s.whatsapp.net")
            .unwrap();
        assert!(!worker.activate_paired_capture(Some(&pn)).await);
        assert!(worker.capture.is_none());
    }

    #[tokio::test]
    async fn pairing_flushes_device_before_opening_the_receipt_gate() {
        let root = tempfile::tempdir().unwrap();
        let (mut worker, _, _, _) = worker();
        let (_bot, gate, pn) = paired_fixture(&mut worker, root.path()).await;
        let paired = Arc::new(wa_events::Event::PairSuccess(
            wa_events::PairSuccess::builder()
                .id(pn.clone())
                .lid("10001@lid".parse().unwrap())
                .business_name(String::new())
                .platform(String::new())
                .build(),
        ));
        let old_gate = Arc::new(CaptureGate::new(worker.account_session));
        worker
            .gated_whatsapp_event(worker.account_session, &old_gate, paired.clone())
            .await;
        worker
            .gated_whatsapp_event(
                worker.account_session.wrapping_add(1),
                &gate,
                paired.clone(),
            )
            .await;
        assert!(gate.is_waiting());
        assert!(!worker.capture_root.exists());
        assert!(
            !worker
                .activate_paired_capture(Some(&"15550002@s.whatsapp.net".parse().unwrap()))
                .await
        );
        // A pairing callback following a burst of phone deletions must run outside
        // their transaction. Its ownership and namespace records must be durable.
        let (send, mut waiting) = mpsc::unbounded_channel();
        send.send(RuntimeEvent::WhatsApp {
            session: worker.account_session,
            gate: gate.clone(),
            event: paired,
        })
        .unwrap();
        let prior = super::super::write_batching::deletion(&worker, "1@s.whatsapp.net", "prior");
        assert!(
            !worker.batchable_removal(&prior),
            "a new owner is a durable boundary"
        );
        worker.runtime_events(prior, &mut waiting).await;
        while let Ok(event) = waiting.try_recv() {
            worker.runtime_events(event, &mut waiting).await;
        }
        assert!(
            worker
                .archive
                .message_removed("1@s.whatsapp.net", "prior")
                .unwrap()
        );
        assert!(!worker.archive.in_batch_for_test());
        assert!(gate.is_ready());
        assert!(worker.capture.is_some());
        assert!(worker.capture_media.is_some());
        let connection = rusqlite::Connection::open(root.path().join("session.db")).unwrap();
        let saved: String = connection
            .query_row("SELECT pn FROM device", [], |row| row.get(0))
            .unwrap();
        assert_eq!(saved, pn.to_string());
        let identity = worker
            .archive
            .meta(crate::archive::CAPTURE_ACCOUNT_KEY)
            .unwrap();
        assert!(identity.is_some());
        worker.stop_bot().await;
        assert!(!gate.is_ready());
        assert!(!gate.ready(worker.capture.as_ref().unwrap().clone()));
        worker.capture = None;
        assert!(worker.prepare_capture_for_device(true).await);
        assert_eq!(
            worker
                .archive
                .meta(crate::archive::CAPTURE_ACCOUNT_KEY)
                .unwrap(),
            identity
        );
        worker.stop_bot().await;
    }

    #[tokio::test]
    async fn failed_pairing_flush_never_creates_capture_or_retries_from_callbacks() {
        let root = tempfile::tempdir().unwrap();
        let (mut worker, events, _, _) = worker();
        let (_bot, gate, pn) = paired_fixture(&mut worker, root.path()).await;
        let connection = rusqlite::Connection::open(root.path().join("session.db")).unwrap();
        connection.execute_batch("CREATE TRIGGER fail_device_save BEFORE INSERT ON device BEGIN SELECT RAISE(ABORT, 'synthetic save failure'); END;").unwrap();
        assert!(!worker.activate_paired_capture(Some(&pn)).await);
        assert!(!gate.is_waiting());
        assert!(!gate.is_ready());
        assert!(worker.client.is_none());
        assert!(!worker.capture_root.exists());
        assert!(
            worker
                .archive
                .meta(crate::archive::CAPTURE_ACCOUNT_KEY)
                .unwrap()
                .is_none()
        );
        connection
            .execute_batch("DROP TRIGGER fail_device_save")
            .unwrap();
        assert!(!worker.activate_paired_capture(Some(&pn)).await);
        assert!(!worker.capture_root.exists());
        assert!(events.try_iter().any(|event| matches!(event,
            Event::CaptureStatus(status) if status.paused)));
    }

    #[tokio::test]
    async fn failed_identity_save_never_releases_the_first_receipt() {
        let root = tempfile::tempdir().unwrap();
        let (mut worker, events, _, _) = worker();
        let (_bot, gate, pn) = paired_fixture(&mut worker, root.path()).await;
        worker.archive.execute_for_tests("CREATE TRIGGER fail_capture_identity BEFORE INSERT ON meta WHEN NEW.key = 'wassup_capture_account_v1' BEGIN SELECT RAISE(ABORT, 'synthetic identity failure'); END;");
        assert!(!worker.activate_paired_capture(Some(&pn)).await);
        assert!(!gate.is_ready());
        assert!(!worker.capture_root.exists());
        assert!(worker.capture.is_none());
        worker
            .archive
            .execute_for_tests("DROP TRIGGER fail_capture_identity");
        assert!(!worker.activate_paired_capture(Some(&pn)).await);
        assert!(!worker.capture_root.exists());
        assert!(events.try_iter().any(|event| matches!(event,
            Event::CaptureStatus(status) if status.paused)));
    }

    #[tokio::test]
    async fn empty_unlinked_slots_do_not_create_capture_storage() {
        let root = tempfile::tempdir().unwrap();
        let (mut worker, _, _, _) = worker();
        worker.capture_root = root.path().join("never-paired");
        for _ in 0..3 {
            assert!(worker.prepare_capture_for_device(false).await);
            assert!(worker.capture.is_none());
            assert!(!worker.capture_root.exists());
            assert!(
                worker
                    .archive
                    .meta(crate::archive::CAPTURE_ACCOUNT_KEY)
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn queued_account_data_survives_relink_only_in_its_original_account() {
        let (mut worker, _, _, _) = worker();
        let capture = worker.capture.as_ref().unwrap().clone();
        let old_gate = Arc::new(CaptureGate::new(worker.account_session));
        assert!(old_gate.ready(capture.clone()));
        old_gate.retire();
        let replacement = Arc::new(CaptureGate::new(worker.account_session));
        assert!(replacement.ready(capture.clone()));
        worker.capture_gate = Some(replacement);
        let chat = own_message("fixture", 1_700_000_000).chat;
        let event = |id: &str, committed: bool| {
            let inbound = wa_events::InboundMessage::builder()
                .message(Arc::new(wa::Message::text("Synthetic queued delivery")))
                .info(Arc::new(MessageInfo {
                    id: id.into(),
                    unavailable_request_id: (!committed).then(|| "synthetic-pdo".into()),
                    source: MessageSource {
                        chat: chat.parse().unwrap(),
                        sender: chat.parse().unwrap(),
                        ..Default::default()
                    },
                    timestamp: whatsapp_rust::wacore::time::from_secs(1_700_000_000).unwrap(),
                    ..Default::default()
                }))
                .build();
            if committed {
                capture
                    .record_incoming(&inbound.message, &inbound.info, "durable_inbound")
                    .unwrap();
            }
            Arc::new(wa_events::Event::Messages(
                wa_events::MessageBatch::builder()
                    .messages(Arc::from([inbound]))
                    .origin(wa_events::BatchOrigin::Live)
                    .hook_committed(committed)
                    .build(),
            ))
        };
        let committed = event("committed", true);
        for _ in 0..2 {
            worker
                .gated_whatsapp_event(worker.account_session, &old_gate, committed.clone())
                .await;
        }
        assert!(
            worker
                .archive
                .message(&chat, "committed")
                .unwrap()
                .is_some()
        );
        assert_eq!(capture.saved_messages(None, 10).unwrap().messages.len(), 1);
        worker
            .gated_whatsapp_event(worker.account_session, &old_gate, event("recovered", false))
            .await;
        assert!(
            worker
                .archive
                .message(&chat, "recovered")
                .unwrap()
                .is_some()
        );
        let source: String = capture
            .reader()
            .unwrap()
            .query_row(
                "SELECT source FROM events WHERE message_id='recovered'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(source, "incoming_event");
        assert_eq!(capture.saved_messages(None, 10).unwrap().messages.len(), 2);

        // A one-chat, one-message synthetic HistorySync, zlib compressed from
        // the SDK's protobuf format. No filesystem or network history is read.
        let compressed = vec![
            0x78, 0x9c, 0xe3, 0x60, 0x13, 0x2a, 0xe6, 0x12, 0x37, 0x34, 0x35, 0x35, 0x35, 0x30,
            0x30, 0x30, 0x74, 0x28, 0xd6, 0x2b, 0xcf, 0x48, 0x2c, 0x29, 0x4e, 0x2c, 0x28, 0xd0,
            0xcb, 0x4b, 0x2d, 0x11, 0x8a, 0xe0, 0x0a, 0xe3, 0x32, 0xc2, 0x29, 0x2d, 0xc0, 0x20,
            0x25, 0x9a, 0x91, 0x59, 0x5c, 0x92, 0x5f, 0x54, 0xa9, 0x9b, 0x94, 0x9a, 0x96, 0x5f,
            0x94, 0xaa, 0x5b, 0x94, 0x9a, 0x93, 0x99, 0x97, 0x2d, 0x24, 0xc5, 0x25, 0x11, 0x5c,
            0x99, 0x57, 0x92, 0x91, 0x5a, 0x92, 0x99, 0xac, 0x50, 0x58, 0x9a, 0x5a, 0x9a, 0x9a,
            0xa2, 0x00, 0x55, 0x29, 0xd1, 0xf0, 0xe8, 0xfc, 0x2a, 0x36, 0x00, 0xdb, 0x3c, 0x25,
            0xfa,
        ];
        let history = Arc::new(wa_events::Event::HistorySync(Box::new(
            wa_events::LazyHistorySync::new(compressed.into(), 119, ON_DEMAND, None, None),
        )));
        worker
            .gated_whatsapp_event(worker.account_session, &old_gate, history)
            .await;
        assert!(
            worker
                .archive
                .message("15550001@s.whatsapp.net", "history-before-relink")
                .unwrap()
                .is_some()
        );
        worker.account_session = worker.account_session.wrapping_add(1);
        worker
            .gated_whatsapp_event(
                worker.account_session,
                &old_gate,
                event("old-session", true),
            )
            .await;
        assert!(
            worker
                .archive
                .message(&chat, "old-session")
                .unwrap()
                .is_none()
        );
        worker.account_session = worker.account_session.wrapping_sub(1);
        assert!(worker.prepare_capture_for_device(false).await);
        assert!(worker.prepare_capture_for_device(true).await);
        worker
            .gated_whatsapp_event(
                worker.account_session,
                &old_gate,
                event("old-namespace", true),
            )
            .await;
        assert!(
            worker
                .archive
                .message(&chat, "old-namespace")
                .unwrap()
                .is_none()
        );
        worker.stop_bot().await;
    }

    #[tokio::test]
    async fn backroom_state_tracks_device_reset_and_keeps_linked_reconnects() {
        let (mut worker, events, _, _) = worker();
        let id = "15550001@s.whatsapp.net";
        worker.archive.ensure_chat(id, "Fixture").unwrap();
        worker.archive.set_backroom(&[id.into()], true).unwrap();
        assert!(worker.prepare_capture_for_device(true).await);
        assert!(worker.archive.backroom().unwrap().contains(id));
        events.try_iter().for_each(drop);

        worker.archive.execute_for_tests("CREATE TRIGGER fail_backroom_reset BEFORE DELETE ON meta WHEN OLD.key = 'wassup_backroom_v1' BEGIN SELECT RAISE(ABORT, 'fixture'); END;");
        assert!(!worker.prepare_capture_for_device(false).await);
        assert!(!worker.backroom_ready);
        assert!(worker.archive.backroom().unwrap().contains(id));
        assert!(
            events
                .try_iter()
                .all(|event| !matches!(event, Event::Backroom { .. }))
        );

        worker
            .archive
            .execute_for_tests("DROP TRIGGER fail_backroom_reset");
        assert!(worker.prepare_capture_for_device(false).await);
        assert!(worker.backroom_ready);
        assert!(worker.archive.backroom().unwrap().is_empty());
        assert!(
            events
                .try_iter()
                .any(|event| matches!(event, Event::Backroom { chats } if chats.is_empty()))
        );
        worker.stop_bot().await;
    }

    #[tokio::test]
    async fn capture_reset_and_reconnect_keep_the_explicit_fixture_root() {
        let (mut worker, events, _, _) = worker();
        let expected = std::fs::canonicalize(&worker.capture_root).unwrap();
        worker.capture = None;
        assert!(worker.prepare_capture_for_device(true).await);
        let original = worker.capture.as_ref().unwrap().clone();
        assert!(original.root().starts_with(&expected));
        original
            .record_event(CaptureEvent {
                event_id: "saved-before-reset".into(),
                chat: own_message("fixture", 1_700_000_000).chat,
                message_id: "saved-before-reset".into(),
                kind: "message".into(),
                text: "Synthetic original".into(),
                timestamp: 1_700_000_000,
                raw: wa::Message::text("Synthetic original").encode_to_vec(),
                source: "fixture".into(),
                ..Default::default()
            })
            .unwrap();

        // Unlinked startup retains old content without opening any namespace.
        let namespaces = || {
            std::fs::read_dir(expected.join("accounts"))
                .unwrap()
                .count()
        };
        let before = namespaces();
        for _ in 0..3 {
            assert!(worker.prepare_capture_for_device(false).await);
            assert!(worker.capture.is_none());
            assert!(
                worker
                    .archive
                    .meta(crate::archive::CAPTURE_ACCOUNT_KEY)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(namespaces(), before);
        }
        // Pairing, not an unused slot or QR refresh, creates the next identity.
        assert!(worker.prepare_capture_for_device(true).await);
        let reset_root = worker.capture.as_ref().unwrap().root().to_owned();
        assert!(reset_root.starts_with(&expected));
        assert_ne!(reset_root, original.root());
        assert_eq!(original.saved_messages(None, 10).unwrap().messages.len(), 1);

        // A linked reconnect can recreate its handle without losing either
        // its namespace or the fixture's storage configuration.
        worker.capture = None;
        assert!(worker.prepare_capture_for_device(true).await);
        assert_eq!(worker.capture.as_ref().unwrap().root(), reset_root);
        assert!(
            events
                .try_iter()
                .filter_map(|event| match event {
                    Event::CaptureStatus(status) => Some(status),
                    _ => None,
                })
                .all(|status| std::fs::canonicalize(status.root)
                    .is_ok_and(|root| root.starts_with(&expected)))
        );
        worker.stop_bot().await;
    }

    #[tokio::test]
    async fn unavailable_fixture_capture_reports_its_configured_root() {
        let (mut worker, events, _, _) = worker();
        let blocked = worker.capture_root.join("not-a-directory");
        std::fs::write(&blocked, b"fixture").unwrap();
        worker.capture_root = blocked.clone();
        worker.capture = None;
        assert!(worker.prepare_capture_for_device(false).await);
        assert!(!worker.prepare_capture_for_device(true).await);
        assert!(worker.capture.is_none());
        assert!(events.try_iter().any(|event| matches!(event,
            Event::CaptureStatus(status) if status.paused && status.root == blocked)));
    }

    #[test]
    fn an_unavailable_capture_prevents_outgoing_storage() {
        let (mut worker, events, _, _) = worker();
        worker.capture = None;
        let mut row = own_message("not-sent", 1700000000);
        row.status = Delivery::Pending;
        let chat = row.chat.clone();
        let raw = wa::Message::text("Do not lose this").encode_to_vec();
        assert!(!worker.store_message(row, Some(raw), None));
        assert!(worker.archive.message(&chat, "not-sent").unwrap().is_none());
        assert!(
            events
                .try_iter()
                .any(|event| matches!(event, Event::Error(_)))
        );
    }

    #[test]
    fn a_mutable_chat_deletion_does_not_remove_the_permanent_original() {
        let (mut worker, _, _, _) = worker();
        let mut row = own_message("retained", 1700000000);
        row.status = Delivery::Pending;
        let chat = row.chat.clone();
        assert!(worker.store_message(row, Some(wa::Message::text("hi").encode_to_vec()), None));
        worker
            .archive
            .set_content(&chat, "retained", &Content::Revoked, false)
            .unwrap();
        worker.archive.clear().unwrap();
        let journal = worker.capture.as_ref().unwrap().reader().unwrap();
        let text: String = journal
            .query_row(
                "SELECT text FROM events WHERE message_id='retained'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(text, "hi");
    }

    #[tokio::test]
    async fn an_old_prepared_attachment_cannot_enter_a_new_account() {
        let (mut worker, events, _, _) = worker();
        worker.privacy_generation = 10;
        let row = own_message("old-upload", 1700000000);
        let chat = row.chat.clone();
        worker
            .handle_command(Command::Outbound {
                generation: 9,
                chat: chat.clone(),
                row: Box::new(row),
                raw: wa::Message::text("old upload").encode_to_vec(),
                turn: None,
            })
            .await;
        assert!(
            worker
                .archive
                .message(&chat, "old-upload")
                .unwrap()
                .is_none()
        );
        assert!(events.try_iter().next().is_none());
    }

    #[test]
    fn separate_identical_action_attempts_keep_distinct_ids() {
        let first = action_event(
            "edit_requested",
            "1@s.whatsapp.net",
            "target",
            "A".into(),
            vec![],
        );
        let second = action_event(
            "edit_requested",
            "1@s.whatsapp.net",
            "target",
            "A".into(),
            vec![],
        );
        assert_ne!(first.event_id, second.event_id);
        assert_eq!(first.target_id, second.target_id);
    }

    #[tokio::test]
    async fn committed_batches_materialize_without_a_second_capture_write() {
        for committed in [true, false] {
            let (mut worker, events, _, _) = worker();
            let chat = own_message("fixture", 1_700_000_000).chat;
            // A captured batch remains valid if storage becomes unavailable
            // between its durable hook and the worker's materializer.
            worker.capture = None;
            let info = wa_events::InboundMessage::builder()
                .message(Arc::new(wa::Message::text("Already committed")))
                .info(Arc::new(MessageInfo {
                    id: "received".into(),
                    source: MessageSource {
                        chat: chat.parse().unwrap(),
                        sender: chat.parse().unwrap(),
                        ..Default::default()
                    },
                    timestamp: whatsapp_rust::wacore::time::from_secs(1_700_000_000).unwrap(),
                    ..Default::default()
                }))
                .build();
            let batch = wa_events::MessageBatch::builder()
                .messages(Arc::from([info]))
                .origin(wa_events::BatchOrigin::Live)
                .hook_committed(committed)
                .build();
            worker
                .handle_wa_event(Arc::new(wa_events::Event::Messages(batch)))
                .await;
            assert_eq!(
                worker.archive.message(&chat, "received").unwrap().is_some(),
                committed,
                "event-only recovery still requires a successful capture"
            );
            assert_eq!(
                events
                    .try_iter()
                    .any(|event| matches!(event, Event::Error(_))),
                !committed,
            );
        }
    }
}
