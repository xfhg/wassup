//! Keeps the first receipt behind account-owned capture initialization.

use std::sync::{Arc, Weak};

use anyhow::{Result, bail};
use tokio::sync::watch;
use whatsapp_rust::InboundDurabilityHook;
use whatsapp_rust::prelude::Client;
use whatsapp_rust::types::events::InboundMessage;

use crate::capture::Capture;

#[derive(Clone)]
enum State {
    Waiting,
    Ready(Arc<Capture>),
    Failed,
    Retired(Option<Weak<Capture>>),
}

/// One bot lifetime, including its automatic network reconnects. A new bot
/// always gets a new gate even when it belongs to the same account session.
pub(in crate::backend::worker) struct CaptureGate {
    session: u64,
    state: watch::Sender<State>,
}

impl CaptureGate {
    pub(in crate::backend::worker) fn new(session: u64) -> Self {
        Self {
            session,
            state: watch::channel(State::Waiting).0,
        }
    }

    pub(in crate::backend::worker) fn belongs_to(&self, session: u64) -> bool {
        self.session == session
    }

    pub(in crate::backend::worker) fn is_waiting(&self) -> bool {
        matches!(*self.state.borrow(), State::Waiting)
    }

    pub(in crate::backend::worker) fn is_ready(&self) -> bool {
        matches!(*self.state.borrow(), State::Ready(_))
    }

    pub(in crate::backend::worker) fn ready(&self, capture: Arc<Capture>) -> bool {
        self.state.send_if_modified(|state| {
            if !matches!(state, State::Waiting) {
                return false;
            }
            *state = State::Ready(capture);
            true
        })
    }

    pub(in crate::backend::worker) fn fail(&self) {
        self.state.send_if_modified(|state| {
            if matches!(state, State::Retired(_)) {
                return false;
            }
            *state = State::Failed;
            true
        });
    }

    pub(in crate::backend::worker) fn retire(&self) {
        self.state.send_if_modified(|state| {
            let capture = match state {
                State::Retired(_) => return false,
                State::Ready(capture) => Some(Arc::downgrade(capture)),
                State::Waiting | State::Failed => None,
            };
            *state = State::Retired(capture);
            true
        });
    }

    pub(super) fn owns_capture(&self, current: &Arc<Capture>) -> bool {
        match &*self.state.borrow() {
            State::Ready(capture) => Arc::ptr_eq(capture, current),
            State::Retired(Some(capture)) => Weak::ptr_eq(capture, &Arc::downgrade(current)),
            _ => false,
        }
    }

    async fn capture(&self) -> Result<Arc<Capture>> {
        let mut state = self.state.subscribe();
        loop {
            match state.borrow_and_update().clone() {
                State::Ready(capture) => return Ok(capture),
                State::Failed => bail!("Capture initialization failed; reconnect to retry"),
                State::Retired(_) => bail!("Capture belongs to a stopped connection"),
                State::Waiting => {}
            }
            state.changed().await?;
        }
    }
}

#[async_trait::async_trait]
impl InboundDurabilityHook for CaptureGate {
    async fn on_messages(&self, client: Arc<Client>, batch: &[InboundMessage]) -> Result<()> {
        let shutdown = client.shutdown_signal();
        tokio::select! {
            biased;
            _ = whatsapp_rust::wacore::runtime::wait_for_shutdown(&shutdown) => {
                bail!("Capture connection stopped before commit")
            }
            result = async {
                let capture = self.capture().await?;
                capture.on_messages(client.clone(), batch).await?;
                // A retired in-flight write can finish only in its old journal.
                // Its result must never release the next connection's receipts.
                anyhow::ensure!(self.is_ready(), "Capture connection retired during commit");
                Ok(())
            } => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use whatsapp_rust::prelude::{Bot, MessageBuilderExt, wa};
    use whatsapp_rust::store::SqliteStore;
    use whatsapp_rust::types::message::{MessageInfo, MessageSource};

    fn message(id: &str) -> InboundMessage {
        InboundMessage::builder()
            .message(Arc::new(wa::Message::text("Synthetic first receipt")))
            .info(Arc::new(MessageInfo {
                id: id.into(),
                source: MessageSource {
                    chat: "15550001@s.whatsapp.net".parse().unwrap(),
                    sender: "15550001@s.whatsapp.net".parse().unwrap(),
                    ..Default::default()
                },
                timestamp: whatsapp_rust::wacore::time::from_secs(1_700_000_000).unwrap(),
                ..Default::default()
            }))
            .build()
    }

    async fn bot(root: &std::path::Path, gate: Arc<CaptureGate>) -> Bot {
        let store = SqliteStore::open(root.join("session.db").to_str().unwrap())
            .await
            .unwrap();
        // Build validates the installed hook and backend; never connect.
        Bot::builder()
            .with_backend(store)
            .with_inbound_durability_hook_arc(gate)
            .build()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn first_inbound_waits_for_capture_and_replay_is_deduplicated() {
        let root = tempfile::tempdir().unwrap();
        let gate = Arc::new(CaptureGate::new(7));
        let bot = bot(root.path(), gate.clone()).await;
        let batch = [message("first")];
        let overlapping = [message("first"), message("second")];
        let mut pending = std::pin::pin!(async {
            tokio::join!(
                gate.on_messages(bot.client(), &batch),
                gate.on_messages(bot.client(), &overlapping),
            )
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut pending)
                .await
                .is_err()
        );
        assert!(!root.path().join("capture").exists());
        let capture = Capture::open(&root.path().join("capture"), "fixture").unwrap();
        assert!(gate.ready(capture.clone()));
        let (first, second) = pending.await;
        first.unwrap();
        second.unwrap();
        gate.on_messages(bot.client(), &batch).await.unwrap();
        gate.on_messages(bot.client(), &[message("first"), message("second")])
            .await
            .unwrap();
        assert_eq!(capture.saved_messages(None, 10).unwrap().messages.len(), 2);
        assert!(gate.belongs_to(7));
        assert!(!gate.belongs_to(8));
    }

    #[tokio::test]
    async fn failed_and_retired_gates_wake_first_receipts_without_success() {
        for failed in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let gate = Arc::new(CaptureGate::new(0));
            let bot = bot(root.path(), gate.clone()).await;
            let batch = [message("unacknowledged")];
            let mut pending = std::pin::pin!(gate.on_messages(bot.client(), &batch));
            assert!(
                tokio::time::timeout(Duration::from_millis(10), &mut pending)
                    .await
                    .is_err()
            );
            if failed {
                gate.fail();
            } else {
                gate.retire();
            }
            assert!(pending.await.is_err());
            let capture = Capture::open(&root.path().join("capture"), "fixture").unwrap();
            assert!(!gate.ready(capture.clone()));
            assert!(gate.on_messages(bot.client(), &batch).await.is_err());
            assert!(
                capture
                    .saved_messages(None, 10)
                    .unwrap()
                    .messages
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn cancelling_a_wait_does_not_commit_or_poison_the_next_delivery() {
        let root = tempfile::tempdir().unwrap();
        let gate = Arc::new(CaptureGate::new(0));
        let bot = bot(root.path(), gate.clone()).await;
        let batch = [message("retry")];
        assert!(
            tokio::time::timeout(
                Duration::from_millis(10),
                gate.on_messages(bot.client(), &batch)
            )
            .await
            .is_err()
        );
        assert!(!root.path().join("capture").exists());
        let capture = Capture::open(&root.path().join("capture"), "fixture").unwrap();
        assert!(gate.ready(capture.clone()));
        gate.on_messages(bot.client(), &batch).await.unwrap();
        assert_eq!(capture.saved_messages(None, 10).unwrap().messages.len(), 1);
    }

    #[tokio::test]
    async fn client_shutdown_cancels_a_waiting_receipt() {
        let root = tempfile::tempdir().unwrap();
        let gate = Arc::new(CaptureGate::new(0));
        let bot = bot(root.path(), gate.clone()).await;
        let batch = [message("shutdown")];
        let mut pending = std::pin::pin!(gate.on_messages(bot.client(), &batch));
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut pending)
                .await
                .is_err()
        );
        bot.client().signal_shutdown_sync();
        assert!(pending.await.is_err());
        assert!(!root.path().join("capture").exists());
    }
}
