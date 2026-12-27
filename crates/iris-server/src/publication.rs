//! Server-owned publication of durable committed-ingest records.
//!
//! The HTTP ingest handler is one writer, not the notification authority. This
//! module owns one scanner per server process: it reads durable
//! [`IngestedCommit`](iris_core::IngestedCommit) records after the persisted
//! checkpoint, resolves each record through
//! [`IngestedInboxReader`](iris_core::IngestedInboxReader), hands the exact
//! normalized messages to the single process-local
//! [`ReplayBroker`](crate::replay_broker::ReplayBroker), and only then
//! advances the checkpoint. A commit written by an independent CLI/MCP process
//! sharing the store is therefore published without an HTTP hook.
//!
//! This is an at-least-once handoff to a bounded, restart-expiring broker, not
//! a durable SSE subscription guarantee. A crash after handoff but before the
//! checkpoint write may re-offer a commit; consumers deduplicate by stable
//! message ID. Durable history remains the recovery authority.

use std::{sync::Arc, time::Duration};

use iris_core::{IngestStore, Result};
use tracing::{debug, warn};

use crate::replay_broker::{INBOX_EVENT_SOURCE, ReplayBroker};

/// Default scanner cadence between durable publication scans.
pub const DEFAULT_PUBLICATION_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Minimum accepted scanner cadence (a zero interval would spin).
pub const MIN_PUBLICATION_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Validated committed-ingest publication settings.
#[derive(Debug, Clone, Copy)]
pub struct IngestPublicationSettings {
    /// Time between durable publication scans.
    pub poll_interval: Duration,
}

impl Default for IngestPublicationSettings {
    fn default() -> Self {
        Self {
            poll_interval: DEFAULT_PUBLICATION_POLL_INTERVAL,
        }
    }
}

impl IngestPublicationSettings {
    /// Build settings, rejecting a cadence below the fixed minimum bound.
    ///
    /// # Errors
    /// Returns [`iris_core::IrisError::Config`] when `poll_interval` is below
    /// 10ms (a zero or near-zero interval would spin the scan loop).
    pub fn new(poll_interval: Duration) -> Result<Self> {
        if poll_interval < MIN_PUBLICATION_POLL_INTERVAL {
            return Err(iris_core::IrisError::Config(
                "ingest publication poll_interval must be at least 10ms".into(),
            ));
        }
        Ok(Self { poll_interval })
    }
}

/// One server-owned durable-commit scanner/publisher.
#[derive(Clone)]
pub struct IngestPublisher {
    store: Arc<dyn IngestStore>,
    broker: ReplayBroker,
    settings: IngestPublicationSettings,
}

impl IngestPublisher {
    /// Build a publisher over one durable store and the server's single broker.
    #[must_use]
    pub fn new(
        store: Arc<dyn IngestStore>,
        broker: ReplayBroker,
        settings: IngestPublicationSettings,
    ) -> Self {
        Self {
            store,
            broker,
            settings,
        }
    }

    /// Scan and hand off every resolvable committed transaction after the
    /// persisted checkpoint, in durable generation order.
    ///
    /// An unresolved commit leaves the checkpoint unchanged and stops this
    /// scan; the next scan retries it. Returns the number of commits handed
    /// off.
    ///
    /// # Errors
    /// Returns storage/reader errors; callers log them and retry on the next
    /// cadence rather than advancing the checkpoint.
    pub async fn publish_pending(&self) -> Result<usize> {
        let mut checkpoint = self.store.publication_checkpoint().await?;
        let commits = self.store.ingested_commits_after(checkpoint).await?;
        let mut published = 0;
        for commit in commits {
            if commit.commit_generation <= checkpoint {
                continue;
            }
            let Some(messages) = self.store.resolve_ingested_commit(&commit).await? else {
                debug!(
                    source = commit.source,
                    replay_key = commit.replay_key,
                    generation = commit.commit_generation,
                    "committed ingest is not yet resolvable; leaving publication checkpoint unchanged"
                );
                break;
            };
            for message in messages {
                self.broker.append(INBOX_EVENT_SOURCE, message);
            }
            self.store
                .advance_publication_checkpoint(commit.commit_generation)
                .await?;
            checkpoint = commit.commit_generation;
            published += 1;
        }
        Ok(published)
    }

    /// Rescan on the validated cadence until the process ends.
    ///
    /// The first scan runs after one cadence interval so a restarted server
    /// has a deterministic window in which a new subscriber can register
    /// before outstanding commits are re-offered.
    pub async fn run_forever(self) {
        loop {
            tokio::time::sleep(self.settings.poll_interval).await;
            if let Err(error) = self.publish_pending().await {
                warn!(%error, "committed-ingest publication scan failed");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::{TimeZone, Utc};
    use iris_core::{
        IngestBatch, IngestMutation, IngestScope, IngestScopeRegistration, IngestScopeRegistry,
        IngestStore, IngestedInboxReader, Message, MessageKind, Thread, ingested_contact,
        ingested_message, ingested_thread,
    };
    use iris_storage::LocalFsIngestStore;
    use serde_json::json;
    use uuid::Uuid;

    use super::*;

    fn scope() -> IngestScope {
        IngestScope::new("alpha", "install-pub").unwrap()
    }

    fn registry() -> IngestScopeRegistry {
        IngestScopeRegistry::new(
            [IngestScopeRegistration {
                scope: scope(),
                registration_id: "reg-pub".into(),
            }],
            [],
        )
        .unwrap()
    }

    fn thread() -> Thread {
        let thread = ingested_thread(
            &scope(),
            "chat-1",
            Some("chat-1".into()),
            vec![],
            Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
            json!({}),
        )
        .unwrap();
        assert_eq!(
            thread.id,
            Uuid::from_u128(0x06b3e343_a556_5435_a963_062dd8a724fe)
        );
        thread
    }

    fn message() -> Message {
        let message = ingested_message(
            &scope(),
            "chat-1",
            "m-1",
            ingested_contact(&scope(), "actor-1", Some("actor".into()), None, json!({})).unwrap(),
            MessageKind::Text,
            "hello".into(),
            vec![],
            Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
            false,
            json!({}),
        )
        .unwrap();
        assert_eq!(
            message.id,
            Uuid::from_u128(0x8f600e55_8943_5ec7_8d71_8d469ea2c190)
        );
        message
    }

    fn batch() -> IngestBatch {
        IngestBatch {
            source: "alpha".into(),
            installation_id: "install-pub".into(),
            replay_key: "event-1".into(),
            mutations: vec![
                IngestMutation::UpsertThread(thread()),
                IngestMutation::AppendMessage(message()),
            ],
            cursor: None,
            audit: None,
        }
    }

    fn publisher(store: Arc<LocalFsIngestStore>) -> IngestPublisher {
        let store: Arc<dyn IngestStore> = store;
        IngestPublisher::new(
            store,
            ReplayBroker::new(),
            IngestPublicationSettings::default(),
        )
    }

    #[tokio::test]
    async fn unresolved_commit_does_not_advance_and_is_reoffered_when_resolvable() {
        let temp = tempfile::tempdir().unwrap();
        let store = Arc::new(LocalFsIngestStore::new(temp.path(), registry()));
        store.apply_batch(batch()).await.unwrap();
        let publisher = publisher(store.clone());

        // Simulate a commit whose referenced message is not yet visible by
        // removing the message from the durable snapshot while retaining the
        // publication record.
        let state_path = temp.path().join("ingest-state.json");
        let original = std::fs::read(&state_path).unwrap();
        let mut value: serde_json::Value = serde_json::from_slice(&original).unwrap();
        let removed = value["messages"].as_array_mut().unwrap().pop();
        assert!(removed.is_some());
        std::fs::write(&state_path, serde_json::to_vec(&value).unwrap()).unwrap();

        assert_eq!(publisher.publish_pending().await.unwrap(), 0);
        assert_eq!(store.publication_checkpoint().await.unwrap(), 0);

        // Restore the complete snapshot: the same durable commit resolves and
        // is handed off exactly once, then the checkpoint advances.
        std::fs::write(&state_path, original).unwrap();
        assert_eq!(publisher.publish_pending().await.unwrap(), 1);
        assert_eq!(store.publication_checkpoint().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn matching_replay_and_already_present_do_not_republish() {
        let temp = tempfile::tempdir().unwrap();
        let store = Arc::new(LocalFsIngestStore::new(temp.path(), registry()));
        store.apply_batch(batch()).await.unwrap();
        let publisher = publisher(store.clone());
        assert_eq!(publisher.publish_pending().await.unwrap(), 1);
        assert_eq!(publisher.publish_pending().await.unwrap(), 0);

        // Exact replay and a same-message no-op create no new outbox record.
        store.apply_batch(batch()).await.unwrap();
        let no_op = IngestBatch {
            source: "alpha".into(),
            installation_id: "install-pub".into(),
            replay_key: "event-2".into(),
            mutations: vec![IngestMutation::AppendMessage(message())],
            cursor: None,
            audit: None,
        };
        assert_eq!(
            store.apply_batch(no_op).await.unwrap(),
            iris_core::IngestOutcome::AlreadyPresent
        );
        assert_eq!(publisher.publish_pending().await.unwrap(), 0);
        assert_eq!(store.publication_checkpoint().await.unwrap(), 1);
    }
}
