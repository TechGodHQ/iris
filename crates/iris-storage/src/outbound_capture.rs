//! Durable outbound capture writer over the local ingest snapshot.
//!
//! The writer turns one validated [`iris_core::OutboundCapture`] into the
//! canonical ingest batch and commits it under the same exclusive lock and
//! atomic rename boundary as every other ingest transaction. A matching
//! capture is a no-op, an immutable-payload conflict writes nothing, and an
//! archived thread is rejected before any write. The ingest snapshot schema is
//! unchanged.

use std::fs;

use async_trait::async_trait;
use iris_core::{
    IngestOutcome, IrisError, OutboundCapture, OutboundCaptureConflict, OutboundCaptureOutcome,
    OutboundCaptureWriter, Result,
};

use crate::LocalFsIngestStore;

impl LocalFsIngestStore {
    fn capture_outbound_sync(&self, capture: OutboundCapture) -> Result<OutboundCaptureOutcome> {
        let scope = capture.identity().scope.clone();
        let replay_key = capture.identity().replay_key.clone();
        let message_id = capture.message().id;
        let message = capture.message().clone();
        let batch = capture.into_batch();
        let batch_hash = batch.canonical_hash()?;
        let registration_id = self
            .registry()
            .registration_id(&scope)
            .ok_or_else(|| {
                IrisError::Config(format!(
                    "ingest scope is not declared: {}/{}",
                    scope.source, scope.installation_id
                ))
            })?
            .to_owned();

        fs::create_dir_all(self.root())
            .map_err(|error| IrisError::Storage(format!("create ingest root: {error}")))?;
        let lock = self.lock_exclusive()?;
        let result = (|| {
            let mut state = self.read_state_locked()?;
            if let Some(existing) = state
                .scope_registrations
                .get(&scope.source)
                .and_then(|scopes| scopes.get(&scope.installation_id))
                && existing.as_str() != registration_id
            {
                return Err(IrisError::ScopeRegistrationConflict {
                    scope_source: scope.source.clone(),
                    installation_id: scope.installation_id.clone(),
                });
            }
            if let Some(existing) = state
                .replays
                .get(&scope.source)
                .and_then(|scopes| scopes.get(&scope.installation_id))
                .and_then(|replays| replays.get(&replay_key))
            {
                return Ok(if existing.hash == batch_hash {
                    OutboundCaptureOutcome::AlreadyCaptured { message_id }
                } else {
                    OutboundCaptureOutcome::Conflict {
                        message_id,
                        conflict: OutboundCaptureConflict::ReplayKeyReused,
                    }
                });
            }
            if let Some(existing) = state.messages.iter().find(|stored| stored.id == message_id) {
                return Ok(if *existing == message {
                    OutboundCaptureOutcome::AlreadyCaptured { message_id }
                } else {
                    OutboundCaptureOutcome::Conflict {
                        message_id,
                        conflict: OutboundCaptureConflict::ImmutablePayload,
                    }
                });
            }
            let outcome = self.apply_locked(&mut state, batch, &registration_id)?;
            Ok(match outcome {
                IngestOutcome::Applied { committed_at } => OutboundCaptureOutcome::Captured {
                    message_id,
                    commit_generation: state.generation,
                    committed_at,
                },
                IngestOutcome::AlreadyApplied { .. } | IngestOutcome::AlreadyPresent => {
                    OutboundCaptureOutcome::AlreadyCaptured { message_id }
                }
                IngestOutcome::ReplayConflict => OutboundCaptureOutcome::Conflict {
                    message_id,
                    conflict: OutboundCaptureConflict::ReplayKeyReused,
                },
                IngestOutcome::MessageConflict => OutboundCaptureOutcome::Conflict {
                    message_id,
                    conflict: OutboundCaptureConflict::ImmutablePayload,
                },
                IngestOutcome::ArchivedThread => {
                    OutboundCaptureOutcome::ArchivedThread { message_id }
                }
            })
        })();
        let _ = lock.unlock();
        result
    }
}

#[async_trait]
impl OutboundCaptureWriter for LocalFsIngestStore {
    async fn capture_outbound(&self, capture: OutboundCapture) -> Result<OutboundCaptureOutcome> {
        self.capture_outbound_sync(capture)
    }
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};
    use iris_core::{
        AcceptedOutboundResult, Attachment, AttachmentContentStatus, AuditAction, AuditEvent,
        Contact, DEFAULT_RETAINED_ACCESS_SCOPE, IngestBatch, IngestMutation, IngestScope,
        IngestScopeRegistration, IngestScopeRegistry, IngestStore, IngestedInboxReader,
        IngestedInboxSnapshot, Message, MessageKind, OutboundCaptureIdentity, RetainedOperation,
        RetainedPage, RetainedQuery, RetainedQueryResult, Thread,
    };
    use serde_json::json;
    use uuid::Uuid;

    use super::*;
    use crate::ingest::read_state;

    fn scope(source: &str, installation: &str) -> IngestScope {
        IngestScope::new(source, installation).unwrap()
    }

    fn registry(scopes: &[(&str, &str)]) -> IngestScopeRegistry {
        let registrations = scopes
            .iter()
            .map(|(source, installation)| IngestScopeRegistration {
                scope: scope(source, installation),
                registration_id: format!("reg-{source}-{installation}"),
            })
            .collect::<Vec<_>>();
        IngestScopeRegistry::new(registrations, []).unwrap()
    }

    fn store(temp: &tempfile::TempDir, scopes: &[(&str, &str)]) -> LocalFsIngestStore {
        LocalFsIngestStore::new(temp.path(), registry(scopes))
    }

    fn provider_contact(source: &str, source_id: &str, display_name: &str) -> Contact {
        Contact {
            id: Uuid::new_v4(),
            source: source.into(),
            provider_instance: None,
            source_id: source_id.into(),
            display_name: Some(display_name.into()),
            avatar_url: None,
            metadata: json!({}),
        }
    }

    fn accepted(
        scope: &IngestScope,
        thread_source_id: &str,
        occurrence_id: &str,
        body: &str,
        seconds: i64,
        attachments: Vec<Attachment>,
        with_audit: bool,
    ) -> AcceptedOutboundResult {
        let timestamp = Utc.timestamp_opt(seconds, 0).unwrap();
        AcceptedOutboundResult {
            message: Message {
                id: Uuid::new_v4(),
                thread_id: Uuid::new_v4(),
                source: scope.source.clone(),
                source_id: occurrence_id.into(),
                sender: provider_contact(&scope.source, "self", "You"),
                kind: MessageKind::Text,
                body: body.into(),
                attachments,
                timestamp,
                is_outbound: true,
                metadata: json!({"provider": "fixture"}),
            },
            thread: Thread {
                id: Uuid::new_v4(),
                source: scope.source.clone(),
                provider_instance: Some("raw-instance".into()),
                source_id: thread_source_id.into(),
                title: Some("Chat".into()),
                participants: vec![
                    provider_contact(&scope.source, "self", "You"),
                    provider_contact(&scope.source, "bob", "Bob"),
                ],
                last_message_at: timestamp,
                unread_count: None,
                metadata: json!({}),
            },
            contacts: vec![
                provider_contact(&scope.source, "self", "You"),
                provider_contact(&scope.source, "bob", "Bob"),
            ],
            audit: with_audit.then(|| AuditEvent {
                action: AuditAction::Send,
                provider: scope.source.clone(),
                source_id: Some(occurrence_id.into()),
                timestamp,
                metadata: json!({"operation": "send_message"}),
                caller: None,
            }),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn capture_with(
        scope: &IngestScope,
        thread_source_id: &str,
        occurrence_id: &str,
        body: &str,
        seconds: i64,
        attachments: Vec<Attachment>,
        with_audit: bool,
        replay_key: &str,
    ) -> OutboundCapture {
        let identity = OutboundCaptureIdentity::new(
            scope.clone(),
            thread_source_id,
            occurrence_id,
            replay_key,
        )
        .unwrap();
        OutboundCapture::new(
            identity,
            accepted(
                scope,
                thread_source_id,
                occurrence_id,
                body,
                seconds,
                attachments,
                with_audit,
            ),
        )
        .unwrap()
    }

    fn capture(
        scope: &IngestScope,
        thread_source_id: &str,
        occurrence_id: &str,
        body: &str,
        seconds: i64,
    ) -> OutboundCapture {
        capture_with(
            scope,
            thread_source_id,
            occurrence_id,
            body,
            seconds,
            vec![],
            true,
            &format!("replay-{occurrence_id}"),
        )
    }

    async fn message_page(store: &LocalFsIngestStore, thread_id: Uuid) -> RetainedPage<Message> {
        let result = store
            .retained_page(RetainedQuery {
                operation: RetainedOperation::Messages { thread_id },
                limit: 50,
                cursor: None,
                access_scope: DEFAULT_RETAINED_ACCESS_SCOPE.into(),
                allowed_provider_instances: None,
            })
            .await
            .unwrap();
        match result {
            RetainedQueryResult::Messages(page) => page,
            other => panic!("expected messages page, got {other:?}"),
        }
    }

    async fn snapshot(store: &LocalFsIngestStore) -> IngestedInboxSnapshot {
        store.ingested_snapshot().await.unwrap()
    }

    #[tokio::test]
    async fn accepted_text_is_retained_at_the_storage_boundary() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, &[("telegram", "ops")]);
        let scope = scope("telegram", "ops");
        let first_capture = capture(&scope, "chat-7", "m-1", "hello", 1_700_000_000);
        let message_id = first_capture.message().id;
        let thread_id = first_capture.thread().id;

        let outcome = store.capture_outbound(first_capture).await.unwrap();
        assert!(matches!(
            outcome,
            OutboundCaptureOutcome::Captured {
                message_id: captured,
                commit_generation: 1,
                ..
            } if captured == message_id
        ));

        let committed = snapshot(&store).await;
        assert_eq!(committed.commit_generation, 1);
        assert_eq!(committed.messages.len(), 1);
        let message = &committed.messages[0];
        assert_eq!(message.id, message_id);
        assert_eq!(message.body, "hello");
        assert!(message.is_outbound);
        assert_eq!(
            message.timestamp,
            Utc.timestamp_opt(1_700_000_000, 0).unwrap()
        );
        assert_eq!(message.metadata["session_id"], "chat-7");
        assert_eq!(message.metadata["occurrence_id"], "m-1");
        assert_eq!(committed.threads.len(), 1);
        assert_eq!(committed.threads[0].id, thread_id);
        assert_eq!(committed.threads[0].last_message_at, message.timestamp);

        let page = message_page(&store, thread_id).await;
        assert_eq!(page.items, vec![message.clone()]);
        assert_eq!(page.snapshot.commit_generation, 1);

        let replay = capture(&scope, "chat-7", "m-1", "hello", 1_700_000_000);
        let outcome = store.capture_outbound(replay).await.unwrap();
        assert_eq!(
            outcome,
            OutboundCaptureOutcome::AlreadyCaptured { message_id }
        );
        let after = snapshot(&store).await;
        assert_eq!(after.commit_generation, 1);
        assert_eq!(after.commits.len(), 1);
        assert_eq!(after.messages.len(), 1);
    }

    #[tokio::test]
    async fn same_type_instances_remain_isolated() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, &[("telegram", "ops-a"), ("telegram", "ops-b")]);
        let first = capture(&scope("telegram", "ops-a"), "chat-7", "m-1", "from a", 10);
        let second = capture(&scope("telegram", "ops-b"), "chat-7", "m-1", "from b", 10);
        assert_ne!(first.message().id, second.message().id);
        assert_ne!(first.thread().id, second.thread().id);
        let first_thread = first.thread().id;
        let second_thread = second.thread().id;

        assert!(matches!(
            store.capture_outbound(first).await.unwrap(),
            OutboundCaptureOutcome::Captured {
                commit_generation: 1,
                ..
            }
        ));
        assert!(matches!(
            store.capture_outbound(second).await.unwrap(),
            OutboundCaptureOutcome::Captured {
                commit_generation: 2,
                ..
            }
        ));

        let first_page = message_page(&store, first_thread).await;
        let second_page = message_page(&store, second_thread).await;
        assert_eq!(first_page.items.len(), 1);
        assert_eq!(second_page.items.len(), 1);
        assert_eq!(first_page.items[0].body, "from a");
        assert_eq!(second_page.items[0].body, "from b");
        assert_ne!(first_page.items[0].id, second_page.items[0].id);

        let snapshot = snapshot(&store).await;
        assert_eq!(snapshot.messages.len(), 2);
        assert_eq!(snapshot.threads.len(), 2);
        let instances = snapshot
            .threads
            .iter()
            .map(|thread| thread.provider_instance.clone().unwrap())
            .collect::<Vec<_>>();
        assert_ne!(instances[0], instances[1]);
    }

    #[tokio::test]
    async fn equal_bodies_do_not_deduplicate_distinct_occurrences() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, &[("telegram", "ops")]);
        let scope = scope("telegram", "ops");
        let first = capture(&scope, "chat-7", "m-1", "same body", 10);
        let second = capture(&scope, "chat-7", "m-2", "same body", 10);
        assert_ne!(first.message().id, second.message().id);
        let thread_id = first.thread().id;

        store.capture_outbound(first).await.unwrap();
        store.capture_outbound(second).await.unwrap();

        let page = message_page(&store, thread_id).await;
        assert_eq!(page.items.len(), 2);
        assert_ne!(page.items[0].id, page.items[1].id);
        assert_eq!(page.items[0].body, "same body");
        assert_eq!(page.items[1].body, "same body");
        assert_eq!(snapshot(&store).await.messages.len(), 2);
    }

    #[tokio::test]
    async fn conflicting_replay_writes_nothing() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, &[("telegram", "ops")]);
        let scope = scope("telegram", "ops");
        let first = capture(&scope, "chat-7", "m-1", "first", 10);
        let message_id = first.message().id;
        let thread_id = first.thread().id;
        store.capture_outbound(first).await.unwrap();

        let same_replay = capture(&scope, "chat-7", "m-1", "different", 20);
        let outcome = store.capture_outbound(same_replay).await.unwrap();
        assert_eq!(
            outcome,
            OutboundCaptureOutcome::Conflict {
                message_id,
                conflict: OutboundCaptureConflict::ReplayKeyReused,
            }
        );

        let different_replay = capture_with(
            &scope,
            "chat-7",
            "m-1",
            "different",
            20,
            vec![],
            true,
            "replay-other",
        );
        let outcome = store.capture_outbound(different_replay).await.unwrap();
        assert_eq!(
            outcome,
            OutboundCaptureOutcome::Conflict {
                message_id,
                conflict: OutboundCaptureConflict::ImmutablePayload,
            }
        );

        let after = snapshot(&store).await;
        assert_eq!(after.commit_generation, 1);
        assert_eq!(after.messages.len(), 1);
        assert_eq!(after.messages[0].body, "first");
        assert_eq!(
            after.messages[0].timestamp,
            Utc.timestamp_opt(10, 0).unwrap()
        );
        assert_eq!(after.commits.len(), 1);
        let state = read_state(&store.state_path()).unwrap();
        assert_eq!(state.audit.len(), 1);
        let page = message_page(&store, thread_id).await;
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].body, "first");
        assert_eq!(page.coverage.as_of_generation, 1);
    }

    #[tokio::test]
    async fn thread_timestamp_is_atomic() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, &[("telegram", "ops")]);
        let scope = scope("telegram", "ops");
        let first = capture(&scope, "chat-7", "m-1", "one", 10);
        let thread_id = first.thread().id;
        store.capture_outbound(first).await.unwrap();

        let first_snapshot = snapshot(&store).await;
        assert_eq!(first_snapshot.commit_generation, 1);
        assert_eq!(first_snapshot.messages.len(), 1);
        assert_eq!(
            first_snapshot.threads[0].last_message_at,
            first_snapshot.messages[0].timestamp
        );

        let second = capture(&scope, "chat-7", "m-2", "two", 20);
        store.capture_outbound(second).await.unwrap();
        let second_snapshot = snapshot(&store).await;
        assert_eq!(second_snapshot.commit_generation, 2);
        assert_eq!(second_snapshot.messages.len(), 2);
        assert_eq!(
            second_snapshot.threads[0].last_message_at,
            Utc.timestamp_opt(20, 0).unwrap()
        );
        let page = message_page(&store, thread_id).await;
        assert_eq!(
            page.items
                .iter()
                .map(|message| message.timestamp)
                .collect::<Vec<_>>(),
            vec![
                Utc.timestamp_opt(10, 0).unwrap(),
                Utc.timestamp_opt(20, 0).unwrap()
            ]
        );
    }

    #[tokio::test]
    async fn attachment_coverage_is_honest() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, &[("telegram", "ops")]);
        let scope = scope("telegram", "ops");
        let durable = Attachment {
            id: Uuid::new_v4(),
            mime_type: "image/png".into(),
            url: format!("iris://attachment/{}", Uuid::new_v4()),
            filename: Some("photo.png".into()),
            size: Some(3),
        };
        let referenced = Attachment {
            id: Uuid::new_v4(),
            mime_type: "image/jpeg".into(),
            url: "https://example.invalid/photo.jpg".into(),
            filename: None,
            size: None,
        };
        let capture = capture_with(
            &scope,
            "chat-7",
            "m-1",
            "attachments",
            10,
            vec![durable.clone(), referenced.clone()],
            true,
            "replay-m-1",
        );
        let thread_id = capture.thread().id;
        store.capture_outbound(capture).await.unwrap();

        let page = message_page(&store, thread_id).await;
        assert_eq!(
            page.items[0].attachments,
            vec![durable, referenced],
            "exact attachment references must be preserved"
        );
        assert_eq!(
            page.coverage.attachment_content,
            AttachmentContentStatus::Mixed
        );
    }

    #[tokio::test]
    async fn archived_thread_is_rejected_before_any_write() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp, &[("telegram", "ops")]);
        let scope = scope("telegram", "ops");
        let first = capture(&scope, "chat-7", "m-1", "one", 10);
        store.capture_outbound(first).await.unwrap();
        let before = snapshot(&store).await;

        store
            .apply_batch(IngestBatch {
                source: "telegram".into(),
                installation_id: "ops".into(),
                replay_key: "archive-1".into(),
                mutations: vec![IngestMutation::ArchiveThread {
                    source: "telegram".into(),
                    installation_id: "ops".into(),
                    session_id: "chat-7".into(),
                }],
                cursor: None,
                audit: None,
            })
            .await
            .unwrap();
        let archived = snapshot(&store).await;
        assert_eq!(archived.messages.len(), 1);

        let second = capture(&scope, "chat-7", "m-2", "two", 20);
        let outcome = store.capture_outbound(second).await.unwrap();
        assert!(matches!(
            outcome,
            OutboundCaptureOutcome::ArchivedThread { .. }
        ));
        let after = snapshot(&store).await;
        assert_eq!(after.commit_generation, archived.commit_generation);
        assert_eq!(after.messages.len(), 1);
        assert_eq!(before.messages.len(), 1);
    }
}
