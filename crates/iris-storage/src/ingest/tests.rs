//! Sparse-scope and v0-migration fixtures for the `LocalFs` ingest backend.

use chrono::TimeZone;
use iris_core::{
    AuditAction, AuditEvent, Contact, IngestBatch, IngestCursor, IngestMutation, IngestOutcome,
    IngestScope, IngestScopeRegistration, IngestScopeRegistry, IngestStore, IngestedInboxReader,
    Message, MessageKind, RetainedOperation, RetainedQuery, RetainedQueryResult, Thread,
    compare_messages, ingested_contact, ingested_message, ingested_thread,
};
use serde_json::json;
use uuid::Uuid;

use super::*;

fn scope() -> IngestScope {
    IngestScope::new("telegram", "install-a").unwrap()
}

fn second_scope() -> IngestScope {
    IngestScope::new("telegram", "install-b").unwrap()
}

fn registry() -> IngestScopeRegistry {
    IngestScopeRegistry::new(
        [
            IngestScopeRegistration {
                scope: scope(),
                registration_id: "reg-a".into(),
            },
            IngestScopeRegistration {
                scope: second_scope(),
                registration_id: "reg-b".into(),
            },
        ],
        [("telegram".to_owned(), scope())],
    )
    .unwrap()
}

fn store(dir: &tempfile::TempDir) -> LocalFsIngestStore {
    LocalFsIngestStore::new(dir.path(), registry())
}

fn sender() -> Contact {
    ingested_contact(
        &scope(),
        "actor-42",
        Some("actor-42".into()),
        None,
        json!({}),
    )
    .unwrap()
}

fn sender_for(scope: &IngestScope) -> Contact {
    ingested_contact(scope, "actor-42", Some("actor-42".into()), None, json!({})).unwrap()
}

fn thread(session_id: &str, seconds: i64) -> Thread {
    thread_for(&scope(), session_id, seconds)
}

fn thread_for(scope: &IngestScope, session_id: &str, seconds: i64) -> Thread {
    ingested_thread(
        scope,
        session_id,
        Some(session_id.to_owned()),
        vec![],
        Utc.timestamp_opt(seconds, 0).unwrap(),
        json!({}),
    )
    .unwrap()
}

fn message(session_id: &str, occurrence_id: &str, body: &str, seconds: i64) -> Message {
    message_for(&scope(), session_id, occurrence_id, body, seconds)
}

fn message_for(
    scope: &IngestScope,
    session_id: &str,
    occurrence_id: &str,
    body: &str,
    seconds: i64,
) -> Message {
    ingested_message(
        scope,
        session_id,
        occurrence_id,
        sender_for(scope),
        MessageKind::Text,
        body.to_owned(),
        vec![],
        Utc.timestamp_opt(seconds, 0).unwrap(),
        false,
        json!({}),
    )
    .unwrap()
}

fn thread_id(session_id: &str) -> Uuid {
    iris_core::ingested_thread_id(&scope(), session_id)
}

fn message_id(session_id: &str, occurrence_id: &str) -> Uuid {
    iris_core::ingested_message_id(&scope(), session_id, occurrence_id)
}

fn batch(key: &str, cursor: Option<&str>, mutations: Vec<IngestMutation>) -> IngestBatch {
    IngestBatch {
        source: "telegram".into(),
        installation_id: "install-a".into(),
        replay_key: key.into(),
        mutations,
        cursor: cursor.map(|value| IngestCursor {
            source: "telegram".into(),
            installation_id: "install-a".into(),
            value: value.into(),
        }),
        audit: None,
    }
}

fn audit(key: &str) -> AuditEvent {
    AuditEvent {
        action: AuditAction::Normalize,
        provider: "telegram".into(),
        source_id: Some(key.into()),
        timestamp: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
        metadata: json!({"count": 0}),
        caller: None,
    }
}

#[tokio::test]
async fn matching_replay_is_idempotent_and_conflicting_replay_writes_nothing() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let mut first = batch("event-1", Some("1"), vec![]);
    first.audit = Some(audit("event-1"));
    assert!(matches!(
        store.apply_batch(first.clone()).await.unwrap(),
        IngestOutcome::Applied { .. }
    ));
    assert!(matches!(
        store.apply_batch(first).await.unwrap(),
        IngestOutcome::AlreadyApplied { .. }
    ));
    assert!(matches!(
        store
            .apply_batch(batch("event-1", Some("2"), vec![]))
            .await
            .unwrap(),
        IngestOutcome::ReplayConflict
    ));

    let state = read_state(&store.state_path()).unwrap();
    assert_eq!(state.audit.len(), 1);
    assert_eq!(state.cursors["telegram"]["install-a"], "1".to_owned());
}

#[tokio::test]
async fn replay_keys_are_unambiguous_across_installation_delimiters() {
    let temp = tempfile::tempdir().unwrap();
    let scopes = [
        IngestScope::new("a", "b:c").unwrap(),
        IngestScope::new("a:b", "c").unwrap(),
    ];
    let registry = IngestScopeRegistry::new(
        scopes.iter().cloned().map(|scope| {
            let registration_id = format!("reg-{}-{}", scope.source, scope.installation_id);
            IngestScopeRegistration {
                scope,
                registration_id,
            }
        }),
        [],
    )
    .unwrap();
    let store = LocalFsIngestStore::new(temp.path(), registry);
    for (index, scope) in scopes.iter().enumerate() {
        let batch = IngestBatch {
            source: scope.source.clone(),
            installation_id: scope.installation_id.clone(),
            replay_key: if index == 0 { "b:c".into() } else { "c".into() },
            mutations: vec![],
            cursor: None,
            audit: None,
        };
        assert!(matches!(
            store.apply_batch(batch).await.unwrap(),
            IngestOutcome::Applied { .. }
        ));
    }
}

#[tokio::test]
async fn two_installations_sharing_one_session_get_distinct_identities() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let mut first = batch(
        "event-a",
        None,
        vec![
            IngestMutation::UpsertThread(thread("shared-session", 10)),
            IngestMutation::AppendMessage(message("shared-session", "occurrence-1", "hello", 10)),
        ],
    );
    first.installation_id = "install-a".into();
    let mut second = first.clone();
    second.installation_id = "install-b".into();
    second.replay_key = "event-b".into();
    second.cursor = None;
    second.mutations = vec![
        IngestMutation::UpsertThread(thread_for(&second_scope(), "shared-session", 10)),
        IngestMutation::AppendMessage(message_for(
            &second_scope(),
            "shared-session",
            "occurrence-1",
            "hello",
            10,
        )),
    ];

    store.apply_batch(first).await.unwrap();
    store.apply_batch(second).await.unwrap();

    let state = read_state(&store.state_path()).unwrap();
    assert_eq!(state.threads.len(), 2);
    assert_eq!(state.messages.len(), 2);
    assert_ne!(thread_id("shared-session"), {
        iris_core::ingested_thread_id(&second_scope(), "shared-session")
    });
    assert_ne!(message_id("shared-session", "occurrence-1"), {
        iris_core::ingested_message_id(&second_scope(), "shared-session", "occurrence-1")
    });
}

#[tokio::test]
async fn two_sessions_sharing_one_occurrence_get_distinct_messages() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    store
        .apply_batch(batch(
            "event-1",
            None,
            vec![
                IngestMutation::UpsertThread(thread("session-a", 10)),
                IngestMutation::UpsertThread(thread("session-b", 20)),
                IngestMutation::AppendMessage(message("session-a", "same-occurrence", "one", 10)),
                IngestMutation::AppendMessage(message("session-b", "same-occurrence", "two", 20)),
            ],
        ))
        .await
        .unwrap();
    let state = read_state(&store.state_path()).unwrap();
    assert_eq!(state.messages.len(), 2);
    assert_ne!(state.messages[0].id, state.messages[1].id);
}

#[tokio::test]
async fn identical_text_with_distinct_occurrences_is_retained_twice() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    store
        .apply_batch(batch(
            "event-1",
            None,
            vec![
                IngestMutation::UpsertThread(thread("chat-7", 20)),
                IngestMutation::AppendMessage(message("chat-7", "occurrence-1", "same body", 10)),
                IngestMutation::AppendMessage(message("chat-7", "occurrence-2", "same body", 20)),
            ],
        ))
        .await
        .unwrap();
    let state = read_state(&store.state_path()).unwrap();
    assert_eq!(state.messages.len(), 2);
    assert_ne!(state.messages[0].id, state.messages[1].id);
}

#[tokio::test]
async fn message_identity_replay_is_a_noop_and_divergent_payload_is_a_conflict() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let stored = message("chat-7", "occurrence-1", "same body", 10);
    store
        .apply_batch(batch(
            "event-1",
            None,
            vec![
                IngestMutation::UpsertThread(thread("chat-7", 10)),
                IngestMutation::AppendMessage(stored.clone()),
            ],
        ))
        .await
        .unwrap();

    // A distinct replay key re-delivering the equivalent payload is a durable
    // no-op: no new message, no generation change.
    assert_eq!(
        store
            .apply_batch(batch(
                "event-2",
                None,
                vec![IngestMutation::AppendMessage(stored.clone())],
            ))
            .await
            .unwrap(),
        IngestOutcome::AlreadyPresent
    );
    let state = read_state(&store.state_path()).unwrap();
    assert_eq!(state.generation, 1);
    assert_eq!(state.messages.len(), 1);

    // The no-op still left replay evidence for the repeated key.
    assert!(matches!(
        store
            .apply_batch(batch(
                "event-2",
                None,
                vec![IngestMutation::AppendMessage(stored.clone())],
            ))
            .await
            .unwrap(),
        IngestOutcome::AlreadyApplied { .. }
    ));

    // The same identity with a different immutable payload is a typed conflict
    // and writes nothing.
    assert_eq!(
        store
            .apply_batch(batch(
                "event-3",
                None,
                vec![IngestMutation::AppendMessage(message(
                    "chat-7",
                    "occurrence-1",
                    "changed body",
                    10,
                ))],
            ))
            .await
            .unwrap(),
        IngestOutcome::MessageConflict
    );
    let state = read_state(&store.state_path()).unwrap();
    assert_eq!(state.generation, 1);
    assert_eq!(state.messages.len(), 1);
    assert_eq!(state.messages[0].body, "same body");
}

#[tokio::test]
async fn archived_threads_reject_new_activity_and_accept_stored_messages() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let stored = message("chat-7", "occurrence-1", "same body", 10);
    store
        .apply_batch(batch(
            "event-1",
            None,
            vec![
                IngestMutation::UpsertThread(thread("chat-7", 10)),
                IngestMutation::AppendMessage(stored.clone()),
            ],
        ))
        .await
        .unwrap();
    store
        .apply_batch(batch(
            "event-2",
            None,
            vec![IngestMutation::ArchiveThread {
                source: "telegram".into(),
                installation_id: "install-a".into(),
                session_id: "chat-7".into(),
            }],
        ))
        .await
        .unwrap();
    let state = read_state(&store.state_path()).unwrap();
    assert_eq!(state.generation, 2);
    assert_eq!(
        archived_generation(&state, &scope(), thread_id("chat-7")),
        Some(2)
    );

    // New activity on the archived thread fails before writes.
    assert_eq!(
        store
            .apply_batch(batch(
                "event-3",
                None,
                vec![IngestMutation::AppendMessage(message(
                    "chat-7",
                    "occurrence-2",
                    "new activity",
                    30,
                ))],
            ))
            .await
            .unwrap(),
        IngestOutcome::ArchivedThread
    );
    assert_eq!(
        store
            .apply_batch(batch(
                "event-4",
                None,
                vec![IngestMutation::UpsertThread(thread("chat-7", 30))],
            ))
            .await
            .unwrap(),
        IngestOutcome::ArchivedThread
    );
    let state = read_state(&store.state_path()).unwrap();
    assert_eq!(state.generation, 2);
    assert_eq!(state.messages.len(), 1);

    // An equivalent already-stored message stays an explicit no-op.
    assert_eq!(
        store
            .apply_batch(batch(
                "event-5",
                None,
                vec![IngestMutation::AppendMessage(stored)],
            ))
            .await
            .unwrap(),
        IngestOutcome::AlreadyPresent
    );
    let state = read_state(&store.state_path()).unwrap();
    assert_eq!(state.generation, 2);
    assert_eq!(state.messages.len(), 1);
}

#[tokio::test]
async fn publication_record_is_atomic_with_accepted_batch_and_absent_from_noops() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let stored = message("chat-7", "occurrence-1", "same body", 10);
    let accepted = || {
        batch(
            "event-1",
            None,
            vec![
                IngestMutation::UpsertThread(thread("chat-7", 10)),
                IngestMutation::AppendMessage(stored.clone()),
                IngestMutation::UpsertContact(sender()),
            ],
        )
    };
    store.apply_batch(accepted()).await.unwrap();
    let state = read_state(&store.state_path()).unwrap();
    assert_eq!(state.commits.len(), 1);
    let commit = &state.commits[0];
    assert_eq!(commit.source, "telegram");
    assert_eq!(commit.installation_id, "install-a");
    assert_eq!(commit.replay_key, "event-1");
    assert_eq!(commit.commit_generation, 1);
    assert_eq!(commit.messages.len(), 1);
    assert_eq!(
        commit.messages[0].message_id,
        message_id("chat-7", "occurrence-1")
    );
    assert_eq!(commit.messages[0].thread_id, thread_id("chat-7"));
    assert_eq!(commit.threads, vec![thread_id("chat-7")]);
    assert_eq!(commit.contacts, vec![sender().id]);
    assert_eq!(commit.id(), commit.id(), "commit identity is deterministic");

    // Exact replay: no second record and no generation change.
    assert!(matches!(
        store.apply_batch(accepted()).await.unwrap(),
        IngestOutcome::AlreadyApplied { .. }
    ));
    // AlreadyPresent no-op: no record.
    assert_eq!(
        store
            .apply_batch(batch(
                "event-2",
                None,
                vec![IngestMutation::AppendMessage(stored.clone())],
            ))
            .await
            .unwrap(),
        IngestOutcome::AlreadyPresent
    );
    // Message conflict: no record.
    assert_eq!(
        store
            .apply_batch(batch(
                "event-3",
                None,
                vec![IngestMutation::AppendMessage(message(
                    "chat-7",
                    "occurrence-1",
                    "changed body",
                    10,
                ))],
            ))
            .await
            .unwrap(),
        IngestOutcome::MessageConflict
    );
    let state = read_state(&store.state_path()).unwrap();
    assert_eq!(state.generation, 1);
    assert_eq!(state.commits.len(), 1);
}

#[tokio::test]
async fn publication_scan_resolution_and_checkpoint_are_durable_and_monotonic() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let first = message("chat-7", "occurrence-1", "first", 10);
    let second = message("chat-7", "occurrence-2", "second", 20);
    store
        .apply_batch(batch(
            "event-1",
            None,
            vec![
                IngestMutation::UpsertThread(thread("chat-7", 10)),
                IngestMutation::AppendMessage(first.clone()),
            ],
        ))
        .await
        .unwrap();
    store
        .apply_batch(batch(
            "event-2",
            None,
            vec![IngestMutation::AppendMessage(second.clone())],
        ))
        .await
        .unwrap();

    assert_eq!(store.current_commit_generation().await.unwrap(), 2);
    let commits = store.ingested_commits_after(0).await.unwrap();
    assert_eq!(commits.len(), 2);
    assert_eq!(commits[0].commit_generation, 1);
    assert_eq!(commits[1].commit_generation, 2);
    assert_eq!(store.ingested_commits_after(1).await.unwrap().len(), 1);

    let resolved = store
        .resolve_ingested_commit(&commits[0])
        .await
        .unwrap()
        .expect("first commit resolves");
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].id, first.id);
    let resolved_second = store
        .resolve_ingested_commit(&commits[1])
        .await
        .unwrap()
        .expect("second commit resolves");
    assert_eq!(resolved_second[0].id, second.id);

    // A record from another store generation never resolves as this one.
    let mut tampered = commits[0].clone();
    tampered.canonical_hash = "different".into();
    assert!(
        store
            .resolve_ingested_commit(&tampered)
            .await
            .unwrap()
            .is_none()
    );

    assert_eq!(store.publication_checkpoint().await.unwrap(), 0);
    store.advance_publication_checkpoint(1).await.unwrap();
    assert_eq!(store.publication_checkpoint().await.unwrap(), 1);
    // Monotonic: an older generation is a no-op, not a regression.
    store.advance_publication_checkpoint(0).await.unwrap();
    assert_eq!(store.publication_checkpoint().await.unwrap(), 1);
    // A checkpoint beyond durable state is rejected.
    assert!(store.advance_publication_checkpoint(9).await.is_err());
    assert_eq!(store.publication_checkpoint().await.unwrap(), 1);
}

#[tokio::test]
async fn archive_only_batch_records_a_message_free_manifest() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    store
        .apply_batch(batch(
            "event-1",
            None,
            vec![
                IngestMutation::UpsertThread(thread("chat-7", 10)),
                IngestMutation::ArchiveThread {
                    source: "telegram".into(),
                    installation_id: "install-a".into(),
                    session_id: "chat-7".into(),
                },
            ],
        ))
        .await
        .unwrap();
    let state = read_state(&store.state_path()).unwrap();
    assert_eq!(state.commits.len(), 1);
    assert_eq!(state.commits[0].messages, Vec::new());
    assert_eq!(state.commits[0].archives.len(), 1);
    assert_eq!(state.commits[0].archives[0].session_id, "chat-7");
    assert_eq!(state.commits[0].archives[0].installation_id, "install-a");
    let resolved = store
        .resolve_ingested_commit(&state.commits[0])
        .await
        .unwrap()
        .expect("archive-only commit resolves with no messages");
    assert_eq!(resolved, Vec::new());
}

#[tokio::test]
async fn timestamp_ties_are_ordered_by_canonical_message_id() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let first = message("chat-7", "occurrence-1", "same time", 10);
    let second = message("chat-7", "occurrence-2", "same time", 10);
    store
        .apply_batch(batch(
            "event-1",
            None,
            vec![
                IngestMutation::UpsertThread(thread("chat-7", 10)),
                IngestMutation::AppendMessage(second.clone()),
                IngestMutation::AppendMessage(first.clone()),
            ],
        ))
        .await
        .unwrap();
    let state = read_state(&store.state_path()).unwrap();
    let mut ordered = state.messages;
    ordered.sort_by(compare_messages);
    assert_eq!(ordered.len(), 2);
    assert_eq!(
        ordered.iter().map(|message| message.id).collect::<Vec<_>>(),
        {
            let mut expected = vec![first.id, second.id];
            expected.sort();
            expected
        }
    );
}

#[tokio::test]
async fn independent_process_reader_sees_the_same_scoped_snapshot() {
    let temp = tempfile::tempdir().unwrap();
    {
        let writer = store(&temp);
        writer
            .apply_batch(batch(
                "event-1",
                None,
                vec![
                    IngestMutation::UpsertThread(thread("chat-7", 10)),
                    IngestMutation::AppendMessage(message("chat-7", "occurrence-1", "visible", 10)),
                ],
            ))
            .await
            .unwrap();
    }
    let reader = store(&temp);
    let page = reader
        .retained_page(RetainedQuery {
            operation: RetainedOperation::Messages {
                thread_id: thread_id("chat-7"),
            },
            limit: 50,
            cursor: None,
            access_scope: iris_core::DEFAULT_RETAINED_ACCESS_SCOPE.into(),
            allowed_provider_instances: None,
        })
        .await
        .unwrap();
    let RetainedQueryResult::Messages(page) = page else {
        panic!("expected messages page");
    };
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].body, "visible");
    assert_eq!(page.snapshot.commit_generation, 1);
}

// ---------------------------------------------------------------------------
// v0 migration fixtures
// ---------------------------------------------------------------------------

fn v0_snapshot() -> serde_json::Value {
    let thread_id = Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888);
    let message_id = Uuid::from_u128(0x9999_aaaa_bbbb_cccc_dddd_eeee_ffff_0000);
    let contact_id = Uuid::from_u128(0x1234_5678_9abc_def0_1234_5678_9abc_def0);
    let committed_at = "2026-12-22T01:30:07Z";
    json!({
        "generation": 2,
        "commits": [{
            "source": "telegram",
            "replay_key": "event-1",
            "canonical_hash": "legacy-hash",
            "commit_generation": 1,
            "committed_at": committed_at,
            "messages": [{"message_id": message_id, "thread_id": thread_id}],
            "contacts": [contact_id],
            "threads": [thread_id],
            "archives": []
        }],
        "contacts": {
            contact_id.to_string(): {
                "id": contact_id,
                "source": "telegram",
                "provider_instance": null,
                "source_id": "actor-42",
                "display_name": "actor-42",
                "avatar_url": null,
                "metadata": {"legacy": true}
            }
        },
        "threads": {
            thread_id.to_string(): {
                "id": thread_id,
                "source": "telegram",
                "provider_instance": null,
                "source_id": "chat-7",
                "title": "chat-7",
                "participants": [],
                "last_message_at": committed_at,
                "unread_count": null,
                "metadata": {}
            }
        },
        "messages": [{
            "id": message_id,
            "thread_id": thread_id,
            "source": "telegram",
            "source_id": "occurrence-1",
            "sender": {
                "id": contact_id,
                "source": "telegram",
                "provider_instance": null,
                "source_id": "actor-42",
                "display_name": "actor-42",
                "avatar_url": null,
                "metadata": {}
            },
            "kind": "text",
            "body": "legacy body",
            "attachments": [],
            "timestamp": committed_at,
            "is_outbound": false,
            "metadata": {}
        }],
        "archived_threads": {},
        "archive_generations": {},
        "cursors": {"telegram": "42"},
        "replays": {"telegram": {"event-1": {"hash": "legacy-hash", "committed_at": committed_at}}},
        "audit": []
    })
}

#[tokio::test]
async fn v0_snapshot_migrates_once_and_preserves_identities_and_checkpoint() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(temp.path()).unwrap();
    let state_path = temp.path().join("ingest-state.json");
    let original = serde_json::to_vec(&v0_snapshot()).unwrap();
    std::fs::write(&state_path, &original).unwrap();
    std::fs::write(
        temp.path().join("ingest-publication.json"),
        br#"{"generation":1}"#,
    )
    .unwrap();

    let store = store(&temp);
    let state = store.read_state_sync().unwrap();
    assert_eq!(
        state.schema_version.as_deref(),
        Some(INGEST_STATE_SCHEMA_VERSION)
    );
    assert_eq!(state.generation, 2);
    assert_eq!(state.threads.len(), 1);
    let thread = state.threads.values().next().unwrap();
    assert_eq!(
        thread.id,
        Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888)
    );
    assert_eq!(
        thread.provider_instance.as_deref(),
        Some(scope().provider_instance().as_str())
    );
    assert_eq!(thread.metadata["schema_version"], 1);
    assert_eq!(thread.metadata["session_id"], "chat-7");
    let message = &state.messages[0];
    assert_eq!(
        message.id,
        Uuid::from_u128(0x9999_aaaa_bbbb_cccc_dddd_eeee_ffff_0000)
    );
    assert_eq!(message.body, "legacy body");
    assert_eq!(message.metadata["occurrence_id"], "occurrence-1");
    assert_eq!(
        state.replays["telegram"]["install-a"]["event-1"].hash,
        "legacy-hash"
    );
    assert_eq!(state.cursors["telegram"]["install-a"], "42");
    assert_eq!(state.scope_registrations["telegram"]["install-a"], "reg-a");
    assert_eq!(state.commits[0].installation_id, "install-a");
    assert_eq!(
        store.publication_checkpoint().await.unwrap(),
        1,
        "the publication checkpoint is not rewritten by migration"
    );

    // The migrated snapshot is stable: a second open performs no rewrite.
    let migrated = std::fs::read(&state_path).unwrap();
    let again = store.read_state_sync().unwrap();
    assert_eq!(again.generation, 2);
    assert_eq!(std::fs::read(&state_path).unwrap(), migrated);
    assert_ne!(original, migrated);
}

#[tokio::test]
async fn unmapped_v0_snapshot_is_rejected_and_left_unchanged() {
    let temp = tempfile::tempdir().unwrap();
    let state_path = temp.path().join("ingest-state.json");
    let original = serde_json::to_vec(&v0_snapshot()).unwrap();
    std::fs::write(&state_path, &original).unwrap();

    // Declares the scope but no legacy migration mapping.
    let registry = IngestScopeRegistry::new(
        [IngestScopeRegistration {
            scope: scope(),
            registration_id: "reg-a".into(),
        }],
        [],
    )
    .unwrap();
    let store = LocalFsIngestStore::new(temp.path(), registry);
    let error = store.read_state_sync().unwrap_err();
    assert!(matches!(error, IrisError::Config(_)));
    assert_eq!(std::fs::read(&state_path).unwrap(), original);
}

#[tokio::test]
async fn undeclared_scope_is_rejected_before_any_write() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let mut undeclared = batch("event-1", None, vec![]);
    undeclared.installation_id = "install-c".into();
    let error = store.apply_batch(undeclared).await.unwrap_err();
    assert!(matches!(error, IrisError::Config(_)));
    assert!(!store.state_path().exists());
}

#[tokio::test]
async fn differing_registration_for_the_same_scope_is_a_conflict() {
    let temp = tempfile::tempdir().unwrap();
    store(&temp)
        .apply_batch(batch("event-1", None, vec![]))
        .await
        .unwrap();

    let conflicting = IngestScopeRegistry::new(
        [IngestScopeRegistration {
            scope: scope(),
            registration_id: "reg-other".into(),
        }],
        [],
    )
    .unwrap();
    let other = LocalFsIngestStore::new(temp.path(), conflicting);
    let error = other
        .apply_batch(batch("event-2", None, vec![]))
        .await
        .unwrap_err();
    assert!(matches!(error, IrisError::ScopeRegistrationConflict { .. }));
}

#[tokio::test]
async fn duplicated_scope_registry_entries_are_rejected() {
    let error = IngestScopeRegistry::new(
        [
            IngestScopeRegistration {
                scope: scope(),
                registration_id: "reg-a".into(),
            },
            IngestScopeRegistration {
                scope: scope(),
                registration_id: "reg-b".into(),
            },
        ],
        [],
    )
    .unwrap_err();
    assert!(matches!(error, IrisError::Config(_)));
}

#[tokio::test]
async fn reused_registration_id_across_scopes_is_rejected() {
    let error = IngestScopeRegistry::new(
        [
            IngestScopeRegistration {
                scope: scope(),
                registration_id: "reg".into(),
            },
            IngestScopeRegistration {
                scope: second_scope(),
                registration_id: "reg".into(),
            },
        ],
        [],
    )
    .unwrap_err();
    assert!(matches!(error, IrisError::Config(_)));
}

#[tokio::test]
async fn legacy_mapping_to_undeclared_scope_is_rejected() {
    let error = IngestScopeRegistry::new(
        [IngestScopeRegistration {
            scope: scope(),
            registration_id: "reg-a".into(),
        }],
        [(
            "other-source".to_owned(),
            IngestScope::new("other-source", "install-a").unwrap(),
        )],
    )
    .unwrap_err();
    assert!(matches!(error, IrisError::Config(_)));
}
