//! Durable local filesystem backend for normalized ingest batches.
//!
//! A single JSON snapshot is deliberately used for the first ingest backend so
//! every normalized mutation, replay record, cursor, and audit event has one
//! atomic rename boundary. The lock file serializes independent processes.

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use fs2::FileExt;
use iris_core::{
    AuditEvent, Contact, IngestBatch, IngestMutation, IngestOutcome, IngestStore, IrisError,
    Message, Result, Thread, compare_messages,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A durable, source-agnostic ingest store rooted at one filesystem directory.
#[derive(Debug)]
pub struct LocalFsIngestStore {
    root: PathBuf,
}

impl LocalFsIngestStore {
    /// Creates an ingest store. Its directory is initialized on the first write.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn state_path(&self) -> PathBuf {
        self.root.join("ingest-state.json")
    }

    pub(crate) fn lock_path(&self) -> PathBuf {
        self.root.join("ingest-state.lock")
    }

    fn apply_sync(&self, batch: IngestBatch) -> Result<IngestOutcome> {
        if batch.source.trim().is_empty() || batch.replay_key.trim().is_empty() {
            return Err(IrisError::Config(
                "ingest source and replay key must be non-empty".into(),
            ));
        }
        if let Some(cursor) = &batch.cursor
            && cursor.source != batch.source
        {
            return Err(IrisError::Config(
                "ingest cursor source must match batch source".into(),
            ));
        }

        fs::create_dir_all(&self.root)
            .map_err(|error| IrisError::Storage(format!("create ingest root: {error}")))?;
        let lock = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(self.lock_path())
            .map_err(|error| IrisError::Storage(format!("open ingest lock: {error}")))?;
        lock.lock_exclusive()
            .map_err(|error| IrisError::Storage(format!("lock ingest state: {error}")))?;

        let result = (|| {
            let mut state = read_state(&self.state_path())?;
            let hash = batch.canonical_hash()?;
            if let Some(existing) = state
                .replays
                .get(&batch.source)
                .and_then(|replays| replays.get(&batch.replay_key))
            {
                return Ok(if existing.hash == hash {
                    IngestOutcome::AlreadyApplied {
                        committed_at: existing.committed_at,
                    }
                } else {
                    IngestOutcome::ReplayConflict
                });
            }

            match apply_mutations(&mut state, batch.mutations) {
                BatchEffect::Applied => {}
                BatchEffect::AlreadyPresent => {
                    // A distinct replay key re-delivered only immutable
                    // messages already stored (for example before archival).
                    // Retain replay evidence while leaving the generation,
                    // cursor, audit and last_message_at untouched.
                    let committed_at = Utc::now();
                    state
                        .replays
                        .entry(batch.source)
                        .or_default()
                        .insert(batch.replay_key, ReplayRecord { hash, committed_at });
                    write_state_atomically(&self.state_path(), &state)?;
                    return Ok(IngestOutcome::AlreadyPresent);
                }
                BatchEffect::ArchivedThread => return Ok(IngestOutcome::ArchivedThread),
                BatchEffect::MessageConflict => return Ok(IngestOutcome::MessageConflict),
            }
            state.generation = state.generation.saturating_add(1);
            if let Some(cursor) = batch.cursor {
                state.cursors.insert(cursor.source, cursor.value);
            }
            let committed_at = Utc::now();
            if let Some(audit) = batch.audit {
                state.audit.push(audit);
            }
            state
                .replays
                .entry(batch.source)
                .or_default()
                .insert(batch.replay_key, ReplayRecord { hash, committed_at });
            write_state_atomically(&self.state_path(), &state)?;
            Ok(IngestOutcome::Applied { committed_at })
        })();

        // A successful rename is already committed. Dropping the lock will
        // release it even if explicit unlock reports an I/O error, so do not
        // misreport a committed batch as failed.
        let _ = lock.unlock();
        result
    }
}

#[async_trait]
impl IngestStore for LocalFsIngestStore {
    async fn apply_batch(&self, batch: IngestBatch) -> Result<IngestOutcome> {
        self.apply_sync(batch)
    }
}

/// Effective result of applying one batch's mutations in memory.
enum BatchEffect {
    /// At least one durable value changed; the batch commits.
    Applied,
    /// Only already-stored immutable messages were re-delivered.
    AlreadyPresent,
    /// The batch would change an archived thread; nothing is written.
    ArchivedThread,
    /// A message identity is stored with a different payload; nothing is written.
    MessageConflict,
}

/// Apply one batch's mutations to the in-memory state.
///
/// The caller persists the state only for [`BatchEffect::Applied`] and
/// [`BatchEffect::AlreadyPresent`]; every other effect leaves durable state and
/// replay evidence untouched.
fn apply_mutations(state: &mut IngestState, mutations: Vec<IngestMutation>) -> BatchEffect {
    let mut touched_threads = std::collections::BTreeSet::new();
    let mut effective_writes = false;
    let mut already_present = 0_usize;
    for mutation in mutations {
        match mutation {
            IngestMutation::UpsertContact(contact) => {
                state.contacts.insert(contact.id, contact);
                effective_writes = true;
            }
            IngestMutation::UpsertThread(thread) => {
                if archived_generation(state, &thread.source, &thread.source_id).is_some() {
                    return BatchEffect::ArchivedThread;
                }
                touched_threads.insert(thread.id);
                state.threads.insert(thread.id, thread);
                effective_writes = true;
            }
            IngestMutation::ArchiveThread { source, source_id } => {
                let commit_generation = state.generation.saturating_add(1);
                state
                    .archived_threads
                    .entry(source.clone())
                    .or_default()
                    .insert(source_id.clone(), true);
                state
                    .archive_generations
                    .entry(source)
                    .or_default()
                    .entry(source_id)
                    .or_insert(commit_generation);
                effective_writes = true;
            }
            IngestMutation::AppendMessage(message) => {
                if let Some(existing) = state.messages.iter().find(|stored| stored.id == message.id)
                {
                    // A message identity is immutable. Re-delivering the exact
                    // canonical payload is a no-op; any difference fails the
                    // whole transaction as a typed conflict.
                    if *existing != message {
                        return BatchEffect::MessageConflict;
                    }
                    already_present += 1;
                    continue;
                }
                if let Some(thread) = state.threads.get(&message.thread_id)
                    && archived_generation(state, &thread.source, &thread.source_id).is_some()
                {
                    return BatchEffect::ArchivedThread;
                }
                touched_threads.insert(message.thread_id);
                state.messages.push(message);
                effective_writes = true;
            }
        }
    }
    for thread_id in touched_threads {
        // The thread's last message is the maximum accepted message timestamp
        // with the maximum message ID as tie-break; an upsert must not regress
        // it below stored message state.
        let newest = state
            .messages
            .iter()
            .filter(|message| message.thread_id == thread_id)
            .max_by(|left, right| compare_messages(left, right))
            .map(|message| message.timestamp);
        if let (Some(newest), Some(thread)) = (newest, state.threads.get_mut(&thread_id)) {
            thread.last_message_at = newest;
        }
    }
    if effective_writes || already_present == 0 {
        BatchEffect::Applied
    } else {
        BatchEffect::AlreadyPresent
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct IngestState {
    #[serde(default)]
    pub generation: u64,
    #[serde(default)]
    pub contacts: BTreeMap<Uuid, Contact>,
    #[serde(default)]
    pub threads: BTreeMap<Uuid, Thread>,
    #[serde(default)]
    pub messages: Vec<Message>,
    /// Archive flags keyed by source then source thread ID. Additive and
    /// independent of the thread record so a later upsert cannot clear them.
    #[serde(default)]
    pub(crate) archived_threads: BTreeMap<String, BTreeMap<String, bool>>,
    /// Commit generation recorded for each archive transition, keyed by source
    /// then source thread ID. Additive: legacy snapshots without this map still
    /// load, and their archived threads report generation 0.
    #[serde(default)]
    pub(crate) archive_generations: BTreeMap<String, BTreeMap<String, u64>>,
    #[serde(default)]
    cursors: BTreeMap<String, String>,
    #[serde(default)]
    replays: BTreeMap<String, BTreeMap<String, ReplayRecord>>,
    #[serde(default)]
    audit: Vec<AuditEvent>,
}

/// Archive commit generation for one source thread, when it is archived.
///
/// Returns `None` for an unarchived thread and `Some(generation)` for an
/// archived one; snapshots written before generation tracking report `0`.
pub fn archived_generation(state: &IngestState, source: &str, source_id: &str) -> Option<u64> {
    let archived = state
        .archived_threads
        .get(source)
        .and_then(|threads| threads.get(source_id))
        .copied()
        .unwrap_or(false);
    if !archived {
        return None;
    }
    Some(
        state
            .archive_generations
            .get(source)
            .and_then(|generations| generations.get(source_id))
            .copied()
            .unwrap_or(0),
    )
}

#[derive(Debug, Serialize, Deserialize)]
struct ReplayRecord {
    hash: String,
    committed_at: DateTime<Utc>,
}

pub fn read_state(path: &Path) -> Result<IngestState> {
    match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|error| IrisError::Storage(format!("decode ingest state: {error}"))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(IngestState::default()),
        Err(error) => Err(IrisError::Storage(format!("read ingest state: {error}"))),
    }
}

fn write_state_atomically(path: &Path, state: &IngestState) -> Result<()> {
    let bytes =
        serde_json::to_vec(state).map_err(|error| IrisError::Serialization(error.to_string()))?;
    let tmp = path.with_extension("json.tmp");
    let mut file = File::create(&tmp)
        .map_err(|error| IrisError::Storage(format!("create ingest snapshot: {error}")))?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(|error| IrisError::Storage(format!("sync ingest snapshot: {error}")))?;
    let directory = File::open(
        path.parent()
            .ok_or_else(|| IrisError::Storage("ingest snapshot has no parent directory".into()))?,
    )
    .map_err(|error| IrisError::Storage(format!("open ingest directory: {error}")))?;
    fs::rename(&tmp, path)
        .map_err(|error| IrisError::Storage(format!("commit ingest snapshot: {error}")))?;
    // The rename has already made the transaction visible. A directory-sync
    // failure cannot honestly be reported as a failed transaction because a
    // caller may retry an already-applied batch; retain the successful result.
    let _ = directory.sync_all();
    Ok(())
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use iris_core::{
        AuditAction, Contact, IngestBatch, IngestCursor, IngestOutcome, IngestStore, Message,
        MessageKind, Thread,
    };
    use serde_json::json;

    use super::*;

    fn batch(key: &str, cursor: &str) -> IngestBatch {
        IngestBatch {
            source: "herdr".into(),
            replay_key: key.into(),
            mutations: vec![],
            cursor: Some(IngestCursor {
                source: "herdr".into(),
                value: cursor.into(),
            }),
            audit: Some(AuditEvent {
                action: AuditAction::Normalize,
                provider: "herdr".into(),
                source_id: Some(key.into()),
                timestamp: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
                metadata: json!({"count": 0}),
            }),
        }
    }

    #[tokio::test]
    async fn matching_replay_is_idempotent_and_conflicting_replay_writes_nothing() {
        let temp = tempfile::tempdir().unwrap();
        let store = LocalFsIngestStore::new(temp.path());
        assert!(matches!(
            store.apply_batch(batch("event-1", "1")).await.unwrap(),
            IngestOutcome::Applied { .. }
        ));
        assert!(matches!(
            store.apply_batch(batch("event-1", "1")).await.unwrap(),
            IngestOutcome::AlreadyApplied { .. }
        ));
        assert!(matches!(
            store.apply_batch(batch("event-1", "2")).await.unwrap(),
            IngestOutcome::ReplayConflict
        ));

        let state = read_state(&store.state_path()).unwrap();
        assert_eq!(state.audit.len(), 1);
        assert_eq!(state.cursors.get("herdr").map(String::as_str), Some("1"));
    }

    #[tokio::test]
    async fn replay_keys_are_unambiguous_across_source_namespaces() {
        let temp = tempfile::tempdir().unwrap();
        let store = LocalFsIngestStore::new(temp.path());
        let mut first = batch("b:c", "1");
        first.source = "a".into();
        first.cursor = Some(IngestCursor {
            source: "a".into(),
            value: "1".into(),
        });
        let mut second = batch("c", "2");
        second.source = "a:b".into();
        second.cursor = Some(IngestCursor {
            source: "a:b".into(),
            value: "2".into(),
        });

        assert!(matches!(
            store.apply_batch(first).await.unwrap(),
            IngestOutcome::Applied { .. }
        ));
        assert!(matches!(
            store.apply_batch(second).await.unwrap(),
            IngestOutcome::Applied { .. }
        ));
    }

    #[tokio::test]
    async fn archive_keys_are_unambiguous_across_source_namespaces() {
        let temp = tempfile::tempdir().unwrap();
        let store = LocalFsIngestStore::new(temp.path());
        let mut first = batch("one", "1");
        first.mutations = vec![IngestMutation::ArchiveThread {
            source: "a".into(),
            source_id: "b:c".into(),
        }];
        let mut second = batch("two", "2");
        second.mutations = vec![IngestMutation::ArchiveThread {
            source: "a:b".into(),
            source_id: "c".into(),
        }];

        store.apply_batch(first).await.unwrap();
        store.apply_batch(second).await.unwrap();
        let state = read_state(&store.state_path()).unwrap();
        assert!(state.archived_threads["a"].contains_key("b:c"));
        assert!(state.archived_threads["a:b"].contains_key("c"));
    }

    const THREAD_ID: Uuid = Uuid::from_u128(0xe19600b3_8000_570d_96c2_ee3759283b99);
    const MESSAGE_ID: Uuid = Uuid::from_u128(0x864b5d78_0657_5421_b7d7_562625c5b63a);

    fn sender() -> Contact {
        Contact {
            id: Uuid::from_u128(0x57bf99da_9912_556e_9da8_042d8a8eb276),
            source: "telegram".into(),
            provider_instance: Some("telegram.primary".into()),
            source_id: "actor-42".into(),
            display_name: Some("actor-42".into()),
            avatar_url: None,
            metadata: json!({}),
        }
    }

    fn retained_thread(source_id: &str, seconds: i64) -> Thread {
        Thread {
            id: THREAD_ID,
            source: "telegram".into(),
            provider_instance: Some("telegram.primary".into()),
            source_id: source_id.into(),
            title: Some(source_id.into()),
            participants: vec![],
            last_message_at: Utc.timestamp_opt(seconds, 0).unwrap(),
            unread_count: None,
            metadata: json!({}),
        }
    }

    fn retained_message(id: Uuid, text: &str, seconds: i64) -> Message {
        Message {
            id,
            thread_id: THREAD_ID,
            source: "telegram".into(),
            source_id: id.to_string(),
            sender: sender(),
            kind: MessageKind::Text,
            body: text.into(),
            attachments: vec![],
            timestamp: Utc.timestamp_opt(seconds, 0).unwrap(),
            is_outbound: false,
            metadata: json!({}),
        }
    }

    fn telegram_batch(replay_key: &str, mutations: Vec<IngestMutation>) -> IngestBatch {
        IngestBatch {
            source: "telegram".into(),
            replay_key: replay_key.into(),
            mutations,
            cursor: None,
            audit: None,
        }
    }

    #[tokio::test]
    async fn message_identity_replay_is_a_noop_and_divergent_payload_is_a_conflict() {
        let temp = tempfile::tempdir().unwrap();
        let store = LocalFsIngestStore::new(temp.path());
        let stored = retained_message(MESSAGE_ID, "same body", 10);
        assert!(matches!(
            store
                .apply_batch(telegram_batch(
                    "event-1",
                    vec![
                        IngestMutation::UpsertThread(retained_thread("chat-7", 10)),
                        IngestMutation::AppendMessage(stored.clone()),
                    ],
                ))
                .await
                .unwrap(),
            IngestOutcome::Applied { .. }
        ));

        // A distinct replay key re-delivering the equivalent payload is a
        // durable no-op: no new message, no generation change.
        assert_eq!(
            store
                .apply_batch(telegram_batch(
                    "event-2",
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
                .apply_batch(telegram_batch(
                    "event-2",
                    vec![IngestMutation::AppendMessage(stored)],
                ))
                .await
                .unwrap(),
            IngestOutcome::AlreadyApplied { .. }
        ));

        // The same identity with a different immutable payload is a typed
        // conflict and writes nothing.
        assert_eq!(
            store
                .apply_batch(telegram_batch(
                    "event-3",
                    vec![IngestMutation::AppendMessage(retained_message(
                        MESSAGE_ID,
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

        // A mixed batch applies the new message and skips the stored one.
        assert!(matches!(
            store
                .apply_batch(telegram_batch(
                    "event-4",
                    vec![
                        IngestMutation::AppendMessage(retained_message(
                            MESSAGE_ID,
                            "same body",
                            10,
                        )),
                        IngestMutation::AppendMessage(retained_message(
                            Uuid::from_u128(0x8821a977_06d5_55dc_aa44_a7688c515f4f),
                            "second",
                            20,
                        )),
                    ],
                ))
                .await
                .unwrap(),
            IngestOutcome::Applied { .. }
        ));
        let state = read_state(&store.state_path()).unwrap();
        assert_eq!(state.generation, 2);
        assert_eq!(state.messages.len(), 2);
    }

    #[tokio::test]
    async fn archived_threads_reject_new_activity_and_accept_stored_messages() {
        let temp = tempfile::tempdir().unwrap();
        let store = LocalFsIngestStore::new(temp.path());
        let stored = retained_message(MESSAGE_ID, "same body", 10);
        assert!(matches!(
            store
                .apply_batch(telegram_batch(
                    "event-1",
                    vec![
                        IngestMutation::UpsertThread(retained_thread("chat-7", 10)),
                        IngestMutation::AppendMessage(stored.clone()),
                    ],
                ))
                .await
                .unwrap(),
            IngestOutcome::Applied { .. }
        ));
        assert!(matches!(
            store
                .apply_batch(telegram_batch(
                    "event-2",
                    vec![IngestMutation::ArchiveThread {
                        source: "telegram".into(),
                        source_id: "chat-7".into(),
                    }],
                ))
                .await
                .unwrap(),
            IngestOutcome::Applied { .. }
        ));
        let state = read_state(&store.state_path()).unwrap();
        assert_eq!(state.generation, 2);
        assert_eq!(archived_generation(&state, "telegram", "chat-7"), Some(2));

        // New activity on the archived thread fails before writes.
        let new_message = retained_message(
            Uuid::from_u128(0xcf39a3b4_9863_5df8_aa28_820a91a51f78),
            "new activity",
            30,
        );
        assert_eq!(
            store
                .apply_batch(telegram_batch(
                    "event-3",
                    vec![IngestMutation::AppendMessage(new_message)],
                ))
                .await
                .unwrap(),
            IngestOutcome::ArchivedThread
        );
        assert_eq!(
            store
                .apply_batch(telegram_batch(
                    "event-4",
                    vec![IngestMutation::UpsertThread(retained_thread("chat-7", 30))],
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
                .apply_batch(telegram_batch(
                    "event-5",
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
}
