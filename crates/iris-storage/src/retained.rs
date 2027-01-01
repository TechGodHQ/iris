//! Durable retained-history reads over the local ingest snapshot.
//!
//! The backend keeps one complete committed `ingest-state.json` at a monotonic
//! generation. A retained page sequence pins its query, ordering and immutable
//! item values in a durable snapshot record under the ingest root. Snapshot
//! records survive process restarts, are shared by independently running HTTP,
//! CLI and MCP processes using the same root, and expire 15 minutes after
//! creation without extension on read.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
};

use chrono::{DateTime, Utc};
use iris_core::{
    AttachmentContentStatus, Contact, CoverageStatus, CoverageSummary, IngestScope,
    IngestedArchiveState, IngestedCommit, IngestedInboxReader, IngestedInboxSnapshot, IrisError,
    Message, RETAINED_HISTORY_SCHEMA_VERSION, RETAINED_ORDERING_VERSION, Result, RetainedError,
    RetainedOperation, RetainedPage, RetainedQuery, RetainedQueryResult, SnapshotMetadata, Thread,
    attachment_content_status, compare_contacts, compare_messages, compare_threads, message_bounds,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{LocalFsIngestStore, ingest::archived_generation};

/// Maximum number of active retained snapshot records per backend.
const SNAPSHOT_CAPACITY: usize = 1_024;

/// On-disk collection of active snapshot records.
#[derive(Debug, Default, Serialize, Deserialize)]
struct SnapshotState {
    #[serde(default)]
    records: BTreeMap<String, SnapshotRecord>,
}

/// One durable snapshot and its current page position.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SnapshotRecord {
    operation: String,
    #[serde(default)]
    thread_id: Option<Uuid>,
    limit: u32,
    ordering: String,
    access_scope: String,
    #[serde(default)]
    allowed_provider_instances: Option<BTreeSet<String>>,
    backend_id: String,
    commit_generation: u64,
    captured_at: DateTime<Utc>,
    created_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    last_used_at: DateTime<Utc>,
    position: usize,
    items: SnapshotItems,
    coverage: CoverageSummary,
}

/// Immutable ordered values pinned by one snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "items", rename_all = "snake_case")]
enum SnapshotItems {
    Messages(Vec<Message>),
    Threads(Vec<Thread>),
    Contacts(Vec<Contact>),
}

impl SnapshotItems {
    const fn len(&self) -> usize {
        match self {
            Self::Messages(items) => items.len(),
            Self::Threads(items) => items.len(),
            Self::Contacts(items) => items.len(),
        }
    }

    const fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl LocalFsIngestStore {
    fn snapshot_path(&self) -> PathBuf {
        self.root().join("retained-snapshots.json")
    }

    fn snapshot_sync(&self) -> Result<IngestedInboxSnapshot> {
        let state = self.read_state_sync()?;
        let mut contacts: Vec<Contact> = state.contacts.values().cloned().collect();
        contacts.sort_by(compare_contacts);
        let mut threads: Vec<Thread> = state.threads.values().cloned().collect();
        for thread in &mut threads {
            if let Some(scope) = thread_scope(thread)
                && let Some(generation) = archived_generation(&state, &scope, thread.id)
            {
                mark_thread_archived(&mut thread.metadata, generation);
            }
        }
        threads.sort_by(compare_threads);
        let mut messages = state.messages.clone();
        messages.sort_by(compare_messages);
        let mut archived = Vec::new();
        for (source, scopes) in &state.archived_threads {
            for (installation_id, threads) in scopes {
                for (thread_key, archived_flag) in threads {
                    if !archived_flag {
                        continue;
                    }
                    let Ok(thread_id) = Uuid::parse_str(thread_key) else {
                        continue;
                    };
                    let Some(thread) = state.threads.get(&thread_id) else {
                        continue;
                    };
                    let session_id = thread
                        .metadata
                        .get("session_id")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    let scope = IngestScope {
                        source: source.clone(),
                        installation_id: installation_id.clone(),
                    };
                    archived.push(IngestedArchiveState {
                        commit_generation: archived_generation(&state, &scope, thread_id)
                            .unwrap_or(0),
                        scope,
                        thread_id,
                        session_id,
                    });
                }
            }
        }
        archived.sort_by(|left, right| {
            left.scope
                .cmp(&right.scope)
                .then_with(|| left.thread_id.cmp(&right.thread_id))
        });
        Ok(IngestedInboxSnapshot {
            commit_generation: state.generation,
            contacts,
            threads,
            messages,
            archived,
            commits: state.commits,
        })
    }

    fn retained_page_sync(
        &self,
        query: &RetainedQuery,
    ) -> std::result::Result<RetainedQueryResult, IrisError> {
        if query.limit == 0 || query.limit > 200 {
            return Err(
                RetainedError::QueryInvalid("limit must be between 1 and 200".to_owned()).into(),
            );
        }
        fs::create_dir_all(self.root())
            .map_err(|error| IrisError::Storage(format!("create ingest root: {error}")))?;
        let lock = self.lock_exclusive()?;
        let result = self.retained_page_locked(query);
        let _ = lock.unlock();
        result
    }

    fn retained_page_locked(
        &self,
        query: &RetainedQuery,
    ) -> std::result::Result<RetainedQueryResult, IrisError> {
        query.cursor.as_deref().map_or_else(
            || self.open_snapshot(query),
            |cursor| self.continue_snapshot(query, cursor),
        )
    }

    fn open_snapshot(
        &self,
        query: &RetainedQuery,
    ) -> std::result::Result<RetainedQueryResult, IrisError> {
        let state = self.read_state_locked()?;
        let now = Utc::now();
        let backend_id = backend_id(self.root());
        let (operation, thread_id, items, coverage) = snapshot_content(
            &state,
            query.operation,
            query.allowed_provider_instances.as_ref(),
        )?;

        let token = Uuid::new_v4().simple().to_string();
        let mut record = SnapshotRecord {
            operation: operation.to_owned(),
            thread_id,
            limit: query.limit,
            ordering: RETAINED_ORDERING_VERSION.to_owned(),
            access_scope: query.access_scope.clone(),
            allowed_provider_instances: query.allowed_provider_instances.clone(),
            backend_id,
            commit_generation: state.generation,
            captured_at: now,
            created_at: now,
            expires_at: now + chrono::Duration::minutes(15),
            last_used_at: now,
            position: 0,
            items,
            coverage,
        };
        let page = page_from_record(&record, query.limit, token.clone());
        advance(&mut record, query.limit);
        let mut snapshots = read_snapshots(&self.snapshot_path())?;
        snapshots
            .records
            .retain(|_, record| record.expires_at > now);
        if snapshots.records.len() >= SNAPSHOT_CAPACITY {
            evict_lru(&mut snapshots.records);
        }
        snapshots.records.insert(token, record);
        write_snapshots_atomically(&self.snapshot_path(), &snapshots)?;
        Ok(page)
    }

    fn continue_snapshot(
        &self,
        query: &RetainedQuery,
        cursor: &str,
    ) -> std::result::Result<RetainedQueryResult, IrisError> {
        let token = normalize_token(cursor)?;
        let now = Utc::now();
        let mut snapshots = read_snapshots(&self.snapshot_path())?;
        let Some(record) = snapshots.records.get_mut(&token) else {
            return Err(RetainedError::CursorExpired.into());
        };
        if record.expires_at <= now {
            snapshots.records.remove(&token);
            write_snapshots_atomically(&self.snapshot_path(), &snapshots)?;
            return Err(RetainedError::CursorExpired.into());
        }
        if record.operation != operation_kind(&query.operation)
            || record.thread_id != operation_thread(&query.operation)
            || record.limit != query.limit
            || record.ordering != RETAINED_ORDERING_VERSION
            || record.access_scope != query.access_scope
            || record.allowed_provider_instances != query.allowed_provider_instances
            || record.backend_id != backend_id(self.root())
        {
            return Err(RetainedError::CursorInvalid(
                "cursor binding does not match this query".to_owned(),
            )
            .into());
        }
        record.last_used_at = now;
        let page = page_from_record(record, query.limit, token.clone());
        advance(record, query.limit);
        write_snapshots_atomically(&self.snapshot_path(), &snapshots)?;
        Ok(page)
    }
}

#[async_trait::async_trait]
impl IngestedInboxReader for LocalFsIngestStore {
    async fn retained_page(&self, query: RetainedQuery) -> Result<RetainedQueryResult> {
        self.retained_page_sync(&query)
            .map_err(|error| match error {
                IrisError::Retained(_) | IrisError::RetainedThreadNotFound(_) => error,
                IrisError::Storage(message) | IrisError::Serialization(message) => {
                    IrisError::Retained(RetainedError::StoreUnavailable(message))
                }
                other => other,
            })
    }

    async fn ingested_snapshot(&self) -> Result<IngestedInboxSnapshot> {
        self.snapshot_sync()
    }

    async fn current_commit_generation(&self) -> Result<u64> {
        self.current_generation_sync()
    }

    async fn ingested_commits_after(&self, after_generation: u64) -> Result<Vec<IngestedCommit>> {
        self.commits_after_sync(after_generation)
    }

    async fn resolve_ingested_commit(
        &self,
        commit: &IngestedCommit,
    ) -> Result<Option<Vec<Message>>> {
        self.resolve_commit_sync(commit)
    }

    async fn publication_checkpoint(&self) -> Result<u64> {
        self.publication_checkpoint_sync()
    }

    async fn advance_publication_checkpoint(&self, generation: u64) -> Result<()> {
        self.advance_publication_checkpoint_sync(generation)
    }
}

#[allow(clippy::too_many_lines)]
fn snapshot_content(
    state: &crate::ingest::IngestState,
    operation: RetainedOperation,
    allowed_provider_instances: Option<&BTreeSet<String>>,
) -> std::result::Result<(&'static str, Option<Uuid>, SnapshotItems, CoverageSummary), IrisError> {
    let owns_allowed_instance = |thread: &Thread| {
        allowed_provider_instances.is_none_or(|allowed| {
            thread
                .provider_instance
                .as_deref()
                .is_some_and(|instance| allowed.contains(instance))
        })
    };
    match operation {
        RetainedOperation::Messages { thread_id } => {
            let Some(thread) = state.threads.get(&thread_id) else {
                // A scoped query never distinguishes an absent thread from an
                // ungranted one: both fail with the same resource denial.
                return Err(if allowed_provider_instances.is_some() {
                    RetainedError::ResourceNotGranted.into()
                } else {
                    IrisError::RetainedThreadNotFound(thread_id.to_string())
                });
            };
            if !owns_allowed_instance(thread) {
                return Err(RetainedError::ResourceNotGranted.into());
            }
            let mut items: Vec<Message> = state
                .messages
                .iter()
                .filter(|message| message.thread_id == thread_id)
                .cloned()
                .collect();
            items.sort_by(compare_messages);
            let (oldest, newest) = message_bounds(&items);
            let coverage = coverage_summary(
                if state.messages.is_empty() {
                    CoverageStatus::NotAcquired
                } else {
                    CoverageStatus::Partial
                },
                state.generation,
                oldest,
                newest,
                attachment_content_status(&items),
                if state.messages.is_empty() {
                    "not_yet_synchronized"
                } else {
                    "source_limited"
                },
            );
            Ok((
                "messages",
                Some(thread_id),
                SnapshotItems::Messages(items),
                coverage,
            ))
        }
        RetainedOperation::Threads => {
            let mut items: Vec<Thread> = state
                .threads
                .values()
                .filter(|thread| owns_allowed_instance(thread))
                .cloned()
                .collect();
            for thread in &mut items {
                if let Some(scope) = thread_scope(thread)
                    && let Some(generation) = archived_generation(state, &scope, thread.id)
                {
                    mark_thread_archived(&mut thread.metadata, generation);
                }
            }
            items.sort_by(compare_threads);
            let oldest = items.iter().map(|thread| thread.last_message_at).min();
            let newest = items.iter().map(|thread| thread.last_message_at).max();
            let coverage = coverage_summary(
                if items.is_empty() {
                    CoverageStatus::NotAcquired
                } else {
                    CoverageStatus::Partial
                },
                state.generation,
                oldest,
                newest,
                AttachmentContentStatus::NotApplicable,
                if items.is_empty() {
                    "not_yet_synchronized"
                } else {
                    "source_limited"
                },
            );
            Ok(("threads", None, SnapshotItems::Threads(items), coverage))
        }
        RetainedOperation::Contacts => {
            let mut items: Vec<Contact> = state
                .contacts
                .values()
                .filter(|contact| {
                    allowed_provider_instances.is_none_or(|allowed| {
                        contact
                            .provider_instance
                            .as_deref()
                            .is_some_and(|instance| allowed.contains(instance))
                    })
                })
                .cloned()
                .collect();
            items.sort_by(compare_contacts);
            let coverage = coverage_summary(
                if items.is_empty() {
                    CoverageStatus::NotAcquired
                } else {
                    CoverageStatus::Partial
                },
                state.generation,
                None,
                None,
                AttachmentContentStatus::NotApplicable,
                if items.is_empty() {
                    "not_yet_synchronized"
                } else {
                    "source_limited"
                },
            );
            Ok(("contacts", None, SnapshotItems::Contacts(items), coverage))
        }
    }
}

const fn operation_kind(operation: &RetainedOperation) -> &'static str {
    match operation {
        RetainedOperation::Messages { .. } => "messages",
        RetainedOperation::Threads => "threads",
        RetainedOperation::Contacts => "contacts",
    }
}

const fn operation_thread(operation: &RetainedOperation) -> Option<Uuid> {
    match operation {
        RetainedOperation::Messages { thread_id } => Some(*thread_id),
        RetainedOperation::Threads | RetainedOperation::Contacts => None,
    }
}

fn coverage_summary(
    status: CoverageStatus,
    generation: u64,
    oldest: Option<DateTime<Utc>>,
    newest: Option<DateTime<Utc>>,
    attachment_content: AttachmentContentStatus,
    reason: &str,
) -> CoverageSummary {
    CoverageSummary {
        status,
        as_of_generation: generation,
        oldest_available_at: oldest,
        newest_available_at: newest,
        attachment_content,
        reason: (status != CoverageStatus::Complete).then(|| reason.to_owned()),
    }
}

/// Recover the installation scope recorded in one v1/migrated thread metadata.
fn thread_scope(thread: &Thread) -> Option<IngestScope> {
    let metadata = thread.metadata.as_object()?;
    let installation_id = metadata.get("installation_id")?.as_str()?;
    Some(IngestScope {
        source: thread.source.clone(),
        installation_id: installation_id.to_owned(),
    })
}

/// Expose archive state and its commit generation in the normalized metadata
/// without changing any other pinned thread value.
fn mark_thread_archived(metadata: &mut serde_json::Value, generation: u64) {
    if !metadata.is_object() {
        *metadata = serde_json::json!({});
    }
    if let Some(object) = metadata.as_object_mut() {
        object.insert("archived".to_owned(), serde_json::Value::Bool(true));
        object.insert(
            "archive_generation".to_owned(),
            serde_json::Value::from(generation),
        );
    }
}

fn page_from_record(record: &SnapshotRecord, limit: u32, cursor: String) -> RetainedQueryResult {
    let start = record.position.min(record.items.len());
    let end = start.saturating_add(limit as usize).min(record.items.len());
    let has_more = end < record.items.len();
    let next_cursor = has_more.then_some(cursor);
    let snapshot = SnapshotMetadata {
        schema_version: RETAINED_HISTORY_SCHEMA_VERSION.to_owned(),
        commit_generation: record.commit_generation,
        captured_at: record.captured_at,
    };
    match &record.items {
        SnapshotItems::Messages(items) => {
            // Attachment-content coverage describes the returned page values,
            // while the other coverage fields stay snapshot-scoped.
            let mut coverage = record.coverage.clone();
            coverage.attachment_content = attachment_content_status(&items[start..end]);
            RetainedQueryResult::Messages(RetainedPage {
                items: items[start..end].to_vec(),
                next_cursor,
                snapshot,
                coverage,
            })
        }
        SnapshotItems::Threads(items) => RetainedQueryResult::Threads(RetainedPage {
            items: items[start..end].to_vec(),
            next_cursor,
            snapshot,
            coverage: record.coverage.clone(),
        }),
        SnapshotItems::Contacts(items) => RetainedQueryResult::Contacts(RetainedPage {
            items: items[start..end].to_vec(),
            next_cursor,
            snapshot,
            coverage: record.coverage.clone(),
        }),
    }
}

fn normalize_token(cursor: &str) -> std::result::Result<String, IrisError> {
    let token = cursor.to_ascii_lowercase();
    if token.len() != 32 || !token.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(
            RetainedError::CursorInvalid("cursor is not a retained token".to_owned()).into(),
        );
    }
    Ok(token)
}

fn evict_lru(records: &mut BTreeMap<String, SnapshotRecord>) {
    let Some(oldest) = records
        .iter()
        .min_by(|(left_token, left), (right_token, right)| {
            left.last_used_at
                .cmp(&right.last_used_at)
                .then_with(|| left.created_at.cmp(&right.created_at))
                .then_with(|| left_token.cmp(right_token))
        })
        .map(|(token, _)| token.clone())
    else {
        return;
    };
    records.remove(&oldest);
}

fn backend_id(root: &Path) -> String {
    fs::canonicalize(root)
        .unwrap_or_else(|_| root.to_path_buf())
        .to_string_lossy()
        .into_owned()
}

fn read_snapshots(path: &Path) -> std::result::Result<SnapshotState, IrisError> {
    match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|error| IrisError::Storage(format!("decode retained snapshots: {error}"))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(SnapshotState::default()),
        Err(error) => Err(IrisError::Storage(format!(
            "read retained snapshots: {error}"
        ))),
    }
}

fn write_snapshots_atomically(
    path: &Path,
    snapshots: &SnapshotState,
) -> std::result::Result<(), IrisError> {
    let bytes = serde_json::to_vec(snapshots)
        .map_err(|error| IrisError::Serialization(error.to_string()))?;
    let tmp = path.with_extension("json.tmp");
    let mut file = File::create(&tmp)
        .map_err(|error| IrisError::Storage(format!("create retained snapshots: {error}")))?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(|error| IrisError::Storage(format!("sync retained snapshots: {error}")))?;
    let directory = File::open(
        path.parent()
            .ok_or_else(|| IrisError::Storage("retained snapshots have no parent".to_owned()))?,
    )
    .map_err(|error| IrisError::Storage(format!("open ingest directory: {error}")))?;
    fs::rename(&tmp, path)
        .map_err(|error| IrisError::Storage(format!("commit retained snapshots: {error}")))?;
    let _ = directory.sync_all();
    Ok(())
}

/// Advance a snapshot record's page position before returning its page.
fn advance(record: &mut SnapshotRecord, limit: u32) {
    if record.items.is_empty() {
        record.position = 0;
        return;
    }
    record.position = record
        .position
        .saturating_add(limit as usize)
        .min(record.items.len());
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};
    use iris_core::{
        Attachment, Contact, IngestBatch, IngestMutation, IngestOutcome, IngestStore, Message,
        MessageKind, RetainedError, RetainedOperation, RetainedQuery, Thread,
    };
    use serde_json::json;

    use super::*;

    const THREAD_A: Uuid = Uuid::from_u128(0xa6bb9785_5868_5f08_a91e_3dd3a73af153);
    const THREAD_B: Uuid = Uuid::from_u128(0x6e6d4fea_8ca2_5eb1_8877_f07a29c1fa45);
    const MESSAGE_A1: Uuid = Uuid::from_u128(0x6c814ba7_998f_5988_96d7_08aacf9c7370);
    const MESSAGE_B1: Uuid = Uuid::from_u128(0xe5db7b7d_65ec_5014_97c6_3bab1535e00e);
    const MESSAGE_A2: Uuid = Uuid::from_u128(0x15329add_3fd6_5ed0_8642_2b6e95e8ae99);
    const MESSAGE_A3: Uuid = Uuid::from_u128(0x4386745d_3e64_5a4f_a30b_07fe388153ff);
    const CONTACT_A: Uuid = Uuid::from_u128(0x1d1f6b2d_5e25_5d52_93c9_27881eb3e839);
    const CONTACT_B: Uuid = Uuid::from_u128(0x841f4899_caeb_5455_a804_dfd4a189a612);

    fn scope() -> IngestScope {
        IngestScope::new("telegram", "install-a").unwrap()
    }

    fn registry() -> iris_core::IngestScopeRegistry {
        iris_core::IngestScopeRegistry::new(
            [iris_core::IngestScopeRegistration {
                scope: scope(),
                registration_id: "reg-a".into(),
            }],
            [],
        )
        .unwrap()
    }

    fn store(temp: &tempfile::TempDir) -> LocalFsIngestStore {
        LocalFsIngestStore::new(temp.path(), registry())
    }

    fn contact(id: Uuid, source_id: &str) -> Contact {
        let contact = iris_core::ingested_contact(
            &scope(),
            source_id,
            Some(source_id.into()),
            None,
            json!({}),
        )
        .unwrap();
        assert_eq!(contact.id, id);
        contact
    }

    fn thread(id: Uuid, source_id: &str, seconds: i64) -> Thread {
        let thread = iris_core::ingested_thread(
            &scope(),
            source_id,
            Some(source_id.into()),
            vec![],
            Utc.timestamp_opt(seconds, 0).unwrap(),
            json!({}),
        )
        .unwrap();
        assert_eq!(thread.id, id);
        thread
    }

    fn message(id: Uuid, thread_id: Uuid, text: &str, seconds: i64) -> Message {
        let (session_id, occurrence_id) = match id {
            MESSAGE_A1 => ("chat-7", "m-a1"),
            MESSAGE_A2 => ("chat-7", "m-a2"),
            MESSAGE_A3 => ("chat-7", "m-a3"),
            MESSAGE_B1 => ("chat-8", "m-b1"),
            other => panic!("no synthetic occurrence for {other}"),
        };
        assert_eq!(
            iris_core::ingested_thread_id(&scope(), session_id),
            thread_id
        );
        let message = iris_core::ingested_message(
            &scope(),
            session_id,
            occurrence_id,
            contact(CONTACT_A, "actor-42"),
            MessageKind::Text,
            text.into(),
            vec![],
            Utc.timestamp_opt(seconds, 0).unwrap(),
            false,
            json!({}),
        )
        .unwrap();
        assert_eq!(message.id, id);
        message
    }

    fn batch(replay_key: &str, mutations: Vec<IngestMutation>) -> IngestBatch {
        IngestBatch {
            source: "telegram".into(),
            installation_id: "install-a".into(),
            replay_key: replay_key.into(),
            mutations,
            cursor: None,
            audit: None,
        }
    }

    fn query(operation: RetainedOperation, limit: u32, cursor: Option<String>) -> RetainedQuery {
        RetainedQuery {
            operation,
            limit,
            cursor,
            access_scope: iris_core::DEFAULT_RETAINED_ACCESS_SCOPE.into(),
            allowed_provider_instances: None,
        }
    }

    async fn seed(store: &LocalFsIngestStore) {
        let mutations = vec![
            IngestMutation::UpsertContact(contact(CONTACT_A, "actor-42")),
            IngestMutation::UpsertContact(contact(CONTACT_B, "actor-43")),
            IngestMutation::UpsertThread(thread(THREAD_A, "chat-7", 10)),
            IngestMutation::UpsertThread(thread(THREAD_B, "chat-8", 20)),
            IngestMutation::AppendMessage(message(MESSAGE_A1, THREAD_A, "same body", 10)),
            IngestMutation::AppendMessage(message(MESSAGE_B1, THREAD_B, "same body", 20)),
        ];
        store
            .apply_batch(batch("event-1", mutations))
            .await
            .unwrap();
    }

    fn page_messages(
        result: std::result::Result<RetainedQueryResult, IrisError>,
    ) -> RetainedPage<Message> {
        match result.unwrap() {
            RetainedQueryResult::Messages(page) => page,
            other => panic!("expected messages page, got {other:?}"),
        }
    }

    fn page_threads(
        result: std::result::Result<RetainedQueryResult, IrisError>,
    ) -> RetainedPage<Thread> {
        match result.unwrap() {
            RetainedQueryResult::Threads(page) => page,
            other => panic!("expected threads page, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn independent_store_reads_exact_committed_values() {
        let temp = tempfile::tempdir().unwrap();
        let writer = store(&temp);
        seed(&writer).await;
        drop(writer);

        let reader = store(&temp);
        let page = page_messages(
            reader
                .retained_page(query(
                    RetainedOperation::Messages {
                        thread_id: THREAD_A,
                    },
                    50,
                    None,
                ))
                .await,
        );
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id, MESSAGE_A1);
        assert_eq!(page.items[0].body, "same body");
        assert_eq!(page.snapshot.commit_generation, 1);
        assert_eq!(page.coverage.status, CoverageStatus::Partial);
        assert_eq!(page.coverage.reason.as_deref(), Some("source_limited"));
        assert_eq!(page.next_cursor, None);

        let threads = page_threads(
            reader
                .retained_page(query(RetainedOperation::Threads, 50, None))
                .await,
        );
        assert_eq!(
            threads
                .items
                .iter()
                .map(|thread| thread.id)
                .collect::<Vec<_>>(),
            vec![THREAD_B, THREAD_A]
        );

        let contacts = match reader
            .retained_page(query(RetainedOperation::Contacts, 50, None))
            .await
            .unwrap()
        {
            RetainedQueryResult::Contacts(page) => page,
            other => panic!("expected contacts page, got {other:?}"),
        };
        assert_eq!(
            contacts
                .items
                .iter()
                .map(|contact| contact.id)
                .collect::<Vec<_>>(),
            vec![CONTACT_A, CONTACT_B]
        );
    }

    #[tokio::test]
    async fn pagination_is_mutation_stable_and_binding_checked() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let first = batch(
            "event-1",
            vec![
                IngestMutation::UpsertThread(thread(THREAD_A, "chat-7", 10)),
                IngestMutation::AppendMessage(message(MESSAGE_A1, THREAD_A, "one", 10)),
                IngestMutation::AppendMessage(message(MESSAGE_A2, THREAD_A, "two", 20)),
            ],
        );
        store.apply_batch(first).await.unwrap();
        let page_one = page_messages(
            store
                .retained_page(query(
                    RetainedOperation::Messages {
                        thread_id: THREAD_A,
                    },
                    1,
                    None,
                ))
                .await,
        );
        assert_eq!(page_one.items[0].id, MESSAGE_A1);
        let cursor = page_one.next_cursor.clone().unwrap();

        let second = batch(
            "event-2",
            vec![IngestMutation::AppendMessage(message(
                MESSAGE_A3, THREAD_A, "three", 30,
            ))],
        );
        store.apply_batch(second).await.unwrap();

        let page_two = page_messages(
            store
                .retained_page(query(
                    RetainedOperation::Messages {
                        thread_id: THREAD_A,
                    },
                    1,
                    Some(cursor.clone()),
                ))
                .await,
        );
        assert_eq!(page_two.items[0].id, MESSAGE_A2);
        assert_eq!(page_two.snapshot.commit_generation, 1);
        assert_eq!(page_two.next_cursor, None);

        let fresh = page_messages(
            store
                .retained_page(query(
                    RetainedOperation::Messages {
                        thread_id: THREAD_A,
                    },
                    1,
                    None,
                ))
                .await,
        );
        assert_eq!(fresh.snapshot.commit_generation, 2);

        let mismatch = store
            .retained_page(query(
                RetainedOperation::Messages {
                    thread_id: THREAD_A,
                },
                2,
                Some(cursor.clone()),
            ))
            .await
            .unwrap_err();
        assert!(matches!(
            mismatch,
            IrisError::Retained(RetainedError::CursorInvalid(_))
        ));

        let cross_thread = store
            .retained_page(query(
                RetainedOperation::Messages {
                    thread_id: THREAD_B,
                },
                1,
                Some(cursor),
            ))
            .await
            .unwrap_err();
        assert!(matches!(
            cross_thread,
            IrisError::Retained(RetainedError::CursorInvalid(_))
        ));
    }

    #[tokio::test]
    async fn expired_and_malformed_cursors_are_explicit() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let mutations = vec![
            IngestMutation::UpsertThread(thread(THREAD_A, "chat-7", 10)),
            IngestMutation::AppendMessage(message(MESSAGE_A1, THREAD_A, "one", 10)),
            IngestMutation::AppendMessage(message(MESSAGE_A2, THREAD_A, "two", 20)),
        ];
        store
            .apply_batch(batch("event-1", mutations))
            .await
            .unwrap();
        let page = page_messages(
            store
                .retained_page(query(
                    RetainedOperation::Messages {
                        thread_id: THREAD_A,
                    },
                    1,
                    None,
                ))
                .await,
        );
        let cursor = page.next_cursor.unwrap();

        assert!(matches!(
            store
                .retained_page(query(
                    RetainedOperation::Messages {
                        thread_id: THREAD_A
                    },
                    1,
                    Some("not-a-token".into()),
                ))
                .await
                .unwrap_err(),
            IrisError::Retained(RetainedError::CursorInvalid(_))
        ));
        assert!(matches!(
            store
                .retained_page(query(
                    RetainedOperation::Messages {
                        thread_id: THREAD_A
                    },
                    1,
                    Some("00000000000000000000000000000000".into()),
                ))
                .await
                .unwrap_err(),
            IrisError::Retained(RetainedError::CursorExpired)
        ));

        let mut snapshots = read_snapshots(&store.snapshot_path()).unwrap();
        snapshots.records.get_mut(&cursor).unwrap().expires_at =
            Utc::now() - chrono::Duration::seconds(1);
        write_snapshots_atomically(&store.snapshot_path(), &snapshots).unwrap();

        assert!(matches!(
            store
                .retained_page(query(
                    RetainedOperation::Messages {
                        thread_id: THREAD_A
                    },
                    1,
                    Some(cursor),
                ))
                .await
                .unwrap_err(),
            IrisError::Retained(RetainedError::CursorExpired)
        ));

        let fresh = page_messages(
            store
                .retained_page(query(
                    RetainedOperation::Messages {
                        thread_id: THREAD_A,
                    },
                    50,
                    None,
                ))
                .await,
        );
        assert_eq!(fresh.items.len(), 2);
    }

    #[tokio::test]
    async fn empty_store_is_not_acquired_and_missing_thread_is_explicit() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let threads = page_threads(
            store
                .retained_page(query(RetainedOperation::Threads, 50, None))
                .await,
        );
        assert!(matches!(threads.items.as_slice(), []));
        assert_eq!(threads.coverage.status, CoverageStatus::NotAcquired);
        assert_eq!(
            threads.coverage.reason.as_deref(),
            Some("not_yet_synchronized")
        );

        let error = store
            .retained_page(query(
                RetainedOperation::Messages {
                    thread_id: THREAD_A,
                },
                50,
                None,
            ))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            IrisError::RetainedThreadNotFound(thread_id) if thread_id == THREAD_A.to_string()
        ));
    }

    #[tokio::test]
    async fn replay_does_not_advance_generation() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let mutations = vec![IngestMutation::UpsertThread(thread(THREAD_A, "chat-7", 10))];
        let original = batch("event-1", mutations.clone());
        store.apply_batch(original.clone()).await.unwrap();
        store.apply_batch(original).await.unwrap();
        let page = page_threads(
            store
                .retained_page(query(RetainedOperation::Threads, 50, None))
                .await,
        );
        assert_eq!(page.snapshot.commit_generation, 1);
        store
            .apply_batch(batch("event-2", mutations))
            .await
            .unwrap();
        let page = page_threads(
            store
                .retained_page(query(RetainedOperation::Threads, 50, None))
                .await,
        );
        assert_eq!(page.snapshot.commit_generation, 2);
    }

    #[tokio::test]
    async fn scoped_retained_queries_filter_before_paging_and_deny_unowned_threads() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        seed(&store).await;
        let own_instance = scope().provider_instance();
        let allowed = BTreeSet::from([own_instance]);
        let own_query = |operation| RetainedQuery {
            operation,
            limit: 50,
            cursor: None,
            access_scope: iris_core::DEFAULT_RETAINED_ACCESS_SCOPE.into(),
            allowed_provider_instances: Some(allowed.clone()),
        };
        let page = page_threads(
            store
                .retained_page(own_query(RetainedOperation::Threads))
                .await,
        );
        assert_eq!(page.items.len(), 2, "own scope sees its retained threads");

        let other = BTreeSet::from(["ingest/v1/other-instance".to_owned()]);
        let other_query = |operation| RetainedQuery {
            operation,
            limit: 50,
            cursor: None,
            access_scope: iris_core::DEFAULT_RETAINED_ACCESS_SCOPE.into(),
            allowed_provider_instances: Some(other.clone()),
        };
        let page = page_threads(
            store
                .retained_page(other_query(RetainedOperation::Threads))
                .await,
        );
        assert!(
            page.items.is_empty(),
            "ungranted scope is filtered before paging"
        );
        let denied = store
            .retained_page(other_query(RetainedOperation::Messages {
                thread_id: THREAD_A,
            }))
            .await
            .unwrap_err();
        assert!(matches!(
            denied,
            IrisError::Retained(RetainedError::ResourceNotGranted)
        ));
    }

    #[test]
    fn capacity_is_fixed_and_lru_eviction_is_deterministic() {
        assert_eq!(SNAPSHOT_CAPACITY, 1_024);
        let now = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
        let mut records = BTreeMap::new();
        for index in 0..3_u32 {
            let token = format!("{index:032x}");
            records.insert(
                token,
                SnapshotRecord {
                    operation: "threads".into(),
                    thread_id: None,
                    limit: 50,
                    ordering: RETAINED_ORDERING_VERSION.into(),
                    access_scope: iris_core::DEFAULT_RETAINED_ACCESS_SCOPE.into(),
                    allowed_provider_instances: None,
                    backend_id: "/fixture".into(),
                    commit_generation: 1,
                    captured_at: now,
                    created_at: now + chrono::Duration::seconds(i64::from(index)),
                    expires_at: now + chrono::Duration::minutes(15),
                    last_used_at: now + chrono::Duration::seconds(i64::from(index % 2)),
                    position: 0,
                    items: SnapshotItems::Threads(vec![]),
                    coverage: coverage_summary(
                        CoverageStatus::NotAcquired,
                        1,
                        None,
                        None,
                        AttachmentContentStatus::NotApplicable,
                        "not_yet_synchronized",
                    ),
                },
            );
        }
        evict_lru(&mut records);
        assert!(!records.contains_key("00000000000000000000000000000000"));
        assert!(records.contains_key("00000000000000000000000000000002"));
    }

    #[tokio::test]
    async fn archived_thread_exposes_metadata_and_remains_readable() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        seed(&store).await;
        let archive = batch(
            "event-2",
            vec![IngestMutation::ArchiveThread {
                source: "telegram".into(),
                installation_id: "install-a".into(),
                session_id: "chat-7".into(),
            }],
        );
        assert!(matches!(
            store.apply_batch(archive).await.unwrap(),
            IngestOutcome::Applied { .. }
        ));

        let threads = page_threads(
            store
                .retained_page(query(RetainedOperation::Threads, 50, None))
                .await,
        );
        let archived = threads
            .items
            .iter()
            .find(|thread| thread.id == THREAD_A)
            .unwrap();
        assert_eq!(archived.metadata.get("archived"), Some(&json!(true)));
        assert_eq!(archived.metadata.get("archive_generation"), Some(&json!(2)));
        let live = threads
            .items
            .iter()
            .find(|thread| thread.id == THREAD_B)
            .unwrap();
        assert!(live.metadata.get("archived").is_none());

        // Archived threads remain readable; the message history is untouched.
        let page = page_messages(
            store
                .retained_page(query(
                    RetainedOperation::Messages {
                        thread_id: THREAD_A,
                    },
                    50,
                    None,
                ))
                .await,
        );
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id, MESSAGE_A1);
        assert_eq!(page.items[0].body, "same body");
    }

    #[tokio::test]
    async fn attachment_content_coverage_tracks_the_returned_page() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        let mut with_attachment = message(MESSAGE_A2, THREAD_A, "attached", 20);
        with_attachment.attachments.push(Attachment {
            id: Uuid::from_u128(5),
            mime_type: "text/plain".into(),
            url: "iris://attachment/5".into(),
            filename: None,
            size: None,
        });
        store
            .apply_batch(batch(
                "event-1",
                vec![
                    IngestMutation::UpsertThread(thread(THREAD_A, "chat-7", 20)),
                    IngestMutation::AppendMessage(message(MESSAGE_A1, THREAD_A, "plain", 10)),
                    IngestMutation::AppendMessage(with_attachment),
                ],
            ))
            .await
            .unwrap();

        let page_one = page_messages(
            store
                .retained_page(query(
                    RetainedOperation::Messages {
                        thread_id: THREAD_A,
                    },
                    1,
                    None,
                ))
                .await,
        );
        assert_eq!(page_one.items[0].id, MESSAGE_A1);
        assert_eq!(
            page_one.coverage.attachment_content,
            AttachmentContentStatus::NotApplicable
        );
        let cursor = page_one.next_cursor.clone().unwrap();
        let page_two = page_messages(
            store
                .retained_page(query(
                    RetainedOperation::Messages {
                        thread_id: THREAD_A,
                    },
                    1,
                    Some(cursor),
                ))
                .await,
        );
        assert_eq!(page_two.items[0].id, MESSAGE_A2);
        assert_eq!(
            page_two.coverage.attachment_content,
            AttachmentContentStatus::Complete
        );

        // Snapshot-scoped coverage fields stay pinned across both pages.
        assert_eq!(page_one.coverage.as_of_generation, 1);
        assert_eq!(page_two.coverage.as_of_generation, 1);
        assert_eq!(
            page_one.snapshot.commit_generation,
            page_two.snapshot.commit_generation
        );
    }

    #[tokio::test]
    async fn thread_upsert_cannot_regress_last_message_at() {
        let temp = tempfile::tempdir().unwrap();
        let store = store(&temp);
        store
            .apply_batch(batch(
                "event-1",
                vec![
                    IngestMutation::UpsertThread(thread(THREAD_A, "chat-7", 30)),
                    IngestMutation::AppendMessage(message(MESSAGE_A1, THREAD_A, "body", 30)),
                ],
            ))
            .await
            .unwrap();
        store
            .apply_batch(batch(
                "event-2",
                vec![IngestMutation::UpsertThread(thread(THREAD_A, "chat-7", 5))],
            ))
            .await
            .unwrap();
        let threads = page_threads(
            store
                .retained_page(query(RetainedOperation::Threads, 50, None))
                .await,
        );
        let restored = threads
            .items
            .iter()
            .find(|thread| thread.id == THREAD_A)
            .unwrap();
        assert_eq!(restored.last_message_at, Utc.timestamp_opt(30, 0).unwrap());

        // Even an upsert claiming a newer timestamp cannot exceed the maximum
        // accepted message timestamp.
        store
            .apply_batch(batch(
                "event-3",
                vec![IngestMutation::UpsertThread(thread(THREAD_A, "chat-7", 50))],
            ))
            .await
            .unwrap();
        let threads = page_threads(
            store
                .retained_page(query(RetainedOperation::Threads, 50, None))
                .await,
        );
        let pinned = threads
            .items
            .iter()
            .find(|thread| thread.id == THREAD_A)
            .unwrap();
        assert_eq!(pinned.last_message_at, Utc.timestamp_opt(30, 0).unwrap());
    }
}
