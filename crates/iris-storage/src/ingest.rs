//! Durable local filesystem backend for normalized ingest batches.
//!
//! A single JSON snapshot is deliberately used for the first ingest backend so
//! every normalized mutation, replay record, cursor, and audit event has one
//! atomic rename boundary. The lock file serializes independent processes.
//!
//! The snapshot is explicitly installation-scoped. Replay records, cursors and
//! archive state are keyed by [`IngestScope`]; a pre-v1 (v0) source-scoped
//! snapshot is migrated once, under the same exclusive lock, through the
//! operator-declared legacy mapping before any reader can observe it.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use fs2::FileExt;
use iris_core::{
    AuditEvent, Contact, IngestBatch, IngestMutation, IngestOutcome, IngestScope,
    IngestScopeRegistry, IngestStore, IngestedArchiveTransition, IngestedCommit,
    IngestedCommitMessage, IrisError, Message, Result, Thread, archive_thread_id, compare_messages,
    verify_ingested_contact, verify_ingested_message, verify_ingested_thread,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Durable ingest snapshot schema written by this implementation.
pub const INGEST_STATE_SCHEMA_VERSION: &str = "ingest-state/v1";

/// A durable, source-agnostic ingest store rooted at one filesystem directory.
#[derive(Debug)]
pub struct LocalFsIngestStore {
    root: PathBuf,
    registry: IngestScopeRegistry,
}

impl LocalFsIngestStore {
    /// Creates an ingest store bound to an exact trusted scope registry.
    ///
    /// A store without a declared scope rejects every batch; there is no
    /// inferred or default installation.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>, registry: IngestScopeRegistry) -> Self {
        Self {
            root: root.into(),
            registry,
        }
    }

    /// The trusted scope registry this store was opened with.
    #[must_use]
    pub const fn registry(&self) -> &IngestScopeRegistry {
        &self.registry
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

    fn publication_path(&self) -> PathBuf {
        self.root.join("ingest-publication.json")
    }

    /// Current durable commit generation represented by the snapshot.
    pub(crate) fn current_generation_sync(&self) -> Result<u64> {
        Ok(self.read_state_sync()?.generation)
    }

    /// Durable publication records newer than `after_generation`, oldest first.
    pub(crate) fn commits_after_sync(&self, after_generation: u64) -> Result<Vec<IngestedCommit>> {
        let state = self.read_state_sync()?;
        Ok(state
            .commits
            .into_iter()
            .filter(|commit| commit.commit_generation > after_generation)
            .collect())
    }

    /// Resolve one commit's ordered messages from the same complete snapshot.
    ///
    /// `None` means the referenced commit or any of its normalized messages is
    /// not yet visible; the publisher must not advance its checkpoint.
    pub(crate) fn resolve_commit_sync(
        &self,
        commit: &IngestedCommit,
    ) -> Result<Option<Vec<Message>>> {
        let state = self.read_state_sync()?;
        if state.generation < commit.commit_generation {
            return Ok(None);
        }
        let Some(stored) = state
            .commits
            .iter()
            .find(|stored| stored.commit_generation == commit.commit_generation)
        else {
            return Ok(None);
        };
        if stored != commit {
            return Ok(None);
        }
        let mut messages = Vec::with_capacity(stored.messages.len());
        for item in &stored.messages {
            let Some(message) = state
                .messages
                .iter()
                .find(|message| message.id == item.message_id)
            else {
                return Ok(None);
            };
            if message.thread_id != item.thread_id {
                return Ok(None);
            }
            messages.push(message.clone());
        }
        Ok(Some(messages))
    }

    /// Persisted publisher checkpoint generation (`0` when none was written).
    pub(crate) fn publication_checkpoint_sync(&self) -> Result<u64> {
        read_publication_checkpoint(&self.publication_path())
    }

    /// Durably advance the publisher checkpoint under the state lock.
    ///
    /// The write is monotonic and refuses a generation beyond the durable
    /// commit generation, so a torn or stale publisher can never claim to have
    /// handed off work the store does not contain.
    pub(crate) fn advance_publication_checkpoint_sync(&self, generation: u64) -> Result<()> {
        fs::create_dir_all(&self.root)
            .map_err(|error| IrisError::Storage(format!("create ingest root: {error}")))?;
        let lock = self.lock_exclusive()?;
        let result = (|| {
            let current = read_publication_checkpoint(&self.publication_path())?;
            if generation <= current {
                return Ok(());
            }
            let state = self.read_state_locked()?;
            if generation > state.generation {
                return Err(IrisError::Config(
                    "publication checkpoint exceeds durable commit generation".into(),
                ));
            }
            write_publication_checkpoint_atomically(&self.publication_path(), generation)
        })();
        let _ = lock.unlock();
        result
    }

    /// Read the durable snapshot without acquiring the lock.
    ///
    /// A v0 snapshot is migrated in place through the trusted legacy mapping
    /// before it is returned; a pre-replacement failure leaves v0 authoritative
    /// because only a complete v1 candidate at a distinct temporary path is
    /// atomically renamed over it.
    pub(crate) fn read_state_locked(&self) -> Result<IngestState> {
        let path = self.state_path();
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(IngestState::v1());
            }
            Err(error) => {
                return Err(IrisError::Storage(format!("read ingest state: {error}")));
            }
        };
        let value: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|error| IrisError::Storage(format!("decode ingest state: {error}")))?;
        if value.get("schema_version").is_none() {
            let legacy: LegacyIngestState = serde_json::from_value(value)
                .map_err(|error| IrisError::Storage(format!("decode v0 ingest state: {error}")))?;
            let migrated = self.migrate_legacy_state(legacy)?;
            write_state_atomically(&path, &migrated)?;
            return Ok(migrated);
        }
        let state: IngestState = serde_json::from_value(value)
            .map_err(|error| IrisError::Storage(format!("decode ingest state: {error}")))?;
        if state.schema_version.as_deref() != Some(INGEST_STATE_SCHEMA_VERSION) {
            return Err(IrisError::Storage(format!(
                "unsupported ingest snapshot schema version: {}",
                state.schema_version.as_deref().unwrap_or("<missing>")
            )));
        }
        Ok(state)
    }

    /// Read the migrated durable snapshot under the exclusive lock.
    pub(crate) fn read_state_sync(&self) -> Result<IngestState> {
        fs::create_dir_all(&self.root)
            .map_err(|error| IrisError::Storage(format!("create ingest root: {error}")))?;
        let lock = self.lock_exclusive()?;
        let result = self.read_state_locked();
        let _ = lock.unlock();
        result
    }

    pub(crate) fn lock_exclusive(&self) -> Result<File> {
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
        Ok(lock)
    }

    /// Migrate one parsed v0 (source-scoped) snapshot to the complete v1
    /// installation-scoped shape.
    ///
    /// Every source present in v0 state must have exactly one declared legacy
    /// mapping. A missing mapping, an ambiguous mapping, or a mapping to an
    /// undeclared scope is rejected and leaves the v0 file untouched.
    #[allow(clippy::too_many_lines)]
    fn migrate_legacy_state(&self, legacy: LegacyIngestState) -> Result<IngestState> {
        let mut scope_for_source: BTreeMap<String, IngestScope> = BTreeMap::new();
        let mut resolution_error: Option<IrisError> = None;
        let mut resolve = |source: &str| -> Option<IngestScope> {
            if let Some(scope) = scope_for_source.get(source) {
                return Some(scope.clone());
            }
            self.registry.legacy_scope(source).map_or_else(
                || {
                    resolution_error.get_or_insert_with(|| {
                        IrisError::Config(format!(
                            "v0 ingest state for source `{source}` has no declared legacy installation mapping"
                        ))
                    });
                    None
                },
                |scope| {
                    scope_for_source.insert(source.to_owned(), scope.clone());
                    Some(scope.clone())
                },
            )
        };

        let mut state = IngestState::v1();
        state.generation = legacy.generation;
        state.audit = legacy.audit;

        for (id, mut contact) in legacy.contacts {
            let Some(scope) = resolve(&contact.source) else {
                continue;
            };
            contact.provider_instance = Some(scope.provider_instance());
            set_root_metadata(
                &mut contact.metadata,
                &scope,
                &[("actor_id", contact.source_id.clone())],
            );
            state.contacts.insert(id, contact);
        }

        let mut thread_sessions: BTreeMap<Uuid, (String, String)> = BTreeMap::new();
        for (id, thread) in &legacy.threads {
            let Some(scope) = resolve(&thread.source) else {
                continue;
            };
            let mut thread = thread.clone();
            thread.provider_instance = Some(scope.provider_instance());
            set_root_metadata(
                &mut thread.metadata,
                &scope,
                &[("session_id", thread.source_id.clone())],
            );
            thread_sessions.insert(*id, (thread.source.clone(), thread.source_id.clone()));
            state.threads.insert(*id, thread);
        }

        for mut message in legacy.messages {
            let Some(scope) = resolve(&message.source) else {
                continue;
            };
            let Some((_, session_id)) = thread_sessions.get(&message.thread_id) else {
                return Err(IrisError::Config(format!(
                    "v0 ingest message {} references an unknown thread",
                    message.id
                )));
            };
            set_root_metadata(
                &mut message.metadata,
                &scope,
                &[
                    ("session_id", session_id.clone()),
                    ("occurrence_id", message.source_id.clone()),
                ],
            );
            state.messages.push(message);
        }

        for (source, replays) in legacy.replays {
            let Some(scope) = resolve(&source) else {
                continue;
            };
            state
                .replays
                .entry(scope.source.clone())
                .or_default()
                .insert(scope.installation_id, replays);
        }
        for (source, value) in legacy.cursors {
            let Some(scope) = resolve(&source) else {
                continue;
            };
            state
                .cursors
                .entry(scope.source.clone())
                .or_default()
                .insert(scope.installation_id, value);
        }
        for (source, threads) in legacy.archived_threads {
            let Some(scope) = resolve(&source) else {
                continue;
            };
            for (source_id, archived) in threads {
                if !archived {
                    continue;
                }
                let Some(thread_id) = legacy_thread_id(&legacy.threads, &source, &source_id) else {
                    return Err(IrisError::Config(format!(
                        "v0 archived thread `{source}`/`{source_id}` has no stored thread"
                    )));
                };
                state
                    .archived_threads
                    .entry(source.clone())
                    .or_default()
                    .entry(scope.installation_id.clone())
                    .or_default()
                    .insert(thread_id.to_string(), true);
            }
        }
        for (source, generations) in legacy.archive_generations {
            let Some(scope) = resolve(&source) else {
                continue;
            };
            for (source_id, generation) in generations {
                let Some(thread_id) = legacy_thread_id(&legacy.threads, &source, &source_id) else {
                    return Err(IrisError::Config(format!(
                        "v0 archive generation `{source}`/`{source_id}` has no stored thread"
                    )));
                };
                state
                    .archive_generations
                    .entry(source.clone())
                    .or_default()
                    .entry(scope.installation_id.clone())
                    .or_default()
                    .insert(thread_id.to_string(), generation);
            }
        }
        for mut commit in legacy.commits {
            let Some(scope) = resolve(&commit.source) else {
                continue;
            };
            commit.installation_id.clone_from(&scope.installation_id);
            for archive in &mut commit.archives {
                archive.installation_id.clone_from(&scope.installation_id);
            }
            state.commits.push(commit);
        }

        if let Some(error) = resolution_error {
            return Err(error);
        }

        // Record the durable registration binding for every migrated scope.
        for source in state.sources() {
            let Some(scope) = self.registry.legacy_scope(&source) else {
                return Err(IrisError::Config(format!(
                    "v0 ingest state for source `{source}` has no declared legacy installation mapping"
                )));
            };
            let Some(registration_id) = self.registry.registration_id(scope) else {
                return Err(IrisError::Config(format!(
                    "v0 ingest source `{source}` maps to an undeclared scope"
                )));
            };
            state
                .scope_registrations
                .entry(scope.source.clone())
                .or_default()
                .insert(scope.installation_id.clone(), registration_id.to_owned());
        }

        Ok(state)
    }

    fn apply_sync(&self, batch: IngestBatch) -> Result<IngestOutcome> {
        batch.validate_scope()?;
        let scope = batch.scope();
        let registration_id = self
            .registry
            .registration_id(&scope)
            .ok_or_else(|| {
                IrisError::Config(format!(
                    "ingest scope is not declared: {}/{}",
                    scope.source, scope.installation_id
                ))
            })?
            .to_owned();

        fs::create_dir_all(&self.root)
            .map_err(|error| IrisError::Storage(format!("create ingest root: {error}")))?;
        let lock = self.lock_exclusive()?;

        let result = (|| {
            let mut state = self.read_state_locked()?;
            self.apply_locked(&mut state, batch, &registration_id)
        })();

        // A successful rename is already committed. Dropping the lock will
        // release it even if explicit unlock reports an I/O error, so do not
        // misreport a committed batch as failed.
        let _ = lock.unlock();
        result
    }

    /// Apply one validated batch to a snapshot while the caller holds the
    /// exclusive state lock.
    #[allow(clippy::too_many_lines)]
    pub(crate) fn apply_locked(
        &self,
        state: &mut IngestState,
        batch: IngestBatch,
        registration_id: &str,
    ) -> Result<IngestOutcome> {
        let scope = batch.scope();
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

        let hash = batch.canonical_hash()?;
        let source = scope.source.clone();
        let installation_id = scope.installation_id.clone();
        let replay_key = batch.replay_key.clone();
        if let Some(existing) = state
            .replays
            .get(&source)
            .and_then(|scopes| scopes.get(&installation_id))
            .and_then(|replays| replays.get(&replay_key))
        {
            return Ok(if existing.hash == hash {
                IngestOutcome::AlreadyApplied {
                    committed_at: existing.committed_at,
                }
            } else {
                IngestOutcome::ReplayConflict
            });
        }

        let (effect, manifest) = apply_mutations(state, &scope, batch.mutations)?;
        match effect {
            BatchEffect::Applied => {}
            BatchEffect::AlreadyPresent => {
                // A distinct replay key re-delivered only immutable
                // messages already stored (for example before archival).
                // Retain replay evidence while leaving the generation,
                // cursor, audit, last_message_at and publication outbox
                // untouched.
                let committed_at = Utc::now();
                state
                    .replays
                    .entry(source)
                    .or_default()
                    .entry(installation_id)
                    .or_default()
                    .insert(replay_key, ReplayRecord { hash, committed_at });
                write_state_atomically(&self.state_path(), state)?;
                return Ok(IngestOutcome::AlreadyPresent);
            }
            BatchEffect::ArchivedThread => return Ok(IngestOutcome::ArchivedThread),
            BatchEffect::MessageConflict => return Ok(IngestOutcome::MessageConflict),
        }
        state.generation = state.generation.saturating_add(1);
        if let Some(cursor) = batch.cursor {
            state
                .cursors
                .entry(cursor.source)
                .or_default()
                .insert(cursor.installation_id, cursor.value);
        }
        let committed_at = Utc::now();
        if let Some(mut audit) = batch.audit {
            // A caller identity supplied by an ingest client is never trusted:
            // attribution is stamped only server-side from the request gate.
            audit.caller = None;
            state.audit.push(audit);
        }
        state
            .replays
            .entry(source.clone())
            .or_default()
            .entry(installation_id.clone())
            .or_default()
            .insert(
                replay_key.clone(),
                ReplayRecord {
                    hash: hash.clone(),
                    committed_at,
                },
            );
        state
            .scope_registrations
            .entry(source.clone())
            .or_default()
            .insert(installation_id.clone(), registration_id.to_owned());
        // The publication record shares the same atomic snapshot
        // boundary as the normalized mutations, replay evidence and
        // generation. A failed or conflicting batch never reaches here.
        state.commits.push(IngestedCommit {
            source,
            installation_id,
            replay_key,
            canonical_hash: hash,
            commit_generation: state.generation,
            committed_at,
            messages: manifest.messages,
            contacts: manifest.contacts,
            threads: manifest.threads,
            archives: manifest.archives,
        });
        write_state_atomically(&self.state_path(), state)?;
        Ok(IngestOutcome::Applied { committed_at })
    }
}

#[async_trait]
impl IngestStore for LocalFsIngestStore {
    async fn apply_batch(&self, batch: IngestBatch) -> Result<IngestOutcome> {
        self.apply_sync(batch)
    }

    fn scope_registration(&self, scope: &IngestScope) -> Result<String> {
        self.registry
            .registration_id(scope)
            .map(ToOwned::to_owned)
            .ok_or_else(|| {
                IrisError::Config(format!(
                    "ingest scope is not declared: {}/{}",
                    scope.source, scope.installation_id
                ))
            })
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

/// Effective manifest of one applied batch, in accepted mutation order.
#[derive(Debug, Default)]
struct BatchManifest {
    messages: Vec<IngestedCommitMessage>,
    contacts: Vec<Uuid>,
    threads: Vec<Uuid>,
    archives: Vec<IngestedArchiveTransition>,
}

/// Apply one batch's mutations to the in-memory state.
///
/// Every mutation is recomputed and verified against the accepted installation
/// scope before it can affect state. The caller persists the state only for
/// [`BatchEffect::Applied`] and [`BatchEffect::AlreadyPresent`]; every other
/// effect leaves durable state and replay evidence untouched. The returned
/// manifest records only effective writes, so a no-op occurrence never appears
/// as a new live publication.
fn apply_mutations(
    state: &mut IngestState,
    scope: &IngestScope,
    mutations: Vec<IngestMutation>,
) -> Result<(BatchEffect, BatchManifest)> {
    let mut touched_threads = BTreeSet::new();
    let mut effective_writes = false;
    let mut already_present = 0_usize;
    let mut manifest = BatchManifest::default();
    for mutation in mutations {
        match mutation {
            IngestMutation::UpsertContact(contact) => {
                verify_ingested_contact(scope, &contact)?;
                manifest.contacts.push(contact.id);
                state.contacts.insert(contact.id, contact);
                effective_writes = true;
            }
            IngestMutation::UpsertThread(thread) => {
                verify_ingested_thread(scope, &thread)?;
                if archived_generation(state, scope, thread.id).is_some() {
                    return Ok((BatchEffect::ArchivedThread, manifest));
                }
                manifest.threads.push(thread.id);
                touched_threads.insert(thread.id);
                state.threads.insert(thread.id, thread);
                effective_writes = true;
            }
            IngestMutation::ArchiveThread {
                source: _,
                installation_id: _,
                session_id,
            } => {
                let thread_id = archive_thread_id(scope, &session_id)?;
                if !state.threads.contains_key(&thread_id) {
                    return Err(IrisError::Config(format!(
                        "archive target thread is not stored: {}/{}",
                        scope.source, session_id
                    )));
                }
                let commit_generation = state.generation.saturating_add(1);
                manifest.archives.push(IngestedArchiveTransition {
                    source: scope.source.clone(),
                    installation_id: scope.installation_id.clone(),
                    session_id,
                });
                state
                    .archived_threads
                    .entry(scope.source.clone())
                    .or_default()
                    .entry(scope.installation_id.clone())
                    .or_default()
                    .insert(thread_id.to_string(), true);
                state
                    .archive_generations
                    .entry(scope.source.clone())
                    .or_default()
                    .entry(scope.installation_id.clone())
                    .or_default()
                    .insert(thread_id.to_string(), commit_generation);
                effective_writes = true;
            }
            IngestMutation::AppendMessage(message) => {
                verify_ingested_message(scope, &message)?;
                if let Some(existing) = state.messages.iter().find(|stored| stored.id == message.id)
                {
                    // A message identity is immutable. Re-delivering the exact
                    // canonical payload is a no-op; any difference fails the
                    // whole transaction as a typed conflict.
                    if *existing != message {
                        return Ok((BatchEffect::MessageConflict, manifest));
                    }
                    already_present += 1;
                    continue;
                }
                if archived_generation(state, scope, message.thread_id).is_some() {
                    return Ok((BatchEffect::ArchivedThread, manifest));
                }
                manifest.messages.push(IngestedCommitMessage {
                    message_id: message.id,
                    thread_id: message.thread_id,
                });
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
    let effect = if effective_writes || already_present == 0 {
        BatchEffect::Applied
    } else {
        BatchEffect::AlreadyPresent
    };
    Ok((effect, manifest))
}

/// Versioned durable ingest snapshot.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct IngestState {
    /// Snapshot schema version; absent on a pre-v1 (v0) snapshot.
    #[serde(default)]
    pub schema_version: Option<String>,
    #[serde(default)]
    pub generation: u64,
    /// Append-only durable publication outbox. Legacy snapshots load with an
    /// empty outbox; its records are added only by a newly applied batch.
    #[serde(default)]
    pub commits: Vec<IngestedCommit>,
    #[serde(default)]
    pub contacts: BTreeMap<Uuid, Contact>,
    #[serde(default)]
    pub threads: BTreeMap<Uuid, Thread>,
    #[serde(default)]
    pub messages: Vec<Message>,
    /// Trusted registration identity recorded on first accepted write, keyed
    /// by source then installation.
    #[serde(default)]
    pub scope_registrations: BTreeMap<String, BTreeMap<String, String>>,
    /// Archive flags keyed by source, installation, then canonical thread ID.
    /// Additive and independent of the thread record so a later upsert cannot
    /// clear them.
    #[serde(default)]
    pub(crate) archived_threads: BTreeMap<String, BTreeMap<String, BTreeMap<String, bool>>>,
    /// Commit generation recorded for each archive transition, keyed by
    /// source, installation, then canonical thread ID. Additive: snapshots
    /// without this map still load and report generation 0.
    #[serde(default)]
    pub(crate) archive_generations: BTreeMap<String, BTreeMap<String, BTreeMap<String, u64>>>,
    #[serde(default)]
    pub(crate) cursors: BTreeMap<String, BTreeMap<String, String>>,
    #[serde(default)]
    pub(crate) replays: BTreeMap<String, BTreeMap<String, BTreeMap<String, ReplayRecord>>>,
    #[serde(default)]
    pub(crate) audit: Vec<AuditEvent>,
}

impl IngestState {
    /// Empty snapshot already in the current schema, with no migration needed.
    #[must_use]
    pub fn v1() -> Self {
        Self {
            schema_version: Some(INGEST_STATE_SCHEMA_VERSION.to_owned()),
            ..Self::default()
        }
    }

    /// Every source namespace represented anywhere in this snapshot.
    fn sources(&self) -> BTreeSet<String> {
        let mut sources = BTreeSet::new();
        sources.extend(self.contacts.values().map(|contact| contact.source.clone()));
        sources.extend(self.threads.values().map(|thread| thread.source.clone()));
        sources.extend(self.messages.iter().map(|message| message.source.clone()));
        sources.extend(self.commits.iter().map(|commit| commit.source.clone()));
        sources.extend(self.cursors.keys().cloned());
        sources.extend(self.replays.keys().cloned());
        sources.extend(self.archived_threads.keys().cloned());
        sources.extend(self.archive_generations.keys().cloned());
        sources
    }
}

/// Pre-v1 (source-scoped) snapshot shape used only for one-time migration.
#[derive(Debug, Default, Deserialize)]
struct LegacyIngestState {
    #[serde(default)]
    generation: u64,
    #[serde(default)]
    commits: Vec<IngestedCommit>,
    #[serde(default)]
    contacts: BTreeMap<Uuid, Contact>,
    #[serde(default)]
    threads: BTreeMap<Uuid, Thread>,
    #[serde(default)]
    messages: Vec<Message>,
    #[serde(default)]
    archived_threads: BTreeMap<String, BTreeMap<String, bool>>,
    #[serde(default)]
    archive_generations: BTreeMap<String, BTreeMap<String, u64>>,
    #[serde(default)]
    cursors: BTreeMap<String, String>,
    #[serde(default)]
    replays: BTreeMap<String, BTreeMap<String, ReplayRecord>>,
    #[serde(default)]
    audit: Vec<AuditEvent>,
}

fn legacy_thread_id(
    threads: &BTreeMap<Uuid, Thread>,
    source: &str,
    source_id: &str,
) -> Option<Uuid> {
    threads
        .iter()
        .find(|(_, thread)| thread.source == source && thread.source_id == source_id)
        .map(|(id, _)| *id)
}

fn set_root_metadata(
    metadata: &mut serde_json::Value,
    scope: &IngestScope,
    fields: &[(&str, String)],
) {
    if !metadata.is_object() {
        *metadata = serde_json::json!({});
    }
    if let Some(object) = metadata.as_object_mut() {
        object.insert("schema_version".to_owned(), serde_json::Value::from(1));
        object.insert(
            "source".to_owned(),
            serde_json::Value::String(scope.source.clone()),
        );
        object.insert(
            "installation_id".to_owned(),
            serde_json::Value::String(scope.installation_id.clone()),
        );
        for (key, value) in fields {
            object.insert((*key).to_owned(), serde_json::Value::String(value.clone()));
        }
    }
}

/// Archive commit generation for one scoped canonical thread, when archived.
///
/// Returns `None` for an unarchived thread and `Some(generation)` for an
/// archived one; snapshots written before generation tracking report `0`.
pub fn archived_generation(
    state: &IngestState,
    scope: &IngestScope,
    thread_id: Uuid,
) -> Option<u64> {
    let key = thread_id.to_string();
    let archived = state
        .archived_threads
        .get(&scope.source)
        .and_then(|scopes| scopes.get(&scope.installation_id))
        .and_then(|threads| threads.get(&key))
        .copied()
        .unwrap_or(false);
    if !archived {
        return None;
    }
    Some(
        state
            .archive_generations
            .get(&scope.source)
            .and_then(|scopes| scopes.get(&scope.installation_id))
            .and_then(|threads| threads.get(&key))
            .copied()
            .unwrap_or(0),
    )
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayRecord {
    pub(crate) hash: String,
    committed_at: DateTime<Utc>,
}

/// Persisted server-publisher checkpoint.
#[derive(Debug, Default, Serialize, Deserialize)]
struct PublicationCheckpoint {
    #[serde(default)]
    generation: u64,
}

fn read_publication_checkpoint(path: &Path) -> Result<u64> {
    match fs::read(path) {
        Ok(bytes) => {
            let checkpoint: PublicationCheckpoint =
                serde_json::from_slice(&bytes).map_err(|error| {
                    IrisError::Storage(format!("decode publication checkpoint: {error}"))
                })?;
            Ok(checkpoint.generation)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(IrisError::Storage(format!(
            "read publication checkpoint: {error}"
        ))),
    }
}

fn write_publication_checkpoint_atomically(path: &Path, generation: u64) -> Result<()> {
    let bytes = serde_json::to_vec(&PublicationCheckpoint { generation })
        .map_err(|error| IrisError::Serialization(error.to_string()))?;
    let tmp = path.with_extension("json.tmp");
    let mut file = File::create(&tmp)
        .map_err(|error| IrisError::Storage(format!("create publication checkpoint: {error}")))?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(|error| IrisError::Storage(format!("sync publication checkpoint: {error}")))?;
    fs::rename(&tmp, path)
        .map_err(|error| IrisError::Storage(format!("commit publication checkpoint: {error}")))?;
    if let Some(parent) = path.parent()
        && let Ok(directory) = File::open(parent)
    {
        let _ = directory.sync_all();
    }
    Ok(())
}

/// Parse one current-schema snapshot. Tests and diagnostics only; readers must
/// use the migrating store path.
#[cfg(test)]
pub fn read_state(path: &Path) -> Result<IngestState> {
    match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|error| IrisError::Storage(format!("decode ingest state: {error}"))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(IngestState::v1()),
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
mod tests;
