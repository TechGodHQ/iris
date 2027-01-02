//! Local filesystem implementation of Iris's tamper-evident audit trail.

use std::{
    collections::{HashMap, VecDeque},
    fs::OpenOptions,
    future::Future,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

use async_trait::async_trait;
use fs2::FileExt;
use iris_core::{
    AuditCaller, AuditEntry, AuditEvent, AuditFilter, AuditLog, IrisError, RecordOutcome, Result,
};
use sha2::{Digest, Sha256};
use tokio::{fs, sync::Mutex};

tokio::task_local! {
    /// The caller identity bound to the current task, when one is known.
    ///
    /// The HTTP/MCP authorization gate binds the request's mode and non-secret
    /// identity, the CLI and stdio MCP entries bind `local`, and a task with no
    /// binding is background work (`system`). The audit backend stamps this
    /// value onto an event that does not already carry a caller, so provider
    /// record helpers need no extra argument and no event can silently omit
    /// attribution.
    static AUDIT_CALLER: AuditCaller;
}

/// Run `future` with `caller` bound for audit attribution.
pub async fn with_audit_caller<F>(caller: AuditCaller, future: F) -> F::Output
where
    F: Future,
{
    AUDIT_CALLER.scope(caller, future).await
}

/// Run `future` as a local-process caller unless a caller is already bound.
///
/// The HTTP/MCP gate's own binding wins on authenticated requests; the CLI and
/// stdio MCP entries use this to label everything else local without
/// overwriting an enclosing request identity.
pub async fn with_local_caller_if_unset<F>(future: F) -> F::Output
where
    F: Future,
{
    match AUDIT_CALLER.try_with(|_| ()) {
        Ok(()) => future.await,
        Err(_) => AUDIT_CALLER.scope(AuditCaller::local(), future).await,
    }
}

/// The caller bound to this task, or the background `system` caller.
#[must_use]
pub fn current_caller() -> AuditCaller {
    AUDIT_CALLER
        .try_with(Clone::clone)
        .unwrap_or_else(|_| AuditCaller::system())
}

/// Append-only local audit log. Entries are one canonical JSON object per line,
/// grouped by the UTC date of their event timestamp.
#[derive(Debug)]
pub struct LocalFsAuditLog {
    root: PathBuf,
    write_lock: Arc<Mutex<()>>,
}

impl LocalFsAuditLog {
    /// Create an audit log rooted at `root`.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            write_lock: Arc::new(Mutex::new(())),
        }
    }

    async fn read_unordered_entries(&self) -> Result<Vec<AuditEntry>> {
        let mut paths = Vec::new();
        collect_jsonl_paths(&self.root, &mut paths).await?;
        let mut unordered: Vec<AuditEntry> = Vec::new();
        for path in paths {
            let contents = fs::read_to_string(&path).await.map_err(storage_error)?;
            for line in contents.lines().filter(|line| !line.trim().is_empty()) {
                unordered.push(
                    serde_json::from_str(line)
                        .map_err(|e| IrisError::Serialization(e.to_string()))?,
                );
            }
        }
        Ok(unordered)
    }

    async fn read_entries(&self) -> Result<Vec<AuditEntry>> {
        Ok(order_chain(self.read_unordered_entries().await?))
    }

    /// The hash of the newest entry, from the tail marker when it still
    /// names a stored entry with that hash, otherwise from a full chain read.
    /// Callers hold both write locks.
    async fn chain_tail(&self) -> Result<Option<String>> {
        if let Some(hash) = self.read_tail_marker().await {
            return Ok(Some(hash));
        }
        Ok(self
            .read_entries()
            .await?
            .last()
            .map(|entry| entry.self_hash.clone()))
    }

    async fn read_tail_marker(&self) -> Option<String> {
        let text = fs::read_to_string(self.root.join(TAIL_MARKER)).await.ok()?;
        let marker: TailMarker = serde_json::from_str(&text).ok()?;
        let entry_text = fs::read_to_string(
            self.root
                .join(&marker.date)
                .join(format!("{}.jsonl", marker.id)),
        )
        .await
        .ok()?;
        let entry: AuditEntry = serde_json::from_str(entry_text.trim()).ok()?;
        (entry.id == marker.id
            && entry.self_hash == marker.self_hash
            && entry_hash(&entry).ok()? == marker.self_hash)
            .then_some(marker.self_hash)
    }

    async fn write_tail_marker(&self, date: &str, entry: &AuditEntry) {
        let marker = TailMarker {
            id: entry.id,
            date: date.to_owned(),
            self_hash: entry.self_hash.clone(),
        };
        let root = self.root.clone();
        let written = match serde_json::to_string(&marker) {
            Ok(text) => tokio::task::spawn_blocking(move || {
                let temp = root.join(format!(".{TAIL_MARKER}.tmp"));
                std::fs::write(&temp, text)?;
                std::fs::rename(&temp, root.join(TAIL_MARKER))
            })
            .await
            .ok()
            .and_then(std::result::Result::ok),
            Err(_) => None,
        };
        if written.is_none() {
            // A missing marker only costs the next writer a full read; a
            // stale one would fork the chain, so never leave one behind.
            let _ = fs::remove_file(self.root.join(TAIL_MARKER)).await;
        }
    }

    /// Read a stable snapshot while excluding concurrent writers from every
    /// process sharing this audit root.
    async fn entries(&self) -> Result<Vec<AuditEntry>> {
        let _guard = self.write_lock.lock().await;
        let _file_lock = self.acquire_write_lock().await?;
        self.read_entries().await
    }

    /// Acquire an advisory OS-level lock shared by every process using this
    /// audit root. The lock covers tail lookup and entry creation so separate
    /// CLI, MCP, and server processes cannot fork the hash chain.
    async fn acquire_write_lock(&self) -> Result<std::fs::File> {
        fs::create_dir_all(&self.root)
            .await
            .map_err(storage_error)?;
        let path = self.root.join(".iris-audit.lock");
        tokio::task::spawn_blocking(move || {
            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(path)
                .map_err(storage_error)?;
            file.lock_exclusive().map_err(storage_error)?;
            Ok(file)
        })
        .await
        .map_err(|error| IrisError::Storage(error.to_string()))?
    }

    /// Append an entry under both serialization locks, optionally refusing
    /// the append when an entry with the same `(provider, source_id)` key
    /// already exists. Returns the appended entry (or the refusal outcome).
    async fn append_with_key_check(
        &self,
        key: Option<(&str, &str)>,
        mut event: AuditEvent,
    ) -> Result<(AuditEntry, RecordOutcome)> {
        // Attribution is stamped once, before hashing, by the ambient caller
        // bound for this task. No per-append log read is involved: the hash
        // chain tail still comes from the marker or one linear read.
        if event.caller.is_none() {
            event.caller = Some(current_caller());
        }
        let _guard = self.write_lock.lock().await;
        let _file_lock = self.acquire_write_lock().await?;
        if let Some((provider, source_id)) = key {
            let entries = self.read_unordered_entries().await?;
            let duplicate = entries.iter().any(|entry| {
                entry.event.provider == provider
                    && entry.event.source_id.as_deref() == Some(source_id)
            });
            if duplicate {
                return Ok((
                    AuditEntry {
                        id: uuid::Uuid::new_v4(),
                        event,
                        prev_hash: None,
                        self_hash: String::new(),
                    },
                    RecordOutcome::AlreadyRecorded,
                ));
            }
        }
        let previous = self.chain_tail().await?;
        let mut entry = AuditEntry {
            id: uuid::Uuid::new_v4(),
            event,
            prev_hash: previous,
            self_hash: String::new(),
        };
        entry.self_hash = entry_hash(&entry)?;
        let date = entry.event.timestamp.format("%Y-%m-%d").to_string();
        let dir = self.root.join(&date);
        fs::create_dir_all(&dir).await.map_err(storage_error)?;
        let mut line =
            serde_json::to_string(&entry).map_err(|e| IrisError::Serialization(e.to_string()))?;
        line.push('\n');
        // Drop the marker first: if the entry lands but the new marker does
        // not, the next writer must not chain onto the old tail.
        let _ = fs::remove_file(self.root.join(TAIL_MARKER)).await;
        write_entry_atomically(dir, entry.id, line).await?;
        self.write_tail_marker(&date, &entry).await;
        Ok((entry, RecordOutcome::Inserted))
    }
}

#[async_trait]
impl AuditLog for LocalFsAuditLog {
    async fn record(&self, event: AuditEvent) -> Result<AuditEntry> {
        let (entry, _) = self.append_with_key_check(None, event).await?;
        Ok(entry)
    }

    /// Atomically append only when no entry shares the `(provider, source_id)`
    /// key. The check and the append happen under the same in-process mutex
    /// and cross-process advisory lock that guard `record`, so concurrent
    /// writers (including separate CLI/MCP/server processes sharing this
    /// audit root) cannot both observe "no prior entry".
    ///
    /// The persisted event is normalized to carry the key: `event.provider`
    /// and `event.source_id` are overwritten with the passed values so the
    /// uniqueness scan (which compares stored entries' provider and
    /// `source_id`)
    /// always matches what was written for that key.
    async fn record_once(
        &self,
        provider: &str,
        source_id: &str,
        mut event: AuditEvent,
    ) -> Result<RecordOutcome> {
        event.provider = provider.to_string();
        event.source_id = Some(source_id.to_string());
        let (_, outcome) = self
            .append_with_key_check(Some((provider, source_id)), event)
            .await?;
        Ok(outcome)
    }

    async fn query(&self, filter: &AuditFilter) -> Result<Vec<AuditEntry>> {
        let mut entries = self.entries().await?;
        entries.retain(|entry| {
            filter
                .provider
                .as_ref()
                .is_none_or(|v| entry.event.provider == *v)
                && filter.action.is_none_or(|v| entry.event.action == v)
                && filter
                    .source_id
                    .as_ref()
                    .is_none_or(|v| entry.event.source_id.as_ref() == Some(v))
                && filter.since.is_none_or(|v| entry.event.timestamp >= v)
                && filter.until.is_none_or(|v| entry.event.timestamp <= v)
                && filter.principal_id.as_ref().is_none_or(|v| {
                    entry
                        .event
                        .caller
                        .as_ref()
                        .and_then(|caller| caller.principal_id.as_ref())
                        == Some(v)
                })
                && filter.token_id.as_ref().is_none_or(|v| {
                    entry
                        .event
                        .caller
                        .as_ref()
                        .and_then(|caller| caller.token_id.as_ref())
                        == Some(v)
                })
        });
        if let Some(limit) = filter.limit {
            entries.truncate(limit);
        }
        Ok(entries)
    }

    async fn verify_chain(&self) -> Result<bool> {
        let mut prior = None;
        for entry in self.entries().await? {
            if entry.prev_hash != prior || entry.self_hash != entry_hash(&entry)? {
                return Ok(false);
            }
            prior = Some(entry.self_hash);
        }
        Ok(true)
    }
}

/// Publish a complete entry only after its bytes reach stable storage. Readers
/// enumerate only `.jsonl` files, so they cannot observe the temporary file.
async fn write_entry_atomically(dir: PathBuf, id: uuid::Uuid, line: String) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let final_path = dir.join(format!("{id}.jsonl"));
        let temp_path = dir.join(format!(".{id}.tmp"));
        let result = (|| -> std::io::Result<()> {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temp_path)?;
            file.write_all(line.as_bytes())?;
            file.sync_all()?;
            std::fs::rename(&temp_path, &final_path)?;
            OpenOptions::new().read(true).open(&dir)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(&temp_path);
        }
        result.map_err(storage_error)
    })
    .await
    .map_err(|error| IrisError::Storage(error.to_string()))?
}

fn entry_hash(entry: &AuditEntry) -> Result<String> {
    // A struct is serialized in declaration order, providing a stable canonical representation.
    let payload =
        serde_json::json!({"id": entry.id, "event": entry.event, "prev_hash": entry.prev_hash});
    let bytes =
        serde_json::to_vec(&payload).map_err(|e| IrisError::Serialization(e.to_string()))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

async fn collect_jsonl_paths(root: &Path, paths: &mut Vec<PathBuf>) -> Result<()> {
    let mut dates = match fs::read_dir(root).await {
        Ok(directory) => directory,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(storage_error(error)),
    };
    while let Some(date) = dates.next_entry().await.map_err(storage_error)? {
        if !date.file_type().await.map_err(storage_error)?.is_dir() {
            continue;
        }
        let mut entries = fs::read_dir(date.path()).await.map_err(storage_error)?;
        while let Some(entry) = entries.next_entry().await.map_err(storage_error)? {
            let path = entry.path();
            if path
                .extension()
                .is_some_and(|extension| extension == "jsonl")
            {
                paths.push(path);
            }
        }
    }
    Ok(())
}

/// File under the audit root naming the newest entry, so appends do not have
/// to re-read the whole log. Not a `.jsonl` file, so readers skip it.
const TAIL_MARKER: &str = ".iris-audit.tail";

#[derive(serde::Serialize, serde::Deserialize)]
struct TailMarker {
    id: uuid::Uuid,
    date: String,
    self_hash: String,
}

/// Rebuild insertion order from the hash chain in linear time. UUID file
/// names are deliberately opaque, so directory order says nothing. Forked or
/// orphaned entries keep their read order after the chain so `verify_chain`
/// can reject them.
fn order_chain(unordered: Vec<AuditEntry>) -> Vec<AuditEntry> {
    let mut by_previous: HashMap<Option<String>, VecDeque<usize>> = HashMap::new();
    for (index, entry) in unordered.iter().enumerate() {
        by_previous
            .entry(entry.prev_hash.clone())
            .or_default()
            .push_back(index);
    }
    let mut used = vec![false; unordered.len()];
    let mut order = Vec::with_capacity(unordered.len());
    let mut expected_previous: Option<String> = None;
    while let Some(index) = by_previous
        .get_mut(&expected_previous)
        .and_then(VecDeque::pop_front)
    {
        used[index] = true;
        order.push(index);
        expected_previous = Some(unordered[index].self_hash.clone());
    }
    let mut slots: Vec<Option<AuditEntry>> = unordered.into_iter().map(Some).collect();
    let mut ordered: Vec<AuditEntry> = order
        .into_iter()
        .filter_map(|index| slots[index].take())
        .collect();
    ordered.extend(
        slots
            .into_iter()
            .zip(used)
            .filter(|(_, used)| !used)
            .filter_map(|(entry, _)| entry),
    );
    ordered
}

#[allow(clippy::needless_pass_by_value)]
fn storage_error(error: std::io::Error) -> IrisError {
    IrisError::Storage(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::LocalFsAuditLog;
    use chrono::{TimeZone, Utc};
    use iris_core::{AuditAction, AuditEvent, AuditFilter, AuditLog, RecordOutcome};

    fn event(action: AuditAction, source: &str) -> AuditEvent {
        AuditEvent {
            action,
            provider: "telegram".into(),
            source_id: Some(source.into()),
            timestamp: Utc.with_ymd_and_hms(2026, 8, 13, 12, 0, 0).unwrap(),
            metadata: serde_json::json!({"count": 1}),
            caller: None,
        }
    }

    #[tokio::test]
    async fn record_once_inserts_then_reports_already_recorded() {
        let temp = tempfile::tempdir().unwrap();
        let log = LocalFsAuditLog::new(temp.path());
        // The event's own provider/source_id deliberately disagree with the
        // record-once key; the persisted entry must carry the key so the
        // uniqueness scan matches stored data.
        let mut mismatched = event(AuditAction::Normalize, "chat-777");
        mismatched.provider = "wrong-provider".to_string();
        let first = log
            .record_once("telegram", "update-1", mismatched)
            .await
            .unwrap();
        assert_eq!(first, RecordOutcome::Inserted);
        let second = log
            .record_once(
                "telegram",
                "update-1",
                event(AuditAction::Normalize, "update-1"),
            )
            .await
            .unwrap();
        assert_eq!(second, RecordOutcome::AlreadyRecorded);
        // Exactly one entry exists despite two calls, and it carries the key.
        let stored = log.query(&AuditFilter::default()).await.unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].event.provider, "telegram");
        assert_eq!(stored[0].event.source_id.as_deref(), Some("update-1"));
        // A different key still appends.
        let third = log
            .record_once(
                "telegram",
                "update-2",
                event(AuditAction::Normalize, "update-2"),
            )
            .await
            .unwrap();
        assert_eq!(third, RecordOutcome::Inserted);
        assert_eq!(log.query(&AuditFilter::default()).await.unwrap().len(), 2);
        assert!(log.verify_chain().await.unwrap());
    }

    #[tokio::test]
    async fn record_once_is_atomic_across_independent_instances() {
        let temp = tempfile::tempdir().unwrap();
        let first = LocalFsAuditLog::new(temp.path());
        let second = LocalFsAuditLog::new(temp.path());
        let (a, b) = tokio::join!(
            first.record_once(
                "telegram",
                "update-9",
                event(AuditAction::Normalize, "update-9")
            ),
            second.record_once(
                "telegram",
                "update-9",
                event(AuditAction::Normalize, "update-9")
            ),
        );
        let outcomes: Vec<RecordOutcome> = vec![a.unwrap(), b.unwrap()];
        assert_eq!(
            outcomes
                .iter()
                .filter(|o| **o == RecordOutcome::Inserted)
                .count(),
            1,
            "exactly one writer may insert for a given key"
        );
        assert_eq!(first.query(&AuditFilter::default()).await.unwrap().len(), 1);
        assert!(first.verify_chain().await.unwrap());
    }

    #[tokio::test]
    async fn record_still_allows_duplicate_keys() {
        let temp = tempfile::tempdir().unwrap();
        let log = LocalFsAuditLog::new(temp.path());
        log.record(event(AuditAction::Normalize, "same-thread"))
            .await
            .unwrap();
        log.record(event(AuditAction::Send, "same-thread"))
            .await
            .unwrap();
        // Regular record intentionally permits repeated source IDs (normal
        // provider operations repeat thread IDs).
        assert_eq!(log.query(&AuditFilter::default()).await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn records_queries_and_verifies_a_chain() {
        let temp = tempfile::tempdir().unwrap();
        let log = LocalFsAuditLog::new(temp.path());
        let first = log
            .record(event(AuditAction::Normalize, "one"))
            .await
            .unwrap();
        let second = log.record(event(AuditAction::Send, "two")).await.unwrap();
        assert_eq!(second.prev_hash.as_deref(), Some(first.self_hash.as_str()));
        assert!(log.verify_chain().await.unwrap());
        let entries = log
            .query(&AuditFilter {
                action: Some(AuditAction::Send),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(entries, vec![second]);
    }

    #[tokio::test]
    async fn detects_tampered_entry() {
        let temp = tempfile::tempdir().unwrap();
        let log = LocalFsAuditLog::new(temp.path());
        let entry = log
            .record(event(AuditAction::Normalize, "one"))
            .await
            .unwrap();
        let path = temp
            .path()
            .join("2026-08-13")
            .join(format!("{}.jsonl", entry.id));
        let text = tokio::fs::read_to_string(&path)
            .await
            .unwrap()
            .replace("telegram", "forged__");
        tokio::fs::write(path, text).await.unwrap();
        assert!(!log.verify_chain().await.unwrap());
    }

    #[tokio::test]
    async fn serializes_writes_from_independent_log_instances() {
        let temp = tempfile::tempdir().unwrap();
        let first = LocalFsAuditLog::new(temp.path());
        let second = LocalFsAuditLog::new(temp.path());
        let (first_entry, second_entry) = tokio::join!(
            first.record(event(AuditAction::Normalize, "one")),
            second.record(event(AuditAction::Send, "two")),
        );
        first_entry.unwrap();
        second_entry.unwrap();
        assert!(first.verify_chain().await.unwrap());
        assert_eq!(first.query(&AuditFilter::default()).await.unwrap().len(), 2);
    }
    #[tokio::test]
    async fn appends_chain_from_the_tail_marker_and_recover_without_it() {
        let temp = tempfile::tempdir().unwrap();
        let log = LocalFsAuditLog::new(temp.path());
        let first = log
            .record(event(AuditAction::Normalize, "one"))
            .await
            .unwrap();
        assert!(temp.path().join(super::TAIL_MARKER).exists());
        let second = log.record(event(AuditAction::Send, "two")).await.unwrap();
        assert_eq!(second.prev_hash.as_deref(), Some(first.self_hash.as_str()));

        // Without the marker the next append falls back to a full read.
        std::fs::remove_file(temp.path().join(super::TAIL_MARKER)).unwrap();
        let third = log
            .record(event(AuditAction::Normalize, "three"))
            .await
            .unwrap();
        assert_eq!(third.prev_hash.as_deref(), Some(second.self_hash.as_str()));

        // A marker naming an entry whose hash no longer matches is ignored.
        std::fs::write(
            temp.path().join(super::TAIL_MARKER),
            serde_json::json!({"id": first.id, "date": "2026-08-13", "self_hash": "forged"})
                .to_string(),
        )
        .unwrap();
        let fourth = log.record(event(AuditAction::Send, "four")).await.unwrap();
        assert_eq!(fourth.prev_hash.as_deref(), Some(third.self_hash.as_str()));

        assert_eq!(log.query(&AuditFilter::default()).await.unwrap().len(), 4);
        assert!(log.verify_chain().await.unwrap());
    }

    #[tokio::test]
    async fn orders_a_long_chain_regardless_of_file_order() {
        let temp = tempfile::tempdir().unwrap();
        let log = LocalFsAuditLog::new(temp.path());
        let mut recorded = Vec::new();
        for index in 0..40 {
            recorded.push(
                log.record(event(AuditAction::Normalize, &format!("entry-{index}")))
                    .await
                    .unwrap(),
            );
        }
        let read = log.query(&AuditFilter::default()).await.unwrap();
        assert_eq!(read, recorded);
        assert!(log.verify_chain().await.unwrap());
    }

    #[tokio::test]
    async fn legacy_entries_without_a_caller_parse_and_the_chain_continues() {
        use iris_core::{AuditAuthMode, AuditCaller, AuditEntry};

        let temp = tempfile::tempdir().unwrap();
        let log = LocalFsAuditLog::new(temp.path());
        let id = uuid::Uuid::new_v4();
        // Current-format (pre-caller) canonical bytes: no `caller` key.
        let mut legacy: AuditEntry = serde_json::from_value(serde_json::json!({
            "id": id,
            "event": {
                "action": "normalize",
                "provider": "telegram",
                "source_id": "legacy-1",
                "timestamp": "2026-08-13T12:00:00Z",
                "metadata": {"count": 1}
            },
            "prev_hash": null,
            "self_hash": ""
        }))
        .expect("legacy entry parses without a caller");
        legacy.self_hash = super::entry_hash(&legacy).unwrap();
        let dir = temp.path().join("2026-08-13");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(format!("{id}.jsonl")),
            format!("{}\n", serde_json::to_string(&legacy).unwrap()),
        )
        .unwrap();

        let next = log.record(event(AuditAction::Send, "new-1")).await.unwrap();
        assert_eq!(next.prev_hash.as_deref(), Some(legacy.self_hash.as_str()));
        assert!(log.verify_chain().await.unwrap());
        let entries = log.query(&AuditFilter::default()).await.unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].event.caller, None);
        assert_eq!(
            entries[1].event.caller,
            Some(AuditCaller::system()),
            "an unbound task is background work"
        );
        assert_eq!(
            entries[1].event.caller.as_ref().unwrap().auth_mode,
            AuditAuthMode::System
        );
    }

    #[tokio::test]
    async fn bound_callers_are_stamped_and_queryable_by_principal_and_token() {
        use iris_core::{AuditCaller, AuditEntry};

        let temp = tempfile::tempdir().unwrap();
        let log = LocalFsAuditLog::new(temp.path());
        let system = log
            .record(event(AuditAction::Normalize, "system-1"))
            .await
            .unwrap();
        assert_eq!(system.event.caller, Some(AuditCaller::system()));
        let local =
            super::with_local_caller_if_unset(log.record(event(AuditAction::Send, "local-1")))
                .await
                .unwrap();
        assert_eq!(local.event.caller, Some(AuditCaller::local()));
        let scoped = super::with_audit_caller(
            AuditCaller::scoped("TA-9", "P-9", "C-9"),
            log.record(event(AuditAction::Send, "scoped-1")),
        )
        .await
        .unwrap();
        assert_eq!(
            scoped.event.caller,
            Some(AuditCaller::scoped("TA-9", "P-9", "C-9"))
        );
        // A nested local binding must not overwrite an enclosing request caller.
        let nested = super::with_audit_caller(
            AuditCaller::scoped("TA-9", "P-9", "C-9"),
            super::with_local_caller_if_unset(log.record(event(AuditAction::Send, "scoped-2"))),
        )
        .await
        .unwrap();
        assert_eq!(
            nested.event.caller.as_ref().unwrap().token_id.as_deref(),
            Some("TA-9")
        );

        let by_principal: Vec<AuditEntry> = log
            .query(&AuditFilter {
                principal_id: Some("P-9".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(by_principal, vec![scoped, nested]);
        let by_token = log
            .query(&AuditFilter {
                token_id: Some("TA-9".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(by_token.len(), 2);
        assert_eq!(
            log.query(&AuditFilter {
                token_id: Some("TA-OTHER".into()),
                ..Default::default()
            })
            .await
            .unwrap(),
            Vec::new()
        );
    }
}
