//! Durable receipt record storage and T5 acceptance flow.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

use chrono::Utc;
use fs2::FileExt;
use iris_core::{IngestBatch, IngestMutation};
use iris_providers::claude_hooks::{
    HookMappingResult, HookProjection, HookReceipt, HookReceiptEnvelope, HookSourceConfig,
    IgnoredReason, RejectedReason, UnsupportedReason, map_receipt,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    error::ReceiptError,
    record::{
        MAX_RECEIPT_KEY_LEN, RECEIPT_RECORD_SCHEMA_VERSION, ReceiptRecord, ReceiptRecordFile,
        is_sha256_hex, record_stem, sha256_hex,
    },
};

/// One acceptance outcome for a hook occurrence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReceiptOutcome {
    /// A normalized receipt was durably recorded before any submission.
    Accepted(Box<ReceiptRecord>),
    /// The mapper deliberately ignored the receipt; nothing was persisted.
    Ignored {
        /// Exact mapper ignore reason.
        reason: IgnoredReason,
    },
    /// The bridge or mapper rejected the receipt; nothing was persisted.
    Rejected {
        /// Exact mapper rejection reason.
        reason: RejectedReason,
        /// Offending field, when the mapper can name it without its content.
        field: Option<String>,
    },
    /// The receipt is known but not normalized in v1; nothing was persisted.
    Unsupported {
        /// Exact mapper unsupported reason.
        reason: UnsupportedReason,
        /// Known semantic kind, never the raw hook event name.
        hook_kind: Option<String>,
    },
}

/// Durable local store for fixed receipt records.
///
/// The store owns the receipt boundary below the COD-496 spool: it mints the
/// occurrence identity and timestamp once, persists the exact normalized batch
/// before returning acceptance, and reuses that record on every retry.
#[derive(Debug, Clone)]
pub struct ReceiptStore {
    root: PathBuf,
}

impl ReceiptStore {
    /// Open or create a receipt store rooted at `root`.
    ///
    /// The root, `records/`, `locks/` and `quarantine/` directories are created
    /// with mode `0700` on Unix.
    ///
    /// # Errors
    /// Returns [`ReceiptError::StateDirectory`] when a directory cannot be
    /// created or secured.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, ReceiptError> {
        let root = root.into();
        ensure_private_dir(&root).map_err(|error| state_error(&error))?;
        ensure_private_dir(&root.join("records")).map_err(|error| state_error(&error))?;
        ensure_private_dir(&root.join("locks")).map_err(|error| state_error(&error))?;
        ensure_private_dir(&root.join("quarantine")).map_err(|error| state_error(&error))?;
        Ok(Self { root })
    }

    /// Accept a parsed hook payload, deriving its stable receipt key from the
    /// configured source, installation and canonical payload.
    ///
    /// # Errors
    /// Returns a [`ReceiptError`] when the key, record store or batch is
    /// invalid, or when a write could not be completed. No error outcome means
    /// acceptance.
    pub fn accept(
        &self,
        config: &HookSourceConfig,
        payload: &Value,
    ) -> Result<ReceiptOutcome, ReceiptError> {
        let receipt_key = derive_receipt_key(config, payload)?;
        self.accept_with_key(&receipt_key, config, payload)
    }

    /// Accept raw hook stdin bytes, distinguishing an unparseable payload as the
    /// bridge-stage `malformed_json` rejection.
    ///
    /// # Errors
    /// Returns a [`ReceiptError`] for store or write failures only.
    pub fn accept_raw(
        &self,
        config: &HookSourceConfig,
        raw_payload: &[u8],
    ) -> Result<ReceiptOutcome, ReceiptError> {
        serde_json::from_slice::<Value>(raw_payload).map_or(
            Ok(ReceiptOutcome::Rejected {
                reason: RejectedReason::MalformedJson,
                field: None,
            }),
            |payload| self.accept(config, &payload),
        )
    }

    /// Load the durable record for a receipt key, if one exists.
    ///
    /// A malformed or truncated record is quarantined with a content-free
    /// diagnostic and reported as [`ReceiptError::CorruptRecord`]; a missing
    /// record returns `Ok(None)`.
    ///
    /// # Errors
    /// Returns [`ReceiptError::Read`] when the record cannot be read and
    /// [`ReceiptError::CorruptRecord`] after quarantining an unusable record.
    pub fn load(&self, receipt_key: &str) -> Result<Option<ReceiptRecord>, ReceiptError> {
        let stem = record_stem(receipt_key);
        let path = self.records_dir().join(format!("{stem}.json"));
        match Self::load_record(&path)? {
            Loaded::Found(record) => Ok(Some(record)),
            Loaded::Corrupt if path.exists() => {
                let diagnostic = self.quarantine(&path, "malformed_or_truncated_record")?;
                Err(ReceiptError::CorruptRecord { diagnostic })
            }
            Loaded::Corrupt => Ok(None),
        }
    }

    /// Remove the durable record for a receipt key, if present.
    ///
    /// Intended only for spool retention of acknowledged entries and explicit
    /// operator purges; the caller owns the policy decision.
    ///
    /// # Errors
    /// Returns [`ReceiptError::Write`] when the record exists but cannot be
    /// removed.
    pub fn remove_record(&self, receipt_key: &str) -> Result<bool, ReceiptError> {
        let stem = record_stem(receipt_key);
        let path = self.records_dir().join(format!("{stem}.json"));
        match fs::remove_file(&path) {
            Ok(()) => {
                sync_directory(&self.records_dir()).map_err(|error| {
                    ReceiptError::Write(format!("sync receipt directory: {error}"))
                })?;
                Ok(true)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(ReceiptError::Write(format!(
                "remove receipt record {}: {error}",
                path.display()
            ))),
        }
    }

    /// Accept a parsed hook payload under an explicit stable receipt key.
    ///
    /// The same key always returns the same occurrence identity, timestamp and
    /// exact batch. A different key creates a distinct occurrence, even when
    /// the payload text is identical.
    ///
    /// # Errors
    /// Returns a [`ReceiptError`] when the key, record store or batch is
    /// invalid, a stored record is corrupt (and quarantined), or a write could
    /// not be completed.
    pub fn accept_with_key(
        &self,
        receipt_key: &str,
        config: &HookSourceConfig,
        payload: &Value,
    ) -> Result<ReceiptOutcome, ReceiptError> {
        let receipt_key = receipt_key.trim();
        if receipt_key.is_empty() || receipt_key.len() > MAX_RECEIPT_KEY_LEN {
            return Err(ReceiptError::InvalidReceiptKey);
        }
        let payload_bytes = serde_json::to_vec(payload)?;
        let payload_sha256 = sha256_hex(&payload_bytes);
        let stem = record_stem(receipt_key);
        let _lock = self.lock_record(&stem)?;
        let path = self.records_dir().join(format!("{stem}.json"));

        if path.exists() {
            return self.accept_existing(&path, receipt_key, &payload_sha256, config);
        }

        let occurrence_id = Uuid::new_v4().to_string();
        let received_at = Utc::now();
        let envelope = HookReceiptEnvelope {
            config: config.clone(),
            receipt: HookReceipt {
                occurrence_id: occurrence_id.clone(),
                received_at,
            },
            payload: payload.clone(),
        };
        match map_receipt(&envelope) {
            HookMappingResult::Normalized(projection) => {
                let batch = batch_from_projection(config, receipt_key, *projection);
                batch
                    .validate_scope()
                    .map_err(|error| ReceiptError::InvalidBatch(error.to_string()))?;
                let batch_json = serde_json::to_string(&batch)?;
                let record = ReceiptRecord {
                    receipt_key: receipt_key.to_owned(),
                    payload_sha256,
                    occurrence_id,
                    received_at,
                    batch_json,
                };
                self.write_record(&path, &record)?;
                Ok(ReceiptOutcome::Accepted(Box::new(record)))
            }
            HookMappingResult::Ignored { reason } => Ok(ReceiptOutcome::Ignored { reason }),
            HookMappingResult::Rejected { reason, field } => {
                Ok(ReceiptOutcome::Rejected { reason, field })
            }
            HookMappingResult::Unsupported { reason, hook_kind } => {
                Ok(ReceiptOutcome::Unsupported { reason, hook_kind })
            }
        }
    }

    /// Load an existing record for a key and confirm it still binds the same
    /// payload and configured scope.
    fn accept_existing(
        &self,
        path: &Path,
        receipt_key: &str,
        payload_sha256: &str,
        config: &HookSourceConfig,
    ) -> Result<ReceiptOutcome, ReceiptError> {
        match Self::load_record(path)? {
            Loaded::Found(record) => {
                if record.receipt_key != receipt_key {
                    let diagnostic = self.quarantine(path, "record_key_mismatch")?;
                    return Err(ReceiptError::CorruptRecord { diagnostic });
                }
                Self::verify_binding(&record, receipt_key, payload_sha256, config)?;
                Ok(ReceiptOutcome::Accepted(Box::new(record)))
            }
            Loaded::Corrupt => {
                let diagnostic = self.quarantine(path, "malformed_or_truncated_record")?;
                Err(ReceiptError::CorruptRecord { diagnostic })
            }
        }
    }

    fn verify_binding(
        record: &ReceiptRecord,
        receipt_key: &str,
        payload_sha256: &str,
        config: &HookSourceConfig,
    ) -> Result<(), ReceiptError> {
        if record.payload_sha256 != payload_sha256 {
            return Err(ReceiptError::PayloadMismatch);
        }
        let batch: IngestBatch = serde_json::from_str(&record.batch_json)
            .map_err(|error| ReceiptError::InvalidRecord(error.to_string()))?;
        if batch.source != config.source
            || batch.installation_id != config.installation_id
            || batch.replay_key != receipt_key
        {
            return Err(ReceiptError::InvalidRecord(
                "stored batch does not match the configured scope or receipt key".to_owned(),
            ));
        }
        Ok(())
    }

    fn records_dir(&self) -> PathBuf {
        self.root.join("records")
    }

    fn locks_dir(&self) -> PathBuf {
        self.root.join("locks")
    }

    fn quarantine_dir(&self) -> PathBuf {
        self.root.join("quarantine")
    }

    fn lock_record(&self, stem: &str) -> Result<File, ReceiptError> {
        let path = self.locks_dir().join(format!("{stem}.lock"));
        let file = open_private_lock(&path).map_err(|error| {
            ReceiptError::Read(format!(
                "open receipt record lock {}: {error}",
                path.display()
            ))
        })?;
        file.lock_exclusive().map_err(|error| {
            ReceiptError::Read(format!("lock receipt record {}: {error}", path.display()))
        })?;
        Ok(file)
    }

    fn load_record(path: &Path) -> Result<Loaded, ReceiptError> {
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Loaded::Corrupt),
            Err(error) => {
                return Err(ReceiptError::Read(format!(
                    "read receipt record {}: {error}",
                    path.display()
                )));
            }
        };
        let Ok(file) = serde_json::from_slice::<ReceiptRecordFile>(&bytes) else {
            return Ok(Loaded::Corrupt);
        };
        if file.schema_version != RECEIPT_RECORD_SCHEMA_VERSION
            || file.receipt_key.trim().is_empty()
            || file.receipt_key.len() > MAX_RECEIPT_KEY_LEN
            || file.occurrence_id.trim().is_empty()
            || !is_sha256_hex(&file.payload_sha256)
        {
            return Ok(Loaded::Corrupt);
        }
        let record = file.into_record();
        let Ok(batch) = serde_json::from_str::<IngestBatch>(&record.batch_json) else {
            return Ok(Loaded::Corrupt);
        };
        if batch.validate_scope().is_err() {
            return Ok(Loaded::Corrupt);
        }
        Ok(Loaded::Found(record))
    }

    fn write_record(&self, path: &Path, record: &ReceiptRecord) -> Result<(), ReceiptError> {
        let file = ReceiptRecordFile::new(record)?;
        let bytes = serde_json::to_vec(&file)?;
        let temp_path =
            self.records_dir()
                .join(format!(".{}.{}.tmp", record.record_stem(), Uuid::new_v4()));
        let result = self.write_atomic(path, &temp_path, &bytes);
        if result.is_err() {
            let _ = fs::remove_file(&temp_path);
        }
        result
    }

    fn write_atomic(
        &self,
        path: &Path,
        temp_path: &Path,
        bytes: &[u8],
    ) -> Result<(), ReceiptError> {
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(temp_path).map_err(|error| {
            ReceiptError::Write(format!("create receipt record {}: {error}", path.display()))
        })?;
        file.write_all(bytes).map_err(|error| {
            ReceiptError::Write(format!("write receipt record {}: {error}", path.display()))
        })?;
        file.sync_all().map_err(|error| {
            ReceiptError::Write(format!("sync receipt record {}: {error}", path.display()))
        })?;
        drop(file);
        fs::rename(temp_path, path).map_err(|error| {
            ReceiptError::Write(format!("commit receipt record {}: {error}", path.display()))
        })?;
        sync_directory(&self.records_dir())
            .map_err(|error| ReceiptError::Write(format!("sync receipt directory: {error}")))?;
        Ok(())
    }

    fn quarantine(&self, path: &Path, reason: &'static str) -> Result<PathBuf, ReceiptError> {
        let stem = path
            .file_stem()
            .and_then(|value| value.to_str())
            .unwrap_or("record");
        let id = Uuid::new_v4();
        let quarantined = self.quarantine_dir().join(format!("{stem}-{id}.corrupt"));
        fs::rename(path, &quarantined).map_err(|error| {
            ReceiptError::Write(format!(
                "quarantine receipt record {}: {error}",
                path.display()
            ))
        })?;
        let diagnostic = self.quarantine_dir().join(format!("{stem}-{id}.diag.json"));
        let body = serde_json::json!({
            "schema_version": 1,
            "reason": reason,
            "record_file": path.file_name().and_then(|value| value.to_str()),
            "detected_at": Utc::now(),
        });
        let bytes = serde_json::to_vec(&body)?;
        Self::write_private_bytes(&diagnostic, &bytes)?;
        Ok(diagnostic)
    }

    fn write_private_bytes(path: &Path, bytes: &[u8]) -> Result<(), ReceiptError> {
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(path).map_err(|error| {
            ReceiptError::Write(format!(
                "create receipt diagnostic {}: {error}",
                path.display()
            ))
        })?;
        file.write_all(bytes).map_err(|error| {
            ReceiptError::Write(format!(
                "write receipt diagnostic {}: {error}",
                path.display()
            ))
        })?;
        file.sync_all().map_err(|error| {
            ReceiptError::Write(format!(
                "sync receipt diagnostic {}: {error}",
                path.display()
            ))
        })?;
        Ok(())
    }
}

#[derive(Debug)]
enum Loaded {
    Found(ReceiptRecord),
    Corrupt,
}

/// Derive the default stable receipt key for a parsed hook payload.
///
/// Canonicalization is `serde_json`'s compact, key-sorted object encoding. The
/// key covers the configured source and installation plus the complete parsed
/// payload; body text alone is never a deduplication key.
///
/// # Errors
/// Returns [`ReceiptError::PayloadEncoding`] when the payload cannot be
/// serialized.
pub fn derive_receipt_key(
    config: &HookSourceConfig,
    payload: &Value,
) -> Result<String, ReceiptError> {
    let canonical = serde_json::to_vec(payload)?;
    let mut hasher = Sha256::new();
    hasher.update(b"iris.claude-hooks/receipt-key/v1\0");
    hasher.update(config.source.as_bytes());
    hasher.update([0]);
    hasher.update(config.installation_id.as_bytes());
    hasher.update([0]);
    hasher.update(&canonical);
    Ok(format!("{:x}", hasher.finalize()))
}

fn batch_from_projection(
    config: &HookSourceConfig,
    receipt_key: &str,
    projection: HookProjection,
) -> IngestBatch {
    let mut mutations = Vec::with_capacity(3);
    if let Some(contact) = projection.contact {
        mutations.push(IngestMutation::UpsertContact(contact));
    }
    mutations.push(IngestMutation::UpsertThread(projection.thread));
    mutations.push(IngestMutation::AppendMessage(projection.message));
    IngestBatch {
        source: config.source.clone(),
        installation_id: config.installation_id.clone(),
        replay_key: receipt_key.to_owned(),
        mutations,
        cursor: None,
        audit: None,
    }
}

fn state_error(error: &io::Error) -> ReceiptError {
    ReceiptError::StateDirectory(error.to_string())
}

fn ensure_private_dir(path: &Path) -> io::Result<()> {
    fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn open_private_lock(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.create(true).read(true).write(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

#[cfg(not(unix))]
fn sync_directory(_path: &Path) -> io::Result<()> {
    Ok(())
}
