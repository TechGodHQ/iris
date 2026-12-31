//! Durable spool queue layered above the T5 receipt boundary.
//!
//! The spool owns delivery state, bounded retry policy, capacity and retention
//! for a fixed receipt record. It never re-mints occurrence identity, rewrites
//! the persisted batch or stores credentials per event.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

use chrono::{DateTime, Utc};
use fs2::FileExt;
use iris_providers::claude_hooks::{
    HookSourceConfig, IgnoredReason, RejectedReason, UnsupportedReason,
};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    entry::{AckKind, EntryState, SpoolEntry, SpoolEntryFile, TerminalCause},
    error::{ReceiptError, SpoolError},
    policy::{AttemptFailure, RetryPolicy, SpoolLimits},
    record::{MAX_RECEIPT_KEY_LEN, ReceiptRecord, record_stem},
    store::{ReceiptOutcome, ReceiptStore, derive_receipt_key},
    submit::{IngestAck, IngestSubmitter, SubmitFailure},
};

const SPOOL_DIR: &str = "spool";
const ENTRIES_DIR: &str = "entries";
const LOCKS_DIR: &str = "locks";
const QUARANTINE_DIR: &str = "quarantine";
const RECORDS_DIR: &str = "records";
const CAPACITY_LOCK: &str = "capacity.lock";

/// The result of accepting one hook payload into the spool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpoolOutcome {
    /// A new durable queue entry was created in the pending state.
    Enqueued(Box<SpoolEntry>),
    /// The occurrence already has a queue entry; its current state is returned.
    AlreadyEnqueued(Box<SpoolEntry>),
    /// The normalized event exceeded the settled bound and is recorded terminal.
    Rejected {
        /// Terminal cause recorded for the rejection.
        cause: TerminalCause,
        /// The recorded terminal entry.
        entry: Box<SpoolEntry>,
    },
    /// The mapper deliberately ignored the receipt; nothing was persisted.
    Ignored {
        /// Exact mapper ignore reason.
        reason: IgnoredReason,
    },
    /// The mapper rejected the receipt; nothing was persisted.
    MapperRejected {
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

/// Current on-disk capacity usage of one spool root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpoolUsage {
    /// Number of live queue entry files.
    pub entries: usize,
    /// Total bytes held by records, entries and quarantine files.
    pub bytes: u64,
}

/// The outcome counts of one delivery pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeliveryReport {
    /// Delivery attempts actually started.
    pub attempted: usize,
    /// Entries acknowledged by Iris in this pass.
    pub acknowledged: usize,
    /// Entries returned to the pending state for a later attempt.
    pub retried: usize,
    /// Entries moved to a terminal state in this pass.
    pub terminal: usize,
}

/// Durable local spool for one configured Iris installation.
#[derive(Debug, Clone)]
pub struct Spool {
    root: PathBuf,
    store: ReceiptStore,
    limits: SpoolLimits,
    policy: RetryPolicy,
}

impl Spool {
    /// Open or create a spool rooted at `root`.
    ///
    /// The T5 receipt store and the `spool/entries`, `spool/locks` and
    /// `spool/quarantine` directories are created with mode `0700` on Unix.
    ///
    /// # Errors
    /// Returns [`SpoolError`] when the policy is invalid or the state layout
    /// cannot be created or secured.
    pub fn open(
        root: impl Into<PathBuf>,
        limits: SpoolLimits,
        policy: RetryPolicy,
    ) -> Result<Self, SpoolError> {
        limits.validate().map_err(SpoolError::InvalidConfig)?;
        policy.validate().map_err(SpoolError::InvalidConfig)?;
        let root = root.into();
        let store = ReceiptStore::open(&root)?;
        let spool_root = root.join(SPOOL_DIR);
        for dir in [
            spool_root.clone(),
            spool_root.join(ENTRIES_DIR),
            spool_root.join(LOCKS_DIR),
            spool_root.join(QUARANTINE_DIR),
        ] {
            ensure_private_dir(&dir).map_err(|error| {
                ReceiptError::StateDirectory(format!("{}: {error}", dir.display()))
            })?;
        }
        Ok(Self {
            root,
            store,
            limits,
            policy,
        })
    }

    /// The configured capacity and retention limits.
    #[must_use]
    pub const fn limits(&self) -> &SpoolLimits {
        &self.limits
    }

    /// The configured delivery retry policy.
    #[must_use]
    pub const fn policy(&self) -> &RetryPolicy {
        &self.policy
    }

    /// Accept a parsed hook payload into the durable spool.
    ///
    /// Acceptance is local durable enqueue only: it does not mean Iris has
    /// committed the batch or that any downstream delivery occurred. Only
    /// [`SpoolOutcome::Enqueued`] or [`SpoolOutcome::AlreadyEnqueued`] in a
    /// non-terminal state means the event is queued.
    ///
    /// # Errors
    /// Returns [`SpoolError`] when the queue is full, the store refuses the
    /// receipt, or a durable write fails.
    pub fn accept(
        &self,
        config: &HookSourceConfig,
        payload: &Value,
    ) -> Result<SpoolOutcome, SpoolError> {
        let receipt_key = derive_receipt_key(config, payload)?;
        self.accept_with_key(&receipt_key, config, payload)
    }

    /// Accept raw hook stdin bytes, distinguishing unparseable input as the
    /// bridge-stage `malformed_json` rejection.
    ///
    /// # Errors
    /// Returns [`SpoolError`] for store or write failures only.
    pub fn accept_raw(
        &self,
        config: &HookSourceConfig,
        raw_payload: &[u8],
    ) -> Result<SpoolOutcome, SpoolError> {
        serde_json::from_slice::<Value>(raw_payload).map_or(
            Ok(SpoolOutcome::MapperRejected {
                reason: RejectedReason::MalformedJson,
                field: None,
            }),
            |payload| self.accept(config, &payload),
        )
    }

    /// Accept a parsed hook payload under an explicit stable receipt key.
    ///
    /// # Errors
    /// See [`Spool::accept`].
    pub fn accept_with_key(
        &self,
        receipt_key: &str,
        config: &HookSourceConfig,
        payload: &Value,
    ) -> Result<SpoolOutcome, SpoolError> {
        let receipt_key = receipt_key.trim();
        if receipt_key.is_empty() || receipt_key.len() > MAX_RECEIPT_KEY_LEN {
            return Err(ReceiptError::InvalidReceiptKey.into());
        }
        let capacity_lock = self.lock_capacity()?;
        let stem = record_stem(receipt_key);
        let entry_lock = self.lock_entry(&stem)?;
        if let Some(existing) = self.load_existing_entry(&stem)? {
            return self.accept_existing(
                &capacity_lock,
                &entry_lock,
                existing,
                receipt_key,
                config,
                payload,
            );
        }
        let now = Utc::now();
        self.prune_acknowledged_locked(now)?;
        let usage = self.usage()?;
        if usage.entries >= self.limits.max_entries || usage.bytes >= self.limits.max_bytes {
            return Err(SpoolError::QueueFull {
                entries: usage.entries,
                bytes: usage.bytes,
            });
        }
        match self.store.accept_with_key(receipt_key, config, payload)? {
            ReceiptOutcome::Accepted(record) => {
                let oversized = normalized_too_large(&record, self.limits.max_event_bytes);
                let state = if oversized {
                    EntryState::Terminal {
                        cause: TerminalCause::EventTooLarge,
                        at: now,
                    }
                } else {
                    EntryState::Pending {
                        next_attempt_at: now,
                    }
                };
                let entry = SpoolEntry::new(receipt_key, &record, now, state);
                self.write_entry(&entry)?;
                if oversized {
                    Ok(SpoolOutcome::Rejected {
                        cause: TerminalCause::EventTooLarge,
                        entry: Box::new(entry),
                    })
                } else {
                    Ok(SpoolOutcome::Enqueued(Box::new(entry)))
                }
            }
            ReceiptOutcome::Ignored { reason } => Ok(SpoolOutcome::Ignored { reason }),
            ReceiptOutcome::Rejected { reason, field } => {
                Ok(SpoolOutcome::MapperRejected { reason, field })
            }
            ReceiptOutcome::Unsupported { reason, hook_kind } => {
                Ok(SpoolOutcome::Unsupported { reason, hook_kind })
            }
        }
    }

    fn accept_existing(
        &self,
        _capacity_lock: &File,
        _entry_lock: &File,
        existing: SpoolEntry,
        receipt_key: &str,
        config: &HookSourceConfig,
        payload: &Value,
    ) -> Result<SpoolOutcome, SpoolError> {
        if self.store.load(receipt_key)?.is_none() {
            let entry = self.mark_terminal(existing, TerminalCause::RecordMissing, Utc::now())?;
            return Ok(SpoolOutcome::AlreadyEnqueued(Box::new(entry)));
        }
        match self.store.accept_with_key(receipt_key, config, payload)? {
            ReceiptOutcome::Accepted(_) => Ok(SpoolOutcome::AlreadyEnqueued(Box::new(existing))),
            ReceiptOutcome::Ignored { reason } => Ok(SpoolOutcome::Ignored { reason }),
            ReceiptOutcome::Rejected { reason, field } => {
                Ok(SpoolOutcome::MapperRejected { reason, field })
            }
            ReceiptOutcome::Unsupported { reason, hook_kind } => {
                Ok(SpoolOutcome::Unsupported { reason, hook_kind })
            }
        }
    }

    /// Load the entry for a receipt key, if present.
    ///
    /// # Errors
    /// Returns [`SpoolError::CorruptEntry`] after quarantining a malformed
    /// entry file, or [`SpoolError`] on read failure.
    pub fn entry(&self, receipt_key: &str) -> Result<Option<SpoolEntry>, SpoolError> {
        let stem = record_stem(receipt_key);
        let path = self.entries_dir().join(format!("{stem}.json"));
        match Self::load_entry_raw(&path)? {
            EntryLoad::Found(entry) => Ok(Some(entry)),
            EntryLoad::Absent => Ok(None),
            EntryLoad::Corrupt => {
                let diagnostic =
                    self.quarantine_entry(&path, &stem, "malformed_or_truncated_entry")?;
                Err(SpoolError::CorruptEntry { diagnostic })
            }
        }
    }

    /// All valid entries, ordered by enqueue time then receipt key.
    ///
    /// Corrupt entry files are quarantined with a content-free diagnostic.
    ///
    /// # Errors
    /// Returns [`SpoolError`] when the entries directory cannot be read.
    pub fn entries(&self) -> Result<Vec<SpoolEntry>, SpoolError> {
        self.scan_entries(true)
    }

    /// Entries whose next delivery attempt is due, including recoverable
    /// in-flight entries left by an interrupted process.
    ///
    /// # Errors
    /// Returns [`SpoolError`] when the entries directory cannot be read.
    pub fn due_entries(&self, now: DateTime<Utc>) -> Result<Vec<SpoolEntry>, SpoolError> {
        let mut entries = self.scan_entries(true)?;
        entries.retain(|entry| match entry.state {
            EntryState::Pending { next_attempt_at } => next_attempt_at <= now,
            EntryState::InFlight { .. } => true,
            EntryState::Acknowledged { .. } | EntryState::Terminal { .. } => false,
        });
        Ok(entries)
    }

    /// Current on-disk capacity usage.
    ///
    /// # Errors
    /// Returns [`SpoolError`] when a state directory cannot be read.
    pub fn usage(&self) -> Result<SpoolUsage, SpoolError> {
        let mut bytes = 0_u64;
        for dir in [
            self.root.join(RECORDS_DIR),
            self.entries_dir(),
            self.quarantine_dir(),
        ] {
            bytes += directory_bytes(&dir).map_err(|error| {
                ReceiptError::Read(format!("measure spool state {}: {error}", dir.display()))
            })?;
        }
        Ok(SpoolUsage {
            entries: json_file_paths(&self.entries_dir())?.len(),
            bytes,
        })
    }

    /// Start a delivery attempt for one entry, making it in-flight/recoverable.
    ///
    /// # Errors
    /// Returns [`SpoolError::InvalidTransition`] when the entry is absent, was
    /// quarantined, or is not pending or in-flight.
    pub fn begin_attempt(
        &self,
        receipt_key: &str,
        now: DateTime<Utc>,
    ) -> Result<SpoolEntry, SpoolError> {
        let stem = record_stem(receipt_key);
        let _entry_lock = self.lock_entry(&stem)?;
        let path = self.entries_dir().join(format!("{stem}.json"));
        let mut entry = match Self::load_entry_raw(&path)? {
            EntryLoad::Found(entry) => entry,
            EntryLoad::Absent => {
                return Err(SpoolError::InvalidTransition(
                    "entry does not exist".to_owned(),
                ));
            }
            EntryLoad::Corrupt => {
                let diagnostic =
                    self.quarantine_entry(&path, &stem, "malformed_or_truncated_entry")?;
                return Err(SpoolError::CorruptEntry { diagnostic });
            }
        };
        match entry.state {
            EntryState::Pending { .. } | EntryState::InFlight { .. } => {}
            EntryState::Acknowledged { .. } | EntryState::Terminal { .. } => {
                return Err(SpoolError::InvalidTransition(
                    "entry is already final".to_owned(),
                ));
            }
        }
        entry.attempts = entry.attempts.saturating_add(1);
        entry.last_attempt_at = Some(now);
        entry.state = EntryState::InFlight { started_at: now };
        self.write_entry(&entry)?;
        Ok(entry)
    }

    /// Record an Iris acknowledgement for an in-flight entry.
    ///
    /// # Errors
    /// Returns [`SpoolError::InvalidTransition`] unless the entry is in-flight.
    pub fn record_ack(
        &self,
        receipt_key: &str,
        ack: AckKind,
        now: DateTime<Utc>,
    ) -> Result<SpoolEntry, SpoolError> {
        let stem = record_stem(receipt_key);
        let _entry_lock = self.lock_entry(&stem)?;
        let path = self.entries_dir().join(format!("{stem}.json"));
        let mut entry = self.load_required_entry(&path, &stem)?;
        if !matches!(entry.state, EntryState::InFlight { .. }) {
            return Err(SpoolError::InvalidTransition(
                "acknowledgement requires an in-flight entry".to_owned(),
            ));
        }
        entry.last_failure = None;
        entry.state = EntryState::Acknowledged {
            ack,
            acknowledged_at: now,
        };
        self.write_entry(&entry)?;
        Ok(entry)
    }

    /// Record a failed delivery attempt for an in-flight entry and apply the
    /// bounded retry policy.
    ///
    /// # Errors
    /// Returns [`SpoolError::InvalidTransition`] unless the entry is in-flight.
    pub fn record_failure(
        &self,
        receipt_key: &str,
        failure: AttemptFailure,
        now: DateTime<Utc>,
    ) -> Result<SpoolEntry, SpoolError> {
        let stem = record_stem(receipt_key);
        let _entry_lock = self.lock_entry(&stem)?;
        let path = self.entries_dir().join(format!("{stem}.json"));
        let mut entry = self.load_required_entry(&path, &stem)?;
        if !matches!(entry.state, EntryState::InFlight { .. }) {
            return Err(SpoolError::InvalidTransition(
                "a failure requires an in-flight entry".to_owned(),
            ));
        }
        entry.last_status = match failure {
            AttemptFailure::Http { status, .. } => Some(status),
            AttemptFailure::Transport | AttemptFailure::InvalidAcknowledgement => None,
        };
        entry.last_failure = Some(failure_class(failure).to_owned());
        entry.state = match self.policy.decide(entry.attempts, failure, now) {
            crate::policy::RetryDecision::Retry { at } => EntryState::Pending {
                next_attempt_at: at,
            },
            crate::policy::RetryDecision::Terminal { cause } => {
                EntryState::Terminal { cause, at: now }
            }
        };
        self.write_entry(&entry)?;
        Ok(entry)
    }

    /// Move an operator-actionable terminal entry back to pending without
    /// changing its receipt record, timestamp, batch or replay key.
    ///
    /// Event-too-large and replay-conflict entries cannot be requeued because
    /// neither condition is repaired by retrying the same event.
    ///
    /// # Errors
    /// Returns [`SpoolError::InvalidTransition`] for non-terminal or
    /// non-requeueable entries.
    pub fn requeue_terminal(
        &self,
        receipt_key: &str,
        now: DateTime<Utc>,
    ) -> Result<SpoolEntry, SpoolError> {
        let stem = record_stem(receipt_key);
        let _entry_lock = self.lock_entry(&stem)?;
        let path = self.entries_dir().join(format!("{stem}.json"));
        let mut entry = self.load_required_entry(&path, &stem)?;
        match entry.state {
            EntryState::Terminal { cause, .. } => match cause {
                TerminalCause::EventTooLarge | TerminalCause::ReplayConflict => {
                    return Err(SpoolError::InvalidTransition(
                        "this terminal cause is not requeueable".to_owned(),
                    ));
                }
                TerminalCause::AuthFailed { .. }
                | TerminalCause::InvalidRequest { .. }
                | TerminalCause::RetryExhausted
                | TerminalCause::RecordMissing
                | TerminalCause::RecordCorrupt => {}
            },
            EntryState::Pending { .. }
            | EntryState::InFlight { .. }
            | EntryState::Acknowledged { .. } => {
                return Err(SpoolError::InvalidTransition(
                    "only a requeueable terminal entry can be requeued".to_owned(),
                ));
            }
        }
        entry.attempts = 0;
        entry.last_attempt_at = None;
        entry.last_status = None;
        entry.last_failure = None;
        entry.state = EntryState::Pending {
            next_attempt_at: now,
        };
        self.write_entry(&entry)?;
        Ok(entry)
    }

    /// Prune acknowledged entries older than the configured retention.
    ///
    /// # Errors
    /// Returns [`SpoolError`] when the entries directory cannot be read or a
    /// pruned entry cannot be removed.
    pub fn prune_acknowledged(&self, now: DateTime<Utc>) -> Result<u64, SpoolError> {
        let _capacity_lock = self.lock_capacity()?;
        self.prune_acknowledged_locked(now)
    }

    /// Remove one terminal entry and its receipt record (operator purge).
    ///
    /// # Errors
    /// Returns [`SpoolError::InvalidTransition`] when the entry is not
    /// terminal, or [`SpoolError`] on a storage failure.
    pub fn purge_terminal(&self, receipt_key: &str) -> Result<bool, SpoolError> {
        let _capacity_lock = self.lock_capacity()?;
        let stem = record_stem(receipt_key);
        let _entry_lock = self.lock_entry(&stem)?;
        let path = self.entries_dir().join(format!("{stem}.json"));
        let entry = match Self::load_entry_raw(&path)? {
            EntryLoad::Found(entry) => entry,
            EntryLoad::Absent => return Ok(false),
            EntryLoad::Corrupt => {
                let diagnostic =
                    self.quarantine_entry(&path, &stem, "malformed_or_truncated_entry")?;
                return Err(SpoolError::CorruptEntry { diagnostic });
            }
        };
        if !entry.state.is_terminal() {
            return Err(SpoolError::InvalidTransition(
                "only a terminal entry can be purged".to_owned(),
            ));
        }
        fs::remove_file(&path).map_err(|error| {
            ReceiptError::Write(format!("remove spool entry {}: {error}", path.display()))
        })?;
        sync_directory(&self.entries_dir())
            .map_err(|error| ReceiptError::Write(format!("sync spool entries: {error}")))?;
        self.store.remove_record(&entry.receipt_key)?;
        Ok(true)
    }

    /// Remove every quarantined file (operator purge).
    ///
    /// # Errors
    /// Returns [`SpoolError`] when the quarantine directory cannot be read or
    /// a file cannot be removed.
    pub fn purge_quarantine(&self) -> Result<u64, SpoolError> {
        let _capacity_lock = self.lock_capacity()?;
        let mut removed = 0_u64;
        for path in json_file_paths_any(&self.quarantine_dir())? {
            fs::remove_file(&path).map_err(|error| {
                ReceiptError::Write(format!(
                    "remove quarantine file {}: {error}",
                    path.display()
                ))
            })?;
            removed += 1;
        }
        Ok(removed)
    }

    /// Deliver every due entry once, applying the retry policy to failures.
    ///
    /// # Errors
    /// Returns [`SpoolError`] when spool state cannot be read or written; a
    /// delivery failure itself is recorded, not returned.
    pub async fn deliver_due(
        &self,
        submitter: &IngestSubmitter,
    ) -> Result<DeliveryReport, SpoolError> {
        self.deliver_due_at(submitter, Utc::now()).await
    }

    /// Deliver due entries as of an explicit clock (used by deterministic tests).
    ///
    /// # Errors
    /// See [`Spool::deliver_due`].
    pub async fn deliver_due_at(
        &self,
        submitter: &IngestSubmitter,
        now: DateTime<Utc>,
    ) -> Result<DeliveryReport, SpoolError> {
        let mut report = DeliveryReport::default();
        for due in self.due_entries(now)? {
            let entry = match self.begin_attempt(&due.receipt_key, now) {
                Ok(entry) => entry,
                Err(SpoolError::InvalidTransition(_) | SpoolError::CorruptEntry { .. }) => continue,
                Err(error) => return Err(error),
            };
            let record = match self.store.load(&entry.receipt_key) {
                Ok(Some(record)) => record,
                Ok(None) => {
                    self.finish_terminal(&entry, TerminalCause::RecordMissing, now)?;
                    report.terminal += 1;
                    continue;
                }
                Err(ReceiptError::CorruptRecord { .. }) => {
                    self.finish_terminal(&entry, TerminalCause::RecordCorrupt, now)?;
                    report.terminal += 1;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            report.attempted += 1;
            match submitter.submit_observed(&record).await {
                Ok(ack) => {
                    self.record_ack(&entry.receipt_key, ack_kind(ack), now)?;
                    report.acknowledged += 1;
                }
                Err(failure) => {
                    let failure = attempt_failure(&failure);
                    let updated = self.record_failure(&entry.receipt_key, failure, now)?;
                    if updated.state.is_terminal() {
                        report.terminal += 1;
                    } else {
                        report.retried += 1;
                    }
                }
            }
        }
        Ok(report)
    }

    fn finish_terminal(
        &self,
        entry: &SpoolEntry,
        cause: TerminalCause,
        now: DateTime<Utc>,
    ) -> Result<(), SpoolError> {
        let stem = record_stem(&entry.receipt_key);
        let _entry_lock = self.lock_entry(&stem)?;
        let path = self.entries_dir().join(format!("{stem}.json"));
        let mut entry = self.load_required_entry(&path, &stem)?;
        entry.state = EntryState::Terminal { cause, at: now };
        entry.last_failure = Some(match cause {
            TerminalCause::RecordMissing => "record_missing".to_owned(),
            TerminalCause::RecordCorrupt => "record_corrupt".to_owned(),
            _ => "terminal".to_owned(),
        });
        self.write_entry(&entry)?;
        Ok(())
    }

    fn mark_terminal(
        &self,
        mut entry: SpoolEntry,
        cause: TerminalCause,
        now: DateTime<Utc>,
    ) -> Result<SpoolEntry, SpoolError> {
        entry.state = EntryState::Terminal { cause, at: now };
        entry.last_failure = Some("terminal".to_owned());
        self.write_entry(&entry)?;
        Ok(entry)
    }

    fn load_existing_entry(&self, stem: &str) -> Result<Option<SpoolEntry>, SpoolError> {
        let path = self.entries_dir().join(format!("{stem}.json"));
        match Self::load_entry_raw(&path)? {
            EntryLoad::Found(entry) => Ok(Some(entry)),
            EntryLoad::Absent => Ok(None),
            EntryLoad::Corrupt => {
                self.quarantine_entry(&path, stem, "malformed_or_truncated_entry")?;
                Ok(None)
            }
        }
    }

    fn load_required_entry(&self, path: &Path, stem: &str) -> Result<SpoolEntry, SpoolError> {
        match Self::load_entry_raw(path)? {
            EntryLoad::Found(entry) => Ok(entry),
            EntryLoad::Absent => Err(SpoolError::InvalidTransition(
                "entry does not exist".to_owned(),
            )),
            EntryLoad::Corrupt => {
                let diagnostic =
                    self.quarantine_entry(path, stem, "malformed_or_truncated_entry")?;
                Err(SpoolError::CorruptEntry { diagnostic })
            }
        }
    }

    fn scan_entries(&self, quarantine_corrupt: bool) -> Result<Vec<SpoolEntry>, SpoolError> {
        let mut entries = Vec::new();
        for path in json_file_paths(&self.entries_dir())? {
            match Self::load_entry_raw(&path)? {
                EntryLoad::Found(entry) => entries.push(entry),
                EntryLoad::Absent => {}
                EntryLoad::Corrupt => {
                    if quarantine_corrupt
                        && let Some(stem) = path.file_stem().and_then(|value| value.to_str())
                    {
                        self.quarantine_entry(&path, stem, "malformed_or_truncated_entry")?;
                    }
                }
            }
        }
        entries.sort_by(|left, right| {
            left.enqueued_at
                .cmp(&right.enqueued_at)
                .then_with(|| left.receipt_key.cmp(&right.receipt_key))
        });
        Ok(entries)
    }

    fn load_entry_raw(path: &Path) -> Result<EntryLoad, SpoolError> {
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(EntryLoad::Absent),
            Err(error) => {
                return Err(ReceiptError::Read(format!(
                    "read spool entry {}: {error}",
                    path.display()
                ))
                .into());
            }
        };
        let Ok(file) = serde_json::from_slice::<SpoolEntryFile>(&bytes) else {
            return Ok(EntryLoad::Corrupt);
        };
        Ok(file
            .into_entry()
            .map_or(EntryLoad::Corrupt, EntryLoad::Found))
    }

    fn write_entry(&self, entry: &SpoolEntry) -> Result<(), SpoolError> {
        let stem = record_stem(&entry.receipt_key);
        let path = self.entries_dir().join(format!("{stem}.json"));
        let temp_path = self
            .entries_dir()
            .join(format!(".{stem}.{}.tmp", Uuid::new_v4()));
        let file = SpoolEntryFile::new(entry);
        let bytes =
            serde_json::to_vec(&file).map_err(|error| SpoolError::Encoding(error.to_string()))?;
        let result = write_atomic(&path, &temp_path, &bytes, &self.entries_dir());
        if result.is_err() {
            let _ = fs::remove_file(&temp_path);
        }
        result.map_err(|error| {
            ReceiptError::Write(format!("write spool entry {}: {error}", path.display())).into()
        })
    }

    fn prune_acknowledged_locked(&self, now: DateTime<Utc>) -> Result<u64, SpoolError> {
        let mut removed = 0_u64;
        for path in json_file_paths(&self.entries_dir())? {
            let EntryLoad::Found(entry) = Self::load_entry_raw(&path)? else {
                continue;
            };
            let EntryState::Acknowledged {
                acknowledged_at, ..
            } = entry.state
            else {
                continue;
            };
            if now < acknowledged_at + self.limits.acknowledged_retention {
                continue;
            }
            let stem = record_stem(&entry.receipt_key);
            let _entry_lock = self.lock_entry(&stem)?;
            if path.exists() {
                fs::remove_file(&path).map_err(|error| {
                    ReceiptError::Write(format!(
                        "prune acknowledged entry {}: {error}",
                        path.display()
                    ))
                })?;
            }
            self.store.remove_record(&entry.receipt_key)?;
            sync_directory(&self.entries_dir())
                .map_err(|error| ReceiptError::Write(format!("sync spool entries: {error}")))?;
            removed += 1;
        }
        Ok(removed)
    }

    fn quarantine_entry(
        &self,
        path: &Path,
        stem: &str,
        reason: &'static str,
    ) -> Result<PathBuf, SpoolError> {
        let id = Uuid::new_v4();
        let quarantined = self.quarantine_dir().join(format!("{stem}-{id}.corrupt"));
        fs::rename(path, &quarantined).map_err(|error| {
            ReceiptError::Write(format!(
                "quarantine spool entry {}: {error}",
                path.display()
            ))
        })?;
        let diagnostic = self.quarantine_dir().join(format!("{stem}-{id}.diag.json"));
        let body = serde_json::json!({
            "schema_version": 1,
            "reason": reason,
            "entry_file": path.file_name().and_then(|value| value.to_str()),
            "detected_at": Utc::now(),
        });
        let bytes =
            serde_json::to_vec(&body).map_err(|error| SpoolError::Encoding(error.to_string()))?;
        write_private_bytes(&diagnostic, &bytes).map_err(|error| {
            ReceiptError::Write(format!(
                "write spool diagnostic {}: {error}",
                diagnostic.display()
            ))
        })?;
        Ok(diagnostic)
    }

    fn lock_capacity(&self) -> Result<File, SpoolError> {
        let path = self.locks_dir().join(CAPACITY_LOCK);
        let file = open_private_lock(&path).map_err(|error| {
            ReceiptError::Read(format!("open spool lock {}: {error}", path.display()))
        })?;
        file.lock_exclusive().map_err(|error| {
            ReceiptError::Read(format!("lock spool {}: {error}", path.display()))
        })?;
        Ok(file)
    }

    fn lock_entry(&self, stem: &str) -> Result<File, SpoolError> {
        let path = self.locks_dir().join(format!("{stem}.lock"));
        let file = open_private_lock(&path).map_err(|error| {
            ReceiptError::Read(format!("open spool entry lock {}: {error}", path.display()))
        })?;
        file.lock_exclusive().map_err(|error| {
            ReceiptError::Read(format!("lock spool entry {}: {error}", path.display()))
        })?;
        Ok(file)
    }

    fn entries_dir(&self) -> PathBuf {
        self.root.join(SPOOL_DIR).join(ENTRIES_DIR)
    }

    fn locks_dir(&self) -> PathBuf {
        self.root.join(SPOOL_DIR).join(LOCKS_DIR)
    }

    fn quarantine_dir(&self) -> PathBuf {
        self.root.join(SPOOL_DIR).join(QUARANTINE_DIR)
    }
}

impl SpoolEntry {
    fn new(
        receipt_key: &str,
        record: &ReceiptRecord,
        enqueued_at: DateTime<Utc>,
        state: EntryState,
    ) -> Self {
        Self {
            receipt_key: receipt_key.to_owned(),
            occurrence_id: record.occurrence_id.clone(),
            received_at: record.received_at,
            enqueued_at,
            attempts: 0,
            last_attempt_at: None,
            last_status: None,
            last_failure: None,
            state,
        }
    }
}

enum EntryLoad {
    Found(SpoolEntry),
    Absent,
    Corrupt,
}

const fn ack_kind(ack: IngestAck) -> AckKind {
    match ack {
        IngestAck::Applied => AckKind::Applied,
        IngestAck::AlreadyApplied => AckKind::AlreadyApplied,
        IngestAck::AlreadyPresent => AckKind::AlreadyPresent,
    }
}

const fn attempt_failure(failure: &SubmitFailure) -> AttemptFailure {
    match failure {
        SubmitFailure::Transport => AttemptFailure::Transport,
        SubmitFailure::Rejected {
            status,
            retry_after_secs,
            ..
        } => AttemptFailure::Http {
            status: *status,
            retry_after_secs: *retry_after_secs,
        },
        SubmitFailure::InvalidAcknowledgement => AttemptFailure::InvalidAcknowledgement,
    }
}

fn normalized_too_large(record: &ReceiptRecord, max_event_bytes: u64) -> bool {
    u64::try_from(record.batch_json.len()).unwrap_or(u64::MAX) > max_event_bytes
}

const fn failure_class(failure: AttemptFailure) -> &'static str {
    match failure {
        AttemptFailure::Transport => "transport",
        AttemptFailure::Http { .. } => "http",
        AttemptFailure::InvalidAcknowledgement => "invalid_acknowledgement",
    }
}

fn json_file_paths(dir: &Path) -> Result<Vec<PathBuf>, SpoolError> {
    let mut paths = Vec::new();
    let entries = fs::read_dir(dir).map_err(|error| {
        ReceiptError::Read(format!("read spool directory {}: {error}", dir.display()))
    })?;
    for entry in entries {
        let entry = entry.map_err(|error| {
            ReceiptError::Read(format!("read spool directory {}: {error}", dir.display()))
        })?;
        let path = entry.path();
        let is_json = path.extension().and_then(|value| value.to_str()) == Some("json")
            && !path
                .file_name()
                .and_then(|value| value.to_str())
                .is_some_and(|name| name.starts_with('.'));
        if is_json && path.is_file() {
            paths.push(path);
        }
    }
    Ok(paths)
}

fn json_file_paths_any(dir: &Path) -> Result<Vec<PathBuf>, SpoolError> {
    let mut paths = Vec::new();
    let entries = fs::read_dir(dir).map_err(|error| {
        ReceiptError::Read(format!("read spool directory {}: {error}", dir.display()))
    })?;
    for entry in entries {
        let entry = entry.map_err(|error| {
            ReceiptError::Read(format!("read spool directory {}: {error}", dir.display()))
        })?;
        let path = entry.path();
        if path.is_file() {
            paths.push(path);
        }
    }
    Ok(paths)
}

fn directory_bytes(dir: &Path) -> io::Result<u64> {
    let mut bytes = 0_u64;
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        let metadata = entry.metadata()?;
        if metadata.is_file() {
            bytes = bytes.saturating_add(metadata.len());
        } else if metadata.is_dir() {
            bytes = bytes.saturating_add(directory_bytes(&entry.path())?);
        }
    }
    Ok(bytes)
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

fn write_private_bytes(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

fn write_atomic(path: &Path, temp_path: &Path, bytes: &[u8], dir: &Path) -> io::Result<()> {
    write_private_bytes(temp_path, bytes)?;
    fs::rename(temp_path, path)?;
    sync_directory(dir)
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

#[cfg(not(unix))]
fn sync_directory(_path: &Path) -> io::Result<()> {
    Ok(())
}
