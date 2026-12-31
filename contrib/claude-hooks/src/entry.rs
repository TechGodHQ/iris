//! Durable spool entry schema and delivery states.
//!
//! An entry is the COD-496 queue record layered above the T5 receipt record. It
//! carries only delivery state for one fixed receipt identity; the exact
//! normalized batch and its replay key stay in the T5 record and are never
//! rewritten here.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// On-disk spool entry schema version.
pub const SPOOL_ENTRY_SCHEMA_VERSION: u32 = 1;

/// Acknowledging Iris outcome recorded for a delivered batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AckKind {
    /// Iris durably committed the batch.
    Applied,
    /// Iris already held the identical batch and replay key.
    AlreadyApplied,
    /// Iris already held every immutable message in the batch.
    AlreadyPresent,
}

/// An explicit terminal condition that needs operator action or a new event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum TerminalCause {
    /// The normalized event exceeded the settled 1 MiB bound.
    EventTooLarge,
    /// The endpoint rejected authentication or authorization.
    AuthFailed {
        /// HTTP status code returned by the endpoint.
        status: u16,
    },
    /// The replay key conflicts with a different stored batch.
    ReplayConflict,
    /// The endpoint rejected the request as invalid or misconfigured.
    InvalidRequest {
        /// HTTP status code returned by the endpoint.
        status: u16,
    },
    /// Bounded retries were exhausted without a usable acknowledgement.
    RetryExhausted,
    /// The T5 receipt record backing this entry is missing.
    RecordMissing,
    /// The T5 receipt record backing this entry was corrupt and quarantined.
    RecordCorrupt,
}

/// The delivery state of one spool entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum EntryState {
    /// Durably enqueued and not currently being delivered.
    Pending {
        /// Earliest time a delivery attempt may start.
        next_attempt_at: DateTime<Utc>,
    },
    /// A delivery attempt is in progress; recoverable after a restart.
    InFlight {
        /// When the attempt started.
        started_at: DateTime<Utc>,
    },
    /// Iris acknowledged the batch; retained for the acknowledged retention.
    Acknowledged {
        /// Acknowledging outcome.
        ack: AckKind,
        /// When the acknowledgement was recorded.
        acknowledged_at: DateTime<Utc>,
    },
    /// Explicit terminal condition; kept until an operator purge.
    Terminal {
        /// Why the entry is terminal.
        cause: TerminalCause,
        /// When the terminal state was recorded.
        at: DateTime<Utc>,
    },
}

impl EntryState {
    /// Whether this state is terminal.
    #[must_use]
    pub const fn is_terminal(&self) -> bool {
        matches!(self, Self::Terminal { .. })
    }

    /// Whether this state has been acknowledged.
    #[must_use]
    pub const fn is_acknowledged(&self) -> bool {
        matches!(self, Self::Acknowledged { .. })
    }
}

/// One durable spool queue entry for a fixed receipt identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpoolEntry {
    /// Stable bridge-owned receipt key shared with the T5 record.
    pub receipt_key: String,
    /// Occurrence identity fixed at first durable receipt.
    pub occurrence_id: String,
    /// Receipt timestamp fixed at first durable receipt.
    pub received_at: DateTime<Utc>,
    /// When the spool entry was durably enqueued.
    pub enqueued_at: DateTime<Utc>,
    /// Delivery attempts started so far.
    pub attempts: u32,
    /// When the most recent attempt started.
    pub last_attempt_at: Option<DateTime<Utc>>,
    /// Most recent HTTP status observed, when any.
    pub last_status: Option<u16>,
    /// Content-free failure class of the most recent attempt.
    pub last_failure: Option<String>,
    /// Current delivery state.
    pub state: EntryState,
}

/// The on-disk entry envelope.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpoolEntryFile {
    pub schema_version: u32,
    pub receipt_key: String,
    pub occurrence_id: String,
    pub received_at: DateTime<Utc>,
    pub enqueued_at: DateTime<Utc>,
    pub attempts: u32,
    pub last_attempt_at: Option<DateTime<Utc>>,
    pub last_status: Option<u16>,
    pub last_failure: Option<String>,
    pub state: EntryState,
}

impl SpoolEntryFile {
    pub fn new(entry: &SpoolEntry) -> Self {
        Self {
            schema_version: SPOOL_ENTRY_SCHEMA_VERSION,
            receipt_key: entry.receipt_key.clone(),
            occurrence_id: entry.occurrence_id.clone(),
            received_at: entry.received_at,
            enqueued_at: entry.enqueued_at,
            attempts: entry.attempts,
            last_attempt_at: entry.last_attempt_at,
            last_status: entry.last_status,
            last_failure: entry.last_failure.clone(),
            state: entry.state.clone(),
        }
    }

    /// Convert into a validated entry, rejecting impossible or unbounded state.
    pub fn into_entry(self) -> Option<SpoolEntry> {
        if self.schema_version != SPOOL_ENTRY_SCHEMA_VERSION
            || self.receipt_key.trim().is_empty()
            || self.receipt_key.len() > crate::record::MAX_RECEIPT_KEY_LEN
            || self.occurrence_id.trim().is_empty()
            || self.occurrence_id.len() > 128
            || self.attempts > 1_000_000
            || self
                .last_failure
                .as_ref()
                .is_some_and(|value| value.len() > 64)
        {
            return None;
        }
        Some(SpoolEntry {
            receipt_key: self.receipt_key,
            occurrence_id: self.occurrence_id,
            received_at: self.received_at,
            enqueued_at: self.enqueued_at,
            attempts: self.attempts,
            last_attempt_at: self.last_attempt_at,
            last_status: self.last_status,
            last_failure: self.last_failure,
            state: self.state,
        })
    }
}
