//! Typed errors for the receipt boundary.

use std::path::PathBuf;

use thiserror::Error;

/// A failure that prevented receipt acceptance or submission.
///
/// Diagnostics are deliberately content-free: no variant carries hook payload
/// text, transcript content, tool payloads, working directories or credentials.
#[derive(Debug, Error)]
pub enum ReceiptError {
    /// The caller supplied an unusable stable receipt key.
    #[error("receipt key must be non-empty and at most 256 bytes")]
    InvalidReceiptKey,
    /// The parsed payload could not be canonically serialized for its key.
    #[error("receipt payload could not be canonicalized")]
    PayloadEncoding(#[from] serde_json::Error),
    /// The receipt state directory could not be created or secured.
    #[error("receipt state directory is unavailable: {0}")]
    StateDirectory(String),
    /// A receipt record could not be read.
    #[error("receipt record read failed: {0}")]
    Read(String),
    /// A receipt record could not be durably written.
    #[error("receipt record write failed: {0}")]
    Write(String),
    /// A record on disk was malformed or truncated and has been quarantined.
    #[error("receipt record is corrupt; content-free diagnostic at {diagnostic}")]
    CorruptRecord {
        /// Path to the content-free quarantine diagnostic.
        diagnostic: PathBuf,
    },
    /// The stable key is already bound to different payload content.
    #[error("receipt key is already bound to different payload content")]
    PayloadMismatch,
    /// The mapped projection did not form a valid `IngestBatch`.
    #[error("receipt batch failed validation: {0}")]
    InvalidBatch(String),
    /// A stored record did not match the configured source or installation.
    #[error("receipt record binding is invalid: {0}")]
    InvalidRecord(String),
    /// The configured ingest endpoint could not be reached or read.
    #[error("ingest submission failed: {0}")]
    Submission(String),
    /// The configured ingest endpoint returned a non-success status.
    #[error("ingest endpoint returned HTTP {status}: {message}")]
    IngestRejected {
        /// HTTP status code.
        status: u16,
        /// Bounded, content-free response text.
        message: String,
    },
    /// The ingest endpoint returned a success status with an invalid body.
    #[error("ingest endpoint returned an invalid acknowledgement")]
    InvalidAcknowledgement,
}

/// A failure of the durable spool layer.
///
/// Diagnostics are deliberately content-free: no variant carries hook payload
/// text, transcript content, tool payloads, working directories or credentials.
#[derive(Debug, Error)]
pub enum SpoolError {
    /// A receipt-store or submission failure beneath the spool.
    #[error(transparent)]
    Receipt(#[from] ReceiptError),
    /// The spool is at a settled capacity bound and refused a new entry.
    #[error("spool queue is full at {entries} entries / {bytes} bytes; no entry was accepted")]
    QueueFull {
        /// Live entry count at refusal.
        entries: usize,
        /// Total on-disk bytes at refusal.
        bytes: u64,
    },
    /// The requested state transition is not valid for the entry's current state.
    #[error("spool entry state transition is invalid: {0}")]
    InvalidTransition(String),
    /// A spool entry file was malformed and has been quarantined.
    #[error("spool entry is corrupt; content-free diagnostic at {diagnostic}")]
    CorruptEntry {
        /// Path to the content-free quarantine diagnostic.
        diagnostic: PathBuf,
    },
    /// A spool entry could not be encoded.
    #[error("spool entry encoding failed: {0}")]
    Encoding(String),
    /// The supplied spool limits or retry policy are unusable.
    #[error("invalid spool configuration: {0}")]
    InvalidConfig(String),
}
