//! Durable receipt record schema and stable record-file naming.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};

/// On-disk receipt record schema version.
pub const RECEIPT_RECORD_SCHEMA_VERSION: u32 = 1;

/// Maximum accepted stable receipt key length in bytes.
pub const MAX_RECEIPT_KEY_LEN: usize = 256;

/// The fixed identity, timestamp and exact normalized batch for one occurrence.
///
/// A record is created once, before any submission attempt, and is reused
/// unchanged by every retry of the same stable receipt key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceiptRecord {
    /// Stable bridge-owned key identifying the occurrence across retries.
    pub receipt_key: String,
    /// SHA-256 of the canonical parsed hook payload.
    pub payload_sha256: String,
    /// Occurrence identity fixed at first durable receipt.
    pub occurrence_id: String,
    /// Receipt timestamp fixed at first durable receipt.
    pub received_at: DateTime<Utc>,
    /// Exact serialized `IngestBatch`, preserved byte for byte.
    pub batch_json: String,
}

impl ReceiptRecord {
    /// The stable on-disk file stem for this record's receipt key.
    #[must_use]
    pub(crate) fn record_stem(&self) -> String {
        record_stem(&self.receipt_key)
    }
}

/// Derive the opaque record-file stem for a stable receipt key.
///
/// Hashing keeps caller-supplied keys from becoming path components while
/// remaining deterministic across retries and processes.
pub fn record_stem(receipt_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"iris.claude-hooks/record-file/v1\0");
    hasher.update(receipt_key.as_bytes());
    format!("{:x}", hasher.finalize())
}

/// Serialize bytes as lowercase hexadecimal SHA-256.
pub fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Whether a string is exactly 64 lowercase or uppercase hexadecimal digits.
pub fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// The on-disk envelope. The batch is held as a raw JSON value so a persisted
/// payload round-trips without reordering or reformatting.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptRecordFile {
    pub(crate) schema_version: u32,
    pub(crate) receipt_key: String,
    pub(crate) payload_sha256: String,
    pub(crate) occurrence_id: String,
    pub(crate) received_at: DateTime<Utc>,
    pub(crate) batch: Box<RawValue>,
}

impl ReceiptRecordFile {
    pub(crate) fn new(record: &ReceiptRecord) -> Result<Self, serde_json::Error> {
        Ok(Self {
            schema_version: RECEIPT_RECORD_SCHEMA_VERSION,
            receipt_key: record.receipt_key.clone(),
            payload_sha256: record.payload_sha256.clone(),
            occurrence_id: record.occurrence_id.clone(),
            received_at: record.received_at,
            batch: RawValue::from_string(record.batch_json.clone())?,
        })
    }

    pub(crate) fn into_record(self) -> ReceiptRecord {
        ReceiptRecord {
            receipt_key: self.receipt_key,
            payload_sha256: self.payload_sha256,
            occurrence_id: self.occurrence_id,
            received_at: self.received_at,
            batch_json: self.batch.get().to_owned(),
        }
    }
}
