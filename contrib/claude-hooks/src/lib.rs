//! Thin durable receipt boundary for Claude Code hook occurrences.
//!
//! This crate implements task T5 of the merged `add-agent-hook-source` Phase 1
//! specification. It owns only receipt identity assignment, durable receipt
//! record persistence, and submission of the exact persisted batch to the
//! configured Iris ingest endpoint. Mapping semantics stay in
//! [`iris_providers::claude_hooks`]; spool queue policy, retry backoff, capacity
//! and retention belong to the COD-496 spool.
//!
//! The boundary does not orchestrate Claude sessions, manage tool permissions,
//! read transcripts, tool payloads, raw working directories, or credentials,
//! and it never writes credential material into a receipt record.

mod boundary;
mod error;
mod record;
mod store;
mod submit;

pub use boundary::ReceiptBoundary;
pub use error::ReceiptError;
pub use record::{RECEIPT_RECORD_SCHEMA_VERSION, ReceiptRecord};
pub use store::{ReceiptOutcome, ReceiptStore, derive_receipt_key};
pub use submit::{IngestAck, IngestSubmitter};
