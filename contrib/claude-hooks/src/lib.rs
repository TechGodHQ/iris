//! Thin durable receipt boundary and durable local spool for Claude Code hook
//! occurrences.
//!
//! This crate implements tasks T5 and T6 of the merged `add-agent-hook-source`
//! Phase 1 specification. [`ReceiptStore`] owns receipt identity assignment,
//! durable receipt record persistence, and submission of the exact persisted
//! batch to the configured Iris ingest endpoint. Mapping semantics stay in
//! [`iris_providers::claude_hooks`]. [`Spool`] layers the COD-496 delivery
//! queue, retry policy, capacity and retention above that fixed receipt
//! boundary.
//!
//! The boundary does not orchestrate Claude sessions, manage tool permissions,
//! read transcripts, tool payloads, raw working directories, or credentials,
//! and it never writes credential material into a receipt record.

pub mod config;
pub mod install;
pub mod probe;
pub mod status;

mod boundary;
mod entry;
mod error;
mod policy;
mod record;
mod spool;
mod store;
mod submit;

pub use boundary::ReceiptBoundary;
pub use entry::{AckKind, EntryState, SPOOL_ENTRY_SCHEMA_VERSION, SpoolEntry, TerminalCause};
pub use error::{ReceiptError, SpoolError};
pub use policy::{AttemptFailure, MAX_EVENT_BYTES, RetryDecision, RetryPolicy, SpoolLimits};
pub use record::{RECEIPT_RECORD_SCHEMA_VERSION, ReceiptRecord};
pub use spool::{DeliveryReport, Spool, SpoolOutcome, SpoolUsage};
pub use store::{ReceiptOutcome, ReceiptStore, derive_receipt_key};
pub use submit::{IngestAck, IngestSubmitter, SubmitFailure, batch_envelope};
