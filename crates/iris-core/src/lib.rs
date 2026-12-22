//! Iris core domain types and provider traits.
//!
//! This crate defines the unified message model and the [`MessageProvider`]
//! trait that all source connectors must implement. It has zero external
//! I/O dependencies — providers, storage, and transport live in other crates.

pub mod audit;
pub mod error;
pub mod ingest;
pub mod model;
pub mod outbound;
pub mod provider;
pub mod realtime;
pub mod retained;
pub mod storage;
pub mod wire;

pub use audit::{AuditAction, AuditEntry, AuditEvent, AuditFilter, AuditLog, RecordOutcome};
pub use error::{IrisError, Result};
pub use ingest::{
    INGESTED_INBOX_V1_NAMESPACE, IngestBatch, IngestCursor, IngestMutation, IngestOutcome,
    IngestStore, IngestedArchiveTransition, IngestedCommit, IngestedCommitMessage,
};
pub use model::{Attachment, Contact, Message, MessageKind, Thread};
pub use outbound::{OutboundAttachment, OutboundMessage, ResolvedAttachment};
pub use provider::{MessageProvider, ProviderCapability, ProviderMetadata};
pub use realtime::{
    MessageStream, REALTIME_AUDIT_SCHEMA_VERSION, RealtimeAttachmentSummary, RealtimeAuditMetadata,
    RealtimeEventKind, RealtimeState, RealtimeStatus,
};
pub use retained::{
    AttachmentContentStatus, CoverageStatus, CoverageSummary, DEFAULT_RETAINED_ACCESS_SCOPE,
    DEFAULT_RETAINED_PAGE_LIMIT, IngestedInboxReader, MAX_RETAINED_PAGE_LIMIT,
    RETAINED_HISTORY_SCHEMA_VERSION, RETAINED_ORDERING_VERSION, RetainedError, RetainedOperation,
    RetainedPage, RetainedQuery, RetainedQueryResult, SnapshotMetadata, attachment_content_status,
    compare_contacts, compare_messages, compare_threads, message_bounds,
};
pub use storage::{AttachmentContent, AttachmentRef, AttachmentStore};
pub use wire::{
    FALLBACK_MIME_TYPE, PlannedAttachment, decode_attachments, infer_mime_type, plan_attachments,
};
