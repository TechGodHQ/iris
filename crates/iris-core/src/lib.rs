//! Iris core domain types and provider traits.
//!
//! This crate defines the unified message model and the [`MessageProvider`]
//! trait that all source connectors must implement. It has zero external
//! I/O dependencies — providers, storage, and transport live in other crates.

pub mod audit;
pub mod credential_policy;
pub mod error;
pub mod forward_cursor;
pub mod forward_cursor_cipher;
pub mod forward_poll;
pub mod ingest;
pub mod launcher;
pub mod model;
pub mod outbound;
pub mod outbound_capture;
pub mod owner_index;
pub mod provider;
pub mod realtime;
pub mod retained;
pub mod scoped_token;
pub mod scoped_token_authority;
pub mod storage;
pub mod trusted_context;
pub mod wire;

pub use audit::{
    AuditAction, AuditAuthMode, AuditCaller, AuditEntry, AuditEvent, AuditFilter, AuditLog,
    RecordOutcome,
};
pub use credential_policy::{CredentialEntry, CredentialPolicy};
pub use error::{IrisError, Result};
pub use forward_cursor::{
    BindingField, FORWARD_CURSOR_BINDING_VERSION, ForwardCursorBinding, ForwardCursorError,
    ForwardPollOperation, MAX_BINDING_FIELD_BYTES,
};
pub use forward_cursor_cipher::{
    CURSOR_PLAINTEXT_VERSION, CURSOR_TOKEN_VERSION, CursorKey, CursorKeyError, ForwardCursorCipher,
    ForwardCursorCryptoError, ForwardCursorKeys, MAX_CURSOR_PLAINTEXT_BYTES,
    MAX_CURSOR_TOKEN_BYTES, MAX_KEY_ID_BYTES,
};
pub use forward_poll::{
    DEFAULT_FORWARD_POLL_LIMIT, ForwardPollPage, ForwardPolling, MAX_FORWARD_POLL_LIMIT,
    TrustedOwnerIndex,
};
pub use ingest::{
    INGEST_SCOPE_SCHEMA_VERSION, INGESTED_INBOX_V1_NAMESPACE, IngestBatch, IngestCursor,
    IngestMutation, IngestOutcome, IngestScope, IngestScopeRegistration, IngestScopeRegistry,
    IngestStore, IngestedArchiveTransition, IngestedCommit, IngestedCommitMessage,
    archive_thread_id, ingested_anonymous_sender, ingested_anonymous_sender_id, ingested_commit_id,
    ingested_contact, ingested_contact_id, ingested_contact_source_id, ingested_message,
    ingested_message_id, ingested_message_source_id, ingested_thread, ingested_thread_id,
    ingested_thread_source_id, verify_ingested_contact, verify_ingested_message,
    verify_ingested_thread,
};
pub use launcher::{
    AdmissionError, DirectInvocationProof, FixedClock, LaunchChannel, LaunchError,
    MAX_CREDENTIAL_BYTES, MAX_SESSION_RECORD_BYTES, SessionAdmission, SessionProof, SessionRecord,
    SurfaceKind, SystemClock, UnixClock,
};
pub use model::{Attachment, Contact, Message, MessageKind, Thread};
pub use outbound::{OutboundAttachment, OutboundMessage, ResolvedAttachment};
pub use outbound_capture::{
    AcceptedOutboundIdentity, AcceptedOutboundResult, OUTBOUND_CAPTURE_SCHEMA_VERSION,
    OutboundCapture, OutboundCaptureConflict, OutboundCaptureFailure, OutboundCaptureIdentity,
    OutboundCaptureOutcome, OutboundCaptureWriter, ReconciliationKey,
};
pub use owner_index::{
    OWNER_INDEX_SCHEMA_VERSION, OwnerBinding, OwnerCandidate, OwnerCoverageCertificate, OwnerIndex,
    OwnerIndexError, OwnerInstanceRef, OwnerProvenance, OwnerRecord, OwnerRecordState,
    OwnerResolution, TrustedOwnerObservation,
};
pub use provider::{
    MessageProvider, ProviderCapability, ProviderDescriptor, ProviderMetadata, SendLaterFailure,
    SendMessageOutcome, ThreadFilter,
};
pub use realtime::{
    MessageStream, REALTIME_AUDIT_SCHEMA_VERSION, RealtimeAttachmentSummary, RealtimeAuditMetadata,
    RealtimeEventKind, RealtimeState, RealtimeStatus,
};
pub use retained::{
    AttachmentContentStatus, CoverageStatus, CoverageSummary, DEFAULT_RETAINED_ACCESS_SCOPE,
    DEFAULT_RETAINED_PAGE_LIMIT, IngestedArchiveState, IngestedInboxReader, IngestedInboxSnapshot,
    MAX_RETAINED_PAGE_LIMIT, RETAINED_HISTORY_SCHEMA_VERSION, RETAINED_ORDERING_VERSION,
    RetainedError, RetainedOperation, RetainedPage, RetainedQuery, RetainedQueryResult,
    SnapshotMetadata, attachment_content_status, compare_contacts, compare_messages,
    compare_threads, message_bounds,
};
pub use scoped_token::{
    AuthMode, AuthenticatedContext, AuthorityGeneration, BearerCredential, ClientId, ClockSkew,
    DEFAULT_TOKEN_LIFETIME_DAYS, MAX_BEARER_HEADER_BYTES, MAX_CLOCK_SKEW_SECONDS,
    MAX_TOKEN_LIFETIME_DAYS, SECONDS_PER_DAY, Scope, ScopeParseError, ScopeSet, SourceGrantSet,
    SourceId, TokenDigest, TokenError, TokenGrants, TokenId, TokenLifetime, TokenRecord,
    TokenRejection, TokenState, TokenSubject, parse_bearer_header,
};
pub use scoped_token_authority::{
    AuthorityAdmissionError, MintTokenRequest, PrincipalRevocation, ScopedTokenAuthority,
    StoredTokenRecord, TOKEN_AUTHORITY_SCHEMA_VERSION, TokenAuthorityError,
};
pub use storage::{AttachmentContent, AttachmentRef, AttachmentStore};
pub use trusted_context::{
    AuthorizationError, CredentialEpoch, CredentialRejection, IdentityError, MAX_IDENTITY_BYTES,
    PrincipalContext, PrincipalId, PrincipalResolution, ProviderInstanceId, ReaderGrants,
    ReaderOperation,
};
pub use wire::{
    FALLBACK_MIME_TYPE, PlannedAttachment, decode_attachments, infer_mime_type, plan_attachments,
};
