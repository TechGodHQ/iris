//! Zero-I/O retained-history contracts.
//!
//! A retained reader answers history questions from Iris-managed durable
//! storage. It is deliberately separate from [`crate::MessageProvider`]: it
//! has no send capability, performs no upstream I/O, and never runs
//! acquisition as a query side effect. The durable backend owns snapshots and
//! cursor tokens; this module defines only typed values and ordering rules.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::{Contact, IngestScope, IngestedCommit, Message, Result, Thread};

/// Wire schema version for the retained-history page envelope.
pub const RETAINED_HISTORY_SCHEMA_VERSION: &str = "retained-history/v1";
/// Deterministic default page size for v2 retained queries.
pub const DEFAULT_RETAINED_PAGE_LIMIT: u32 = 50;
/// Largest accepted v2 retained page size.
pub const MAX_RETAINED_PAGE_LIMIT: u32 = 200;
/// Ordering-version binding embedded in durable snapshot tokens.
pub const RETAINED_ORDERING_VERSION: &str = "retained-history/order/v1";
/// Access-scope binding used until COD-493 supplies an authenticated scope.
pub const DEFAULT_RETAINED_ACCESS_SCOPE: &str = "default";

/// Structured retained-reader error.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RetainedError {
    /// A cursor is malformed or does not bind to this operation/filter.
    #[error("retained cursor is invalid: {0}")]
    CursorInvalid(String),
    /// A cursor is expired, evicted, deleted, corrupt or unrestorable.
    #[error("retained cursor is expired")]
    CursorExpired,
    /// The configured durable backend is missing or corrupt.
    #[error("retained store is unavailable: {0}")]
    StoreUnavailable(String),
    /// A page/limit/filter input is invalid before execution.
    #[error("retained query is invalid: {0}")]
    QueryInvalid(String),
    /// The requested retained resource is outside the caller's source grants.
    #[error("retained resource is outside the credential's source grants")]
    ResourceNotGranted,
}

impl RetainedError {
    /// Stable machine-readable error code for generated surfaces.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::CursorInvalid(_) => "retained_cursor_invalid",
            Self::CursorExpired => "retained_cursor_expired",
            Self::StoreUnavailable(_) => "retained_store_unavailable",
            Self::QueryInvalid(_) => "retained_query_invalid",
            Self::ResourceNotGranted => "resource_not_granted",
        }
    }
}

/// Snapshot identity returned with every retained page.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotMetadata {
    /// Envelope and ordering schema identifier.
    pub schema_version: String,
    /// Durable commit generation represented by the snapshot.
    pub commit_generation: u64,
    /// Time the snapshot was opened.
    pub captured_at: DateTime<Utc>,
}

/// Coverage declaration attached to a retained page.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CoverageSummary {
    /// Whether the page represents a complete, partial or unacquired scope.
    pub status: CoverageStatus,
    /// Durable generation represented by the page.
    pub as_of_generation: u64,
    /// Oldest retained timestamp known in the snapshot, when known.
    pub oldest_available_at: Option<DateTime<Utc>>,
    /// Newest retained timestamp known in the snapshot, when known.
    pub newest_available_at: Option<DateTime<Utc>>,
    /// Attachment-content ownership represented by the returned values.
    pub attachment_content: AttachmentContentStatus,
    /// Bounded machine-readable reason when coverage is not complete.
    pub reason: Option<String>,
}

/// Completeness of the represented scope, not an upstream query claim.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CoverageStatus {
    /// Complete for the declared configured scope and retention boundary.
    Complete,
    /// Some declared range or content is missing or source-limited.
    Partial,
    /// The represented scope has not been acquired.
    NotAcquired,
}

/// Attachment-content ownership represented by the returned values.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentContentStatus {
    /// All returned attachments are owned by the durable attachment store.
    Complete,
    /// Only reference-only provider URLs are present.
    ReferenceOnly,
    /// Both owned references and reference-only URLs are present.
    Mixed,
    /// The page carries no attachments.
    NotApplicable,
}

/// One retained-history page with its immutable snapshot identity and coverage.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetainedPage<T> {
    /// Ordered normalized values from the snapshot.
    pub items: Vec<T>,
    /// Opaque durable cursor for the next page, when more items exist.
    pub next_cursor: Option<String>,
    /// Immutable snapshot identity.
    pub snapshot: SnapshotMetadata,
    /// Honest scope coverage for this page.
    pub coverage: CoverageSummary,
}

/// The retained collection a query addresses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetainedOperation {
    /// Messages in one exact retained thread.
    Messages {
        /// Canonical retained thread ID.
        thread_id: Uuid,
    },
    /// All retained threads in one snapshot.
    Threads,
    /// All retained contacts in one snapshot.
    Contacts,
}

/// One validated retained query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedQuery {
    /// Collection and exact filter addressed by the query.
    pub operation: RetainedOperation,
    /// Page size, already validated to 1..=200.
    pub limit: u32,
    /// Opaque durable cursor, when continuing a snapshot.
    pub cursor: Option<String>,
    /// Opaque access-scope binding; authorization stays outside the reader.
    pub access_scope: String,
    /// Provider instances the caller may read, when the operation is scoped.
    ///
    /// `None` means the unrestricted historical behavior. `Some(set)` binds the
    /// page (and every continuation cursor) to exactly those provider
    /// instances: items owned by any other source are filtered before
    /// ordering, limits and snapshot capture, and an exact thread outside the
    /// set is refused rather than read.
    pub allowed_provider_instances: Option<BTreeSet<String>>,
}

impl RetainedQuery {
    /// Validate the deterministic v2 page limit (default 50, 1..=200).
    pub fn normalize_limit(limit: Option<u32>) -> Result<u32> {
        match limit {
            None => Ok(DEFAULT_RETAINED_PAGE_LIMIT),
            Some(0 | 201..) => Err(RetainedError::QueryInvalid(
                "limit must be between 1 and 200".to_owned(),
            )
            .into()),
            Some(limit) => Ok(limit),
        }
    }
}

/// Typed result of one retained query, preserving the requested collection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetainedQueryResult {
    /// Messages page.
    Messages(RetainedPage<Message>),
    /// Threads page.
    Threads(RetainedPage<Thread>),
    /// Contacts page.
    Contacts(RetainedPage<Contact>),
}

/// One durable archive state visible in an inbox snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestedArchiveState {
    /// Exact installation scope of the archived thread.
    pub scope: IngestScope,
    /// Canonical opaque thread identity.
    pub thread_id: Uuid,
    /// Raw source conversation/session identifier.
    pub session_id: String,
    /// Commit generation that recorded the archive transition.
    pub commit_generation: u64,
}

/// One complete durable inbox snapshot at a stable commit generation.
///
/// Values are the normalized public models; ordering follows the fixed
/// retained comparators. `commits` is the durable publication outbox visible at
/// the same generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestedInboxSnapshot {
    /// Durable commit generation represented by this snapshot.
    pub commit_generation: u64,
    /// Normalized contacts, ascending `(display_name, source, source_id, id)`.
    pub contacts: Vec<Contact>,
    /// Normalized threads, descending `(last_message_at, source, id)`.
    pub threads: Vec<Thread>,
    /// Normalized messages, ascending `(timestamp, id)`.
    pub messages: Vec<Message>,
    /// Explicit archive state for archived threads.
    pub archived: Vec<IngestedArchiveState>,
    /// Durable publication records visible at this generation.
    pub commits: Vec<IngestedCommit>,
}

/// Durable retained-history reader seam implemented beside the ingest writer.
///
/// The reader returns one immutable committed snapshot per page sequence and
/// must not call any messaging provider or acquisition path.
#[async_trait]
pub trait IngestedInboxReader: std::fmt::Debug + Send + Sync {
    /// Open a snapshot or continue one, returning the requested typed page.
    async fn retained_page(&self, query: RetainedQuery) -> Result<RetainedQueryResult>;

    /// Return one complete durable snapshot at the current commit generation.
    ///
    /// This is the typed snapshot contract used by readers that need the whole
    /// normalized state (including archive metadata and durable change
    /// records) rather than a single page.
    async fn ingested_snapshot(&self) -> Result<IngestedInboxSnapshot> {
        Err(RetainedError::StoreUnavailable(
            "reader does not expose a complete inbox snapshot".to_owned(),
        )
        .into())
    }

    /// Durable commit generation currently visible to readers.
    ///
    /// The server reads this after a live registration becomes active and
    /// reports it as the `ready` control record's `registration_generation`.
    /// A reader without durable publication authority fails rather than
    /// fabricating generation zero.
    async fn current_commit_generation(&self) -> Result<u64> {
        Err(RetainedError::StoreUnavailable(
            "reader does not expose a durable commit generation".to_owned(),
        )
        .into())
    }

    /// Durable publication records newer than `after_generation`, oldest
    /// first. This is a scan of committed state, never an upstream call.
    async fn ingested_commits_after(&self, _after_generation: u64) -> Result<Vec<IngestedCommit>> {
        Err(RetainedError::StoreUnavailable(
            "reader does not expose durable publication records".to_owned(),
        )
        .into())
    }

    /// Resolve one publication record to its ordered immutable messages.
    ///
    /// Returns `Ok(None)` when any referenced normalized record is not yet
    /// visible in a complete durable snapshot; the publisher must then leave
    /// its checkpoint unchanged and retry. It never infers visibility from an
    /// observed storage write.
    async fn resolve_ingested_commit(
        &self,
        _commit: &IngestedCommit,
    ) -> Result<Option<Vec<Message>>> {
        Ok(None)
    }

    /// Persisted server-publisher scan checkpoint generation.
    async fn publication_checkpoint(&self) -> Result<u64> {
        Ok(0)
    }

    /// Durably advance the server-publisher scan checkpoint.
    ///
    /// The checkpoint is monotonic and may never exceed the reader's durable
    /// commit generation; an implementation must reject that regression.
    async fn advance_publication_checkpoint(&self, _generation: u64) -> Result<()> {
        Err(RetainedError::StoreUnavailable(
            "reader does not persist a publication checkpoint".to_owned(),
        )
        .into())
    }
}

/// Compare messages by the fixed ascending `(timestamp, message_id)` key.
#[must_use]
pub fn compare_messages(left: &Message, right: &Message) -> Ordering {
    left.timestamp
        .cmp(&right.timestamp)
        .then_with(|| left.id.cmp(&right.id))
}

/// Compare threads by the fixed descending
/// `(last_message_at, source, provider_instance, thread_id)` key.
#[must_use]
pub fn compare_threads(left: &Thread, right: &Thread) -> Ordering {
    right
        .last_message_at
        .cmp(&left.last_message_at)
        .then_with(|| right.source.cmp(&left.source))
        .then_with(|| right.provider_instance.cmp(&left.provider_instance))
        .then_with(|| right.id.cmp(&left.id))
}

/// Compare contacts by the fixed ascending
/// `(display_name null-first, source, provider_instance, source_id, contact_id)`
/// key.
#[must_use]
pub fn compare_contacts(left: &Contact, right: &Contact) -> Ordering {
    left.display_name
        .cmp(&right.display_name)
        .then_with(|| left.source.cmp(&right.source))
        .then_with(|| left.provider_instance.cmp(&right.provider_instance))
        .then_with(|| left.source_id.cmp(&right.source_id))
        .then_with(|| left.id.cmp(&right.id))
}

/// Compute attachment-content coverage for returned messages.
#[must_use]
pub fn attachment_content_status(messages: &[Message]) -> AttachmentContentStatus {
    let mut owned = false;
    let mut referenced = false;
    for attachment in messages.iter().flat_map(|message| &message.attachments) {
        if attachment.url.starts_with("iris://attachment/") {
            owned = true;
        } else {
            referenced = true;
        }
    }
    match (owned, referenced) {
        (false, false) => AttachmentContentStatus::NotApplicable,
        (true, false) => AttachmentContentStatus::Complete,
        (false, true) => AttachmentContentStatus::ReferenceOnly,
        (true, true) => AttachmentContentStatus::Mixed,
    }
}

/// Timestamp bounds for a messages snapshot.
#[must_use]
pub fn message_bounds(messages: &[Message]) -> (Option<DateTime<Utc>>, Option<DateTime<Utc>>) {
    let oldest = messages.iter().map(|message| message.timestamp).min();
    let newest = messages.iter().map(|message| message.timestamp).max();
    (oldest, newest)
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use serde_json::json;

    use super::*;
    use crate::Attachment;

    fn message(id: u128, seconds: i64) -> Message {
        Message {
            id: Uuid::from_u128(id),
            thread_id: Uuid::from_u128(1),
            source: "synthetic".into(),
            source_id: id.to_string(),
            sender: Contact {
                id: Uuid::from_u128(9),
                source: "synthetic".into(),
                provider_instance: None,
                source_id: "actor".into(),
                display_name: None,
                avatar_url: None,
                metadata: json!({}),
            },
            kind: crate::MessageKind::Text,
            body: "body".into(),
            attachments: vec![],
            timestamp: Utc.timestamp_opt(seconds, 0).unwrap(),
            is_outbound: false,
            metadata: json!({}),
        }
    }

    #[test]
    fn messages_order_by_timestamp_then_id() {
        let mut values = [message(2, 10), message(1, 10), message(3, 5)];
        values.sort_by(compare_messages);
        assert_eq!(
            values.iter().map(|value| value.id).collect::<Vec<_>>(),
            vec![Uuid::from_u128(3), Uuid::from_u128(1), Uuid::from_u128(2)]
        );
    }

    #[test]
    fn limit_validation_is_deterministic() {
        assert_eq!(RetainedQuery::normalize_limit(None).unwrap(), 50);
        assert_eq!(RetainedQuery::normalize_limit(Some(1)).unwrap(), 1);
        assert_eq!(RetainedQuery::normalize_limit(Some(200)).unwrap(), 200);
        assert!(RetainedQuery::normalize_limit(Some(0)).is_err());
        assert!(RetainedQuery::normalize_limit(Some(201)).is_err());
    }

    #[test]
    fn attachment_coverage_distinguishes_owned_and_reference_urls() {
        let mut owned = message(1, 1);
        owned.attachments.push(Attachment {
            id: Uuid::from_u128(5),
            mime_type: "text/plain".into(),
            url: "iris://attachment/5".into(),
            filename: None,
            size: None,
        });
        assert_eq!(
            attachment_content_status(&[owned.clone()]),
            AttachmentContentStatus::Complete
        );
        let mut referenced = owned;
        referenced.attachments[0].url = "https://example.invalid/a".into();
        assert_eq!(
            attachment_content_status(&[referenced]),
            AttachmentContentStatus::ReferenceOnly
        );
    }
}
