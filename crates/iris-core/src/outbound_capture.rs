//! Zero-I/O outbound capture producer contract.
//!
//! The producer boundary owns one accepted external send result. It turns the
//! source-normalized result into the canonical installation-scoped retained
//! record, preserves the source/provider identity facts, and hands the
//! resulting [`OutboundCapture`] to a durable [`OutboundCaptureWriter`].
//!
//! This module performs no network or filesystem I/O. It never infers message
//! direction or identity from body text, display names, caller role or arrival
//! order: `is_outbound` is preserved exactly from the accepted normalized
//! message, and identity is derived only from the explicit source,
//! configured-instance, thread and occurrence tuple.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::{
    AttachmentContentStatus, AuditEvent, Contact, IngestBatch, IngestMutation, IngestScope,
    IrisError, Message, Result, Thread, attachment_content_status, ingested_contact,
    ingested_message, ingested_message_id, ingested_message_source_id, ingested_thread,
    ingested_thread_id, verify_ingested_message, verify_ingested_thread,
};

/// Wire schema version for the outbound capture producer contract.
pub const OUTBOUND_CAPTURE_SCHEMA_VERSION: &str = "outbound-capture/v1";

/// Source and configured-instance identity for one accepted occurrence.
///
/// `scope.source` is the source namespace and `scope.installation_id` is the
/// configured provider instance identifier. The pair is the opaque
/// installation identity already used by the retained-record contract; it is
/// never inferred from a provider type, body text or caller role.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboundCaptureIdentity {
    /// Source namespace and configured provider instance.
    pub scope: IngestScope,
    /// Raw source conversation identity (the retained thread identity input).
    pub thread_source_id: String,
    /// Stable source-authoritative occurrence identity.
    pub occurrence_id: String,
    /// Producer replay key for this capture attempt.
    pub replay_key: String,
}

impl OutboundCaptureIdentity {
    /// Build a validated capture identity.
    ///
    /// # Errors
    /// Returns [`IrisError::Config`] when the scope or any identifier is blank.
    pub fn new(
        scope: IngestScope,
        thread_source_id: impl Into<String>,
        occurrence_id: impl Into<String>,
        replay_key: impl Into<String>,
    ) -> Result<Self> {
        let identity = Self {
            scope,
            thread_source_id: thread_source_id.into(),
            occurrence_id: occurrence_id.into(),
            replay_key: replay_key.into(),
        };
        identity.validate()?;
        Ok(identity)
    }

    /// Validate every identity input before any capture work.
    ///
    /// # Errors
    /// Returns [`IrisError::Config`] when the scope or any identifier is blank.
    pub fn validate(&self) -> Result<()> {
        self.scope.validate()?;
        require_nonblank("thread_source_id", &self.thread_source_id)?;
        require_nonblank("occurrence_id", &self.occurrence_id)?;
        require_nonblank("replay_key", &self.replay_key)
    }

    /// Canonical retained thread identity for this configured instance.
    #[must_use]
    pub fn thread_id(&self) -> Uuid {
        ingested_thread_id(&self.scope, &self.thread_source_id)
    }

    /// Canonical retained message identity for this accepted occurrence.
    #[must_use]
    pub fn message_id(&self) -> Uuid {
        ingested_message_id(&self.scope, &self.thread_source_id, &self.occurrence_id)
    }

    /// Canonical opaque retained message source identifier.
    #[must_use]
    pub fn message_source_id(&self) -> String {
        ingested_message_source_id(&self.scope, &self.thread_source_id, &self.occurrence_id)
    }

    /// Sanitized accepted identity for a post-acceptance outcome.
    #[must_use]
    pub fn accepted_identity(&self) -> AcceptedOutboundIdentity {
        AcceptedOutboundIdentity {
            message_id: self.message_id(),
            source: self.scope.source.clone(),
            provider_instance: self.scope.provider_instance(),
            thread_source_id: self.thread_source_id.clone(),
            occurrence_id: self.occurrence_id.clone(),
        }
    }

    /// Source-supported reconciliation key for this accepted occurrence.
    #[must_use]
    pub fn reconciliation_key(&self) -> ReconciliationKey {
        ReconciliationKey {
            source: self.scope.source.clone(),
            provider_instance: self.scope.provider_instance(),
            thread_source_id: self.thread_source_id.clone(),
            occurrence_id: self.occurrence_id.clone(),
        }
    }
}

/// Sanitized identity of an occurrence the provider positively accepted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcceptedOutboundIdentity {
    /// Canonical retained message identity.
    pub message_id: Uuid,
    /// Source namespace of the accepted occurrence.
    pub source: String,
    /// Opaque configured-instance identity of the accepted occurrence.
    pub provider_instance: String,
    /// Raw source conversation identity.
    pub thread_source_id: String,
    /// Stable source-authoritative occurrence identity.
    pub occurrence_id: String,
}

/// Source-supported reconciliation material for an ambiguous occurrence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationKey {
    /// Source namespace of the ambiguous occurrence.
    pub source: String,
    /// Opaque configured-instance identity of the ambiguous occurrence.
    pub provider_instance: String,
    /// Raw source conversation identity when the source supplied one.
    pub thread_source_id: String,
    /// Stable source-supported occurrence identity when the source supplied one.
    pub occurrence_id: String,
}

/// The source-normalized accepted result and the owning normalized context.
///
/// Iris UUIDs and metadata inside these values are not durable identity
/// inputs; the canonical producer identity is derived from
/// [`OutboundCaptureIdentity`]. Body, kind, attachment references, timestamp
/// and `is_outbound` are preserved exactly from the accepted normalized
/// message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptedOutboundResult {
    /// Exact normalized message returned by the provider.
    pub message: Message,
    /// Owning normalized thread as returned by the provider.
    pub thread: Thread,
    /// Installation-global contacts needed by the retained record.
    pub contacts: Vec<Contact>,
    /// Optional audit event describing the accepted send.
    pub audit: Option<AuditEvent>,
}

/// One fully validated outbound capture ready for the durable writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundCapture {
    identity: OutboundCaptureIdentity,
    message: Message,
    thread: Thread,
    contacts: Vec<Contact>,
    audit: Option<AuditEvent>,
    attachment_coverage: AttachmentContentStatus,
}

impl OutboundCapture {
    /// Build one validated capture from an accepted normalized result.
    ///
    /// The accepted message, thread and contacts are source-normalized values,
    /// not yet canonical retained records. Their body, kind, attachment
    /// references, timestamp, direction fact and metadata are preserved while
    /// the canonical installation-scoped identities are derived from
    /// `identity`.
    ///
    /// # Errors
    /// Returns [`IrisError::Config`] when the identity is incomplete, the
    /// accepted source identity does not match the declared identity, or a
    /// normalized contact cannot be canonicalized.
    pub fn new(
        identity: OutboundCaptureIdentity,
        accepted: AcceptedOutboundResult,
    ) -> Result<Self> {
        identity.validate()?;
        if accepted.thread.source_id != identity.thread_source_id {
            return Err(IrisError::Config(
                "accepted thread source identity does not match the capture identity".to_owned(),
            ));
        }
        if accepted.thread.source != identity.scope.source
            || accepted.message.source != identity.scope.source
        {
            return Err(IrisError::Config(
                "accepted result source does not match the capture identity".to_owned(),
            ));
        }

        let sender = canonical_contact(&identity.scope, &accepted.message.sender)?;
        let mut contacts = Vec::new();
        push_unique_contact(&mut contacts, sender.clone());
        for contact in &accepted.contacts {
            push_unique_contact(&mut contacts, canonical_contact(&identity.scope, contact)?);
        }
        let mut participants = Vec::new();
        for participant in &accepted.thread.participants {
            push_unique_contact(
                &mut participants,
                canonical_contact(&identity.scope, participant)?,
            );
        }
        for participant in &participants {
            push_unique_contact(&mut contacts, participant.clone());
        }

        let thread = ingested_thread(
            &identity.scope,
            &identity.thread_source_id,
            accepted.thread.title.clone(),
            participants,
            accepted.message.timestamp,
            accepted.thread.metadata.clone(),
        )?;
        let message = ingested_message(
            &identity.scope,
            &identity.thread_source_id,
            &identity.occurrence_id,
            sender,
            accepted.message.kind.clone(),
            accepted.message.body.clone(),
            accepted.message.attachments.clone(),
            accepted.message.timestamp,
            accepted.message.is_outbound,
            message_metadata(&accepted.message),
        )?;
        verify_ingested_thread(&identity.scope, &thread)?;
        verify_ingested_message(&identity.scope, &message)?;
        let attachment_coverage = attachment_content_status(std::slice::from_ref(&message));
        Ok(Self {
            identity,
            message,
            thread,
            contacts,
            audit: accepted.audit,
            attachment_coverage,
        })
    }

    /// The exact capture identity used by the durable writer.
    #[must_use]
    pub const fn identity(&self) -> &OutboundCaptureIdentity {
        &self.identity
    }

    /// The canonical retained message this capture commits.
    #[must_use]
    pub const fn message(&self) -> &Message {
        &self.message
    }

    /// The canonical retained thread committed with the message.
    #[must_use]
    pub const fn thread(&self) -> &Thread {
        &self.thread
    }

    /// Installation-global contacts committed with the message.
    #[must_use]
    pub fn contacts(&self) -> &[Contact] {
        &self.contacts
    }

    /// Audit event committed atomically with the message, when present.
    #[must_use]
    pub const fn audit(&self) -> Option<&AuditEvent> {
        self.audit.as_ref()
    }

    /// Honest attachment-content coverage declared by the accepted message.
    #[must_use]
    pub const fn attachment_coverage(&self) -> AttachmentContentStatus {
        self.attachment_coverage
    }

    /// Canonical replay batch for this capture.
    ///
    /// The batch commits the contacts, thread, message and audit event in one
    /// visibility generation through the existing [`crate::IngestStore`] seam.
    #[must_use]
    pub fn to_batch(&self) -> IngestBatch {
        batch_from_parts(
            &self.identity,
            self.contacts.clone(),
            self.thread.clone(),
            self.message.clone(),
            self.audit.clone(),
        )
    }

    /// Consume the capture into its canonical replay batch.
    #[must_use]
    pub fn into_batch(self) -> IngestBatch {
        batch_from_parts(
            &self.identity,
            self.contacts,
            self.thread,
            self.message,
            self.audit,
        )
    }

    /// Canonical payload hash used to distinguish a matching retry from a
    /// conflicting reuse of the same producer replay key.
    ///
    /// # Errors
    /// Returns [`IrisError::Serialization`] when the batch cannot be
    /// canonicalized.
    pub fn canonical_hash(&self) -> Result<String> {
        self.to_batch().canonical_hash()
    }
}

/// Structured post-acceptance outcome for one logical send.
///
/// Every variant means the external provider did, or may have, accepted at
/// least one request. `automatic_retry()` is always `false`: none of these
/// outcomes authorizes a resend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutboundCaptureFailure {
    /// The provider accepted the occurrence but the durable capture failed.
    CaptureFailed {
        /// Sanitized identity of the accepted external result.
        accepted: AcceptedOutboundIdentity,
        /// Sanitized reason without credentials or raw configuration.
        reason: String,
    },
    /// The capture committed but the required audit write failed.
    AuditFailed {
        /// Sanitized identity of the accepted external result.
        accepted: AcceptedOutboundIdentity,
        /// Generation of the committed capture.
        commit_generation: u64,
        /// Sanitized reason without credentials or raw configuration.
        reason: String,
    },
    /// The provider could not establish whether the occurrence was accepted.
    Ambiguous {
        /// Source-supported reconciliation material, when available.
        reconciliation: Option<ReconciliationKey>,
        /// Sanitized reason without credentials or raw configuration.
        reason: String,
    },
    /// An earlier request was accepted and a later request failed.
    PartialFailure {
        /// Sanitized identities of the accepted prefix records.
        accepted_prefixes: Vec<AcceptedOutboundIdentity>,
        /// Sanitized description of the later provider failure.
        later_failure: String,
    },
}

impl OutboundCaptureFailure {
    /// Stable machine-readable outcome code for generated surfaces.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::CaptureFailed { .. } => "outbound_capture_failed",
            Self::AuditFailed { .. } => "outbound_audit_failed",
            Self::Ambiguous { .. } => "outbound_ambiguous",
            Self::PartialFailure { .. } => "outbound_partial_failure",
        }
    }

    /// Whether the producer may resend automatically. Always `false`.
    #[must_use]
    pub const fn automatic_retry(&self) -> bool {
        false
    }
}

/// Result of one durable outbound capture attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboundCaptureOutcome {
    /// The capture committed at the returned visibility generation.
    Captured {
        /// Canonical retained message identity.
        message_id: Uuid,
        /// Durable commit generation containing the capture.
        commit_generation: u64,
        /// Time the capture became durable.
        committed_at: DateTime<Utc>,
    },
    /// An equivalent capture was already durable; nothing was written.
    AlreadyCaptured {
        /// Canonical retained message identity.
        message_id: Uuid,
    },
    /// A replay or immutable-payload conflict rejected the capture before any
    /// write.
    Conflict {
        /// Canonical retained message identity.
        message_id: Uuid,
        /// Conflict classification.
        conflict: OutboundCaptureConflict,
    },
    /// The capture would change an archived thread; nothing was written.
    ArchivedThread {
        /// Canonical retained message identity.
        message_id: Uuid,
    },
}

/// Classification of a rejected outbound capture conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundCaptureConflict {
    /// The producer replay key is already bound to a different capture payload.
    ReplayKeyReused,
    /// The canonical message identity is already stored with a different
    /// immutable payload.
    ImmutablePayload,
}

impl OutboundCaptureConflict {
    /// Stable machine-readable conflict code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::ReplayKeyReused => "outbound_replay_conflict",
            Self::ImmutablePayload => "outbound_identity_conflict",
        }
    }
}

/// Durable writer for one accepted outbound capture.
///
/// Implementations commit the message, thread and contact updates, replay
/// identity, audit event and retained visibility generation in one durable
/// visibility generation, with the same idempotency and conflict semantics as
/// the existing ingest store contract.
// Trait methods return `Result`, which is already `#[must_use]`; suppress the
// redundant-attribute lint that rust 1.99's clippy raises on async traits.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait OutboundCaptureWriter: std::fmt::Debug + Send + Sync {
    /// Commit one accepted capture atomically.
    async fn capture_outbound(&self, capture: OutboundCapture) -> Result<OutboundCaptureOutcome>;
}

fn batch_from_parts(
    identity: &OutboundCaptureIdentity,
    contacts: Vec<Contact>,
    thread: Thread,
    message: Message,
    audit: Option<AuditEvent>,
) -> IngestBatch {
    let mut mutations = Vec::with_capacity(contacts.len() + 2);
    mutations.extend(contacts.into_iter().map(IngestMutation::UpsertContact));
    mutations.push(IngestMutation::UpsertThread(thread));
    mutations.push(IngestMutation::AppendMessage(message));
    IngestBatch {
        source: identity.scope.source.clone(),
        installation_id: identity.scope.installation_id.clone(),
        replay_key: identity.replay_key.clone(),
        mutations,
        cursor: None,
        audit,
    }
}

fn require_nonblank(field: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(IrisError::Config(format!(
            "outbound capture {field} must be non-empty"
        )));
    }
    Ok(())
}

fn canonical_contact(scope: &IngestScope, contact: &Contact) -> Result<Contact> {
    ingested_contact(
        scope,
        &contact.source_id,
        contact.display_name.clone(),
        contact.avatar_url.clone(),
        contact.metadata.clone(),
    )
}

fn push_unique_contact(contacts: &mut Vec<Contact>, contact: Contact) {
    if !contacts.iter().any(|existing| existing.id == contact.id) {
        contacts.push(contact);
    }
}

fn message_metadata(message: &Message) -> Value {
    let mut metadata = match &message.metadata {
        Value::Object(object) => object.clone(),
        _ => Map::new(),
    };
    if !message.source_id.trim().is_empty() {
        metadata.insert(
            "provider_message_id".to_owned(),
            Value::String(message.source_id.clone()),
        );
    }
    Value::Object(metadata)
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use serde_json::json;

    use super::*;
    use crate::{Attachment, MessageKind};

    fn scope(source: &str, installation: &str) -> IngestScope {
        IngestScope::new(source, installation).unwrap()
    }

    fn contact(source_id: &str, display_name: &str) -> Contact {
        Contact {
            id: Uuid::new_v4(),
            source: "telegram".into(),
            provider_instance: None,
            source_id: source_id.into(),
            display_name: Some(display_name.into()),
            avatar_url: None,
            metadata: json!({}),
        }
    }

    fn accepted(
        scope: &IngestScope,
        thread_source_id: &str,
        occurrence_id: &str,
        body: &str,
        is_outbound: bool,
        attachments: Vec<Attachment>,
    ) -> AcceptedOutboundResult {
        let timestamp = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
        AcceptedOutboundResult {
            message: Message {
                id: Uuid::new_v4(),
                thread_id: Uuid::new_v4(),
                source: scope.source.clone(),
                source_id: occurrence_id.into(),
                sender: contact("self", "You"),
                kind: MessageKind::Text,
                body: body.into(),
                attachments,
                timestamp,
                is_outbound,
                metadata: json!({"provider": "fixture"}),
            },
            thread: Thread {
                id: Uuid::new_v4(),
                source: scope.source.clone(),
                provider_instance: Some("raw-instance".into()),
                source_id: thread_source_id.into(),
                title: Some("Chat 7".into()),
                participants: vec![contact("self", "You"), contact("bob", "Bob")],
                last_message_at: timestamp,
                unread_count: None,
                metadata: json!({}),
            },
            contacts: vec![contact("self", "You"), contact("bob", "Bob")],
            audit: None,
        }
    }

    #[test]
    fn identity_is_configured_instance_qualified_and_delimiter_safe() {
        let first = OutboundCaptureIdentity::new(scope("a", "b:c"), "t", "m", "r").unwrap();
        let second = OutboundCaptureIdentity::new(scope("a:b", "c"), "t", "m", "r").unwrap();
        assert_ne!(first.thread_id(), second.thread_id());
        assert_ne!(first.message_id(), second.message_id());
        assert_ne!(first.message_source_id(), second.message_source_id());

        let same_type_a =
            OutboundCaptureIdentity::new(scope("telegram", "ops-a"), "chat-7", "m-1", "r").unwrap();
        let same_type_b =
            OutboundCaptureIdentity::new(scope("telegram", "ops-b"), "chat-7", "m-1", "r").unwrap();
        assert_ne!(same_type_a.thread_id(), same_type_b.thread_id());
        assert_ne!(same_type_a.message_id(), same_type_b.message_id());
        assert_ne!(
            same_type_a.reconciliation_key().provider_instance,
            same_type_b.reconciliation_key().provider_instance
        );
    }

    #[test]
    fn identity_rejects_blank_parts() {
        assert!(OutboundCaptureIdentity::new(scope("telegram", "ops"), " ", "m", "r").is_err());
        assert!(OutboundCaptureIdentity::new(scope("telegram", "ops"), "t", "", "r").is_err());
        assert!(OutboundCaptureIdentity::new(scope("telegram", "ops"), "t", "m", "  ").is_err());
    }

    #[test]
    fn capture_preserves_source_authoritative_values_and_derives_identity() {
        let scope = scope("telegram", "ops");
        let identity =
            OutboundCaptureIdentity::new(scope.clone(), "chat-7", "m-1", "replay-1").unwrap();
        let attachment = Attachment {
            id: Uuid::new_v4(),
            mime_type: "image/png".into(),
            url: format!("iris://attachment/{}", Uuid::new_v4()),
            filename: Some("photo.png".into()),
            size: Some(12),
        };
        let result = accepted(
            &scope,
            "chat-7",
            "m-1",
            "hello",
            true,
            vec![attachment.clone()],
        );
        let capture = OutboundCapture::new(identity, result).unwrap();
        assert_eq!(capture.message().id, capture.identity().message_id());
        assert_eq!(capture.message().thread_id, capture.identity().thread_id());
        assert_eq!(capture.message().body, "hello");
        assert_eq!(
            capture.message().timestamp,
            Utc.timestamp_opt(1_700_000_000, 0).unwrap()
        );
        assert!(capture.message().is_outbound);
        assert_eq!(capture.message().attachments, vec![attachment]);
        assert_eq!(capture.message().metadata["session_id"], "chat-7");
        assert_eq!(capture.message().metadata["occurrence_id"], "m-1");
        assert_eq!(capture.message().metadata["direction"], "outbound");
        assert_eq!(capture.message().metadata["provider_message_id"], "m-1");
        assert_eq!(capture.thread().id, capture.identity().thread_id());
        assert_eq!(
            capture.thread().last_message_at,
            capture.message().timestamp
        );
        assert_eq!(
            capture.attachment_coverage(),
            AttachmentContentStatus::Complete
        );
        assert_eq!(
            capture.identity().accepted_identity().message_id,
            capture.message().id
        );
    }

    #[test]
    fn direction_is_preserved_from_the_source_fact_not_the_capture_path() {
        let scope = scope("telegram", "ops");
        let identity =
            OutboundCaptureIdentity::new(scope.clone(), "chat-7", "m-1", "replay-1").unwrap();
        let result = accepted(&scope, "chat-7", "m-1", "not owner", false, vec![]);
        let capture = OutboundCapture::new(identity, result).unwrap();
        assert!(!capture.message().is_outbound);
        assert_eq!(capture.message().metadata["direction"], "inbound");
    }

    #[test]
    fn capture_rejects_a_mismatched_thread_source_identity() {
        let scope = scope("telegram", "ops");
        let identity =
            OutboundCaptureIdentity::new(scope.clone(), "chat-7", "m-1", "replay-1").unwrap();
        let result = accepted(&scope, "chat-8", "m-1", "hello", true, vec![]);
        let error = OutboundCapture::new(identity, result).unwrap_err();
        assert!(
            matches!(error, IrisError::Config(ref message) if message.contains("thread source"))
        );
    }

    #[test]
    fn attachment_coverage_is_declared_from_exact_references() {
        let scope = scope("telegram", "ops");
        let durable = Attachment {
            id: Uuid::new_v4(),
            mime_type: "image/png".into(),
            url: format!("iris://attachment/{}", Uuid::new_v4()),
            filename: None,
            size: Some(1),
        };
        let referenced = Attachment {
            id: Uuid::new_v4(),
            mime_type: "image/jpeg".into(),
            url: "https://example.invalid/photo.jpg".into(),
            filename: None,
            size: None,
        };
        let build = |attachments: Vec<Attachment>| {
            let identity =
                OutboundCaptureIdentity::new(scope.clone(), "chat-7", "m-1", "replay-1").unwrap();
            OutboundCapture::new(
                identity,
                accepted(&scope, "chat-7", "m-1", "hello", true, attachments),
            )
            .unwrap()
        };
        assert_eq!(
            build(vec![durable.clone(), referenced.clone()]).attachment_coverage(),
            AttachmentContentStatus::Mixed
        );
        assert_eq!(
            build(vec![referenced]).attachment_coverage(),
            AttachmentContentStatus::ReferenceOnly
        );
        assert_eq!(
            build(vec![durable]).attachment_coverage(),
            AttachmentContentStatus::Complete
        );
        assert_eq!(
            build(vec![]).attachment_coverage(),
            AttachmentContentStatus::NotApplicable
        );
    }

    #[test]
    fn post_acceptance_failures_expose_stable_codes_and_no_automatic_retry() {
        let identity =
            OutboundCaptureIdentity::new(scope("telegram", "ops"), "chat-7", "m-1", "r").unwrap();
        let accepted = identity.accepted_identity();
        let failures = [
            (
                OutboundCaptureFailure::CaptureFailed {
                    accepted: accepted.clone(),
                    reason: "storage unavailable".into(),
                },
                "outbound_capture_failed",
            ),
            (
                OutboundCaptureFailure::AuditFailed {
                    accepted: accepted.clone(),
                    commit_generation: 3,
                    reason: "audit unavailable".into(),
                },
                "outbound_audit_failed",
            ),
            (
                OutboundCaptureFailure::Ambiguous {
                    reconciliation: Some(identity.reconciliation_key()),
                    reason: "no authoritative response".into(),
                },
                "outbound_ambiguous",
            ),
            (
                OutboundCaptureFailure::PartialFailure {
                    accepted_prefixes: vec![accepted],
                    later_failure: "second request rejected".into(),
                },
                "outbound_partial_failure",
            ),
        ];
        for (failure, expected) in failures {
            assert_eq!(failure.code(), expected);
            assert!(!failure.automatic_retry());
        }
    }

    #[test]
    fn canonical_hash_distinguishes_payloads_and_matches_equal_captures() {
        let scope = scope("telegram", "ops");
        let identity =
            OutboundCaptureIdentity::new(scope.clone(), "chat-7", "m-1", "replay-1").unwrap();
        let first = OutboundCapture::new(
            identity.clone(),
            accepted(&scope, "chat-7", "m-1", "first", true, vec![]),
        )
        .unwrap();
        let same = OutboundCapture::new(
            identity.clone(),
            accepted(&scope, "chat-7", "m-1", "first", true, vec![]),
        )
        .unwrap();
        let different = OutboundCapture::new(
            identity,
            accepted(&scope, "chat-7", "m-1", "different", true, vec![]),
        )
        .unwrap();
        assert_eq!(
            first.canonical_hash().unwrap(),
            same.canonical_hash().unwrap()
        );
        assert_ne!(
            first.canonical_hash().unwrap(),
            different.canonical_hash().unwrap()
        );
    }
}
