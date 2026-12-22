//! Source-agnostic transactional ingest contract.
//!
//! Ingest is deliberately separate from [`crate::MessageProvider`]: providers
//! read or send upstream data, while an ingest backend durably applies a batch
//! of already-normalized Iris mutations. Implementations must make the batch,
//! replay record, cursor update, and audit event one transaction.

use std::collections::BTreeMap;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{AuditEvent, Contact, IngestedInboxReader, Message, Result, Thread};

/// One normalized write performed by an ingest batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngestMutation {
    /// Insert or replace a contact by its stable Iris ID.
    UpsertContact(Contact),
    /// Insert or replace a thread by its stable Iris ID.
    UpsertThread(Thread),
    /// Mark a source-backed thread archived without deleting its history.
    ArchiveThread { source: String, source_id: String },
    /// Append a normalized message. Replays are controlled by the batch key.
    AppendMessage(Message),
}

/// Wire representation for [`IngestMutation`].
///
/// A message carries its own `kind` field, so an internally tagged newtype
/// variant would overwrite the mutation tag during serialization. Messages are
/// therefore carried in an explicit `message` field; the other mutations keep
/// the flattened `kind` representation.
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum IngestMutationWire {
    UpsertContact(Contact),
    UpsertThread(Thread),
    ArchiveThread { source: String, source_id: String },
    AppendMessage { message: Message },
}

impl Serialize for IngestMutation {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let wire = match self {
            Self::UpsertContact(contact) => IngestMutationWire::UpsertContact(contact.clone()),
            Self::UpsertThread(thread) => IngestMutationWire::UpsertThread(thread.clone()),
            Self::ArchiveThread { source, source_id } => IngestMutationWire::ArchiveThread {
                source: source.clone(),
                source_id: source_id.clone(),
            },
            Self::AppendMessage(message) => IngestMutationWire::AppendMessage {
                message: message.clone(),
            },
        };
        wire.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for IngestMutation {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(match IngestMutationWire::deserialize(deserializer)? {
            IngestMutationWire::UpsertContact(contact) => Self::UpsertContact(contact),
            IngestMutationWire::UpsertThread(thread) => Self::UpsertThread(thread),
            IngestMutationWire::ArchiveThread { source, source_id } => {
                Self::ArchiveThread { source, source_id }
            }
            IngestMutationWire::AppendMessage { message } => Self::AppendMessage(message),
        })
    }
}

/// A source cursor committed only when the complete batch commits.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IngestCursor {
    /// Source namespace which owns this cursor.
    pub source: String,
    /// Opaque, source-defined cursor value.
    pub value: String,
}

/// A fully normalized, source-scoped batch ready for durable ingestion.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct IngestBatch {
    /// Source namespace, for example `herdr`.
    pub source: String,
    /// Stable bridge-owned key identifying this replayable delivery.
    pub replay_key: String,
    /// Ordered normalized mutations. Order is part of the canonical hash.
    pub mutations: Vec<IngestMutation>,
    /// Cursor to commit with the mutations, if the source provides one.
    pub cursor: Option<IngestCursor>,
    /// Optional audit event to commit with the normalized writes.
    pub audit: Option<AuditEvent>,
}

impl IngestBatch {
    /// Returns the deterministic, order-sensitive SHA-256 identity for this batch.
    ///
    /// The digest deliberately excludes `replay_key`: a caller reusing a key
    /// with different content must be detected as a replay conflict.
    pub fn canonical_hash(&self) -> Result<String> {
        let payload = CanonicalBatch {
            source: &self.source,
            mutations: &self.mutations,
            cursor: &self.cursor,
            audit: &self.audit,
        };
        let value = serde_json::to_value(payload)
            .map_err(|error| crate::IrisError::Serialization(error.to_string()))?;
        let canonical = canonicalize(value);
        let bytes = serde_json::to_vec(&canonical)
            .map_err(|error| crate::IrisError::Serialization(error.to_string()))?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }
}

#[derive(Serialize)]
struct CanonicalBatch<'a> {
    source: &'a str,
    mutations: &'a [IngestMutation],
    cursor: &'a Option<IngestCursor>,
    audit: &'a Option<AuditEvent>,
}

/// Result of applying a replayable batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngestOutcome {
    /// The batch was durably committed at this time.
    Applied { committed_at: DateTime<Utc> },
    /// The same replay key and canonical batch hash were already committed.
    AlreadyApplied { committed_at: DateTime<Utc> },
    /// The replay key exists but belongs to a different canonical batch hash.
    ReplayConflict,
    /// The batch only re-delivered already-stored immutable message payloads.
    ///
    /// The writer still records replay evidence, but no durable value changes:
    /// `last_message_at`, the commit generation and any live publication stay
    /// at their original values.
    AlreadyPresent,
    /// A new occurrence or mutation would change an archived thread.
    ///
    /// Nothing in the batch was written. The producer must surface this typed
    /// result instead of silently reviving the thread.
    ArchivedThread,
    /// A message identity is already stored with a different immutable payload.
    ///
    /// The transaction failed without mutation; the caller must not retry the
    /// same identity with divergent content.
    MessageConflict,
}

/// Fixed namespace for ingested-inbox v1 deterministic identities.
pub const INGESTED_INBOX_V1_NAMESPACE: Uuid =
    Uuid::from_u128(0x6f2f_3d0f_6c37_5a8f_9d1b_2f6a_0d5b_8c41);

/// One effective normalized message occurrence in an accepted batch.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IngestedCommitMessage {
    /// Stable normalized Iris message identity.
    pub message_id: Uuid,
    /// Canonical Iris thread identity used for live routing and filters.
    pub thread_id: Uuid,
}

/// One effective archive transition in an accepted batch.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IngestedArchiveTransition {
    /// Source namespace of the archived thread.
    pub source: String,
    /// Source-scoped thread identity.
    pub source_id: String,
}

/// Durable publication record written atomically with an accepted batch.
///
/// The record is the server publisher's durable linkage between an accepted
/// ingest transaction and the process-local live broker. It carries the
/// ordered effective manifest of the transaction and is idempotent by its
/// accepted transaction identity. A matching replay, an `AlreadyPresent`
/// no-op, or a failed/conflicting batch never creates a second record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IngestedCommit {
    /// Source namespace that owns the transaction.
    pub source: String,
    /// Bridge-owned replay key of the accepted transaction.
    pub replay_key: String,
    /// Canonical batch hash of the accepted transaction.
    pub canonical_hash: String,
    /// Durable commit generation created by the transaction.
    pub commit_generation: u64,
    /// Time the transaction became durable.
    pub committed_at: DateTime<Utc>,
    /// Effective message occurrences in accepted mutation order.
    #[serde(default)]
    pub messages: Vec<IngestedCommitMessage>,
    /// Effective contact upserts in accepted mutation order.
    #[serde(default)]
    pub contacts: Vec<Uuid>,
    /// Effective thread upserts in accepted mutation order.
    #[serde(default)]
    pub threads: Vec<Uuid>,
    /// Effective archive transitions in accepted mutation order.
    #[serde(default)]
    pub archives: Vec<IngestedArchiveTransition>,
}

impl IngestedCommit {
    /// Deterministic publication identity for this accepted transaction.
    ///
    /// The v1 tuple is length-prefixed, so delimiters inside a source or
    /// replay key cannot alias another transaction. Source-scoped identity is
    /// the current runtime scope; the installation-scoped tuple from the
    /// approved design lands with its own approved slice.
    #[must_use]
    pub fn id(&self) -> Uuid {
        let tuple = canonical_tuple(&[
            "iris.ingested-inbox/v1",
            "ingested-commit",
            &self.source,
            &self.replay_key,
            &self.canonical_hash,
        ]);
        Uuid::new_v5(&INGESTED_INBOX_V1_NAMESPACE, &tuple)
    }
}

/// Length-prefixed UTF-8 canonical tuple for v1 deterministic identities.
fn canonical_tuple(parts: &[&str]) -> Vec<u8> {
    let mut output = Vec::new();
    for part in parts {
        output.extend_from_slice(part.len().to_string().as_bytes());
        output.push(b':');
        output.extend_from_slice(part.as_bytes());
    }
    output
}

/// Durable all-or-nothing normalized-object ingestion.
// Trait methods return `Result`, which is already `#[must_use]`; suppress the
// redundant-attribute lint that rust 1.99's clippy raises on async traits.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait IngestStore: IngestedInboxReader {
    /// Apply the batch, replay record, cursor, and audit event atomically.
    ///
    /// An error guarantees that none of the batch's mutations, cursor, replay
    /// record, or audit event became visible. A matching replay is successful
    /// and returns [`IngestOutcome::AlreadyApplied`]; a differing replay is a
    /// conflict and performs no writes. A batch whose only effective content is
    /// already-stored immutable messages returns [`IngestOutcome::AlreadyPresent`]
    /// without advancing the commit generation. A new message occurrence for an
    /// archived thread returns [`IngestOutcome::ArchivedThread`] before any
    /// write, and a stored message identity with a different payload returns
    /// [`IngestOutcome::MessageConflict`] before any write.
    async fn apply_batch(&self, batch: IngestBatch) -> Result<IngestOutcome>;
}

fn canonicalize(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(object) => {
            let sorted: BTreeMap<_, _> = object
                .into_iter()
                .map(|(key, value)| (key, canonicalize(value)))
                .collect();
            serde_json::Value::Object(sorted.into_iter().collect())
        }
        serde_json::Value::Array(values) => {
            serde_json::Value::Array(values.into_iter().map(canonicalize).collect())
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use serde_json::json;

    use super::*;

    fn batch(mutations: Vec<IngestMutation>) -> IngestBatch {
        IngestBatch {
            source: "herdr".into(),
            replay_key: "event-1".into(),
            mutations,
            cursor: Some(IngestCursor {
                source: "herdr".into(),
                value: "42".into(),
            }),
            audit: Some(AuditEvent {
                action: crate::AuditAction::Normalize,
                provider: "herdr".into(),
                source_id: Some("event-1".into()),
                timestamp: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
                metadata: json!({"nested": {"z": 2, "a": 1}}),
            }),
        }
    }

    #[test]
    fn canonical_hash_is_stable_across_object_key_order() {
        let mut first = batch(vec![]);
        let second = batch(vec![]);
        first.audit.as_mut().unwrap().metadata = json!({"nested": {"a": 1, "z": 2}});
        assert_eq!(
            first.canonical_hash().unwrap(),
            second.canonical_hash().unwrap()
        );
    }

    #[test]
    fn append_message_wire_roundtrip_keeps_mutation_and_message_kinds_distinct() {
        use chrono::TimeZone;
        use uuid::Uuid;

        let contact = crate::Contact {
            id: Uuid::from_u128(1),
            source: "synthetic".into(),
            provider_instance: None,
            source_id: "actor".into(),
            display_name: None,
            avatar_url: None,
            metadata: serde_json::json!({}),
        };
        let message = crate::Message {
            id: Uuid::from_u128(2),
            thread_id: Uuid::from_u128(3),
            source: "synthetic".into(),
            source_id: "m-1".into(),
            sender: contact,
            kind: crate::MessageKind::Text,
            body: "body".into(),
            attachments: vec![],
            timestamp: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
            is_outbound: false,
            metadata: serde_json::json!({}),
        };
        let mutation = IngestMutation::AppendMessage(message);
        let value = serde_json::to_value(&mutation).unwrap();
        assert_eq!(value["kind"], "append_message");
        assert_eq!(value["message"]["kind"], "text");
        assert_eq!(
            serde_json::from_value::<IngestMutation>(value).unwrap(),
            mutation
        );
    }

    #[test]
    fn ingested_commit_identity_is_deterministic_and_delimiter_safe() {
        use chrono::TimeZone;

        let commit = |source: &str, replay_key: &str| IngestedCommit {
            source: source.into(),
            replay_key: replay_key.into(),
            canonical_hash: "hash".into(),
            commit_generation: 1,
            committed_at: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
            messages: vec![],
            contacts: vec![],
            threads: vec![],
            archives: vec![],
        };
        assert_eq!(commit("a", "b:c").id(), commit("a", "b:c").id());
        assert_ne!(commit("a", "b:c").id(), commit("a:b", "c").id());
    }

    #[test]
    fn canonical_hash_preserves_mutation_order() {
        let first = batch(vec![IngestMutation::ArchiveThread {
            source: "herdr".into(),
            source_id: "one".into(),
        }]);
        let second = batch(vec![
            IngestMutation::ArchiveThread {
                source: "herdr".into(),
                source_id: "one".into(),
            },
            IngestMutation::ArchiveThread {
                source: "herdr".into(),
                source_id: "two".into(),
            },
        ]);
        assert_ne!(
            first.canonical_hash().unwrap(),
            second.canonical_hash().unwrap()
        );
    }
}
