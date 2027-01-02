//! Source-agnostic transactional ingest contract.
//!
//! Ingest is deliberately separate from [`crate::MessageProvider`]: providers
//! read or send upstream data, while an ingest backend durably applies a batch
//! of already-normalized Iris mutations. Implementations must make the batch,
//! replay record, cursor update, and audit event one transaction.
//!
//! Durable ingest state is explicitly installation-scoped: the same source
//! installed twice can share one ingest root without aliasing commit, replay,
//! cursor or archive identity. The zero-I/O types here own the scope values and
//! the deterministic v1 identity helpers; loading a TOML/env registry and
//! choosing a scope belong to configuration, never to this module.

use std::collections::BTreeMap;

use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    Attachment, AuditEvent, Contact, IngestedInboxReader, IrisError, Message, MessageKind,
    OutboundCaptureWriter, Result, Thread,
};

/// Wire schema version for installation-scoped v1 ingest payloads.
pub const INGEST_SCOPE_SCHEMA_VERSION: &str = "ingest/v1";

/// One configured source installation.
///
/// `source` is the source-neutral ingest namespace; `installation_id` is the
/// stable bridge/source-installation identifier. Both are required and
/// nonblank, and neither is ever inferred from the other.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestScope {
    /// Source namespace, for example `herdr`.
    pub source: String,
    /// Stable source-installation identifier.
    pub installation_id: String,
}

impl IngestScope {
    /// Build a validated scope.
    ///
    /// # Errors
    /// Returns [`IrisError::Config`] when either identifier is blank.
    pub fn new(source: impl Into<String>, installation_id: impl Into<String>) -> Result<Self> {
        let scope = Self {
            source: source.into(),
            installation_id: installation_id.into(),
        };
        scope.validate()?;
        Ok(scope)
    }

    /// Validate that both identifiers are nonblank.
    ///
    /// # Errors
    /// Returns [`IrisError::Config`] when either identifier is blank.
    pub fn validate(&self) -> Result<()> {
        if self.source.trim().is_empty() || self.installation_id.trim().is_empty() {
            return Err(IrisError::Config(
                "ingest source and installation_id must be non-empty".into(),
            ));
        }
        Ok(())
    }

    /// Opaque, deterministic installation identity for normalized records.
    ///
    /// The value is `ingest/v1/<base64url(length-prefixed scope tuple)>`; it is
    /// not a provider type and never encodes a source-readable name.
    #[must_use]
    pub fn provider_instance(&self) -> String {
        format!(
            "ingest/v1/{}",
            URL_SAFE_NO_PAD.encode(canonical_tuple(&[
                "iris.ingested-inbox/v1",
                "provider-instance",
                &self.source,
                &self.installation_id,
            ]))
        )
    }
}

/// Fixed namespace for ingested-inbox v1 deterministic identities.
pub const INGESTED_INBOX_V1_NAMESPACE: Uuid =
    Uuid::from_u128(0x6f2f_3d0f_6c37_5a8f_9d1b_2f6a_0d5b_8c41);

/// One operator-declared ingest scope and its trusted registration binding.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct IngestScopeRegistration {
    /// Exact source/installation scope.
    pub scope: IngestScope,
    /// Opaque, operator-generated binding for this logical installation.
    pub registration_id: String,
}

/// Validated installation-scope registry.
///
/// The registry is pure configuration data: it never loads TOML or the
/// environment and never infers a missing installation. `iris-providers`
/// builds it from operator configuration; stores use it to bind every batch to
/// one declared scope and one durable registration identity.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IngestScopeRegistry {
    registrations: BTreeMap<IngestScope, String>,
    legacy: BTreeMap<String, IngestScope>,
}

impl IngestScopeRegistry {
    /// Build a validated registry.
    ///
    /// Rejects blank scopes/registration IDs, duplicate scopes, one
    /// registration ID shared by different scopes, ambiguous legacy mappings
    /// (one source mapped to different installations), and legacy mappings to
    /// undeclared scopes.
    ///
    /// # Errors
    /// Returns [`IrisError::Config`] for any invalid registry entry.
    pub fn new(
        registrations: impl IntoIterator<Item = IngestScopeRegistration>,
        legacy: impl IntoIterator<Item = (String, IngestScope)>,
    ) -> Result<Self> {
        let mut declared = BTreeMap::new();
        let mut by_registration: BTreeMap<String, IngestScope> = BTreeMap::new();
        for registration in registrations {
            registration.scope.validate()?;
            if registration.registration_id.trim().is_empty() {
                return Err(IrisError::Config(
                    "ingest scope registration_id must be non-empty".into(),
                ));
            }
            if declared
                .insert(
                    registration.scope.clone(),
                    registration.registration_id.clone(),
                )
                .is_some()
            {
                return Err(IrisError::Config(format!(
                    "ingest scope is declared more than once: {}/{}",
                    registration.scope.source, registration.scope.installation_id
                )));
            }
            if let Some(existing) = by_registration.get(&registration.registration_id) {
                if existing != &registration.scope {
                    return Err(IrisError::Config(format!(
                        "ingest registration_id is reused by different scopes: {}/{}",
                        existing.source, existing.installation_id
                    )));
                }
            } else {
                by_registration.insert(registration.registration_id.clone(), registration.scope);
            }
        }

        let mut legacy_map: BTreeMap<String, IngestScope> = BTreeMap::new();
        for (source, scope) in legacy {
            if source.trim().is_empty() {
                return Err(IrisError::Config(
                    "legacy ingest source must be non-empty".into(),
                ));
            }
            scope.validate()?;
            if scope.source != source {
                return Err(IrisError::Config(format!(
                    "legacy ingest mapping for source `{source}` targets an undeclared scope"
                )));
            }
            if !declared.contains_key(&scope) {
                return Err(IrisError::Config(format!(
                    "legacy ingest mapping for source `{source}` targets an undeclared scope"
                )));
            }
            if let Some(existing) = legacy_map.get(&source) {
                if existing != &scope {
                    return Err(IrisError::Config(format!(
                        "legacy ingest source `{source}` has an ambiguous installation target"
                    )));
                }
            } else {
                legacy_map.insert(source, scope);
            }
        }

        Ok(Self {
            registrations: declared,
            legacy: legacy_map,
        })
    }

    /// Trusted registration identifier for an exact declared scope.
    #[must_use]
    pub fn registration_id(&self, scope: &IngestScope) -> Option<&str> {
        self.registrations.get(scope).map(String::as_str)
    }

    /// Look up one declared scope by its source/installation pair.
    #[must_use]
    pub fn declared_scope(&self, source: &str, installation_id: &str) -> Option<&IngestScope> {
        self.registrations
            .keys()
            .find(|scope| scope.source == source && scope.installation_id == installation_id)
    }

    /// Legacy source-to-installation mapping used only to migrate v0 state.
    #[must_use]
    pub fn legacy_scope(&self, source: &str) -> Option<&IngestScope> {
        self.legacy.get(source)
    }

    /// Whether no scope is declared.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.registrations.is_empty()
    }

    /// Number of declared scopes.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.registrations.len()
    }
}

/// Deterministic contact identity for one installation-global actor.
#[must_use]
pub fn ingested_contact_id(scope: &IngestScope, actor_id: &str) -> Uuid {
    identity_uuid(&[
        "iris.ingested-inbox/v1",
        "contact",
        &scope.source,
        &scope.installation_id,
        actor_id,
    ])
}

/// Deterministic thread identity for one installation/session pair.
#[must_use]
pub fn ingested_thread_id(scope: &IngestScope, session_id: &str) -> Uuid {
    identity_uuid(&[
        "iris.ingested-inbox/v1",
        "thread",
        &scope.source,
        &scope.installation_id,
        session_id,
    ])
}

/// Deterministic message identity for one installation/session/occurrence.
#[must_use]
pub fn ingested_message_id(scope: &IngestScope, session_id: &str, occurrence_id: &str) -> Uuid {
    identity_uuid(&[
        "iris.ingested-inbox/v1",
        "message",
        &scope.source,
        &scope.installation_id,
        session_id,
        occurrence_id,
    ])
}

/// Deterministic embedded anonymous-sender identity for one occurrence.
#[must_use]
pub fn ingested_anonymous_sender_id(
    scope: &IngestScope,
    session_id: &str,
    occurrence_id: &str,
) -> Uuid {
    identity_uuid(&[
        "iris.ingested-inbox/v1",
        "anonymous-sender",
        &scope.source,
        &scope.installation_id,
        session_id,
        occurrence_id,
    ])
}

/// Deterministic publication identity for one accepted transaction.
#[must_use]
pub fn ingested_commit_id(scope: &IngestScope, replay_key: &str, canonical_hash: &str) -> Uuid {
    identity_uuid(&[
        "iris.ingested-inbox/v1",
        "ingested-commit",
        &scope.source,
        &scope.installation_id,
        replay_key,
        canonical_hash,
    ])
}

/// Opaque v1 source identifier for an ingested contact record.
#[must_use]
pub fn ingested_contact_source_id(scope: &IngestScope, actor_id: &str) -> String {
    record_source_id(
        "contact",
        &[&scope.source, &scope.installation_id, actor_id],
    )
}

/// Opaque v1 source identifier for an ingested thread record.
#[must_use]
pub fn ingested_thread_source_id(scope: &IngestScope, session_id: &str) -> String {
    record_source_id(
        "thread",
        &[&scope.source, &scope.installation_id, session_id],
    )
}

/// Opaque v1 source identifier for an ingested message record.
#[must_use]
pub fn ingested_message_source_id(
    scope: &IngestScope,
    session_id: &str,
    occurrence_id: &str,
) -> String {
    record_source_id(
        "message",
        &[
            &scope.source,
            &scope.installation_id,
            session_id,
            occurrence_id,
        ],
    )
}

/// Build a v1 normalized contact for one installation-global actor.
///
/// The root metadata carries the negotiated `schema_version: 1` contract
/// fields. `extra_metadata` may add source-owned fields but cannot override a
/// reserved root field.
///
/// # Errors
/// Returns [`IrisError::Config`] when `actor_id` is blank.
pub fn ingested_contact(
    scope: &IngestScope,
    actor_id: &str,
    display_name: Option<String>,
    avatar_url: Option<String>,
    extra_metadata: Value,
) -> Result<Contact> {
    require_nonblank("actor_id", actor_id)?;
    Ok(Contact {
        id: ingested_contact_id(scope, actor_id),
        source: scope.source.clone(),
        provider_instance: Some(scope.provider_instance()),
        source_id: ingested_contact_source_id(scope, actor_id),
        display_name,
        avatar_url,
        metadata: scope_metadata(
            scope,
            &[("actor_id", Value::String(actor_id.to_owned()))],
            extra_metadata,
        ),
    })
}

/// Build the deterministic embedded anonymous sender for one occurrence.
///
/// The contact exists only inside its message: it has no display identity and
/// its metadata marks `anonymous_sender: true`.
///
/// # Errors
/// Returns [`IrisError::Config`] when an identifier is blank.
pub fn ingested_anonymous_sender(
    scope: &IngestScope,
    session_id: &str,
    occurrence_id: &str,
) -> Result<Contact> {
    require_nonblank("session_id", session_id)?;
    require_nonblank("occurrence_id", occurrence_id)?;
    Ok(Contact {
        id: ingested_anonymous_sender_id(scope, session_id, occurrence_id),
        source: scope.source.clone(),
        provider_instance: Some(scope.provider_instance()),
        source_id: record_source_id(
            "anonymous-sender",
            &[
                &scope.source,
                &scope.installation_id,
                session_id,
                occurrence_id,
            ],
        ),
        display_name: None,
        avatar_url: None,
        metadata: scope_metadata(
            scope,
            &[
                ("session_id", Value::String(session_id.to_owned())),
                ("occurrence_id", Value::String(occurrence_id.to_owned())),
                ("anonymous_sender", Value::Bool(true)),
            ],
            Value::Null,
        ),
    })
}

/// Build a v1 normalized thread for one installation/session pair.
///
/// # Errors
/// Returns [`IrisError::Config`] when `session_id` is blank.
pub fn ingested_thread(
    scope: &IngestScope,
    session_id: &str,
    title: Option<String>,
    participants: Vec<Contact>,
    last_message_at: DateTime<Utc>,
    extra_metadata: Value,
) -> Result<Thread> {
    require_nonblank("session_id", session_id)?;
    Ok(Thread {
        id: ingested_thread_id(scope, session_id),
        source: scope.source.clone(),
        provider_instance: Some(scope.provider_instance()),
        source_id: ingested_thread_source_id(scope, session_id),
        title,
        participants,
        last_message_at,
        unread_count: None,
        metadata: scope_metadata(
            scope,
            &[("session_id", Value::String(session_id.to_owned()))],
            extra_metadata,
        ),
    })
}

/// Build a v1 normalized message for one installation/session/occurrence.
///
/// The thread relation is derived from the scope and session, never accepted
/// from a caller. The sender contact is expected to be a v1 ingested contact
/// or the embedded anonymous sender.
///
/// # Errors
/// Returns [`IrisError::Config`] when an identifier is blank.
#[allow(clippy::too_many_arguments)]
pub fn ingested_message(
    scope: &IngestScope,
    session_id: &str,
    occurrence_id: &str,
    sender: Contact,
    kind: MessageKind,
    body: String,
    attachments: Vec<Attachment>,
    timestamp: DateTime<Utc>,
    is_outbound: bool,
    extra_metadata: Value,
) -> Result<Message> {
    require_nonblank("session_id", session_id)?;
    require_nonblank("occurrence_id", occurrence_id)?;
    Ok(Message {
        id: ingested_message_id(scope, session_id, occurrence_id),
        thread_id: ingested_thread_id(scope, session_id),
        source: scope.source.clone(),
        source_id: ingested_message_source_id(scope, session_id, occurrence_id),
        sender,
        kind,
        body,
        attachments,
        timestamp,
        is_outbound,
        metadata: scope_metadata(
            scope,
            &[
                ("session_id", Value::String(session_id.to_owned())),
                ("occurrence_id", Value::String(occurrence_id.to_owned())),
                (
                    "direction",
                    Value::String(if is_outbound { "outbound" } else { "inbound" }.to_owned()),
                ),
            ],
            extra_metadata,
        ),
    })
}

/// Verify a submitted contact against the accepted installation scope.
///
/// # Errors
/// Returns [`IrisError::Config`] when the record is not the exact v1 canonical
/// contact for this scope.
pub fn verify_ingested_contact(scope: &IngestScope, contact: &Contact) -> Result<()> {
    let metadata = require_v1_metadata(&contact.metadata, "contact")?;
    let actor_id = require_metadata_str(metadata, "actor_id", "contact")?;
    if contact.source != scope.source {
        return Err(scope_mismatch("contact source"));
    }
    if contact.id != ingested_contact_id(scope, actor_id)
        || contact.source_id != ingested_contact_source_id(scope, actor_id)
        || contact.provider_instance.as_deref() != Some(scope.provider_instance().as_str())
    {
        return Err(scope_mismatch("contact identity"));
    }
    Ok(())
}

/// Verify a submitted thread against the accepted installation scope.
///
/// # Errors
/// Returns [`IrisError::Config`] when the record is not the exact v1 canonical
/// thread for this scope.
pub fn verify_ingested_thread(scope: &IngestScope, thread: &Thread) -> Result<()> {
    let metadata = require_v1_metadata(&thread.metadata, "thread")?;
    let session_id = require_metadata_str(metadata, "session_id", "thread")?;
    if thread.source != scope.source {
        return Err(scope_mismatch("thread source"));
    }
    if thread.id != ingested_thread_id(scope, session_id)
        || thread.source_id != ingested_thread_source_id(scope, session_id)
        || thread.provider_instance.as_deref() != Some(scope.provider_instance().as_str())
    {
        return Err(scope_mismatch("thread identity"));
    }
    Ok(())
}

/// Verify a submitted message against the accepted installation scope.
///
/// # Errors
/// Returns [`IrisError::Config`] when the message, its derived thread relation,
/// or its sender identity is not the exact v1 canonical value for this scope.
pub fn verify_ingested_message(scope: &IngestScope, message: &Message) -> Result<()> {
    let metadata = require_v1_metadata(&message.metadata, "message")?;
    let session_id = require_metadata_str(metadata, "session_id", "message")?;
    let occurrence_id = require_metadata_str(metadata, "occurrence_id", "message")?;
    if message.source != scope.source {
        return Err(scope_mismatch("message source"));
    }
    if message.id != ingested_message_id(scope, session_id, occurrence_id)
        || message.thread_id != ingested_thread_id(scope, session_id)
        || message.source_id != ingested_message_source_id(scope, session_id, occurrence_id)
    {
        return Err(scope_mismatch("message identity"));
    }
    let sender_metadata = require_v1_metadata(&message.sender.metadata, "message sender")?;
    if message.sender.source != scope.source
        || message.sender.provider_instance.as_deref() != Some(scope.provider_instance().as_str())
    {
        return Err(scope_mismatch("message sender source"));
    }
    if sender_metadata
        .get("anonymous_sender")
        .and_then(Value::as_bool)
        == Some(true)
    {
        if message.sender.id != ingested_anonymous_sender_id(scope, session_id, occurrence_id) {
            return Err(scope_mismatch("anonymous sender identity"));
        }
    } else {
        let actor_id = require_metadata_str(sender_metadata, "actor_id", "message sender")?;
        if message.sender.id != ingested_contact_id(scope, actor_id)
            || message.sender.source_id != ingested_contact_source_id(scope, actor_id)
        {
            return Err(scope_mismatch("message sender identity"));
        }
    }
    Ok(())
}

/// Derive and validate the canonical archive target thread for a session.
///
/// # Errors
/// Returns [`IrisError::Config`] when `session_id` is blank.
pub fn archive_thread_id(scope: &IngestScope, session_id: &str) -> Result<Uuid> {
    require_nonblank("session_id", session_id)?;
    Ok(ingested_thread_id(scope, session_id))
}

/// One normalized write performed by an ingest batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngestMutation {
    /// Insert or replace a contact by its stable Iris ID.
    UpsertContact(Contact),
    /// Insert or replace a thread by its stable Iris ID.
    UpsertThread(Thread),
    /// Mark an installation-scoped source thread archived without deleting its
    /// history. The target is the raw source `session_id`; storage derives the
    /// canonical thread identity from the accepted scope.
    ArchiveThread {
        /// Source namespace of the archived thread.
        source: String,
        /// Source-installation identifier.
        installation_id: String,
        /// Raw source conversation/session identifier.
        session_id: String,
    },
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
    ArchiveThread {
        source: String,
        installation_id: String,
        #[serde(alias = "source_id")]
        session_id: String,
    },
    AppendMessage {
        message: Message,
    },
}

impl Serialize for IngestMutation {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let wire = match self {
            Self::UpsertContact(contact) => IngestMutationWire::UpsertContact(contact.clone()),
            Self::UpsertThread(thread) => IngestMutationWire::UpsertThread(thread.clone()),
            Self::ArchiveThread {
                source,
                installation_id,
                session_id,
            } => IngestMutationWire::ArchiveThread {
                source: source.clone(),
                installation_id: installation_id.clone(),
                session_id: session_id.clone(),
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
            IngestMutationWire::ArchiveThread {
                source,
                installation_id,
                session_id,
            } => Self::ArchiveThread {
                source,
                installation_id,
                session_id,
            },
            IngestMutationWire::AppendMessage { message } => Self::AppendMessage(message),
        })
    }
}

/// A source cursor committed only when the complete batch commits.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IngestCursor {
    /// Source namespace which owns this cursor.
    pub source: String,
    /// Source-installation identifier which owns this cursor.
    pub installation_id: String,
    /// Opaque, source-defined cursor value.
    pub value: String,
}

impl IngestCursor {
    /// The exact installation scope this cursor is committed for.
    #[must_use]
    pub fn scope(&self) -> IngestScope {
        IngestScope {
            source: self.source.clone(),
            installation_id: self.installation_id.clone(),
        }
    }
}

/// A fully normalized, installation-scoped batch ready for durable ingestion.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct IngestBatch {
    /// Source namespace, for example `herdr`.
    pub source: String,
    /// Stable source-installation identifier.
    pub installation_id: String,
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
    /// The exact installation scope this batch is addressed to.
    #[must_use]
    pub fn scope(&self) -> IngestScope {
        IngestScope {
            source: self.source.clone(),
            installation_id: self.installation_id.clone(),
        }
    }

    /// Validate the batch's own scope fields before any store access.
    ///
    /// # Errors
    /// Returns [`IrisError::Config`] when the source, installation, replay key
    /// or cursor scope is blank or mismatched.
    pub fn validate_scope(&self) -> Result<()> {
        let scope = self.scope();
        scope.validate()?;
        if self.replay_key.trim().is_empty() {
            return Err(IrisError::Config(
                "ingest source and replay key must be non-empty".into(),
            ));
        }
        if let Some(cursor) = &self.cursor
            && (cursor.source != self.source || cursor.installation_id != self.installation_id)
        {
            return Err(IrisError::Config(
                "ingest cursor scope must match batch scope".into(),
            ));
        }
        for mutation in &self.mutations {
            match mutation {
                IngestMutation::ArchiveThread {
                    source,
                    installation_id,
                    ..
                } => {
                    if source != &self.source || installation_id != &self.installation_id {
                        return Err(IrisError::Config(
                            "archive mutation scope must match batch scope".into(),
                        ));
                    }
                }
                IngestMutation::UpsertContact(contact) => {
                    verify_ingested_contact(&scope, contact)?;
                }
                IngestMutation::UpsertThread(thread) => {
                    verify_ingested_thread(&scope, thread)?;
                }
                IngestMutation::AppendMessage(message) => {
                    verify_ingested_message(&scope, message)?;
                }
            }
        }
        Ok(())
    }

    /// Returns the deterministic, order-sensitive SHA-256 identity for this batch.
    ///
    /// The digest deliberately excludes `replay_key`: a caller reusing a key
    /// with different content must be detected as a replay conflict.
    pub fn canonical_hash(&self) -> Result<String> {
        let payload = CanonicalBatch {
            source: &self.source,
            installation_id: &self.installation_id,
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
    installation_id: &'a str,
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
    /// Source-installation identifier of the archived thread.
    #[serde(default)]
    pub installation_id: String,
    /// Raw source conversation/session identifier.
    #[serde(alias = "source_id")]
    pub session_id: String,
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
    /// Source-installation identifier that owns the transaction.
    #[serde(default)]
    pub installation_id: String,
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
    /// The v1 tuple is length-prefixed, so delimiters inside a source,
    /// installation or replay key cannot alias another transaction.
    #[must_use]
    pub fn id(&self) -> Uuid {
        ingested_commit_id(
            &IngestScope {
                source: self.source.clone(),
                installation_id: self.installation_id.clone(),
            },
            &self.replay_key,
            &self.canonical_hash,
        )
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

fn identity_uuid(parts: &[&str]) -> Uuid {
    Uuid::new_v5(&INGESTED_INBOX_V1_NAMESPACE, &canonical_tuple(parts))
}

fn record_source_id(kind: &str, parts: &[&str]) -> String {
    let mut tuple_parts = vec!["iris.ingested-inbox/v1", kind];
    tuple_parts.extend_from_slice(parts);
    format!(
        "ingest/v1/{kind}/{}",
        URL_SAFE_NO_PAD.encode(canonical_tuple(&tuple_parts))
    )
}

fn scope_metadata(scope: &IngestScope, fields: &[(&str, Value)], extra: Value) -> Value {
    let mut object = match extra {
        Value::Object(object) => object,
        _ => Map::new(),
    };
    object.insert("schema_version".to_owned(), Value::from(1));
    object.insert("source".to_owned(), Value::String(scope.source.clone()));
    object.insert(
        "installation_id".to_owned(),
        Value::String(scope.installation_id.clone()),
    );
    for (key, value) in fields {
        object.insert((*key).to_owned(), value.clone());
    }
    Value::Object(object)
}

fn require_v1_metadata<'a>(metadata: &'a Value, kind: &str) -> Result<&'a Map<String, Value>> {
    let object = metadata
        .as_object()
        .ok_or_else(|| scope_mismatch(format!("{kind} metadata is not a v1 object").as_str()))?;
    if object.get("schema_version").and_then(Value::as_u64) != Some(1) {
        return Err(IrisError::Config(format!(
            "{kind} metadata must declare schema_version 1 for installation-scoped ingest"
        )));
    }
    Ok(object)
}

fn require_metadata_str<'a>(
    metadata: &'a Map<String, Value>,
    key: &str,
    kind: &str,
) -> Result<&'a str> {
    metadata
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            IrisError::Config(format!(
                "{kind} metadata must carry a non-empty `{key}` for installation-scoped ingest"
            ))
        })
}

fn scope_mismatch(what: &str) -> IrisError {
    IrisError::Config(format!(
        "{what} does not match the accepted installation scope"
    ))
}

fn require_nonblank(field: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(IrisError::Config(format!(
            "ingested {field} must be non-empty"
        )));
    }
    Ok(())
}

/// Durable all-or-nothing normalized-object ingestion.
// Trait methods return `Result`, which is already `#[must_use]`; suppress the
// redundant-attribute lint that rust 1.99's clippy raises on async traits.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait IngestStore: IngestedInboxReader + OutboundCaptureWriter {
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

    /// Return the trusted registration identifier bound to this exact scope.
    ///
    /// Entry points call this before `apply_batch` so a missing or undeclared
    /// scope is rejected before replay lookup or any write. A store without a
    /// trusted registry fails closed.
    ///
    /// # Errors
    /// Returns [`IrisError::Config`] when the scope is not declared.
    fn scope_registration(&self, _scope: &IngestScope) -> Result<String> {
        Err(IrisError::Config(
            "ingest store does not expose a trusted scope registry".into(),
        ))
    }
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

    fn scope() -> IngestScope {
        IngestScope::new("herdr", "installation-a").unwrap()
    }

    fn batch(mutations: Vec<IngestMutation>) -> IngestBatch {
        IngestBatch {
            source: "herdr".into(),
            installation_id: "installation-a".into(),
            replay_key: "event-1".into(),
            mutations,
            cursor: Some(IngestCursor {
                source: "herdr".into(),
                installation_id: "installation-a".into(),
                value: "42".into(),
            }),
            audit: Some(AuditEvent {
                action: crate::AuditAction::Normalize,
                provider: "herdr".into(),
                source_id: Some("event-1".into()),
                timestamp: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
                metadata: json!({"nested": {"z": 2, "a": 1}}),
                caller: None,
            }),
        }
    }

    #[test]
    fn scope_identity_is_deterministic_and_collision_isolated() {
        let first = IngestScope::new("a", "b:c").unwrap();
        let second = IngestScope::new("a:b", "c").unwrap();
        assert_ne!(first.provider_instance(), second.provider_instance());
        assert_ne!(
            ingested_contact_id(&first, "actor"),
            ingested_contact_id(&second, "actor")
        );
        assert_ne!(
            ingested_thread_id(&first, "session"),
            ingested_thread_id(&second, "session")
        );
        assert_ne!(
            ingested_message_id(&first, "session", "occurrence"),
            ingested_message_id(&second, "session", "occurrence")
        );
    }

    #[test]
    fn message_identity_includes_session_and_occurrence() {
        let scope = scope();
        assert_ne!(
            ingested_message_id(&scope, "session-a", "same"),
            ingested_message_id(&scope, "session-b", "same")
        );
        assert_ne!(
            ingested_message_id(&scope, "session-a", "one"),
            ingested_message_id(&scope, "session-a", "two")
        );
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
    fn canonical_hash_binds_installation_identity() {
        let first = batch(vec![]);
        let mut second = batch(vec![]);
        second.installation_id = "installation-b".into();
        second.cursor.as_mut().unwrap().installation_id = "installation-b".into();
        assert_ne!(
            first.canonical_hash().unwrap(),
            second.canonical_hash().unwrap()
        );
    }

    #[test]
    fn append_message_wire_roundtrip_keeps_mutation_and_message_kinds_distinct() {
        let contact = ingested_contact(&scope(), "actor", None, None, json!({})).unwrap();
        let message = ingested_message(
            &scope(),
            "session",
            "occurrence",
            contact,
            MessageKind::Text,
            "body".into(),
            vec![],
            Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
            false,
            json!({}),
        )
        .unwrap();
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
    fn archive_mutation_wire_keeps_scope_and_accepts_legacy_field_name() {
        let mutation = IngestMutation::ArchiveThread {
            source: "herdr".into(),
            installation_id: "installation-a".into(),
            session_id: "session".into(),
        };
        let value = serde_json::to_value(&mutation).unwrap();
        assert_eq!(value["kind"], "archive_thread");
        assert_eq!(value["session_id"], "session");
        assert_eq!(value["installation_id"], "installation-a");
        let legacy = json!({
            "kind": "archive_thread",
            "source": "herdr",
            "installation_id": "installation-a",
            "source_id": "session"
        });
        assert!(matches!(
            serde_json::from_value::<IngestMutation>(legacy).unwrap(),
            IngestMutation::ArchiveThread { session_id, .. } if session_id == "session"
        ));
    }

    #[test]
    fn v1_constructors_and_verifiers_agree() {
        let scope = scope();
        let contact = ingested_contact(&scope, "actor-1", None, None, json!({"x": 1})).unwrap();
        verify_ingested_contact(&scope, &contact).unwrap();
        let thread =
            ingested_thread(&scope, "session-1", None, vec![], Utc::now(), json!({})).unwrap();
        verify_ingested_thread(&scope, &thread).unwrap();
        let message = ingested_message(
            &scope,
            "session-1",
            "occurrence-1",
            contact,
            MessageKind::Text,
            "hello".into(),
            vec![],
            Utc::now(),
            false,
            json!({}),
        )
        .unwrap();
        verify_ingested_message(&scope, &message).unwrap();
        assert_eq!(message.metadata["schema_version"], 1);
        assert_eq!(message.metadata["direction"], "inbound");
    }

    #[test]
    fn ingested_commit_identity_is_deterministic_and_delimiter_safe() {
        let commit = |source: &str, installation: &str, replay_key: &str| IngestedCommit {
            source: source.into(),
            installation_id: installation.into(),
            replay_key: replay_key.into(),
            canonical_hash: "hash".into(),
            commit_generation: 1,
            committed_at: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
            messages: vec![],
            contacts: vec![],
            threads: vec![],
            archives: vec![],
        };
        assert_eq!(commit("a", "i", "b:c").id(), commit("a", "i", "b:c").id());
        assert_ne!(commit("a", "i", "b:c").id(), commit("a:b", "i", "c").id());
        assert_ne!(
            commit("a", "i-1", "b:c").id(),
            commit("a", "i-2", "b:c").id()
        );
    }

    #[test]
    fn canonical_hash_preserves_mutation_order() {
        let archive = |session: &str| IngestMutation::ArchiveThread {
            source: "herdr".into(),
            installation_id: "installation-a".into(),
            session_id: session.into(),
        };
        let first = batch(vec![archive("one")]);
        let second = batch(vec![archive("one"), archive("two")]);
        assert_ne!(
            first.canonical_hash().unwrap(),
            second.canonical_hash().unwrap()
        );
    }
}
