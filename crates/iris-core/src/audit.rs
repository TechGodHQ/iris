//! Provider-agnostic, tamper-evident audit log domain contract.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Result;

/// An operation whose execution should be captured in the audit trail.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AuditAction {
    /// A provider normalized data returned by an upstream source.
    Normalize,
    /// A provider submitted an outbound message.
    Send,
    /// A provider fetched attachment bytes from an upstream source.
    FetchAttachment,
    /// The ingest boundary durably applied a normalized source batch.
    Ingest,
    /// An authorization gate refused a request.
    AuthorizationDenied,
    /// An operator minted one scoped service token.
    ///
    /// Recorded content-free: token id, principal, client, scopes, source grants
    /// and issuer, never the token secret or its digest.
    MintToken,
    /// An operator replaced one scoped service token's grants.
    UpdateTokenGrants,
    /// An operator revoked one token or every active token of a principal.
    RevokeToken,
}

/// How one audited action was authenticated.
///
/// The mode is the compatibility class the composed gate declared when it
/// admitted the request; it is recorded beside the non-secret identity values
/// so an operator can tell a scoped service token apart from the static
/// deployment bearer, a local CLI/stdio invocation and background work.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AuditAuthMode {
    /// An authenticated HTTP or Streamable-HTTP MCP request under a scoped
    /// service token.
    ScopedToken,
    /// An authenticated HTTP request under the deployment-wide static bearer.
    StaticBearer,
    /// A local CLI or stdio MCP invocation with local-process authority.
    Local,
    /// Background work that has no request caller.
    System,
    /// A denied request whose caller was not established.
    Unattributed,
}

/// The non-secret identity behind one audited action.
///
/// The token id, principal id and client id are opaque identifiers. This type
/// never carries the token secret, its digest, the token label or any request
/// content, so it is safe to persist in the tamper-evident trail.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuditCaller {
    /// The authentication mode that admitted the action.
    pub auth_mode: AuditAuthMode,
    /// The token instance identifier, when the caller held a scoped token.
    #[serde(default)]
    pub token_id: Option<String>,
    /// The stable principal subject, when known.
    #[serde(default)]
    pub principal_id: Option<String>,
    /// The registered client identity, when known.
    #[serde(default)]
    pub client_id: Option<String>,
}

impl AuditCaller {
    /// A local CLI or stdio MCP invocation.
    #[must_use]
    pub const fn local() -> Self {
        Self {
            auth_mode: AuditAuthMode::Local,
            token_id: None,
            principal_id: None,
            client_id: None,
        }
    }

    /// Background work with no request caller.
    #[must_use]
    pub const fn system() -> Self {
        Self {
            auth_mode: AuditAuthMode::System,
            token_id: None,
            principal_id: None,
            client_id: None,
        }
    }

    /// A denied request whose caller was not established.
    #[must_use]
    pub const fn unattributed() -> Self {
        Self {
            auth_mode: AuditAuthMode::Unattributed,
            token_id: None,
            principal_id: None,
            client_id: None,
        }
    }

    /// The deployment-wide static bearer, which carries no token identity.
    #[must_use]
    pub const fn static_bearer() -> Self {
        Self {
            auth_mode: AuditAuthMode::StaticBearer,
            token_id: None,
            principal_id: None,
            client_id: None,
        }
    }

    /// An authenticated scoped-token request; never the secret or digest.
    #[must_use]
    pub fn scoped(
        token_id: impl Into<String>,
        principal_id: impl Into<String>,
        client_id: impl Into<String>,
    ) -> Self {
        Self {
            auth_mode: AuditAuthMode::ScopedToken,
            token_id: Some(token_id.into()),
            principal_id: Some(principal_id.into()),
            client_id: Some(client_id.into()),
        }
    }
}

/// The data recorded by a provider operation before it is chained into the log.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuditEvent {
    /// The action performed.
    pub action: AuditAction,
    /// Provider that performed the action.
    pub provider: String,
    /// Provider-specific source identifier affected by the action, if any.
    pub source_id: Option<String>,
    /// Time at which the operation occurred.
    pub timestamp: DateTime<Utc>,
    /// Non-secret, provider-specific operation metadata.
    #[serde(default)]
    pub metadata: serde_json::Value,
    /// Non-secret caller identity, when one is known.
    ///
    /// Entries written before caller attribution have no such field; the
    /// canonical serialization omits it, so their stored hashes still verify.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<AuditCaller>,
}

/// An immutable audit event linked to its predecessor by SHA-256 hash.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuditEntry {
    /// Stable Iris ID for this event.
    pub id: Uuid,
    /// Event payload.
    pub event: AuditEvent,
    /// SHA-256 hash of the prior entry's canonical JSON, or `None` for genesis.
    pub prev_hash: Option<String>,
    /// SHA-256 hash of this entry's canonical JSON excluding `self_hash`.
    pub self_hash: String,
}

/// Criteria for selecting audit entries.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct AuditFilter {
    /// Include only events emitted by this provider.
    pub provider: Option<String>,
    /// Include only this operation type.
    pub action: Option<AuditAction>,
    /// Include entries at or after this timestamp.
    pub since: Option<DateTime<Utc>>,
    /// Include entries at or before this timestamp.
    pub until: Option<DateTime<Utc>>,
    /// Maximum number of entries returned, after chronological ordering.
    pub limit: Option<usize>,
    /// Include only this provider-specific source ID.
    pub source_id: Option<String>,
    /// Include only entries attributed to this stable principal id.
    pub principal_id: Option<String>,
    /// Include only entries attributed to this token instance id.
    pub token_id: Option<String>,
}

impl AuditFilter {
    /// Filter for the record-once key `(provider, source_id)`.
    ///
    /// Realtime ingress uses this to check whether a `(provider, update_id)`
    /// pair was already recorded before appending a new entry.
    #[must_use]
    pub fn for_record_once_key(provider: &str, source_id: &str) -> Self {
        Self {
            provider: Some(provider.to_string()),
            source_id: Some(source_id.to_string()),
            action: None,
            since: None,
            until: None,
            limit: None,
            principal_id: None,
            token_id: None,
        }
    }
}

/// Outcome of an atomic record-once append.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordOutcome {
    /// No prior entry existed for the key; a new entry was appended.
    Inserted,
    /// An entry with the same key already exists; nothing was appended.
    AlreadyRecorded,
}

/// Append-only, provider-agnostic audit storage.
// Trait methods return `Result`, which is already `#[must_use]`; suppress the
// redundant-attribute lint that rust 1.99's clippy raises on async traits.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait AuditLog: std::fmt::Debug + Send + Sync {
    /// Append an event and return its hash-linked entry.
    async fn record(&self, event: AuditEvent) -> Result<AuditEntry>;

    /// Return matching entries in chronological insertion order.
    async fn query(&self, filter: &AuditFilter) -> Result<Vec<AuditEntry>>;

    /// Recompute the chain and return whether every entry is intact.
    async fn verify_chain(&self) -> Result<bool>;

    /// Atomically append `event` only when no entry with the same
    /// `(provider, source_id)` key exists yet, and report which happened.
    ///
    /// Uniqueness MUST be enforced inside the audit backend under the same
    /// serialization that guards `record`, so concurrent writers (including
    /// separate processes sharing an audit root) cannot both observe "no
    /// prior entry" and double-append. Backends without a natural key
    /// structure must still guarantee key-atomicity.
    async fn record_once(
        &self,
        provider: &str,
        source_id: &str,
        event: AuditEvent,
    ) -> Result<RecordOutcome>;
}
