//! Durable scoped-token authority: the persisted record shape and the store trait.
//!
//! [`crate::scoped_token`] owns the zero-I/O credential model and the pure
//! decision helpers. This module owns the *durable* half: the record shape the
//! reviewed design requires on disk (including the display label, creation
//! provenance and audit correlation id that an in-memory record does not need)
//! and the trait a durable backend implements.
//!
//! No I/O happens here. `iris-core` carries no database dependency; the trait
//! object is implemented outside core (`iris-storage` for the local SQLite
//! authority). The rules this module encodes — and every implementation must
//! therefore preserve — are:
//!
//! * only the secret's SHA-256 digest is ever persisted, never the secret;
//! * revocation is terminal, so no write path can un-revoke a record;
//! * the authority generation is authority-wide and monotonically increasing,
//!   and every record a write returns carries the generation that wrote it;
//! * a record read back from storage is only usable after the same pure checks
//!   the in-memory model applies, which is what makes a stale or half-written
//!   store fail closed instead of admitting a credential.

use std::fmt;

use thiserror::Error;
use uuid::Uuid;

use crate::scoped_token::{
    AuthenticatedContext, AuthorityGeneration, BearerCredential, ClientId, ClockSkew, ScopeSet,
    SourceGrantSet, TokenDigest, TokenError, TokenGrants, TokenId, TokenLifetime, TokenRecord,
    TokenRejection, TokenState, TokenSubject,
};
use crate::trusted_context::PrincipalId;

/// Schema identifier a durable authority store must report for these records.
///
/// A store reporting any other version is refused rather than upgraded in
/// place: an unknown layout must never be interpreted as the reviewed one.
pub const TOKEN_AUTHORITY_SCHEMA_VERSION: &str = "scoped-token-authority/v1";

/// One persisted authority record for a scoped service token.
///
/// The shape mirrors the design's proposed record: the digest is the only
/// representation of the secret, `label` is untrusted display text that is
/// never consulted for authorization, and `scopes`/`source_grants` are the
/// canonical sets [`crate::scoped_token`] defines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredTokenRecord {
    /// Stable token instance identifier, never the token secret.
    pub token_id: TokenId,
    /// SHA-256 digest of the secret; the only form the secret takes on disk.
    pub digest: TokenDigest,
    /// Principal the token was issued to.
    pub principal_id: PrincipalId,
    /// Registered client the token was issued to.
    pub client_id: ClientId,
    /// Operator-supplied display text. Never used for authorization.
    pub label: Option<String>,
    /// Canonical scope set.
    pub scopes: ScopeSet,
    /// Canonical source-grant set.
    pub source_grants: SourceGrantSet,
    /// Issue instant.
    pub issued_at_unix: u64,
    /// Expiry instant. Scoped tokens always carry one.
    pub expires_at_unix: u64,
    /// Revocation instant, recorded once and never cleared.
    pub revoked_at_unix: Option<u64>,
    /// Lifecycle state. Revocation is terminal.
    pub state: TokenState,
    /// Authority-wide generation that wrote this record.
    pub authority_generation: AuthorityGeneration,
    /// Issuer principal that created the record.
    pub created_by: PrincipalId,
    /// Audit correlation id linking this record to its mint audit event.
    pub audit_correlation_id: Uuid,
}

impl StoredTokenRecord {
    /// Whether this record has been revoked.
    #[must_use]
    pub const fn is_revoked(&self) -> bool {
        matches!(self.state, TokenState::Revoked)
    }

    /// Whether this record's lifetime has elapsed at `now_unix`.
    ///
    /// An expired record is retained, not deleted; this is only a comparison.
    #[must_use]
    pub const fn is_expired(&self, now_unix: u64) -> bool {
        now_unix >= self.expires_at_unix
    }

    /// Rebuild the checkable in-memory record for these persisted fields.
    ///
    /// A durable store persists only the digest, so a record can never be
    /// reconstructed through [`TokenRecord::new`] (that path needs the secret).
    /// The rebuilt record is subject to exactly the same pure checks, so a
    /// stored lifetime outside the reviewed bounds is a malformed record rather
    /// than a silently widened grant.
    pub fn token_record(&self) -> Result<TokenRecord, TokenAuthorityError> {
        let lifetime = TokenLifetime::new(self.issued_at_unix, Some(self.expires_at_unix))
            .map_err(|error: TokenError| TokenAuthorityError::MalformedRecord {
                reason: format!("stored lifetime is outside the reviewed bounds: {error}"),
            })?;
        Ok(TokenRecord::from_digest(
            self.token_id.clone(),
            self.digest,
            TokenSubject::new(self.principal_id.clone(), self.client_id.clone()),
            TokenGrants::new(self.scopes, self.source_grants.clone()),
            lifetime,
            self.authority_generation,
        )
        .with_state(self.state))
    }
}

/// One mint request against durable authority.
///
/// The caller supplies the secret once; the store digests it and persists only
/// the digest. `Debug` redacts the secret field.
#[derive(Clone, PartialEq, Eq)]
pub struct MintTokenRequest {
    /// Stable token instance identifier chosen by the issuer.
    pub token_id: TokenId,
    /// The presented secret, digested and discarded by the store.
    pub presented_secret: String,
    /// Principal and client the token is issued to.
    pub subject: TokenSubject,
    /// Operator-supplied display text.
    pub label: Option<String>,
    /// Canonical scopes and source grants.
    pub grants: TokenGrants,
    /// Issue instant.
    pub issued_at_unix: u64,
    /// Requested expiry instant. Required; omitted means rejected.
    pub expires_at_unix: Option<u64>,
    /// Issuer principal that creates the record.
    pub created_by: PrincipalId,
    /// Audit correlation id for the mint audit event.
    pub audit_correlation_id: Uuid,
}

impl MintTokenRequest {
    /// The digest of the requested secret; the only form the store persists.
    #[must_use]
    pub fn digest(&self) -> TokenDigest {
        TokenDigest::of_secret(&self.presented_secret)
    }

    /// The bounded lifetime this request asks for.
    pub fn lifetime(&self) -> Result<TokenLifetime, TokenAuthorityError> {
        TokenLifetime::new(self.issued_at_unix, self.expires_at_unix)
            .map_err(TokenAuthorityError::InvalidLifetime)
    }
}

impl fmt::Debug for MintTokenRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MintTokenRequest")
            .field("token_id", &self.token_id)
            .field("presented_secret", &"<redacted>")
            .field("subject", &self.subject)
            .field("label", &self.label)
            .field("grants", &self.grants)
            .field("issued_at_unix", &self.issued_at_unix)
            .field("expires_at_unix", &self.expires_at_unix)
            .field("created_by", &self.created_by)
            .field("audit_correlation_id", &self.audit_correlation_id)
            .finish()
    }
}

/// Outcome of revoking every active token of one principal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrincipalRevocation {
    /// Records revoked by this write, in token-id order.
    pub revoked: Vec<TokenId>,
    /// Authority generation the write committed at.
    pub authority_generation: AuthorityGeneration,
}

/// Failure of a durable authority store.
///
/// The variants separate "the authority could not answer" from "the authority
/// answered and refused", because the two demand different responses: a store
/// failure is the fail-closed unavailable path and is never an admission, while
/// a refusal is a normal negative decision.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TokenAuthorityError {
    /// The store could not be opened or written and the answer is unknown.
    #[error("token authority store is unavailable: {reason}")]
    Unavailable {
        /// Secret-free cause.
        reason: String,
    },
    /// The store answered, but its content cannot be trusted as an authority.
    #[error("token authority store is unreadable: {reason}")]
    Unreadable {
        /// Secret-free cause.
        reason: String,
    },
    /// The store reports a schema this build does not understand.
    #[error("token authority schema version {found:?} is not supported (required {required:?})")]
    UnsupportedSchemaVersion {
        /// Version found in the store.
        found: String,
        /// Version this build writes and reads.
        required: &'static str,
    },
    /// The durable generation is older than the configured floor.
    ///
    /// This is the restore guard: a store restored below the floor is refused
    /// instead of serving a token set that may predate a revocation.
    #[error(
        "token authority generation {store_generation:?} is below the configured floor {floor:?}"
    )]
    StaleGeneration {
        /// Generation read from the store.
        store_generation: AuthorityGeneration,
        /// Configured minimum.
        floor: AuthorityGeneration,
    },
    /// A record with this token id is already present.
    #[error("token record {token_id:?} already exists")]
    DuplicateToken {
        /// The conflicting token id.
        token_id: TokenId,
    },
    /// A record with this digest is already present.
    #[error("a token record with this digest already exists")]
    DuplicateDigest,
    /// No record carries this token id.
    #[error("token record {token_id:?} does not exist")]
    UnknownToken {
        /// The missing token id.
        token_id: TokenId,
    },
    /// The record is revoked and revocation is terminal.
    #[error("token record {token_id:?} is revoked; revocation is terminal")]
    RevokedToken {
        /// The revoked token id.
        token_id: TokenId,
    },
    /// A stored or requested value cannot be represented as a valid record.
    #[error("token authority record is malformed: {reason}")]
    MalformedRecord {
        /// Secret-free cause.
        reason: String,
    },
    /// The requested lifetime is outside the reviewed bounds.
    #[error("token lifetime is invalid: {0}")]
    InvalidLifetime(TokenError),
    /// A concurrent writer won the race for this write.
    #[error("token authority write conflicted with a concurrent writer")]
    Conflict,
}

impl TokenAuthorityError {
    /// Whether this failure means the authority could not answer.
    ///
    /// Callers must fail closed on this class and must never fall back to a
    /// static credential or an in-memory guess.
    #[must_use]
    pub const fn is_authority_failure(&self) -> bool {
        matches!(
            self,
            Self::Unavailable { .. }
                | Self::Unreadable { .. }
                | Self::UnsupportedSchemaVersion { .. }
                | Self::StaleGeneration { .. }
                | Self::Conflict
        )
    }
}

/// One admission decision against durable authority.
///
/// The split is the whole point of the fail-closed contract: an authority
/// failure can never produce an [`AuthenticatedContext`], so an unreachable or
/// stale store is a 503, never an allow.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AuthorityAdmissionError {
    /// The authority could not answer; fail closed.
    #[error("token authority unavailable: {0}")]
    Authority(#[from] TokenAuthorityError),
    /// The authority answered and refused the credential.
    #[error("token rejected: {0}")]
    Rejected(#[from] TokenRejection),
}

/// Durable authority for scoped service tokens.
///
/// Implementations persist [`StoredTokenRecord`]s and guarantee the four
/// properties the design requires: a write is durable before it returns, each
/// write raises the authority-wide generation monotonically, a read returns a
/// complete record, and the store is shared by every process that opens the same
/// configured authority.
///
/// The trait is synchronous because every reviewed backend is a local
/// transactional file; callers on an async runtime must move calls onto a
/// blocking task rather than wrapping blocking I/O in a future.
pub trait ScopedTokenAuthority: fmt::Debug + Send + Sync {
    /// Mint one record, raising the authority generation in the same transaction.
    fn mint(&self, request: MintTokenRequest) -> Result<StoredTokenRecord, TokenAuthorityError>;

    /// Replace one record's scopes and source grants in one transaction.
    fn update_grants(
        &self,
        token_id: &TokenId,
        grants: TokenGrants,
    ) -> Result<StoredTokenRecord, TokenAuthorityError>;

    /// Revoke one record. Revocation is terminal.
    fn revoke_token(
        &self,
        token_id: &TokenId,
        revoked_at_unix: u64,
    ) -> Result<StoredTokenRecord, TokenAuthorityError>;

    /// Revoke every currently active record of one principal in one transaction.
    fn revoke_principal(
        &self,
        principal_id: &PrincipalId,
        revoked_at_unix: u64,
    ) -> Result<PrincipalRevocation, TokenAuthorityError>;

    /// Read the complete record for one digest, if any.
    fn find_by_digest(
        &self,
        digest: TokenDigest,
    ) -> Result<Option<StoredTokenRecord>, TokenAuthorityError>;

    /// Read the complete record for one token id, if any.
    fn find(&self, token_id: &TokenId) -> Result<Option<StoredTokenRecord>, TokenAuthorityError>;

    /// Read every record the authority holds, oldest first.
    ///
    /// Ordering is `(issued_at_unix, token_id)` so an operator listing is stable
    /// across processes reading the same authority. A store that cannot answer
    /// fails as [`TokenAuthorityError`] — never as an empty list, because an
    /// empty listing must mean "no records", not "the authority was unreadable".
    fn list_records(&self) -> Result<Vec<StoredTokenRecord>, TokenAuthorityError>;

    /// The current durable authority generation.
    fn authority_generation(&self) -> Result<AuthorityGeneration, TokenAuthorityError>;

    /// Resolve one bearer credential against durable authority and admit it.
    ///
    /// A digest miss is an unknown-token rejection, and an authority failure is
    /// returned as [`AuthorityAdmissionError::Authority`] — never as an absent
    /// record that a caller could read as "no token configured, allow".
    fn admit(
        &self,
        credential: &BearerCredential,
        now_unix: u64,
        skew: ClockSkew,
        generation_floor: AuthorityGeneration,
    ) -> Result<AuthenticatedContext, AuthorityAdmissionError> {
        let stored = self
            .find_by_digest(credential.digest())?
            .ok_or(TokenRejection::UnknownToken)?;
        let record = stored.token_record()?;
        Ok(record.authenticate(credential, now_unix, skew, generation_floor)?)
    }
}
