//! Pure scoped service-token credential model and deterministic checks.
//!
//! This module owns the zero-I/O core of COD-493's scoped-token contract: typed
//! identity, scope and source-grant values, a digest-only token record, lifetime
//! bounds and the private authenticated context. The caller supplies every clock
//! value; no function here reads ambient time, environment, files, providers or
//! logs. Storage, HTTP composition and minting are separate implementation
//! slices.

use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::trusted_context::{IdentityError, MAX_IDENTITY_BYTES, PrincipalId};

/// Default scoped-token lifetime: 90 days.
pub const DEFAULT_TOKEN_LIFETIME_DAYS: u64 = 90;
/// Maximum scoped-token lifetime: 365 days.
pub const MAX_TOKEN_LIFETIME_DAYS: u64 = 365;
/// Seconds in one day.
pub const SECONDS_PER_DAY: u64 = 86_400;
/// Largest accepted `Authorization` header value in bytes.
pub const MAX_BEARER_HEADER_BYTES: usize = 4096;
/// Largest accepted clock skew applied to expiry and not-before checks.
pub const MAX_CLOCK_SKEW_SECONDS: u64 = 300;

macro_rules! opaque_identity {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(String);

        impl $name {
            /// Validate and wrap one opaque identity value.
            pub fn new(value: impl Into<String>) -> Result<Self, IdentityError> {
                let value = value.into();
                if value.is_empty() {
                    return Err(IdentityError::Empty);
                }
                if value.len() > MAX_IDENTITY_BYTES {
                    return Err(IdentityError::TooLong);
                }
                Ok(Self(value))
            }

            /// The opaque identity value.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}

opaque_identity!(
    TokenId,
    "Stable opaque token instance identifier, never the token secret."
);
opaque_identity!(
    ClientId,
    "Registered consumer identity a token was issued to."
);
opaque_identity!(
    SourceId,
    "Source or provider-instance identity a token may be granted."
);

/// One enumerated scope from the reviewed authorization matrix.
///
/// The eight variants are the complete scope universe. An unknown scope name is
/// an error, never silently dropped or widened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Scope {
    /// Read messages, threads and contacts.
    MessagesRead,
    /// Read attachment content.
    AttachmentsRead,
    /// Send messages.
    MessagesSend,
    /// Write normalized ingest batches.
    IngestWrite,
    /// Subscribe to realtime events.
    EventsRead,
    /// Query retained audit records.
    AuditRead,
    /// Read status and provider discovery.
    StatusRead,
    /// Administrative token lifecycle.
    Admin,
}

impl Scope {
    /// Every scope in declaration order.
    pub const ALL: [Self; 8] = [
        Self::MessagesRead,
        Self::AttachmentsRead,
        Self::MessagesSend,
        Self::IngestWrite,
        Self::EventsRead,
        Self::AuditRead,
        Self::StatusRead,
        Self::Admin,
    ];

    /// The exact wire name from the design matrix.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MessagesRead => "iris.messages.read",
            Self::AttachmentsRead => "iris.attachments.read",
            Self::MessagesSend => "iris.messages.send",
            Self::IngestWrite => "iris.ingest.write",
            Self::EventsRead => "iris.events.read",
            Self::AuditRead => "iris.audit.read",
            Self::StatusRead => "iris.status.read",
            Self::Admin => "iris.admin",
        }
    }

    /// Resolve one exact scope name.
    pub fn from_name(name: &str) -> Result<Self, ScopeParseError> {
        match name {
            "iris.messages.read" => Ok(Self::MessagesRead),
            "iris.attachments.read" => Ok(Self::AttachmentsRead),
            "iris.messages.send" => Ok(Self::MessagesSend),
            "iris.ingest.write" => Ok(Self::IngestWrite),
            "iris.events.read" => Ok(Self::EventsRead),
            "iris.audit.read" => Ok(Self::AuditRead),
            "iris.status.read" => Ok(Self::StatusRead),
            "iris.admin" => Ok(Self::Admin),
            _ => Err(ScopeParseError::Unknown),
        }
    }
}

impl FromStr for Scope {
    type Err = ScopeParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::from_name(value)
    }
}

/// Rejection for a scope name outside the eight-scope matrix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ScopeParseError {
    /// The name is not one of the eight reviewed scopes.
    #[error("unknown scope name")]
    Unknown,
}

/// Canonical set of scopes backed by one bit per [`Scope`].
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ScopeSet(u16);

impl ScopeSet {
    /// An empty scope set.
    #[must_use]
    pub const fn empty() -> Self {
        Self(0)
    }

    /// Build a set from the given scopes.
    #[must_use]
    pub fn from_scopes(scopes: impl IntoIterator<Item = Scope>) -> Self {
        let mut bits = 0u16;
        for scope in scopes {
            bits |= Self::bit(scope);
        }
        Self(bits)
    }

    /// Parse a complete set of exact scope names.
    ///
    /// Any unknown name rejects the whole set; a valid prefix is never kept.
    pub fn try_from_names<'a>(
        names: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self, ScopeParseError> {
        let mut bits = 0u16;
        for name in names {
            bits |= Self::bit(Scope::from_name(name)?);
        }
        Ok(Self(bits))
    }

    /// Whether this set contains `scope`.
    #[must_use]
    pub const fn contains(self, scope: Scope) -> bool {
        self.0 & Self::bit(scope) != 0
    }

    /// Whether this set contains no scope.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Number of scopes in this set.
    #[must_use]
    pub const fn len(self) -> u32 {
        self.0.count_ones()
    }

    const fn bit(scope: Scope) -> u16 {
        1 << (scope as u16)
    }
}

impl fmt::Debug for ScopeSet {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_set()
            .entries(
                Scope::ALL
                    .iter()
                    .copied()
                    .filter(|scope| self.contains(*scope)),
            )
            .finish()
    }
}

/// Explicit source grants: all sources, a non-empty set, or none.
///
/// An empty explicit set normalizes to [`SourceGrantSet::None`], so an empty
/// set never means "all".
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum SourceGrantSet {
    /// No source is granted.
    #[default]
    None,
    /// Every source is granted.
    All,
    /// Exactly the listed sources are granted.
    Explicit(BTreeSet<SourceId>),
}

impl SourceGrantSet {
    /// Grant every source.
    #[must_use]
    pub const fn all() -> Self {
        Self::All
    }

    /// Grant no source.
    #[must_use]
    pub const fn none() -> Self {
        Self::None
    }

    /// Grant exactly the given sources; an empty iterator means none.
    #[must_use]
    pub fn explicit(sources: impl IntoIterator<Item = SourceId>) -> Self {
        let sources: BTreeSet<SourceId> = sources.into_iter().collect();
        if sources.is_empty() {
            Self::None
        } else {
            Self::Explicit(sources)
        }
    }

    /// Whether `source` is within this grant set.
    #[must_use]
    pub fn allows(&self, source: &SourceId) -> bool {
        match self {
            Self::None => false,
            Self::All => true,
            Self::Explicit(sources) => sources.contains(source),
        }
    }

    /// Whether this grant set grants no source.
    ///
    /// An explicitly constructed empty set is treated as none even before it
    /// passes through [`SourceGrantSet::explicit`].
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        match self {
            Self::None => true,
            Self::All => false,
            Self::Explicit(sources) => sources.is_empty(),
        }
    }
}

/// Monotonic authority generation used to detect stale authority state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AuthorityGeneration(u64);

impl AuthorityGeneration {
    /// Wrap one authority generation value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// The opaque generation value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Whether this generation is at or above `floor`.
    #[must_use]
    pub const fn meets_floor(self, floor: Self) -> bool {
        self.0 >= floor.0
    }
}

/// Lifecycle state of one token record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TokenState {
    /// The token may be admitted while its lifetime is current.
    #[default]
    Active,
    /// The token is revoked and never admitted again.
    Revoked,
}

impl TokenState {
    /// The frozen lowercase state name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Revoked => "revoked",
        }
    }
}

/// How a request authenticated before its handler ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthMode {
    /// The legacy deployment-wide static bearer.
    StaticBearer,
    /// A scoped service token resolved from authoritative state.
    ScopedToken,
    /// Explicit local-process execution with no remote token.
    LocalProcess,
}

/// Construction or configuration error for token lifetimes and clock skew.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum TokenError {
    /// A scoped token must carry an expiry.
    #[error("token expiry is required")]
    MissingExpiry,
    /// The requested lifetime exceeds the 365-day maximum.
    #[error("token lifetime exceeds the 365-day maximum")]
    LifetimeTooLong,
    /// The expiry does not follow the issue time.
    #[error("token expiry must follow the issue time")]
    InvalidLifetime,
    /// The caller-supplied clock skew exceeds the bounded maximum.
    #[error("clock skew exceeds the 300-second maximum")]
    InvalidClockSkew,
}

/// Secret-free rejection for one bearer credential or authorization check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum TokenRejection {
    /// No `Authorization` header was presented.
    #[error("authorization required")]
    MissingCredential,
    /// The header was duplicated and cannot be resolved positionally.
    #[error("duplicate authorization header")]
    DuplicateCredential,
    /// The header was not a single well-formed bearer value.
    #[error("malformed authorization header")]
    MalformedCredential,
    /// The header or token exceeded the size bound.
    #[error("authorization header exceeds the size limit")]
    CredentialTooLong,
    /// The presented secret matches no token record.
    #[error("unknown token")]
    UnknownToken,
    /// The token record is revoked.
    #[error("token is revoked")]
    Revoked,
    /// The token record is expired.
    #[error("token is expired")]
    Expired,
    /// The token record is not yet valid.
    #[error("token is not yet valid")]
    NotYetValid,
    /// The authority is below the configured generation floor.
    #[error("authority generation is stale")]
    StaleGeneration,
    /// The token does not hold the requested operation scope.
    #[error("insufficient scope")]
    InsufficientScope,
    /// The token does not hold the requested source grant.
    #[error("source is not granted")]
    SourceNotGranted,
}

impl TokenRejection {
    /// Stable surface code for a future server mapping.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::MissingCredential
            | Self::DuplicateCredential
            | Self::MalformedCredential
            | Self::CredentialTooLong
            | Self::UnknownToken
            | Self::Revoked
            | Self::Expired
            | Self::NotYetValid => "invalid_token",
            Self::StaleGeneration => "authority_generation_stale",
            Self::InsufficientScope => "insufficient_scope",
            Self::SourceNotGranted => "resource_not_granted",
        }
    }
}

/// SHA-256 digest of one token secret.
///
/// The raw secret is never stored or rendered. Equality is folded over all 32
/// bytes without an early exit so a comparison does not depend on the first
/// differing byte.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct TokenDigest([u8; 32]);

impl TokenDigest {
    /// Compute the digest of one presented secret.
    #[must_use]
    pub fn of_secret(secret: &str) -> Self {
        let digest: [u8; 32] = Sha256::digest(secret.as_bytes()).into();
        Self(digest)
    }

    /// Wrap a precomputed digest.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// The lowercase hex form a durable store persists.
    ///
    /// This renders the digest, never the secret: a digest is not a credential
    /// and cannot be presented as one.
    #[must_use]
    pub fn to_hex(self) -> String {
        use std::fmt::Write as _;
        let mut encoded = String::with_capacity(64);
        for byte in self.0 {
            write!(encoded, "{byte:02x}").expect("writing to a String cannot fail");
        }
        encoded
    }

    /// Parse a lowercase or uppercase hex digest.
    ///
    /// Anything other than exactly 64 hex digits is rejected, so a truncated or
    /// padded stored value can never be read as a digest.
    #[must_use]
    pub fn from_hex(encoded: &str) -> Option<Self> {
        if encoded.len() != 64 {
            return None;
        }
        let digits = encoded.as_bytes();
        let mut bytes = [0u8; 32];
        for index in 0..32 {
            let high = hex_value(digits[index * 2])?;
            let low = hex_value(digits[index * 2 + 1])?;
            bytes[index] = high << 4 | low;
        }
        Some(Self(bytes))
    }

    /// Compare two digests without an early exit.
    #[must_use]
    pub fn ct_eq(self, other: Self) -> bool {
        let mut difference = 0u8;
        for (left, right) in self.0.iter().zip(other.0.iter()) {
            difference |= *left ^ *right;
        }
        difference == 0
    }
}

impl fmt::Debug for TokenDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("TokenDigest(<redacted>)")
    }
}

/// One hex digit, or `None` for any non-hex byte.
const fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// One parsed `Authorization: Bearer <credential>` value.
///
/// Debug output redacts the credential; no accessor exposes it outside this
/// crate's authorization helpers.
#[derive(Clone, PartialEq, Eq)]
pub struct BearerCredential(String);

impl BearerCredential {
    pub(crate) fn digest(&self) -> TokenDigest {
        TokenDigest::of_secret(&self.0)
    }
}

impl fmt::Debug for BearerCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BearerCredential(<redacted>)")
    }
}

/// Parse exactly one bearer `Authorization` value.
///
/// Missing, duplicated, non-Bearer, empty, whitespace-bearing and over-length
/// values are rejected before any authority lookup. The scheme is matched
/// case-insensitively per RFC 6750.
pub fn parse_bearer_header<'a>(
    values: impl IntoIterator<Item = &'a str>,
) -> Result<BearerCredential, TokenRejection> {
    let mut values = values.into_iter();
    let Some(value) = values.next() else {
        return Err(TokenRejection::MissingCredential);
    };
    if values.next().is_some() {
        return Err(TokenRejection::DuplicateCredential);
    }
    if value.len() > MAX_BEARER_HEADER_BYTES {
        return Err(TokenRejection::CredentialTooLong);
    }
    let Some((scheme, credential)) = value.split_once(' ') else {
        return Err(TokenRejection::MalformedCredential);
    };
    if !scheme.eq_ignore_ascii_case("Bearer") {
        return Err(TokenRejection::MalformedCredential);
    }
    if credential.is_empty()
        || credential.len() > MAX_BEARER_HEADER_BYTES
        || credential
            .chars()
            .any(|character| character.is_whitespace() || character.is_control())
    {
        return Err(TokenRejection::MalformedCredential);
    }
    Ok(BearerCredential(credential.to_owned()))
}

/// Bounded caller-supplied clock skew.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ClockSkew(u64);

impl ClockSkew {
    /// No skew allowance.
    pub const ZERO: Self = Self(0);

    /// Validate a bounded skew allowance in seconds.
    pub const fn new(seconds: u64) -> Result<Self, TokenError> {
        if seconds > MAX_CLOCK_SKEW_SECONDS {
            Err(TokenError::InvalidClockSkew)
        } else {
            Ok(Self(seconds))
        }
    }

    /// The skew allowance in seconds.
    #[must_use]
    pub const fn seconds(self) -> u64 {
        self.0
    }
}

/// Issue and expiry instants for one token record.
///
/// Scoped tokens always carry an expiry. The unbounded compatibility form is
/// crate-private and used only by the legacy static-bearer adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TokenLifetime {
    issued_at_unix: u64,
    expires_at_unix: Option<u64>,
}

impl TokenLifetime {
    /// Build a bounded lifetime from a required expiry.
    pub const fn new(
        issued_at_unix: u64,
        expires_at_unix: Option<u64>,
    ) -> Result<Self, TokenError> {
        let Some(expires_at_unix) = expires_at_unix else {
            return Err(TokenError::MissingExpiry);
        };
        if expires_at_unix <= issued_at_unix {
            return Err(TokenError::InvalidLifetime);
        }
        if expires_at_unix - issued_at_unix > MAX_TOKEN_LIFETIME_DAYS * SECONDS_PER_DAY {
            return Err(TokenError::LifetimeTooLong);
        }
        Ok(Self {
            issued_at_unix,
            expires_at_unix: Some(expires_at_unix),
        })
    }

    /// Build the 90-day default lifetime from an issue instant.
    #[must_use]
    pub const fn default_from(issued_at_unix: u64) -> Self {
        Self {
            issued_at_unix,
            expires_at_unix: Some(
                issued_at_unix.saturating_add(DEFAULT_TOKEN_LIFETIME_DAYS * SECONDS_PER_DAY),
            ),
        }
    }

    pub(crate) const fn compatibility() -> Self {
        Self {
            issued_at_unix: 0,
            expires_at_unix: None,
        }
    }

    /// The issue instant.
    #[must_use]
    pub const fn issued_at_unix(self) -> u64 {
        self.issued_at_unix
    }

    /// The expiry instant, if one is recorded.
    #[must_use]
    pub const fn expires_at_unix(self) -> Option<u64> {
        self.expires_at_unix
    }

    /// The lifetime length in seconds, if one is recorded.
    #[must_use]
    pub fn seconds(self) -> Option<u64> {
        self.expires_at_unix
            .map(|expires_at| expires_at.saturating_sub(self.issued_at_unix))
    }

    pub(crate) const fn with_expiry(mut self, expires_at_unix: u64) -> Self {
        self.expires_at_unix = Some(expires_at_unix);
        self
    }
}

/// Principal and client identities a token was issued to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenSubject {
    /// Stable deployment principal subject.
    pub principal_id: PrincipalId,
    /// Registered consumer identity.
    pub client_id: ClientId,
}

impl TokenSubject {
    /// Build one token subject.
    #[must_use]
    pub const fn new(principal_id: PrincipalId, client_id: ClientId) -> Self {
        Self {
            principal_id,
            client_id,
        }
    }
}

/// Canonical scope and source-grant sets a token carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenGrants {
    /// Canonical scope set.
    pub scopes: ScopeSet,
    /// Canonical source-grant set.
    pub source_grants: SourceGrantSet,
}

impl TokenGrants {
    /// Build one canonical grant pair.
    #[must_use]
    pub const fn new(scopes: ScopeSet, source_grants: SourceGrantSet) -> Self {
        Self {
            scopes,
            source_grants,
        }
    }
}

/// One digest-only authority record for a scoped service token.
///
/// The record never stores or renders the raw secret. Time is always supplied
/// by the caller, so the record is deterministic and zero-I/O.
#[derive(Clone, PartialEq, Eq)]
pub struct TokenRecord {
    token_id: TokenId,
    digest: TokenDigest,
    subject: TokenSubject,
    grants: TokenGrants,
    lifetime: TokenLifetime,
    not_before_unix: u64,
    state: TokenState,
    authority_generation: AuthorityGeneration,
}

impl TokenRecord {
    /// Build one token record, storing only the secret's digest.
    #[must_use]
    pub fn new(
        token_id: TokenId,
        presented_secret: &str,
        subject: TokenSubject,
        grants: TokenGrants,
        lifetime: TokenLifetime,
        authority_generation: AuthorityGeneration,
    ) -> Self {
        Self {
            token_id,
            digest: TokenDigest::of_secret(presented_secret),
            subject,
            grants,
            lifetime,
            not_before_unix: 0,
            state: TokenState::Active,
            authority_generation,
        }
    }

    /// Rebuild one record from a persisted digest and its stored fields.
    ///
    /// A durable authority store keeps only the secret's digest, so a record
    /// read back can never be reconstructed through [`TokenRecord::new`], which
    /// needs the secret. The rebuilt record carries every field the store
    /// persisted and stays subject to the same pure checks; `not_before` is the
    /// issue instant, because a token is not valid before it was issued.
    #[must_use]
    pub const fn from_digest(
        token_id: TokenId,
        digest: TokenDigest,
        subject: TokenSubject,
        grants: TokenGrants,
        lifetime: TokenLifetime,
        authority_generation: AuthorityGeneration,
    ) -> Self {
        Self {
            token_id,
            digest,
            subject,
            grants,
            lifetime,
            not_before_unix: lifetime.issued_at_unix(),
            state: TokenState::Active,
            authority_generation,
        }
    }

    /// Set the persisted lifecycle state.
    #[must_use]
    pub const fn with_state(mut self, state: TokenState) -> Self {
        self.state = state;
        self
    }

    /// Refuse the token before this Unix time.
    #[must_use]
    pub const fn with_not_before(mut self, not_before_unix: u64) -> Self {
        self.not_before_unix = not_before_unix;
        self
    }

    /// Mark the token revoked.
    #[must_use]
    pub const fn revoked(mut self) -> Self {
        self.state = TokenState::Revoked;
        self
    }

    pub(crate) const fn set_not_before(&mut self, not_before_unix: u64) {
        self.not_before_unix = not_before_unix;
    }

    pub(crate) const fn set_expiry(&mut self, expires_at_unix: u64) {
        self.lifetime = self.lifetime.with_expiry(expires_at_unix);
    }

    pub(crate) const fn set_state(&mut self, state: TokenState) {
        self.state = state;
    }

    /// The token instance identifier.
    #[must_use]
    pub const fn token_id(&self) -> &TokenId {
        &self.token_id
    }

    /// The stable principal subject.
    #[must_use]
    pub const fn principal_id(&self) -> &PrincipalId {
        &self.subject.principal_id
    }

    /// The registered client identity.
    #[must_use]
    pub const fn client_id(&self) -> &ClientId {
        &self.subject.client_id
    }

    /// The canonical scope set.
    #[must_use]
    pub const fn scopes(&self) -> ScopeSet {
        self.grants.scopes
    }

    /// The canonical source-grant set.
    #[must_use]
    pub const fn source_grants(&self) -> &SourceGrantSet {
        &self.grants.source_grants
    }

    /// The bounded issue/expiry lifetime.
    #[must_use]
    pub const fn lifetime(&self) -> TokenLifetime {
        self.lifetime
    }

    /// The not-before instant.
    #[must_use]
    pub const fn not_before_unix(&self) -> u64 {
        self.not_before_unix
    }

    /// The lifecycle state.
    #[must_use]
    pub const fn state(&self) -> TokenState {
        self.state
    }

    /// The authority generation that wrote this record.
    #[must_use]
    pub const fn authority_generation(&self) -> AuthorityGeneration {
        self.authority_generation
    }

    /// Authenticate one parsed bearer credential and build the private context.
    ///
    /// All checks complete before the caller can construct a context: digest,
    /// revocation, generation floor, not-before (with bounded skew) and expiry
    /// (with bounded skew).
    pub fn authenticate(
        &self,
        credential: &BearerCredential,
        now_unix: u64,
        skew: ClockSkew,
        generation_floor: AuthorityGeneration,
    ) -> Result<AuthenticatedContext, TokenRejection> {
        if !self.digest.ct_eq(credential.digest()) {
            return Err(TokenRejection::UnknownToken);
        }
        self.admit(now_unix, skew, generation_floor)
    }

    pub(crate) fn matches_secret(&self, presented_secret: &str) -> bool {
        self.digest.ct_eq(TokenDigest::of_secret(presented_secret))
    }

    pub(crate) fn authenticate_secret(
        &self,
        presented_secret: &str,
        now_unix: u64,
        skew: ClockSkew,
        generation_floor: AuthorityGeneration,
    ) -> Result<AuthenticatedContext, TokenRejection> {
        if !self.matches_secret(presented_secret) {
            return Err(TokenRejection::UnknownToken);
        }
        self.admit(now_unix, skew, generation_floor)
    }

    fn admit(
        &self,
        now_unix: u64,
        skew: ClockSkew,
        generation_floor: AuthorityGeneration,
    ) -> Result<AuthenticatedContext, TokenRejection> {
        if self.state == TokenState::Revoked {
            return Err(TokenRejection::Revoked);
        }
        if !self.authority_generation.meets_floor(generation_floor) {
            return Err(TokenRejection::StaleGeneration);
        }
        if now_unix.saturating_add(skew.seconds()) < self.not_before_unix {
            return Err(TokenRejection::NotYetValid);
        }
        if let Some(expires_at_unix) = self.lifetime.expires_at_unix()
            && now_unix.saturating_sub(skew.seconds()) >= expires_at_unix
        {
            return Err(TokenRejection::Expired);
        }
        Ok(AuthenticatedContext::from_record(self, now_unix))
    }

    /// Check one operation scope against this record.
    pub const fn authorize(&self, scope: Scope) -> Result<(), TokenRejection> {
        authorize_scope(self.grants.scopes, scope)
    }

    /// Check one source grant against this record.
    pub fn authorize_source(&self, source: &SourceId) -> Result<(), TokenRejection> {
        authorize_source(&self.grants.source_grants, source)
    }

    /// Check one operation scope and optional source grant.
    pub fn authorize_operation(
        &self,
        scope: Scope,
        source: Option<&SourceId>,
    ) -> Result<(), TokenRejection> {
        self.authorize(scope)?;
        if let Some(source) = source {
            self.authorize_source(source)?;
        }
        Ok(())
    }

    pub(crate) fn is_current(&self, now_unix: u64) -> bool {
        self.state == TokenState::Active
            && now_unix >= self.not_before_unix
            && self
                .lifetime
                .expires_at_unix()
                .is_none_or(|expires_at_unix| now_unix < expires_at_unix)
    }
}

impl fmt::Debug for TokenRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TokenRecord")
            .field("token_id", &self.token_id)
            .field("digest", &"<redacted>")
            .field("principal_id", &self.subject.principal_id)
            .field("client_id", &self.subject.client_id)
            .field("scopes", &self.grants.scopes)
            .field("source_grants", &self.grants.source_grants)
            .field("issued_at_unix", &self.lifetime.issued_at_unix())
            .field("expires_at_unix", &self.lifetime.expires_at_unix())
            .field("not_before_unix", &self.not_before_unix)
            .field("state", &self.state)
            .field("authority_generation", &self.authority_generation.get())
            .finish()
    }
}

/// The private context built only after a successful token decision.
///
/// Fields are private and there is no public constructor; only
/// [`TokenRecord::authenticate`] produces one. Handlers consume the accessors
/// and cannot override the principal, client, scopes or grants from a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedContext {
    auth_mode: AuthMode,
    token_id: TokenId,
    principal_id: PrincipalId,
    client_id: ClientId,
    scopes: ScopeSet,
    source_grants: SourceGrantSet,
    authority_generation: AuthorityGeneration,
    authenticated_at_unix: u64,
}

impl AuthenticatedContext {
    fn from_record(record: &TokenRecord, now_unix: u64) -> Self {
        Self {
            auth_mode: AuthMode::ScopedToken,
            token_id: record.token_id.clone(),
            principal_id: record.subject.principal_id.clone(),
            client_id: record.subject.client_id.clone(),
            scopes: record.grants.scopes,
            source_grants: record.grants.source_grants.clone(),
            authority_generation: record.authority_generation,
            authenticated_at_unix: now_unix,
        }
    }

    /// How the request authenticated.
    #[must_use]
    pub const fn auth_mode(&self) -> AuthMode {
        self.auth_mode
    }

    /// The token instance identifier, never the secret.
    #[must_use]
    pub const fn token_id(&self) -> &TokenId {
        &self.token_id
    }

    /// The stable principal subject.
    #[must_use]
    pub const fn principal_id(&self) -> &PrincipalId {
        &self.principal_id
    }

    /// The registered client identity.
    #[must_use]
    pub const fn client_id(&self) -> &ClientId {
        &self.client_id
    }

    /// The canonical scope set.
    #[must_use]
    pub const fn scopes(&self) -> ScopeSet {
        self.scopes
    }

    /// The canonical source-grant set.
    #[must_use]
    pub const fn source_grants(&self) -> &SourceGrantSet {
        &self.source_grants
    }

    /// The authority generation that admitted the request.
    #[must_use]
    pub const fn authority_generation(&self) -> AuthorityGeneration {
        self.authority_generation
    }

    /// The caller-supplied admission instant.
    #[must_use]
    pub const fn authenticated_at_unix(&self) -> u64 {
        self.authenticated_at_unix
    }

    /// Check one operation scope against this context.
    pub const fn authorize(&self, scope: Scope) -> Result<(), TokenRejection> {
        authorize_scope(self.scopes, scope)
    }

    /// Check one source grant against this context.
    pub fn authorize_source(&self, source: &SourceId) -> Result<(), TokenRejection> {
        authorize_source(&self.source_grants, source)
    }

    /// Check one operation scope and optional source grant.
    pub fn authorize_operation(
        &self,
        scope: Scope,
        source: Option<&SourceId>,
    ) -> Result<(), TokenRejection> {
        self.authorize(scope)?;
        if let Some(source) = source {
            self.authorize_source(source)?;
        }
        Ok(())
    }
}

const fn authorize_scope(scopes: ScopeSet, scope: Scope) -> Result<(), TokenRejection> {
    if scopes.contains(scope) {
        Ok(())
    } else {
        Err(TokenRejection::InsufficientScope)
    }
}

fn authorize_source(grants: &SourceGrantSet, source: &SourceId) -> Result<(), TokenRejection> {
    if grants.allows(source) {
        Ok(())
    } else {
        Err(TokenRejection::SourceNotGranted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn principal(value: &str) -> PrincipalId {
        PrincipalId::new(value).expect("valid test principal")
    }

    fn client(value: &str) -> ClientId {
        ClientId::new(value).expect("valid test client")
    }

    fn source(value: &str) -> SourceId {
        SourceId::new(value).expect("valid test source")
    }

    fn token(value: &str) -> TokenId {
        TokenId::new(value).expect("valid test token")
    }

    fn scopes(scopes: &[Scope]) -> ScopeSet {
        ScopeSet::from_scopes(scopes.iter().copied())
    }

    fn lifetime(issued_at_unix: u64, expires_at_unix: u64) -> TokenLifetime {
        TokenLifetime::new(issued_at_unix, Some(expires_at_unix)).expect("valid test lifetime")
    }

    fn record(
        token_id: &str,
        secret: &str,
        scopes: ScopeSet,
        source_grants: SourceGrantSet,
        lifetime: TokenLifetime,
        generation: u64,
    ) -> TokenRecord {
        TokenRecord::new(
            token(token_id),
            secret,
            TokenSubject::new(principal("P-A"), client("C-A")),
            TokenGrants::new(scopes, source_grants),
            lifetime,
            AuthorityGeneration::new(generation),
        )
    }

    fn bearer(value: &str) -> BearerCredential {
        parse_bearer_header([format!("Bearer {value}").as_str()]).expect("valid bearer header")
    }

    fn authenticate(
        record: &TokenRecord,
        credential: &BearerCredential,
        now_unix: u64,
    ) -> Result<AuthenticatedContext, TokenRejection> {
        record.authenticate(
            credential,
            now_unix,
            ClockSkew::ZERO,
            AuthorityGeneration::new(0),
        )
    }

    #[test]
    fn scope_names_are_exactly_the_eight_reviewed_scopes() {
        let names: Vec<&str> = Scope::ALL.iter().map(|scope| scope.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "iris.messages.read",
                "iris.attachments.read",
                "iris.messages.send",
                "iris.ingest.write",
                "iris.events.read",
                "iris.audit.read",
                "iris.status.read",
                "iris.admin",
            ]
        );
        for scope in Scope::ALL {
            assert_eq!(Scope::from_name(scope.as_str()), Ok(scope));
        }
    }

    #[test]
    fn unknown_scope_rejects_the_whole_set() {
        assert_eq!(
            Scope::from_name("iris.messages.delete"),
            Err(ScopeParseError::Unknown)
        );
        assert_eq!(
            ScopeSet::try_from_names(["iris.messages.read", "iris.unknown"]),
            Err(ScopeParseError::Unknown)
        );
        assert_eq!(
            ScopeSet::try_from_names(["iris.messages.read"]),
            Ok(scopes(&[Scope::MessagesRead]))
        );
    }

    #[test]
    fn source_grants_distinguish_all_explicit_and_empty() {
        let all = SourceGrantSet::all();
        assert!(all.allows(&source("S-A")));
        assert!(all.allows(&source("S-B")));

        let one = SourceGrantSet::explicit([source("S-A")]);
        assert!(one.allows(&source("S-A")));
        assert!(!one.allows(&source("S-B")));

        let empty = SourceGrantSet::explicit(std::iter::empty());
        assert_eq!(empty, SourceGrantSet::None);
        assert!(empty.is_empty());
        assert!(!empty.allows(&source("S-A")));

        let directly_empty = SourceGrantSet::Explicit(std::collections::BTreeSet::new());
        assert!(directly_empty.is_empty());
        assert!(!directly_empty.allows(&source("S-A")));
    }

    #[test]
    fn default_lifetime_is_ninety_days_and_maximum_is_365() {
        let default = TokenLifetime::default_from(1_000);
        assert_eq!(
            default.seconds(),
            Some(DEFAULT_TOKEN_LIFETIME_DAYS * SECONDS_PER_DAY)
        );

        let maximum = TokenLifetime::new(
            1_000,
            Some(1_000 + MAX_TOKEN_LIFETIME_DAYS * SECONDS_PER_DAY),
        );
        assert!(maximum.is_ok());

        assert_eq!(
            TokenLifetime::new(
                1_000,
                Some(1_000 + MAX_TOKEN_LIFETIME_DAYS * SECONDS_PER_DAY + 1),
            ),
            Err(TokenError::LifetimeTooLong)
        );
    }

    #[test]
    fn missing_expiry_and_unordered_lifetime_are_rejected() {
        assert_eq!(
            TokenLifetime::new(1_000, None),
            Err(TokenError::MissingExpiry)
        );
        assert_eq!(
            TokenLifetime::new(1_000, Some(1_000)),
            Err(TokenError::InvalidLifetime)
        );
        assert_eq!(
            TokenLifetime::new(1_000, Some(999)),
            Err(TokenError::InvalidLifetime)
        );
    }

    #[test]
    fn clock_skew_is_bounded() {
        assert!(ClockSkew::new(MAX_CLOCK_SKEW_SECONDS).is_ok());
        assert_eq!(
            ClockSkew::new(MAX_CLOCK_SKEW_SECONDS + 1),
            Err(TokenError::InvalidClockSkew)
        );
    }

    #[test]
    fn sta_03_malformed_or_duplicate_bearer_is_rejected() {
        assert_eq!(
            parse_bearer_header(std::iter::empty()),
            Err(TokenRejection::MissingCredential)
        );
        assert_eq!(
            parse_bearer_header(["Bearer one", "Bearer two"]),
            Err(TokenRejection::DuplicateCredential)
        );
        assert_eq!(
            parse_bearer_header(["Basic one"]),
            Err(TokenRejection::MalformedCredential)
        );
        assert_eq!(
            parse_bearer_header(["Bearer"]),
            Err(TokenRejection::MalformedCredential)
        );
        assert_eq!(
            parse_bearer_header(["Bearer "]),
            Err(TokenRejection::MalformedCredential)
        );
        assert_eq!(
            parse_bearer_header(["Bearer one two"]),
            Err(TokenRejection::MalformedCredential)
        );
        let oversized = format!("Bearer {}", "x".repeat(MAX_BEARER_HEADER_BYTES + 1));
        assert_eq!(
            parse_bearer_header([oversized.as_str()]),
            Err(TokenRejection::CredentialTooLong)
        );

        // Passing control: one well-formed bearer value is admitted.
        let parsed = parse_bearer_header(["Bearer synthetic-control"]).expect("control bearer");
        assert_eq!(parsed.0, "synthetic-control");
    }

    #[test]
    fn sta_04_expired_token_is_rejected() {
        let expired = record(
            "TA-1",
            "secret-a",
            scopes(&[Scope::MessagesRead]),
            SourceGrantSet::all(),
            lifetime(1_000, 2_000),
            1,
        );
        let credential = bearer("secret-a");

        assert!(authenticate(&expired, &credential, 1_999).is_ok());
        assert_eq!(
            authenticate(&expired, &credential, 2_000),
            Err(TokenRejection::Expired)
        );
    }

    #[test]
    fn sta_05_not_yet_valid_token_is_rejected() {
        let early = record(
            "TA-1",
            "secret-a",
            scopes(&[Scope::MessagesRead]),
            SourceGrantSet::all(),
            lifetime(1_000, 9_000),
            1,
        )
        .with_not_before(2_000);
        let credential = bearer("secret-a");

        assert_eq!(
            authenticate(&early, &credential, 1_999),
            Err(TokenRejection::NotYetValid)
        );
        assert!(authenticate(&early, &credential, 2_000).is_ok());
    }

    #[test]
    fn sta_06_revoked_token_is_rejected_without_affecting_others() {
        let revoked = record(
            "TA-1",
            "secret-a",
            scopes(&[Scope::MessagesRead]),
            SourceGrantSet::all(),
            lifetime(1_000, 9_000),
            1,
        )
        .revoked();
        let active = record(
            "TB-1",
            "secret-b",
            scopes(&[Scope::MessagesRead]),
            SourceGrantSet::all(),
            lifetime(1_000, 9_000),
            1,
        );

        assert_eq!(
            authenticate(&revoked, &bearer("secret-a"), 5_000),
            Err(TokenRejection::Revoked)
        );
        assert!(authenticate(&active, &bearer("secret-b"), 5_000).is_ok());
    }

    #[test]
    fn sta_10_missing_send_scope_is_denied_before_any_effect() {
        let read_only = record(
            "TA-1",
            "secret-a",
            scopes(&[Scope::MessagesRead]),
            SourceGrantSet::all(),
            lifetime(1_000, 9_000),
            1,
        );
        assert_eq!(
            read_only.authorize(Scope::MessagesSend),
            Err(TokenRejection::InsufficientScope)
        );
        assert_eq!(read_only.authorize(Scope::MessagesRead), Ok(()));

        let sender = record(
            "TB-1",
            "secret-b",
            scopes(&[Scope::MessagesRead, Scope::MessagesSend]),
            SourceGrantSet::all(),
            lifetime(1_000, 9_000),
            1,
        );
        assert_eq!(sender.authorize(Scope::MessagesSend), Ok(()));
    }

    #[test]
    fn sta_16_mismatched_source_grant_is_denied() {
        let source_a = record(
            "TA-1",
            "secret-a",
            scopes(&[Scope::IngestWrite]),
            SourceGrantSet::explicit([source("S-A")]),
            lifetime(1_000, 9_000),
            1,
        );
        assert_eq!(
            source_a.authorize_operation(Scope::IngestWrite, Some(&source("S-B"))),
            Err(TokenRejection::SourceNotGranted)
        );
        assert_eq!(
            source_a.authorize_operation(Scope::IngestWrite, Some(&source("S-A"))),
            Ok(())
        );

        let all_sources = record(
            "TB-1",
            "secret-b",
            scopes(&[Scope::IngestWrite]),
            SourceGrantSet::all(),
            lifetime(1_000, 9_000),
            1,
        );
        assert_eq!(
            all_sources.authorize_operation(Scope::IngestWrite, Some(&source("S-B"))),
            Ok(())
        );
    }

    #[test]
    fn sta_25_synthetic_secrets_never_appear_in_diagnostics() {
        let presented_marker = "synthetic-redaction-control";
        let source_id = "synthetic-source-marker";
        let record = record(
            "TA-1",
            presented_marker,
            scopes(&[Scope::MessagesRead]),
            SourceGrantSet::explicit([source(source_id)]),
            lifetime(1_000, 9_000),
            1,
        );
        let credential = bearer(presented_marker);
        let context = authenticate(&record, &credential, 5_000).expect("control authenticates");

        let rendered = format!(
            "{record:?} {credential:?} {:?} {context:?} {} {}",
            TokenDigest::of_secret(presented_marker),
            TokenRejection::InsufficientScope,
            TokenRejection::SourceNotGranted,
        );
        assert!(!rendered.contains(presented_marker));
        assert!(!rendered.contains("synthetic-message-body-marker"));
        assert!(rendered.contains("<redacted>"));
        // A source id is non-secret authorization metadata, never a source
        // secret; only the presented secret and content are redacted.
        assert!(rendered.contains(source_id));
        assert_eq!(context.token_id().as_str(), "TA-1");
        assert_eq!(context.principal_id().as_str(), "P-A");
    }

    #[test]
    fn sta_29_context_is_derived_only_from_the_authority_record() {
        let authority = record(
            "TA-1",
            "secret-a",
            scopes(&[Scope::MessagesRead]),
            SourceGrantSet::explicit([source("S-A")]),
            lifetime(1_000, 9_000),
            1,
        );
        let context =
            authenticate(&authority, &bearer("secret-a"), 5_000).expect("control authenticates");

        // A caller-supplied principal, client, scope or source string is never
        // an input to the decision; the record values win and are immutable.
        let forged_principal = "P-B";
        assert_ne!(context.principal_id().as_str(), forged_principal);
        assert_eq!(context.principal_id().as_str(), "P-A");
        assert_eq!(
            context.authorize(Scope::Admin),
            Err(TokenRejection::InsufficientScope)
        );
        assert_eq!(
            context.authorize_source(&source("S-B")),
            Err(TokenRejection::SourceNotGranted)
        );
        assert_eq!(context.authorize(Scope::MessagesRead), Ok(()));
        assert_eq!(context.authorize_source(&source("S-A")), Ok(()));
    }

    #[test]
    fn generation_floor_denies_stale_authority() {
        let current = record(
            "TA-1",
            "secret-a",
            scopes(&[Scope::MessagesRead]),
            SourceGrantSet::all(),
            lifetime(1_000, 9_000),
            10,
        );
        let credential = bearer("secret-a");
        let below_floor = AuthorityGeneration::new(11);
        let equal_to_floor = AuthorityGeneration::new(10);

        assert_eq!(
            current.authenticate(&credential, 5_000, ClockSkew::ZERO, below_floor,),
            Err(TokenRejection::StaleGeneration)
        );
        assert!(
            current
                .authenticate(&credential, 5_000, ClockSkew::ZERO, equal_to_floor)
                .is_ok()
        );
    }

    #[test]
    fn constant_time_digest_comparison_matches_and_rejects() {
        let first = TokenDigest::of_secret("secret-a");
        let same = TokenDigest::of_secret("secret-a");
        let other = TokenDigest::of_secret("secret-b");

        assert!(first.ct_eq(same));
        assert!(!first.ct_eq(other));
        assert!(first.ct_eq(TokenDigest::from_bytes(first.0)));
    }

    #[test]
    fn bounded_skew_accepts_near_boundary_times() {
        let record = record(
            "TA-1",
            "secret-a",
            scopes(&[Scope::MessagesRead]),
            SourceGrantSet::all(),
            lifetime(1_000, 2_000),
            1,
        )
        .with_not_before(1_500);
        let credential = bearer("secret-a");
        let skew = ClockSkew::new(60).expect("bounded test skew");

        assert!(
            record
                .authenticate(&credential, 1_450, skew, AuthorityGeneration::new(0))
                .is_ok()
        );
        assert!(
            record
                .authenticate(&credential, 2_050, skew, AuthorityGeneration::new(0))
                .is_ok()
        );
        assert_eq!(
            record.authenticate(&credential, 1_439, skew, AuthorityGeneration::new(0),),
            Err(TokenRejection::NotYetValid)
        );
        assert_eq!(
            record.authenticate(&credential, 2_060, skew, AuthorityGeneration::new(0),),
            Err(TokenRejection::Expired)
        );
    }
}
