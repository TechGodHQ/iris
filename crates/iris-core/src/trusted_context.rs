//! Pure trusted-context primitives for authenticated forward polling.
//!
//! These types carry a verified principal and its enumerated reader grants.
//! They are provider-free and zero-I/O: surface authentication adapters resolve
//! a presented credential into a [`PrincipalContext`] under COD-493's contract,
//! and later forward-poll layers bind the principal into cursor associated
//! data. This module does not parse credentials, read ambient environment
//! variables, inspect clocks or perform provider I/O.

use std::fmt;

use thiserror::Error;

/// Largest accepted byte length for one opaque principal or instance identity.
pub const MAX_IDENTITY_BYTES: usize = 1024;

/// Rejection for an empty or oversized opaque identity value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum IdentityError {
    /// Identity values are never empty.
    #[error("identity value must not be empty")]
    Empty,
    /// Identity values are bounded so cursor associated data stays bounded.
    #[error("identity value exceeds the 1024-byte limit")]
    TooLong,
}

const fn validate_identity(value: &str) -> Result<(), IdentityError> {
    if value.is_empty() {
        return Err(IdentityError::Empty);
    }
    if value.len() > MAX_IDENTITY_BYTES {
        return Err(IdentityError::TooLong);
    }
    Ok(())
}

/// Stable opaque principal subject resolved from a verified credential.
///
/// The value is the credential's subject, never a constant, a transport
/// channel, a credential digest, an OS user identity or a request parameter.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PrincipalId(String);

impl PrincipalId {
    /// Validate and wrap one stable opaque principal subject.
    pub fn new(value: impl Into<String>) -> Result<Self, IdentityError> {
        let value = value.into();
        validate_identity(&value)?;
        Ok(Self(value))
    }

    /// The opaque principal subject.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Stable configured provider-instance identity.
///
/// This is the configuration map's instance key, never the static provider
/// type and never a provider-specific identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ProviderInstanceId(String);

impl ProviderInstanceId {
    /// Validate and wrap one configured provider-instance identity.
    pub fn new(value: impl Into<String>) -> Result<Self, IdentityError> {
        let value = value.into();
        validate_identity(&value)?;
        Ok(Self(value))
    }

    /// The opaque instance identity.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// One enumerated read operation a reader principal may be granted.
///
/// The five variants are the complete reader grant universe. There is no
/// catch-all variant, so an operation outside this enumeration cannot be
/// represented as a reader grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReaderOperation {
    /// Static discovery of in-process configured provider metadata.
    ListProviders,
    /// List threads through the normalized read path.
    ListThreads,
    /// List messages through the normalized read path.
    ListMessages,
    /// Forward-poll normalized thread-change observations.
    PollThreads,
    /// Forward-poll normalized messages in one exact thread.
    PollMessages,
}

impl ReaderOperation {
    /// Every read operation a reader principal may hold, in declaration order.
    pub const ALL: [Self; 5] = [
        Self::ListProviders,
        Self::ListThreads,
        Self::ListMessages,
        Self::PollThreads,
        Self::PollMessages,
    ];

    /// The frozen operation name used by generated surfaces.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ListProviders => "list_providers",
            Self::ListThreads => "list_threads",
            Self::ListMessages => "list_messages",
            Self::PollThreads => "poll_threads",
            Self::PollMessages => "poll_messages",
        }
    }

    /// Resolve one exact operation name, or `None` for every other operation.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "list_providers" => Some(Self::ListProviders),
            "list_threads" => Some(Self::ListThreads),
            "list_messages" => Some(Self::ListMessages),
            "poll_threads" => Some(Self::PollThreads),
            "poll_messages" => Some(Self::PollMessages),
            _ => None,
        }
    }
}

/// Enumerated reader grants backed by one bit per [`ReaderOperation`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ReaderGrants(u8);

impl ReaderGrants {
    /// The complete reader grant set: exactly the five read operations.
    #[must_use]
    pub const fn reader() -> Self {
        Self(0b1_1111)
    }

    /// An empty grant set.
    #[must_use]
    pub const fn none() -> Self {
        Self(0)
    }

    /// Build a grant set from the given operations.
    ///
    /// A credential can carry an attenuated grant set; operations not listed
    /// are denied by the authorization guard.
    #[must_use]
    pub fn from_operations(operations: &[ReaderOperation]) -> Self {
        let mut bits = 0;
        for operation in operations {
            bits |= Self::bit(*operation);
        }
        Self(bits)
    }

    /// Whether the grant set includes `operation`.
    #[must_use]
    pub const fn allows(self, operation: ReaderOperation) -> bool {
        self.0 & Self::bit(operation) != 0
    }

    const fn bit(operation: ReaderOperation) -> u8 {
        1 << (operation as u8)
    }
}

/// Opaque credential generation used only to detect revocation or supersession.
///
/// The value is never bound into a forward cursor and never appears in error
/// text; every admission revalidates credential status independently.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CredentialEpoch(u64);

impl CredentialEpoch {
    /// Wrap one opaque credential generation value.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// The opaque generation value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// The verified principal context for one admitted request.
#[derive(Clone, PartialEq, Eq)]
pub struct PrincipalContext {
    /// Stable opaque principal subject.
    pub principal_id: PrincipalId,
    /// Enumerated reader grants.
    pub grants: ReaderGrants,
    /// Opaque credential generation, never bound into cursors.
    pub credential_epoch: CredentialEpoch,
}

impl PrincipalContext {
    /// Build a principal context from its verified parts.
    #[must_use]
    pub const fn new(
        principal_id: PrincipalId,
        grants: ReaderGrants,
        credential_epoch: CredentialEpoch,
    ) -> Self {
        Self {
            principal_id,
            grants,
            credential_epoch,
        }
    }

    /// Build a standard reader context with exactly the five read grants.
    #[must_use]
    pub const fn reader(principal_id: PrincipalId, credential_epoch: CredentialEpoch) -> Self {
        Self {
            principal_id,
            grants: ReaderGrants::reader(),
            credential_epoch,
        }
    }

    /// Enforce the enumerated reader grant for `operation`.
    pub const fn authorize(&self, operation: ReaderOperation) -> Result<(), AuthorizationError> {
        if self.grants.allows(operation) {
            Ok(())
        } else {
            Err(AuthorizationError::InsufficientScope)
        }
    }

    /// Enforce a grant by exact operation name.
    ///
    /// Every operation outside the five reader operations is denied.
    pub fn authorize_name(&self, name: &str) -> Result<ReaderOperation, AuthorizationError> {
        let operation =
            ReaderOperation::from_name(name).ok_or(AuthorizationError::InsufficientScope)?;
        self.authorize(operation)?;
        Ok(operation)
    }
}

impl fmt::Debug for PrincipalContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrincipalContext")
            .field("principal_id", &self.principal_id)
            .field("grants", &self.grants)
            .field("credential_epoch", &"<opaque>")
            .finish()
    }
}

/// Authorization rejection after a principal has been resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum AuthorizationError {
    /// The principal does not hold the invoked operation's grant.
    #[error("insufficient scope")]
    InsufficientScope,
}

impl AuthorizationError {
    /// Stable surface code shared by the HTTP, CLI and MCP mappings.
    pub const CODE: &'static str = "insufficient_scope";
}

/// Authentication rejection before any cursor is parsed or owner resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum CredentialRejection {
    /// No credential was presented.
    #[error("authorization required")]
    Missing,
    /// The presented credential resolves to no known principal.
    #[error("unknown principal")]
    Unknown,
    /// The credential is expired, revoked or superseded.
    #[error("credential revoked or expired")]
    RevokedOrExpired,
}

impl CredentialRejection {
    /// Stable surface code shared by the HTTP, CLI and MCP mappings.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Missing => "authorization_required",
            Self::Unknown => "unknown_principal",
            Self::RevokedOrExpired => "credential_revoked",
        }
    }
}

/// Outcome of resolving one presented credential.
///
/// The resolution interface never returns a default principal when a
/// credential is absent. The credential format and its lifecycle belong to
/// COD-493; this alias only fixes the resolved-or-rejected shape.
pub type PrincipalResolution = Result<PrincipalContext, CredentialRejection>;

#[cfg(test)]
mod tests {
    use super::*;

    fn principal(value: &str) -> PrincipalId {
        PrincipalId::new(value).expect("valid test principal")
    }

    fn instance(value: &str) -> ProviderInstanceId {
        ProviderInstanceId::new(value).expect("valid test instance")
    }

    #[test]
    fn reader_grants_are_exactly_the_five_read_operations() {
        let grants = ReaderGrants::reader();
        let names: Vec<&str> = ReaderOperation::ALL
            .iter()
            .map(|operation| operation.as_str())
            .collect();
        assert_eq!(
            names,
            vec![
                "list_providers",
                "list_threads",
                "list_messages",
                "poll_threads",
                "poll_messages",
            ]
        );
        for operation in ReaderOperation::ALL {
            assert!(grants.allows(operation));
        }
        for name in [
            "send_message",
            "ingest_batch",
            "subscribe_events",
            "audit_query",
            "delete_message",
        ] {
            assert!(ReaderOperation::from_name(name).is_none());
        }
    }

    #[test]
    fn attenuated_grant_is_rejected_with_insufficient_scope() {
        let context = PrincipalContext::new(
            principal("reader-a"),
            ReaderGrants::from_operations(&[ReaderOperation::ListThreads]),
            CredentialEpoch::new(7),
        );
        assert_eq!(context.authorize(ReaderOperation::ListThreads), Ok(()));
        assert_eq!(
            context.authorize(ReaderOperation::PollMessages),
            Err(AuthorizationError::InsufficientScope)
        );
        assert_eq!(AuthorizationError::CODE, "insufficient_scope");
        assert_eq!(
            context.authorize_name("send_message"),
            Err(AuthorizationError::InsufficientScope)
        );
    }

    #[test]
    fn credential_rejections_have_stable_codes() {
        assert_eq!(
            CredentialRejection::Missing.code(),
            "authorization_required"
        );
        assert_eq!(CredentialRejection::Unknown.code(), "unknown_principal");
        assert_eq!(
            CredentialRejection::RevokedOrExpired.code(),
            "credential_revoked"
        );
    }

    #[test]
    fn identity_values_are_non_empty_and_bounded() {
        assert_eq!(PrincipalId::new(""), Err(IdentityError::Empty));
        assert_eq!(ProviderInstanceId::new(""), Err(IdentityError::Empty));
        let oversized = "x".repeat(MAX_IDENTITY_BYTES + 1);
        assert_eq!(
            PrincipalId::new(oversized.clone()),
            Err(IdentityError::TooLong)
        );
        assert_eq!(
            ProviderInstanceId::new(oversized),
            Err(IdentityError::TooLong)
        );
        assert_eq!(principal("principal-1").as_str(), "principal-1");
        assert_eq!(instance("mail-primary").as_str(), "mail-primary");
    }

    #[test]
    fn principal_identity_is_stable_across_credential_epochs() {
        let first = PrincipalContext::reader(principal("reader-a"), CredentialEpoch::new(3));
        let second = PrincipalContext::reader(principal("reader-a"), CredentialEpoch::new(9));
        assert_eq!(first.principal_id, second.principal_id);
        assert_ne!(first.credential_epoch, second.credential_epoch);
    }

    #[test]
    fn debug_output_redacts_the_credential_epoch() {
        let context =
            PrincipalContext::reader(principal("reader-a"), CredentialEpoch::new(987_654));
        let rendered = format!("{context:?}");
        assert!(!rendered.contains("987654"));
        assert!(rendered.contains("<opaque>"));
    }
}
