//! Pure deployment-policy credential resolution.
//!
//! A [`CredentialPolicy`] is the deployment's protected credential table. It is
//! pure and zero-I/O: the caller supplies both the presented credential and the
//! current Unix time, so resolution never reads ambient environment variables,
//! shared process state or a clock. Every entry is one [`TokenRecord`] from the
//! scoped-token model: the raw secret is kept only as a SHA-256 digest and one
//! validation path covers expiry, revocation, digest and generation checks.
//!
//! The table is the "independently protected deployment policy" the per-surface
//! authentication adapters verify against. This module is the legacy
//! static-bearer adapter for the existing reader paths; issuance, revocation
//! interfaces, durable authority and the scoped server composition are COD-493
//! work and are not implemented here.

use std::fmt;

use crate::scoped_token::{
    AuthorityGeneration, ClientId, ClockSkew, Scope, ScopeSet, SourceGrantSet, TokenGrants,
    TokenId, TokenLifetime, TokenRecord, TokenRejection, TokenState, TokenSubject,
};
use crate::trusted_context::{
    CredentialEpoch, CredentialRejection, PrincipalContext, PrincipalId, PrincipalResolution,
    ReaderGrants, ReaderOperation,
};

/// One credential the deployment policy admits.
///
/// The entry stores a digest-only [`TokenRecord`] plus the legacy enumerated
/// reader-grant view the existing poll adapter uses. The presented secret is
/// never rendered: [`fmt::Debug`] redacts it, and no accessor returns it.
#[derive(Clone, PartialEq, Eq)]
pub struct CredentialEntry {
    record: TokenRecord,
    grants: ReaderGrants,
}

impl CredentialEntry {
    /// Admit one credential for one principal with an explicit grant set.
    #[must_use]
    pub fn new(
        secret: impl Into<String>,
        principal_id: PrincipalId,
        grants: ReaderGrants,
        credential_epoch: CredentialEpoch,
    ) -> Self {
        let secret = secret.into();
        let token_id = TokenId::new(format!("legacy-static-bearer-{}", credential_epoch.get()))
            .expect("legacy token id fits the identity bound");
        let client_id = ClientId::new("legacy-static-bearer")
            .expect("legacy client id fits the identity bound");
        let record = TokenRecord::new(
            token_id,
            &secret,
            TokenSubject::new(principal_id, client_id),
            TokenGrants::new(scopes_for_reader_grants(grants), SourceGrantSet::all()),
            TokenLifetime::compatibility(),
            AuthorityGeneration::new(credential_epoch.get()),
        );
        Self { record, grants }
    }

    /// Admit one credential with exactly the five reader grants.
    #[must_use]
    pub fn reader(
        secret: impl Into<String>,
        principal_id: PrincipalId,
        credential_epoch: CredentialEpoch,
    ) -> Self {
        Self::new(
            secret,
            principal_id,
            ReaderGrants::reader(),
            credential_epoch,
        )
    }

    /// Refuse the credential before this Unix time (not yet valid).
    #[must_use]
    pub const fn with_not_before(mut self, not_before_unix: u64) -> Self {
        self.record.set_not_before(not_before_unix);
        self
    }

    /// Refuse the credential at or after this Unix time (expired).
    #[must_use]
    pub const fn with_not_after(mut self, not_after_unix: u64) -> Self {
        self.record.set_expiry(not_after_unix);
        self
    }

    /// Mark the credential revoked or superseded.
    #[must_use]
    pub const fn revoked(mut self) -> Self {
        self.record.set_state(TokenState::Revoked);
        self
    }

    /// The principal this credential resolves to.
    #[must_use]
    pub const fn principal_id(&self) -> &PrincipalId {
        self.record.principal_id()
    }

    /// The opaque credential generation.
    #[must_use]
    pub const fn credential_epoch(&self) -> CredentialEpoch {
        CredentialEpoch::new(self.record.authority_generation().get())
    }

    /// The enumerated grants this credential carries.
    #[must_use]
    pub const fn grants(&self) -> ReaderGrants {
        self.grants
    }

    /// The digest-only token record backing this credential.
    #[must_use]
    pub const fn record(&self) -> &TokenRecord {
        &self.record
    }

    /// The token instance identifier.
    #[must_use]
    pub const fn token_id(&self) -> &TokenId {
        self.record.token_id()
    }

    /// The registered client identity.
    #[must_use]
    pub const fn client_id(&self) -> &ClientId {
        self.record.client_id()
    }

    /// The canonical scoped-token grant set.
    #[must_use]
    pub const fn scopes(&self) -> ScopeSet {
        self.record.scopes()
    }

    /// The canonical source-grant set.
    #[must_use]
    pub const fn source_grants(&self) -> &SourceGrantSet {
        self.record.source_grants()
    }

    /// The token lifecycle state.
    #[must_use]
    pub const fn state(&self) -> TokenState {
        self.record.state()
    }

    /// The authority generation that wrote this record.
    #[must_use]
    pub const fn authority_generation(&self) -> AuthorityGeneration {
        self.record.authority_generation()
    }

    fn matches(&self, presented: &str) -> bool {
        self.record.matches_secret(presented)
    }

    fn is_current(&self, now_unix: u64) -> bool {
        self.record.is_current(now_unix)
    }
}

impl fmt::Debug for CredentialEntry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CredentialEntry")
            .field("secret", &"<redacted>")
            .field("principal_id", self.record.principal_id())
            .field("grants", &self.grants)
            .field("credential_epoch", &"<opaque>")
            .field("token_id", self.record.token_id())
            .field("client_id", self.record.client_id())
            .field("scopes", &self.record.scopes())
            .field("source_grants", self.record.source_grants())
            .field("state", &self.record.state())
            .finish()
    }
}

/// Map the legacy five reader grants onto the reviewed scope vocabulary.
///
/// This is a compatibility projection for the existing static-bearer reader
/// paths; scoped tokens carry their scope set directly.
fn scopes_for_reader_grants(grants: ReaderGrants) -> ScopeSet {
    let mut scopes = Vec::new();
    if grants.allows(ReaderOperation::ListProviders) {
        scopes.push(Scope::StatusRead);
    }
    if grants.allows(ReaderOperation::ListThreads)
        || grants.allows(ReaderOperation::ListMessages)
        || grants.allows(ReaderOperation::PollThreads)
        || grants.allows(ReaderOperation::PollMessages)
    {
        scopes.push(Scope::MessagesRead);
    }
    ScopeSet::from_scopes(scopes)
}

/// The deployment's protected credential table.
#[derive(Clone, Default)]
pub struct CredentialPolicy {
    entries: Vec<CredentialEntry>,
}

impl CredentialPolicy {
    /// Build a policy from the admitted credentials.
    #[must_use]
    pub fn new(entries: impl IntoIterator<Item = CredentialEntry>) -> Self {
        Self {
            entries: entries.into_iter().collect(),
        }
    }

    /// A policy that admits no credential.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Whether the policy admits no credential at all.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Resolve one presented credential to a principal context.
    ///
    /// The rejection order is fixed and matches COD-493: absent credential,
    /// then unknown principal, then revoked or expired credential. A resolved
    /// context is never a default: an absent credential is a rejection.
    pub fn resolve(&self, presented: Option<&str>, now_unix: u64) -> PrincipalResolution {
        let Some(presented) = presented else {
            return Err(CredentialRejection::Missing);
        };
        if presented.trim().is_empty() {
            return Err(CredentialRejection::Missing);
        }
        let entry = self
            .entries
            .iter()
            .find(|entry| entry.matches(presented))
            .ok_or(CredentialRejection::Unknown)?;
        match entry.record.authenticate_secret(
            presented,
            now_unix,
            ClockSkew::ZERO,
            AuthorityGeneration::new(0),
        ) {
            Ok(context) => Ok(PrincipalContext::new(
                context.principal_id().clone(),
                entry.grants,
                CredentialEpoch::new(context.authority_generation().get()),
            )),
            Err(TokenRejection::UnknownToken) => Err(CredentialRejection::Unknown),
            Err(_) => Err(CredentialRejection::RevokedOrExpired),
        }
    }

    /// Re-validate one already-resolved principal and credential generation.
    ///
    /// Every admission revalidates credential status independently of whether a
    /// credential is still presented, so a revoked or expired generation stops
    /// admitting without the secret being retained.
    #[must_use]
    pub fn admits(
        &self,
        principal_id: &PrincipalId,
        credential_epoch: CredentialEpoch,
        now_unix: u64,
    ) -> bool {
        self.entries.iter().any(|entry| {
            entry.record.principal_id() == principal_id
                && entry.record.authority_generation().get() == credential_epoch.get()
                && entry.is_current(now_unix)
        })
    }

    /// The grant set the policy currently holds for one principal and generation.
    ///
    /// Returns `None` when the generation is revoked, expired or absent.
    #[must_use]
    pub fn current_grants(
        &self,
        principal_id: &PrincipalId,
        credential_epoch: CredentialEpoch,
        now_unix: u64,
    ) -> Option<ReaderGrants> {
        self.entries
            .iter()
            .find(|entry| {
                entry.record.principal_id() == principal_id
                    && entry.record.authority_generation().get() == credential_epoch.get()
                    && entry.is_current(now_unix)
            })
            .map(CredentialEntry::grants)
    }
}

impl fmt::Debug for CredentialPolicy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CredentialPolicy")
            .field("entries", &self.entries)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trusted_context::ReaderOperation;

    fn principal(value: &str) -> PrincipalId {
        PrincipalId::new(value).expect("valid test principal")
    }

    fn policy() -> CredentialPolicy {
        CredentialPolicy::new([
            CredentialEntry::reader(
                "reader-secret-a",
                principal("reader-a"),
                CredentialEpoch::new(4),
            )
            .with_not_after(2_000),
            CredentialEntry::reader(
                "reader-secret-b",
                principal("reader-b"),
                CredentialEpoch::new(9),
            )
            .revoked(),
        ])
    }

    #[test]
    fn absent_credential_is_a_rejection_not_a_default_principal() {
        assert_eq!(
            policy().resolve(None, 1_000),
            Err(CredentialRejection::Missing)
        );
        assert_eq!(
            policy().resolve(Some("   "), 1_000),
            Err(CredentialRejection::Missing)
        );
    }

    #[test]
    fn unknown_credential_is_rejected_before_any_principal_exists() {
        assert_eq!(
            policy().resolve(Some("not-a-reader"), 1_000),
            Err(CredentialRejection::Unknown)
        );
    }

    #[test]
    fn revoked_and_expired_generations_are_rejected() {
        assert_eq!(
            policy().resolve(Some("reader-secret-b"), 1_000),
            Err(CredentialRejection::RevokedOrExpired)
        );
        assert_eq!(
            policy().resolve(Some("reader-secret-a"), 2_000),
            Err(CredentialRejection::RevokedOrExpired)
        );
    }

    #[test]
    fn admitted_credential_resolves_to_its_own_principal_and_grants() {
        let policy = policy();
        let context = policy
            .resolve(Some("reader-secret-a"), 1_999)
            .expect("current credential resolves");
        assert_eq!(context.principal_id.as_str(), "reader-a");
        for operation in ReaderOperation::ALL {
            assert!(context.grants.allows(operation));
        }
        assert_eq!(context.credential_epoch, CredentialEpoch::new(4));
    }

    #[test]
    fn per_principal_epoch_revalidation_tracks_revocation() {
        let policy = policy();
        assert!(policy.admits(&principal("reader-a"), CredentialEpoch::new(4), 1_000));
        assert!(!policy.admits(&principal("reader-a"), CredentialEpoch::new(4), 2_000));
        assert!(!policy.admits(&principal("reader-b"), CredentialEpoch::new(9), 1_000));
        assert!(!policy.admits(&principal("reader-a"), CredentialEpoch::new(5), 1_000));
        assert_eq!(
            policy.current_grants(&principal("reader-a"), CredentialEpoch::new(4), 1_000),
            Some(ReaderGrants::reader())
        );
        assert_eq!(
            policy.current_grants(&principal("reader-b"), CredentialEpoch::new(9), 1_000),
            None
        );
    }

    #[test]
    fn debug_output_redacts_every_presented_secret() {
        let rendered = format!("{:?}", policy());
        assert!(!rendered.contains("reader-secret-a"));
        assert!(!rendered.contains("reader-secret-b"));
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn the_entry_carries_one_digest_only_token_record() {
        let entry = CredentialEntry::reader(
            "reader-secret-a",
            principal("reader-a"),
            CredentialEpoch::new(4),
        );
        assert_eq!(
            entry.scopes(),
            ScopeSet::from_scopes([Scope::MessagesRead, Scope::StatusRead])
        );
        assert_eq!(entry.source_grants(), &SourceGrantSet::All);
        assert_eq!(entry.state(), TokenState::Active);
        assert_eq!(entry.authority_generation().get(), 4);
        assert!(!format!("{:?}", entry.record()).contains("reader-secret-a"));
    }
}
