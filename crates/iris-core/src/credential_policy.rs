//! Pure deployment-policy credential resolution.
//!
//! A [`CredentialPolicy`] is the deployment's protected credential table. It is
//! pure and zero-I/O: the caller supplies both the presented credential and the
//! current Unix time, so resolution never reads ambient environment variables,
//! shared process state or a clock. The resolved shape and the frozen rejection
//! codes come from [`crate::trusted_context`], which is COD-493's contract
//! surface for the resolved or rejected outcome.
//!
//! The table is the "independently protected deployment policy" the per-surface
//! authentication adapters verify against. Issuance, revocation interfaces and
//! credential provisioning are COD-493 work and are not implemented here: this
//! module only resolves a credential that policy already admits.

use std::fmt;

use crate::trusted_context::{
    CredentialEpoch, CredentialRejection, PrincipalContext, PrincipalId, PrincipalResolution,
    ReaderGrants,
};

/// Compare two secret strings without an early exit.
///
/// The length difference is folded into the accumulator and the comparison walks
/// the longer input, so equal-length mismatches and length mismatches cost the
/// same number of iterations.
fn constant_time_eq(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    let mut difference = u8::from(left.len() != right.len());
    let longest = left.len().max(right.len());
    for index in 0..longest {
        let left_byte = left.get(index).copied().unwrap_or(0);
        let right_byte = right.get(index).copied().unwrap_or(0);
        difference |= left_byte ^ right_byte;
    }
    difference == 0
}

/// One credential the deployment policy admits.
///
/// The presented secret is never rendered: [`fmt::Debug`] redacts it, and no
/// accessor returns it.
#[derive(Clone, PartialEq, Eq)]
pub struct CredentialEntry {
    secret: String,
    principal_id: PrincipalId,
    grants: ReaderGrants,
    credential_epoch: CredentialEpoch,
    not_before_unix: Option<u64>,
    not_after_unix: Option<u64>,
    revoked: bool,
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
        Self {
            secret: secret.into(),
            principal_id,
            grants,
            credential_epoch,
            not_before_unix: None,
            not_after_unix: None,
            revoked: false,
        }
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
        self.not_before_unix = Some(not_before_unix);
        self
    }

    /// Refuse the credential at or after this Unix time (expired).
    #[must_use]
    pub const fn with_not_after(mut self, not_after_unix: u64) -> Self {
        self.not_after_unix = Some(not_after_unix);
        self
    }

    /// Mark the credential revoked or superseded.
    #[must_use]
    pub const fn revoked(mut self) -> Self {
        self.revoked = true;
        self
    }

    /// The principal this credential resolves to.
    #[must_use]
    pub const fn principal_id(&self) -> &PrincipalId {
        &self.principal_id
    }

    /// The opaque credential generation.
    #[must_use]
    pub const fn credential_epoch(&self) -> CredentialEpoch {
        self.credential_epoch
    }

    /// The enumerated grants this credential carries.
    #[must_use]
    pub const fn grants(&self) -> ReaderGrants {
        self.grants
    }

    fn matches(&self, presented: &str) -> bool {
        constant_time_eq(&self.secret, presented)
    }

    fn is_current(&self, now_unix: u64) -> bool {
        !self.revoked
            && self
                .not_before_unix
                .is_none_or(|not_before| now_unix >= not_before)
            && self
                .not_after_unix
                .is_none_or(|not_after| now_unix < not_after)
    }
}

impl fmt::Debug for CredentialEntry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CredentialEntry")
            .field("secret", &"<redacted>")
            .field("principal_id", &self.principal_id)
            .field("grants", &self.grants)
            .field("credential_epoch", &"<opaque>")
            .field("not_before_unix", &self.not_before_unix)
            .field("not_after_unix", &self.not_after_unix)
            .field("revoked", &self.revoked)
            .finish()
    }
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
        if !entry.is_current(now_unix) {
            return Err(CredentialRejection::RevokedOrExpired);
        }
        Ok(PrincipalContext::new(
            entry.principal_id.clone(),
            entry.grants,
            entry.credential_epoch,
        ))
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
            entry.principal_id == *principal_id
                && entry.credential_epoch == credential_epoch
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
                entry.principal_id == *principal_id
                    && entry.credential_epoch == credential_epoch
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
}
