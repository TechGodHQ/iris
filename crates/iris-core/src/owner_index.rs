//! Pure trusted owner-index types and lifecycle transitions.
//!
//! The owner index is the authoritative local projection that maps one exact
//! Iris thread identity to the configured provider instances that reported it.
//! This module owns only the pure record shapes, provenance restrictions,
//! candidate-set lifecycle and closed-world certificate evaluation: it performs
//! no I/O and reads no clock. Durable locking-backed acquisition and the
//! generation-checked authoritative view live in `iris-storage`.
//!
//! Provenance is restricted to trusted Iris-controlled observations. Cursor
//! contents, thread or message identifiers, request parameters and provider
//! calls made during continuation validation can never mint owner authority.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::trusted_context::ProviderInstanceId;

/// Durable owner-index schema identifier.
pub const OWNER_INDEX_SCHEMA_VERSION: &str = "owner-index/v1";

/// Restricted provenance for one trusted owner observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnerProvenance {
    /// The server's own acquisition listing returned the thread.
    ServerAcquisition,
    /// A normalized ingest batch named the configured instance.
    IngestBatch,
    /// Explicit operator-configured instance enumeration.
    OperatorEnumeration,
}

impl OwnerProvenance {
    /// Stable provenance name for records and logs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ServerAcquisition => "server_acquisition",
            Self::IngestBatch => "ingest_batch",
            Self::OperatorEnumeration => "operator_enumeration",
        }
    }

    /// An operator assertion is trusted configuration, not exhaustive
    /// upstream observation.
    #[must_use]
    pub const fn is_exhaustive_observation(self) -> bool {
        matches!(self, Self::ServerAcquisition | Self::IngestBatch)
    }
}

/// One trusted Iris-controlled observation of a thread owner.
///
/// The constructor is the only entry point, so a caller cannot attach
/// provenance reason strings, cursor contents or request parameters to the
/// index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrustedOwnerObservation {
    thread_id: Uuid,
    instance_id: ProviderInstanceId,
    instance_incarnation: u64,
    provenance: OwnerProvenance,
}

impl TrustedOwnerObservation {
    /// Build one trusted observation from an Iris-controlled source.
    #[must_use]
    pub const fn new(
        thread_id: Uuid,
        instance_id: ProviderInstanceId,
        instance_incarnation: u64,
        provenance: OwnerProvenance,
    ) -> Self {
        Self {
            thread_id,
            instance_id,
            instance_incarnation,
            provenance,
        }
    }

    /// Exact Iris thread identity observed.
    #[must_use]
    pub const fn thread_id(&self) -> Uuid {
        self.thread_id
    }

    /// Configured provider-instance identity observed.
    #[must_use]
    pub const fn instance_id(&self) -> &ProviderInstanceId {
        &self.instance_id
    }

    /// Configuration-lifetime incarnation observed.
    #[must_use]
    pub const fn instance_incarnation(&self) -> u64 {
        self.instance_incarnation
    }

    /// Restricted provenance of the observation.
    #[must_use]
    pub const fn provenance(&self) -> OwnerProvenance {
        self.provenance
    }
}

/// Rejection from the owner-index layer.
///
/// Codes are the frozen trusted-context surface mappings; the owner-index
/// layer never invents a new surface code.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum OwnerIndexError {
    /// The index is empty, has no completed acquisition epoch, or a caller
    /// presents an epoch older than the authoritative one.
    #[error("owner index is incomplete or stale: {0}")]
    Incomplete(String),
    /// The thread has no recorded owner at a completed acquisition epoch.
    #[error("thread has no recorded owner: {0}")]
    ThreadNotFound(String),
    /// Two or more trusted observations disagree and no unique owner is
    /// certified.
    #[error("owner is ambiguous for thread {0}")]
    Ambiguous(String),
    /// One candidate exists but closed-world coverage was never certified.
    #[error("owner coverage is insufficient for thread {0}")]
    CoverageInsufficient(String),
    /// The bound instance (or its incarnation) was retired or superseded.
    #[error("owner instance is retired or superseded: {0}")]
    InstanceRetired(String),
    /// The presented owner binding does not match the resolved owner.
    #[error("owner binding does not match the resolved owner")]
    BindingMismatch,
    /// A lifecycle transition was presented out of order.
    #[error("owner index state is invalid: {0}")]
    InvalidState(String),
}

impl OwnerIndexError {
    /// Frozen stable machine-readable code for generated surfaces.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Incomplete(_) | Self::InvalidState(_) => "owner_index_incomplete",
            Self::ThreadNotFound(_) => "thread_not_found",
            Self::Ambiguous(_) => "owner_ambiguous",
            Self::CoverageInsufficient(_) => "owner_coverage_insufficient",
            Self::InstanceRetired(_) => "owner_instance_retired",
            Self::BindingMismatch => "invalid_forward_cursor",
        }
    }
}

/// One candidate owner reported by a trusted observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerCandidate {
    /// Configured provider-instance identity.
    pub instance_id: String,
    /// Configuration-lifetime incarnation.
    pub instance_incarnation: u64,
    /// Restricted provenance of the producing observation.
    pub provenance: OwnerProvenance,
    /// Monotonic index sequence that produced or last confirmed the candidate.
    pub observed_sequence: u64,
    /// Acquisition epoch that produced or last confirmed the candidate.
    pub coverage_epoch: u64,
    /// Whether the configured instance was disabled or removed.
    pub retired: bool,
}

/// Lifecycle state of one owner record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnerRecordState {
    /// Observed candidates exist but closed-world coverage was not certified.
    Candidate,
    /// A closed-world certificate established exactly one reporting instance.
    Resolved,
    /// Two or more trusted observations disagree without a superseding
    /// certificate.
    Ambiguous,
    /// Every recorded candidate belongs to a removed instance.
    Retired,
}

/// Certificate-backed owner resolution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerResolution {
    /// Resolved configured instance identity.
    pub instance_id: String,
    /// Resolved configuration-lifetime incarnation.
    pub instance_incarnation: u64,
    /// Coverage epoch of the closed-world certificate that resolved it.
    pub certificate_epoch: u64,
}

/// One thread's authoritative owner record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerRecord {
    /// Exact Iris thread identity as the sole key.
    pub thread_id: Uuid,
    /// Ordered candidate set; earlier candidates are preserved on merge.
    pub candidates: Vec<OwnerCandidate>,
    /// Monotonic record sequence of the latest applied observation.
    pub sequence: u64,
    /// Acquisition epoch of the latest applied observation.
    pub coverage_epoch: u64,
    /// Current lifecycle state.
    pub state: OwnerRecordState,
    /// Certificate-backed resolution when the state is resolved.
    pub resolution: Option<OwnerResolution>,
}

/// One configured instance identity plus incarnation in a certificate universe.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct OwnerInstanceRef {
    /// Configured provider-instance identity.
    pub instance_id: String,
    /// Configuration-lifetime incarnation.
    pub instance_incarnation: u64,
}

impl OwnerInstanceRef {
    /// Build one instance reference.
    #[must_use]
    pub fn new(instance_id: impl Into<String>, instance_incarnation: u64) -> Self {
        Self {
            instance_id: instance_id.into(),
            instance_incarnation,
        }
    }
}

/// Closed-world coverage certificate for one acquisition epoch.
///
/// The certificate is closed-world only when the covered instance set contains
/// every enabled configured instance at that epoch. A single observation, a
/// bounded list, one authorized instance or an ingest row is not a certificate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerCoverageCertificate {
    /// Acquisition epoch the certificate covers.
    pub coverage_epoch: u64,
    /// Every enabled configured instance at the certified epoch.
    pub enabled_instances: Vec<OwnerInstanceRef>,
    /// Every instance the acquisition completely covered.
    pub covered_instances: Vec<OwnerInstanceRef>,
}

impl OwnerCoverageCertificate {
    /// Build one certificate with a canonical, deduplicated instance order.
    #[must_use]
    pub fn new(
        coverage_epoch: u64,
        enabled_instances: impl IntoIterator<Item = OwnerInstanceRef>,
        covered_instances: impl IntoIterator<Item = OwnerInstanceRef>,
    ) -> Self {
        let mut enabled: Vec<_> = enabled_instances.into_iter().collect();
        let mut covered: Vec<_> = covered_instances.into_iter().collect();
        enabled.sort_unstable();
        enabled.dedup();
        covered.sort_unstable();
        covered.dedup();
        Self {
            coverage_epoch,
            enabled_instances: enabled,
            covered_instances: covered,
        }
    }

    /// Whether the covered set contains the complete enabled-instance universe.
    #[must_use]
    pub fn is_closed_world(&self) -> bool {
        let enabled: BTreeSet<&OwnerInstanceRef> = self.enabled_instances.iter().collect();
        let covered: BTreeSet<&OwnerInstanceRef> = self.covered_instances.iter().collect();
        !enabled.is_empty() && enabled.is_subset(&covered)
    }
}

/// One presented continuation binding for owner comparison.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerBinding {
    /// Bound configured instance identity.
    pub instance_id: String,
    /// Bound configuration-lifetime incarnation.
    pub instance_incarnation: u64,
}

impl OwnerBinding {
    /// Build one owner binding from an exact configured instance.
    #[must_use]
    pub fn new(instance_id: &ProviderInstanceId, instance_incarnation: u64) -> Self {
        Self {
            instance_id: instance_id.as_str().to_owned(),
            instance_incarnation,
        }
    }
}

impl From<&OwnerResolution> for OwnerBinding {
    fn from(resolution: &OwnerResolution) -> Self {
        Self {
            instance_id: resolution.instance_id.clone(),
            instance_incarnation: resolution.instance_incarnation,
        }
    }
}

/// Pure owner index: records plus the monotonic observation and coverage state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerIndex {
    records: BTreeMap<Uuid, OwnerRecord>,
    observation_sequence: u64,
    coverage_epoch: Option<u64>,
    latest_certificate: Option<OwnerCoverageCertificate>,
}

impl OwnerIndex {
    /// Empty index with no completed acquisition epoch.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Look up one exact thread identity.
    #[must_use]
    pub fn record(&self, thread_id: &Uuid) -> Option<&OwnerRecord> {
        self.records.get(thread_id)
    }

    /// All records in exact thread-identity order.
    pub fn records(&self) -> impl Iterator<Item = &OwnerRecord> {
        self.records.values()
    }

    /// Number of records in the index.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.records.len()
    }

    /// Whether the index has no records.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Latest completed acquisition epoch, or `None` for a cold/incomplete
    /// index.
    #[must_use]
    pub const fn coverage_epoch(&self) -> Option<u64> {
        self.coverage_epoch
    }

    /// Latest published closed-world certificate.
    #[must_use]
    pub const fn latest_certificate(&self) -> Option<&OwnerCoverageCertificate> {
        self.latest_certificate.as_ref()
    }

    /// Apply one trusted observation at `coverage_epoch`.
    ///
    /// Creation is idempotent: re-applying the same `(instance, incarnation)`
    /// observation confirms the existing candidate instead of creating a second
    /// one. A different observed instance or incarnation merges a new candidate
    /// while preserving the earlier candidates. A preserved candidate that
    /// reports again into a resolved record re-fences it as ambiguous at the
    /// newer epoch; only a certificate for that epoch resolves it again.
    pub fn apply_observation(
        &mut self,
        observation: &TrustedOwnerObservation,
        coverage_epoch: u64,
    ) -> Result<(), OwnerIndexError> {
        let sequence = self
            .observation_sequence
            .checked_add(1)
            .ok_or_else(|| OwnerIndexError::InvalidState("observation sequence overflow".into()))?;
        let thread_id = observation.thread_id();
        let instance_id = observation.instance_id().as_str().to_owned();
        let incarnation = observation.instance_incarnation();
        let provenance = observation.provenance();

        if let Some(record) = self.records.get_mut(&thread_id) {
            if coverage_epoch < record.coverage_epoch {
                return Err(OwnerIndexError::InvalidState(format!(
                    "observation epoch {coverage_epoch} predates record epoch {}",
                    record.coverage_epoch
                )));
            }
            let confirm_index = record.candidates.iter().position(|c| {
                c.instance_id == instance_id && c.instance_incarnation == incarnation
            });
            if let Some(index) = confirm_index {
                let candidate = &mut record.candidates[index];
                if candidate.retired {
                    return Err(OwnerIndexError::InstanceRetired(format!(
                        "{instance_id}#{incarnation}"
                    )));
                }
                candidate.observed_sequence = sequence;
                candidate.coverage_epoch = coverage_epoch;
                candidate.provenance = provenance;
                record.sequence = sequence;
                record.coverage_epoch = coverage_epoch;
                // A preserved candidate reporting into a resolved record means
                // the instances disagree at this newer epoch: mirror the
                // new-candidate branch and re-fence the record until a
                // certificate for this epoch resolves it again.
                let confirms_resolution = record.resolution.as_ref().is_some_and(|resolution| {
                    resolution.instance_id == instance_id
                        && resolution.instance_incarnation == incarnation
                });
                if record.state == OwnerRecordState::Resolved && !confirms_resolution {
                    record.state = OwnerRecordState::Ambiguous;
                    record.resolution = None;
                }
            } else {
                record.candidates.push(OwnerCandidate {
                    instance_id,
                    instance_incarnation: incarnation,
                    provenance,
                    observed_sequence: sequence,
                    coverage_epoch,
                    retired: false,
                });
                record.sequence = sequence;
                record.coverage_epoch = coverage_epoch;
                let active: BTreeSet<(String, u64)> = record
                    .candidates
                    .iter()
                    .filter(|c| !c.retired)
                    .map(|c| (c.instance_id.clone(), c.instance_incarnation))
                    .collect();
                if active.len() > 1 {
                    record.state = OwnerRecordState::Ambiguous;
                } else {
                    record.state = OwnerRecordState::Candidate;
                }
                record.resolution = None;
            }
        } else {
            self.records.insert(
                thread_id,
                OwnerRecord {
                    thread_id,
                    candidates: vec![OwnerCandidate {
                        instance_id,
                        instance_incarnation: incarnation,
                        provenance,
                        observed_sequence: sequence,
                        coverage_epoch,
                        retired: false,
                    }],
                    sequence,
                    coverage_epoch,
                    state: OwnerRecordState::Candidate,
                    resolution: None,
                },
            );
        }
        self.observation_sequence = sequence;
        Ok(())
    }

    /// Mark one acquisition epoch complete.
    ///
    /// Until this succeeds, validations see no known acquisition epoch and fail
    /// closed with the incomplete-index error. An incomplete acquisition may
    /// persist observations without making them authoritative.
    pub fn complete_acquisition(&mut self, coverage_epoch: u64) -> Result<(), OwnerIndexError> {
        if coverage_epoch == 0 {
            return Err(OwnerIndexError::InvalidState(
                "coverage epoch must be positive".into(),
            ));
        }
        if let Some(current) = self.coverage_epoch
            && coverage_epoch < current
        {
            return Err(OwnerIndexError::InvalidState(format!(
                "completed epoch {coverage_epoch} predates epoch {current}"
            )));
        }
        if let Some(highest_record_epoch) = self.records.values().map(|r| r.coverage_epoch).max()
            && highest_record_epoch > coverage_epoch
        {
            return Err(OwnerIndexError::InvalidState(format!(
                "record epoch {highest_record_epoch} exceeds completed epoch {coverage_epoch}"
            )));
        }
        self.coverage_epoch = Some(coverage_epoch);
        Ok(())
    }

    /// Retire every candidate belonging to `instance_id` in the same epoch.
    ///
    /// Returns the number of candidates retired. A record with no remaining
    /// active candidate becomes retired; a record with remaining candidates
    /// loses any resolution that pointed at the removed instance.
    pub fn retire_instance(
        &mut self,
        instance_id: &ProviderInstanceId,
        coverage_epoch: u64,
    ) -> Result<usize, OwnerIndexError> {
        if let Some(current) = self.coverage_epoch
            && coverage_epoch < current
        {
            return Err(OwnerIndexError::InvalidState(format!(
                "retirement epoch {coverage_epoch} predates completed epoch {current}"
            )));
        }
        let target = instance_id.as_str();
        let mut retired_count = 0_usize;
        for record in self.records.values_mut() {
            let mut touched = false;
            for candidate in &mut record.candidates {
                if candidate.instance_id == target && !candidate.retired {
                    candidate.retired = true;
                    candidate.coverage_epoch = coverage_epoch;
                    retired_count += 1;
                    touched = true;
                }
            }
            if !touched {
                continue;
            }
            record.coverage_epoch = coverage_epoch;
            let active: BTreeSet<(String, u64)> = record
                .candidates
                .iter()
                .filter(|c| !c.retired)
                .map(|c| (c.instance_id.clone(), c.instance_incarnation))
                .collect();
            if active.is_empty() {
                record.state = OwnerRecordState::Retired;
                record.resolution = None;
            } else {
                let resolution_still_active = record.resolution.as_ref().is_some_and(|r| {
                    active.contains(&(r.instance_id.clone(), r.instance_incarnation))
                });
                if !resolution_still_active {
                    record.resolution = None;
                    record.state = if active.len() > 1 {
                        OwnerRecordState::Ambiguous
                    } else {
                        OwnerRecordState::Candidate
                    };
                }
            }
        }
        Ok(retired_count)
    }

    /// Apply one closed-world coverage certificate.
    ///
    /// Only records whose latest observation is at the certified epoch are
    /// considered. The reporting set is the non-retired candidates last
    /// observed at exactly the certified epoch: a record with exactly one
    /// reporting candidate inside the certified universe is promoted to
    /// resolved, a record with two or more reporting candidates is fenced as
    /// ambiguous, and superseded candidates from earlier epochs are preserved
    /// without erasing them. Returns the thread identities that became resolved.
    pub fn apply_certificate(
        &mut self,
        certificate: &OwnerCoverageCertificate,
    ) -> Result<Vec<Uuid>, OwnerIndexError> {
        if !certificate.is_closed_world() {
            return Err(OwnerIndexError::CoverageInsufficient(
                "certificate does not cover the enabled-instance universe".into(),
            ));
        }
        let Some(completed_epoch) = self.coverage_epoch else {
            return Err(OwnerIndexError::Incomplete(
                "no completed acquisition epoch for certificate".into(),
            ));
        };
        if certificate.coverage_epoch > completed_epoch {
            return Err(OwnerIndexError::Incomplete(format!(
                "certificate epoch {} exceeds completed epoch {completed_epoch}",
                certificate.coverage_epoch
            )));
        }
        let enabled: BTreeSet<&OwnerInstanceRef> = certificate.enabled_instances.iter().collect();
        let mut resolved = Vec::new();
        for (thread_id, record) in &mut self.records {
            if record.coverage_epoch != certificate.coverage_epoch {
                continue;
            }
            let reporting: BTreeSet<(String, u64)> = record
                .candidates
                .iter()
                .filter(|candidate| {
                    !candidate.retired && candidate.coverage_epoch == certificate.coverage_epoch
                })
                .map(|candidate| {
                    (
                        candidate.instance_id.clone(),
                        candidate.instance_incarnation,
                    )
                })
                .collect();
            if reporting.len() > 1 {
                record.state = OwnerRecordState::Ambiguous;
                record.resolution = None;
                continue;
            }
            let Some((instance_id, incarnation)) = reporting.into_iter().next() else {
                continue;
            };
            let reference = OwnerInstanceRef {
                instance_id: instance_id.clone(),
                instance_incarnation: incarnation,
            };
            if enabled.contains(&reference) {
                record.state = OwnerRecordState::Resolved;
                record.resolution = Some(OwnerResolution {
                    instance_id,
                    instance_incarnation: incarnation,
                    certificate_epoch: certificate.coverage_epoch,
                });
                resolved.push(*thread_id);
            }
        }
        self.latest_certificate = Some(certificate.clone());
        Ok(resolved)
    }

    /// Validate one thread's owner stage without any provider I/O.
    ///
    /// When `binding` is present, the resolved owner must match it exactly. A
    /// binding to a retired instance yields the retired-instance error; any
    /// other stale binding yields the frozen cursor-binding rejection. A
    /// resolution whose certificate predates the record's coverage epoch is not
    /// authoritative regardless of the candidate set, because unique resolution
    /// requires a certificate for the record's own epoch.
    pub fn validate_owner(
        &self,
        thread_id: &Uuid,
        binding: Option<&OwnerBinding>,
    ) -> Result<OwnerResolution, OwnerIndexError> {
        let Some(completed_epoch) = self.coverage_epoch else {
            return Err(OwnerIndexError::Incomplete(
                "owner index has no completed acquisition epoch".into(),
            ));
        };
        let record = self
            .records
            .get(thread_id)
            .ok_or_else(|| OwnerIndexError::ThreadNotFound(thread_id.to_string()))?;
        let resolution = match record.state {
            OwnerRecordState::Candidate => {
                return Err(OwnerIndexError::CoverageInsufficient(thread_id.to_string()));
            }
            OwnerRecordState::Ambiguous => {
                return Err(OwnerIndexError::Ambiguous(thread_id.to_string()));
            }
            OwnerRecordState::Retired => {
                return Err(OwnerIndexError::InstanceRetired(thread_id.to_string()));
            }
            OwnerRecordState::Resolved => record.resolution.clone().ok_or_else(|| {
                OwnerIndexError::InvalidState("resolved record has no resolution".into())
            })?,
        };
        if resolution.certificate_epoch > completed_epoch {
            return Err(OwnerIndexError::Incomplete(
                "resolution certificate epoch is not authoritative".into(),
            ));
        }
        if resolution.certificate_epoch < record.coverage_epoch {
            return Err(OwnerIndexError::CoverageInsufficient(thread_id.to_string()));
        }
        if let Some(binding) = binding
            && (binding.instance_id != resolution.instance_id
                || binding.instance_incarnation != resolution.instance_incarnation)
        {
            let retired = record.candidates.iter().any(|candidate| {
                candidate.retired
                    && candidate.instance_id == binding.instance_id
                    && candidate.instance_incarnation == binding.instance_incarnation
            });
            return Err(if retired {
                OwnerIndexError::InstanceRetired(binding.instance_id.clone())
            } else {
                OwnerIndexError::BindingMismatch
            });
        }
        Ok(resolution)
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use uuid::Uuid;

    use super::{
        OwnerBinding, OwnerCoverageCertificate, OwnerIndex, OwnerIndexError, OwnerInstanceRef,
        OwnerProvenance, OwnerRecordState, OwnerResolution, TrustedOwnerObservation,
    };
    use crate::trusted_context::ProviderInstanceId;

    fn instance(value: &str) -> ProviderInstanceId {
        ProviderInstanceId::new(value).expect("valid instance")
    }

    fn observation(
        thread_id: Uuid,
        instance_id: &ProviderInstanceId,
        incarnation: u64,
        provenance: OwnerProvenance,
    ) -> TrustedOwnerObservation {
        TrustedOwnerObservation::new(thread_id, instance_id.clone(), incarnation, provenance)
    }

    fn closed_world(
        epoch: u64,
        enabled: &[(&ProviderInstanceId, u64)],
        covered: &[(&ProviderInstanceId, u64)],
    ) -> OwnerCoverageCertificate {
        let enabled: Vec<_> = enabled
            .iter()
            .map(|(instance_id, incarnation)| {
                OwnerInstanceRef::new(instance_id.as_str(), *incarnation)
            })
            .collect();
        let covered: Vec<_> = covered
            .iter()
            .map(|(instance_id, incarnation)| {
                OwnerInstanceRef::new(instance_id.as_str(), *incarnation)
            })
            .collect();
        OwnerCoverageCertificate::new(epoch, enabled, covered)
    }

    fn candidate(thread_id: Uuid, instance_id: &ProviderInstanceId) -> TrustedOwnerObservation {
        observation(
            thread_id,
            instance_id,
            1,
            OwnerProvenance::ServerAcquisition,
        )
    }

    #[test]
    fn tc_13_create_idempotent() {
        let mut index = OwnerIndex::new();
        let thread_id = Uuid::new_v4();
        let primary = instance("primary");
        let observation = candidate(thread_id, &primary);

        index.apply_observation(&observation, 1).expect("create");
        let record = index.record(&thread_id).expect("record");
        assert_eq!(record.state, OwnerRecordState::Candidate);
        assert_eq!(record.candidates.len(), 1);
        assert_eq!(record.sequence, 1);
        assert_eq!(record.candidates[0].instance_id, "primary");
        assert_eq!(record.candidates[0].instance_incarnation, 1);
        assert_eq!(
            record.candidates[0].provenance,
            OwnerProvenance::ServerAcquisition
        );
        assert_eq!(
            index.coverage_epoch(),
            None,
            "observation alone is not readiness"
        );

        index.apply_observation(&observation, 1).expect("confirm");
        let record = index.record(&thread_id).expect("record");
        assert_eq!(record.candidates.len(), 1, "no duplicate candidate");
        assert_eq!(record.sequence, 2, "confirmation advances the sequence");
        assert_eq!(record.state, OwnerRecordState::Candidate);
    }

    #[test]
    fn tc_14_update_merges() {
        let mut index = OwnerIndex::new();
        let thread_id = Uuid::new_v4();
        let primary = instance("primary");
        let secondary = instance("secondary");
        index
            .apply_observation(&candidate(thread_id, &primary), 1)
            .expect("first owner");
        index
            .apply_observation(&candidate(thread_id, &secondary), 2)
            .expect("second owner");

        let record = index.record(&thread_id).expect("record");
        assert_eq!(record.candidates.len(), 2);
        assert_eq!(record.sequence, 2);
        assert_eq!(record.state, OwnerRecordState::Ambiguous);
        assert_eq!(record.candidates[0].instance_id, "primary");
        assert_eq!(record.candidates[1].instance_id, "secondary");
        assert_eq!(record.resolution, None);
        index.complete_acquisition(2).expect("complete acquisition");
        assert_eq!(
            index
                .validate_owner(&thread_id, None)
                .expect_err("ambiguity rejects")
                .code(),
            "owner_ambiguous"
        );
    }

    #[test]
    fn tc_24_collision_isolation() {
        let mut index = OwnerIndex::new();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let primary = instance("primary");
        index
            .apply_observation(&candidate(first, &primary), 1)
            .expect("first thread");
        index
            .apply_observation(&candidate(second, &primary), 1)
            .expect("second thread");
        index.complete_acquisition(1).expect("complete");

        assert_eq!(index.len(), 2);
        assert_eq!(index.record(&first).expect("first").thread_id, first);
        assert_eq!(index.record(&second).expect("second").thread_id, second);
        assert_eq!(
            index
                .validate_owner(&first, None)
                .expect_err("uncertified")
                .code(),
            "owner_coverage_insufficient"
        );
        assert_eq!(
            index
                .validate_owner(&second, None)
                .expect_err("uncertified")
                .code(),
            "owner_coverage_insufficient"
        );
        assert!(index.record(&Uuid::new_v4()).is_none());
    }

    #[test]
    fn tc_29_certificate_resolution() {
        let mut index = OwnerIndex::new();
        let thread_id = Uuid::new_v4();
        let primary = instance("primary");
        index
            .apply_observation(&candidate(thread_id, &primary), 1)
            .expect("observe");
        index.complete_acquisition(1).expect("complete");
        let certificate = closed_world(1, &[(&primary, 1)], &[(&primary, 1)]);
        let resolved = index.apply_certificate(&certificate).expect("certificate");
        assert_eq!(resolved, vec![thread_id]);

        let record = index.record(&thread_id).expect("record");
        assert_eq!(record.state, OwnerRecordState::Resolved);
        assert_eq!(
            record.resolution.as_ref().expect("resolution").instance_id,
            "primary"
        );
        assert_eq!(
            record
                .resolution
                .as_ref()
                .expect("resolution")
                .certificate_epoch,
            1
        );
        let binding = OwnerBinding::new(&primary, 1);
        let resolution = index
            .validate_owner(&thread_id, Some(&binding))
            .expect("owner stage passes");
        assert_eq!(resolution.instance_id, "primary");
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&primary, 2)))
                .expect_err("stale incarnation"),
            OwnerIndexError::BindingMismatch
        );
    }

    #[test]
    fn lifecycle_retirement() {
        let mut index = OwnerIndex::new();
        let thread_id = Uuid::new_v4();
        let primary = instance("primary");
        index
            .apply_observation(&candidate(thread_id, &primary), 1)
            .expect("observe");
        index.complete_acquisition(1).expect("complete");
        index
            .apply_certificate(&closed_world(1, &[(&primary, 1)], &[(&primary, 1)]))
            .expect("resolve");

        let retired = index.retire_instance(&primary, 2).expect("retire instance");
        assert_eq!(retired, 1);
        let record = index.record(&thread_id).expect("record");
        assert_eq!(record.state, OwnerRecordState::Retired);
        assert_eq!(record.resolution, None);
        assert_eq!(
            index
                .validate_owner(&thread_id, None)
                .expect_err("retired")
                .code(),
            "owner_instance_retired"
        );
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&primary, 1)))
                .expect_err("bound to retired")
                .code(),
            "owner_instance_retired"
        );

        let survivor = Uuid::new_v4();
        let secondary = instance("secondary");
        index
            .apply_observation(&candidate(survivor, &secondary), 3)
            .expect("survivor observes again");
        index
            .complete_acquisition(3)
            .expect("complete greater epoch");
        let record = index.record(&survivor).expect("survivor record");
        assert_eq!(record.state, OwnerRecordState::Candidate);
    }

    #[test]
    fn certificate_insufficiency_vs_ambiguity() {
        let mut index = OwnerIndex::new();
        let thread_id = Uuid::new_v4();
        let primary = instance("primary");
        index
            .apply_observation(&candidate(thread_id, &primary), 1)
            .expect("observe");
        index.complete_acquisition(1).expect("complete");
        assert_eq!(
            index
                .validate_owner(&thread_id, None)
                .expect_err("single candidate without certificate")
                .code(),
            "owner_coverage_insufficient"
        );
        assert_ne!(
            OwnerIndexError::CoverageInsufficient(thread_id.to_string()).code(),
            OwnerIndexError::Ambiguous(thread_id.to_string()).code()
        );

        let partial = closed_world(1, &[(&primary, 1)], &[]);
        assert_eq!(
            index
                .apply_certificate(&partial)
                .expect_err("partial certificate is not closed-world"),
            OwnerIndexError::CoverageInsufficient(
                "certificate does not cover the enabled-instance universe".into()
            )
        );

        let second = instance("secondary");
        let ambiguous_thread = Uuid::new_v4();
        index
            .apply_observation(&candidate(ambiguous_thread, &primary), 2)
            .expect("observe primary");
        index
            .apply_observation(&candidate(ambiguous_thread, &second), 2)
            .expect("observe secondary");
        index.complete_acquisition(2).expect("complete");
        assert_eq!(
            index
                .validate_owner(&ambiguous_thread, None)
                .expect_err("ambiguous")
                .code(),
            "owner_ambiguous"
        );
        let certificate = closed_world(
            2,
            &[(&primary, 1), (&second, 1)],
            &[(&primary, 1), (&second, 1)],
        );
        index.apply_certificate(&certificate).expect("fence");
        let record = index.record(&ambiguous_thread).expect("record");
        assert_eq!(record.state, OwnerRecordState::Ambiguous);
        assert_eq!(
            record.candidates.len(),
            2,
            "certificate never erases candidates"
        );
    }

    #[test]
    fn cold_start_is_incomplete_and_unknown_thread_is_not_found() {
        let index = OwnerIndex::new();
        let thread_id = Uuid::new_v4();
        assert_eq!(
            index
                .validate_owner(&thread_id, None)
                .expect_err("cold index")
                .code(),
            "owner_index_incomplete"
        );

        let mut index = OwnerIndex::new();
        let known = Uuid::new_v4();
        let primary = instance("primary");
        index
            .apply_observation(&candidate(known, &primary), 1)
            .expect("observe");
        index.complete_acquisition(1).expect("complete");
        assert_eq!(
            index
                .validate_owner(&Uuid::new_v4(), None)
                .expect_err("unknown thread")
                .code(),
            "thread_not_found"
        );
    }

    #[test]
    fn certificate_resolves_superseded_ambiguity() {
        let mut index = OwnerIndex::new();
        let thread_id = Uuid::new_v4();
        let primary = instance("primary");
        let secondary = instance("secondary");

        index
            .apply_observation(&candidate(thread_id, &primary), 1)
            .expect("epoch 1 primary reports");
        index
            .apply_observation(&candidate(thread_id, &secondary), 2)
            .expect("epoch 2 secondary reports");
        let record = index.record(&thread_id).expect("record");
        assert_eq!(record.state, OwnerRecordState::Ambiguous);
        assert_eq!(record.candidates.len(), 2);

        index
            .apply_observation(&candidate(thread_id, &primary), 3)
            .expect("epoch 3 primary reports again");
        index.complete_acquisition(3).expect("complete epoch 3");
        let certificate = closed_world(
            3,
            &[(&primary, 1), (&secondary, 1)],
            &[(&primary, 1), (&secondary, 1)],
        );
        let resolved = index
            .apply_certificate(&certificate)
            .expect("epoch 3 closed-world certificate");
        assert_eq!(resolved, vec![thread_id]);

        let record = index.record(&thread_id).expect("record");
        assert_eq!(record.state, OwnerRecordState::Resolved);
        let resolution = record.resolution.as_ref().expect("resolution");
        assert_eq!(resolution.instance_id, "primary");
        assert_eq!(resolution.certificate_epoch, 3);
        assert_eq!(
            record.candidates.len(),
            2,
            "superseded candidate is preserved"
        );
        assert!(
            record
                .candidates
                .iter()
                .any(|candidate| candidate.instance_id == "secondary" && !candidate.retired),
            "superseded candidate is neither erased nor retired"
        );
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&primary, 1)))
                .expect("resolved to the reporting instance")
                .instance_id,
            "primary"
        );
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&secondary, 1)))
                .expect_err("superseded binding is rejected"),
            OwnerIndexError::BindingMismatch
        );
    }

    #[test]
    fn preserved_candidate_report_refences_resolved_record() {
        let mut index = OwnerIndex::new();
        let thread_id = Uuid::new_v4();
        let primary = instance("primary");
        let secondary = instance("secondary");

        index
            .apply_observation(&candidate(thread_id, &primary), 1)
            .expect("epoch 1 primary reports");
        index
            .apply_observation(&candidate(thread_id, &secondary), 1)
            .expect("epoch 1 secondary reports");
        assert_eq!(
            index.record(&thread_id).expect("record").state,
            OwnerRecordState::Ambiguous
        );

        index
            .apply_observation(&candidate(thread_id, &primary), 2)
            .expect("epoch 2 primary reports again");
        index.complete_acquisition(2).expect("complete epoch 2");
        assert_eq!(
            index
                .apply_certificate(&closed_world(
                    2,
                    &[(&primary, 1), (&secondary, 1)],
                    &[(&primary, 1), (&secondary, 1)],
                ))
                .expect("epoch 2 certificate"),
            vec![thread_id]
        );
        let record = index.record(&thread_id).expect("record");
        assert_eq!(record.state, OwnerRecordState::Resolved);
        assert_eq!(
            record.resolution.as_ref().expect("resolution").instance_id,
            "primary"
        );

        index
            .apply_observation(&candidate(thread_id, &secondary), 3)
            .expect("epoch 3 preserved secondary reports again");
        index.complete_acquisition(3).expect("complete epoch 3");
        let record = index.record(&thread_id).expect("record");
        assert_eq!(
            record.state,
            OwnerRecordState::Ambiguous,
            "a preserved candidate's report re-fences the resolved record"
        );
        assert_eq!(record.coverage_epoch, 3);
        assert_eq!(record.resolution, None);
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&primary, 1)))
                .expect_err("stale resolution is ambiguous before the epoch-3 certificate")
                .code(),
            "owner_ambiguous"
        );

        assert_eq!(
            index
                .apply_certificate(&closed_world(
                    3,
                    &[(&primary, 1), (&secondary, 1)],
                    &[(&primary, 1), (&secondary, 1)],
                ))
                .expect("epoch 3 certificate"),
            vec![thread_id]
        );
        let record = index.record(&thread_id).expect("record");
        assert_eq!(record.state, OwnerRecordState::Resolved);
        let resolution = record.resolution.as_ref().expect("resolution");
        assert_eq!(resolution.instance_id, "secondary");
        assert_eq!(resolution.certificate_epoch, 3);
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&secondary, 1)))
                .expect("epoch-3 certificate resolves to secondary")
                .instance_id,
            "secondary"
        );
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&primary, 1)))
                .expect_err("superseded binding is rejected"),
            OwnerIndexError::BindingMismatch
        );
    }

    #[test]
    fn resolution_requires_certificate_at_the_record_epoch() {
        let mut index = OwnerIndex::new();
        let thread_id = Uuid::new_v4();
        let primary = instance("primary");
        let secondary = instance("secondary");

        index
            .apply_observation(&candidate(thread_id, &primary), 1)
            .expect("epoch 1 primary reports");
        index
            .apply_observation(&candidate(thread_id, &secondary), 1)
            .expect("epoch 1 secondary reports");
        index
            .apply_observation(&candidate(thread_id, &primary), 2)
            .expect("epoch 2 primary reports again");
        index.complete_acquisition(2).expect("complete epoch 2");
        index
            .apply_certificate(&closed_world(
                2,
                &[(&primary, 1), (&secondary, 1)],
                &[(&primary, 1), (&secondary, 1)],
            ))
            .expect("epoch 2 certificate resolves primary");
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&primary, 1)))
                .expect("epoch-2 certificate validates at epoch 2")
                .certificate_epoch,
            2
        );

        index
            .apply_observation(&candidate(thread_id, &primary), 3)
            .expect("epoch 3 primary confirms");
        index.complete_acquisition(3).expect("complete epoch 3");
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&primary, 1)))
                .expect_err("resolution certificate predates the record epoch")
                .code(),
            "owner_coverage_insufficient"
        );

        index
            .apply_certificate(&closed_world(
                3,
                &[(&primary, 1), (&secondary, 1)],
                &[(&primary, 1), (&secondary, 1)],
            ))
            .expect("epoch 3 certificate resolves primary again");
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&primary, 1)))
                .expect("current-epoch certificate validates")
                .certificate_epoch,
            3
        );
    }

    #[test]
    fn lone_candidate_confirmation_requires_current_epoch_certificate() {
        let mut index = OwnerIndex::new();
        let thread_id = Uuid::new_v4();
        let primary = instance("primary");

        index
            .apply_observation(&candidate(thread_id, &primary), 1)
            .expect("epoch 1 primary reports");
        index.complete_acquisition(1).expect("complete epoch 1");
        index
            .apply_certificate(&closed_world(1, &[(&primary, 1)], &[(&primary, 1)]))
            .expect("epoch 1 certificate resolves primary");
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&primary, 1)))
                .expect("epoch-1 certificate validates at epoch 1")
                .certificate_epoch,
            1
        );

        index
            .apply_observation(&candidate(thread_id, &primary), 2)
            .expect("epoch 2 primary confirms");
        index.complete_acquisition(2).expect("complete epoch 2");
        assert_eq!(
            index.record(&thread_id).expect("record").state,
            OwnerRecordState::Resolved,
            "a lone confirming candidate keeps the record resolved"
        );
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&primary, 1)))
                .expect_err("a lone confirmation still needs a certificate at the record epoch")
                .code(),
            "owner_coverage_insufficient"
        );

        index
            .apply_certificate(&closed_world(2, &[(&primary, 1)], &[(&primary, 1)]))
            .expect("epoch 2 certificate resolves primary again");
        assert_eq!(
            index
                .validate_owner(&thread_id, Some(&OwnerBinding::new(&primary, 1)))
                .expect("current-epoch certificate validates")
                .certificate_epoch,
            2
        );
    }

    #[test]
    fn validation_api_is_structurally_provider_free() {
        // Zero provider I/O is structural, not observed through a counter:
        // every validation entry point takes only an exact thread identity and
        // an optional owner binding. There is no provider parameter, handle or
        // callback on the owner-index API that could be wired to a listing.
        type ApplyCertificateFn =
            fn(&mut OwnerIndex, &OwnerCoverageCertificate) -> Result<Vec<Uuid>, OwnerIndexError>;
        type ValidateOwnerFn = fn(
            &OwnerIndex,
            &Uuid,
            Option<&OwnerBinding>,
        ) -> Result<OwnerResolution, OwnerIndexError>;

        let _: ApplyCertificateFn = OwnerIndex::apply_certificate;
        let _: ValidateOwnerFn = OwnerIndex::validate_owner;
    }
}
