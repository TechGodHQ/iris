//! Durable, locking-backed owner-index store and authoritative in-process view.
//!
//! One JSON snapshot per data root is published through an atomic rename while
//! an `fs2` advisory lock (the same durability pattern as the ingest store and
//! the audit log) serializes independent processes. The snapshot carries the
//! coverage epoch and a monotonic generation, so every surface hosted in one
//! process, and every local process sharing the data root, reads one
//! authoritative owner view.
//!
//! Validation never performs provider I/O. A cold or incomplete index, a stale
//! process-local cache and a regressed generation all fail closed with the
//! incomplete-index error instead of rebuilding ownership from providers.

use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::Mutex,
};

use fs2::FileExt;
use iris_core::{
    IrisError, OwnerBinding, OwnerCoverageCertificate, OwnerIndex, OwnerIndexError,
    OwnerResolution, ProviderInstanceId, Result, TrustedOwnerObservation,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Durable owner-index snapshot schema identifier.
pub const OWNER_INDEX_STATE_SCHEMA_VERSION: &str = "owner-index-state/v1";

/// Published owner-index state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct OwnerIndexState {
    schema_version: Option<String>,
    generation: u64,
    index: OwnerIndex,
}

impl Default for OwnerIndexState {
    fn default() -> Self {
        Self {
            schema_version: None,
            generation: 0,
            index: OwnerIndex::new(),
        }
    }
}

/// One durable owner-index snapshot read at an exact generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerIndexSnapshot {
    /// Monotonic publication generation.
    pub generation: u64,
    /// Authoritative index content at that generation.
    pub index: OwnerIndex,
}

impl OwnerIndexSnapshot {
    /// Latest completed acquisition epoch, or `None` for a cold/incomplete
    /// index.
    #[must_use]
    pub const fn coverage_epoch(&self) -> Option<u64> {
        self.index.coverage_epoch()
    }
}

/// One acquisition transaction applied under the exclusive lock.
#[derive(Debug, Clone)]
pub struct OwnerAcquisition {
    coverage_epoch: u64,
    complete: bool,
    observations: Vec<TrustedOwnerObservation>,
    certificate: Option<OwnerCoverageCertificate>,
}

impl OwnerAcquisition {
    /// Start an acquisition at `coverage_epoch`.
    #[must_use]
    pub const fn new(coverage_epoch: u64) -> Self {
        Self {
            coverage_epoch,
            complete: false,
            observations: Vec::new(),
            certificate: None,
        }
    }

    /// Add one trusted observation to the acquisition.
    #[must_use]
    pub fn with_observation(mut self, observation: TrustedOwnerObservation) -> Self {
        self.observations.push(observation);
        self
    }

    /// Mark the acquisition as complete over the configured instance universe.
    #[must_use]
    pub const fn complete(mut self) -> Self {
        self.complete = true;
        self
    }

    /// Attach the certificate published with a complete acquisition.
    #[must_use]
    pub fn with_certificate(mut self, certificate: OwnerCoverageCertificate) -> Self {
        self.certificate = Some(certificate);
        self
    }

    /// Acquisition epoch.
    #[must_use]
    pub const fn coverage_epoch(&self) -> u64 {
        self.coverage_epoch
    }

    /// Whether the acquisition is complete.
    #[must_use]
    pub const fn is_complete(&self) -> bool {
        self.complete
    }
}

/// A durable owner-index store rooted at one filesystem directory.
#[derive(Debug, Clone)]
pub struct LocalFsOwnerIndexStore {
    root: PathBuf,
}

impl LocalFsOwnerIndexStore {
    /// Create a store rooted at `root`. The directory is created lazily.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    fn state_path(&self) -> PathBuf {
        self.root.join("owner-index.json")
    }

    fn lock_path(&self) -> PathBuf {
        self.root.join("owner-index.lock")
    }

    fn lock(&self, exclusive: bool) -> Result<File> {
        fs::create_dir_all(&self.root)
            .map_err(|error| IrisError::Storage(format!("create owner-index root: {error}")))?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(self.lock_path())
            .map_err(|error| IrisError::Storage(format!("open owner-index lock: {error}")))?;
        let result = if exclusive {
            file.lock_exclusive()
        } else {
            file.lock_shared()
        };
        result.map_err(|error| IrisError::Storage(format!("lock owner-index state: {error}")))?;
        Ok(file)
    }

    fn read_state_locked(&self) -> Result<OwnerIndexState> {
        let path = self.state_path();
        match fs::read(&path) {
            Ok(bytes) => {
                let state: OwnerIndexState = serde_json::from_slice(&bytes).map_err(|error| {
                    IrisError::Serialization(format!("decode owner-index state: {error}"))
                })?;
                if let Some(version) = state.schema_version.as_deref()
                    && version != OWNER_INDEX_STATE_SCHEMA_VERSION
                {
                    return Err(IrisError::Storage(format!(
                        "unsupported owner-index schema version: {version}"
                    )));
                }
                Ok(state)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                Ok(OwnerIndexState::default())
            }
            Err(error) => Err(IrisError::Storage(format!(
                "read owner-index state: {error}"
            ))),
        }
    }

    /// Read the authoritative snapshot under a shared lock.
    ///
    /// A missing state file is a valid cold start: generation 1 is not invented
    /// and the index has no completed acquisition epoch.
    pub fn read_snapshot(&self) -> Result<OwnerIndexSnapshot> {
        let lock = self.lock(false)?;
        let result = self.read_state_locked();
        let _ = FileExt::unlock(&lock);
        result.map(|state| OwnerIndexSnapshot {
            generation: state.generation,
            index: state.index,
        })
    }

    /// Apply one mutation under the exclusive lock and publish the result.
    ///
    /// The closure runs against the latest durable state, so concurrent writers
    /// in other processes cannot fork the index. A failed closure publishes
    /// nothing.
    fn update<T>(
        &self,
        apply: impl FnOnce(&mut OwnerIndexState) -> Result<T>,
    ) -> Result<(T, OwnerIndexSnapshot)> {
        let lock = self.lock(true)?;
        let result = (|| {
            let mut state = self.read_state_locked()?;
            let value = apply(&mut state)?;
            state.generation = state.generation.saturating_add(1);
            state.schema_version = Some(OWNER_INDEX_STATE_SCHEMA_VERSION.to_owned());
            self.write_state_atomically(&state)?;
            Ok((
                value,
                OwnerIndexSnapshot {
                    generation: state.generation,
                    index: state.index,
                },
            ))
        })();
        let _ = FileExt::unlock(&lock);
        result
    }

    fn write_state_atomically(&self, state: &OwnerIndexState) -> Result<()> {
        let path = self.state_path();
        let bytes = serde_json::to_vec(state)
            .map_err(|error| IrisError::Serialization(error.to_string()))?;
        let temporary = self
            .root
            .join(format!(".owner-index.{}.tmp", std::process::id()));
        let mut file = File::create(&temporary).map_err(|error| {
            IrisError::Storage(format!("create owner-index temporary file: {error}"))
        })?;
        file.write_all(&bytes)
            .map_err(|error| IrisError::Storage(format!("write owner-index state: {error}")))?;
        file.sync_all()
            .map_err(|error| IrisError::Storage(format!("sync owner-index state: {error}")))?;
        drop(file);
        fs::rename(&temporary, &path)
            .map_err(|error| IrisError::Storage(format!("publish owner-index state: {error}")))?;
        if let Ok(directory) = File::open(&self.root) {
            let _ = directory.sync_all();
        }
        Ok(())
    }

    /// Apply one acquisition transaction and publish the resulting snapshot.
    pub fn apply_acquisition(&self, acquisition: &OwnerAcquisition) -> Result<OwnerIndexSnapshot> {
        if acquisition.certificate.is_some() && !acquisition.complete {
            return Err(IrisError::OwnerIndex(OwnerIndexError::InvalidState(
                "incomplete acquisition cannot publish a certificate".into(),
            )));
        }
        let ((), snapshot) = self.update(|state| {
            let index = &mut state.index;
            if let Some(completed) = index.coverage_epoch()
                && acquisition.coverage_epoch < completed
            {
                return Err(IrisError::OwnerIndex(OwnerIndexError::InvalidState(
                    format!(
                        "acquisition epoch {} predates completed epoch {completed}",
                        acquisition.coverage_epoch
                    ),
                )));
            }
            for observation in &acquisition.observations {
                index.apply_observation(observation, acquisition.coverage_epoch)?;
            }
            if acquisition.complete {
                index.complete_acquisition(acquisition.coverage_epoch)?;
                if let Some(certificate) = &acquisition.certificate {
                    index.apply_certificate(certificate)?;
                }
            }
            Ok(())
        })?;
        Ok(snapshot)
    }

    /// Publish one closed-world coverage certificate under the exclusive lock.
    pub fn publish_certificate(
        &self,
        certificate: &OwnerCoverageCertificate,
    ) -> Result<OwnerIndexSnapshot> {
        let ((), snapshot) = self.update(|state| {
            state
                .index
                .apply_certificate(certificate)
                .map(|_resolved| ())
                .map_err(IrisError::from)
        })?;
        Ok(snapshot)
    }

    /// Retire every record owned by a removed instance in the same epoch.
    pub fn retire_instance(
        &self,
        instance_id: &ProviderInstanceId,
        coverage_epoch: u64,
    ) -> Result<OwnerIndexSnapshot> {
        let ((), snapshot) = self.update(|state| {
            state
                .index
                .retire_instance(instance_id, coverage_epoch)
                .map(|_retired| ())
                .map_err(IrisError::from)
        })?;
        Ok(snapshot)
    }
}

/// One authoritative owner view over a store, shared by every surface hosted in
/// one process.
///
/// The cache is validated against the authoritative generation on every read.
/// A regressed generation (restored stale snapshot) or an unreadable
/// authoritative state fails closed with the incomplete-index error; the cache
/// is never served blindly and validation never falls back to provider I/O.
#[derive(Debug)]
pub struct AuthoritativeOwnerIndex {
    store: LocalFsOwnerIndexStore,
    cache: Mutex<Option<OwnerIndexSnapshot>>,
}

impl AuthoritativeOwnerIndex {
    /// Build one view over `store`.
    #[must_use]
    pub const fn new(store: LocalFsOwnerIndexStore) -> Self {
        Self {
            store,
            cache: Mutex::new(None),
        }
    }

    /// The durable store backing this view.
    #[must_use]
    pub const fn store(&self) -> &LocalFsOwnerIndexStore {
        &self.store
    }

    /// Read the authoritative snapshot, refreshing the generation-checked cache.
    pub fn snapshot(&self) -> Result<OwnerIndexSnapshot> {
        let authoritative = self.store.read_snapshot().map_err(|error| {
            IrisError::OwnerIndex(OwnerIndexError::Incomplete(format!(
                "authoritative owner-index state is unavailable: {error}"
            )))
        })?;
        let mut cache = self
            .cache
            .lock()
            .map_err(|_| IrisError::Storage("owner-index view lock poisoned".into()))?;
        if let Some(cached) = cache.as_ref() {
            if cached.generation > authoritative.generation {
                *cache = None;
                return Err(IrisError::OwnerIndex(OwnerIndexError::Incomplete(
                    "authoritative owner-index generation regressed".into(),
                )));
            }
            if cached.generation == authoritative.generation && cached.index == authoritative.index
            {
                return Ok(cached.clone());
            }
        }
        if authoritative.index.coverage_epoch().is_none() {
            *cache = None;
            return Err(IrisError::OwnerIndex(OwnerIndexError::Incomplete(
                "owner index has no completed acquisition epoch".into(),
            )));
        }
        *cache = Some(authoritative.clone());
        drop(cache);
        Ok(authoritative)
    }

    /// Validate one thread's owner stage without any provider I/O.
    pub fn validate_owner(
        &self,
        thread_id: &Uuid,
        binding: Option<&OwnerBinding>,
    ) -> Result<OwnerResolution> {
        self.snapshot()?
            .index
            .validate_owner(thread_id, binding)
            .map_err(IrisError::from)
    }
}

impl iris_core::TrustedOwnerIndex for AuthoritativeOwnerIndex {
    fn validate_owner(
        &self,
        thread_id: &Uuid,
        binding: Option<&OwnerBinding>,
    ) -> std::result::Result<OwnerResolution, iris_core::OwnerIndexError> {
        Self::validate_owner(self, thread_id, binding).map_err(|error| match error {
            IrisError::OwnerIndex(owner_error) => owner_error,
            other => iris_core::OwnerIndexError::Incomplete(other.to_string()),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pretty_assertions::assert_eq;
    use uuid::Uuid;

    use super::{
        AuthoritativeOwnerIndex, LocalFsOwnerIndexStore, OwnerAcquisition, OwnerBinding,
        OwnerCoverageCertificate, OwnerIndexError, TrustedOwnerObservation,
    };
    use iris_core::{
        IrisError, OwnerInstanceRef, OwnerProvenance, OwnerResolution, ProviderInstanceId,
    };

    fn instance(value: &str) -> ProviderInstanceId {
        ProviderInstanceId::new(value).expect("valid instance")
    }

    fn observation(thread_id: Uuid, instance_id: &ProviderInstanceId) -> TrustedOwnerObservation {
        TrustedOwnerObservation::new(
            thread_id,
            instance_id.clone(),
            1,
            OwnerProvenance::ServerAcquisition,
        )
    }

    fn certificate(epoch: u64, instances: &[&ProviderInstanceId]) -> OwnerCoverageCertificate {
        let refs: Vec<_> = instances
            .iter()
            .map(|instance_id| OwnerInstanceRef::new(instance_id.as_str(), 1))
            .collect();
        OwnerCoverageCertificate::new(epoch, refs.clone(), refs)
    }

    #[test]
    fn restart_with_retained_and_incomplete_acquisition() {
        let retained = tempfile::tempdir().expect("tempdir");
        let root = retained.path().join("owner-index");
        let thread = Uuid::new_v4();
        let primary = instance("primary");
        let observed = observation(thread, &primary);
        {
            let store = LocalFsOwnerIndexStore::new(&root);
            let acquisition = OwnerAcquisition::new(1)
                .with_observation(observed)
                .complete()
                .with_certificate(certificate(1, &[&primary]));
            let snapshot = store.apply_acquisition(&acquisition).expect("acquisition");
            assert_eq!(snapshot.generation, 1);
            assert_eq!(snapshot.coverage_epoch(), Some(1));
            let view = AuthoritativeOwnerIndex::new(store);
            let binding = OwnerBinding::new(&primary, 1);
            let resolution = view
                .validate_owner(&thread, Some(&binding))
                .expect("resolved before restart");
            assert_eq!(resolution.instance_id, "primary");
        }

        let reopened = LocalFsOwnerIndexStore::new(&root);
        let snapshot = reopened.read_snapshot().expect("retained snapshot");
        assert_eq!(snapshot.generation, 1);
        assert_eq!(snapshot.coverage_epoch(), Some(1));
        let view = AuthoritativeOwnerIndex::new(reopened);
        let binding = OwnerBinding::new(&primary, 1);
        let resolution = view
            .validate_owner(&thread, Some(&binding))
            .expect("retained index resumes validation");
        assert_eq!(resolution.certificate_epoch, 1);

        let incomplete = tempfile::tempdir().expect("tempdir");
        let store = LocalFsOwnerIndexStore::new(incomplete.path().join("owner-index"));
        let thread = Uuid::new_v4();
        let observed = observation(thread, &primary);
        let snapshot = store
            .apply_acquisition(&OwnerAcquisition::new(1).with_observation(observed))
            .expect("incomplete acquisition persists observations");
        assert_eq!(snapshot.coverage_epoch(), None);
        let error = view_error(
            store
                .read_snapshot()
                .expect("snapshot")
                .index
                .validate_owner(&thread, None),
        );
        assert_eq!(error.code(), "owner_index_incomplete");
        let view = AuthoritativeOwnerIndex::new(store);
        let error = view
            .validate_owner(&thread, None)
            .expect_err("incomplete acquisition fails closed");
        assert_eq!(error_code(&error), "owner_index_incomplete");
    }

    #[test]
    fn concurrency_shared_process() {
        let temporary = tempfile::tempdir().expect("tempdir");
        let root = temporary.path().join("owner-index");
        let store = Arc::new(LocalFsOwnerIndexStore::new(root.clone()));
        let mut workers = Vec::new();
        for worker in 0..4_u64 {
            let store = Arc::clone(&store);
            workers.push(std::thread::spawn(move || {
                let instance = instance(&format!("worker-{worker}"));
                for _ in 0..10 {
                    let observation = observation(Uuid::new_v4(), &instance);
                    store
                        .update(|state| {
                            state
                                .index
                                .apply_observation(&observation, 1)
                                .map_err(IrisError::from)?;
                            Ok(())
                        })
                        .expect("locked update");
                }
            }));
        }
        for worker in workers {
            worker.join().expect("worker");
        }

        let snapshot = store.read_snapshot().expect("snapshot");
        assert_eq!(snapshot.generation, 40);
        assert_eq!(snapshot.index.len(), 40);
        assert!(snapshot.index.records().all(|record| {
            record.candidates.len() == 1 && record.state == iris_core::OwnerRecordState::Candidate
        }));

        let second = LocalFsOwnerIndexStore::new(&root);
        let other = second.read_snapshot().expect("second store snapshot");
        assert_eq!(other.generation, 40);
        assert_eq!(other.index, snapshot.index);
    }

    #[test]
    fn view_generation_check_and_stale_cache_fail_closed() {
        let temporary = tempfile::tempdir().expect("tempdir");
        let root = temporary.path().join("owner-index");
        let store = LocalFsOwnerIndexStore::new(&root);
        let first = Uuid::new_v4();
        let primary = instance("primary");
        store
            .apply_acquisition(
                &OwnerAcquisition::new(1)
                    .with_observation(observation(first, &primary))
                    .complete()
                    .with_certificate(certificate(1, &[&primary])),
            )
            .expect("first acquisition");
        let generation_one = std::fs::read(store.state_path()).expect("generation one state");
        let view = AuthoritativeOwnerIndex::new(store.clone());
        let binding = OwnerBinding::new(&primary, 1);
        assert_eq!(
            view.validate_owner(&first, Some(&binding))
                .expect("first")
                .instance_id,
            "primary"
        );
        let cached = view.snapshot().expect("cached snapshot");
        assert_eq!(cached.generation, 1);

        let second = Uuid::new_v4();
        let secondary = instance("secondary");
        store
            .apply_acquisition(
                &OwnerAcquisition::new(2)
                    .with_observation(observation(second, &secondary))
                    .complete()
                    .with_certificate(certificate(2, &[&secondary])),
            )
            .expect("second acquisition");
        let refreshed = view.snapshot().expect("generation-checked refresh");
        assert_eq!(refreshed.generation, 2);
        assert_eq!(refreshed.coverage_epoch(), Some(2));

        fs_err_write(&store.state_path(), &generation_one);
        let error = view
            .snapshot()
            .expect_err("regressed authoritative generation fails closed");
        assert_eq!(error_code(&error), "owner_index_incomplete");

        fs_err_write(&store.state_path(), b"{not-json");
        let error = view
            .validate_owner(&first, Some(&binding))
            .expect_err("unreadable authoritative state fails closed");
        assert_eq!(error_code(&error), "owner_index_incomplete");
    }

    #[test]
    fn preserved_candidate_report_refences_through_acquisition_seam() {
        let temporary = tempfile::tempdir().expect("tempdir");
        let root = temporary.path().join("owner-index");
        let store = LocalFsOwnerIndexStore::new(&root);
        let thread = Uuid::new_v4();
        let primary = instance("primary");
        let secondary = instance("secondary");

        store
            .apply_acquisition(
                &OwnerAcquisition::new(1)
                    .with_observation(observation(thread, &primary))
                    .with_observation(observation(thread, &secondary))
                    .complete()
                    .with_certificate(certificate(1, &[&primary, &secondary])),
            )
            .expect("epoch 1 acquisition stays ambiguous");
        store
            .apply_acquisition(
                &OwnerAcquisition::new(2)
                    .with_observation(observation(thread, &primary))
                    .complete()
                    .with_certificate(certificate(2, &[&primary, &secondary])),
            )
            .expect("epoch 2 acquisition resolves primary");

        let view = AuthoritativeOwnerIndex::new(store.clone());
        assert_eq!(
            view.validate_owner(&thread, Some(&OwnerBinding::new(&primary, 1)))
                .expect("epoch-2 certificate validates primary")
                .certificate_epoch,
            2
        );

        store
            .apply_acquisition(
                &OwnerAcquisition::new(3)
                    .with_observation(observation(thread, &secondary))
                    .complete(),
            )
            .expect("epoch 3 partial acquisition records secondary");
        let error = view
            .validate_owner(&thread, Some(&OwnerBinding::new(&primary, 1)))
            .expect_err("stale resolved owner is fenced at epoch 3");
        assert_eq!(error_code(&error), "owner_ambiguous");

        store
            .publish_certificate(&certificate(3, &[&primary, &secondary]))
            .expect("epoch 3 certificate resolves secondary");
        assert_eq!(
            view.validate_owner(&thread, Some(&OwnerBinding::new(&secondary, 1)))
                .expect("epoch-3 certificate resolves secondary")
                .certificate_epoch,
            3
        );
        let error = view
            .validate_owner(&thread, Some(&OwnerBinding::new(&primary, 1)))
            .expect_err("superseded primary binding is rejected");
        assert_eq!(error_code(&error), "invalid_forward_cursor");
    }

    #[test]
    fn lone_candidate_confirmation_requires_current_epoch_certificate_through_seam() {
        let temporary = tempfile::tempdir().expect("tempdir");
        let root = temporary.path().join("owner-index");
        let store = LocalFsOwnerIndexStore::new(&root);
        let thread = Uuid::new_v4();
        let primary = instance("primary");

        store
            .apply_acquisition(
                &OwnerAcquisition::new(1)
                    .with_observation(observation(thread, &primary))
                    .complete()
                    .with_certificate(certificate(1, &[&primary])),
            )
            .expect("epoch 1 acquisition resolves primary");

        let view = AuthoritativeOwnerIndex::new(store.clone());
        assert_eq!(
            view.validate_owner(&thread, Some(&OwnerBinding::new(&primary, 1)))
                .expect("epoch-1 certificate validates at epoch 1")
                .certificate_epoch,
            1
        );

        store
            .apply_acquisition(
                &OwnerAcquisition::new(2)
                    .with_observation(observation(thread, &primary))
                    .complete(),
            )
            .expect("epoch 2 confirmation without a certificate");
        let error = view
            .validate_owner(&thread, Some(&OwnerBinding::new(&primary, 1)))
            .expect_err("stale certificate is rejected at epoch 2");
        assert_eq!(error_code(&error), "owner_coverage_insufficient");

        store
            .publish_certificate(&certificate(2, &[&primary]))
            .expect("epoch 2 certificate resolves primary");
        assert_eq!(
            view.validate_owner(&thread, Some(&OwnerBinding::new(&primary, 1)))
                .expect("epoch-2 certificate validates")
                .certificate_epoch,
            2
        );
    }

    fn fs_err_write(path: &std::path::Path, bytes: &[u8]) {
        std::fs::write(path, bytes).expect("write corrupt state");
    }

    #[test]
    fn authoritative_view_api_is_structurally_provider_free() {
        // `iris-storage` has no provider dependency and the authoritative view
        // holds only the durable store; validation takes no provider parameter.
        // Zero provider I/O is therefore structural, not a counter that a test
        // could forget to wire.
        type ValidateOwnerFn = for<'a, 'b, 'c> fn(
            &'a AuthoritativeOwnerIndex,
            &'b Uuid,
            Option<&'c OwnerBinding>,
        ) -> iris_core::Result<OwnerResolution>;
        let _: ValidateOwnerFn = AuthoritativeOwnerIndex::validate_owner;

        let manifest = include_str!("../Cargo.toml");
        assert!(
            !manifest.contains("iris-providers"),
            "iris-storage must not gain a provider dependency"
        );
    }

    fn view_error(result: Result<iris_core::OwnerResolution, OwnerIndexError>) -> OwnerIndexError {
        result.expect_err("expected owner-index rejection")
    }

    fn error_code(error: &IrisError) -> &'static str {
        match error {
            IrisError::OwnerIndex(owner) => owner.code(),
            other => panic!("expected owner-index error, got {other:?}"),
        }
    }
}
