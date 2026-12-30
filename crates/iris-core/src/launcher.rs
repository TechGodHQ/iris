//! Protected-launcher proofs for the local surfaces.
//!
//! The local surfaces (direct CLI and stdio MCP) have no imaginary per-message
//! caller: a protected launcher authorizes one service invocation, supplies its
//! presented credential through an exclusively controlled channel, and binds the
//! proof to that invocation or session. This module implements the service side
//! of that channel plus the launcher-side channel builder the launch wrapper
//! calls.
//!
//! Channel rules:
//!
//! - the channel directory is created mode `0700` and is rejected on read when
//!   group or other access exists;
//! - the credential file is created mode `0600` with `create_new` and opened
//!   with `O_NOFOLLOW`, so a symlink or hard-link substitution is refused;
//! - the credential is read once and the file is removed, so a direct CLI proof
//!   is per invocation and a stdio MCP proof is per launch;
//! - a stdio MCP session keeps only a secret-free active record (session id,
//!   principal, credential generation, validity window) and re-checks that
//!   record plus the deployment policy on every admitted call.
//!
//! Nothing here performs provider I/O, reads ambient environment variables or
//! consults a clock of its own: callers inject a [`UnixClock`].

use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::credential_policy::CredentialPolicy;
use crate::trusted_context::{
    CredentialEpoch, CredentialRejection, PrincipalContext, PrincipalId, PrincipalResolution,
};

/// Largest credential the launcher channel accepts.
pub const MAX_CREDENTIAL_BYTES: usize = 512;

/// Largest active-session record the launcher channel accepts.
pub const MAX_SESSION_RECORD_BYTES: usize = 4096;

/// Credential file name inside a launch channel directory.
pub const CREDENTIAL_FILE_NAME: &str = "credential";

/// Active-session record file name inside a launch channel directory.
pub const SESSION_RECORD_FILE_NAME: &str = "session.json";

/// Unix-time source injected into launcher and adapter checks.
pub trait UnixClock: Send + Sync {
    /// Current Unix time in whole seconds.
    fn now_unix(&self) -> u64;
}

/// The host clock.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl UnixClock for SystemClock {
    fn now_unix(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_secs())
    }
}

/// A caller-supplied fixed clock for deterministic tests.
#[derive(Debug, Clone, Copy)]
pub struct FixedClock(u64);

impl FixedClock {
    /// Pin the clock to one Unix time.
    #[must_use]
    pub const fn new(now_unix: u64) -> Self {
        Self(now_unix)
    }
}

impl UnixClock for FixedClock {
    fn now_unix(&self) -> u64 {
        self.0
    }
}

/// Which local surface a launch channel serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SurfaceKind {
    /// One direct CLI invocation; proof is per invocation.
    DirectCli,
    /// One launched stdio MCP session; proof is per launch.
    LocalMcp,
}

/// The secret-free active-session record the launcher writes for a stdio MCP
/// launch. It never carries the credential.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRecord {
    /// Launcher-chosen opaque session identity.
    pub session_id: String,
    /// The resolved principal subject.
    pub principal_id: String,
    /// The opaque credential generation.
    pub credential_epoch: u64,
    /// When the launcher issued the session.
    pub issued_at_unix: u64,
    /// When the session stops admitting calls.
    pub expires_at_unix: u64,
    /// The surface the session serves.
    pub surface: SurfaceKind,
}

/// One launcher-side channel defect.
///
/// Every variant is secret-free and deliberately contains no path, no
/// credential material and no principal.
#[derive(Debug, Error)]
pub enum LaunchError {
    /// The channel directory is not exclusively controlled.
    #[error("launch channel is not exclusively controlled")]
    InsecureChannel,
    /// The channel root is a symlink or is not a directory.
    #[error("launch channel root is not a directory")]
    NotDirectory,
    /// A channel entry is not one regular, singly linked file.
    #[error("launch channel entry is not a regular file")]
    NotRegularFile,
    /// The credential is absent, empty or oversized.
    #[error("launch credential is absent or invalid")]
    InvalidCredential,
    /// The active-session record is malformed.
    #[error("launch session record is malformed")]
    MalformedRecord,
    /// A channel file could not be created, read or removed.
    #[error("launch channel I/O failed")]
    Io(#[from] std::io::Error),
}

/// Admission outcome for a local surface: a launch defect or an explicit
/// credential rejection.
#[derive(Debug, Error)]
pub enum AdmissionError {
    /// The launcher channel itself is defective.
    #[error(transparent)]
    Launch(#[from] LaunchError),
    /// The presented credential was rejected.
    #[error(transparent)]
    Rejected(#[from] CredentialRejection),
}

impl AdmissionError {
    /// The stable surface code for this admission failure.
    ///
    /// A defective channel is indistinguishable from absent authorization: it
    /// never surfaces a distinct code, a path or credential material.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Rejected(CredentialRejection::Missing) | Self::Launch(_) => {
                "authorization_required"
            }
            Self::Rejected(CredentialRejection::Unknown) => "unknown_principal",
            Self::Rejected(CredentialRejection::RevokedOrExpired) => "credential_revoked",
        }
    }
}

/// Verify that a channel directory exists, is a real directory and grants no
/// group or other access.
fn verify_channel_directory(root: &Path) -> Result<fs::Metadata, LaunchError> {
    let metadata = fs::symlink_metadata(root)?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(LaunchError::NotDirectory);
    }
    if metadata.mode() & 0o077 != 0 {
        return Err(LaunchError::InsecureChannel);
    }
    Ok(metadata)
}

/// Open the channel root itself as a directory, refusing to follow a symlink.
fn open_channel_directory(root: &Path) -> Result<fs::File, LaunchError> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(root)
        .map_err(LaunchError::Io)
}

/// Create the channel directory with exclusive permissions, or take ownership of
/// an existing one by restricting it and re-verifying.
fn prepare_channel_directory(root: &Path) -> Result<fs::Metadata, LaunchError> {
    match verify_channel_directory(root) {
        Ok(metadata) => Ok(metadata),
        Err(LaunchError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir_all(root)?;
            let directory = open_channel_directory(root)?;
            directory.set_permissions(fs::Permissions::from_mode(0o700))?;
            verify_channel_directory(root)
        }
        Err(LaunchError::InsecureChannel) => {
            // `verify_channel_directory` reports `InsecureChannel` only for a
            // real directory whose mode grants group or other access; a symlink
            // or a non-directory is `NotDirectory` and is never restricted
            // here. Change the mode through a descriptor opened without
            // following a symlink, so a concurrent substitution cannot redirect
            // the chmod to another path.
            let directory = open_channel_directory(root)?;
            directory.set_permissions(fs::Permissions::from_mode(0o700))?;
            verify_channel_directory(root)
        }
        Err(error) => Err(error),
    }
}

fn channel_path(root: &Path, name: &str) -> PathBuf {
    root.join(name)
}

fn write_channel_file(root: &Path, name: &str, bytes: &[u8]) -> Result<(), LaunchError> {
    let directory = verify_channel_directory(root)?;
    write_channel_file_for_owner(root, name, bytes, directory.uid())
}

/// Create and fill one channel entry whose control is verified against
/// `expected_uid` before any secret byte is written.
///
/// A failed owner/mode check, a failed write, a failed sync or a failed
/// post-write re-check removes the entry before returning: a failed channel must
/// never leave a credential file on disk.
fn write_channel_file_for_owner(
    root: &Path,
    name: &str,
    bytes: &[u8],
    expected_uid: u32,
) -> Result<(), LaunchError> {
    let path = channel_path(root, name);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path)?;
    let result = (|| {
        let metadata = file.metadata()?;
        if metadata.uid() != expected_uid || metadata.mode() & 0o077 != 0 || metadata.nlink() != 1 {
            return Err(LaunchError::InsecureChannel);
        }
        file.write_all(bytes)?;
        file.sync_all()?;
        // Re-read the opened descriptor: the checks above trusted the metadata
        // before the secret was written, and this confirms the entry did not
        // change identity or exposure during the write.
        let metadata = file.metadata()?;
        if metadata.uid() != expected_uid || metadata.mode() & 0o077 != 0 || metadata.nlink() != 1 {
            return Err(LaunchError::InsecureChannel);
        }
        Ok(())
    })();
    if result.is_err() {
        drop(file);
        let _ = fs::remove_file(&path);
    }
    result
}

/// Read one channel entry, verifying control before and after opening.
///
/// `consume` removes the entry after a successful read so a credential file is
/// single use.
fn read_channel_file(
    root: &Path,
    name: &str,
    max_bytes: usize,
    consume: bool,
) -> Result<Vec<u8>, LaunchError> {
    let directory = verify_channel_directory(root)?;
    let path = channel_path(root, name);
    let link_metadata = fs::symlink_metadata(&path)?;
    if link_metadata.file_type().is_symlink() || !link_metadata.is_file() {
        return Err(LaunchError::NotRegularFile);
    }
    if link_metadata.nlink() != 1 {
        return Err(LaunchError::NotRegularFile);
    }
    if link_metadata.mode() & 0o077 != 0 || link_metadata.uid() != directory.uid() {
        return Err(LaunchError::InsecureChannel);
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path)?;
    let opened = file.metadata()?;
    if opened.dev() != link_metadata.dev() || opened.ino() != link_metadata.ino() {
        return Err(LaunchError::NotRegularFile);
    }
    let limit = u64::try_from(max_bytes).unwrap_or(u64::MAX);
    let mut bytes = Vec::new();
    let read = (&file).take(limit + 1).read_to_end(&mut bytes)?;
    if read == 0 {
        return Err(LaunchError::InvalidCredential);
    }
    if bytes.len() > max_bytes {
        return Err(LaunchError::InvalidCredential);
    }
    if consume {
        fs::remove_file(&path)?;
    }
    Ok(bytes)
}

fn record_from_bytes(bytes: &[u8]) -> Result<SessionRecord, LaunchError> {
    serde_json::from_slice(bytes).map_err(|_| LaunchError::MalformedRecord)
}

/// Launcher-side handle for one protected invocation or session.
///
/// The launch wrapper builds the channel, then starts the service; the service
/// adopts the proof through [`DirectInvocationProof::adopt`] or
/// [`SessionProof::adopt`].
#[derive(Debug)]
pub struct LaunchChannel {
    root: PathBuf,
    session: Option<SessionRecord>,
    kind: SurfaceKind,
}

impl LaunchChannel {
    /// Create a channel for one protected invocation and write its credential.
    ///
    /// A [`SurfaceKind::LocalMcp`] channel additionally writes the secret-free
    /// active-session record. The credential itself is written in both cases and
    /// is consumed once by the service.
    pub fn create(
        root: &Path,
        kind: SurfaceKind,
        context: &PrincipalContext,
        credential: &str,
        session_id: &str,
        now_unix: u64,
        ttl_secs: u64,
    ) -> Result<Self, LaunchError> {
        if credential.is_empty() || credential.len() > MAX_CREDENTIAL_BYTES {
            return Err(LaunchError::InvalidCredential);
        }
        let session = match kind {
            SurfaceKind::DirectCli => None,
            SurfaceKind::LocalMcp => {
                if session_id.is_empty() {
                    return Err(LaunchError::MalformedRecord);
                }
                Some(SessionRecord {
                    session_id: session_id.to_owned(),
                    principal_id: context.principal_id.as_str().to_owned(),
                    credential_epoch: context.credential_epoch.get(),
                    issued_at_unix: now_unix,
                    expires_at_unix: now_unix.saturating_add(ttl_secs),
                    surface: kind,
                })
            }
        };
        let session_bytes = match &session {
            Some(record) => {
                Some(serde_json::to_vec(record).map_err(|_| LaunchError::MalformedRecord)?)
            }
            None => None,
        };
        prepare_channel_directory(root)?;
        write_channel_file(root, CREDENTIAL_FILE_NAME, credential.as_bytes())?;
        if let Some(bytes) = session_bytes
            && let Err(error) = write_channel_file(root, SESSION_RECORD_FILE_NAME, &bytes)
        {
            // A channel is one proof: when the session record cannot be
            // written, remove the credential this call just created so no
            // live secret is left behind on disk.
            let _ = fs::remove_file(channel_path(root, CREDENTIAL_FILE_NAME));
            return Err(error);
        }
        Ok(Self {
            root: root.to_path_buf(),
            session,
            kind,
        })
    }

    /// The channel directory.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The surface this channel serves.
    #[must_use]
    pub const fn kind(&self) -> SurfaceKind {
        self.kind
    }

    /// The active-session record, for a stdio MCP channel.
    #[must_use]
    pub const fn session(&self) -> Option<&SessionRecord> {
        self.session.as_ref()
    }

    /// The launcher-owned credential path, for the launch wrapper to hand to the
    /// service.
    #[must_use]
    pub fn credential_path(&self) -> PathBuf {
        channel_path(&self.root, CREDENTIAL_FILE_NAME)
    }

    /// Withdraw the active session so later admissions fail closed.
    pub fn revoke_session(&self) -> Result<(), LaunchError> {
        let path = channel_path(&self.root, SESSION_RECORD_FILE_NAME);
        match fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(LaunchError::Io(error)),
        }
    }
}

/// Per-invocation proof for a direct CLI call.
#[derive(Debug)]
pub struct DirectInvocationProof {
    context: PrincipalContext,
}

impl DirectInvocationProof {
    /// Adopt one direct CLI invocation: read the credential from the
    /// exclusively controlled channel exactly once and resolve it.
    ///
    /// A command flag, an environment variable or an ambient file cannot
    /// substitute for the channel: only this channel is read.
    pub fn adopt(
        root: &Path,
        policy: &CredentialPolicy,
        now_unix: u64,
    ) -> Result<Self, AdmissionError> {
        let bytes = read_channel_file(root, CREDENTIAL_FILE_NAME, MAX_CREDENTIAL_BYTES, true)?;
        let credential = String::from_utf8(bytes)
            .map_err(|_| AdmissionError::Launch(LaunchError::InvalidCredential))?;
        let context = policy.resolve(Some(&credential), now_unix)?;
        Ok(Self { context })
    }

    /// The resolved principal context for this invocation.
    #[must_use]
    pub const fn context(&self) -> &PrincipalContext {
        &self.context
    }
}

/// Per-launch proof for a stdio MCP session.
///
/// Two controllers of one launched service share this proof, which is why it is
/// cloneable; cloning never changes the principal and there is no setter.
#[derive(Debug, Clone)]
pub struct SessionProof {
    root: PathBuf,
    session_id: String,
    surface: SurfaceKind,
    context: PrincipalContext,
}

impl SessionProof {
    /// Adopt one launched stdio session: read the one-time credential, verify
    /// the active-session record and resolve the principal.
    ///
    /// The credential file is consumed here; every later call revalidates the
    /// secret-free record against [`Self::admit`].
    pub fn adopt(
        root: &Path,
        policy: &CredentialPolicy,
        now_unix: u64,
        expected_surface: SurfaceKind,
    ) -> Result<Self, AdmissionError> {
        let record_bytes = read_channel_file(
            root,
            SESSION_RECORD_FILE_NAME,
            MAX_SESSION_RECORD_BYTES,
            false,
        )?;
        let record = record_from_bytes(&record_bytes)?;
        if record.surface != expected_surface || record.session_id.is_empty() {
            return Err(AdmissionError::Launch(LaunchError::MalformedRecord));
        }
        let bytes = read_channel_file(root, CREDENTIAL_FILE_NAME, MAX_CREDENTIAL_BYTES, true)?;
        let credential = String::from_utf8(bytes)
            .map_err(|_| AdmissionError::Launch(LaunchError::InvalidCredential))?;
        let context = policy.resolve(Some(&credential), now_unix)?;
        if record.principal_id != context.principal_id.as_str()
            || record.credential_epoch != context.credential_epoch.get()
        {
            return Err(AdmissionError::Launch(LaunchError::MalformedRecord));
        }
        if now_unix >= record.expires_at_unix {
            return Err(AdmissionError::Rejected(
                CredentialRejection::RevokedOrExpired,
            ));
        }
        Ok(Self {
            root: root.to_path_buf(),
            session_id: record.session_id,
            surface: expected_surface,
            context,
        })
    }

    /// Re-check the active session and the deployment policy for one admitted
    /// call.
    ///
    /// A stale, replaced, revoked or expired session fails closed; the principal
    /// is never continued from memory alone.
    pub fn admit(&self, policy: &CredentialPolicy, now_unix: u64) -> PrincipalResolution {
        let record = match read_channel_file(
            &self.root,
            SESSION_RECORD_FILE_NAME,
            MAX_SESSION_RECORD_BYTES,
            false,
        ) {
            Ok(bytes) => match record_from_bytes(&bytes) {
                Ok(record) => record,
                Err(_) => return Err(CredentialRejection::RevokedOrExpired),
            },
            Err(_) => return Err(CredentialRejection::RevokedOrExpired),
        };
        if record.session_id != self.session_id
            || record.surface != self.surface
            || record.principal_id != self.context.principal_id.as_str()
            || record.credential_epoch != self.context.credential_epoch.get()
            || now_unix >= record.expires_at_unix
        {
            return Err(CredentialRejection::RevokedOrExpired);
        }
        let granted = if let Ok(principal) = PrincipalId::new(record.principal_id) {
            policy.current_grants(
                &principal,
                CredentialEpoch::new(record.credential_epoch),
                now_unix,
            )
        } else {
            None
        };
        let Some(grants) = granted else {
            return Err(CredentialRejection::RevokedOrExpired);
        };
        Ok(PrincipalContext::new(
            self.context.principal_id.clone(),
            grants,
            self.context.credential_epoch,
        ))
    }

    /// The principal this session was launched for.
    #[must_use]
    pub const fn context(&self) -> &PrincipalContext {
        &self.context
    }

    /// The launcher-chosen session identity, without any credential material.
    #[must_use]
    pub fn session_id(&self) -> &str {
        &self.session_id
    }
}

/// A stdio session bound to the deployment policy and the host clock.
///
/// The MCP server holds this gate and calls [`Self::admit`] before every
/// `tools/call`, so a revoked generation or withdrawn session stops admitting
/// between calls.
#[derive(Clone)]
pub struct SessionAdmission {
    proof: SessionProof,
    policy: CredentialPolicy,
    clock: Arc<dyn UnixClock>,
}

impl SessionAdmission {
    /// Bind one session proof to its policy and clock.
    #[must_use]
    pub fn new(proof: SessionProof, policy: CredentialPolicy, clock: Arc<dyn UnixClock>) -> Self {
        Self {
            proof,
            policy,
            clock,
        }
    }

    /// Revalidate the session for one admitted call.
    pub fn admit(&self) -> PrincipalResolution {
        self.proof.admit(&self.policy, self.clock.now_unix())
    }

    /// The principal this session was launched for.
    #[must_use]
    pub const fn context(&self) -> &PrincipalContext {
        self.proof.context()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn principal(value: &str) -> PrincipalId {
        PrincipalId::new(value).expect("valid test principal")
    }

    fn context() -> PrincipalContext {
        PrincipalContext::reader(principal("reader-a"), CredentialEpoch::new(11))
    }

    fn policy() -> CredentialPolicy {
        CredentialPolicy::new([crate::credential_policy::CredentialEntry::reader(
            "reader-secret-a",
            principal("reader-a"),
            CredentialEpoch::new(11),
        )
        .with_not_after(10_000)])
    }

    fn channel_dir(test: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "iris-launch-test-{test}-{}-{}",
            std::process::id(),
            SystemClock.now_unix()
        ));
        let _ = fs::remove_dir_all(&root);
        root
    }

    #[test]
    fn direct_cli_proof_is_per_invocation_and_single_use() {
        let root = channel_dir("cli");
        let channel = LaunchChannel::create(
            &root,
            SurfaceKind::DirectCli,
            &context(),
            "reader-secret-a",
            "",
            1_000,
            60,
        )
        .expect("channel created");
        let proof = DirectInvocationProof::adopt(&root, &policy(), 1_000).expect("adopted");
        assert_eq!(proof.context().principal_id.as_str(), "reader-a");
        assert!(!channel.credential_path().exists());
        let second = DirectInvocationProof::adopt(&root, &policy(), 1_000);
        assert!(second.is_err());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn stdio_session_reports_active_record_and_single_use_credential() {
        let root = channel_dir("stdio");
        let channel = LaunchChannel::create(
            &root,
            SurfaceKind::LocalMcp,
            &context(),
            "reader-secret-a",
            "session-1",
            1_000,
            60,
        )
        .expect("channel created");
        assert_eq!(
            channel.session().map(|record| record.session_id.clone()),
            Some("session-1".to_owned())
        );
        let proof =
            SessionProof::adopt(&root, &policy(), 1_000, SurfaceKind::LocalMcp).expect("adopted");
        assert_eq!(proof.session_id(), "session-1");
        assert!(proof.admit(&policy(), 1_030).is_ok());
        assert!(!channel.credential_path().exists());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn group_accessible_channel_is_rejected() {
        let root = channel_dir("perms");
        LaunchChannel::create(
            &root,
            SurfaceKind::DirectCli,
            &context(),
            "reader-secret-a",
            "",
            1_000,
            60,
        )
        .expect("channel created");
        fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).expect("chmod");
        let error = DirectInvocationProof::adopt(&root, &policy(), 1_000).expect_err("rejected");
        assert_eq!(error.code(), "authorization_required");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn symlinked_channel_root_is_rejected_without_chmodding_the_target() {
        let target = channel_dir("symlink-root-target");
        fs::create_dir_all(&target).expect("target directory");
        fs::set_permissions(&target, fs::Permissions::from_mode(0o755)).expect("target mode");
        let root = channel_dir("symlink-root");
        std::os::unix::fs::symlink(&target, &root).expect("root symlink");
        let error = prepare_channel_directory(&root).expect_err("symlink root is rejected");
        assert!(matches!(error, LaunchError::NotDirectory));
        let mode = fs::metadata(&target).expect("target metadata").mode() & 0o777;
        assert_eq!(mode, 0o755, "the symlink target keeps its own mode");
        let _ = fs::remove_file(&root);
        let _ = fs::remove_dir_all(&target);
    }

    #[test]
    fn permissive_real_channel_directory_is_restricted_not_rejected() {
        let root = channel_dir("permissive-root");
        fs::create_dir_all(&root).expect("root directory");
        fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).expect("root mode");
        let metadata = prepare_channel_directory(&root).expect("restricted");
        assert_eq!(metadata.mode() & 0o777, 0o700);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn empty_session_id_writes_nothing() {
        let root = channel_dir("empty-session");
        let error = LaunchChannel::create(
            &root,
            SurfaceKind::LocalMcp,
            &context(),
            "reader-secret-a",
            "",
            1_000,
            60,
        )
        .expect_err("empty session id is malformed");
        assert!(matches!(error, LaunchError::MalformedRecord));
        assert!(!root.exists(), "input validation precedes channel creation");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn failed_session_record_write_leaves_no_credential() {
        let root = channel_dir("stale-session");
        prepare_channel_directory(&root).expect("channel dir");
        fs::write(channel_path(&root, SESSION_RECORD_FILE_NAME), b"{}").expect("stale record");
        let error = LaunchChannel::create(
            &root,
            SurfaceKind::LocalMcp,
            &context(),
            "reader-secret-a",
            "session-1",
            1_000,
            60,
        )
        .expect_err("stale session record blocks create_new");
        assert!(matches!(error, LaunchError::Io(_)));
        assert!(!channel_path(&root, CREDENTIAL_FILE_NAME).exists());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn failed_owner_check_leaves_no_channel_entry() {
        let root = channel_dir("owner-check");
        let directory = prepare_channel_directory(&root).expect("channel dir");
        let error = write_channel_file_for_owner(
            &root,
            CREDENTIAL_FILE_NAME,
            b"secret",
            directory.uid().wrapping_add(1),
        )
        .expect_err("owner mismatch is rejected");
        assert!(matches!(error, LaunchError::InsecureChannel));
        assert!(
            !channel_path(&root, CREDENTIAL_FILE_NAME).exists(),
            "a failed verification must remove the credential entry"
        );
        // The cleanup leaves the channel usable for a correctly owned write.
        write_channel_file(&root, CREDENTIAL_FILE_NAME, b"secret").expect("write succeeds");
        assert_eq!(
            fs::read(channel_path(&root, CREDENTIAL_FILE_NAME)).expect("read"),
            b"secret"
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn symlinked_credential_is_rejected() {
        let root = channel_dir("symlink");
        prepare_channel_directory(&root).expect("channel dir");
        let target = channel_dir("symlink-target");
        fs::write(&target, b"reader-secret-a").expect("target written");
        std::os::unix::fs::symlink(&target, channel_path(&root, CREDENTIAL_FILE_NAME))
            .expect("symlink");
        let error = DirectInvocationProof::adopt(&root, &policy(), 1_000).expect_err("rejected");
        assert_eq!(error.code(), "authorization_required");
        let _ = fs::remove_file(&target);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn expired_session_stops_admitting() {
        let root = channel_dir("expiry");
        LaunchChannel::create(
            &root,
            SurfaceKind::LocalMcp,
            &context(),
            "reader-secret-a",
            "session-2",
            1_000,
            10,
        )
        .expect("channel created");
        let proof =
            SessionProof::adopt(&root, &policy(), 1_000, SurfaceKind::LocalMcp).expect("adopted");
        assert!(proof.admit(&policy(), 1_009).is_ok());
        assert_eq!(
            proof.admit(&policy(), 1_010),
            Err(CredentialRejection::RevokedOrExpired)
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn revoked_session_record_stops_admitting_between_calls() {
        let root = channel_dir("revoked");
        let channel = LaunchChannel::create(
            &root,
            SurfaceKind::LocalMcp,
            &context(),
            "reader-secret-a",
            "session-3",
            1_000,
            600,
        )
        .expect("channel created");
        let proof =
            SessionProof::adopt(&root, &policy(), 1_000, SurfaceKind::LocalMcp).expect("adopted");
        assert!(proof.admit(&policy(), 1_001).is_ok());
        channel.revoke_session().expect("revoked");
        assert_eq!(
            proof.admit(&policy(), 1_002),
            Err(CredentialRejection::RevokedOrExpired)
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn relaunched_session_does_not_continue_the_old_identity() {
        let root = channel_dir("relaunch");
        let first = LaunchChannel::create(
            &root,
            SurfaceKind::LocalMcp,
            &context(),
            "reader-secret-a",
            "session-old",
            1_000,
            600,
        )
        .expect("channel created");
        let old_proof =
            SessionProof::adopt(&root, &policy(), 1_000, SurfaceKind::LocalMcp).expect("adopted");
        first.revoke_session().expect("revoked");
        let _ = fs::remove_file(first.credential_path());
        LaunchChannel::create(
            &root,
            SurfaceKind::LocalMcp,
            &context(),
            "reader-secret-a",
            "session-new",
            1_001,
            600,
        )
        .expect("relaunched");
        assert_eq!(
            old_proof.admit(&policy(), 1_002),
            Err(CredentialRejection::RevokedOrExpired)
        );
        let new_proof =
            SessionProof::adopt(&root, &policy(), 1_002, SurfaceKind::LocalMcp).expect("adopted");
        assert_eq!(new_proof.session_id(), "session-new");
        let _ = fs::remove_dir_all(&root);
    }
}
