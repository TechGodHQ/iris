//! Source/resource ownership resolution for scoped service tokens (IRIS-140).
//!
//! One module owns the answer to "which provider instance owns this thread,
//! contact, message, attachment or provider instance, and may this caller touch
//! it?". Handlers call these helpers instead of inventing their own check.
//!
//! Ownership is resolved from Iris-managed state (the observations recorded when
//! a provider lists a thread or serves a message), never by probing every
//! provider. An explicit grant therefore fails closed when the owner is not
//! already known: a denial performs zero provider calls, attachment reads,
//! writes or sends and never reveals whether another source holds the item.

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::{http::StatusCode, response::Response};
use iris_core::{Message, MessageProvider, SourceGrantSet, Thread};
use uuid::Uuid;

use crate::app::{AppState, ThreadOwnerEntry};
use crate::auth::{attachment_not_available, current_request_auth, resource_not_granted};

/// Why a resource-ownership check denied one request.
///
/// The denial is a plain value so every surface can render its own existing
/// error envelope while keeping the exact same status and code. No variant
/// carries an owner, existence flag or item id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantDenial {
    /// The resource is outside the caller's source grants or its owner is not
    /// resolvable from Iris-managed state (fail closed).
    ResourceNotGranted,
    /// The attachment reference is unknown, archived/expired or owned by a
    /// different source; all three are indistinguishable to the caller.
    AttachmentNotAvailable,
}

impl GrantDenial {
    /// The HTTP status for this denial.
    #[must_use]
    pub const fn status(self) -> StatusCode {
        match self {
            Self::ResourceNotGranted => StatusCode::FORBIDDEN,
            Self::AttachmentNotAvailable => StatusCode::NOT_FOUND,
        }
    }

    /// The stable machine-readable code for this denial.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::ResourceNotGranted => "resource_not_granted",
            Self::AttachmentNotAvailable => "attachment_not_available",
        }
    }

    /// Render the shared scoped-mode error response.
    #[must_use]
    pub fn response(self) -> Response {
        match self {
            Self::ResourceNotGranted => resource_not_granted(),
            Self::AttachmentNotAvailable => attachment_not_available(),
        }
    }
}

/// The caller's source-grant view for the current request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrantView {
    /// Static bearer, a local-process invocation, or an all-sources token:
    /// historical behavior, no source restriction.
    Unrestricted,
    /// A scoped token with an explicit source set. An empty set denies every
    /// resource.
    Explicit(BTreeSet<String>),
}

impl GrantView {
    /// The grants bound to the current HTTP/MCP request.
    ///
    /// No bound authentication (CLI/MCP stdio) is a local-process invocation
    /// and keeps the unrestricted historical behavior.
    #[must_use]
    pub fn current() -> Self {
        let grants = current_request_auth()
            .and_then(|auth| auth.scoped().map(|context| context.source_grants().clone()));
        match grants {
            None | Some(SourceGrantSet::All) => Self::Unrestricted,
            Some(SourceGrantSet::None) => Self::Explicit(BTreeSet::new()),
            Some(SourceGrantSet::Explicit(sources)) => Self::Explicit(
                sources
                    .into_iter()
                    .map(|source| source.as_str().to_owned())
                    .collect(),
            ),
        }
    }

    /// Whether this request is unrestricted.
    #[must_use]
    pub const fn is_unrestricted(&self) -> bool {
        matches!(self, Self::Unrestricted)
    }

    /// Whether the named provider instance is inside this grant view.
    #[must_use]
    pub fn allows(&self, instance: &str) -> bool {
        match self {
            Self::Unrestricted => true,
            Self::Explicit(allowed) => allowed.contains(instance),
        }
    }

    /// The explicit allowed-instance set, or `None` when unrestricted.
    #[must_use]
    pub const fn allowed_instances(&self) -> Option<&BTreeSet<String>> {
        match self {
            Self::Unrestricted => None,
            Self::Explicit(allowed) => Some(allowed),
        }
    }

    /// The configured providers within this grant view, in configured order.
    ///
    /// List operations build their query service over exactly this subset, so
    /// ungranted instances are never queried, sorted or counted.
    #[must_use]
    pub fn providers(
        &self,
        providers: &[Arc<dyn MessageProvider>],
    ) -> Vec<Arc<dyn MessageProvider>> {
        providers
            .iter()
            .filter(|provider| self.allows(provider.id()))
            .map(Arc::clone)
            .collect()
    }

    /// Reject an explicit provider argument outside the grant set.
    ///
    /// An explicit argument may narrow the grant but never widen it. The
    /// rejection happens before provider discovery and does not reveal whether
    /// the named instance exists.
    pub fn check_instance(&self, instance: &str) -> Result<(), GrantDenial> {
        if self.allows(instance) {
            Ok(())
        } else {
            Err(GrantDenial::ResourceNotGranted)
        }
    }
}

/// Record one provider listing as thread-ownership evidence.
pub fn remember_threads(state: &AppState, provider_id: &str, threads: &[Thread]) {
    if let Ok(mut sources) = state.thread_sources.write() {
        for thread in threads {
            sources
                .entry(thread.id.to_string())
                .or_default()
                .insert(provider_id.to_owned());
        }
    }
}

/// Record the provider instance behind every attachment served in `messages`.
pub fn remember_attachments(state: &AppState, provider_id: &str, messages: &[Message]) {
    if let Ok(mut sources) = state.attachment_sources.write() {
        for message in messages {
            for attachment in &message.attachments {
                sources
                    .entry(attachment.id)
                    .or_default()
                    .insert(provider_id.to_owned());
            }
        }
    }
}

/// Every provider instance observed listing `thread_id`.
#[must_use]
pub fn thread_owners(state: &AppState, thread_id: &str) -> BTreeSet<String> {
    state
        .thread_sources
        .read()
        .ok()
        .and_then(|sources| sources.get(thread_id).cloned())
        .unwrap_or_default()
}

/// Every provider instance observed serving attachment `id`.
#[must_use]
pub fn attachment_owners(state: &AppState, id: &Uuid) -> BTreeSet<String> {
    state
        .attachment_sources
        .read()
        .ok()
        .and_then(|sources| sources.get(id).cloned())
        .unwrap_or_default()
}

/// The last positive single-owner cache entry, if one exists.
fn cached_owner(state: &AppState, thread_id: &str) -> Option<String> {
    state.thread_owners.read().ok().and_then(|owners| {
        owners.get(thread_id).and_then(|entry| match entry {
            ThreadOwnerEntry::Known(provider_id) => Some(provider_id.clone()),
            ThreadOwnerEntry::Absent { .. } => None,
        })
    })
}

/// The last positive single-owner cache entry, if one exists.
///
/// Unrestricted reads use this to attribute served attachments without an
/// extra provider call; scoped reads use [`resolve_thread_owner`] instead.
#[must_use]
pub fn cached_thread_owner(state: &AppState, thread_id: &str) -> Option<String> {
    cached_owner(state, thread_id)
}

/// Resolve `thread_id` to one owner inside the caller's explicit grant.
///
/// Returns a resource-grant denial, without provider I/O, when no ownership
/// evidence exists or every known owner is ungranted. When several granted
/// instances have listed the id, the deterministic single-owner cache is
/// preferred if it is itself granted, then the sorted-first granted owner; the
/// caller never crosses into an instance outside the grant.
pub fn resolve_thread_owner(
    state: &AppState,
    thread_id: &str,
    grants: &GrantView,
) -> Result<String, GrantDenial> {
    if grants.is_unrestricted() {
        return Err(GrantDenial::ResourceNotGranted);
    }
    let owners = thread_owners(state, thread_id);
    if owners.is_empty() {
        return Err(GrantDenial::ResourceNotGranted);
    }
    let allowed: Vec<&String> = owners.iter().filter(|owner| grants.allows(owner)).collect();
    let Some(first) = allowed.first() else {
        return Err(GrantDenial::ResourceNotGranted);
    };
    if allowed.len() == 1 {
        return Ok((*first).clone());
    }
    if let Some(cached) = cached_owner(state, thread_id)
        && grants.allows(&cached)
    {
        return Ok(cached);
    }
    Ok((*first).clone())
}

/// Reject a stored attachment reference outside the caller's explicit grant.
///
/// Unknown, archived/expired and cross-source ids all produce the same
/// structured `attachment_not_available` result: nothing here reads bytes or
/// reveals another source's attachment existence.
pub fn check_attachment(
    state: &AppState,
    id: &Uuid,
    grants: &GrantView,
) -> Result<(), GrantDenial> {
    if grants.is_unrestricted() {
        return Ok(());
    }
    let owners = attachment_owners(state, id);
    if owners.iter().any(|owner| grants.allows(owner)) {
        Ok(())
    } else {
        Err(GrantDenial::AttachmentNotAvailable)
    }
}
