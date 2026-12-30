//! Typed forward-poll page contract and provider capability.
//!
//! The frozen `add-forward-poll-cursors` change owns the operation names, page
//! shape, ordering semantics and the four stable outcomes. This module carries
//! the typed page and the opt-in provider capability; it performs no I/O and
//! holds no cursor or key material.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::Result;
use crate::model::{Message, Thread};
use crate::owner_index::{OwnerBinding, OwnerIndexError, OwnerResolution};

/// Default page size for a forward poll when the caller omits `limit`.
pub const DEFAULT_FORWARD_POLL_LIMIT: u32 = 50;

/// Largest accepted forward-poll page size.
pub const MAX_FORWARD_POLL_LIMIT: u32 = 200;

/// One forward-poll page: normalized items plus the opaque continuation.
///
/// `next_since` is always non-null: a bootstrap returns a checkpoint even for
/// an empty source, and an empty continued page returns the supplied cursor
/// unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardPollPage<T> {
    /// Normalized items in ascending provider-position order.
    pub items: Vec<T>,
    /// Opaque continuation for the next poll.
    pub next_since: String,
}

/// Opt-in provider capability for ordered forward polling.
///
/// Implementations must define one immutable, totally ordered source position
/// with a deterministic tie-breaker. A provider without such an order must not
/// implement this trait; callers reject it with `forward_poll_unsupported`.
///
/// Methods return only the operation's intended read: no send, ingest,
/// flag/mark-read mutation, delete, subscription, attachment-content
/// acquisition or administration.
#[async_trait]
pub trait ForwardPolling: Send + Sync {
    /// Poll normalized messages strictly after `since` in one exact thread.
    ///
    /// Without `since` this is a bootstrap: capture one consistent snapshot,
    /// return `items: []` and a checkpoint at the snapshot's final position.
    async fn poll_messages(
        &self,
        thread_id: &str,
        since: Option<&str>,
        limit: u32,
    ) -> Result<ForwardPollPage<Message>>;

    /// Poll ordered thread-change observations strictly after `since`.
    ///
    /// Without `since` this is a bootstrap. One thread may appear more than
    /// once in a page. Providers that cannot establish an ordered
    /// thread-change stream must not implement this trait.
    async fn poll_threads(
        &self,
        since: Option<&str>,
        limit: u32,
    ) -> Result<ForwardPollPage<Thread>>;
}

/// Authoritative owner view consumed by forward-poll validation.
///
/// Implementations are local and zero-I/O on this call; a cold, stale,
/// ambiguous or uncertified index is an explicit rejection, never a provider
/// discovery trigger.
pub trait TrustedOwnerIndex: Send + Sync {
    /// Validate one thread's owner stage without any provider I/O.
    fn validate_owner(
        &self,
        thread_id: &Uuid,
        binding: Option<&OwnerBinding>,
    ) -> std::result::Result<OwnerResolution, OwnerIndexError>;
}
