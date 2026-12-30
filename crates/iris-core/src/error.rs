//! Error types for Iris core.

use thiserror::Error;

/// All Iris errors flow through this type.
#[derive(Debug, Clone, Error)]
pub enum IrisError {
    /// A provider returned an error.
    #[error("provider '{provider}' error: {message}")]
    Provider { provider: String, message: String },

    /// A provider was not found or not configured.
    #[error("provider not found: {0}")]
    ProviderNotFound(String),

    /// A capability was requested that the provider doesn't support.
    #[error("provider '{provider}' does not support capability: {capability}")]
    UnsupportedCapability {
        provider: String,
        capability: String,
    },

    /// A realtime subscription cannot be established by this provider right
    /// now (capability advertised but runtime readiness not satisfied).
    #[error("realtime subscription unavailable for provider '{provider}': {code}")]
    RealtimeUnavailable { provider: String, code: String },

    /// A realtime subscriber's bounded queue overflowed; the subscriber is
    /// terminated with this terminal error.
    #[error("realtime subscriber terminated: consumer too slow (queue overflow)")]
    SlowConsumer,

    /// A realtime poller exhausted its transient retry budget.
    #[error("realtime transient retry budget exhausted after {attempts} attempts: {last_error}")]
    RealtimeRetryExhausted { attempts: u32, last_error: String },

    /// A resource was not found.
    #[error("not found: {0}")]
    NotFound(String),

    /// Configuration error.
    #[error("configuration error: {0}")]
    Config(String),

    /// A durable ingest scope is already bound to a different trusted
    /// registration identifier.
    #[error("ingest scope registration conflict for '{scope_source}/{installation_id}'")]
    ScopeRegistrationConflict {
        /// Source namespace of the conflicting scope.
        scope_source: String,
        /// Installation identifier of the conflicting scope.
        installation_id: String,
    },

    /// Network or transport error.
    #[error("transport error: {0}")]
    Transport(String),

    /// Serialization or deserialization error.
    #[error("serialization error: {0}")]
    Serialization(String),

    /// Storage error (file I/O, disk full, etc.).
    #[error("storage error: {0}")]
    Storage(String),

    /// A retained thread is absent from the durable thread-owner index.
    #[error("retained thread not found: {0}")]
    RetainedThreadNotFound(String),

    /// A trusted owner-index rejection.
    #[error(transparent)]
    OwnerIndex(#[from] crate::owner_index::OwnerIndexError),

    /// A provider cannot establish the ordered position forward polling needs.
    #[error("provider '{provider}' does not support forward polling")]
    ForwardPollUnsupported {
        /// Provider or configured instance that rejected the capability.
        provider: String,
    },

    /// The provider's source epoch changed since the cursor was minted
    /// (email UIDVALIDITY).
    #[error("forward cursor epoch changed")]
    ForwardCursorEpochChanged,

    /// A structured retained-history error.
    #[error(transparent)]
    Retained(#[from] crate::retained::RetainedError),
}

/// Convenience Result alias.
pub type Result<T> = std::result::Result<T, IrisError>;
