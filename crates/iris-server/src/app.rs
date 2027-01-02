//! Application builder — wires providers into the Axum router.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, RwLock},
};

use axum::{Router, http::HeaderValue};
use iris_core::{AttachmentStore, AuditLog, IngestStore, MessageProvider};
use iris_providers::ForwardPollService;

use crate::{
    auth::{AuthModeSetting, AuthSettings, ScopedAuthSettings},
    publication::{IngestPublicationSettings, IngestPublisher},
    replay_broker::ReplayBroker,
    routes,
    sse::SseSettings,
    trusted_context::TrustedContextConfig,
};

/// Forward-poll runtime settings.
///
/// Holds the trusted-context policy and the shared poll service. Absent
/// settings protect nothing and make the two poll routes unavailable, leaving
/// every existing surface unchanged.
#[derive(Clone)]
pub struct ForwardPollSettings {
    /// Deployment credential policy and protected-operation mapping.
    pub trusted_context: Arc<TrustedContextConfig>,
    /// Shared zero-I/O-validation poll service.
    pub service: Arc<ForwardPollService>,
}

/// One best-effort thread-owner cache entry.
///
/// [`ThreadOwnerEntry::Known`] records the provider instance a listing proved
/// owns the thread. [`ThreadOwnerEntry::Absent`] is a bounded negative entry:
/// no configured provider listed the id when the scan completed, and a new
/// scan is allowed once `until` passes. Inserting a positive entry replaces an
/// absence immediately, so a later listing that contains the id supersedes it.
#[derive(Debug, Clone)]
pub enum ThreadOwnerEntry {
    /// The provider instance last observed listing this thread.
    Known(String),
    /// No configured provider listed this thread before `until`.
    Absent {
        /// Instant after which a fresh ownership scan is allowed.
        until: std::time::Instant,
    },
}

/// Shared application state — holds all registered providers.
#[derive(Clone)]
pub struct AppState {
    /// All registered providers, keyed by their ID.
    pub providers: Vec<Arc<dyn MessageProvider>>,
    /// Best-effort cache mapping Iris thread IDs seen through the HTTP API to
    /// their observed owner or a bounded negative result.
    pub thread_owners: Arc<RwLock<HashMap<String, ThreadOwnerEntry>>>,
    /// Provider instances observed listing each thread ID.
    ///
    /// Unlike the single-owner cache this retains every observation, so a
    /// source-granted request can resolve the thread inside its own grant and
    /// distinguish "owned by an ungranted mailbox" from "unknown". It is
    /// ownership evidence, never an authorization cache: absent evidence fails
    /// closed for an explicit grant.
    pub thread_sources: Arc<RwLock<HashMap<String, BTreeSet<String>>>>,
    /// Provider instances observed serving each stored attachment ID.
    pub attachment_sources: Arc<RwLock<HashMap<uuid::Uuid, BTreeSet<String>>>>,
    /// Attachment storage backend.
    pub attachments: Arc<dyn AttachmentStore>,
    /// Tamper-evident provider audit backend.
    pub audit: Arc<dyn AuditLog>,
    /// Durable normalized-batch backend, configured only for ingestion deployments.
    pub ingest: Option<Arc<dyn IngestStore>>,
    /// Sources permitted to submit normalized batches.
    pub ingest_sources: BTreeSet<String>,
    /// Per-source bearer secrets for normalized batch ingestion.
    pub ingest_secrets: BTreeMap<String, Arc<str>>,
    /// SSE delivery settings (wire-idle heartbeat interval).
    pub sse: SseSettings,
    /// Private process-local owner of SSE replay retention and future fan-out.
    pub(crate) replay_broker: ReplayBroker,
    /// Optional static bearer token for the general HTTP API.
    pub api_token: Option<Arc<str>>,
    /// Declared authorization mode.
    pub auth_mode: AuthModeSetting,
    /// Durable scoped-token authority settings, when the mode resolves them.
    pub scoped_auth: Option<ScopedAuthSettings>,
    /// Optional forward-poll trusted context and service.
    pub forward_poll: Option<ForwardPollSettings>,
}

/// Creates the Axum application with all routes wired.
pub fn create_app(
    providers: Vec<Arc<dyn MessageProvider>>,
    attachments: Arc<dyn AttachmentStore>,
    audit: Arc<dyn AuditLog>,
) -> Router {
    create_app_with_ingest(providers, attachments, audit, None, [], BTreeMap::new())
}

/// Creates the application with the optional configured ingest boundary.
///
/// The route remains generated in every build, but returns unavailable until both
/// the transactional store and a source-specific secret are configured.
pub fn create_app_with_ingest(
    providers: Vec<Arc<dyn MessageProvider>>,
    attachments: Arc<dyn AttachmentStore>,
    audit: Arc<dyn AuditLog>,
    ingest: Option<Arc<dyn IngestStore>>,
    ingest_sources: impl IntoIterator<Item = String>,
    ingest_secrets: BTreeMap<String, String>,
) -> Router {
    create_app_with_ingest_and_sse(
        providers,
        attachments,
        audit,
        ingest,
        ingest_sources,
        ingest_secrets,
        SseSettings::default(),
    )
}

/// Creates the application with explicit SSE settings.
///
/// [`create_app`] uses the design defaults (15s heartbeat); tests use this
/// constructor to shrink the heartbeat interval deterministically.
pub fn create_app_with_sse(
    providers: Vec<Arc<dyn MessageProvider>>,
    attachments: Arc<dyn AttachmentStore>,
    audit: Arc<dyn AuditLog>,
    sse: SseSettings,
) -> Router {
    create_app_with_ingest_and_sse(
        providers,
        attachments,
        audit,
        None,
        [],
        BTreeMap::new(),
        sse,
    )
}

/// Creates the application with explicit ingest and SSE settings.
pub fn create_app_with_ingest_and_sse(
    providers: Vec<Arc<dyn MessageProvider>>,
    attachments: Arc<dyn AttachmentStore>,
    audit: Arc<dyn AuditLog>,
    ingest: Option<Arc<dyn IngestStore>>,
    ingest_sources: impl IntoIterator<Item = String>,
    ingest_secrets: BTreeMap<String, String>,
    sse: SseSettings,
) -> Router {
    create_app_with_ingest_sse_and_api_token(
        providers,
        attachments,
        audit,
        ingest,
        ingest_sources,
        ingest_secrets,
        sse,
        None,
    )
}

/// Creates the application with explicit ingestion, SSE, and HTTP bearer-token settings.
#[allow(clippy::too_many_arguments)]
pub fn create_app_with_ingest_sse_and_api_token(
    providers: Vec<Arc<dyn MessageProvider>>,
    attachments: Arc<dyn AttachmentStore>,
    audit: Arc<dyn AuditLog>,
    ingest: Option<Arc<dyn IngestStore>>,
    ingest_sources: impl IntoIterator<Item = String>,
    ingest_secrets: BTreeMap<String, String>,
    sse: SseSettings,
    api_token: Option<String>,
) -> Router {
    create_app_with_ingest_sse_api_token_and_publication(
        providers,
        attachments,
        audit,
        ingest,
        ingest_sources,
        ingest_secrets,
        sse,
        api_token,
        IngestPublicationSettings::default(),
    )
}

/// Creates the application with explicit committed-ingest publication settings.
///
/// When an ingest store is configured, this constructor starts the one
/// server-owned durable-commit scanner/publisher. It scans the store's
/// publication outbox, resolves each record through the durable reader, and
/// hands the exact messages to the single server broker; it never relies on the
/// HTTP writer having observed the commit.
#[allow(clippy::too_many_arguments)]
pub fn create_app_with_ingest_sse_api_token_and_publication(
    providers: Vec<Arc<dyn MessageProvider>>,
    attachments: Arc<dyn AttachmentStore>,
    audit: Arc<dyn AuditLog>,
    ingest: Option<Arc<dyn IngestStore>>,
    ingest_sources: impl IntoIterator<Item = String>,
    ingest_secrets: BTreeMap<String, String>,
    sse: SseSettings,
    api_token: Option<String>,
    publication: IngestPublicationSettings,
) -> Router {
    create_app_with_ingest_sse_api_token_publication_and_cors(
        providers,
        attachments,
        audit,
        ingest,
        ingest_sources,
        ingest_secrets,
        sse,
        api_token,
        publication,
        Vec::new(),
    )
}

/// Creates the application with explicit ingestion, SSE, HTTP bearer-token, and
/// CORS allowlist settings.
///
/// An empty `cors_allowed_origins` list keeps the pre-CORS behavior: no CORS
/// headers are emitted and preflight requests are handled by the normal route
/// and authentication stack.
#[allow(clippy::too_many_arguments)]
pub fn create_app_with_ingest_sse_api_token_and_cors(
    providers: Vec<Arc<dyn MessageProvider>>,
    attachments: Arc<dyn AttachmentStore>,
    audit: Arc<dyn AuditLog>,
    ingest: Option<Arc<dyn IngestStore>>,
    ingest_sources: impl IntoIterator<Item = String>,
    ingest_secrets: BTreeMap<String, String>,
    sse: SseSettings,
    api_token: Option<String>,
    cors_allowed_origins: Vec<HeaderValue>,
) -> Router {
    create_app_with_ingest_sse_api_token_publication_and_cors(
        providers,
        attachments,
        audit,
        ingest,
        ingest_sources,
        ingest_secrets,
        sse,
        api_token,
        IngestPublicationSettings::default(),
        cors_allowed_origins,
    )
}

/// Creates the application with explicit ingestion, SSE, HTTP bearer-token,
/// committed-ingest publication, and CORS allowlist settings.
///
/// This is the shared implementation behind the narrower constructors:
/// `publication` configures the server-owned durable-commit publisher and
/// `cors_allowed_origins` configures the exact-origin browser allowlist.
#[allow(clippy::too_many_arguments)]
pub fn create_app_with_ingest_sse_api_token_publication_and_cors(
    providers: Vec<Arc<dyn MessageProvider>>,
    attachments: Arc<dyn AttachmentStore>,
    audit: Arc<dyn AuditLog>,
    ingest: Option<Arc<dyn IngestStore>>,
    ingest_sources: impl IntoIterator<Item = String>,
    ingest_secrets: BTreeMap<String, String>,
    sse: SseSettings,
    api_token: Option<String>,
    publication: IngestPublicationSettings,
    cors_allowed_origins: Vec<HeaderValue>,
) -> Router {
    create_app_with_forward_poll(
        providers,
        attachments,
        audit,
        ingest,
        ingest_sources,
        ingest_secrets,
        sse,
        api_token,
        publication,
        cors_allowed_origins,
        None,
    )
}

/// Creates the application with optional forward-poll trusted context.
///
/// With `forward_poll: None` the two generated poll routes remain mounted but
/// unavailable (503 `forward_cursor_auth_unavailable`) and every existing
/// surface is byte-identical.
#[allow(clippy::too_many_arguments)]
pub fn create_app_with_forward_poll(
    providers: Vec<Arc<dyn MessageProvider>>,
    attachments: Arc<dyn AttachmentStore>,
    audit: Arc<dyn AuditLog>,
    ingest: Option<Arc<dyn IngestStore>>,
    ingest_sources: impl IntoIterator<Item = String>,
    ingest_secrets: BTreeMap<String, String>,
    sse: SseSettings,
    api_token: Option<String>,
    publication: IngestPublicationSettings,
    cors_allowed_origins: Vec<HeaderValue>,
    forward_poll: Option<ForwardPollSettings>,
) -> Router {
    create_app_with_auth_settings(
        providers,
        attachments,
        audit,
        ingest,
        ingest_sources,
        ingest_secrets,
        sse,
        api_token,
        publication,
        cors_allowed_origins,
        forward_poll,
        AuthSettings::default(),
    )
}

/// Creates the application with an explicit authorization mode.
///
/// [`AuthSettings::default`] is `static_bearer`, which keeps every existing
/// caller byte-identical. A scoped-capable mode without durable authority
/// settings fails closed at the gate with 503.
#[allow(clippy::too_many_arguments)]
pub fn create_app_with_auth_settings(
    providers: Vec<Arc<dyn MessageProvider>>,
    attachments: Arc<dyn AttachmentStore>,
    audit: Arc<dyn AuditLog>,
    ingest: Option<Arc<dyn IngestStore>>,
    ingest_sources: impl IntoIterator<Item = String>,
    ingest_secrets: BTreeMap<String, String>,
    sse: SseSettings,
    api_token: Option<String>,
    publication: IngestPublicationSettings,
    cors_allowed_origins: Vec<HeaderValue>,
    forward_poll: Option<ForwardPollSettings>,
    auth: AuthSettings,
) -> Router {
    let ingest_sources = ingest_sources.into_iter().collect();
    // A blank configuration value must never turn into a valid empty bearer token.
    let ingest_secrets = ingest_secrets
        .into_iter()
        .filter(|(_, secret)| !secret.trim().is_empty())
        .map(|(source, secret)| (source, Arc::from(secret)))
        .collect();
    let state = AppState {
        providers,
        thread_owners: Arc::new(RwLock::new(HashMap::new())),
        thread_sources: Arc::new(RwLock::new(HashMap::new())),
        attachment_sources: Arc::new(RwLock::new(HashMap::new())),
        attachments,
        audit,
        ingest,
        ingest_sources,
        ingest_secrets,
        sse,
        replay_broker: ReplayBroker::new(),
        api_token: api_token
            .filter(|token| !token.trim().is_empty())
            .map(Arc::from),
        auth_mode: auth.mode,
        scoped_auth: auth.scoped,
        forward_poll,
    };
    if let Some(store) = state.ingest.clone() {
        let publisher = IngestPublisher::new(store, state.replay_broker.clone(), publication);
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(publisher.run_forever());
            }
            Err(_) => {
                tracing::warn!("ingest publisher not started: no Tokio runtime is active");
            }
        }
    }
    routes::router_with_cors(state, cors_allowed_origins)
}
