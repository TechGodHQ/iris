//! One composed authorization gate for every HTTP surface.
//!
//! This module replaces the previous split (`api_auth` for the general API and
//! `forward_poll_auth` for the two poll routes) with one decision in the
//! reviewed order: extract the credential, resolve it against the declared
//! authority (or the mode's compatibility class), check the operation's scope,
//! construct the private context, then dispatch. `/health` is the only open
//! route.
//!
//! The three reviewed modes are explicit and mutually exclusive:
//!
//! * [`AuthModeSetting::StaticBearer`] — today's behavior. The deployment-wide
//!   static bearer protects the API; the two poll routes keep their
//!   trusted-context reader credential. No authority store is read.
//! * [`AuthModeSetting::StaticBearerPlusScoped`] — the static bearer and the
//!   poll reader credential remain accepted as compatibility classes, and a
//!   scoped token is additionally resolved against durable authority.
//! * [`AuthModeSetting::ScopedTokens`] — only scoped tokens are accepted; the
//!   static bearer and reader credentials are refused.
//!
//! A failed scoped credential is never retried as the static token. Scoped
//! admissions are re-read from the authority on every request: there is no
//! positive cache.

use std::{
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    Json,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use iris_core::{
    AuditAction, AuditCaller, AuditEvent, AuthenticatedContext, AuthorityAdmissionError,
    AuthorityGeneration, ClockSkew, CredentialEpoch, PrincipalContext, ReaderGrants,
    ReaderOperation, Scope, ScopedTokenAuthority, SourceId, TokenAuthorityError, TokenRejection,
    parse_bearer_header,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::app::AppState;
use crate::trusted_context::{ForwardPollContextRejection, ResolvedPrincipal};

tokio::task_local! {
    /// The authentication outcome for the current request.
    ///
    /// The authorization gate binds this for every authenticated request so
    /// handlers reached through the generated HTTP/MCP dispatch can apply the
    /// caller's source grants without re-parsing credentials. A handler with
    /// no bound value is a local-process invocation (CLI/MCP stdio) and keeps
    /// the unrestricted historical behavior.
    pub static REQUEST_AUTH: RequestAuth;
}

/// The authentication outcome bound to this request, when one is present.
#[must_use]
pub fn current_request_auth() -> Option<RequestAuth> {
    REQUEST_AUTH.try_with(Clone::clone).ok()
}

/// Run the downstream router with the request's authentication outcome bound.
async fn run_with_auth(auth: RequestAuth, request: Request, next: Next) -> Response {
    let caller = caller_for_auth(&auth);
    iris_audit::with_audit_caller(caller, REQUEST_AUTH.scope(auth, next.run(request))).await
}

/// The non-secret audit identity of an admitted request.
fn caller_for_auth(auth: &RequestAuth) -> AuditCaller {
    match auth {
        RequestAuth::StaticBearer => AuditCaller::static_bearer(),
        RequestAuth::Scoped(context) => caller_for_context(context),
    }
}

/// The non-secret audit identity of one scoped token context.
fn caller_for_context(context: &AuthenticatedContext) -> AuditCaller {
    AuditCaller::scoped(
        context.token_id().as_str(),
        context.principal_id().as_str(),
        context.client_id().as_str(),
    )
}

/// Minimum spacing between denial-audit entries for one identity and reason.
///
/// A flood of rejected requests must not grow the audit log without bound: at
/// most one entry per reason, operation and caller identity is written per
/// window. Denials are still answered exactly as before.
const DENIAL_AUDIT_WINDOW: Duration = Duration::from_secs(60);

/// Upper bound on the denial bucketing map, so hostile token ids cannot grow
/// process memory without bound.
const DENIAL_AUDIT_MAX_BUCKETS: usize = 1024;

/// Last denial-audit instant per `reason:operation:identity` bucket.
static DENIAL_AUDIT_BUCKETS: LazyLock<Mutex<HashMap<String, Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Whether this denial should be written now, per the bounded window.
fn denial_bucket_open(key: &str) -> bool {
    let now = Instant::now();
    let Ok(mut buckets) = DENIAL_AUDIT_BUCKETS.lock() else {
        return true;
    };
    buckets.retain(|_, at| now.duration_since(*at) < DENIAL_AUDIT_WINDOW);
    if buckets.len() >= DENIAL_AUDIT_MAX_BUCKETS {
        buckets.clear();
    }
    if buckets.contains_key(key) {
        return false;
    }
    buckets.insert(key.to_owned(), now);
    true
}

/// Record one content-free `authorization_denied` audit entry.
///
/// The event names the operation, the stable reason code and the caller when
/// it is known; it never carries a credential, header or request body. A
/// failed append cannot change the denial response.
async fn audit_denial(
    state: &AppState,
    operation: Option<Operation>,
    reason: &str,
    caller: AuditCaller,
) {
    let operation_name = operation.map_or("unknown", Operation::name);
    let identity = caller.token_id.as_deref().unwrap_or("-");
    let key = format!("{reason}:{operation_name}:{identity}");
    if !denial_bucket_open(&key) {
        return;
    }
    let event = AuditEvent {
        action: AuditAction::AuthorizationDenied,
        provider: "auth".to_owned(),
        source_id: None,
        timestamp: chrono::Utc::now(),
        metadata: serde_json::json!({"operation": operation_name, "reason": reason}),
        caller: Some(caller),
    };
    let _ = state.audit.record(event).await;
}

/// Record the uniform scoped-only refusal for one ingest surface.
///
/// `POST /ingest` and the MCP `ingest_batch` tool share the same credential
/// class answer, so their denial-audit entry is composed once.
async fn audit_ingest_requires_scoped_token(state: &AppState) {
    audit_denial(
        state,
        Some(Operation::IngestBatch),
        "ingest_requires_scoped_token",
        AuditCaller::unattributed(),
    )
    .await;
}

/// The configured authorization mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AuthModeSetting {
    /// Today's deployment-wide static bearer (plus poll reader credentials).
    #[default]
    StaticBearer,
    /// The static bearer and poll reader credentials remain accepted, and
    /// scoped tokens are additionally resolved against durable authority.
    StaticBearerPlusScoped,
    /// Only scoped tokens are accepted.
    ScopedTokens,
}

impl AuthModeSetting {
    /// Resolve one exact configuration name.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "static_bearer" => Some(Self::StaticBearer),
            "static_bearer_plus_scoped" => Some(Self::StaticBearerPlusScoped),
            "scoped_tokens" => Some(Self::ScopedTokens),
            _ => None,
        }
    }

    /// The exact configuration name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StaticBearer => "static_bearer",
            Self::StaticBearerPlusScoped => "static_bearer_plus_scoped",
            Self::ScopedTokens => "scoped_tokens",
        }
    }

    /// Whether this mode resolves scoped tokens.
    #[must_use]
    pub const fn accepts_scoped(self) -> bool {
        !matches!(self, Self::StaticBearer)
    }

    /// Whether this mode accepts the compatibility static bearer.
    #[must_use]
    pub const fn accepts_static(self) -> bool {
        !matches!(self, Self::ScopedTokens)
    }
}

/// Durable authority settings for scoped tokens.
#[derive(Clone)]
pub struct ScopedAuthSettings {
    /// The durable authority the gate resolves credentials against.
    pub authority: Arc<dyn ScopedTokenAuthority>,
    /// Minimum authority generation this deployment will serve.
    pub generation_floor: AuthorityGeneration,
    /// Bounded clock skew applied to token lifetime checks.
    pub clock_skew: ClockSkew,
}

/// Explicit authorization configuration for one application.
#[derive(Clone, Default)]
pub struct AuthSettings {
    /// The declared mode.
    pub mode: AuthModeSetting,
    /// Durable authority settings; required for every scoped-capable mode.
    pub scoped: Option<ScopedAuthSettings>,
}

/// How one request authenticated before its handler ran.
#[derive(Debug, Clone)]
pub enum RequestAuth {
    /// The deployment-wide static bearer (no scopes; today's behavior).
    StaticBearer,
    /// A scoped token admitted by durable authority.
    Scoped(AuthenticatedContext),
}

impl RequestAuth {
    /// The scoped context, when the request authenticated with a scoped token.
    #[must_use]
    pub const fn scoped(&self) -> Option<&AuthenticatedContext> {
        match self {
            Self::StaticBearer => None,
            Self::Scoped(context) => Some(context),
        }
    }
}

/// One HTTP operation with a declared scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Operation {
    /// `GET /status`.
    Status,
    /// `GET /providers`.
    ListProviders,
    /// `GET /threads`.
    ListThreads,
    /// `GET /contacts`.
    ListContacts,
    /// `GET /messages/{thread_id}`.
    ListMessages,
    /// `GET /v2/messages/{thread_id}`.
    ListMessagesV2,
    /// `GET /v2/threads`.
    ListThreadsV2,
    /// `GET /v2/contacts`.
    ListContactsV2,
    /// `GET /poll/threads`.
    PollThreads,
    /// `GET /poll/messages/{thread_id}`.
    PollMessages,
    /// `POST /messages/{thread_id}`.
    SendMessage,
    /// `GET /audit`.
    AuditQuery,
    /// `POST /ingest`.
    IngestBatch,
    /// `GET /v1/events`.
    SubscribeEvents,
    /// `GET /v1/attachments/{id}/content`.
    AttachmentContent,
    /// `GET /contract`.
    Contract,
}

impl Operation {
    /// Every operation in declaration order.
    pub const ALL: [Self; 16] = [
        Self::Status,
        Self::ListProviders,
        Self::ListThreads,
        Self::ListContacts,
        Self::ListMessages,
        Self::ListMessagesV2,
        Self::ListThreadsV2,
        Self::ListContactsV2,
        Self::PollThreads,
        Self::PollMessages,
        Self::SendMessage,
        Self::AuditQuery,
        Self::IngestBatch,
        Self::SubscribeEvents,
        Self::AttachmentContent,
        Self::Contract,
    ];

    /// The generated operation name, where one exists.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Status => "status",
            Self::ListProviders => "list_providers",
            Self::ListThreads => "list_threads",
            Self::ListContacts => "list_contacts",
            Self::ListMessages => "list_messages",
            Self::ListMessagesV2 => "list_messages_v2",
            Self::ListThreadsV2 => "list_threads_v2",
            Self::ListContactsV2 => "list_contacts_v2",
            Self::PollThreads => "poll_threads",
            Self::PollMessages => "poll_messages",
            Self::SendMessage => "send_message",
            Self::AuditQuery => "audit_query",
            Self::IngestBatch => "ingest_batch",
            Self::SubscribeEvents => "subscribe_events",
            Self::AttachmentContent => "attachment_content",
            Self::Contract => "contract",
        }
    }

    /// The exact reviewed scope for this operation.
    ///
    /// This is the single operation-to-scope declaration. It is exhaustive by
    /// construction; a new generated operation with no arm here fails the
    /// completeness test below.
    #[must_use]
    pub const fn scope(self) -> Scope {
        match self {
            Self::Status | Self::ListProviders | Self::Contract => Scope::StatusRead,
            Self::ListThreads
            | Self::ListContacts
            | Self::ListMessages
            | Self::ListMessagesV2
            | Self::ListThreadsV2
            | Self::ListContactsV2
            | Self::PollThreads
            | Self::PollMessages => Scope::MessagesRead,
            Self::SendMessage => Scope::MessagesSend,
            Self::AuditQuery => Scope::AuditRead,
            Self::IngestBatch => Scope::IngestWrite,
            Self::SubscribeEvents => Scope::EventsRead,
            Self::AttachmentContent => Scope::AttachmentsRead,
        }
    }

    /// Resolve one generated operation name.
    #[must_use]
    pub fn from_generated_name(name: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|operation| operation.name() == name)
    }
}

/// The single authorization middleware for the whole HTTP router.
///
/// `/health` is the only unauthenticated route. Every other request is
/// authenticated in exactly one declared mode, and a scoped request is
/// scope-checked before dispatch.
pub async fn authorization_gate(
    State(state): State<AppState>,
    mut request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path().to_owned();
    if path == "/health" {
        return next.run(request).await;
    }
    let operation = operation_for_request(request.method(), &path);
    let poll_operation = poll_operation_for_path(&path);

    if !state.auth_mode.accepts_scoped() {
        // static_bearer: byte-identical to the previous split behavior, except
        // that `/ingest` is a scoped-only surface in every mode.
        if operation == Some(Operation::IngestBatch) {
            audit_ingest_requires_scoped_token(&state).await;
            return ingest_requires_scoped_token();
        }
        if let Some(reader_operation) = poll_operation {
            return run_forward_poll_compatibility(&state, reader_operation, request, next).await;
        }
        if state.api_token.is_none() {
            request.extensions_mut().insert(RequestAuth::StaticBearer);
            return run_with_auth(RequestAuth::StaticBearer, request, next).await;
        }
        let expected = state.api_token.as_deref().expect("checked above");
        if static_credential(request.headers(), expected) {
            request.extensions_mut().insert(RequestAuth::StaticBearer);
            return run_with_auth(RequestAuth::StaticBearer, request, next).await;
        }
        audit_denial(
            &state,
            operation,
            "invalid_static_bearer",
            AuditCaller::unattributed(),
        )
        .await;
        return static_unauthorized();
    }

    // Scoped-capable modes. The static fast path is intentionally skipped for
    // the two poll routes (they dispatch through the reader-principal seam) and
    // for `/ingest`, which requires a scoped key with a source grant in every
    // mode. A presented deployment-wide token is answered explicitly instead of
    // falling through as an unknown token.
    if operation == Some(Operation::IngestBatch)
        && state.auth_mode.accepts_static()
        && let Some(expected) = state.api_token.as_deref()
        && static_credential(request.headers(), expected)
    {
        audit_ingest_requires_scoped_token(&state).await;
        return ingest_requires_scoped_token();
    }
    if poll_operation.is_none()
        && operation != Some(Operation::IngestBatch)
        && state.auth_mode.accepts_static()
        && let Some(expected) = state.api_token.as_deref()
        && static_credential(request.headers(), expected)
    {
        request.extensions_mut().insert(RequestAuth::StaticBearer);
        return run_with_auth(RequestAuth::StaticBearer, request, next).await;
    }

    let attempt = admit_scoped(&state, request.headers()).await;
    match attempt {
        ScopedAttempt::Admitted(context) => {
            let Some(operation) = operation.or_else(|| {
                poll_operation.map(|reader| match reader {
                    ReaderOperation::PollThreads => Operation::PollThreads,
                    ReaderOperation::PollMessages => Operation::PollMessages,
                    _ => Operation::Status,
                })
            }) else {
                // An unknown path authenticates, then falls through to the
                // router's own 404/405; there is no operation to scope-check.
                let auth = RequestAuth::Scoped(context);
                request.extensions_mut().insert(auth.clone());
                return run_with_auth(auth, request, next).await;
            };
            if context.authorize(operation.scope()).is_err() {
                audit_denial(
                    &state,
                    Some(operation),
                    TokenRejection::InsufficientScope.code(),
                    caller_for_context(&context),
                )
                .await;
                return scope_denied(operation.scope());
            }
            if let Some(reader_operation) = poll_operation {
                request
                    .extensions_mut()
                    .insert(ResolvedPrincipal(poll_principal(
                        &context,
                        reader_operation,
                    )));
            }
            let auth = RequestAuth::Scoped(context);
            request.extensions_mut().insert(auth.clone());
            if operation == Operation::IngestBatch {
                return admit_ingest_source(&state, auth, request, next).await;
            }
            run_with_auth(auth, request, next).await
        }
        ScopedAttempt::NotScoped
            if poll_operation.is_some() && state.auth_mode.accepts_static() =>
        {
            // The credential is not a scoped token. In a compatibility mode the
            // poll routes keep their reader-credential class, byte-identical to
            // the pre-existing forward-poll adapter.
            let reader_operation = poll_operation.expect("checked above");
            run_forward_poll_compatibility(&state, reader_operation, request, next).await
        }
        other => scoped_denial_response(&state, operation, other).await,
    }
}

/// Answer one refused scoped attempt after recording its bounded denial entry.
async fn scoped_denial_response(
    state: &AppState,
    operation: Option<Operation>,
    attempt: ScopedAttempt,
) -> Response {
    match attempt {
        ScopedAttempt::Admitted(_) => unreachable!("an admitted request is not a denial"),
        ScopedAttempt::NotScoped => {
            audit_denial(
                state,
                operation,
                TokenRejection::UnknownToken.code(),
                AuditCaller::unattributed(),
            )
            .await;
            scoped_unauthorized(TokenRejection::UnknownToken)
        }
        ScopedAttempt::Denied(rejection) => {
            audit_denial(
                state,
                operation,
                rejection.code(),
                AuditCaller::unattributed(),
            )
            .await;
            scoped_unauthorized(rejection)
        }
        ScopedAttempt::Unavailable(error) => {
            audit_denial(
                state,
                operation,
                "authority_unavailable",
                AuditCaller::unattributed(),
            )
            .await;
            authority_unavailable(&error)
        }
    }
}

/// Per-tool enforcement for the MCP Streamable HTTP mount.
///
/// The outer [`authorization_gate`] has already authenticated the request. The
/// JSON-RPC `tools/call` entries are read from the bounded request body and
/// must hold exactly the same scope as the equivalent HTTP operation. The MCP
/// mount is also an ingest surface: an `ingest_batch` call composes the same
/// credential class, body bound and source-grant decisions as `POST /ingest`
/// before dispatch, so it is never an alternate path around them.
///
/// Protocol methods such as `server/discover` and `tools/list` require
/// authentication but no operation scope.
pub async fn authorize_mcp_tool(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if request.method() != Method::POST {
        return next.run(request).await;
    }
    let (parts, body) = request.into_parts();
    let Ok(bytes) = to_bytes(body, MAX_MCP_REQUEST_BYTES).await else {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(AuthErrorBody {
                error: "invalid_request",
                error_description: "MCP request body exceeds the configured limit".to_owned(),
            }),
        )
            .into_response();
    };
    let calls = tools_calls(&bytes);
    let scoped = parts
        .extensions
        .get::<RequestAuth>()
        .and_then(RequestAuth::scoped);
    // The same per-operation scope as the equivalent HTTP row, checked before
    // any ingest argument inspection.
    if let Some(context) = scoped {
        for call in &calls {
            let Some(operation) = Operation::from_generated_name(&call.name) else {
                // Undeclared tools are rejected by the MCP runtime; there is no
                // operation scope to enforce.
                continue;
            };
            if context.authorize(operation.scope()).is_err() {
                audit_denial(
                    &state,
                    Some(operation),
                    TokenRejection::InsufficientScope.code(),
                    caller_for_context(context),
                )
                .await;
                return scope_denied(operation.scope());
            }
        }
    }
    let ingest_calls: Vec<&ToolsCall> = calls
        .iter()
        .filter(|call| call.name == Operation::IngestBatch.name())
        .collect();
    if let Some(response) = admit_mcp_ingest(&state, scoped, &bytes, &ingest_calls).await {
        return response;
    }
    next.run(Request::from_parts(parts, Body::from(bytes)))
        .await
}

/// Compose the `/ingest` credential class, body bound and source-grant checks
/// for the MCP `ingest_batch` calls in one bounded request body.
///
/// Returns the denial response, or `None` when every call is admitted. The
/// operation scope was already enforced by [`authorize_mcp_tool`]; a static
/// compatibility request never reaches this mount's ingest surface. A denial
/// produces zero store writes and the same secret-free answer as `POST /ingest`.
async fn admit_mcp_ingest(
    state: &AppState,
    scoped: Option<&AuthenticatedContext>,
    bytes: &[u8],
    ingest_calls: &[&ToolsCall],
) -> Option<Response> {
    if ingest_calls.is_empty() {
        return None;
    }
    // Compatibility static auth never opens ingest, on this surface either.
    // The refusal depends only on the tool call, never on its arguments.
    let Some(context) = scoped else {
        audit_ingest_requires_scoped_token(state).await;
        return Some(ingest_requires_scoped_token());
    };
    // The same bounded body as POST /ingest.
    if bytes.len() > MAX_INGEST_BODY_BYTES {
        return Some(ingest_bad_request(
            "ingest request body exceeds the configured limit",
        ));
    }
    for call in ingest_calls {
        // A call without a readable `batch.source` cannot name a registered
        // source; leave it to the shared handler's own 400, which performs no
        // store write.
        let Some(source) = ingest_call_source(call) else {
            continue;
        };
        let registered = state.ingest_sources.contains(&source);
        let granted = SourceId::new(&source)
            .is_ok_and(|source_id| context.authorize_source(&source_id).is_ok());
        if !registered || !granted {
            audit_denial(
                state,
                Some(Operation::IngestBatch),
                "resource_not_granted",
                caller_for_context(context),
            )
            .await;
            return Some(resource_not_granted());
        }
    }
    None
}

/// Upper bound on one buffered MCP request body, matching the MCP runtime.
const MAX_MCP_REQUEST_BYTES: usize = 8 * 1024 * 1024;

/// The operation a method/path serves, if it is a declared route.
#[must_use]
pub fn operation_for_request(method: &Method, path: &str) -> Option<Operation> {
    if method == Method::GET || method == Method::HEAD {
        match path {
            "/status" => return Some(Operation::Status),
            "/providers" => return Some(Operation::ListProviders),
            "/threads" => return Some(Operation::ListThreads),
            "/contacts" => return Some(Operation::ListContacts),
            "/v2/threads" => return Some(Operation::ListThreadsV2),
            "/v2/contacts" => return Some(Operation::ListContactsV2),
            "/audit" => return Some(Operation::AuditQuery),
            "/v1/events" => return Some(Operation::SubscribeEvents),
            "/contract" => return Some(Operation::Contract),
            "/poll/threads" => return Some(Operation::PollThreads),
            _ => {}
        }
        if single_segment(path, "/messages/").is_some() {
            return Some(Operation::ListMessages);
        }
        if single_segment(path, "/v2/messages/").is_some() {
            return Some(Operation::ListMessagesV2);
        }
        if single_segment(path, "/poll/messages/").is_some() {
            return Some(Operation::PollMessages);
        }
        if attachment_content_id(path).is_some() {
            return Some(Operation::AttachmentContent);
        }
    } else if method == Method::POST {
        if single_segment(path, "/messages/").is_some() {
            return Some(Operation::SendMessage);
        }
        if path == "/ingest" {
            return Some(Operation::IngestBatch);
        }
    }
    None
}

/// The reader operation a poll path serves, if any.
fn poll_operation_for_path(path: &str) -> Option<ReaderOperation> {
    if path == "/poll/threads" {
        return Some(ReaderOperation::PollThreads);
    }
    single_segment(path, "/poll/messages/").map(|_| ReaderOperation::PollMessages)
}

/// One path segment after `prefix`, with no further slash.
fn single_segment<'a>(path: &'a str, prefix: &str) -> Option<&'a str> {
    let rest = path.strip_prefix(prefix)?;
    if rest.is_empty() || rest.contains('/') {
        None
    } else {
        Some(rest)
    }
}

/// The attachment id in the handwritten `GET /v1/attachments/{id}/content`
/// route.
///
/// The remainder after the prefix always carries the `content` segment, so
/// [`single_segment`] cannot match this route. Require exactly
/// `<non-empty id>/content`: one further slash, no trailing or additional
/// segment.
fn attachment_content_id(path: &str) -> Option<&str> {
    let rest = path.strip_prefix("/v1/attachments/")?;
    let (id, tail) = rest.split_once('/')?;
    if id.is_empty() || tail != "content" {
        return None;
    }
    Some(id)
}

/// Upper bound on one buffered `/ingest` body, matching the durable store's
/// input envelope. The credential is authenticated before this bound is applied.
const MAX_INGEST_BODY_BYTES: usize = 1024 * 1024;

/// The one declared `/ingest` request envelope.
#[derive(Deserialize)]
struct IngestEnvelope {
    batch: IngestSource,
}

/// The source a batch names, read only to compose the grants check.
#[derive(Deserialize)]
struct IngestSource {
    source: String,
}

/// Compose the source-registration and source-grant checks for `/ingest`.
///
/// The composed order is: the credential was already authenticated and scope
/// checked by [`authorization_gate`]; this function reads the bounded body,
/// parses the named source, requires that source to be registered and inside
/// the token's exact source grants, and only then dispatches to the generated
/// handler. A denial produces zero store writes and reveals nothing about
/// another source's registration.
async fn admit_ingest_source(
    state: &AppState,
    auth: RequestAuth,
    request: Request,
    next: Next,
) -> Response {
    let (parts, body) = request.into_parts();
    let Ok(bytes) = to_bytes(body, MAX_INGEST_BODY_BYTES).await else {
        return ingest_bad_request("ingest request body exceeds the configured limit");
    };
    let source = match serde_json::from_slice::<IngestEnvelope>(&bytes) {
        Ok(envelope) => envelope.batch.source,
        Err(_) => {
            return ingest_bad_request(
                "ingest request body must be a JSON object carrying a batch object with a string source",
            );
        }
    };
    let registered = state.ingest_sources.contains(&source);
    let granted = SourceId::new(&source).is_ok_and(|source_id| {
        auth.scoped()
            .is_some_and(|context| context.authorize_source(&source_id).is_ok())
    });
    if !registered || !granted {
        let caller = auth
            .scoped()
            .map_or_else(AuditCaller::unattributed, caller_for_context);
        audit_denial(
            state,
            Some(Operation::IngestBatch),
            "resource_not_granted",
            caller,
        )
        .await;
        return resource_not_granted();
    }
    run_with_auth(auth, Request::from_parts(parts, Body::from(bytes)), next).await
}

/// The uniform 400 for a body that cannot reach the durable store.
fn ingest_bad_request(error: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "error": error })),
    )
        .into_response()
}

/// 401 for `/ingest` outside scoped-token admission.
///
/// The surface never accepts the deployment-wide static token: a source-granted
/// scoped key is the only credential class that opens it, so the answer names
/// the replacement instead of pretending the static token was merely invalid.
fn ingest_requires_scoped_token() -> Response {
    let mut response = (
        StatusCode::UNAUTHORIZED,
        Json(AuthErrorBody {
            error: "ingest_requires_scoped_token",
            error_description: "POST /ingest requires a scoped token carrying iris.ingest.write and an exact source grant; the deployment static bearer does not open ingest".to_owned(),
        }),
    )
        .into_response();
    if let Ok(value) =
        header::HeaderValue::from_str("Bearer realm=\"iris\", error=\"invalid_token\"")
    {
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, value);
    }
    response
}

/// Resolve one scoped credential against durable authority.
enum ScopedAttempt {
    /// The authority admitted the credential.
    Admitted(AuthenticatedContext),
    /// The credential is not a scoped token.
    NotScoped,
    /// The authority answered and refused the credential.
    Denied(TokenRejection),
    /// The authority could not answer.
    Unavailable(TokenAuthorityError),
}

async fn admit_scoped(state: &AppState, headers: &HeaderMap) -> ScopedAttempt {
    let Some(settings) = state.scoped_auth.clone() else {
        return ScopedAttempt::Unavailable(TokenAuthorityError::Unavailable {
            reason: "no scoped-token authority is configured for the declared mode".to_owned(),
        });
    };
    let credential = match parse_bearer_header(
        headers
            .get_all(header::AUTHORIZATION)
            .iter()
            .filter_map(|value| value.to_str().ok()),
    ) {
        Ok(credential) => credential,
        Err(rejection) => return ScopedAttempt::Denied(rejection),
    };
    let now_unix = now_unix();
    let admission = tokio::task::spawn_blocking(move || {
        settings.authority.admit(
            &credential,
            now_unix,
            settings.clock_skew,
            settings.generation_floor,
        )
    })
    .await;
    match admission {
        Ok(Ok(context)) => ScopedAttempt::Admitted(context),
        Ok(Err(AuthorityAdmissionError::Rejected(TokenRejection::UnknownToken))) => {
            ScopedAttempt::NotScoped
        }
        Ok(Err(AuthorityAdmissionError::Rejected(rejection))) => ScopedAttempt::Denied(rejection),
        Ok(Err(AuthorityAdmissionError::Authority(error))) => ScopedAttempt::Unavailable(error),
        Err(error) => ScopedAttempt::Unavailable(TokenAuthorityError::Unavailable {
            reason: format!("the admission task did not complete: {error}"),
        }),
    }
}

/// Map a scoped token onto the reader-principal seam used by the poll routes.
fn poll_principal(context: &AuthenticatedContext, operation: ReaderOperation) -> PrincipalContext {
    PrincipalContext::new(
        context.principal_id().clone(),
        ReaderGrants::from_operations(&[operation]),
        // The epoch is opaque and never bound into cursors; the principal is
        // the stable cursor identity.
        CredentialEpoch::new(0),
    )
}

/// Run the pre-existing forward-poll reader-credential adapter unchanged.
///
/// This is the compatibility class for the two poll routes in
/// `static_bearer` and `static_bearer_plus_scoped`; it is not a second
/// authorization gate.
async fn run_forward_poll_compatibility(
    state: &AppState,
    operation: ReaderOperation,
    mut request: Request,
    next: Next,
) -> Response {
    let Some(settings) = state.forward_poll.as_ref() else {
        request
            .extensions_mut()
            .insert(ForwardPollContextRejection::Unavailable);
        return next.run(request).await;
    };
    match settings.trusted_context.resolve_headers(request.headers()) {
        Ok(context) => {
            if context.authorize(operation).is_err() {
                audit_denial(
                    state,
                    Some(poll_compat_operation(operation)),
                    "reader_grant_denied",
                    AuditCaller::unattributed(),
                )
                .await;
                request
                    .extensions_mut()
                    .insert(ForwardPollContextRejection::Authorization);
            } else {
                request.extensions_mut().insert(ResolvedPrincipal(context));
            }
        }
        Err(rejection) => {
            audit_denial(
                state,
                Some(poll_compat_operation(operation)),
                rejection.code(),
                AuditCaller::unattributed(),
            )
            .await;
            request
                .extensions_mut()
                .insert(ForwardPollContextRejection::Credential(rejection));
        }
    }
    run_with_auth(RequestAuth::StaticBearer, request, next).await
}

/// Map a reader operation onto its generated operation for denial attribution.
const fn poll_compat_operation(operation: ReaderOperation) -> Operation {
    match operation {
        ReaderOperation::PollThreads => Operation::PollThreads,
        ReaderOperation::PollMessages => Operation::PollMessages,
        ReaderOperation::ListProviders => Operation::ListProviders,
        ReaderOperation::ListThreads => Operation::ListThreads,
        ReaderOperation::ListMessages => Operation::ListMessages,
    }
}

/// Constant-time comparison for the compatibility static bearer.
pub(crate) fn constant_time_secret_eq(expected: &str, provided: &str) -> bool {
    let expected = Sha256::digest(expected.as_bytes());
    let provided = Sha256::digest(provided.as_bytes());
    let mut difference = 0_u8;
    for (left, right) in expected.iter().zip(provided.iter()) {
        difference |= left ^ right;
    }
    difference == 0
}

/// Whether the request presents exactly the configured static bearer.
fn static_credential(headers: &HeaderMap, expected: &str) -> bool {
    let authorization = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    authorization.is_some_and(|provided| constant_time_secret_eq(expected, provided))
}

/// Today's exact static-mode rejection body.
fn static_unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(serde_json::json!({ "error": "invalid or missing bearer authorization" })),
    )
        .into_response()
}

/// Secret-free scoped-mode error body.
#[derive(Debug, Serialize)]
struct AuthErrorBody {
    error: &'static str,
    error_description: String,
}

/// Scoped-mode 401 for a missing, malformed, unknown, expired or revoked token.
fn scoped_unauthorized(rejection: TokenRejection) -> Response {
    if rejection == TokenRejection::StaleGeneration {
        return stale_generation_response();
    }
    let mut response = (
        StatusCode::UNAUTHORIZED,
        Json(AuthErrorBody {
            error: "invalid_token",
            error_description: "valid service credential required".to_owned(),
        }),
    )
        .into_response();
    if let Ok(value) =
        header::HeaderValue::from_str("Bearer realm=\"iris\", error=\"invalid_token\"")
    {
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, value);
    }
    response
}

/// Scoped-mode 403 for a missing operation scope.
fn scope_denied(scope: Scope) -> Response {
    let required = scope.as_str();
    let mut response = (
        StatusCode::FORBIDDEN,
        Json(AuthErrorBody {
            error: "insufficient_scope",
            error_description: format!("required scope: {required}"),
        }),
    )
        .into_response();
    if let Ok(value) = header::HeaderValue::from_str(&format!(
        "Bearer realm=\"iris\", error=\"insufficient_scope\", scope=\"{required}\""
    )) {
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, value);
    }
    response
}

/// Scoped-mode 403 for a resource outside the credential's source grants.
///
/// The body carries no resource id, owner or existence detail: a denial looks
/// the same whether the item exists in another source or nowhere.
pub(crate) fn resource_not_granted() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(AuthErrorBody {
            error: "resource_not_granted",
            error_description: "resource is outside the credential's source grants".to_owned(),
        }),
    )
        .into_response()
}

/// Structured 404 for an attachment reference that cannot be resolved inside
/// the caller's grants. Unknown, archived and cross-source references share
/// this exact shape so none reveals another source's attachment existence.
pub(crate) fn attachment_not_available() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(serde_json::json!({ "error": "attachment_not_available" })),
    )
        .into_response()
}

/// Scoped-mode 503 when the authority cannot answer, and the stale-generation
/// 503 that requires operator action.
fn authority_unavailable(error: &TokenAuthorityError) -> Response {
    if matches!(error, TokenAuthorityError::StaleGeneration { .. }) {
        return stale_generation_response();
    }
    let mut response = (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(AuthErrorBody {
            error: "authorization_authority_unavailable",
            error_description: "token authority is unavailable".to_owned(),
        }),
    )
        .into_response();
    if let Ok(value) = header::HeaderValue::from_str("30") {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

/// Scoped-mode 503 for an authority generation below the configured floor.
fn stale_generation_response() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(AuthErrorBody {
            error: "authority_generation_stale",
            error_description: "token authority generation is stale; operator action is required"
                .to_owned(),
        }),
    )
        .into_response()
}

/// One JSON-RPC `tools/call` entry in an MCP request body.
struct ToolsCall {
    /// The generated tool name from `params.name`.
    name: String,
    /// The raw `params.arguments` value, when present.
    arguments: Option<Value>,
}

/// The JSON-RPC `tools/call` entries carried by this body.
///
/// Each entry is read from `params.name`/`params.arguments`, the same fields
/// the Streamable HTTP runtime dispatches. Array nesting is walked defensively
/// so a JSON-RPC batch wrapper cannot carry an unchecked call past this layer,
/// even though the pinned runtime currently accepts one message per body.
/// The body is data only: nothing here follows a client-provided destination.
fn tools_calls(bytes: &[u8]) -> Vec<ToolsCall> {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return Vec::new();
    };
    let mut calls = Vec::new();
    collect_tools_calls(&value, &mut calls);
    calls
}

fn collect_tools_calls(value: &Value, calls: &mut Vec<ToolsCall>) {
    if let Some(array) = value.as_array() {
        for entry in array {
            collect_tools_calls(entry, calls);
        }
        return;
    }
    if value.get("method").and_then(Value::as_str) != Some("tools/call") {
        return;
    }
    let Some(params) = value.get("params") else {
        return;
    };
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return;
    };
    calls.push(ToolsCall {
        name: name.to_owned(),
        arguments: params.get("arguments").cloned(),
    });
}

/// The batch source named by one `ingest_batch` tool call.
///
/// The generated location table routes the single `batch` argument to the
/// request body, so the source the shared handler will read is exactly
/// `arguments.batch.source`. A call without that string cannot name a batch
/// and is left to the handler's own 400, which performs no write.
fn ingest_call_source(call: &ToolsCall) -> Option<String> {
    call.arguments
        .as_ref()?
        .get("batch")?
        .get("source")?
        .as_str()
        .map(str::to_owned)
}

/// Current Unix time for token lifetime checks.
fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::generated::{GENERATED_ROUTES, GENERATED_SSE_ROUTES};
    use iris_core::{
        ClientId, SourceGrantSet, TokenDigest, TokenGrants, TokenId, TokenLifetime, TokenRecord,
        TokenSubject,
    };

    #[test]
    fn every_generated_operation_declares_a_scope() {
        for route in GENERATED_ROUTES {
            assert!(
                Operation::from_generated_name(route.name).is_some(),
                "generated operation {} has no declared scope",
                route.name
            );
        }
        for route in GENERATED_SSE_ROUTES {
            assert!(
                Operation::from_generated_name(route.name).is_some(),
                "generated SSE operation {} has no declared scope",
                route.name
            );
        }
        let manifest: Value =
            serde_json::from_str(include_str!("../../../generated/mcp.json")).expect("mcp.json");
        for tool in manifest["tools"].as_array().expect("tools array") {
            let name = tool["name"].as_str().expect("tool name");
            assert!(
                Operation::from_generated_name(name).is_some(),
                "generated MCP tool {name} has no declared scope"
            );
        }
        assert!(Operation::from_generated_name("contract").is_some());
    }

    #[test]
    fn every_generated_route_path_maps_to_its_operation() {
        for route in GENERATED_ROUTES {
            let method = Method::from_bytes(route.method.as_bytes()).expect("method");
            let operation = operation_for_request(&method, route.path).unwrap_or_else(|| {
                panic!(
                    "generated route {} {} has no operation mapping",
                    route.method, route.path
                )
            });
            assert_eq!(
                operation.name(),
                route.name,
                "generated route {} {} maps to the wrong operation",
                route.method,
                route.path
            );
        }
        for route in GENERATED_SSE_ROUTES {
            let operation = operation_for_request(&Method::GET, route.path).unwrap_or_else(|| {
                panic!(
                    "generated SSE route {} has no operation mapping",
                    route.path
                )
            });
            assert_eq!(operation.name(), route.name);
        }
    }

    /// The router binds handwritten routes the generator does not enumerate.
    /// Each must still resolve to its operation, and the attachment matcher
    /// must accept exactly the two-segment `<id>/content` shape.
    #[test]
    fn handwritten_routes_map_to_their_operations() {
        assert_eq!(
            operation_for_request(&Method::GET, "/status"),
            Some(Operation::Status)
        );
        assert_eq!(
            operation_for_request(&Method::GET, "/contract"),
            Some(Operation::Contract)
        );
        let id = "0b7e2b7a-6a1b-4c55-9d0f-2a8f6a0f7c11";
        let content = format!("/v1/attachments/{id}/content");
        assert_eq!(
            operation_for_request(&Method::GET, &content),
            Some(Operation::AttachmentContent)
        );
        assert_eq!(
            operation_for_request(&Method::HEAD, &content),
            Some(Operation::AttachmentContent)
        );
        assert_eq!(
            operation_for_request(&Method::POST, &content),
            None,
            "the attachment content route is GET/HEAD only"
        );
        for path in [
            "/v1/attachments/".to_owned(),
            "/v1/attachments//content".to_owned(),
            format!("/v1/attachments/{id}"),
            format!("/v1/attachments/{id}/"),
            format!("/v1/attachments/{id}/content/"),
            format!("/v1/attachments/{id}/content/extra"),
            format!("/v1/attachments/{id}/other"),
            format!("/v1/attachments/{id}/content{id}"),
        ] {
            assert_eq!(
                operation_for_request(&Method::GET, &path),
                None,
                "path {path} must not resolve to an operation"
            );
        }
    }

    #[test]
    fn every_operation_allows_exactly_its_scope() {
        for operation in Operation::ALL {
            let required = operation.scope();
            for scope in Scope::ALL {
                let record = TokenRecord::new(
                    TokenId::new("TA-1").expect("token"),
                    "synthetic-secret",
                    TokenSubject::new(
                        iris_core::PrincipalId::new("P-A").expect("principal"),
                        ClientId::new("C-A").expect("client"),
                    ),
                    TokenGrants::new(
                        iris_core::ScopeSet::from_scopes([scope]),
                        SourceGrantSet::all(),
                    ),
                    TokenLifetime::new(1_000, Some(2_000)).expect("lifetime"),
                    AuthorityGeneration::new(1),
                );
                let credential = parse_bearer_header(["Bearer synthetic-secret"]).expect("bearer");
                let context = record
                    .authenticate(
                        &credential,
                        1_500,
                        ClockSkew::ZERO,
                        AuthorityGeneration::new(0),
                    )
                    .expect("admitted");
                assert_eq!(
                    context.authorize(required).is_ok(),
                    scope == required,
                    "operation {} scope {}",
                    operation.name(),
                    scope.as_str()
                );
            }
        }
    }

    #[test]
    fn token_digest_is_not_rendered() {
        let digest = TokenDigest::of_secret("synthetic-secret");
        assert!(!format!("{digest:?}").contains("synthetic"));
    }
}
