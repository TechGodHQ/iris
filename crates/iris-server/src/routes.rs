//! HTTP route definitions.

pub(crate) mod generated {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../generated/http.rs"
    ));
}

use axum::{
    Router,
    body::{Body, HttpBody, to_bytes},
    extract::{Path, State},
    http::{HeaderValue, Method, Request, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Json, Response},
    routing::get,
};
use iris_core::{
    AuditAction, AuditEntry, AuditEvent, AuditFilter, Contact, IngestBatch, IngestOutcome,
    IrisError, Message, MessageProvider, OutboundAttachment, OutboundMessage, ProviderDescriptor,
    RetainedError, Thread, ThreadFilter,
};
use iris_providers::{
    ForwardPollError, LiveQueryError, LiveQueryService, RetainedQueryService, ThreadOwnerCache,
};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use crate::app::{AppState, ThreadOwnerEntry};
use crate::ownership::{self, GrantDenial, GrantView};
use crate::trusted_context::{
    ResolvedPrincipal, extract_forward_poll_context, map_forward_poll_context_rejection,
};

/// Generated MCP/operation manifest with the per-operation parameter
/// locations table. It is the source of truth for which query keys each
/// operation declares.
const GENERATED_MCP_MANIFEST: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../generated/mcp.json"
));

#[derive(Debug, Default, Deserialize)]
pub struct ListQuery {
    pub limit: Option<u32>,
    pub before: Option<chrono::DateTime<chrono::Utc>>,
    pub cursor: Option<String>,
    pub provider_instance: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub query: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct AuditQuery {
    provider: Option<String>,
    action: Option<AuditAction>,
    since: Option<chrono::DateTime<chrono::Utc>>,
    until: Option<chrono::DateTime<chrono::Utc>>,
    source_id: Option<String>,
    principal_id: Option<String>,
    token_id: Option<String>,
    limit: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SendMessageRequest {
    pub body: String,
    /// Optional subject for a new email thread; ignored by providers without a
    /// subject concept and by replies to an existing email thread.
    pub subject: Option<String>,
    /// Optional HTML body for the email provider; ignored by providers without
    /// an HTML body concept and never persisted in the returned message.
    pub html: Option<String>,
    pub provider: Option<String>,
    /// Optional attachments as the closed inline/stored union; decoded by
    /// [`iris_core::decode_attachments`] before dispatch.
    #[serde(default)]
    pub attachments: Option<serde_json::Value>,
}

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub error: String,
}

pub fn router(state: AppState) -> Router {
    router_with_cors(state, Vec::new())
}

/// Build the public router with an exact-origin CORS allowlist.
///
/// An empty allowlist keeps today's behavior exactly: no CORS layer and no
/// request-header changes. A non-empty allowlist adds tower-http's `CorsLayer`
/// outside `api_auth` so tokenless preflight requests are answered before
/// authentication, plus an outer hook that sets the contracted 204 status.
pub(crate) fn router_with_cors(state: AppState, cors_allowed_origins: Vec<HeaderValue>) -> Router {
    debug_assert_ne!(generated::GENERATED_ROUTES, []);
    let generated = generated::generated_router();
    let router = Router::new()
        .route("/health", get(health))
        .route("/status", get(status))
        .route("/v1/attachments/{id}/content", get(get_attachment_content))
        .merge(generated);
    // Bind generated SSE operations before applying state (the generated
    // binding hook is typed over `Router<AppState>`).
    let router = generated::bind_subscribe_events(router);
    // The generated metadata must stay consistent with the bound route set.
    debug_assert!(
        generated::GENERATED_SSE_ROUTES
            .iter()
            .any(|route| route.name == "subscribe_events" && route.path == "/v1/events"),
        "generated SSE metadata must cover the runtime-bound subscribe_events route"
    );
    // Mount the generated MCP tools over Streamable HTTP on the same listener.
    // This sits inside the outer `api_auth` layer below, so `/mcp` is covered
    // by the same IRIS_API_TOKEN check as every REST endpoint.
    let mcp: Router<AppState> = crate::mcp::mcp_http_router(state.clone())
        .expect("committed generated MCP manifest and static Origin policy must be valid")
        .with_state(());
    let router = router.nest("/mcp", mcp);
    let router = router.layer(middleware::from_fn_with_state(
        state.clone(),
        crate::auth::authorization_gate,
    ));
    let router = if cors_allowed_origins.is_empty() {
        router
    } else {
        router
            .layer(crate::cors::layer(cors_allowed_origins))
            .layer(middleware::from_fn(preflight_no_content))
    };
    router.with_state(state)
}

/// Correct tower-http's synthesized CORS preflight response to 204.
///
/// tower-http 0.6 returns 200 for a preflight it has answered. This hook runs
/// outside the CORS layer and `api_auth`, so it only adjusts that response and
/// never observes an authenticated normal request as an OPTIONS preflight.
async fn preflight_no_content(request: Request<Body>, next: Next) -> Response {
    let is_preflight = request.method() == Method::OPTIONS;
    let mut response = next.run(request).await;
    if is_preflight && response.status() == StatusCode::OK {
        *response.status_mut() = StatusCode::NO_CONTENT;
    }
    response
}

fn unavailable(error: &str) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(ErrorResponse {
            error: error.to_string(),
        }),
    )
        .into_response()
}

/// Runtime binding for the generated `subscribe_events` SSE operation.
///
/// Binds the sole `GET /v1/events` handler implemented in [`crate::sse`]:
/// provider/thread filters, SSE statuses and error schemas, the wire-idle
/// heartbeat, and disconnect-driven subscription cleanup.
pub(crate) fn bind_runtime_sse_subscribe_events(
    router: Router<crate::app::AppState>,
) -> Router<crate::app::AppState> {
    router.route("/v1/events", get(crate::sse::subscribe_events))
}

/// Keep SSE runtime status construction behind the generated operation's
/// declared typed error constructors. The handler module cannot access the
/// private generated module directly.
pub(crate) fn invalid_replay_cursor_response() -> Response {
    generated::subscribe_events_http_errors::invalid_replay_cursor().into_response()
}

pub(crate) fn replay_cursor_expired_response(oldest_cursor: Option<String>) -> Response {
    generated::subscribe_events_http_errors::replay_cursor_expired(oldest_cursor).into_response()
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

/// Return per-provider realtime status without performing provider I/O.
///
/// A scoped token sees only the instances inside its source grants; no count,
/// name or status of an ungranted instance is returned.
async fn status(State(state): State<AppState>) -> Json<serde_json::Value> {
    let grants = GrantView::current();
    let providers: Vec<_> = state
        .providers
        .iter()
        .filter(|provider| grants.allows(provider.id()))
        .map(|provider| {
            let realtime = provider.realtime_status();
            serde_json::json!({
                "id": provider.id(),
                "realtime": realtime.realtime,
                "last_error": realtime.last_error,
                "last_error_at": realtime.last_error_at,
                "subscribers": realtime.subscribers,
            })
        })
        .collect();
    Json(serde_json::json!({ "providers": providers }))
}

fn list_providers(state: &AppState) -> Json<Vec<ProviderDescriptor>> {
    let grants = GrantView::current();
    let providers: Vec<_> = state
        .providers
        .iter()
        .filter(|provider| grants.allows(provider.id()))
        .map(|provider| ProviderDescriptor::from_provider(provider.as_ref()))
        .collect();
    Json(providers)
}

/// Serve attachment content by ID.
///
/// Returns raw bytes with appropriate Content-Type and Content-Disposition headers.
/// Returns 404 if the attachment does not exist.
pub(crate) async fn get_attachment_content(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    let uuid = match uuid::Uuid::parse_str(&id) {
        Ok(uuid) => uuid,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: format!("invalid attachment ID: {e}"),
                }),
            )
                .into_response();
        }
    };
    // Ownership is resolved before the attachment store is touched. A scoped
    // token whose grants do not cover the attachment gets the same structured
    // `attachment_not_available` result as an unknown or archived id, so the
    // response never reveals another source's attachment existence.
    if let Err(denial) = ownership::check_attachment(&state, &uuid, &GrantView::current()) {
        return denial.response();
    }

    match state.attachments.get(&uuid).await {
        Ok(content) => {
            let mut response = (
                [(header::CONTENT_TYPE, content.mime_type.clone())],
                content.bytes,
            )
                .into_response();

            if let Some(filename) = content.filename {
                // Sanitize: strip control chars (CR/LF/etc.) to prevent header
                // injection, then escape remaining double quotes per RFC 6266.
                let sanitized: String = filename
                    .chars()
                    .filter(|c| !c.is_ascii_control() && *c != '"')
                    .collect();
                if !sanitized.is_empty() {
                    let disposition = format!("attachment; filename=\"{sanitized}\"");
                    if let Ok(value) = disposition.parse() {
                        response
                            .headers_mut()
                            .insert(header::CONTENT_DISPOSITION, value);
                    }
                }
            }

            response
        }
        Err(IrisError::NotFound(_)) => (
            StatusCode::NOT_FOUND,
            Json(ErrorResponse {
                error: format!("attachment not found: {id}"),
            }),
        )
            .into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("failed to retrieve attachment: {error}"),
            }),
        )
            .into_response(),
    }
}

pub(crate) async fn execute_generated_operation(
    state: &AppState,
    operation_name: &str,
    input: generated::GeneratedOperationInput,
    context: Option<&ResolvedPrincipal>,
) -> Response {
    let response = dispatch_generated_operation(state, operation_name, input, context).await;
    log_failed_generated_operation(operation_name, response).await
}

async fn dispatch_generated_operation(
    state: &AppState,
    operation_name: &str,
    input: generated::GeneratedOperationInput,
    context: Option<&ResolvedPrincipal>,
) -> Response {
    match operation_name {
        "poll_messages" => forward_poll_messages(state, input, context).await,
        "poll_threads" => forward_poll_threads(state, input, context).await,
        "list_threads" => match list_threads(state, input).await {
            Ok(response) => response.into_response(),
            Err(response) => response.into_response(),
        },
        "list_contacts" => match list_contacts(state, input).await {
            Ok(response) => response.into_response(),
            Err(response) => response.into_response(),
        },
        "list_providers" => list_providers(state).into_response(),
        "list_messages" => match list_messages(state, input).await {
            Ok(response) => response.into_response(),
            Err(response) => response.into_response(),
        },
        "list_messages_v2" => list_messages_v2(state, input).await,
        "list_threads_v2" => list_threads_v2(state, input).await,
        "list_contacts_v2" => list_contacts_v2(state, input).await,
        "send_message" => match send_message(state, input).await {
            Ok(response) => response.into_response(),
            Err(response) => response.into_response(),
        },
        "audit_query" => match audit_query(state, input).await {
            Ok(response) => response.into_response(),
            Err(response) => response.into_response(),
        },
        "ingest_batch" => ingest_batch(state, input).await,
        other => (
            StatusCode::NOT_IMPLEMENTED,
            Json(ErrorResponse {
                error: format!(
                    "generated operation is not implemented by the HTTP runtime: {other}"
                ),
            }),
        )
            .into_response(),
    }
}

async fn forward_poll_messages(
    state: &AppState,
    input: generated::GeneratedOperationInput,
    context: Option<&ResolvedPrincipal>,
) -> Response {
    let (Some(context), Some(settings)) = (context, state.forward_poll.as_ref()) else {
        return forward_poll_unavailable();
    };
    let Some(thread_id) = input.path.get("thread_id") else {
        return forward_poll_bad_request("thread_id is required");
    };
    let limit = match forward_poll_limit(&input.query) {
        Ok(limit) => limit,
        Err(response) => return response,
    };
    let since = input.query.get("since").map(String::as_str);
    let grants = GrantView::current();
    if !grants.is_unrestricted() {
        // Authorize the exact owner before any provider page read. The
        // authoritative owner index answers without provider I/O; an
        // unresolvable or ungranted owner fails closed.
        let Ok(owner) = settings.service.resolve_thread_owner(thread_id) else {
            return GrantDenial::ResourceNotGranted.response();
        };
        if !grants.allows(&owner) {
            return GrantDenial::ResourceNotGranted.response();
        }
    }
    match settings
        .service
        .poll_messages(context.context(), thread_id, since, limit)
        .await
    {
        Ok(page) => Json(page).into_response(),
        Err(error) => forward_poll_error_response(&error),
    }
}

async fn forward_poll_threads(
    state: &AppState,
    input: generated::GeneratedOperationInput,
    context: Option<&ResolvedPrincipal>,
) -> Response {
    let (Some(context), Some(settings)) = (context, state.forward_poll.as_ref()) else {
        return forward_poll_unavailable();
    };
    let Some(provider_instance) = input.query.get("provider_instance") else {
        return forward_poll_bad_request("provider_instance is required");
    };
    let limit = match forward_poll_limit(&input.query) {
        Ok(limit) => limit,
        Err(response) => return response,
    };
    let since = input.query.get("since").map(String::as_str);
    let grants = GrantView::current();
    // A poll of an exact instance narrows the grant and never widens it.
    if let Err(denial) = grants.check_instance(provider_instance) {
        return denial.response();
    }
    match settings
        .service
        .poll_threads(context.context(), provider_instance, since, limit)
        .await
    {
        Ok(page) => Json(page).into_response(),
        Err(error) => forward_poll_error_response(&error),
    }
}

#[allow(clippy::result_large_err)]
fn forward_poll_limit(
    query: &std::collections::BTreeMap<String, String>,
) -> Result<Option<u32>, Response> {
    query.get("limit").map_or_else(
        || Ok(None),
        |raw| {
            raw.parse::<u32>()
                .map(Some)
                .map_err(|_| forward_poll_bad_request("limit must be an unsigned integer"))
        },
    )
}

fn forward_poll_error_response(error: &ForwardPollError) -> Response {
    let status =
        StatusCode::from_u16(error.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (
        status,
        Json(ErrorResponse {
            error: error.code().to_owned(),
        }),
    )
        .into_response()
}

fn forward_poll_unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(ErrorResponse {
            error: "forward_cursor_auth_unavailable".to_owned(),
        }),
    )
        .into_response()
}

fn forward_poll_bad_request(detail: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "error": "invalid_request", "detail": detail })),
    )
        .into_response()
}

/// Upper bound on the response bytes inspected to recover a declared error
/// code. Generated-operation error bodies are small JSON objects; a body whose
/// exact size is unknown or larger is passed through untouched and logged with
/// a status-derived code.
const MAX_LOGGED_ERROR_BODY_BYTES: usize = 8 * 1024;

/// Log exactly one request-level line for every failed generated operation.
///
/// The line names the HTTP method, the declared route path, the response status
/// and a stable error code. It never records request or response bodies,
/// recipients, addresses or bearer tokens: the response body is inspected only
/// to recover an already-sanitized machine code (a bare `snake_case` token from
/// the `error` field); free-text diagnostics fall back to a status-derived code.
/// Successful responses are returned untouched.
async fn log_failed_generated_operation(operation_name: &str, response: Response) -> Response {
    let status = response.status();
    if !status.is_client_error() && !status.is_server_error() {
        return response;
    }
    let (parts, body) = response.into_parts();
    // Buffer only bodies with a known, bounded exact size; anything else is
    // logged with the status-derived code and passed through untouched.
    let (error_code, body) = match body.size_hint().exact() {
        Some(len) if len <= MAX_LOGGED_ERROR_BODY_BYTES as u64 => {
            let bytes = to_bytes(body, MAX_LOGGED_ERROR_BODY_BYTES)
                .await
                .expect("an exact body within the limit fits");
            (recovered_error_code(status, &bytes), Body::from(bytes))
        }
        _ => (status_error_code(status).to_owned(), body),
    };
    let (method, path) = generated::GENERATED_ROUTES
        .iter()
        .find(|route| route.name == operation_name)
        .map_or(("UNKNOWN", "unknown"), |route| (route.method, route.path));
    tracing::error!(
        method,
        path,
        status = status.as_u16(),
        error_code = %error_code,
        "generated operation failed"
    );
    Response::from_parts(parts, body)
}

/// Recover a stable machine error code from a failed generated-operation body.
///
/// Declared codes (for example `retained_thread_not_found`) are bare
/// `snake_case` tokens and are safe to log verbatim. Anything else is free text
/// that can embed user data, so it is replaced by the status-derived code.
fn recovered_error_code(status: StatusCode, body: &[u8]) -> String {
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|value| {
            value
                .get("error")
                .and_then(|error| error.as_str())
                .map(str::to_owned)
        })
        .filter(|code| is_machine_error_code(code))
        .unwrap_or_else(|| status_error_code(status).to_owned())
}

fn is_machine_error_code(code: &str) -> bool {
    let mut bytes = code.bytes();
    matches!(bytes.next(), Some(first) if first.is_ascii_lowercase())
        && code.len() <= 64
        && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

const fn status_error_code(status: StatusCode) -> &'static str {
    match status {
        StatusCode::BAD_REQUEST => "bad_request",
        StatusCode::UNAUTHORIZED => "unauthorized",
        StatusCode::FORBIDDEN => "forbidden",
        StatusCode::NOT_FOUND => "not_found",
        StatusCode::CONFLICT => "conflict",
        StatusCode::UNPROCESSABLE_ENTITY => "unprocessable_entity",
        StatusCode::INTERNAL_SERVER_ERROR => "internal_server_error",
        StatusCode::BAD_GATEWAY => "bad_gateway",
        StatusCode::SERVICE_UNAVAILABLE => "service_unavailable",
        StatusCode::NOT_IMPLEMENTED => "not_implemented",
        _ => "http_error",
    }
}

async fn list_threads(
    state: &AppState,
    input: generated::GeneratedOperationInput,
) -> Result<Json<Vec<Thread>>, (StatusCode, Json<ErrorResponse>)> {
    let q = parse_list_query("list_threads", &input)?;
    let grants = GrantView::current();
    if let Some(instance) = q.provider_instance.as_deref() {
        grants.check_instance(instance).map_err(denial_error)?;
    }
    // Query only the instances inside the grant, before sorting and limiting.
    let providers = grants.providers(&state.providers);
    if !grants.is_unrestricted() && providers.is_empty() && q.provider_instance.is_none() {
        return Ok(Json(Vec::new()));
    }
    let service = LiveQueryService::new(providers);
    let threads = service
        .list_threads(
            q.limit,
            q.cursor.as_deref(),
            q.provider_instance.as_deref(),
            &ThreadFilter {
                from: q.from,
                to: q.to,
                query: q.query,
            },
            Some(state),
        )
        .await
        .map_err(live_query_error)?;
    Ok(Json(threads))
}

async fn list_contacts(
    state: &AppState,
    input: generated::GeneratedOperationInput,
) -> Result<Json<Vec<Contact>>, (StatusCode, Json<ErrorResponse>)> {
    let q = parse_list_query("list_contacts", &input)?;
    let grants = GrantView::current();
    let providers = grants.providers(&state.providers);
    if !grants.is_unrestricted() && providers.is_empty() {
        return Ok(Json(Vec::new()));
    }
    let service = LiveQueryService::new(providers);
    let contacts = service
        .list_contacts(q.limit, q.cursor.as_deref())
        .await
        .map_err(live_query_error)?;
    Ok(Json(contacts))
}

async fn list_messages(
    state: &AppState,
    input: generated::GeneratedOperationInput,
) -> Result<Json<Vec<Message>>, (StatusCode, Json<ErrorResponse>)> {
    let thread_id = required_path(&input, "thread_id")?;
    let q = parse_list_query("list_messages", &input)?;
    let grants = GrantView::current();
    let service = LiveQueryService::new(state.providers.clone());
    if let Some(instance) = q.provider_instance.as_deref() {
        // An explicit instance narrows but never widens the grant. The
        // provider then proves the thread belongs to that instance; a scoped
        // caller can never reach an instance outside its grant.
        grants.check_instance(instance).map_err(denial_error)?;
        let messages = service
            .list_messages(&thread_id, q.before, q.limit, Some(instance), Some(state))
            .await
            .map_err(live_query_error)?;
        ownership::remember_attachments(state, instance, &messages);
        return Ok(Json(messages));
    }
    if !grants.is_unrestricted() {
        // Single-item reads are authorized from Iris-managed ownership state
        // before any provider call. Unknown or ungranted ownership fails
        // closed, so a denial performs zero provider I/O.
        let owner =
            ownership::resolve_thread_owner(state, &thread_id, &grants).map_err(denial_error)?;
        let messages = service
            .list_messages(&thread_id, q.before, q.limit, Some(&owner), Some(state))
            .await
            .map_err(live_query_error)?;
        ownership::remember_attachments(state, &owner, &messages);
        return Ok(Json(messages));
    }
    let messages = service
        .list_messages(
            &thread_id,
            q.before,
            q.limit,
            q.provider_instance.as_deref(),
            Some(state),
        )
        .await
        .map_err(live_query_error)?;
    if let Some(owner) = ownership::cached_thread_owner(state, &thread_id) {
        ownership::remember_attachments(state, &owner, &messages);
    }
    Ok(Json(messages))
}

async fn list_messages_v2(state: &AppState, input: generated::GeneratedOperationInput) -> Response {
    let Some(thread_id) = input.path.get("thread_id").cloned() else {
        return retained_error_response(&IrisError::Retained(RetainedError::QueryInvalid(
            "missing path parameter: thread_id".to_owned(),
        )));
    };
    let (limit, cursor) = match retained_query_params(&input) {
        Ok(params) => params,
        Err(response) => return *response,
    };
    let service = match retained_service(state) {
        Ok(service) => service,
        Err(response) => return *response,
    };
    let grants = GrantView::current();
    match service
        .list_messages_scoped(&thread_id, limit, cursor, grants.allowed_instances())
        .await
    {
        Ok(page) => {
            for message in &page.items {
                if let Some(owner) = message.sender.provider_instance.as_deref() {
                    ownership::remember_attachments(state, owner, std::slice::from_ref(message));
                }
            }
            Json(page).into_response()
        }
        Err(error) => retained_error_response(&error),
    }
}

async fn list_threads_v2(state: &AppState, input: generated::GeneratedOperationInput) -> Response {
    let (limit, cursor) = match retained_query_params(&input) {
        Ok(params) => params,
        Err(response) => return *response,
    };
    let service = match retained_service(state) {
        Ok(service) => service,
        Err(response) => return *response,
    };
    let grants = GrantView::current();
    match service
        .list_threads_scoped(limit, cursor, grants.allowed_instances())
        .await
    {
        Ok(page) => Json(page).into_response(),
        Err(error) => retained_error_response(&error),
    }
}

async fn list_contacts_v2(state: &AppState, input: generated::GeneratedOperationInput) -> Response {
    let (limit, cursor) = match retained_query_params(&input) {
        Ok(params) => params,
        Err(response) => return *response,
    };
    let service = match retained_service(state) {
        Ok(service) => service,
        Err(response) => return *response,
    };
    let grants = GrantView::current();
    match service
        .list_contacts_scoped(limit, cursor, grants.allowed_instances())
        .await
    {
        Ok(page) => Json(page).into_response(),
        Err(error) => retained_error_response(&error),
    }
}

fn retained_query_params(
    input: &generated::GeneratedOperationInput,
) -> Result<(Option<u32>, Option<String>), Box<Response>> {
    let limit = input
        .query
        .get("limit")
        .map(|value| {
            value.parse::<u32>().map_err(|_| {
                Box::new(retained_error_response(&IrisError::Retained(
                    RetainedError::QueryInvalid(
                        "limit must be an integer between 1 and 200".to_owned(),
                    ),
                )))
            })
        })
        .transpose()?;
    let cursor = input.query.get("cursor").cloned();
    Ok((limit, cursor))
}

fn retained_service(state: &AppState) -> Result<RetainedQueryService, Box<Response>> {
    let Some(store) = state.ingest.as_ref() else {
        return Err(Box::new(retained_error_response(&IrisError::Retained(
            RetainedError::StoreUnavailable("ingest service is not configured".to_owned()),
        ))));
    };
    Ok(RetainedQueryService::new(store.clone()))
}

fn retained_error_response(error: &IrisError) -> Response {
    let (status, body) = match error {
        IrisError::Retained(RetainedError::CursorInvalid(message)) => (
            StatusCode::BAD_REQUEST,
            serde_json::json!({"error": "retained_cursor_invalid", "message": message}),
        ),
        IrisError::Retained(RetainedError::CursorExpired) => (
            StatusCode::CONFLICT,
            serde_json::json!({"error": "retained_cursor_expired"}),
        ),
        IrisError::Retained(RetainedError::StoreUnavailable(message)) => (
            StatusCode::SERVICE_UNAVAILABLE,
            serde_json::json!({"error": "retained_store_unavailable", "message": message}),
        ),
        IrisError::Retained(RetainedError::QueryInvalid(message)) => (
            StatusCode::BAD_REQUEST,
            serde_json::json!({"error": "retained_query_invalid", "message": message}),
        ),
        IrisError::Retained(RetainedError::ResourceNotGranted) => (
            StatusCode::FORBIDDEN,
            serde_json::json!({"error": "resource_not_granted"}),
        ),
        IrisError::RetainedThreadNotFound(thread_id) => (
            StatusCode::NOT_FOUND,
            serde_json::json!({"error": "retained_thread_not_found", "thread_id": thread_id}),
        ),
        other => (
            StatusCode::SERVICE_UNAVAILABLE,
            serde_json::json!({
                "error": "retained_store_unavailable",
                "message": other.to_string(),
            }),
        ),
    };
    (status, Json(body)).into_response()
}

#[allow(clippy::result_large_err)]
async fn send_message(
    state: &AppState,
    input: generated::GeneratedOperationInput,
) -> Result<Json<Message>, Response> {
    let thread_id = required_path(&input, "thread_id").map_err(IntoResponse::into_response)?;
    let request: SendMessageRequest =
        serde_json::from_value(input.body).map_err(|error| bad_request(error).into_response())?;
    let attachments = iris_core::decode_attachments(request.attachments.as_ref())
        .map_err(|error| bad_request(error.to_string()).into_response())?;
    let provider_id = request.provider;
    let outbound = OutboundMessage {
        body: request.body,
        subject: request.subject,
        html: request.html,
        attachments,
    };
    let grants = GrantView::current();
    if let Some(provider_id) = provider_id.as_deref() {
        grants
            .check_instance(provider_id)
            .map_err(GrantDenial::response)?;
    }
    if !grants.is_unrestricted() {
        // Nested attachment references inherit the thread/source grant and are
        // resolved before the attachment store or any provider is touched.
        for attachment in &outbound.attachments {
            if let OutboundAttachment::Stored(id) = attachment {
                ownership::check_attachment(state, id, &grants).map_err(GrantDenial::response)?;
            }
        }
    }
    let provider = match provider_id.as_deref() {
        // A configured instance id is an explicit routing directive. It is
        // intentionally authoritative even when two same-type instances expose
        // colliding source thread IDs; without it, ownership discovery remains
        // the deterministic fallback.
        Some(provider_id) => {
            provider_by_id(state, provider_id).map_err(IntoResponse::into_response)?
        }
        None if grants.is_unrestricted() => provider_for_thread(state, &thread_id)
            .await
            .map_err(IntoResponse::into_response)?,
        None => {
            // An explicit grant resolves the thread owner from Iris-managed
            // ownership state before any provider I/O; unknown or ungranted
            // ownership fails closed.
            let owner = ownership::resolve_thread_owner(state, &thread_id, &grants)
                .map_err(GrantDenial::response)?;
            provider_by_id(state, &owner).map_err(IntoResponse::into_response)?
        }
    };
    let message = iris_providers::capture::send_message_and_capture(
        provider.as_ref(),
        state.ingest.as_deref(),
        &thread_id,
        &outbound,
    )
    .await
    .map_err(|error| send_capture_error(provider.id(), &error))?;
    Ok(Json(message))
}

async fn ingest_batch(state: &AppState, input: generated::GeneratedOperationInput) -> Response {
    let Some(store) = state.ingest.as_ref() else {
        return unavailable("ingest service is not configured");
    };
    // The declared parameter is the whole `batch` object
    // (api/operations.yaml:248-279); the envelope is unwrapped here,
    // mirroring the generated MCP, CLI and TypeScript projections.
    let Some(batch) = input.body.get("batch") else {
        return bad_request("ingest request body must carry a batch object").into_response();
    };
    let batch: IngestBatch = match serde_json::from_value(batch.clone()) {
        Ok(batch) => batch,
        Err(error) => return bad_request(error.to_string()).into_response(),
    };
    if !state.ingest_sources.contains(&batch.source) {
        return bad_request(format!("ingest source is not configured: {}", batch.source))
            .into_response();
    }
    if let Err(error) = store.scope_registration(&batch.scope()) {
        return bad_request(error.to_string()).into_response();
    }
    let ingest_identity = (
        batch.source.clone(),
        batch.installation_id.clone(),
        batch.replay_key.clone(),
    );
    match store.apply_batch(batch).await {
        Ok(IngestOutcome::Applied { committed_at }) => {
            record_ingest_audit(state, &ingest_identity).await;
            (
                StatusCode::CREATED,
                Json(serde_json::json!({"outcome": "applied", "committed_at": committed_at})),
            )
                .into_response()
        }
        Ok(IngestOutcome::AlreadyApplied { committed_at }) => (
            StatusCode::OK,
            Json(serde_json::json!({"outcome": "already_applied", "committed_at": committed_at})),
        )
            .into_response(),
        Ok(IngestOutcome::ReplayConflict) => (
            StatusCode::CONFLICT,
            Json(ErrorResponse {
                error: "replay key conflicts with an existing batch".to_string(),
            }),
        )
            .into_response(),
        Ok(IngestOutcome::AlreadyPresent) => (
            StatusCode::OK,
            Json(serde_json::json!({"outcome": "already_present"})),
        )
            .into_response(),
        Ok(IngestOutcome::ArchivedThread) => (
            StatusCode::CONFLICT,
            Json(ErrorResponse {
                error: "batch would change an archived thread".to_string(),
            }),
        )
            .into_response(),
        Ok(IngestOutcome::MessageConflict) => (
            StatusCode::CONFLICT,
            Json(ErrorResponse {
                error: "message identity conflicts with an existing stored payload".to_string(),
            }),
        )
            .into_response(),
        Err(IrisError::Storage(error) | IrisError::Transport(error)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse { error }),
        )
            .into_response(),
        Err(error) => bad_request(error.to_string()).into_response(),
    }
}

/// Record one content-free audit entry for an applied ingest write.
///
/// The caller comes from the request's bound audit context. The source identity
/// and replay key are opaque identifiers; no batch content or credential value
/// is ever included. A failed append is reported but cannot undo the durable
/// write, so the accepted response is unchanged.
async fn record_ingest_audit(state: &AppState, identity: &(String, String, String)) {
    let (source, installation_id, replay_key) = identity;
    let event = AuditEvent {
        action: AuditAction::Ingest,
        provider: source.clone(),
        source_id: Some(replay_key.clone()),
        timestamp: chrono::Utc::now(),
        metadata: serde_json::json!({"installation_id": installation_id}),
        caller: None,
    };
    if let Err(error) = state.audit.record(event).await {
        tracing::warn!(error = %error, "ingest audit append failed");
    }
}

async fn audit_query(
    state: &AppState,
    input: generated::GeneratedOperationInput,
) -> Result<Json<Vec<AuditEntry>>, (StatusCode, Json<ErrorResponse>)> {
    let values = serde_json::to_value(input.query).map_err(bad_request)?;
    let filter: AuditQuery = serde_json::from_value(values).map_err(bad_request)?;
    if filter
        .since
        .is_some_and(|since| filter.until.is_some_and(|until| since > until))
    {
        return Err(bad_request("since must be before or equal to until"));
    }
    let limit = filter
        .limit
        .map(|limit| {
            limit
                .parse::<u32>()
                .map(|limit| limit as usize)
                .map_err(bad_request)
        })
        .transpose()?;
    let grants = GrantView::current();
    if let Some(provider) = filter.provider.as_deref() {
        grants.check_instance(provider).map_err(denial_error)?;
    }
    let entries = if let Some(allowed) = grants.allowed_instances() {
        // Audit is filtered to the caller's granted instances before ordering
        // and the global limit; no entry, count or provider name outside the
        // grant is returned.
        let providers: Vec<String> = filter.provider.clone().map_or_else(
            || allowed.iter().cloned().collect(),
            |provider| vec![provider],
        );
        let mut entries = Vec::new();
        for provider in providers {
            let queried = state
                .audit
                .query(&AuditFilter {
                    provider: Some(provider),
                    action: filter.action,
                    since: filter.since,
                    until: filter.until,
                    limit,
                    source_id: filter.source_id.clone(),
                    principal_id: filter.principal_id.clone(),
                    token_id: filter.token_id.clone(),
                })
                .await
                .map_err(|error| provider_error("audit", &error))?;
            entries.extend(queried);
        }
        entries.sort_by(|left, right| {
            left.event
                .timestamp
                .cmp(&right.event.timestamp)
                .then_with(|| left.id.cmp(&right.id))
        });
        if let Some(limit) = limit {
            entries.truncate(limit);
        }
        entries
    } else {
        state
            .audit
            .query(&AuditFilter {
                provider: filter.provider,
                action: filter.action,
                since: filter.since,
                until: filter.until,
                limit,
                source_id: filter.source_id,
                principal_id: filter.principal_id,
                token_id: filter.token_id,
            })
            .await
            .map_err(|error| provider_error("audit", &error))?
    };
    Ok(Json(entries))
}

/// How long a "no configured provider lists this id" result stays cached.
///
/// Long enough to collapse a client's immediate retry loop (repeats answer
/// without provider I/O) and short enough that a thread created moments after
/// a miss is rediscovered by the next send once the window elapses; any later
/// listing that contains the id supersedes the entry immediately.
const THREAD_OWNER_ABSENCE_TTL: Duration = Duration::from_secs(30);

async fn provider_for_thread(
    state: &AppState,
    thread_id: &str,
) -> Result<Arc<dyn MessageProvider>, (StatusCode, Json<ErrorResponse>)> {
    let service = LiveQueryService::new(state.providers.clone());
    service
        .resolve_thread_owner(thread_id, Some(state))
        .await
        .map_err(live_query_error)
}

fn cache_thread_owners(state: &AppState, provider_id: &str, threads: &[Thread]) {
    // Retain every ownership observation for scoped resolution.
    ownership::remember_threads(state, provider_id, threads);
    if let Ok(mut owners) = state.thread_owners.write() {
        for thread in threads {
            owners.insert(
                thread.id.to_string(),
                ThreadOwnerEntry::Known(provider_id.to_string()),
            );
        }
    }
}

impl ThreadOwnerCache for AppState {
    fn cached_owner(&self, thread_id: &str) -> Option<String> {
        cached_thread_owner(self, thread_id)
    }

    fn remember(&self, provider_id: &str, threads: &[Thread]) {
        cache_thread_owners(self, provider_id, threads);
    }

    fn cached_absence(&self, thread_id: &str) -> bool {
        cached_thread_absence(self, thread_id)
    }

    fn remember_absence(&self, thread_id: &str) {
        remember_thread_absence(self, thread_id);
    }
}

fn cached_thread_owner(state: &AppState, thread_id: &str) -> Option<String> {
    state.thread_owners.read().ok().and_then(|owners| {
        owners.get(thread_id).and_then(|entry| match entry {
            ThreadOwnerEntry::Known(provider_id) => Some(provider_id.clone()),
            ThreadOwnerEntry::Absent { .. } => None,
        })
    })
}

fn cached_thread_absence(state: &AppState, thread_id: &str) -> bool {
    let Ok(owners) = state.thread_owners.read() else {
        return false;
    };
    match owners.get(thread_id) {
        Some(ThreadOwnerEntry::Absent { until }) => Instant::now() < *until,
        _ => false,
    }
}

fn remember_thread_absence(state: &AppState, thread_id: &str) {
    if let Ok(mut owners) = state.thread_owners.write() {
        // A positive entry is evidence from a listing and must never be
        // downgraded by a scan that started before that listing finished.
        // Only a vacant slot or an existing bounded absence may be (re)written,
        // and the read-check-insert stays under one write lock so a concurrent
        // `remember` either lands before this check or replaces the absence.
        if let Some(ThreadOwnerEntry::Known(_)) = owners.get(thread_id) {
            return;
        }
        owners.insert(
            thread_id.to_string(),
            ThreadOwnerEntry::Absent {
                until: Instant::now() + THREAD_OWNER_ABSENCE_TTL,
            },
        );
    }
}

fn provider_by_id(
    state: &AppState,
    provider_id: &str,
) -> Result<Arc<dyn MessageProvider>, (StatusCode, Json<ErrorResponse>)> {
    state
        .providers
        .iter()
        .find(|provider| provider.id() == provider_id)
        .map(Arc::clone)
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: format!("provider not found: {provider_id}"),
                }),
            )
        })
}

fn live_query_error(error: LiveQueryError) -> (StatusCode, Json<ErrorResponse>) {
    match error {
        LiveQueryError::Provider {
            provider_id,
            source,
        } => provider_error(&provider_id, &source),
        LiveQueryError::UnknownProviderInstance(provider_instance) => bad_request(format!(
            "unknown provider_instance '{provider_instance}': use an exact id from GET /providers"
        )),
        LiveQueryError::ThreadNotFound(thread_id) => (
            StatusCode::NOT_FOUND,
            Json(ErrorResponse {
                error: format!("thread not found: {thread_id}"),
            }),
        ),
        LiveQueryError::ThreadCursorInvalid(message)
        | LiveQueryError::ContactCursorInvalid(message) => bad_request(message),
        LiveQueryError::ThreadCursorNotFound(cursor) => {
            bad_request(format!("thread cursor not found: {cursor}"))
        }
        LiveQueryError::ContactCursorNotFound(cursor) => {
            bad_request(format!("contact cursor not found: {cursor}"))
        }
    }
}

/// Map a structured send/capture outcome to the HTTP error response.
///
/// A pre-acceptance provider rejection keeps its existing status mapping. A
/// post-acceptance outcome is the declared `OutboundSendFailure` JSON object
/// shared with the compiled CLI and MCP surfaces; it carries the stable code,
/// sanitized accepted identities and `automatic_retry=false`, and never claims
/// the provider rejected the accepted result. A typed identity/replay conflict
/// is a 409; every other post-acceptance outcome is a 502 gateway failure.
fn send_capture_error(
    provider_id: &str,
    error: &iris_providers::capture::SendCaptureError,
) -> Response {
    if let Some(rejection) = error.rejection() {
        return provider_error(provider_id, rejection).into_response();
    }
    let status = match error {
        iris_providers::capture::SendCaptureError::Conflict { .. } => StatusCode::CONFLICT,
        _ => StatusCode::BAD_GATEWAY,
    };
    let body = error.wire_failure().unwrap_or_else(|| {
        serde_json::json!({
            "error": error.code(),
            "automatic_retry": false,
        })
    });
    (status, Json(body)).into_response()
}

fn provider_error(provider_id: &str, error: &IrisError) -> (StatusCode, Json<ErrorResponse>) {
    let status = match error {
        IrisError::ProviderNotFound(_)
        | IrisError::NotFound(_)
        | IrisError::RetainedThreadNotFound(_) => StatusCode::NOT_FOUND,
        IrisError::UnsupportedCapability { .. }
        | IrisError::Retained(_)
        | IrisError::ScopeRegistrationConflict { .. } => StatusCode::BAD_REQUEST,
        IrisError::RealtimeUnavailable { .. }
        | IrisError::SlowConsumer
        | IrisError::ForwardPollUnsupported { .. } => StatusCode::UNPROCESSABLE_ENTITY,
        IrisError::ForwardCursorEpochChanged | IrisError::OwnerIndex(_) => StatusCode::CONFLICT,
        IrisError::RealtimeRetryExhausted { .. }
        | IrisError::Provider { .. }
        | IrisError::Config(_)
        | IrisError::Transport(_)
        | IrisError::Serialization(_) => StatusCode::BAD_GATEWAY,
        IrisError::Storage(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        Json(ErrorResponse {
            error: format!("provider '{provider_id}' failed: {error}"),
        }),
    )
}

/// Query parameter names declared for `operation` in the generated
/// `generated/mcp.json` locations table.
///
/// The table is emitted per operation by Hydra; reading it here keeps the
/// undeclared-key check aligned with the generated contract instead of a
/// shared hand-maintained list.
fn generated_query_parameters(operation: &str) -> &'static std::collections::BTreeSet<String> {
    static QUERY_PARAMETERS: OnceLock<
        std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
    > = OnceLock::new();
    let parameters = QUERY_PARAMETERS.get_or_init(|| {
        let manifest: serde_json::Value = serde_json::from_str(GENERATED_MCP_MANIFEST)
            .expect("generated mcp.json must be valid JSON");
        let locations = manifest
            .get("locations")
            .and_then(serde_json::Value::as_object)
            .expect("generated mcp.json must carry a locations table");
        locations
            .iter()
            .map(|(operation, declared)| {
                let query = declared
                    .as_object()
                    .expect("generated operation locations must be an object")
                    .iter()
                    .filter(|(_, location)| location.as_str() == Some("query"))
                    .map(|(name, _)| name.clone())
                    .collect();
                (operation.clone(), query)
            })
            .collect()
    });
    parameters
        .get(operation)
        .unwrap_or_else(|| panic!("generated mcp.json has no locations for {operation}"))
}

fn validate_declared_query_keys(
    operation: &str,
    input: &generated::GeneratedOperationInput,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    let declared = generated_query_parameters(operation);
    for key in input.query.keys() {
        if !declared.contains(key) {
            return Err(bad_request(format!(
                "undeclared query parameter for {operation}: {key}"
            )));
        }
    }
    Ok(())
}

fn parse_list_query(
    operation: &str,
    input: &generated::GeneratedOperationInput,
) -> Result<ListQuery, (StatusCode, Json<ErrorResponse>)> {
    validate_declared_query_keys(operation, input)?;
    let limit = input
        .query
        .get("limit")
        .map(|value| value.parse::<u32>().map_err(bad_request))
        .transpose()?;
    let before = input
        .query
        .get("before")
        .map(|value| {
            chrono::DateTime::parse_from_rfc3339(value)
                .map(|timestamp| timestamp.with_timezone(&chrono::Utc))
                .map_err(bad_request)
        })
        .transpose()?;
    let cursor = input.query.get("cursor").cloned();
    let provider_instance = input.query.get("provider_instance").cloned();
    let from = input.query.get("from").cloned();
    let to = input.query.get("to").cloned();
    let query = input.query.get("query").cloned();
    Ok(ListQuery {
        limit,
        before,
        cursor,
        provider_instance,
        from,
        to,
        query,
    })
}

fn required_path(
    input: &generated::GeneratedOperationInput,
    name: &str,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    input.path.get(name).cloned().ok_or_else(|| {
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: format!("missing path parameter: {name}"),
            }),
        )
    })
}

fn denial_error(denial: GrantDenial) -> (StatusCode, Json<ErrorResponse>) {
    (
        denial.status(),
        Json(ErrorResponse {
            error: denial.code().to_owned(),
        }),
    )
}

fn bad_request(error: impl std::fmt::Display) -> (StatusCode, Json<ErrorResponse>) {
    (
        StatusCode::BAD_REQUEST,
        Json(ErrorResponse {
            error: error.to_string(),
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::generated::GENERATED_ROUTES;
    use super::*;
    use async_trait::async_trait;
    use chrono::{TimeZone, Utc};
    use iris_core::{
        AttachmentContent, AttachmentRef, AttachmentStore, AuditAction, AuditEvent, AuditLog,
        IngestBatch, IngestCursor, IngestMutation, IngestOutcome, IngestStore, IrisError,
        MessageKind, ProviderCapability, ProviderMetadata, RealtimeState, RealtimeStatus,
    };
    use pretty_assertions::assert_eq;
    use std::collections::BTreeMap;
    use tower::ServiceExt;
    use uuid::Uuid;

    #[tokio::test]
    async fn generated_sse_replay_errors_have_declared_wire_shapes() {
        let app = Router::new()
            .route(
                "/invalid",
                get(|| async {
                    super::generated::subscribe_events_http_errors::invalid_replay_cursor()
                        .into_response()
                }),
            )
            .route(
                "/expired",
                get(|| async {
                    super::generated::subscribe_events_http_errors::replay_cursor_expired(Some(
                        "inc.7".to_owned(),
                    ))
                    .into_response()
                }),
            )
            .route(
                "/expired-without-oldest",
                get(|| async {
                    super::generated::subscribe_events_http_errors::replay_cursor_expired(None)
                        .into_response()
                }),
            );

        let response = app
            .clone()
            .oneshot(Request::get("/invalid").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"error": "invalid_replay_cursor"})
        );

        let response = app
            .clone()
            .oneshot(Request::get("/expired").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"error": "replay_cursor_expired", "oldest_cursor": "inc.7"})
        );

        let response = app
            .oneshot(
                Request::get("/expired-without-oldest")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"error": "replay_cursor_expired"}),
            "optional oldest_cursor must be omitted rather than serialized as null"
        );
    }

    /// A no-op attachment store for tests that don't exercise attachment logic.
    #[derive(Debug)]
    struct NullStore;

    #[async_trait]
    impl AttachmentStore for NullStore {
        async fn store(&self, _content: AttachmentContent) -> iris_core::Result<AttachmentRef> {
            Err(IrisError::Storage("null store".into()))
        }
        async fn get(&self, id: &Uuid) -> iris_core::Result<AttachmentContent> {
            Err(IrisError::NotFound(format!("attachment: {id}")))
        }
        async fn delete(&self, _id: &Uuid) -> iris_core::Result<()> {
            Ok(())
        }
    }

    /// A no-op audit log for routes that do not emit audit events.
    #[derive(Debug)]
    struct NullAudit;

    #[async_trait]
    impl AuditLog for NullAudit {
        async fn record(&self, _event: AuditEvent) -> iris_core::Result<iris_core::AuditEntry> {
            Err(iris_core::IrisError::Storage("no audit sink".to_owned()))
        }

        async fn query(
            &self,
            _filter: &iris_core::AuditFilter,
        ) -> iris_core::Result<Vec<iris_core::AuditEntry>> {
            Ok(Vec::new())
        }

        async fn verify_chain(&self) -> iris_core::Result<bool> {
            Ok(true)
        }

        async fn record_once(
            &self,
            _provider: &str,
            _source_id: &str,
            _event: AuditEvent,
        ) -> iris_core::Result<iris_core::RecordOutcome> {
            Err(iris_core::IrisError::Storage("no audit sink".to_owned()))
        }
    }

    struct FakeProvider {
        /// Configured instance ID; static type remains `metadata.id`.
        instance_id: String,
        metadata: ProviderMetadata,
        threads: Vec<Thread>,
        contacts: Vec<Contact>,
        messages: Vec<Message>,
        fail_operation: Option<&'static str>,
        realtime_status: RealtimeStatus,
        outbound: std::sync::Mutex<Vec<(String, iris_core::OutboundMessage)>>,
        /// When set, list reads wait here until every provider sharing the
        /// barrier has started, which only finishes if reads run at once.
        barrier: Option<Arc<tokio::sync::Barrier>>,
        /// Test-only delay injected into every `list_threads` call.
        list_threads_delay: std::time::Duration,
        /// Threads that appear only after the fixture starts serving.
        late_threads: Arc<std::sync::Mutex<Vec<Thread>>>,
        /// Number of `list_threads` calls served, for cache assertions.
        list_threads_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl FakeProvider {
        fn new(id: &'static str, name: &'static str) -> Self {
            Self::new_instance(id, id, name)
        }

        fn new_instance(
            instance_id: &str,
            provider_type: &'static str,
            name: &'static str,
        ) -> Self {
            Self {
                instance_id: instance_id.to_owned(),
                metadata: ProviderMetadata {
                    id: provider_type,
                    name,
                    capabilities: &[
                        ProviderCapability::ListThreads,
                        ProviderCapability::ListMessages,
                        ProviderCapability::ListContacts,
                        ProviderCapability::SendMessages,
                    ],
                },
                threads: Vec::new(),
                contacts: Vec::new(),
                messages: Vec::new(),
                fail_operation: None,
                realtime_status: RealtimeStatus::inactive(),
                outbound: std::sync::Mutex::new(Vec::new()),
                barrier: None,
                list_threads_delay: std::time::Duration::ZERO,
                late_threads: Arc::new(std::sync::Mutex::new(Vec::new())),
                list_threads_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            }
        }

        fn with_list_threads_delay(mut self, delay: std::time::Duration) -> Self {
            self.list_threads_delay = delay;
            self
        }

        /// Handle for threads that should surface only after the fixture
        /// starts serving requests.
        fn late_threads(&self) -> Arc<std::sync::Mutex<Vec<Thread>>> {
            Arc::clone(&self.late_threads)
        }

        /// Handle for the `list_threads` call count.
        fn list_threads_calls(&self) -> Arc<std::sync::atomic::AtomicUsize> {
            Arc::clone(&self.list_threads_calls)
        }

        fn with_barrier(mut self, barrier: Arc<tokio::sync::Barrier>) -> Self {
            self.barrier = Some(barrier);
            self
        }

        async fn wait_for_peers(&self) {
            if let Some(barrier) = &self.barrier {
                barrier.wait().await;
            }
        }

        fn recorded_outbound(&self) -> Vec<(String, iris_core::OutboundMessage)> {
            self.outbound.lock().expect("outbound lock").clone()
        }

        fn with_threads(mut self, threads: Vec<Thread>) -> Self {
            self.threads = threads;
            self
        }

        fn with_contacts(mut self, contacts: Vec<Contact>) -> Self {
            self.contacts = contacts;
            self
        }

        fn with_messages(mut self, messages: Vec<Message>) -> Self {
            self.messages = messages;
            self
        }

        fn failing(mut self, operation: &'static str) -> Self {
            self.fail_operation = Some(operation);
            self
        }

        fn with_realtime_status(mut self, realtime_status: RealtimeStatus) -> Self {
            self.realtime_status = realtime_status;
            self
        }

        fn maybe_fail(&self, operation: &'static str) -> iris_core::Result<()> {
            if self.fail_operation == Some(operation) {
                return Err(IrisError::Provider {
                    provider: self.id().to_string(),
                    message: format!("{operation} failed"),
                });
            }
            Ok(())
        }
    }

    #[async_trait]
    impl MessageProvider for FakeProvider {
        fn metadata(&self) -> &ProviderMetadata {
            &self.metadata
        }

        fn id(&self) -> &str {
            &self.instance_id
        }

        fn realtime_status(&self) -> RealtimeStatus {
            self.realtime_status.clone()
        }

        async fn list_threads(
            &self,
            limit: Option<u32>,
            filter: &ThreadFilter,
        ) -> iris_core::Result<Vec<Thread>> {
            self.list_threads_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.wait_for_peers().await;
            self.maybe_fail("list_threads")?;
            if !self.list_threads_delay.is_zero() {
                tokio::time::sleep(self.list_threads_delay).await;
            }
            let mut threads = self.threads.clone();
            threads.extend(self.late_threads.lock().expect("late threads lock").clone());
            threads.retain(|thread| filter.matches_thread(thread));
            for thread in &mut threads {
                thread.provider_instance = Some(self.instance_id.clone());
                for participant in &mut thread.participants {
                    participant.provider_instance = Some(self.instance_id.clone());
                }
            }
            if let Some(limit) = limit {
                threads.truncate(limit as usize);
            }
            Ok(threads)
        }

        async fn list_messages(
            &self,
            thread_id: &str,
            before: Option<chrono::DateTime<Utc>>,
            limit: Option<u32>,
        ) -> iris_core::Result<Vec<Message>> {
            self.maybe_fail("list_messages")?;
            let thread_uuid = Uuid::parse_str(thread_id).map_err(|error| IrisError::Provider {
                provider: self.id().to_string(),
                message: error.to_string(),
            })?;
            let mut messages: Vec<_> = self
                .messages
                .iter()
                .filter(|message| message.thread_id == thread_uuid)
                .filter(|message| before.is_none_or(|before| message.timestamp < before))
                .cloned()
                .collect();
            if let Some(limit) = limit {
                messages.truncate(limit as usize);
            }
            Ok(messages)
        }

        async fn list_contacts(&self, limit: Option<u32>) -> iris_core::Result<Vec<Contact>> {
            self.wait_for_peers().await;
            self.maybe_fail("list_contacts")?;
            let mut contacts = self.contacts.clone();
            for contact in &mut contacts {
                contact.provider_instance = Some(self.instance_id.clone());
            }
            if let Some(limit) = limit {
                contacts.truncate(limit as usize);
            }
            Ok(contacts)
        }

        async fn send_message(
            &self,
            thread_id: &str,
            message: &iris_core::OutboundMessage,
        ) -> iris_core::Result<Message> {
            self.maybe_fail("send_message")?;
            self.outbound
                .lock()
                .expect("outbound lock")
                .push((thread_id.to_string(), message.clone()));
            let thread_id = Uuid::parse_str(thread_id).map_err(|error| IrisError::Provider {
                provider: self.id().to_string(),
                message: error.to_string(),
            })?;
            Ok(Message {
                id: Uuid::new_v4(),
                thread_id,
                source: self.id().to_string(),
                source_id: "sent-1".to_string(),
                sender: contact(self.id(), "me", "Me"),
                kind: MessageKind::Text,
                body: message.body.clone(),
                attachments: Vec::new(),
                timestamp: Utc.with_ymd_and_hms(2026, 7, 16, 12, 0, 0).unwrap(),
                is_outbound: true,
                metadata: serde_json::Value::Null,
            })
        }
    }

    fn state(providers: Vec<FakeProvider>) -> AppState {
        AppState {
            providers: providers
                .into_iter()
                .map(|provider| Arc::new(provider) as Arc<dyn MessageProvider>)
                .collect(),
            thread_owners: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            thread_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachment_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachments: Arc::new(NullStore),
            audit: Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-server-test-audit",
            )),
            ingest: None,
            ingest_sources: std::collections::BTreeSet::new(),
            sse: crate::sse::SseSettings::default(),
            replay_broker: crate::replay_broker::ReplayBroker::new(),
            api_token: None,
            auth_mode: crate::auth::AuthModeSetting::StaticBearer,
            scoped_auth: None,
            forward_poll: None,
        }
    }

    async fn error_body(response: Response) -> (StatusCode, serde_json::Value) {
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("error body bytes");
        let value = serde_json::from_slice(&bytes).expect("error body is JSON");
        (status, value)
    }

    fn router_with_api_token(api_token: &str) -> axum::Router {
        crate::app::create_app_with_ingest_sse_and_api_token(
            Vec::new(),
            Arc::new(NullStore),
            Arc::new(NullAudit),
            None,
            std::iter::empty(),
            crate::sse::SseSettings::default(),
            Some(api_token.to_owned()),
        )
    }

    fn input(query: &[(&str, &str)]) -> generated::GeneratedOperationInput {
        generated::GeneratedOperationInput {
            path: BTreeMap::new(),
            query: query
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                .collect(),
            body: serde_json::Value::Null,
        }
    }

    fn input_with_thread(
        thread_id: Uuid,
        query: &[(&str, &str)],
    ) -> generated::GeneratedOperationInput {
        let mut input = input(query);
        input
            .path
            .insert("thread_id".to_string(), thread_id.to_string());
        input
    }

    fn thread(id: Uuid, source: &str, day: u32) -> Thread {
        Thread {
            id,
            source: source.to_string(),
            provider_instance: None,
            source_id: format!("{source}-{id}"),
            title: Some(source.to_string()),
            participants: Vec::new(),
            last_message_at: Utc.with_ymd_and_hms(2026, 7, day, 12, 0, 0).unwrap(),
            unread_count: None,
            metadata: serde_json::Value::Null,
        }
    }

    fn test_scope() -> iris_core::IngestScope {
        iris_core::IngestScope::new("alpha", "install-routes").unwrap()
    }

    fn test_registry() -> iris_core::IngestScopeRegistry {
        iris_core::IngestScopeRegistry::new(
            [iris_core::IngestScopeRegistration {
                scope: test_scope(),
                registration_id: "reg-routes".into(),
            }],
            [],
        )
        .unwrap()
    }

    fn ingest_store(path: impl Into<std::path::PathBuf>) -> iris_storage::LocalFsIngestStore {
        iris_storage::LocalFsIngestStore::new(path, test_registry())
    }

    fn contact(source: &str, source_id: &str, name: &str) -> Contact {
        Contact {
            id: Uuid::new_v4(),
            source: source.to_string(),
            provider_instance: None,
            source_id: source_id.to_string(),
            display_name: Some(name.to_string()),
            avatar_url: None,
            metadata: serde_json::Value::Null,
        }
    }

    fn message(thread_id: Uuid, source: &str, day: u32, body: &str) -> Message {
        Message {
            id: Uuid::new_v4(),
            thread_id,
            source: source.to_string(),
            source_id: format!("{source}-{day}"),
            sender: contact(source, "sender", "Sender"),
            kind: MessageKind::Text,
            body: body.to_string(),
            attachments: Vec::new(),
            timestamp: Utc.with_ymd_and_hms(2026, 7, day, 12, 0, 0).unwrap(),
            is_outbound: false,
            metadata: serde_json::Value::Null,
        }
    }

    fn ingest_batch(replay_key: &str) -> IngestBatch {
        IngestBatch {
            source: "alpha".to_owned(),
            installation_id: "install-routes".to_owned(),
            replay_key: replay_key.to_owned(),
            mutations: Vec::new(),
            cursor: Some(IngestCursor {
                source: "alpha".to_owned(),
                installation_id: "install-routes".to_owned(),
                value: "42".to_owned(),
            }),
            audit: Some(AuditEvent {
                action: AuditAction::Normalize,
                provider: "alpha".to_owned(),
                source_id: Some(replay_key.to_owned()),
                timestamp: Utc.with_ymd_and_hms(2026, 9, 2, 12, 0, 0).unwrap(),
                metadata: serde_json::json!({"event": "bridge_heartbeat"}),
                caller: None,
            }),
        }
    }

    fn ingest_state(store: Arc<dyn IngestStore>) -> AppState {
        ingest_state_with_providers(Vec::new(), store)
    }

    fn ingest_state_with_providers(
        providers: Vec<FakeProvider>,
        store: Arc<dyn IngestStore>,
    ) -> AppState {
        let mut state = state(providers);
        state.ingest = Some(store);
        state.ingest_sources.insert("alpha".to_owned());
        state
    }

    /// Scoped mode over the same ingest store: `/ingest` is admitted only by a
    /// scoped token carrying `iris.ingest.write` and a source grant.
    fn ingest_scoped_state(store: Arc<dyn IngestStore>) -> AppState {
        ingest_scoped_state_with_providers(Vec::new(), store)
    }

    fn ingest_scoped_state_with_providers(
        providers: Vec<FakeProvider>,
        store: Arc<dyn IngestStore>,
    ) -> AppState {
        let mut state = ingest_state_with_providers(providers, store);
        state.auth_mode = crate::auth::AuthModeSetting::ScopedTokens;
        state.scoped_auth = Some(crate::auth::ScopedAuthSettings {
            authority: Arc::new(IngestTestAuthority::with_records(vec![
                ingest_token_record(),
            ])),
            generation_floor: iris_core::AuthorityGeneration::new(0),
            clock_skew: iris_core::ClockSkew::ZERO,
        });
        state
    }

    /// Synthetic durable authority for route-level `/ingest` tests.
    #[derive(Debug, Default)]
    struct IngestTestAuthority {
        records: std::sync::Mutex<Vec<iris_core::StoredTokenRecord>>,
    }

    impl IngestTestAuthority {
        fn with_records(records: Vec<iris_core::StoredTokenRecord>) -> Self {
            Self {
                records: std::sync::Mutex::new(records),
            }
        }
    }

    impl iris_core::ScopedTokenAuthority for IngestTestAuthority {
        fn mint(
            &self,
            _request: iris_core::MintTokenRequest,
        ) -> Result<iris_core::StoredTokenRecord, iris_core::TokenAuthorityError> {
            unimplemented!("route-level ingest tests do not mint")
        }

        fn update_grants(
            &self,
            _token_id: &iris_core::TokenId,
            _grants: iris_core::TokenGrants,
        ) -> Result<iris_core::StoredTokenRecord, iris_core::TokenAuthorityError> {
            unimplemented!("route-level ingest tests do not change grants")
        }

        fn revoke_token(
            &self,
            _token_id: &iris_core::TokenId,
            _revoked_at_unix: u64,
        ) -> Result<iris_core::StoredTokenRecord, iris_core::TokenAuthorityError> {
            unimplemented!("route-level ingest tests do not revoke")
        }

        fn revoke_principal(
            &self,
            _principal_id: &iris_core::PrincipalId,
            _revoked_at_unix: u64,
        ) -> Result<iris_core::PrincipalRevocation, iris_core::TokenAuthorityError> {
            unimplemented!("route-level ingest tests do not revoke principals")
        }

        fn find_by_digest(
            &self,
            digest: iris_core::TokenDigest,
        ) -> Result<Option<iris_core::StoredTokenRecord>, iris_core::TokenAuthorityError> {
            Ok(self
                .records
                .lock()
                .expect("authority records")
                .iter()
                .find(|record| record.digest.ct_eq(digest))
                .cloned())
        }

        fn find(
            &self,
            token_id: &iris_core::TokenId,
        ) -> Result<Option<iris_core::StoredTokenRecord>, iris_core::TokenAuthorityError> {
            Ok(self
                .records
                .lock()
                .expect("authority records")
                .iter()
                .find(|record| record.token_id == *token_id)
                .cloned())
        }

        fn authority_generation(
            &self,
        ) -> Result<iris_core::AuthorityGeneration, iris_core::TokenAuthorityError> {
            Ok(iris_core::AuthorityGeneration::new(1))
        }
    }

    fn ingest_token_record() -> iris_core::StoredTokenRecord {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after the epoch")
            .as_secs();
        iris_core::StoredTokenRecord {
            token_id: iris_core::TokenId::new("TA-ROUTE").expect("token id"),
            digest: iris_core::TokenDigest::of_secret("secret"),
            principal_id: iris_core::PrincipalId::new("P-ROUTE").expect("principal"),
            client_id: iris_core::ClientId::new("C-ROUTE").expect("client"),
            label: None,
            scopes: iris_core::ScopeSet::from_scopes([iris_core::Scope::IngestWrite]),
            source_grants: iris_core::SourceGrantSet::all(),
            issued_at_unix: now.saturating_sub(100),
            expires_at_unix: now.saturating_add(3_600),
            revoked_at_unix: None,
            state: iris_core::TokenState::Active,
            authority_generation: iris_core::AuthorityGeneration::new(1),
            created_by: iris_core::PrincipalId::new("OPS").expect("operator"),
            audit_correlation_id: uuid::Uuid::nil(),
        }
    }

    const RETAINED_THREAD_A: Uuid = Uuid::from_u128(0x913cbb28_cb80_5f5a_a5b2_5c1214e62a7c);
    const RETAINED_THREAD_B: Uuid = Uuid::from_u128(0xfefec945_dabc_5783_8e8d_8a0bea28cd47);
    const RETAINED_CONTACT: Uuid = Uuid::from_u128(0x4d48dcb9_6326_5bfa_a237_92c9bc6aa753);
    const RETAINED_MESSAGE_ONE: Uuid = Uuid::from_u128(0xc32a3d34_fc41_5db5_842a_84929bd91953);
    const RETAINED_MESSAGE_TWO: Uuid = Uuid::from_u128(0x8dbd5bee_168c_5aa2_b59f_6978bd620287);
    const RETAINED_MESSAGE_THREE: Uuid = Uuid::from_u128(0x0cd4e460_fc34_5ac1_a287_59669f29c879);
    const RETAINED_MESSAGE_FOUR: Uuid = Uuid::from_u128(0x678cfd79_a9cf_583c_83d4_894bbfe391a9);

    fn retained_thread(id: Uuid, seconds: i64) -> Thread {
        let session_id = match id {
            RETAINED_THREAD_A => "chat-7",
            RETAINED_THREAD_B => "chat-8",
            other => panic!("no synthetic retained thread for {other}"),
        };
        iris_core::ingested_thread(
            &test_scope(),
            session_id,
            Some(session_id.into()),
            Vec::new(),
            Utc.timestamp_opt(seconds, 0).unwrap(),
            serde_json::Value::Null,
        )
        .unwrap()
    }

    fn retained_contact(id: Uuid, source_id: &str) -> Contact {
        assert_eq!(id, RETAINED_CONTACT);
        iris_core::ingested_contact(
            &test_scope(),
            source_id,
            Some(source_id.into()),
            None,
            serde_json::Value::Null,
        )
        .unwrap()
    }

    fn retained_message(id: Uuid, thread_id: Uuid, body: &str, seconds: i64) -> Message {
        let (session_id, occurrence_id) = if id == RETAINED_MESSAGE_ONE {
            ("chat-7", "m-1")
        } else if id == RETAINED_MESSAGE_TWO {
            ("chat-7", "m-2")
        } else if id == RETAINED_MESSAGE_THREE {
            ("chat-7", "m-3")
        } else if id == RETAINED_MESSAGE_FOUR {
            ("chat-7", "m-4")
        } else {
            panic!("no synthetic retained occurrence for {id}")
        };
        assert_eq!(
            iris_core::ingested_thread_id(&test_scope(), session_id),
            thread_id
        );
        iris_core::ingested_message(
            &test_scope(),
            session_id,
            occurrence_id,
            retained_contact(RETAINED_CONTACT, "actor-42"),
            MessageKind::Text,
            body.into(),
            Vec::new(),
            Utc.timestamp_opt(seconds, 0).unwrap(),
            false,
            serde_json::Value::Null,
        )
        .unwrap()
    }

    fn provider_message(id: Uuid, thread_id: Uuid, body: &str, seconds: i64) -> Message {
        Message {
            id,
            thread_id,
            source: "alpha".into(),
            source_id: id.to_string(),
            sender: Contact {
                id: RETAINED_CONTACT,
                source: "alpha".into(),
                provider_instance: Some("alpha.primary".into()),
                source_id: "actor-42".into(),
                display_name: Some("actor-42".into()),
                avatar_url: None,
                metadata: serde_json::Value::Null,
            },
            kind: MessageKind::Text,
            body: body.into(),
            attachments: Vec::new(),
            timestamp: Utc.timestamp_opt(seconds, 0).unwrap(),
            is_outbound: false,
            metadata: serde_json::Value::Null,
        }
    }

    fn retained_batch(replay_key: &str, mutations: Vec<IngestMutation>) -> IngestBatch {
        IngestBatch {
            source: "alpha".into(),
            installation_id: "install-routes".into(),
            replay_key: replay_key.into(),
            mutations,
            cursor: None,
            audit: None,
        }
    }

    async fn retained_call(app: Router, request: Request<Body>) -> (StatusCode, serde_json::Value) {
        let response = app.oneshot(request).await.unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value = serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
        if status.is_client_error() || status.is_server_error() {
            eprintln!("retained_call error: {status} {value}");
        }
        (status, value)
    }

    #[tokio::test]
    async fn ingest_route_authenticates_before_writing_and_preserves_replay_semantics() {
        let temp = tempfile::tempdir().unwrap();
        let store: Arc<dyn IngestStore> = Arc::new(ingest_store(temp.path()));
        let batch = ingest_batch("event-1");
        let body = serde_json::to_vec(&serde_json::json!({"batch": &batch})).unwrap();

        let unauthorized = router(ingest_scoped_state(store.clone()))
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
        assert!(matches!(
            store.apply_batch(batch.clone()).await.unwrap(),
            IngestOutcome::Applied { .. }
        ));

        let idempotent = router(ingest_scoped_state(store.clone()))
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer secret")
                    .body(axum::body::Body::from(body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(idempotent.status(), StatusCode::OK);

        let mut malformed_batch =
            serde_json::json!({"batch": serde_json::to_value(&batch).unwrap()});
        malformed_batch["batch"]["batch_hash"] = serde_json::json!("caller-supplied");
        let malformed = router(ingest_scoped_state(store.clone()))
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer secret")
                    .body(axum::body::Body::from(malformed_batch.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(malformed.status(), StatusCode::BAD_REQUEST);

        let mut conflict = batch;
        conflict.cursor = Some(IngestCursor {
            source: "alpha".to_owned(),
            installation_id: "install-routes".to_owned(),
            value: "different".to_owned(),
        });
        let conflict_response = router(ingest_scoped_state(store))
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer secret")
                    .body(axum::body::Body::from(
                        serde_json::to_vec(&serde_json::json!({"batch": &conflict})).unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(conflict_response.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn ingest_route_audits_each_applied_write_with_caller_and_source() {
        use iris_core::{AuditAction as CoreAuditAction, AuditCaller};

        let temp = tempfile::tempdir().unwrap();
        let store: Arc<dyn IngestStore> = Arc::new(ingest_store(temp.path().join("ingest")));
        let audit: Arc<dyn AuditLog> =
            Arc::new(iris_audit::LocalFsAuditLog::new(temp.path().join("audit")));
        let mut state = ingest_scoped_state(store);
        state.audit = audit.clone();
        let body =
            serde_json::to_vec(&serde_json::json!({"batch": ingest_batch("event-audit")})).unwrap();
        let response = router(state.clone())
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer secret")
                    .body(axum::body::Body::from(body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        let entries = audit
            .query(&iris_core::AuditFilter {
                action: Some(CoreAuditAction::Ingest),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].event.provider, "alpha");
        assert_eq!(entries[0].event.source_id.as_deref(), Some("event-audit"));
        assert_eq!(
            entries[0].event.caller,
            Some(AuditCaller::scoped("TA-ROUTE", "P-ROUTE", "C-ROUTE")),
            "the scoped gate caller is recorded"
        );
        assert_eq!(
            entries[0].event.metadata["installation_id"].as_str(),
            Some("install-routes")
        );

        // A replay of an already-applied batch is not a new write and adds no entry.
        let replayed = router(state)
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer secret")
                    .body(axum::body::Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(replayed.status(), StatusCode::OK);
        let entries = audit
            .query(&iris_core::AuditFilter {
                action: Some(CoreAuditAction::Ingest),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
    }

    #[tokio::test]
    async fn ingest_route_accepts_append_message_mutation_and_idempotent_retry() {
        let temp = tempfile::tempdir().unwrap();
        let store: Arc<dyn IngestStore> = Arc::new(ingest_store(temp.path()));
        let mut batch = ingest_batch("message-event-1");
        let thread = iris_core::ingested_thread(
            &test_scope(),
            "session-bridge",
            Some("Bridge session".into()),
            Vec::new(),
            Utc.with_ymd_and_hms(2026, 7, 3, 12, 0, 0).unwrap(),
            serde_json::Value::Null,
        )
        .unwrap();
        let sender = iris_core::ingested_contact(
            &test_scope(),
            "sender",
            Some("Sender".into()),
            None,
            serde_json::Value::Null,
        )
        .unwrap();
        let message = iris_core::ingested_message(
            &test_scope(),
            "session-bridge",
            "occurrence-1",
            sender,
            MessageKind::Text,
            "bridge message".into(),
            Vec::new(),
            Utc.with_ymd_and_hms(2026, 7, 3, 12, 0, 0).unwrap(),
            false,
            serde_json::Value::Null,
        )
        .unwrap();
        batch.mutations.push(IngestMutation::UpsertThread(thread));
        batch.mutations.push(IngestMutation::AppendMessage(message));
        let body = serde_json::to_vec(&serde_json::json!({"batch": &batch})).unwrap();

        let applied = router(ingest_scoped_state(store.clone()))
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer secret")
                    .body(Body::from(body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(applied.status(), StatusCode::CREATED);

        let retried = router(ingest_scoped_state(store))
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer secret")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(retried.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn ingest_route_rejects_unknown_sources_and_unavailable_configuration() {
        let temp = tempfile::tempdir().unwrap();
        let store: Arc<dyn IngestStore> = Arc::new(ingest_store(temp.path()));
        let body =
            serde_json::to_vec(&serde_json::json!({"batch": ingest_batch("event-2")})).unwrap();
        let mut unknown = serde_json::from_slice::<serde_json::Value>(&body).unwrap();
        unknown["batch"]["source"] = serde_json::json!("unknown");
        let response = router(ingest_scoped_state(store.clone()))
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer secret")
                    .body(Body::from(unknown.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let (_, denied) = error_body(response).await;
        assert_eq!(denied["error"], "resource_not_granted");

        let mut no_store = ingest_scoped_state(store);
        no_store.ingest = None;
        let response = router(no_store)
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer secret")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn ingest_route_rejects_bare_batch_with_400_naming_batch() {
        let temp = tempfile::tempdir().unwrap();
        let store: Arc<dyn IngestStore> = Arc::new(ingest_store(temp.path()));
        let bare = serde_json::to_vec(&ingest_batch("event-bare")).unwrap();

        let response = router(ingest_scoped_state(store.clone()))
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer secret")
                    .body(Body::from(bare))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let error = body["error"].as_str().expect("error text");
        assert!(error.contains("batch"), "{error}");

        // The rejected request reached neither the generated handler nor the
        // durable store: the batch is still applicable for the first time.
        assert!(matches!(
            store.apply_batch(ingest_batch("event-bare")).await.unwrap(),
            IngestOutcome::Applied { .. }
        ));
    }

    #[tokio::test]
    async fn ingest_route_rejects_wrong_bearer_without_writing() {
        let temp = tempfile::tempdir().unwrap();
        let store: Arc<dyn IngestStore> = Arc::new(ingest_store(temp.path()));
        let batch = ingest_batch("event-wrong-bearer");
        let body = serde_json::to_vec(&serde_json::json!({"batch": &batch})).unwrap();

        let response = router(ingest_scoped_state(store.clone()))
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer wrong")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        // A rejected bearer never reaches the store: the same batch is still
        // applicable for the first time.
        assert!(matches!(
            store
                .apply_batch(ingest_batch("event-wrong-bearer"))
                .await
                .unwrap(),
            IngestOutcome::Applied { .. }
        ));
    }

    #[tokio::test]
    async fn ingest_route_rejects_undeclared_top_level_member_with_generated_structured_400() {
        let temp = tempfile::tempdir().unwrap();
        let store: Arc<dyn IngestStore> = Arc::new(ingest_store(temp.path()));
        let batch = ingest_batch("event-extra-member");
        let mut body = serde_json::json!({"batch": &batch});
        body["extra_member"] = serde_json::json!("undeclared");

        let response = router(ingest_scoped_state(store.clone()))
            .oneshot(
                Request::post("/ingest")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer secret")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let rejected: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        // The generated v0.4.2 validation answered, not the middleware: only
        // the original bytes passing through ingest_auth reach this shape.
        assert_eq!(rejected["error"], "undeclared input", "{rejected}");
        assert_eq!(rejected["operation"], "ingest_batch", "{rejected}");
        assert_eq!(rejected["location"], "body", "{rejected}");
        assert_eq!(rejected["key"], "extra_member", "{rejected}");
        assert_eq!(
            rejected["declared"],
            serde_json::json!(["batch"]),
            "{rejected}"
        );

        // The rejected request reached neither the handler nor the store.
        assert!(matches!(
            store
                .apply_batch(ingest_batch("event-extra-member"))
                .await
                .unwrap(),
            IngestOutcome::Applied { .. }
        ));
    }

    #[tokio::test]
    async fn configured_api_token_authenticates_public_router_boundary() {
        let app = router_with_api_token("test-only-api-token");
        for authorization in [None, Some("Bearer"), Some("Bearer wrong-test-only-token")] {
            let mut request = Request::get("/providers");
            if let Some(authorization) = authorization {
                request = request.header(header::AUTHORIZATION, authorization);
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }

        let authorized = app
            .clone()
            .oneshot(
                Request::get("/providers")
                    .header(header::AUTHORIZATION, "Bearer test-only-api-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(authorized.status(), StatusCode::OK);

        let health = app
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(health.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn generated_contract_route_is_served_under_the_shared_api_token_boundary() {
        let app = router_with_api_token("test-only-api-token");
        for authorization in [None, Some("Bearer"), Some("Bearer wrong-test-only-token")] {
            let mut request = Request::get("/contract");
            if let Some(authorization) = authorization {
                request = request.header(header::AUTHORIZATION, authorization);
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::UNAUTHORIZED,
                "authorization: {authorization:?}"
            );
        }

        let response = app
            .oneshot(
                Request::get("/contract")
                    .header(header::AUTHORIZATION, "Bearer test-only-api-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE]
                .to_str()
                .expect("contract content-type header"),
            "application/json"
        );
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let committed = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../generated/contract.json"
        ));
        assert_eq!(&bytes[..], &committed[..]);

        let contract: serde_json::Value =
            serde_json::from_slice(&bytes).expect("contract response is JSON");
        let operations = contract["operations"]
            .as_array()
            .expect("contract carries an operations array");
        let list_threads = operations
            .iter()
            .find(|operation| operation["name"] == "list_threads")
            .expect("contract carries list_threads");
        assert_eq!(list_threads["method"], "GET");
        assert_eq!(list_threads["path"], "/threads");
        assert!(
            list_threads["parameters"]
                .as_array()
                .expect("list_threads parameters")
                .iter()
                .any(|parameter| parameter["location"] == "query"),
            "list_threads declares query parameters"
        );
    }

    #[test]
    fn generated_routes_include_send_message() {
        assert!(
            GENERATED_ROUTES
                .iter()
                .any(|route| route.name == "send_message"
                    && route.method == "POST"
                    && route.path == "/messages/{thread_id}")
        );
    }

    #[test]
    fn generated_router_constructs_without_path_syntax_panic() {
        let app_state = crate::app::AppState {
            providers: Vec::new(),
            thread_owners: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            thread_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachment_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachments: Arc::new(NullStore),
            audit: Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-server-test-audit",
            )),
            ingest: None,
            ingest_sources: std::collections::BTreeSet::new(),
            sse: crate::sse::SseSettings::default(),
            replay_broker: crate::replay_broker::ReplayBroker::new(),
            api_token: None,
            auth_mode: crate::auth::AuthModeSetting::StaticBearer,
            scoped_auth: None,
            forward_poll: None,
        };
        let _router = super::router(app_state);
    }

    #[tokio::test]
    async fn status_reports_dead_and_polling_provider_snapshots() {
        let dead_at = Utc.with_ymd_and_hms(2026, 8, 20, 16, 0, 0).unwrap();
        let app_state = state(vec![
            FakeProvider::new("telegram", "Telegram").with_realtime_status(RealtimeStatus {
                realtime: RealtimeState::Dead,
                last_error: Some("telegram getUpdates conflict (HTTP 409)".into()),
                last_error_at: Some(dead_at),
                subscribers: 0,
            }),
            FakeProvider::new("mock", "Mock").with_realtime_status(RealtimeStatus {
                realtime: RealtimeState::Polling,
                last_error: None,
                last_error_at: None,
                subscribers: 2,
            }),
        ]);

        let Json(body) = status(State(app_state)).await;

        assert_eq!(
            body,
            serde_json::json!({
                "providers": [
                    {
                        "id": "telegram",
                        "realtime": "dead",
                        "last_error": "telegram getUpdates conflict (HTTP 409)",
                        "last_error_at": "2026-08-20T16:00:00Z",
                        "subscribers": 0,
                    },
                    {
                        "id": "mock",
                        "realtime": "polling",
                        "last_error": null,
                        "last_error_at": null,
                        "subscribers": 2,
                    },
                ],
            })
        );
    }

    #[tokio::test]
    async fn list_threads_reads_every_provider_at_the_same_time() {
        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let ids = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
        let state = state(vec![
            FakeProvider::new_instance("email", "email", "Email")
                .with_threads(vec![thread(ids[0], "email", 10)])
                .with_barrier(Arc::clone(&barrier)),
            FakeProvider::new_instance("email.ops", "email", "Ops")
                .with_threads(vec![thread(ids[1], "email", 12)])
                .with_barrier(Arc::clone(&barrier)),
            FakeProvider::new_instance("email.support", "email", "Support")
                .with_threads(vec![thread(ids[2], "email", 11)])
                .with_barrier(Arc::clone(&barrier)),
        ]);

        // One-by-one reads would wait at the barrier forever.
        let Json(threads) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            list_threads(&state, input(&[])),
        )
        .await
        .expect("providers must be read at the same time")
        .unwrap();

        assert_eq!(
            threads.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![ids[1], ids[2], ids[0]]
        );
        assert_eq!(
            cached_thread_owner(&state, &ids[1].to_string()).as_deref(),
            Some("email.ops")
        );
    }

    #[tokio::test]
    async fn list_contacts_reads_every_provider_at_the_same_time() {
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let state = state(vec![
            FakeProvider::new_instance("email.ops", "email", "Ops")
                .with_contacts(vec![contact("email", "ops", "Operations")])
                .with_barrier(Arc::clone(&barrier)),
            FakeProvider::new_instance("email.support", "email", "Support")
                .with_contacts(vec![contact("email", "support", "Support")])
                .with_barrier(Arc::clone(&barrier)),
        ]);

        let Json(contacts) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            list_contacts(&state, input(&[])),
        )
        .await
        .expect("providers must be read at the same time")
        .unwrap();

        assert_eq!(contacts.len(), 2);
    }

    #[tokio::test]
    async fn list_threads_reports_the_first_failing_provider_in_order() {
        let state = state(vec![
            FakeProvider::new_instance("email", "email", "Email").with_threads(vec![thread(
                Uuid::new_v4(),
                "email",
                10,
            )]),
            FakeProvider::new_instance("email.ops", "email", "Ops").failing("list_threads"),
            FakeProvider::new_instance("email.support", "email", "Support").failing("list_threads"),
        ]);

        let (status, Json(body)) = list_threads(&state, input(&[])).await.unwrap_err();

        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(body.error.contains("email.ops"), "{}", body.error);
    }

    #[tokio::test]
    async fn list_threads_merges_sorts_and_applies_global_limit() {
        let oldest = Uuid::new_v4();
        let newest = Uuid::new_v4();
        let middle = Uuid::new_v4();
        let state = state(vec![
            FakeProvider::new("telegram", "Telegram").with_threads(vec![
                thread(oldest, "telegram", 10),
                thread(newest, "telegram", 16),
            ]),
            FakeProvider::new("email", "Email").with_threads(vec![thread(middle, "email", 12)]),
        ]);

        let Json(threads) = list_threads(&state, input(&[("limit", "2")]))
            .await
            .unwrap();

        assert_eq!(
            threads.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![newest, middle]
        );
    }

    #[tokio::test]
    async fn list_threads_applies_from_and_query_filters() {
        let email = Uuid::new_v4();
        let sms = Uuid::new_v4();
        let mut email_thread = thread(email, "email", 16);
        email_thread.title = Some("Invoice alpha".into());
        email_thread.participants = vec![contact("email", "alice@example.com", "Alice")];
        let mut sms_thread = thread(sms, "sms", 15);
        sms_thread.title = Some("Weekend plans".into());
        sms_thread.participants = vec![contact("sms", "+15550100", "Bob")];
        let state = state(vec![
            FakeProvider::new("email", "Email").with_threads(vec![email_thread]),
            FakeProvider::new("sms", "SMS").with_threads(vec![sms_thread]),
        ]);

        let Json(all) = list_threads(&state, input(&[])).await.unwrap();
        assert_eq!(
            all.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![email, sms]
        );

        let Json(queried) = list_threads(&state, input(&[("query", "INVOICE")]))
            .await
            .unwrap();
        assert_eq!(
            queried.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![email]
        );

        let Json(from_bob) = list_threads(&state, input(&[("from", "bob")]))
            .await
            .unwrap();
        assert_eq!(
            from_bob.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![sms]
        );

        let Json(to_bob) = list_threads(&state, input(&[("to", "bob")])).await.unwrap();
        assert!(
            to_bob.is_empty(),
            "a provider without recipient data must not match to"
        );
    }

    #[tokio::test]
    async fn list_threads_accepts_documented_compound_cursor_across_timestamp_ties() {
        let email = Uuid::new_v4();
        let sms = Uuid::new_v4();
        let telegram = Uuid::new_v4();
        let state = state(vec![FakeProvider::new("mixed", "Mixed").with_threads(
            vec![
                thread(telegram, "telegram", 16),
                thread(email, "email", 16),
                thread(sms, "sms", 16),
            ],
        )]);

        let cursor = format!("2026-07-16T12:00:00Z|email|{email}");
        let Json(threads) = list_threads(
            &state,
            input(&[("cursor", cursor.as_str()), ("limit", "10")]),
        )
        .await
        .expect("documented compound cursor must be accepted");

        assert_eq!(
            threads.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![sms, telegram],
            "cursor on the first tied thread must return the remaining ties in sorted order"
        );

        let Json(page) = list_threads(
            &state,
            input(&[("cursor", cursor.as_str()), ("limit", "1")]),
        )
        .await
        .unwrap();

        assert_eq!(
            page.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![sms],
            "limit must truncate the cursor-filtered page"
        );
    }

    #[tokio::test]
    async fn list_threads_bare_timestamp_cursor_keeps_existing_filter_behavior() {
        let oldest = Uuid::new_v4();
        let middle = Uuid::new_v4();
        let newest = Uuid::new_v4();
        let state = state(vec![FakeProvider::new("mixed", "Mixed").with_threads(
            vec![
                thread(oldest, "email", 10),
                thread(newest, "email", 16),
                thread(middle, "email", 12),
            ],
        )]);

        let Json(threads) = list_threads(
            &state,
            input(&[("cursor", "2026-07-15T00:00:00Z"), ("limit", "1")]),
        )
        .await
        .unwrap();

        assert_eq!(
            threads.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![middle],
            "bare cursor keeps only strictly older threads, then applies limit"
        );
    }

    #[tokio::test]
    async fn list_threads_malformed_or_unknown_cursors_still_return_bad_request() {
        let state = state(vec![
            FakeProvider::new("mixed", "Mixed").with_threads(vec![thread(
                Uuid::new_v4(),
                "email",
                16,
            )]),
        ]);
        let missing = format!("2026-07-16T12:00:00Z|email|{}", Uuid::new_v4());

        for cursor in [
            "not-a-cursor",
            "2026-07-16T12:00:00Z|email",
            "2026-07-16T12:00:00Z|email|not-a-uuid",
            missing.as_str(),
        ] {
            let (status, Json(body)) = list_threads(&state, input(&[("cursor", cursor)]))
                .await
                .expect_err("cursor must be rejected");

            assert_eq!(status, StatusCode::BAD_REQUEST, "cursor: {cursor}");
            assert_ne!(body.error, "");
        }
    }

    #[tokio::test]
    async fn list_providers_returns_exact_instance_json_without_credentials() {
        let app = router(state(vec![
            FakeProvider::new_instance("email.ops", "email", "Operations Email"),
            FakeProvider::new_instance("email.support", "email", "Support Email"),
            FakeProvider::new_instance("telegram.main", "telegram", "Telegram"),
        ]));
        let response = app
            .oneshot(Request::get("/providers").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let providers: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            providers,
            serde_json::json!([
                {"id":"email.ops","provider_type":"email","name":"Operations Email","capabilities":["list_threads","list_messages","list_contacts","send_messages"]},
                {"id":"email.support","provider_type":"email","name":"Support Email","capabilities":["list_threads","list_messages","list_contacts","send_messages"]},
                {"id":"telegram.main","provider_type":"telegram","name":"Telegram","capabilities":["list_threads","list_messages","list_contacts","send_messages"]}
            ])
        );
        // Discovery carries no credentials, usernames, addresses or hosts.
        let text = std::str::from_utf8(&body).expect("provider JSON is UTF-8");
        for forbidden in ["@", "://", "token", "password", "secret", "username"] {
            assert!(
                !text.contains(forbidden),
                "provider discovery leaked {forbidden:?}: {text}"
            );
        }
        for provider in providers.as_array().expect("array") {
            let fields = provider
                .as_object()
                .expect("object")
                .keys()
                .cloned()
                .collect::<Vec<_>>();
            assert_eq!(
                fields,
                vec!["capabilities", "id", "name", "provider_type"],
                "provider discovery fields changed"
            );
        }
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn http_surfaces_discover_and_route_same_type_instances() {
        let ops_thread = Uuid::new_v4();
        let support_thread = Uuid::new_v4();
        let ops = Arc::new(
            FakeProvider::new_instance("email.ops", "email", "Operations Email")
                .with_threads(vec![thread(ops_thread, "email", 15)])
                .with_contacts(vec![contact("email", "ops", "Operations")]),
        );
        let support = Arc::new(
            FakeProvider::new_instance("email.support", "email", "Support Email")
                .with_threads(vec![thread(support_thread, "email", 16)])
                .with_contacts(vec![contact("email", "support", "Support")]),
        );
        let app_state = AppState {
            providers: vec![
                ops.clone() as Arc<dyn MessageProvider>,
                support.clone() as Arc<dyn MessageProvider>,
            ],
            thread_owners: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            thread_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachment_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachments: Arc::new(NullStore),
            audit: Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-server-test-audit",
            )),
            ingest: None,
            ingest_sources: std::collections::BTreeSet::new(),
            sse: crate::sse::SseSettings::default(),
            replay_broker: crate::replay_broker::ReplayBroker::new(),
            api_token: None,
            auth_mode: crate::auth::AuthModeSetting::StaticBearer,
            scoped_auth: None,
            forward_poll: None,
        };
        let app = router(app_state);
        let providers = app
            .clone()
            .oneshot(Request::get("/providers").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(providers.status(), StatusCode::OK);
        let providers: serde_json::Value =
            serde_json::from_slice(&to_bytes(providers.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(
            providers,
            serde_json::json!([
                {"id":"email.ops","provider_type":"email","name":"Operations Email","capabilities":["list_threads","list_messages","list_contacts","send_messages"]},
                {"id":"email.support","provider_type":"email","name":"Support Email","capabilities":["list_threads","list_messages","list_contacts","send_messages"]}
            ])
        );
        let threads = app
            .clone()
            .oneshot(Request::get("/threads").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let threads: Vec<Thread> =
            serde_json::from_slice(&to_bytes(threads.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(
            threads
                .iter()
                .map(|thread| thread.provider_instance.as_deref())
                .collect::<Vec<_>>(),
            vec![Some("email.support"), Some("email.ops")]
        );
        // Scoping to one instance returns that instance's thread even with
        // limit=1 and even though the other instance holds the newer thread.
        let scoped = app
            .clone()
            .oneshot(
                Request::get("/threads?limit=1&provider_instance=email.ops")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(scoped.status(), StatusCode::OK);
        let scoped: Vec<Thread> =
            serde_json::from_slice(&to_bytes(scoped.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(
            scoped
                .iter()
                .map(|thread| (thread.id, thread.provider_instance.as_deref()))
                .collect::<Vec<_>>(),
            vec![(ops_thread, Some("email.ops"))]
        );
        let contacts = app
            .clone()
            .oneshot(Request::get("/contacts").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let contacts: Vec<Contact> =
            serde_json::from_slice(&to_bytes(contacts.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(
            contacts
                .iter()
                .map(|contact| contact.provider_instance.as_deref())
                .collect::<Vec<_>>(),
            vec![Some("email.ops"), Some("email.support")]
        );
        let request = Request::post(format!("/messages/{ops_thread}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"body":"only ops","provider":"email.ops"}"#))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(ops.recorded_outbound().len(), 1);
        assert!(support.recorded_outbound().is_empty());
        let request = Request::post(format!("/messages/{support_thread}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"body":"no dispatch","provider":"email.missing"}"#,
            ))
            .unwrap();
        assert_eq!(
            app.oneshot(request).await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(ops.recorded_outbound().len(), 1);
        assert!(support.recorded_outbound().is_empty());
    }

    #[tokio::test]
    async fn list_threads_provider_instance_scopes_pages_and_validates() {
        let ops_first = Uuid::new_v4();
        let ops_second = Uuid::new_v4();
        let ops_third = Uuid::new_v4();
        let support = Uuid::new_v4();
        let state = state(vec![
            FakeProvider::new_instance("email.ops", "email", "Ops Email").with_threads(vec![
                thread(ops_first, "email", 16),
                thread(ops_second, "email", 14),
                thread(ops_third, "email", 12),
            ]),
            FakeProvider::new_instance("email.support", "email", "Support Email")
                .with_threads(vec![thread(support, "email", 20)]),
            FakeProvider::new_instance("email.empty", "email", "Empty Email"),
        ]);

        // Unscoped list_threads keeps the global merge and limit order.
        let Json(unscoped) = list_threads(&state, input(&[("limit", "1")]))
            .await
            .unwrap();
        assert_eq!(
            unscoped.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![support]
        );

        // Scoping returns only the named instance up to the limit, even when
        // another instance holds a newer thread.
        let Json(scoped) = list_threads(
            &state,
            input(&[("provider_instance", "email.ops"), ("limit", "1")]),
        )
        .await
        .unwrap();
        assert_eq!(
            scoped.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![ops_first]
        );
        assert_eq!(scoped[0].provider_instance.as_deref(), Some("email.ops"));

        // Paging one instance with limit and cursor returns each of its
        // threads once and none of another instance.
        let first_cursor = format!("2026-07-16T12:00:00Z|email|{ops_first}");
        let Json(page) = list_threads(
            &state,
            input(&[
                ("provider_instance", "email.ops"),
                ("limit", "1"),
                ("cursor", first_cursor.as_str()),
            ]),
        )
        .await
        .unwrap();
        assert_eq!(
            page.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![ops_second]
        );
        let second_cursor = format!("2026-07-14T12:00:00Z|email|{ops_second}");
        let Json(page) = list_threads(
            &state,
            input(&[
                ("provider_instance", "email.ops"),
                ("limit", "1"),
                ("cursor", second_cursor.as_str()),
            ]),
        )
        .await
        .unwrap();
        assert_eq!(
            page.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![ops_third]
        );
        let third_cursor = format!("2026-07-12T12:00:00Z|email|{ops_third}");
        let Json(page) = list_threads(
            &state,
            input(&[
                ("provider_instance", "email.ops"),
                ("limit", "1"),
                ("cursor", third_cursor.as_str()),
            ]),
        )
        .await
        .unwrap();
        assert_eq!(page.len(), 0);

        // An instance with no threads returns an empty list, not the merge.
        let Json(empty) = list_threads(&state, input(&[("provider_instance", "email.empty")]))
            .await
            .unwrap();
        assert_eq!(empty.len(), 0);

        // An unknown instance id is a 400 naming the parameter and value.
        let (status, Json(body)) =
            list_threads(&state, input(&[("provider_instance", "email.missing")]))
                .await
                .unwrap_err();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.error.contains("provider_instance"), "{}", body.error);
        assert!(body.error.contains("email.missing"), "{}", body.error);
    }

    #[tokio::test]
    async fn http_list_operations_reject_undeclared_query_keys() {
        let thread_id = Uuid::new_v4();
        let state = state(vec![
            FakeProvider::new_instance("email.ops", "email", "Ops Email")
                .with_threads(vec![thread(thread_id, "email", 16)])
                .with_messages(vec![message(thread_id, "email", 16, "hello")]),
        ]);
        let app = router(state);

        let rejected = [
            ("/threads?bogus_param=1".to_owned(), "bogus_param"),
            ("/threads?before=2026-07-16T00:00:00Z".to_owned(), "before"),
            (
                "/threads?provider_instance=email.ops&bogus_param=1".to_owned(),
                "bogus_param",
            ),
            (
                "/contacts?provider_instance=email.ops".to_owned(),
                "provider_instance",
            ),
            ("/contacts?before=2026-07-16T00:00:00Z".to_owned(), "before"),
            (format!("/messages/{thread_id}?cursor=abc"), "cursor"),
        ];
        for (uri, key) in rejected {
            let response = app
                .clone()
                .oneshot(Request::get(&uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
            let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["error"], "undeclared input", "{uri}: {body}");
            assert_eq!(body["key"].as_str(), Some(key), "{uri}: {body}");
        }

        // Declared query keys keep working on all three list operations.
        for uri in [
            "/threads?limit=1".to_owned(),
            "/contacts?limit=1".to_owned(),
            format!("/messages/{thread_id}?before=2026-07-17T00:00:00Z"),
        ] {
            let response = app
                .clone()
                .oneshot(Request::get(&uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{uri}");
        }
    }

    #[tokio::test]
    async fn list_messages_routes_to_owning_provider() {
        let telegram_thread = Uuid::new_v4();
        let email_thread = Uuid::new_v4();
        let state = state(vec![
            FakeProvider::new("telegram", "Telegram")
                .with_threads(vec![thread(telegram_thread, "telegram", 15)])
                .with_messages(vec![message(
                    telegram_thread,
                    "telegram",
                    15,
                    "wrong provider",
                )]),
            FakeProvider::new("email", "Email")
                .with_threads(vec![thread(email_thread, "email", 16)])
                .with_messages(vec![message(email_thread, "email", 16, "right provider")]),
        ]);

        let Json(messages) = list_messages(&state, input_with_thread(email_thread, &[]))
            .await
            .unwrap();

        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].source, "email");
        assert_eq!(messages[0].body, "right provider");
    }

    #[tokio::test]
    async fn list_contacts_merges_sorts_and_applies_global_limit() {
        let state = state(vec![
            FakeProvider::new("telegram", "Telegram")
                .with_contacts(vec![contact("telegram", "2", "Zed")]),
            FakeProvider::new("email", "Email").with_contacts(vec![
                contact("email", "1", "Ada"),
                contact("email", "3", "Mina"),
            ]),
        ]);

        let Json(contacts) = list_contacts(&state, input(&[("limit", "2")]))
            .await
            .unwrap();

        assert_eq!(contacts.len(), 2);
        assert_eq!(contacts[0].display_name.as_deref(), Some("Ada"));
        assert_eq!(contacts[1].display_name.as_deref(), Some("Mina"));
    }

    #[tokio::test]
    async fn audit_query_returns_filtered_entries_through_the_http_runtime() {
        let temp = tempfile::tempdir().unwrap();
        let audit: Arc<dyn AuditLog> = Arc::new(iris_audit::LocalFsAuditLog::new(temp.path()));
        audit
            .record(AuditEvent {
                action: AuditAction::Normalize,
                provider: "email".into(),
                source_id: Some("inbox-1".into()),
                timestamp: Utc.with_ymd_and_hms(2026, 8, 14, 12, 0, 0).unwrap(),
                metadata: serde_json::json!({}),
                caller: None,
            })
            .await
            .unwrap();
        let expected = audit
            .record(AuditEvent {
                action: AuditAction::Send,
                provider: "telegram".into(),
                source_id: Some("outgoing-1".into()),
                timestamp: Utc.with_ymd_and_hms(2026, 8, 14, 12, 1, 0).unwrap(),
                metadata: serde_json::json!({}),
                caller: None,
            })
            .await
            .unwrap();
        let mut state = state(Vec::new());
        state.audit = audit;

        let Json(entries) = audit_query(
            &state,
            input(&[("provider", "telegram"), ("action", "send"), ("limit", "1")]),
        )
        .await
        .unwrap();

        assert_eq!(entries, vec![expected]);
    }

    #[tokio::test]
    async fn audit_query_rejects_limit_outside_the_generated_u32_contract() {
        let state = state(Vec::new());

        let (status, _) = audit_query(&state, input(&[("limit", "4294967296")]))
            .await
            .unwrap_err();

        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn provider_failures_return_bad_gateway() {
        let state = state(vec![
            FakeProvider::new("email", "Email").failing("list_contacts"),
        ]);

        let (status, Json(error)) = list_contacts(&state, input(&[])).await.unwrap_err();

        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(error.error.contains("provider 'email' failed"));
    }

    #[tokio::test]
    async fn send_message_without_provider_routes_by_thread_owner() {
        let thread_id = Uuid::new_v4();
        let state = state(vec![
            FakeProvider::new("telegram", "Telegram"),
            FakeProvider::new("email", "Email").with_threads(vec![thread(thread_id, "email", 16)]),
        ]);
        let mut input = input_with_thread(thread_id, &[]);
        input.body = serde_json::json!({"body":"hello"});

        let Json(message) = send_message(&state, input).await.unwrap();

        assert_eq!(message.source, "email");
        assert_eq!(message.body, "hello");
    }

    #[tokio::test]
    async fn send_owner_discovery_bounds_uncached_unknown_and_repeat_sends() {
        const PROVIDER_COUNT: usize = 17;
        const LIST_DELAY: std::time::Duration = std::time::Duration::from_millis(1000);
        const FIRST_SEND_BOUND: std::time::Duration = std::time::Duration::from_secs(2);
        const CACHED_REPEAT_BOUND: std::time::Duration = std::time::Duration::from_millis(250);

        let owned_thread = Uuid::new_v4();
        let mut providers = Vec::new();
        let mut late_threads = Vec::new();
        let mut call_counts = Vec::new();
        for index in 0..PROVIDER_COUNT {
            let mut provider = FakeProvider::new_instance(&format!("p{index}"), "fake", "Fake")
                .with_list_threads_delay(LIST_DELAY);
            if index == PROVIDER_COUNT - 1 {
                provider = provider.with_threads(vec![thread(owned_thread, "fake", 16)]);
            }
            late_threads.push(provider.late_threads());
            call_counts.push(provider.list_threads_calls());
            providers.push(provider);
        }
        let state = state(providers);
        let total_calls = |counts: &[Arc<std::sync::atomic::AtomicUsize>]| -> usize {
            counts
                .iter()
                .map(|count| count.load(std::sync::atomic::Ordering::SeqCst))
                .sum()
        };

        // First send to an uncached real thread: every provider is probed at
        // once, so the 17-provider fixture stays inside 2.0 s instead of the
        // ~17 s the previous serial scan took, and routing is unchanged.
        let mut request = input_with_thread(owned_thread, &[]);
        request.body = serde_json::json!({"body": "hello"});
        let started = std::time::Instant::now();
        let Json(message) = send_message(&state, request).await.unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed <= FIRST_SEND_BOUND,
            "first uncached send took {elapsed:?}, bound {FIRST_SEND_BOUND:?}"
        );
        assert_eq!(message.source, format!("p{}", PROVIDER_COUNT - 1));

        // First send to an unknown id: same bound and today's 404 body.
        let unknown = Uuid::new_v4();
        let mut request = input_with_thread(unknown, &[]);
        request.body = serde_json::json!({"body": "hello"});
        let started = std::time::Instant::now();
        let response = send_message(&state, request).await.unwrap_err();
        let elapsed = started.elapsed();
        assert!(
            elapsed <= FIRST_SEND_BOUND,
            "first unknown-id send took {elapsed:?}, bound {FIRST_SEND_BOUND:?}"
        );
        let (status, error) = error_body(response).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(error["error"], format!("thread not found: {unknown}"));
        let calls_after_miss = total_calls(&call_counts);

        // Repeat 404: answered from the bounded negative cache with no
        // provider I/O.
        let mut request = input_with_thread(unknown, &[]);
        request.body = serde_json::json!({"body": "hello"});
        let started = std::time::Instant::now();
        let response = send_message(&state, request).await.unwrap_err();
        let elapsed = started.elapsed();
        assert!(
            elapsed <= CACHED_REPEAT_BOUND,
            "repeat 404 took {elapsed:?}, bound {CACHED_REPEAT_BOUND:?}"
        );
        let (status, error) = error_body(response).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(error["error"], format!("thread not found: {unknown}"));
        assert_eq!(
            total_calls(&call_counts),
            calls_after_miss,
            "a repeat 404 must be answered from the negative cache"
        );

        // Supersession: a later listing that contains the id replaces the
        // negative entry immediately, so the next send routes to that provider
        // without another ownership scan.
        late_threads[3]
            .lock()
            .expect("late threads lock")
            .push(thread(unknown, "fake", 16));
        let _ = list_threads(&state, input(&[])).await.unwrap();
        let calls_after_listing = total_calls(&call_counts);

        let mut request = input_with_thread(unknown, &[]);
        request.body = serde_json::json!({"body": "hello"});
        let started = std::time::Instant::now();
        let Json(message) = send_message(&state, request).await.unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed <= CACHED_REPEAT_BOUND,
            "post-supersession send took {elapsed:?}, bound {CACHED_REPEAT_BOUND:?}"
        );
        assert_eq!(message.source, "p3");
        assert_eq!(
            total_calls(&call_counts),
            calls_after_listing,
            "a superseded negative entry must not trigger another ownership scan"
        );
    }

    #[tokio::test]
    async fn send_owner_discovery_does_not_wait_for_remaining_probes() {
        let thread_id = Uuid::new_v4();
        let state = state(vec![
            FakeProvider::new_instance("p0", "fake", "Fake")
                .with_threads(vec![thread(thread_id, "fake", 16)])
                .with_list_threads_delay(std::time::Duration::from_millis(100)),
            FakeProvider::new_instance("p1", "fake", "Fake")
                .with_list_threads_delay(std::time::Duration::from_millis(500)),
            FakeProvider::new_instance("p2", "fake", "Fake")
                .with_list_threads_delay(std::time::Duration::from_secs(10)),
        ]);
        let mut request = input_with_thread(thread_id, &[]);
        request.body = serde_json::json!({"body": "hello"});
        let started = std::time::Instant::now();
        let Json(message) = send_message(&state, request).await.unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed <= std::time::Duration::from_secs(2),
            "send waited for probes after the owner was found: {elapsed:?}"
        );
        assert_eq!(message.source, "p0");
    }

    #[test]
    fn remember_thread_absence_never_downgrades_a_known_owner() {
        let state = state(vec![FakeProvider::new_instance("p0", "fake", "Fake")]);
        let known = Uuid::new_v4();
        cache_thread_owners(&state, "p0", &[thread(known, "fake", 16)]);

        remember_thread_absence(&state, &known.to_string());

        assert_eq!(
            cached_thread_owner(&state, &known.to_string()).as_deref(),
            Some("p0"),
            "a completed negative scan must not downgrade a known owner"
        );
        assert!(!cached_thread_absence(&state, &known.to_string()));

        // A vacant slot still receives the bounded absence.
        let vacant = Uuid::new_v4();
        remember_thread_absence(&state, &vacant.to_string());
        assert!(cached_thread_absence(&state, &vacant.to_string()));
        assert_eq!(cached_thread_owner(&state, &vacant.to_string()), None);
    }

    #[tokio::test]
    async fn stale_scan_absence_does_not_overwrite_a_concurrent_listing_owner() {
        let thread_id = Uuid::new_v4();
        let slow = FakeProvider::new_instance("p0", "fake", "Fake")
            .with_list_threads_delay(std::time::Duration::from_millis(500));
        let fast = FakeProvider::new_instance("p1", "fake", "Fake");
        let fast_calls = fast.list_threads_calls();
        let fast_late_threads = fast.late_threads();
        let state = state(vec![slow, fast]);

        // Start an ownership scan. Its p1 probe returns first with no match
        // while p0 keeps the scan waiting, so the scan will finish by finding
        // nothing unless a concurrent listing records the owner first.
        let scan_state = state.clone();
        let scan_thread_id = thread_id.to_string();
        let scan =
            tokio::spawn(async move { provider_for_thread(&scan_state, &scan_thread_id).await });
        while fast_calls.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }

        // The concurrent listing proves p1 owns the id and records `Known`.
        fast_late_threads
            .lock()
            .expect("late threads lock")
            .push(thread(thread_id, "fake", 16));
        let Json(listed) = list_threads(&state, input(&[("provider_instance", "p1")]))
            .await
            .unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(
            cached_thread_owner(&state, &thread_id.to_string()).as_deref(),
            Some("p1")
        );

        // The older scan then completes with no match. Its absence write must
        // leave the newer positive entry intact.
        let scan_result = scan.await.expect("ownership scan task");
        assert!(scan_result.is_err());
        assert_eq!(
            cached_thread_owner(&state, &thread_id.to_string()).as_deref(),
            Some("p1"),
            "a stale scan must not downgrade a concurrent listing's owner"
        );
        assert!(!cached_thread_absence(&state, &thread_id.to_string()));
    }

    /// Shared in-memory writer for capturing one test's tracing output.
    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLogs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn failed_send_writes_exactly_one_request_log_line_without_body_details() {
        let captured = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || CapturedLogs(writer.clone()))
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);

        let app = router(state(vec![FakeProvider::new("email", "Email")]));
        let unknown_thread = Uuid::new_v4();
        let request = Request::post(format!("/messages/{unknown_thread}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"body":"SECRET-BODY-MARKER"}"#))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        drop(guard);

        let logs = String::from_utf8(captured.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = logs
            .lines()
            .filter(|line| line.contains("generated operation failed"))
            .collect();
        assert_eq!(
            lines.len(),
            1,
            "exactly one request log line expected: {logs}"
        );
        let line = lines[0];
        assert!(line.contains("method=\"POST\""), "method missing: {line}");
        assert!(
            line.contains("path=\"/messages/{thread_id}\""),
            "route path missing: {line}"
        );
        assert!(line.contains("status=404"), "status missing: {line}");
        assert!(
            line.contains("error_code=not_found"),
            "error code missing: {line}"
        );
        assert!(
            !line.contains(&unknown_thread.to_string()),
            "log must not repeat the requested thread id: {line}"
        );
        assert!(
            !line.contains("SECRET-BODY-MARKER"),
            "log must not record bodies: {line}"
        );
    }

    #[tokio::test]
    async fn send_message_route_passes_subject_to_provider() {
        let thread_id = Uuid::new_v4();
        let fake = Arc::new(
            FakeProvider::new("email", "Email").with_threads(vec![thread(thread_id, "email", 16)]),
        );
        let state = AppState {
            providers: vec![fake.clone() as Arc<dyn MessageProvider>],
            thread_owners: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            thread_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachment_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachments: Arc::new(NullStore),
            audit: Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-server-test-audit",
            )),
            ingest: None,
            ingest_sources: std::collections::BTreeSet::new(),
            sse: crate::sse::SseSettings::default(),
            replay_broker: crate::replay_broker::ReplayBroker::new(),
            api_token: None,
            auth_mode: crate::auth::AuthModeSetting::StaticBearer,
            scoped_auth: None,
            forward_poll: None,
        };
        let app = router(state);
        let request = Request::post(format!("/messages/{thread_id}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"body":"fleet digest failed","subject":"Nightly fleet digest failed"}"#,
            ))
            .unwrap();

        let response = app.oneshot(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let sends = fake.recorded_outbound();
        assert_eq!(sends.len(), 1);
        assert_eq!(
            sends[0].1.subject.as_deref(),
            Some("Nightly fleet digest failed")
        );
    }

    #[tokio::test]
    async fn send_message_route_passes_html_to_provider() {
        let thread_id = Uuid::new_v4();
        let fake = Arc::new(
            FakeProvider::new("email", "Email").with_threads(vec![thread(thread_id, "email", 16)]),
        );
        let state = AppState {
            providers: vec![fake.clone() as Arc<dyn MessageProvider>],
            thread_owners: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            thread_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachment_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachments: Arc::new(NullStore),
            audit: Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-server-test-audit",
            )),
            ingest: None,
            ingest_sources: std::collections::BTreeSet::new(),
            sse: crate::sse::SseSettings::default(),
            replay_broker: crate::replay_broker::ReplayBroker::new(),
            api_token: None,
            auth_mode: crate::auth::AuthModeSetting::StaticBearer,
            scoped_auth: None,
            forward_poll: None,
        };
        let app = router(state);
        let request = Request::post(format!("/messages/{thread_id}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"body":"fleet digest failed","html":"<p>fleet digest failed</p>"}"#,
            ))
            .unwrap();

        let response = app.oneshot(request).await.unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let sends = fake.recorded_outbound();
        assert_eq!(sends.len(), 1);
        assert_eq!(
            sends[0].1.html.as_deref(),
            Some("<p>fleet digest failed</p>")
        );
    }

    #[tokio::test]
    async fn send_message_route_commits_retained_outbound_record_when_ingest_is_configured() {
        use iris_core::{IngestScopeRegistration, IngestedInboxReader};

        let temp = tempfile::tempdir().unwrap();
        let registry = iris_core::IngestScopeRegistry::new(
            [IngestScopeRegistration {
                scope: iris_core::IngestScope::new("mock", "mock").unwrap(),
                registration_id: "reg-mock-outbound".to_owned(),
            }],
            [],
        )
        .unwrap();
        let store = Arc::new(iris_storage::LocalFsIngestStore::new(temp.path(), registry));
        let provider = Arc::new(iris_providers::mock::MockProvider::new());
        let state = AppState {
            providers: vec![provider as Arc<dyn MessageProvider>],
            thread_owners: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            thread_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachment_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachments: Arc::new(NullStore),
            audit: Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-server-test-audit",
            )),
            ingest: Some(store.clone() as Arc<dyn IngestStore>),
            ingest_sources: std::collections::BTreeSet::new(),
            sse: crate::sse::SseSettings::default(),
            replay_broker: crate::replay_broker::ReplayBroker::new(),
            api_token: None,
            auth_mode: crate::auth::AuthModeSetting::StaticBearer,
            scoped_auth: None,
            forward_poll: None,
        };
        let app = router(state);
        let request = Request::post("/messages/thread-capture")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"provider":"mock","body":"captured outbound"}"#,
            ))
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let snapshot = store.ingested_snapshot().await.unwrap();
        assert_eq!(snapshot.messages.len(), 1);
        assert_eq!(snapshot.messages[0].body, "captured outbound");
        assert!(snapshot.messages[0].is_outbound);
        assert_eq!(snapshot.threads.len(), 1);
        assert_eq!(
            snapshot.threads[0].last_message_at,
            snapshot.messages[0].timestamp
        );
    }

    #[tokio::test]
    async fn send_message_with_inline_and_stored_attachments_dispatches() {
        // A real LocalFsStore resolves the stored reference end-to-end; the
        // fake provider records the decoded OutboundMessage it received.
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(iris_storage::LocalFsStore::new(tmp.path()));
        let stored_ref = store
            .store(AttachmentContent {
                mime_type: "text/plain".to_string(),
                filename: Some("stored.txt".to_string()),
                bytes: b"stored-bytes".to_vec(),
            })
            .await
            .unwrap();
        let thread_id = Uuid::new_v4();
        let fake = Arc::new(
            FakeProvider::new("mock", "Mock").with_threads(vec![thread(thread_id, "mock", 16)]),
        );
        let state = AppState {
            providers: vec![fake.clone() as Arc<dyn MessageProvider>],
            thread_owners: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            thread_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachment_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachments: Arc::new(NullStore),
            audit: Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-server-test-audit",
            )),
            ingest: None,
            ingest_sources: std::collections::BTreeSet::new(),
            sse: crate::sse::SseSettings::default(),
            replay_broker: crate::replay_broker::ReplayBroker::new(),
            api_token: None,
            auth_mode: crate::auth::AuthModeSetting::StaticBearer,
            scoped_auth: None,
            forward_poll: None,
        };
        let mut input = input_with_thread(thread_id, &[]);
        input.body = serde_json::json!({
            "body": "see files",
            "attachments": [
                {"mime_type": "image/png", "filename": "a.png", "data_base64": "aGk="},
                {"stored_id": stored_ref.id.to_string()},
            ],
        });

        let Json(_message) = send_message(&state, input).await.unwrap();

        let sends = fake.recorded_outbound();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].0, thread_id.to_string());
        let outbound = &sends[0].1;
        assert_eq!(outbound.body, "see files");
        assert_eq!(outbound.attachments.len(), 2);
        // Inline variant decoded with base64 bytes.
        assert_eq!(
            outbound.attachments[0],
            iris_core::OutboundAttachment::Bytes {
                mime_type: "image/png".to_owned(),
                filename: Some("a.png".to_owned()),
                bytes: b"hi".to_vec(),
            }
        );
        // Stored variant decoded to its UUID.
        assert_eq!(
            outbound.attachments[1],
            iris_core::OutboundAttachment::Stored(stored_ref.id)
        );
    }

    #[tokio::test]
    async fn send_message_rejects_mixed_attachment_union_with_400() {
        let thread_id = Uuid::new_v4();
        let state = state(vec![
            FakeProvider::new("mock", "Mock").with_threads(vec![thread(thread_id, "mock", 16)]),
        ]);
        let mut input = input_with_thread(thread_id, &[]);
        input.body = serde_json::json!({
            "body": "hello",
            "attachments": [{
                "mime_type": "image/png",
                "data_base64": "aGk=",
                "stored_id": Uuid::new_v4().to_string(),
            }],
        });

        let response = send_message(&state, input).await.unwrap_err();
        let (status, error) = error_body(response).await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            error["error"].as_str().unwrap().contains("mixes"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn send_message_rejects_unknown_attachment_fields_with_400() {
        let thread_id = Uuid::new_v4();
        let state = state(vec![
            FakeProvider::new("mock", "Mock").with_threads(vec![thread(thread_id, "mock", 16)]),
        ]);
        let mut input = input_with_thread(thread_id, &[]);
        input.body = serde_json::json!({
            "body": "hello",
            "attachments": [{
                "stored_id": Uuid::new_v4().to_string(),
                "filename": "nope.txt",
            }],
        });

        let response = send_message(&state, input).await.unwrap_err();
        let (status, error) = error_body(response).await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            error["error"].as_str().unwrap().contains("only stored_id"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn send_message_rejects_invalid_base64_with_400() {
        let thread_id = Uuid::new_v4();
        let state = state(vec![
            FakeProvider::new("mock", "Mock").with_threads(vec![thread(thread_id, "mock", 16)]),
        ]);
        let mut input = input_with_thread(thread_id, &[]);
        input.body = serde_json::json!({
            "body": "hello",
            "attachments": [{
                "mime_type": "image/png",
                "data_base64": "!!!not-base64!!!",
            }],
        });

        let response = send_message(&state, input).await.unwrap_err();
        let (status, error) = error_body(response).await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            error["error"].as_str().unwrap().contains("base64"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn attachment_store_retrieve_round_trip_through_http() {
        // Use a real LocalFsStore backed by a temp directory so that
        // storing through the trait and retrieving through the HTTP handler
        // exercises the full path.
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(iris_storage::LocalFsStore::new(tmp.path()));

        // Store content.
        let reference = store
            .store(AttachmentContent {
                mime_type: "image/png".to_string(),
                filename: Some("photo.png".to_string()),
                bytes: vec![0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A],
            })
            .await
            .unwrap();

        // Build AppState with the real store and no providers.
        let app_state = AppState {
            providers: Vec::new(),
            thread_owners: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            thread_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachment_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachments: store,
            audit: Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-server-test-audit",
            )),
            ingest: None,
            ingest_sources: std::collections::BTreeSet::new(),
            sse: crate::sse::SseSettings::default(),
            replay_broker: crate::replay_broker::ReplayBroker::new(),
            api_token: None,
            auth_mode: crate::auth::AuthModeSetting::StaticBearer,
            scoped_auth: None,
            forward_poll: None,
        };

        // Retrieve via the HTTP handler.
        let response = get_attachment_content(
            axum::extract::State(app_state),
            axum::extract::Path(reference.id.to_string()),
        )
        .await;

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "image/png"
        );
        let disposition = response
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(disposition.contains("photo.png"));
    }

    #[tokio::test]
    async fn attachment_retrieve_nonexistent_returns_404() {
        let app_state = AppState {
            providers: Vec::new(),
            thread_owners: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            thread_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachment_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachments: Arc::new(NullStore),
            audit: Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-server-test-audit",
            )),
            ingest: None,
            ingest_sources: std::collections::BTreeSet::new(),
            sse: crate::sse::SseSettings::default(),
            replay_broker: crate::replay_broker::ReplayBroker::new(),
            api_token: None,
            auth_mode: crate::auth::AuthModeSetting::StaticBearer,
            scoped_auth: None,
            forward_poll: None,
        };

        let random_id = Uuid::new_v4();
        let response = get_attachment_content(
            axum::extract::State(app_state),
            axum::extract::Path(random_id.to_string()),
        )
        .await;

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn attachment_retrieve_invalid_id_returns_400() {
        let app_state = AppState {
            providers: Vec::new(),
            thread_owners: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            thread_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachment_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachments: Arc::new(NullStore),
            audit: Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-server-test-audit",
            )),
            ingest: None,
            ingest_sources: std::collections::BTreeSet::new(),
            sse: crate::sse::SseSettings::default(),
            replay_broker: crate::replay_broker::ReplayBroker::new(),
            api_token: None,
            auth_mode: crate::auth::AuthModeSetting::StaticBearer,
            scoped_auth: None,
            forward_poll: None,
        };

        let response = get_attachment_content(
            axum::extract::State(app_state),
            axum::extract::Path("not-a-uuid".to_string()),
        )
        .await;

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn attachment_without_filename_omits_disposition_header() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(iris_storage::LocalFsStore::new(tmp.path()));

        let reference = store
            .store(AttachmentContent {
                mime_type: "text/plain".to_string(),
                filename: None,
                bytes: b"hello".to_vec(),
            })
            .await
            .unwrap();

        let app_state = AppState {
            providers: Vec::new(),
            thread_owners: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            thread_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachment_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachments: store,
            audit: Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-server-test-audit",
            )),
            ingest: None,
            ingest_sources: std::collections::BTreeSet::new(),
            sse: crate::sse::SseSettings::default(),
            replay_broker: crate::replay_broker::ReplayBroker::new(),
            api_token: None,
            auth_mode: crate::auth::AuthModeSetting::StaticBearer,
            scoped_auth: None,
            forward_poll: None,
        };

        let response = get_attachment_content(
            axum::extract::State(app_state),
            axum::extract::Path(reference.id.to_string()),
        )
        .await;

        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response
                .headers()
                .get(header::CONTENT_DISPOSITION)
                .is_none()
        );
    }

    #[tokio::test]
    async fn attachment_filename_with_control_chars_is_sanitized() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(iris_storage::LocalFsStore::new(tmp.path()));

        // Filename with CR/LF injection attempt and quotes.
        let reference = store
            .store(AttachmentContent {
                mime_type: "text/plain".to_string(),
                filename: Some("evil\r\nfile\".txt".to_string()),
                bytes: b"data".to_vec(),
            })
            .await
            .unwrap();

        let app_state = AppState {
            providers: Vec::new(),
            thread_owners: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            thread_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachment_sources: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            attachments: store,
            audit: Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-server-test-audit",
            )),
            ingest: None,
            ingest_sources: std::collections::BTreeSet::new(),
            sse: crate::sse::SseSettings::default(),
            replay_broker: crate::replay_broker::ReplayBroker::new(),
            api_token: None,
            auth_mode: crate::auth::AuthModeSetting::StaticBearer,
            scoped_auth: None,
            forward_poll: None,
        };

        let response = get_attachment_content(
            axum::extract::State(app_state),
            axum::extract::Path(reference.id.to_string()),
        )
        .await;

        assert_eq!(response.status(), StatusCode::OK);
        let disposition = response.headers().get(header::CONTENT_DISPOSITION);
        assert!(
            disposition.is_some(),
            "disposition header should be present"
        );
        let value = disposition.unwrap().to_str().unwrap();
        // CR/LF must not appear in the header value (no injection).
        assert!(!value.contains('\r') && !value.contains('\n'));
        assert!(value.contains("evil"));
        assert!(value.contains("file"));
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn retained_v2_http_pages_are_provider_free_and_mutation_stable() {
        let temp = tempfile::tempdir().unwrap();
        let store: Arc<dyn IngestStore> = Arc::new(ingest_store(temp.path()));
        let thread_id = Uuid::from_u128(0x913cbb28_cb80_5f5a_a5b2_5c1214e62a7c);
        let thread_b = Uuid::from_u128(0xfefec945_dabc_5783_8e8d_8a0bea28cd47);
        let message_one = Uuid::from_u128(0xc32a3d34_fc41_5db5_842a_84929bd91953);
        let message_two = Uuid::from_u128(0x8dbd5bee_168c_5aa2_b59f_6978bd620287);
        let message_three = Uuid::from_u128(0x0cd4e460_fc34_5ac1_a287_59669f29c879);
        let contact_id = Uuid::from_u128(0x4d48dcb9_6326_5bfa_a237_92c9bc6aa753);
        let app = router(ingest_state_with_providers(
            vec![
                FakeProvider::new("alpha", "Alpha")
                    .failing("list_threads")
                    .failing("list_messages"),
            ],
            store.clone(),
        ));

        let seed = retained_batch(
            "event-1",
            vec![
                IngestMutation::UpsertContact(retained_contact(contact_id, "actor-42")),
                IngestMutation::UpsertThread(retained_thread(thread_id, 10)),
                IngestMutation::AppendMessage(retained_message(
                    message_one,
                    thread_id,
                    "same body",
                    10,
                )),
                IngestMutation::AppendMessage(retained_message(
                    message_two,
                    thread_id,
                    "second",
                    20,
                )),
                IngestMutation::AppendMessage(retained_message(
                    message_three,
                    thread_id,
                    "third",
                    30,
                )),
                IngestMutation::UpsertThread(retained_thread(thread_b, 40)),
            ],
        );
        store.apply_batch(seed).await.unwrap();

        let (status, first) = retained_call(
            app.clone(),
            Request::get(format!("/v2/messages/{thread_id}?limit=2"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(first["items"].as_array().unwrap().len(), 2);
        assert_eq!(first["items"][0]["id"], message_one.to_string());
        assert_eq!(first["snapshot"]["commit_generation"], 1);
        assert_eq!(first["coverage"]["status"], "partial");
        let cursor = first["next_cursor"].as_str().unwrap().to_owned();

        let next = retained_batch(
            "event-2",
            vec![IngestMutation::AppendMessage(retained_message(
                Uuid::from_u128(0x678cfd79_a9cf_583c_83d4_894bbfe391a9),
                thread_id,
                "fourth",
                40,
            ))],
        );
        store.apply_batch(next).await.unwrap();

        let (status, second) = retained_call(
            app.clone(),
            Request::get(format!("/v2/messages/{thread_id}?limit=2&cursor={cursor}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(second["items"].as_array().unwrap().len(), 1);
        assert_eq!(second["items"][0]["id"], message_three.to_string());
        assert_eq!(second["snapshot"]["commit_generation"], 1);
        assert_eq!(second["next_cursor"], serde_json::Value::Null);

        let (status, fresh) = retained_call(
            app.clone(),
            Request::get(format!("/v2/messages/{thread_id}?limit=10"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(fresh["items"].as_array().unwrap().len(), 4);
        assert_eq!(fresh["snapshot"]["commit_generation"], 2);

        let (status, threads) = retained_call(
            app.clone(),
            Request::get("/v2/threads").body(Body::empty()).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(threads["items"].as_array().unwrap().len(), 2);
        assert_eq!(
            threads["items"][0]["id"],
            thread_b.to_string(),
            "threads order by descending last_message_at"
        );

        let (status, contacts) = retained_call(
            app,
            Request::get("/v2/contacts").body(Body::empty()).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(contacts["items"].as_array().unwrap().len(), 1);
        assert_eq!(contacts["items"][0]["id"], contact_id.to_string());
    }

    #[tokio::test]
    async fn retained_v1_operations_remain_provider_only_arrays() {
        let temp = tempfile::tempdir().unwrap();
        let store: Arc<dyn IngestStore> = Arc::new(ingest_store(temp.path()));
        let thread_id = Uuid::from_u128(0x913cbb28_cb80_5f5a_a5b2_5c1214e62a7c);
        let seed = retained_batch(
            "event-1",
            vec![
                IngestMutation::UpsertThread(retained_thread(thread_id, 10)),
                IngestMutation::AppendMessage(retained_message(
                    Uuid::from_u128(0xc32a3d34_fc41_5db5_842a_84929bd91953),
                    thread_id,
                    "retained body",
                    10,
                )),
            ],
        );
        store.apply_batch(seed).await.unwrap();
        let app = router(ingest_state_with_providers(
            vec![
                FakeProvider::new("alpha", "Alpha")
                    .with_threads(vec![retained_thread(thread_id, 10)])
                    .with_messages(vec![provider_message(
                        Uuid::from_u128(0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee),
                        thread_id,
                        "provider body",
                        10,
                    )]),
            ],
            store,
        ));
        let (status, v1) = retained_call(
            app,
            Request::get(format!("/messages/{thread_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(v1.is_array(), "v1 must keep its provider array contract");
        assert_eq!(v1[0]["body"], "provider body");
    }

    #[tokio::test]
    async fn retained_v2_errors_and_coverage_are_structured() {
        let temp = tempfile::tempdir().unwrap();
        let store: Arc<dyn IngestStore> = Arc::new(ingest_store(temp.path()));
        let app = router(ingest_state(store));
        let (status, empty) = retained_call(
            app.clone(),
            Request::get("/v2/threads").body(Body::empty()).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(empty["coverage"]["status"], "not_acquired");
        assert_eq!(empty["coverage"]["reason"], "not_yet_synchronized");

        let (status, missing) = retained_call(
            app.clone(),
            Request::get("/v2/messages/00000000-0000-0000-0000-000000000001")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(missing["error"], "retained_thread_not_found");

        let (status, invalid_limit) = retained_call(
            app.clone(),
            Request::get("/v2/threads?limit=0")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(invalid_limit["error"], "retained_query_invalid");

        let (status, invalid_cursor) = retained_call(
            app,
            Request::get("/v2/threads?cursor=zzz")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(invalid_cursor["error"], "retained_cursor_invalid");

        let mut no_store = ingest_state(Arc::new(ingest_store(temp.path().join("nope"))));
        no_store.ingest = None;
        let (status, unavailable) = retained_call(
            router(no_store),
            Request::get("/v2/threads").body(Body::empty()).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(unavailable["error"], "retained_store_unavailable");
    }

    #[tokio::test]
    async fn retained_v2_restart_resumes_and_expired_cursor_is_409() {
        let temp = tempfile::tempdir().unwrap();
        let thread_id = Uuid::from_u128(0x913cbb28_cb80_5f5a_a5b2_5c1214e62a7c);
        let message_one = Uuid::from_u128(0xc32a3d34_fc41_5db5_842a_84929bd91953);
        let message_two = Uuid::from_u128(0x8dbd5bee_168c_5aa2_b59f_6978bd620287);
        let store: Arc<dyn IngestStore> = Arc::new(ingest_store(temp.path()));
        let app = router(ingest_state(store.clone()));
        let seed = retained_batch(
            "event-1",
            vec![
                IngestMutation::UpsertThread(retained_thread(thread_id, 10)),
                IngestMutation::AppendMessage(retained_message(message_one, thread_id, "one", 10)),
                IngestMutation::AppendMessage(retained_message(message_two, thread_id, "two", 20)),
            ],
        );
        store.apply_batch(seed).await.unwrap();
        let (status, first) = retained_call(
            app,
            Request::get(format!("/v2/messages/{thread_id}?limit=1"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let cursor = first["next_cursor"].as_str().unwrap().to_owned();

        let restarted_store: Arc<dyn IngestStore> = Arc::new(ingest_store(temp.path()));
        let restarted = router(ingest_state(restarted_store));
        let (status, second) = retained_call(
            restarted.clone(),
            Request::get(format!("/v2/messages/{thread_id}?limit=1&cursor={cursor}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(second["items"][0]["id"], message_two.to_string());

        let snapshots_path = temp.path().join("retained-snapshots.json");
        let mut snapshots: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&snapshots_path).unwrap()).unwrap();
        snapshots["records"][&cursor]["expires_at"] = serde_json::json!("2000-01-01T00:00:00Z");
        std::fs::write(&snapshots_path, serde_json::to_vec(&snapshots).unwrap()).unwrap();

        let (status, expired) = retained_call(
            restarted,
            Request::get(format!("/v2/messages/{thread_id}?limit=1&cursor={cursor}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(expired["error"], "retained_cursor_expired");
    }

    #[tokio::test]
    async fn provider_error_body_omits_refused_connection_token() {
        const SECRET: &str = "instagram-made-up-non-secret-token";
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("bind a loopback test port");
        let port = listener.local_addr().expect("loopback address").port();
        drop(listener);
        let provider = iris_providers::instagram::InstagramProvider::with_base_url(
            SECRET,
            format!("http://127.0.0.1:{port}/v23.0"),
        )
        .expect("provider builds");
        let error = provider
            .list_contacts(None)
            .await
            .expect_err("refused connection fails");

        let (status, Json(body)) = provider_error("instagram", &error);

        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(
            !body.error.contains(SECRET),
            "502 body leaked the token: {}",
            body.error
        );
        assert!(
            body.error.starts_with("provider 'instagram' failed: "),
            "502 body should keep the provider framing: {}",
            body.error
        );
    }
}
