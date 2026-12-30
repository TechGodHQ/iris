//! HTTP principal-resolution adapter for protected forward-poll operations.
//!
//! The adapter resolves the credential presented at the request boundary into a
//! [`PrincipalContext`] before any handler, cursor parse or provider work, and
//! fails closed with the frozen rejection codes. It never derives a principal
//! from a request parameter, a transport channel, a credential digest or an OS
//! user, and it never defaults one when the credential is absent.
//!
//! Only paths the deployment explicitly opts in are protected: a
//! [`TrustedContextConfig`] with no protected path passes every request through
//! unchanged, which keeps non-opted-in surfaces byte-identical. The generated
//! `poll_messages` and `poll_threads` bindings attach their routes to this
//! adapter in the generated-boundary task; no route, command or schema is added
//! here.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::{
    Json,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use iris_core::{
    AuthorizationError, CredentialPolicy, CredentialRejection, PrincipalContext,
    PrincipalResolution, ReaderOperation, SystemClock, UnixClock,
};
use serde_json::json;
/// The exact single `Authorization: Bearer <credential>` value, if present.
///
/// A duplicated `Authorization` header, a non-unicode value, a different scheme
/// or an empty credential is treated as an absent credential: it can never
/// resolve to a principal.
#[must_use]
pub fn presented_credential(headers: &HeaderMap) -> Option<&str> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let first = values.next()?;
    if values.next().is_some() {
        return None;
    }
    let value = first.to_str().ok()?;
    let credential = value.strip_prefix("Bearer ")?;
    if credential.is_empty() || credential.chars().any(char::is_whitespace) {
        return None;
    }
    Some(credential)
}

/// The typed principal context an admitted protected request carries.
#[derive(Debug, Clone)]
pub struct ResolvedPrincipal(pub PrincipalContext);

impl ResolvedPrincipal {
    /// The resolved principal context.
    #[must_use]
    pub const fn context(&self) -> &PrincipalContext {
        &self.0
    }
}

/// Deployment configuration for the HTTP trusted-context adapter.
///
/// `protected` maps an exact request path to the reader operation it serves. An
/// empty map means the adapter protects nothing, so existing surfaces keep their
/// current behavior exactly.
#[derive(Clone)]
pub struct TrustedContextConfig {
    policy: CredentialPolicy,
    protected: BTreeMap<String, ReaderOperation>,
    clock: Arc<dyn UnixClock>,
}

impl Default for TrustedContextConfig {
    fn default() -> Self {
        Self {
            policy: CredentialPolicy::empty(),
            protected: BTreeMap::new(),
            clock: Arc::new(SystemClock),
        }
    }
}

impl TrustedContextConfig {
    /// Build configuration from the deployment's credential policy.
    #[must_use]
    pub fn new(policy: CredentialPolicy) -> Self {
        Self {
            policy,
            protected: BTreeMap::new(),
            clock: Arc::new(SystemClock),
        }
    }

    /// Require a resolved reader principal on one exact request path.
    #[must_use]
    pub fn protect_path(mut self, path: impl Into<String>, operation: ReaderOperation) -> Self {
        self.protected.insert(path.into(), operation);
        self
    }

    /// Use an explicit clock instead of the host clock.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn UnixClock>) -> Self {
        self.clock = clock;
        self
    }

    /// The reader operation a path is protected for, if any.
    #[must_use]
    pub fn protected_operation(&self, path: &str) -> Option<ReaderOperation> {
        self.protected.get(path).copied()
    }

    /// The deployment credential policy.
    #[must_use]
    pub const fn policy(&self) -> &CredentialPolicy {
        &self.policy
    }

    /// Resolve the credential presented on these headers.
    pub fn resolve_headers(&self, headers: &HeaderMap) -> PrincipalResolution {
        self.policy
            .resolve(presented_credential(headers), self.clock.now_unix())
    }
}

/// Map an authentication rejection to its stable 401 response.
///
/// The body carries only the frozen secret-free code.
#[must_use]
pub fn rejection_response(rejection: CredentialRejection) -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "error": rejection.code() })),
    )
        .into_response()
}

/// Map a missing reader grant to its stable 403 response.
#[must_use]
pub fn insufficient_scope_response() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({ "error": AuthorizationError::CODE })),
    )
        .into_response()
}

/// Middleware: resolve and authorize the principal for a protected path.
///
/// Unprotected paths pass through untouched, so a deployment that has not opted
/// a route in emits byte-identical responses. A protected path resolves the
/// credential before the handler and places the context in request extensions;
/// the handler cannot substitute its own identity.
pub async fn require_reader_principal(
    State(config): State<Arc<TrustedContextConfig>>,
    mut request: Request,
    next: Next,
) -> Response {
    let Some(operation) = config.protected_operation(request.uri().path()) else {
        return next.run(request).await;
    };
    let context = match config.resolve_headers(request.headers()) {
        Ok(context) => context,
        Err(rejection) => return rejection_response(rejection),
    };
    if context.authorize(operation).is_err() {
        return insufficient_scope_response();
    }
    request.extensions_mut().insert(ResolvedPrincipal(context));
    next.run(request).await
}

/// Typed rejection carried to a generated request-context extractor.
///
/// The authentication middleware resolves the credential from request parts
/// before any body-consuming extractor. A rejection is stored as a typed value
/// in request extensions so the generated extractor can map it without any
/// handler body, dispatch or provider work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForwardPollContextRejection {
    /// Trusted context (policy or owner index) is not configured.
    Unavailable,
    /// The credential did not resolve.
    Credential(CredentialRejection),
    /// The resolved principal lacks the invoked reader grant.
    Authorization,
}

/// Generated request-context extractor for the two poll operations.
///
/// Reads only typed values the authentication middleware placed in request
/// parts; it never reads shared state, a body, a tool manifest or a request
/// parameter.
pub fn extract_forward_poll_context(
    parts: &axum::http::request::Parts,
) -> Result<ResolvedPrincipal, ForwardPollContextRejection> {
    if let Some(resolved) = parts.extensions.get::<ResolvedPrincipal>() {
        return Ok(resolved.clone());
    }
    if let Some(rejection) = parts.extensions.get::<ForwardPollContextRejection>() {
        return Err(*rejection);
    }
    Err(ForwardPollContextRejection::Unavailable)
}

/// Map a typed forward-poll context rejection to its stable response.
///
/// Missing context for a protected poll operation is the unavailable path
/// (503, `forward_cursor_auth_unavailable`) and never dispatches.
#[must_use]
pub fn map_forward_poll_context_rejection(rejection: ForwardPollContextRejection) -> Response {
    let (status, code) = match rejection {
        ForwardPollContextRejection::Unavailable => (
            StatusCode::SERVICE_UNAVAILABLE,
            "forward_cursor_auth_unavailable",
        ),
        ForwardPollContextRejection::Credential(rejection) => {
            (StatusCode::UNAUTHORIZED, rejection.code())
        }
        ForwardPollContextRejection::Authorization => {
            (StatusCode::FORBIDDEN, AuthorizationError::CODE)
        }
    };
    (status, Json(json!({ "error": code }))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        body::Body,
        http::{Method, Request as HttpRequest},
        middleware,
        routing::get,
    };
    use iris_core::{CredentialEntry, CredentialEpoch, FixedClock, PrincipalId};
    use tower::ServiceExt;

    fn principal(value: &str) -> PrincipalId {
        PrincipalId::new(value).expect("valid test principal")
    }

    fn config() -> Arc<TrustedContextConfig> {
        Arc::new(
            TrustedContextConfig::new(CredentialPolicy::new([CredentialEntry::reader(
                "reader-secret-a",
                principal("reader-a"),
                CredentialEpoch::new(3),
            )]))
            .protect_path("/probe/poll", ReaderOperation::PollMessages)
            .with_clock(Arc::new(FixedClock::new(1_000))),
        )
    }

    fn probe(config: Arc<TrustedContextConfig>) -> Router {
        Router::new()
            .route(
                "/probe/poll",
                get(|request: Request| async move {
                    let principal = request
                        .extensions()
                        .get::<ResolvedPrincipal>()
                        .map(|resolved| resolved.context().principal_id.as_str().to_owned());
                    principal.unwrap_or_else(|| "unresolved".to_owned())
                }),
            )
            .route("/probe/legacy", get(|| async { "legacy" }))
            .layer(middleware::from_fn_with_state(
                config,
                require_reader_principal,
            ))
    }

    async fn status_and_body(
        app: Router,
        path: &str,
        authorization: Option<&str>,
    ) -> (StatusCode, String) {
        let mut builder = HttpRequest::builder().method(Method::GET).uri(path);
        if let Some(value) = authorization {
            builder = builder.header(header::AUTHORIZATION, value);
        }
        let response = app
            .oneshot(builder.body(Body::empty()).expect("request"))
            .await
            .expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    async fn status_and_body_with_authorizations(
        app: Router,
        path: &str,
        authorization_values: &[&str],
    ) -> (StatusCode, String) {
        let mut builder = HttpRequest::builder().method(Method::GET).uri(path);
        for value in authorization_values {
            builder = builder.header(header::AUTHORIZATION, *value);
        }
        let response = app
            .oneshot(builder.body(Body::empty()).expect("request"))
            .await
            .expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    #[tokio::test]
    async fn unprotected_path_passes_through_without_a_credential() {
        let (status, body) = status_and_body(probe(config()), "/probe/legacy", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "legacy");
    }

    #[tokio::test]
    async fn protected_path_requires_and_resolves_a_credential() {
        let (status, body) = status_and_body(probe(config()), "/probe/poll", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body, r#"{"error":"authorization_required"}"#);

        let (status, body) = status_and_body(
            probe(config()),
            "/probe/poll",
            Some("Bearer reader-secret-a"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "reader-a");
    }

    #[tokio::test]
    async fn duplicate_or_malformed_authorization_never_resolves() {
        // A duplicated Authorization header is treated as absent even when both
        // copies carry an otherwise valid Bearer credential: no positional or
        // last-value resolution is allowed.
        let (status, body) = status_and_body_with_authorizations(
            probe(config()),
            "/probe/poll",
            &["Bearer reader-secret-a", "Bearer reader-secret-a"],
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body, r#"{"error":"authorization_required"}"#);

        // An empty Bearer credential is malformed, never an empty principal.
        let (status, body) = status_and_body(probe(config()), "/probe/poll", Some("Bearer ")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body, r#"{"error":"authorization_required"}"#);

        // A non-Bearer scheme is never a credential.
        let (status, body) = status_and_body(
            probe(config()),
            "/probe/poll",
            Some("Basic reader-secret-a"),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body, r#"{"error":"authorization_required"}"#);
    }
}
