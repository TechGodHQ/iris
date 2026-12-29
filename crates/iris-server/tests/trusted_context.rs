//! Surface authentication adapters and protected-launcher proofs for T5.
//!
//! These are surface-boundary tests: each surface is exercised through its own
//! adapter (HTTP middleware, direct-CLI invocation proof, stdio session
//! admission) rather than through one shared fixture, and every rejection is
//! asserted to leave the provider untouched.
//!
//! Matrix rows covered here: TC-01 through TC-06, TC-22 and TC-34 through TC-37
//! of `openspec/changes/add-forward-poll-trusted-context/design.md`.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use async_trait::async_trait;
use axum::{
    Json, Router,
    body::Body,
    extract::{Request as AxumRequest, State},
    http::{Method, Request as HttpRequest, StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
    routing::get,
};
use iris_core::{
    AuditEntry, AuditFilter, AuditLog, AuthorizationError, Contact, CredentialEntry,
    CredentialEpoch, CredentialPolicy, CredentialRejection, DirectInvocationProof, FixedClock,
    ForwardCursorBinding, IrisError, LaunchChannel, Message, MessageProvider, OutboundMessage,
    PrincipalContext, PrincipalId, ProviderCapability, ProviderInstanceId, ProviderMetadata,
    ReaderGrants, ReaderOperation, RecordOutcome, Result as IrisResult, SessionAdmission,
    SessionProof, SurfaceKind, Thread, ThreadFilter,
};
use iris_mcp::McpServer;
use iris_server::trusted_context::{
    ResolvedPrincipal, TrustedContextConfig, require_reader_principal,
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;

/// Deterministic Unix time for every adapter check.
const NOW: u64 = 1_000_000;

/// Session lifetime used by the launcher tests.
const SESSION_TTL: u64 = 600;

static METADATA: ProviderMetadata = ProviderMetadata {
    id: "spy",
    name: "Spy",
    capabilities: &[
        ProviderCapability::ListThreads,
        ProviderCapability::ListMessages,
        ProviderCapability::ListContacts,
        ProviderCapability::SendMessages,
    ],
};

/// Counts the provider work an adapter must prevent.
#[derive(Debug, Default)]
struct SpyProvider {
    list_calls: AtomicUsize,
    send_calls: AtomicUsize,
}

impl SpyProvider {
    fn list_calls(&self) -> usize {
        self.list_calls.load(Ordering::SeqCst)
    }

    fn send_calls(&self) -> usize {
        self.send_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl MessageProvider for SpyProvider {
    fn metadata(&self) -> &ProviderMetadata {
        &METADATA
    }

    async fn list_threads(
        &self,
        _limit: Option<u32>,
        _filter: &ThreadFilter,
    ) -> IrisResult<Vec<Thread>> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Vec::new())
    }

    async fn list_messages(
        &self,
        _thread_id: &str,
        _before: Option<chrono::DateTime<chrono::Utc>>,
        _limit: Option<u32>,
    ) -> IrisResult<Vec<Message>> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Vec::new())
    }

    async fn list_contacts(&self, _limit: Option<u32>) -> IrisResult<Vec<Contact>> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Vec::new())
    }

    async fn send_message(
        &self,
        _thread_id: &str,
        _message: &OutboundMessage,
    ) -> IrisResult<Message> {
        self.send_calls.fetch_add(1, Ordering::SeqCst);
        Err(IrisError::UnsupportedCapability {
            provider: METADATA.id.to_owned(),
            capability: "send_message".to_owned(),
        })
    }
}

/// Audit backend that the protected paths never reach.
#[derive(Debug)]
struct NullAudit;

#[async_trait]
impl AuditLog for NullAudit {
    async fn record(&self, _event: iris_core::AuditEvent) -> IrisResult<AuditEntry> {
        unimplemented!("protected-path tests must never record audit events")
    }

    async fn query(&self, _filter: &AuditFilter) -> IrisResult<Vec<AuditEntry>> {
        Ok(Vec::new())
    }

    async fn verify_chain(&self) -> IrisResult<bool> {
        Ok(true)
    }

    async fn record_once(
        &self,
        _provider: &str,
        _source_id: &str,
        _event: iris_core::AuditEvent,
    ) -> IrisResult<RecordOutcome> {
        unimplemented!("protected-path tests must never record audit events")
    }
}

fn principal(value: &str) -> PrincipalId {
    PrincipalId::new(value).expect("valid test principal")
}

fn instance() -> ProviderInstanceId {
    ProviderInstanceId::new("mail-primary").expect("valid test instance")
}

fn reader_policy() -> CredentialPolicy {
    CredentialPolicy::new([
        CredentialEntry::reader(
            "reader-secret-a",
            principal("reader-a"),
            CredentialEpoch::new(5),
        ),
        CredentialEntry::reader(
            "reader-secret-b",
            principal("reader-b"),
            CredentialEpoch::new(6),
        ),
    ])
}

fn reader_context() -> PrincipalContext {
    PrincipalContext::reader(principal("reader-a"), CredentialEpoch::new(5))
}

fn config_at(now_unix: u64, policy: CredentialPolicy) -> Arc<TrustedContextConfig> {
    Arc::new(
        TrustedContextConfig::new(policy)
            .protect_path("/v1/poll/messages", ReaderOperation::PollMessages)
            .protect_path("/v1/poll/threads", ReaderOperation::PollThreads)
            .with_clock(Arc::new(FixedClock::new(now_unix))),
    )
}

#[derive(Clone)]
struct ProbeState {
    provider: Arc<SpyProvider>,
}

/// The probe stands in for a generated protected handler: it reports the
/// principal the adapter resolved and performs provider work that a rejected
/// credential must prevent.
async fn poll_probe(State(state): State<ProbeState>, request: AxumRequest) -> Response {
    let resolved = request
        .extensions()
        .get::<ResolvedPrincipal>()
        .map(|resolved| resolved.context().principal_id.as_str().to_owned());
    let _ = state
        .provider
        .list_threads(None, &ThreadFilter::default())
        .await;
    resolved.map_or_else(
        || {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "unresolved" })),
            )
                .into_response()
        },
        |principal| (StatusCode::OK, Json(json!({ "principal": principal }))).into_response(),
    )
}

fn probe_app(config: Arc<TrustedContextConfig>, provider: Arc<SpyProvider>) -> Router {
    Router::new()
        .route("/v1/poll/messages", get(poll_probe))
        .route("/v1/poll/threads", get(poll_probe))
        .route("/v1/legacy/list_threads", get(|| async { "legacy" }))
        .with_state(ProbeState { provider })
        .layer(middleware::from_fn_with_state(
            config,
            require_reader_principal,
        ))
}

async fn call(app: Router, path: &str, authorization: Option<&str>) -> (StatusCode, Value) {
    let mut builder = HttpRequest::builder().method(Method::GET).uri(path);
    if let Some(value) = authorization {
        builder = builder.header(header::AUTHORIZATION, value);
    }
    let response = app
        .oneshot(builder.body(Body::empty()).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 8192)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn launched_cli_proof(dir: &TempDir, policy: &CredentialPolicy) -> DirectInvocationProof {
    LaunchChannel::create(
        dir.path(),
        SurfaceKind::DirectCli,
        &reader_context(),
        "reader-secret-a",
        "",
        NOW,
        SESSION_TTL,
    )
    .expect("cli channel");
    DirectInvocationProof::adopt(dir.path(), policy, NOW).expect("cli proof")
}

fn launched_mcp_session(
    dir: &TempDir,
    policy: &CredentialPolicy,
    session_id: &str,
) -> (LaunchChannel, SessionProof, Arc<SessionAdmission>) {
    let channel = LaunchChannel::create(
        dir.path(),
        SurfaceKind::LocalMcp,
        &reader_context(),
        "reader-secret-a",
        session_id,
        NOW,
        SESSION_TTL,
    )
    .expect("mcp channel");
    let proof = SessionProof::adopt(dir.path(), policy, NOW, SurfaceKind::LocalMcp)
        .expect("mcp session proof");
    let admission = Arc::new(SessionAdmission::new(
        proof.clone(),
        policy.clone(),
        Arc::new(FixedClock::new(NOW)),
    ));
    (channel, proof, admission)
}

fn mcp_server(admission: Arc<SessionAdmission>, provider: Arc<SpyProvider>) -> McpServer {
    let provider: Arc<dyn MessageProvider> = provider;
    McpServer::new(vec![provider], Arc::new(NullAudit)).with_session_admission(admission)
}

async fn tools_call(server: &McpServer, name: &str, arguments: Value) -> Value {
    server
        .handle_jsonrpc(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": name, "arguments": arguments },
        }))
        .await
}

#[tokio::test]
async fn tc_01_missing_credential() {
    let provider = Arc::new(SpyProvider::default());
    let app = probe_app(config_at(NOW, reader_policy()), Arc::clone(&provider));
    let (status, body) = call(app, "/v1/poll/messages", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body, json!({ "error": "authorization_required" }));
    assert_eq!(
        provider.list_calls(),
        0,
        "no provider work before admission"
    );
}

#[tokio::test]
async fn tc_02_unknown_principal() {
    let provider = Arc::new(SpyProvider::default());
    let app = probe_app(config_at(NOW, reader_policy()), Arc::clone(&provider));
    let (status, body) = call(app, "/v1/poll/messages", Some("Bearer not-a-reader")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body, json!({ "error": "unknown_principal" }));
    assert_eq!(provider.list_calls(), 0);
}

#[tokio::test]
async fn tc_03_principal_stable() {
    let provider = Arc::new(SpyProvider::default());
    let app = probe_app(config_at(NOW, reader_policy()), Arc::clone(&provider));
    let (status, body) = call(app, "/v1/poll/messages", Some("Bearer reader-secret-a")).await;
    assert_eq!(status, StatusCode::OK);
    let http_principal = body["principal"].as_str().expect("principal").to_owned();
    assert_eq!(http_principal, "reader-a");

    let policy = reader_policy();
    let cli_dir = TempDir::new().expect("temp dir");
    let cli_proof = launched_cli_proof(&cli_dir, &policy);
    assert_eq!(cli_proof.context().principal_id.as_str(), http_principal);

    let mcp_dir = TempDir::new().expect("temp dir");
    let (_channel, mcp_proof, _admission) = launched_mcp_session(&mcp_dir, &policy, "session-a");
    let mcp_context = mcp_proof
        .admit(&policy, NOW)
        .expect("session admits the first call");
    assert_eq!(mcp_context.principal_id.as_str(), http_principal);

    let expected =
        ForwardCursorBinding::poll_messages(principal(&http_principal), instance(), 1, "thread-1")
            .expect("binding");
    for surface_context in [cli_proof.context().clone(), mcp_context] {
        let binding = ForwardCursorBinding::poll_messages(
            surface_context.principal_id,
            instance(),
            1,
            "thread-1",
        )
        .expect("binding");
        binding
            .validate_against(&expected)
            .expect("cross-surface cursor matches");
        assert_eq!(binding.associated_data(), expected.associated_data());
    }
}

#[tokio::test]
async fn tc_04_parameter_not_principal() {
    let provider = Arc::new(SpyProvider::default());
    let app = probe_app(config_at(NOW, reader_policy()), Arc::clone(&provider));
    let (status, body) = call(
        app,
        "/v1/poll/messages?principal_id=reader-b&credential=reader-secret-b",
        Some("Bearer reader-secret-a"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["principal"], "reader-a",
        "a request parameter cannot substitute the bound principal"
    );

    let bound =
        ForwardCursorBinding::poll_messages(principal("reader-a"), instance(), 1, "thread-1")
            .expect("binding");
    let foreign =
        ForwardCursorBinding::poll_messages(principal("reader-b"), instance(), 1, "thread-1")
            .expect("binding");
    assert!(
        foreign.validate_against(&bound).is_err(),
        "a cursor minted for another principal is rejected pre-I/O"
    );
}

#[tokio::test]
async fn tc_05_revoked_credential() {
    let policy = CredentialPolicy::new([
        CredentialEntry::reader(
            "revoked-secret",
            principal("reader-a"),
            CredentialEpoch::new(5),
        )
        .revoked(),
        CredentialEntry::reader(
            "expired-secret",
            principal("reader-a"),
            CredentialEpoch::new(6),
        )
        .with_not_after(NOW),
    ]);
    for credential in ["revoked-secret", "expired-secret"] {
        let provider = Arc::new(SpyProvider::default());
        let app = probe_app(config_at(NOW, policy.clone()), Arc::clone(&provider));
        let authorization = format!("Bearer {credential}");
        let (status, body) = call(app, "/v1/poll/messages", Some(&authorization)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body, json!({ "error": "credential_revoked" }));
        assert_eq!(provider.list_calls(), 0);
    }
}

#[tokio::test]
async fn tc_06_attenuated_grant() {
    let policy = CredentialPolicy::new([CredentialEntry::new(
        "threads-only-secret",
        principal("reader-a"),
        ReaderGrants::from_operations(&[ReaderOperation::ListThreads]),
        CredentialEpoch::new(7),
    )]);
    let provider = Arc::new(SpyProvider::default());
    let app = probe_app(config_at(NOW, policy), Arc::clone(&provider));
    let (status, body) = call(app, "/v1/poll/messages", Some("Bearer threads-only-secret")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body, json!({ "error": "insufficient_scope" }));
    assert_eq!(provider.list_calls(), 0);
}

#[tokio::test]
async fn tc_22_non_reader_grant() {
    // No grant can express a mutating or ingest operation: the reader grant
    // universe is exactly five read operations, and every other name is denied.
    assert!(ReaderOperation::from_name("send_message").is_none());
    assert!(ReaderOperation::from_name("ingest_batch").is_none());
    assert_eq!(
        reader_context().authorize_name("send_message"),
        Err(AuthorizationError::InsufficientScope)
    );
    assert_eq!(AuthorizationError::CODE, "insufficient_scope");

    let policy = CredentialPolicy::new([CredentialEntry::new(
        "grantless-secret",
        principal("reader-a"),
        ReaderGrants::none(),
        CredentialEpoch::new(8),
    )]);
    let provider = Arc::new(SpyProvider::default());
    let app = probe_app(config_at(NOW, policy), Arc::clone(&provider));
    let (status, body) = call(app, "/v1/poll/messages", Some("Bearer grantless-secret")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body, json!({ "error": "insufficient_scope" }));
    assert_eq!(provider.list_calls(), 0);
    assert_eq!(provider.send_calls(), 0, "no mutation is attempted");
}

#[tokio::test]
async fn tc_34_launcher_proof() {
    let policy = reader_policy();

    // Per-invocation CLI proof: the credential is read once and never again.
    let cli_dir = TempDir::new().expect("temp dir");
    let proof = launched_cli_proof(&cli_dir, &policy);
    assert_eq!(proof.context().principal_id.as_str(), "reader-a");
    let replayed = DirectInvocationProof::adopt(cli_dir.path(), &policy, NOW)
        .expect_err("the credential is single use");
    assert_eq!(replayed.code(), "authorization_required");

    // Per-launch stdio proof with an active-record check on every admitted call.
    let mcp_dir = TempDir::new().expect("temp dir");
    let (_channel, session, admission) = launched_mcp_session(&mcp_dir, &policy, "session-34");
    assert!(session.admit(&policy, NOW).is_ok());
    assert!(session.admit(&policy, NOW + 1).is_ok());
    assert!(admission.admit().is_ok());

    let provider = Arc::new(SpyProvider::default());
    let server = mcp_server(Arc::clone(&admission), Arc::clone(&provider));
    let response = tools_call(&server, "list_threads", json!({})).await;
    assert_eq!(response["result"]["isError"], json!(false));
    assert_eq!(provider.list_calls(), 1);

    // A bare principal is not an admission proof: a channel with no credential
    // and a CLI channel with no session record both fail closed.
    let empty_dir = TempDir::new().expect("temp dir");
    let bare = DirectInvocationProof::adopt(empty_dir.path(), &policy, NOW)
        .expect_err("no credential means no principal");
    assert_eq!(bare.code(), "authorization_required");
    let cli_dir = TempDir::new().expect("temp dir");
    let cli_channel = LaunchChannel::create(
        cli_dir.path(),
        SurfaceKind::DirectCli,
        &reader_context(),
        "reader-secret-a",
        "",
        NOW,
        SESSION_TTL,
    )
    .expect("cli channel");
    assert!(cli_channel.session().is_none());
    let no_session = SessionProof::adopt(cli_dir.path(), &policy, NOW, SurfaceKind::LocalMcp)
        .expect_err("a direct CLI channel has no session record");
    assert_eq!(no_session.code(), "authorization_required");
    assert_eq!(policy.resolve(None, NOW), Err(CredentialRejection::Missing));
}

#[tokio::test]
async fn tc_35_expiry_revocation() {
    let policy = reader_policy();

    // Expiry between calls.
    let expiry_dir = TempDir::new().expect("temp dir");
    let (_channel, expiring, _admission) =
        launched_mcp_session(&expiry_dir, &policy, "session-35a");
    assert!(expiring.admit(&policy, NOW + SESSION_TTL - 1).is_ok());
    assert_eq!(
        expiring.admit(&policy, NOW + SESSION_TTL),
        Err(CredentialRejection::RevokedOrExpired)
    );

    // Credential revocation between calls.
    let revoked_policy = CredentialPolicy::new([CredentialEntry::reader(
        "reader-secret-a",
        principal("reader-a"),
        CredentialEpoch::new(5),
    )
    .revoked()]);
    assert_eq!(
        expiring.admit(&revoked_policy, NOW + 1),
        Err(CredentialRejection::RevokedOrExpired)
    );

    // Launcher withdrawal between calls.
    let withdraw_dir = TempDir::new().expect("temp dir");
    let (channel, withdrawn, _admission) =
        launched_mcp_session(&withdraw_dir, &policy, "session-35b");
    assert!(withdrawn.admit(&policy, NOW + 1).is_ok());
    channel.revoke_session().expect("withdraw session");
    assert_eq!(
        withdrawn.admit(&policy, NOW + 2),
        Err(CredentialRejection::RevokedOrExpired)
    );

    // Relaunch is an identity change, never a silent continuation.
    let relaunch_dir = TempDir::new().expect("temp dir");
    let (first, old_proof, _admission) =
        launched_mcp_session(&relaunch_dir, &policy, "session-old");
    first.revoke_session().expect("withdraw session");
    let relaunched = LaunchChannel::create(
        relaunch_dir.path(),
        SurfaceKind::LocalMcp,
        &reader_context(),
        "reader-secret-a",
        "session-new",
        NOW + 1,
        SESSION_TTL,
    )
    .expect("relaunch");
    assert!(relaunched.session().is_some());
    assert_eq!(
        old_proof.admit(&policy, NOW + 2),
        Err(CredentialRejection::RevokedOrExpired)
    );

    // No legacy substitute: a deployment-wide legacy token is not a reader
    // credential and never becomes a principal.
    assert_eq!(
        policy.resolve(Some("legacy-deployment-token"), NOW + 2),
        Err(CredentialRejection::Unknown)
    );
}

#[tokio::test]
async fn tc_36_two_controllers() {
    let policy = reader_policy();
    let dir = TempDir::new().expect("temp dir");
    let (_channel, session, admission) = launched_mcp_session(&dir, &policy, "session-36");

    // Two controllers share the launched service authority.
    let controller_a = session.clone();
    let controller_b = session.clone();
    let first = controller_a.admit(&policy, NOW).expect("controller a");
    let second = controller_b.admit(&policy, NOW).expect("controller b");
    assert_eq!(first.principal_id, second.principal_id);

    // A tool payload cannot switch the session principal.
    let provider = Arc::new(SpyProvider::default());
    let server = mcp_server(Arc::clone(&admission), Arc::clone(&provider));
    let switched = tools_call(
        &server,
        "list_threads",
        json!({ "principal_id": "reader-b" }),
    )
    .await;
    assert!(
        switched.get("error").is_some(),
        "a principal-bearing payload is rejected before dispatch: {switched}"
    );
    assert_eq!(provider.list_calls(), 0);
    assert_eq!(
        server
            .session_principal()
            .expect("session principal")
            .principal_id
            .as_str(),
        "reader-a"
    );

    // The admitted principal stays the launched one for real calls.
    let response = tools_call(&server, "list_contacts", json!({})).await;
    assert_eq!(response["result"]["isError"], json!(false));
    assert_eq!(provider.list_calls(), 1);
}

#[tokio::test]
async fn tc_37_no_downgrade() {
    let policy = reader_policy();
    let context = policy
        .resolve(Some("reader-secret-a"), NOW)
        .expect("reader credential");

    // A reader cannot obtain legacy, global or ingest authority.
    for operation in [
        "send_message",
        "ingest_batch",
        "delete_message",
        "audit_query",
    ] {
        assert_eq!(
            context.authorize_name(operation),
            Err(AuthorizationError::InsufficientScope),
            "{operation} must never be a reader grant"
        );
    }
    assert_eq!(
        context.authorize_name("poll_messages"),
        Ok(ReaderOperation::PollMessages)
    );

    // A legacy deployment credential never becomes a principal.
    assert_eq!(
        policy.resolve(Some("legacy-deployment-token"), NOW),
        Err(CredentialRejection::Unknown)
    );

    // A revoked session fails closed instead of falling back to legacy
    // authority, and the failed call performs no provider work.
    let dir = TempDir::new().expect("temp dir");
    let (channel, _session, admission) = launched_mcp_session(&dir, &policy, "session-37");
    let provider = Arc::new(SpyProvider::default());
    let server = mcp_server(admission, Arc::clone(&provider));
    assert!(
        tools_call(&server, "list_threads", json!({}))
            .await
            .get("result")
            .is_some()
    );
    channel.revoke_session().expect("withdraw session");
    let blocked = tools_call(&server, "list_threads", json!({})).await;
    assert_eq!(blocked["result"]["isError"], json!(true));
    let text = blocked["result"]["content"][0]["text"]
        .as_str()
        .expect("tool text");
    assert!(
        text.contains("credential_revoked"),
        "failed tool result carries the stable code: {text}"
    );
    assert_eq!(
        provider.list_calls(),
        1,
        "only the admitted call reached the provider"
    );
}
