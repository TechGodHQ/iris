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
    let response = tools_call(&server, "list_threads", json!({})).await;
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

/// IRIS-115 T8–T11 forward-poll matrix rows layered on the same file.
///
/// The parent module's T5 adapter cases cover authentication and launcher
/// proofs. This module exercises the live generated poll routes, the shared
/// service, the owner-index stage and the full error mapping.
mod forward_poll_matrix {
    use std::collections::BTreeMap;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode, header};
    use chrono::{TimeZone, Utc};
    use iris_core::{
        Contact, CredentialEntry, CredentialEpoch, CredentialPolicy, ForwardCursorBinding,
        ForwardCursorCipher, ForwardCursorKeys, ForwardPollPage, ForwardPolling, IrisError,
        LaunchChannel, Message, MessageKind, MessageProvider, OutboundMessage, OwnerBinding,
        OwnerCoverageCertificate, OwnerIndexError, OwnerInstanceRef, OwnerProvenance,
        PrincipalContext, ProviderInstanceId, ProviderMetadata, ReaderGrants, ReaderOperation,
        SessionAdmission, SessionProof, SurfaceKind, Thread, ThreadFilter, TrustedOwnerIndex,
        TrustedOwnerObservation,
    };
    use iris_providers::forward_poll::{ForwardPollError, ForwardPollService};
    use iris_server::{
        ForwardPollSettings, IngestPublicationSettings, SseSettings, TrustedContextConfig,
        create_app_with_forward_poll,
    };
    use iris_storage::{AuthoritativeOwnerIndex, LocalFsOwnerIndexStore, OwnerAcquisition};
    use serde_json::{Value, json};
    use tempfile::TempDir;
    use tower::ServiceExt;
    use uuid::Uuid;

    use super::{NOW, NullAudit, principal, tools_call};

    const INSTANCE: &str = "mail-primary";
    const SECRET_A: &str = "reader-secret-a";
    const SECRET_B: &str = "reader-secret-b";

    #[derive(Debug, Default)]
    struct PollCounters {
        list_threads: AtomicUsize,
        list_messages: AtomicUsize,
        poll_messages: AtomicUsize,
        poll_threads: AtomicUsize,
        sends: AtomicUsize,
    }

    impl PollCounters {
        fn total(&self) -> usize {
            self.list_threads.load(Ordering::SeqCst)
                + self.list_messages.load(Ordering::SeqCst)
                + self.poll_messages.load(Ordering::SeqCst)
                + self.poll_threads.load(Ordering::SeqCst)
                + self.sends.load(Ordering::SeqCst)
        }

        fn assert_zero(&self) {
            assert_eq!(
                self.total(),
                0,
                "rejected requests perform zero provider work"
            );
        }
    }

    #[derive(Clone)]
    struct PollSpyProvider {
        threads: Arc<Mutex<Vec<Thread>>>,
        messages: Arc<Mutex<Vec<Message>>>,
        counters: Arc<PollCounters>,
        polling: bool,
    }

    impl PollSpyProvider {
        fn new(messages: Vec<Message>, polling: bool) -> Arc<Self> {
            Arc::new(Self {
                threads: Arc::new(Mutex::new(vec![fp_thread(INSTANCE)])),
                messages: Arc::new(Mutex::new(messages)),
                counters: Arc::new(PollCounters::default()),
                polling,
            })
        }
    }

    #[async_trait]
    impl MessageProvider for PollSpyProvider {
        fn metadata(&self) -> &ProviderMetadata {
            static METADATA: ProviderMetadata = ProviderMetadata {
                id: "pollspy",
                name: "Poll Spy",
                capabilities: &[],
            };
            &METADATA
        }

        fn id(&self) -> &str {
            INSTANCE
        }

        fn forward_polling(&self) -> Option<&dyn ForwardPolling> {
            self.polling.then_some(self as &dyn ForwardPolling)
        }

        async fn list_threads(
            &self,
            _limit: Option<u32>,
            _filter: &ThreadFilter,
        ) -> iris_core::Result<Vec<Thread>> {
            self.counters.list_threads.fetch_add(1, Ordering::SeqCst);
            Ok(self.threads.lock().unwrap().clone())
        }

        async fn list_messages(
            &self,
            thread_id: &str,
            _before: Option<chrono::DateTime<Utc>>,
            _limit: Option<u32>,
        ) -> iris_core::Result<Vec<Message>> {
            self.counters.list_messages.fetch_add(1, Ordering::SeqCst);
            Ok(self
                .messages
                .lock()
                .unwrap()
                .iter()
                .filter(|message| message.thread_id.to_string() == thread_id)
                .cloned()
                .collect())
        }

        async fn list_contacts(&self, _limit: Option<u32>) -> iris_core::Result<Vec<Contact>> {
            Ok(Vec::new())
        }

        async fn send_message(
            &self,
            _thread_id: &str,
            _message: &OutboundMessage,
        ) -> iris_core::Result<Message> {
            self.counters.sends.fetch_add(1, Ordering::SeqCst);
            Err(IrisError::UnsupportedCapability {
                provider: "pollspy".to_owned(),
                capability: "SendMessages".to_owned(),
            })
        }
    }

    fn fp_parse(position: &str) -> iris_core::Result<Option<usize>> {
        if position == "p:none" {
            return Ok(None);
        }
        position
            .strip_prefix("p:")
            .and_then(|raw| raw.parse::<usize>().ok())
            .map(Some)
            .ok_or_else(|| IrisError::Provider {
                provider: "pollspy".to_owned(),
                message: "malformed test position".to_owned(),
            })
    }

    fn fp_format(index: Option<usize>) -> String {
        index.map_or_else(|| "p:none".to_owned(), |index| format!("p:{index}"))
    }

    #[async_trait]
    impl ForwardPolling for PollSpyProvider {
        #[allow(clippy::significant_drop_tightening)]
        async fn poll_messages(
            &self,
            thread_id: &str,
            since: Option<&str>,
            limit: u32,
        ) -> iris_core::Result<ForwardPollPage<Message>> {
            self.counters.poll_messages.fetch_add(1, Ordering::SeqCst);
            let messages = self.messages.lock().unwrap();
            let filtered: Vec<&Message> = messages
                .iter()
                .filter(|message| message.thread_id.to_string() == thread_id)
                .collect();
            let Some(since) = since else {
                return Ok(ForwardPollPage {
                    items: Vec::new(),
                    next_since: fp_format(filtered.len().checked_sub(1)),
                });
            };
            let start = fp_parse(since)?.map_or(0, |index| index.saturating_add(1));
            if start >= filtered.len() {
                return Ok(ForwardPollPage {
                    items: Vec::new(),
                    next_since: since.to_owned(),
                });
            }
            let items: Vec<Message> = filtered[start..]
                .iter()
                .take(limit as usize)
                .map(|message| (*message).clone())
                .collect();
            let last = start + items.len() - 1;
            Ok(ForwardPollPage {
                items,
                next_since: fp_format(Some(last)),
            })
        }

        #[allow(clippy::significant_drop_tightening)]
        async fn poll_threads(
            &self,
            since: Option<&str>,
            limit: u32,
        ) -> iris_core::Result<ForwardPollPage<Thread>> {
            self.counters.poll_threads.fetch_add(1, Ordering::SeqCst);
            let messages = self.messages.lock().unwrap();
            let threads = self.threads.lock().unwrap();
            let Some(since) = since else {
                return Ok(ForwardPollPage {
                    items: Vec::new(),
                    next_since: fp_format(messages.len().checked_sub(1)),
                });
            };
            let start = fp_parse(since)?.map_or(0, |index| index.saturating_add(1));
            if start >= messages.len() {
                return Ok(ForwardPollPage {
                    items: Vec::new(),
                    next_since: since.to_owned(),
                });
            }
            let mut items = Vec::new();
            let mut last = start;
            for (offset, message) in messages[start..].iter().enumerate() {
                let Some(thread) = threads.iter().find(|thread| thread.id == message.thread_id)
                else {
                    return Err(IrisError::Provider {
                        provider: "pollspy".to_owned(),
                        message: "message references unknown thread".to_owned(),
                    });
                };
                items.push(thread.clone());
                last = start + offset;
                if items.len() >= limit as usize {
                    break;
                }
            }
            Ok(ForwardPollPage {
                items,
                next_since: fp_format(Some(last)),
            })
        }
    }

    fn fp_thread_id() -> Uuid {
        Uuid::new_v5(&Uuid::NAMESPACE_OID, b"iris-115-thread")
    }

    fn fp_thread(instance: &str) -> Thread {
        Thread {
            id: fp_thread_id(),
            source: "pollspy".to_owned(),
            provider_instance: Some(instance.to_owned()),
            source_id: "thread-source".to_owned(),
            title: Some("Poll thread".to_owned()),
            participants: Vec::new(),
            last_message_at: Utc.with_ymd_and_hms(2026, 12, 28, 12, 0, 0).unwrap(),
            unread_count: None,
            metadata: Value::Null,
        }
    }

    fn fp_message(index: u32) -> Message {
        Message {
            id: Uuid::new_v5(
                &Uuid::NAMESPACE_OID,
                format!("iris-115-message-{index}").as_bytes(),
            ),
            thread_id: fp_thread_id(),
            source: "pollspy".to_owned(),
            source_id: format!("message-{index}"),
            sender: Contact {
                id: Uuid::new_v5(&Uuid::NAMESPACE_OID, b"iris-115-sender"),
                source: "pollspy".to_owned(),
                provider_instance: None,
                source_id: "sender".to_owned(),
                display_name: Some("Sender".to_owned()),
                avatar_url: None,
                metadata: Value::Null,
            },
            kind: MessageKind::Text,
            body: format!("body {index}"),
            attachments: Vec::new(),
            timestamp: Utc.with_ymd_and_hms(2026, 12, 28, 12, 0, 0).unwrap()
                + chrono::Duration::seconds(i64::from(index)),
            is_outbound: false,
            metadata: Value::Null,
        }
    }

    fn fp_policy() -> CredentialPolicy {
        CredentialPolicy::new([
            CredentialEntry::reader(SECRET_A, principal("reader-a"), CredentialEpoch::new(5)),
            CredentialEntry::reader(SECRET_B, principal("reader-b"), CredentialEpoch::new(6)),
        ])
    }

    fn fp_context_a() -> PrincipalContext {
        PrincipalContext::reader(principal("reader-a"), CredentialEpoch::new(5))
    }

    fn fp_context_b() -> PrincipalContext {
        PrincipalContext::reader(principal("reader-b"), CredentialEpoch::new(6))
    }

    fn fp_config(policy: CredentialPolicy) -> TrustedContextConfig {
        TrustedContextConfig::new(policy).with_clock(Arc::new(iris_core::FixedClock::new(NOW)))
    }

    fn fp_cipher() -> Arc<ForwardCursorCipher> {
        Arc::new(ForwardCursorCipher::new(
            ForwardCursorKeys::new("test-key", [7_u8; 32]).expect("valid key"),
        ))
    }

    fn fp_incarnations() -> BTreeMap<String, u64> {
        BTreeMap::from([(INSTANCE.to_owned(), 1)])
    }

    fn fp_resolution() -> iris_core::OwnerResolution {
        iris_core::OwnerResolution {
            instance_id: INSTANCE.to_owned(),
            instance_incarnation: 1,
            certificate_epoch: 10,
        }
    }

    #[derive(Clone)]
    struct FpOwners {
        result: Result<iris_core::OwnerResolution, OwnerIndexError>,
    }

    impl TrustedOwnerIndex for FpOwners {
        fn validate_owner(
            &self,
            _thread_id: &Uuid,
            _binding: Option<&OwnerBinding>,
        ) -> Result<iris_core::OwnerResolution, OwnerIndexError> {
            self.result.clone()
        }
    }

    fn fp_owners_ok() -> Arc<dyn TrustedOwnerIndex> {
        Arc::new(FpOwners {
            result: Ok(fp_resolution()),
        })
    }

    fn fp_owners_err(error: OwnerIndexError) -> Arc<dyn TrustedOwnerIndex> {
        Arc::new(FpOwners { result: Err(error) })
    }

    fn fp_service(
        provider: Arc<dyn MessageProvider>,
        owners: Arc<dyn TrustedOwnerIndex>,
    ) -> ForwardPollService {
        ForwardPollService::new(
            vec![provider],
            Some(owners),
            Some(fp_cipher()),
            fp_incarnations(),
        )
    }

    fn fp_settings(service: ForwardPollService, policy: CredentialPolicy) -> ForwardPollSettings {
        ForwardPollSettings {
            trusted_context: Arc::new(fp_config(policy)),
            service: Arc::new(service),
        }
    }

    struct FpApp {
        router: Router,
        _dir: TempDir,
    }

    fn fp_app(
        provider: Arc<dyn MessageProvider>,
        owners: Arc<dyn TrustedOwnerIndex>,
        policy: CredentialPolicy,
        forward_poll: bool,
    ) -> FpApp {
        let dir = TempDir::new().expect("temp dir");
        let attachments: Arc<dyn iris_core::AttachmentStore> = Arc::new(
            iris_storage::LocalFsStore::new(dir.path().join("attachments")),
        );
        let audit: Arc<dyn iris_core::AuditLog> = Arc::new(NullAudit);
        let forward =
            forward_poll.then(|| fp_settings(fp_service(provider.clone(), owners), policy));
        let router = create_app_with_forward_poll(
            vec![provider],
            attachments,
            audit,
            None,
            Vec::<String>::new(),
            BTreeMap::new(),
            SseSettings::default(),
            None,
            IngestPublicationSettings::default(),
            Vec::new(),
            forward,
        );
        FpApp { router, _dir: dir }
    }

    async fn fp_http(
        app: &FpApp,
        method: Method,
        uri: &str,
        authorization: Option<&str>,
    ) -> (StatusCode, Vec<u8>) {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(value) = authorization {
            builder = builder.header(header::AUTHORIZATION, value);
        }
        let response = app
            .router
            .clone()
            .oneshot(builder.body(Body::empty()).expect("request"))
            .await
            .expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body")
            .to_vec();
        (status, bytes)
    }

    fn fp_json(bytes: &[u8]) -> Value {
        serde_json::from_slice(bytes)
            .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(bytes) }))
    }

    fn fp_message_binding() -> ForwardCursorBinding {
        ForwardCursorBinding::poll_messages(
            principal("reader-a"),
            ProviderInstanceId::new(INSTANCE).unwrap(),
            1,
            fp_thread_id().to_string(),
        )
        .expect("binding")
    }

    fn fp_thread_binding() -> ForwardCursorBinding {
        ForwardCursorBinding::poll_threads(
            principal("reader-a"),
            ProviderInstanceId::new(INSTANCE).unwrap(),
            1,
        )
    }

    fn fp_mint(binding: &ForwardCursorBinding, position: &str) -> String {
        fp_cipher()
            .encode(binding, position.as_bytes())
            .expect("mint")
    }

    fn fp_seed_store(path: &Path, complete: bool) -> LocalFsOwnerIndexStore {
        let store = LocalFsOwnerIndexStore::new(path);
        let observation = TrustedOwnerObservation::new(
            fp_thread_id(),
            ProviderInstanceId::new(INSTANCE).unwrap(),
            1,
            OwnerProvenance::ServerAcquisition,
        );
        let mut acquisition = OwnerAcquisition::new(10).with_observation(observation);
        if complete {
            let enabled = vec![OwnerInstanceRef::new(INSTANCE, 1)];
            let certificate = OwnerCoverageCertificate::new(10, enabled.clone(), enabled);
            acquisition = acquisition.complete().with_certificate(certificate);
        }
        store.apply_acquisition(&acquisition).expect("seed");
        store
    }

    // ── binding rejections ──────────────────────────────────────────────────

    #[tokio::test]
    async fn tc_07_wrong_principal() {
        let service = fp_service(
            PollSpyProvider::new(vec![fp_message(0)], true),
            fp_owners_ok(),
        );
        let token = fp_mint(&fp_thread_binding(), "p:0");
        let error = service
            .poll_threads(&fp_context_b(), INSTANCE, Some(&token), None)
            .await
            .expect_err("wrong principal");
        assert_eq!(error.code(), "invalid_forward_cursor");
    }

    #[tokio::test]
    async fn tc_08_wrong_instance() {
        let service = fp_service(
            PollSpyProvider::new(vec![fp_message(0)], true),
            fp_owners_ok(),
        );
        let other = ForwardCursorBinding::poll_threads(
            principal("reader-a"),
            ProviderInstanceId::new("other-instance").unwrap(),
            1,
        );
        let token = fp_mint(&other, "p:0");
        let error = service
            .poll_threads(&fp_context_a(), INSTANCE, Some(&token), None)
            .await
            .expect_err("wrong instance");
        assert_eq!(error.code(), "invalid_forward_cursor");
    }

    #[tokio::test]
    async fn tc_09_wrong_thread() {
        let service = fp_service(
            PollSpyProvider::new(vec![fp_message(0)], true),
            fp_owners_ok(),
        );
        let other_thread = Uuid::new_v5(&Uuid::NAMESPACE_OID, b"other-thread").to_string();
        let binding = ForwardCursorBinding::poll_messages(
            principal("reader-a"),
            ProviderInstanceId::new(INSTANCE).unwrap(),
            1,
            other_thread,
        )
        .unwrap();
        let token = fp_mint(&binding, "p:0");
        let error = service
            .poll_messages(
                &fp_context_a(),
                &fp_thread_id().to_string(),
                Some(&token),
                None,
            )
            .await
            .expect_err("wrong thread");
        assert_eq!(error.code(), "invalid_forward_cursor");
    }

    #[tokio::test]
    async fn tc_10_cold_cache_no_discovery() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let service = fp_service(
            provider.clone(),
            fp_owners_err(OwnerIndexError::Incomplete("cold".to_owned())),
        );
        let token = fp_mint(&fp_message_binding(), "p:0");
        let error = service
            .poll_messages(
                &fp_context_a(),
                &fp_thread_id().to_string(),
                Some(&token),
                None,
            )
            .await
            .expect_err("cold index");
        assert_eq!(error.code(), "owner_index_incomplete");
        provider.counters.assert_zero();
    }

    #[tokio::test]
    async fn tc_11_invalid_cursor_cold_index() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let service = fp_service(
            provider.clone(),
            fp_owners_err(OwnerIndexError::Incomplete("cold".to_owned())),
        );
        let error = service
            .poll_messages(
                &fp_context_a(),
                &fp_thread_id().to_string(),
                Some("not-a-cursor"),
                None,
            )
            .await
            .expect_err("invalid cursor wins");
        assert_eq!(error.code(), "invalid_forward_cursor");
        provider.counters.assert_zero();
    }

    #[tokio::test]
    async fn tc_12_wrong_operation() {
        let service = fp_service(
            PollSpyProvider::new(vec![fp_message(0)], true),
            fp_owners_ok(),
        );
        let token = fp_mint(&fp_thread_binding(), "p:0");
        let error = service
            .poll_messages(
                &fp_context_a(),
                &fp_thread_id().to_string(),
                Some(&token),
                None,
            )
            .await
            .expect_err("wrong operation");
        assert_eq!(error.code(), "invalid_forward_cursor");
    }

    // ── owner-index lifecycle ───────────────────────────────────────────────

    #[tokio::test]
    async fn tc_15_instance_removed() {
        let dir = TempDir::new().unwrap();
        let store = fp_seed_store(dir.path(), true);
        store
            .retire_instance(&ProviderInstanceId::new(INSTANCE).unwrap(), 11)
            .expect("retire");
        let owners = Arc::new(AuthoritativeOwnerIndex::new(store));
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let service = fp_service(provider.clone(), owners);
        let error = service
            .poll_messages(&fp_context_a(), &fp_thread_id().to_string(), None, None)
            .await
            .expect_err("retired instance");
        assert_eq!(error.code(), "owner_instance_retired");
        provider.counters.assert_zero();
    }

    #[tokio::test]
    async fn tc_16_cold_start() {
        let dir = TempDir::new().unwrap();
        let owners = Arc::new(AuthoritativeOwnerIndex::new(LocalFsOwnerIndexStore::new(
            dir.path(),
        )));
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let service = fp_service(provider.clone(), owners);
        let error = service
            .poll_messages(
                &fp_context_a(),
                &fp_thread_id().to_string(),
                Some(&fp_mint(&fp_message_binding(), "p:0")),
                None,
            )
            .await
            .expect_err("cold continuation rejected");
        assert_eq!(error.code(), "owner_index_incomplete");
        let page = service
            .poll_threads(&fp_context_a(), INSTANCE, None, None)
            .await
            .expect("bootstrap still returns a checkpoint");
        assert_eq!(page.items.len(), 0);
        assert_ne!(page.next_since.len(), 0);
    }

    #[tokio::test]
    async fn tc_17_restart_resumes() {
        let dir = TempDir::new().unwrap();
        let store = fp_seed_store(dir.path(), true);
        let path = dir.path().to_path_buf();
        drop(store);
        let owners = Arc::new(AuthoritativeOwnerIndex::new(LocalFsOwnerIndexStore::new(
            path,
        )));
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let service = fp_service(provider, owners);
        let bootstrap = service
            .poll_messages(&fp_context_a(), &fp_thread_id().to_string(), None, None)
            .await
            .expect("bootstrap after restart");
        let continued = service
            .poll_messages(
                &fp_context_a(),
                &fp_thread_id().to_string(),
                Some(&bootstrap.next_since),
                None,
            )
            .await
            .expect("validation resumes without discovery");
        assert_eq!(continued.items.len(), 0);
    }

    #[tokio::test]
    async fn tc_18_restart_incomplete() {
        let dir = TempDir::new().unwrap();
        let store = fp_seed_store(dir.path(), false);
        drop(store);
        let owners = Arc::new(AuthoritativeOwnerIndex::new(LocalFsOwnerIndexStore::new(
            dir.path().to_path_buf(),
        )));
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let service = fp_service(provider.clone(), owners);
        let error = service
            .poll_messages(&fp_context_a(), &fp_thread_id().to_string(), None, None)
            .await
            .expect_err("incomplete acquisition");
        assert_eq!(error.code(), "owner_index_incomplete");
        provider.counters.assert_zero();
    }

    #[tokio::test]
    async fn tc_19_shared_process_view() {
        let dir = TempDir::new().unwrap();
        let store = fp_seed_store(dir.path(), true);
        let first = Arc::new(AuthoritativeOwnerIndex::new(store.clone()));
        let second = Arc::new(AuthoritativeOwnerIndex::new(store));
        assert_eq!(
            first.validate_owner(&fp_thread_id(), None).unwrap(),
            second.validate_owner(&fp_thread_id(), None).unwrap()
        );
        let observation = TrustedOwnerObservation::new(
            fp_thread_id(),
            ProviderInstanceId::new(INSTANCE).unwrap(),
            1,
            OwnerProvenance::ServerAcquisition,
        );
        let enabled = vec![OwnerInstanceRef::new(INSTANCE, 1)];
        let acquisition = OwnerAcquisition::new(11)
            .with_observation(observation)
            .complete()
            .with_certificate(OwnerCoverageCertificate::new(11, enabled.clone(), enabled));
        first
            .store()
            .apply_acquisition(&acquisition)
            .expect("update");
        assert_eq!(
            second.store().read_snapshot().unwrap().coverage_epoch(),
            Some(11)
        );
        assert_eq!(
            second
                .validate_owner(&fp_thread_id(), None)
                .expect("second view")
                .certificate_epoch,
            11
        );
    }

    #[tokio::test]
    async fn tc_20_ambiguous_owner() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let service = fp_service(
            provider.clone(),
            fp_owners_err(OwnerIndexError::Ambiguous(fp_thread_id().to_string())),
        );
        let error = service
            .poll_messages(&fp_context_a(), &fp_thread_id().to_string(), None, None)
            .await
            .expect_err("ambiguous");
        assert_eq!(error.code(), "owner_ambiguous");
        provider.counters.assert_zero();
    }

    #[tokio::test]
    async fn tc_21_unknown_thread_no_io() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let unknown = Uuid::new_v5(&Uuid::NAMESPACE_OID, b"unknown-thread").to_string();
        let service = fp_service(
            provider.clone(),
            fp_owners_err(OwnerIndexError::ThreadNotFound(unknown.clone())),
        );
        let error = service
            .poll_messages(&fp_context_a(), &unknown, None, None)
            .await
            .expect_err("unknown thread");
        assert_eq!(error.code(), "thread_not_found");
        provider.counters.assert_zero();
    }

    #[tokio::test]
    async fn tc_30_coverage_insufficient() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let owners = fp_owners_err(OwnerIndexError::CoverageInsufficient(
            fp_thread_id().to_string(),
        ));
        let app = fp_app(provider.clone(), owners, fp_policy(), true);
        let (status, body) = fp_http(
            &app,
            Method::GET,
            &format!("/poll/messages/{}", fp_thread_id()),
            Some("Bearer reader-secret-a"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(
            fp_json(&body),
            json!({ "error": "owner_coverage_insufficient" })
        );
        assert_ne!(
            fp_json(&body)["error"],
            json!("owner_ambiguous"),
            "coverage-insufficient is distinct from ambiguous ownership"
        );
        provider.counters.assert_zero();
    }

    #[tokio::test]
    async fn tc_23_static_discovery() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let app = fp_app(provider.clone(), fp_owners_ok(), fp_policy(), true);
        let (status, body) = fp_http(&app, Method::GET, "/providers", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(fp_json(&body).as_array().unwrap().len(), 1);
        provider.counters.assert_zero();
        for operation in ReaderOperation::ALL {
            assert!(fp_context_a().authorize(operation).is_ok());
        }
    }

    // ── error mapping and secrecy ───────────────────────────────────────────

    #[test]
    fn tc_25_error_mapping() {
        use iris_core::{AuthorizationError, CredentialRejection};

        let rows: Vec<(ForwardPollError, u16, &str)> = vec![
            (
                ForwardPollError::Credential(CredentialRejection::Missing),
                401,
                "authorization_required",
            ),
            (
                ForwardPollError::Credential(CredentialRejection::Unknown),
                401,
                "unknown_principal",
            ),
            (
                ForwardPollError::Credential(CredentialRejection::RevokedOrExpired),
                401,
                "credential_revoked",
            ),
            (
                ForwardPollError::Authorization(AuthorizationError::InsufficientScope),
                403,
                "insufficient_scope",
            ),
            (
                ForwardPollError::InvalidCursor,
                400,
                "invalid_forward_cursor",
            ),
            (
                ForwardPollError::CursorUnavailable,
                503,
                "forward_cursor_auth_unavailable",
            ),
            (
                ForwardPollError::Owner(OwnerIndexError::ThreadNotFound("t".into())),
                404,
                "thread_not_found",
            ),
            (
                ForwardPollError::Owner(OwnerIndexError::Ambiguous("t".into())),
                409,
                "owner_ambiguous",
            ),
            (
                ForwardPollError::Owner(OwnerIndexError::CoverageInsufficient("t".into())),
                409,
                "owner_coverage_insufficient",
            ),
            (
                ForwardPollError::Owner(OwnerIndexError::Incomplete("t".into())),
                409,
                "owner_index_incomplete",
            ),
            (
                ForwardPollError::Owner(OwnerIndexError::InstanceRetired("t".into())),
                409,
                "owner_instance_retired",
            ),
            (
                ForwardPollError::EpochChanged,
                409,
                "forward_cursor_epoch_changed",
            ),
            (
                ForwardPollError::Unsupported {
                    provider: "p".into(),
                },
                422,
                "forward_poll_unsupported",
            ),
            (
                ForwardPollError::Provider {
                    provider: "p".into(),
                    source: IrisError::Provider {
                        provider: "p".into(),
                        message: "secret-marker".into(),
                    },
                },
                502,
                "provider_error",
            ),
        ];
        for (error, status, code) in rows {
            assert_eq!(error.http_status(), status, "{code}");
            assert_eq!(error.code(), code);
            assert!(!format!("{error:?}").contains(SECRET_A));
        }
    }

    #[tokio::test]
    async fn tc_25_mcp_failed_tool_result_shape() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let policy = fp_policy();
        let dir = TempDir::new().unwrap();
        let channel = LaunchChannel::create(
            dir.path(),
            SurfaceKind::LocalMcp,
            &fp_context_a(),
            SECRET_A,
            "session-25",
            NOW,
            600,
        )
        .expect("channel");
        let proof = SessionProof::adopt(channel.root(), &policy, NOW, SurfaceKind::LocalMcp)
            .expect("proof");
        let admission = Arc::new(SessionAdmission::new(
            proof,
            policy,
            Arc::new(iris_core::FixedClock::new(NOW)),
        ));
        let server = iris_mcp::McpServer::new(vec![provider.clone()], Arc::new(NullAudit))
            .with_session_admission(admission)
            .with_forward_poll(Arc::new(fp_service(provider.clone(), fp_owners_ok())));
        let response = tools_call(
            &server,
            "poll_threads",
            json!({"provider_instance": INSTANCE, "since": "not-a-cursor"}),
        )
        .await;
        assert_eq!(response["result"]["isError"], true, "{response}");
        assert_eq!(
            response["result"]["content"][0]["text"],
            "{\"error\":\"invalid_forward_cursor\"}"
        );
        assert_eq!(provider.counters.poll_threads.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tc_26_secret_free() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let app = fp_app(provider.clone(), fp_owners_ok(), fp_policy(), true);
        let (status, body) = fp_http(
            &app,
            Method::GET,
            "/poll/threads?provider_instance=mail-primary",
            Some("Bearer reader-secret-a"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let text = String::from_utf8_lossy(&body).to_string();
        assert!(!text.contains(SECRET_A));
        assert!(!text.contains("reader-a"));
        assert!(!text.contains("p:"));
        let (status, body) = fp_http(
            &app,
            Method::GET,
            "/poll/threads?provider_instance=mail-primary",
            Some("Bearer wrong-secret-marker"),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let text = String::from_utf8_lossy(&body).to_string();
        assert!(!text.contains("wrong-secret-marker"));
        assert_eq!(fp_json(&body), json!({"error": "unknown_principal"}));
        assert_eq!(
            provider.counters.total(),
            1,
            "the rejected request adds no provider work"
        );
    }

    // ── page and continuation semantics ─────────────────────────────────────

    #[tokio::test]
    async fn tc_27_empty_page() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let service = fp_service(provider, fp_owners_ok());
        let bootstrap = service
            .poll_threads(&fp_context_a(), INSTANCE, None, None)
            .await
            .expect("bootstrap");
        let empty = service
            .poll_threads(&fp_context_a(), INSTANCE, Some(&bootstrap.next_since), None)
            .await
            .expect("empty page");
        assert_eq!(empty.items.len(), 0);
        assert_eq!(
            empty.next_since, bootstrap.next_since,
            "empty continued page returns the supplied checkpoint unchanged"
        );
    }

    #[tokio::test]
    async fn tc_28_continuation_binding() {
        let provider = PollSpyProvider::new(vec![fp_message(0), fp_message(1)], true);
        let service = fp_service(provider, fp_owners_ok());
        let bootstrap = service
            .poll_threads(&fp_context_a(), INSTANCE, None, None)
            .await
            .expect("bootstrap");
        let error = service
            .poll_threads(&fp_context_b(), INSTANCE, Some(&bootstrap.next_since), None)
            .await
            .expect_err("single-field change rejected");
        assert_eq!(error.code(), "invalid_forward_cursor");
    }

    // ── generated HTTP boundary ─────────────────────────────────────────────

    #[tokio::test]
    async fn tc_31_context_isolation() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let app = fp_app(provider.clone(), fp_owners_ok(), fp_policy(), true);
        let request_a = fp_http(
            &app,
            Method::GET,
            "/poll/threads?provider_instance=mail-primary",
            Some("Bearer reader-secret-a"),
        );
        let request_b = fp_http(
            &app,
            Method::GET,
            "/poll/threads?provider_instance=mail-primary",
            Some("Bearer reader-secret-b"),
        );
        let ((status_a, body_a), (status_b, body_b)) = tokio::join!(request_a, request_b);
        assert_eq!(status_a, StatusCode::OK);
        assert_eq!(status_b, StatusCode::OK);
        let cursor_a = fp_json(&body_a)["next_since"].as_str().unwrap().to_owned();
        let cursor_b = fp_json(&body_b)["next_since"].as_str().unwrap().to_owned();
        assert_ne!(cursor_a, cursor_b);
        let service = fp_service(provider, fp_owners_ok());
        assert!(
            service
                .poll_threads(&fp_context_a(), INSTANCE, Some(&cursor_a), None)
                .await
                .is_ok()
        );
        assert!(
            service
                .poll_threads(&fp_context_b(), INSTANCE, Some(&cursor_b), None)
                .await
                .is_ok()
        );
        assert_eq!(
            service
                .poll_threads(&fp_context_b(), INSTANCE, Some(&cursor_a), None)
                .await
                .expect_err("cross-principal cursor")
                .code(),
            "invalid_forward_cursor"
        );
    }

    #[tokio::test]
    async fn tc_32_context_rejection() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let app = fp_app(provider.clone(), fp_owners_ok(), fp_policy(), false);
        let (status, body) = fp_http(
            &app,
            Method::GET,
            "/poll/threads?provider_instance=mail-primary",
            Some("Bearer reader-secret-a"),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            fp_json(&body),
            json!({"error": "forward_cursor_auth_unavailable"})
        );
        provider.counters.assert_zero();

        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let app = fp_app(provider.clone(), fp_owners_ok(), fp_policy(), true);
        let (status, body) = fp_http(
            &app,
            Method::GET,
            "/poll/messages/not-the-thread?principal_id=reader-b",
            Some("Bearer reader-secret-a"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(fp_json(&body)["error"], "undeclared input");
        provider.counters.assert_zero();
    }

    #[tokio::test]
    async fn tc_33_legacy_parity() {
        let plain = fp_app(
            PollSpyProvider::new(vec![fp_message(0)], true),
            fp_owners_ok(),
            fp_policy(),
            false,
        );
        let enabled = fp_app(
            PollSpyProvider::new(vec![fp_message(0)], true),
            fp_owners_ok(),
            fp_policy(),
            true,
        );
        let (plain_status, plain_body) = fp_http(&plain, Method::GET, "/threads", None).await;
        let (poll_status, poll_body) = fp_http(&enabled, Method::GET, "/threads", None).await;
        assert_eq!(plain_status, StatusCode::OK);
        assert_eq!(poll_status, StatusCode::OK);
        assert_eq!(
            plain_body, poll_body,
            "non-opted-in output is byte-identical"
        );
        let (status, _) = fp_http(
            &enabled,
            Method::GET,
            "/poll/threads?provider_instance=mail-primary",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    // ── acquisition spies ───────────────────────────────────────────────────

    #[tokio::test]
    async fn tc_38_acquisition_spies_denied() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let service = fp_service(
            provider.clone(),
            fp_owners_err(OwnerIndexError::Ambiguous(fp_thread_id().to_string())),
        );
        assert!(
            service
                .poll_messages(&fp_context_a(), &fp_thread_id().to_string(), None, None)
                .await
                .is_err()
        );
        let grantless = PrincipalContext::new(
            principal("reader-a"),
            ReaderGrants::from_operations(&[ReaderOperation::ListThreads]),
            CredentialEpoch::new(5),
        );
        assert!(
            service
                .poll_threads(&grantless, INSTANCE, None, None)
                .await
                .is_err()
        );
        provider.counters.assert_zero();
    }

    #[tokio::test]
    async fn tc_39_acquisition_spies_allowed() {
        let provider = PollSpyProvider::new(vec![fp_message(0), fp_message(1)], true);
        let service = fp_service(provider.clone(), fp_owners_ok());
        let bootstrap = service
            .poll_messages(&fp_context_a(), &fp_thread_id().to_string(), None, None)
            .await
            .expect("allowed poll");
        provider.messages.lock().unwrap().push(fp_message(2));
        let page = service
            .poll_messages(
                &fp_context_a(),
                &fp_thread_id().to_string(),
                Some(&bootstrap.next_since),
                Some(1),
            )
            .await
            .expect("allowed page");
        assert_eq!(page.items.len(), 1);
        assert_eq!(provider.counters.poll_messages.load(Ordering::SeqCst), 2);
        assert_eq!(provider.counters.list_threads.load(Ordering::SeqCst), 0);
        assert_eq!(provider.counters.list_messages.load(Ordering::SeqCst), 0);
        assert_eq!(provider.counters.sends.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn stale_owner_incarnation_is_rejected_before_provider_io() {
        let provider = PollSpyProvider::new(vec![fp_message(0)], true);
        let bootstrap = fp_service(provider.clone(), fp_owners_ok())
            .poll_messages(&fp_context_a(), &fp_thread_id().to_string(), None, None)
            .await
            .expect("bootstrap succeeds");
        let calls_after_bootstrap = provider.counters.poll_messages.load(Ordering::SeqCst);

        // The index still resolves the old incarnation while the configured
        // instance has moved on: the stale authority must fail closed before
        // any provider page read, for a continuation and for a bootstrap.
        let stale_service = ForwardPollService::new(
            vec![provider.clone()],
            Some(fp_owners_ok()),
            Some(fp_cipher()),
            BTreeMap::from([(INSTANCE.to_owned(), 2)]),
        );
        let error = stale_service
            .poll_messages(
                &fp_context_a(),
                &fp_thread_id().to_string(),
                Some(&bootstrap.next_since),
                None,
            )
            .await
            .expect_err("stale incarnation is rejected");
        assert!(matches!(
            error,
            ForwardPollError::Owner(OwnerIndexError::InstanceRetired(_))
        ));
        assert!(
            stale_service
                .poll_messages(&fp_context_a(), &fp_thread_id().to_string(), None, None)
                .await
                .is_err(),
            "a bootstrap is also rejected until a fresh acquisition publishes"
        );
        assert_eq!(
            provider.counters.poll_messages.load(Ordering::SeqCst),
            calls_after_bootstrap,
            "stale authority must be rejected without provider I/O"
        );
    }
}
