//! STA-17, STA-18 and STA-19 for the T9 operator interface (ISSUE-139).
//!
//! The T9 interface is operator-local: `iris token` writes the same durable
//! authority the server reads. These rows therefore prove the negative that the
//! ticket's acceptance names — no HTTP route and no MCP tool can mint, list or
//! revoke — against a real `SqliteTokenAuthority`, and that a revoke written
//! while the server is running takes effect on the very next request while an
//! unrelated token still answers.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode, header},
};
use iris_core::{
    AttachmentStore, AuditEntry, AuditEvent, AuditFilter, AuditLog, AuthorityGeneration, ClientId,
    ClockSkew, Contact, IrisError, Message, MessageProvider, OutboundMessage, PrincipalId,
    ProviderCapability, ProviderMetadata, RecordOutcome, Result as IrisResult, Scope, ScopeSet,
    ScopedTokenAuthority, SourceGrantSet, StoredTokenRecord, Thread, ThreadFilter, TokenGrants,
    TokenId, TokenSubject,
};
use iris_server::{
    AuthModeSetting, AuthSettings, IngestPublicationSettings, ScopedAuthSettings, SseSettings,
    create_app_with_auth_settings,
};
use iris_storage::SqliteTokenAuthority;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

static METADATA: ProviderMetadata = ProviderMetadata {
    id: "spy",
    name: "Spy",
    capabilities: &[ProviderCapability::ListThreads],
};

/// Provider that must never be reached by a token-admin probe.
#[derive(Debug, Default)]
struct SpyProvider {
    list_calls: AtomicUsize,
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
        Ok(Vec::new())
    }

    async fn list_contacts(&self, _limit: Option<u32>) -> IrisResult<Vec<Contact>> {
        Ok(Vec::new())
    }

    async fn send_message(
        &self,
        _thread_id: &str,
        _message: &OutboundMessage,
    ) -> IrisResult<Message> {
        Err(IrisError::UnsupportedCapability {
            provider: METADATA.id.to_owned(),
            capability: "send_message".to_owned(),
        })
    }
}

/// Audit backend that counts writes, so an admin boundary can prove zero.
#[derive(Debug, Default)]
struct CountingAudit {
    writes: AtomicUsize,
}

#[async_trait]
impl AuditLog for CountingAudit {
    async fn record(&self, _event: AuditEvent) -> IrisResult<AuditEntry> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        Err(IrisError::Storage("denied path must not audit".to_owned()))
    }

    async fn record_once(
        &self,
        _provider: &str,
        _source_id: &str,
        _event: AuditEvent,
    ) -> IrisResult<RecordOutcome> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        Err(IrisError::Storage("denied path must not audit".to_owned()))
    }

    async fn query(&self, _filter: &AuditFilter) -> IrisResult<Vec<AuditEntry>> {
        Ok(Vec::new())
    }

    async fn verify_chain(&self) -> IrisResult<bool> {
        Ok(true)
    }
}

struct Fixture {
    app: Router,
    authority: Arc<SqliteTokenAuthority>,
    audit: Arc<CountingAudit>,
    spy: Arc<SpyProvider>,
    _directory: tempfile::TempDir,
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

fn mint(
    authority: &SqliteTokenAuthority,
    token_id: &str,
    secret: &str,
    scopes: &[Scope],
) -> StoredTokenRecord {
    let issued_at_unix = now_unix();
    authority
        .mint(iris_core::MintTokenRequest {
            token_id: TokenId::new(token_id.to_owned()).expect("token id"),
            presented_secret: secret.to_owned(),
            subject: TokenSubject::new(
                PrincipalId::new("P-ADMIN").expect("principal"),
                ClientId::new("C-ADMIN").expect("client"),
            ),
            label: Some(format!("fixture {token_id}")),
            grants: TokenGrants::new(
                ScopeSet::from_scopes(scopes.iter().copied()),
                SourceGrantSet::none(),
            ),
            issued_at_unix,
            expires_at_unix: Some(issued_at_unix + 3_600),
            created_by: PrincipalId::new("ops").expect("issuer"),
            audit_correlation_id: Uuid::nil(),
        })
        .expect("mint the fixture token")
}

fn fixture() -> Fixture {
    let directory = tempfile::tempdir().expect("temp dir");
    let authority = Arc::new(
        SqliteTokenAuthority::open(
            directory.path().join("token-authority.sqlite3"),
            AuthorityGeneration::new(0),
        )
        .expect("open authority"),
    );
    let audit = Arc::new(CountingAudit::default());
    let spy = Arc::new(SpyProvider::default());
    let attachments: Arc<dyn AttachmentStore> = Arc::new(iris_storage::LocalFsStore::new(
        directory.path().join("attachments"),
    ));
    let auth = AuthSettings {
        mode: AuthModeSetting::ScopedTokens,
        scoped: Some(ScopedAuthSettings {
            authority: authority.clone(),
            generation_floor: AuthorityGeneration::new(0),
            clock_skew: ClockSkew::ZERO,
        }),
    };
    let app = create_app_with_auth_settings(
        vec![spy.clone() as Arc<dyn MessageProvider>],
        attachments,
        audit.clone(),
        None,
        [],
        BTreeMap::new(),
        SseSettings::default(),
        None,
        IngestPublicationSettings::default(),
        Vec::new(),
        None,
        auth,
    );
    Fixture {
        app,
        authority,
        audit,
        spy,
        _directory: directory,
    }
}

async fn send(
    app: Router,
    method: Method,
    path: &str,
    bearer: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, String) {
    let mut builder = Request::builder().method(method).uri(path);
    if let Some(bearer) = bearer {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {bearer}"));
    }
    let has_body = body.is_some();
    let body = body.map_or_else(Body::empty, |value| Body::from(value.to_string()));
    if has_body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    let response = app
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

fn metadata() -> Value {
    json!({
        "_meta": {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientCapabilities": {}
        }
    })
}

async fn mcp(
    app: Router,
    method: &str,
    tool: Option<&str>,
    params: Value,
    bearer: Option<&str>,
) -> (StatusCode, String) {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": params
    })
    .to_string();
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2026-07-28")
        .header("Mcp-Method", method);
    if let Some(tool) = tool {
        builder = builder.header("Mcp-Name", tool);
    }
    if let Some(bearer) = bearer {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {bearer}"));
    }
    let response = app
        .oneshot(builder.body(Body::from(body)).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

fn assert_absent_route(status: StatusCode, body: &str, path: &str) {
    assert!(
        status == StatusCode::NOT_FOUND || status == StatusCode::METHOD_NOT_ALLOWED,
        "{path} must not be a token-admin route (status {status}, body {body})"
    );
}

fn record_count(fixture: &Fixture) -> usize {
    fixture
        .authority
        .list_records()
        .expect("list the authority")
        .len()
}

/// STA-17: an HTTP caller cannot mint, and no MCP tool mints either.
#[tokio::test]
async fn sta_17_unauthorized_mint() {
    let fixture = fixture();
    let consumer = "consumer-read-only";
    mint(&fixture.authority, "TA-1", consumer, &[Scope::MessagesRead]);
    let baseline_generation = fixture
        .authority
        .authority_generation()
        .expect("generation");
    let baseline_records = record_count(&fixture);
    let mint_body = Some(json!({
        "principal_id": "P-EVIL",
        "client_id": "C-EVIL",
        "scopes": ["iris.messages.read"],
    }));

    for path in ["/v1/tokens", "/tokens", "/v1/admin/tokens"] {
        let (status, body) = send(
            fixture.app.clone(),
            Method::POST,
            path,
            Some(consumer),
            mint_body.clone(),
        )
        .await;
        assert_absent_route(status, &body, path);
    }
    // An unauthenticated mint attempt is refused before routing.
    let (status, body) = send(fixture.app.clone(), Method::POST, "/v1/tokens", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");

    // MCP: no token-admin tool exists, and calling one by name is refused.
    let (status, body) = mcp(
        fixture.app.clone(),
        "tools/list",
        None,
        metadata(),
        Some(consumer),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    for forbidden in [
        "mint_service_token",
        "list_service_tokens",
        "revoke_service_token",
    ] {
        assert!(
            !body.contains(forbidden),
            "tools/list must not advertise {forbidden}: {body}"
        );
    }
    let mut params = metadata();
    params["name"] = json!("mint_service_token");
    params["arguments"] = json!({ "principal_id": "P-EVIL", "client_id": "C-EVIL" });
    let (status, body) = mcp(
        fixture.app.clone(),
        "tools/call",
        Some("mint_service_token"),
        params,
        Some(consumer),
    )
    .await;
    assert!(
        !status.is_success(),
        "an unknown admin tool must not succeed: {status} {body}"
    );

    // Nothing was written to the authority: the generation and the records are
    // exactly as they were. The single audit write is the composed gate's
    // content-free `authorization_denied` record for the unauthenticated probe
    // (IRIS-142), not an admin effect.
    assert_eq!(
        fixture
            .authority
            .authority_generation()
            .expect("generation"),
        baseline_generation,
        "a refused mint must not advance the authority generation"
    );
    assert_eq!(record_count(&fixture), baseline_records);
    assert_eq!(fixture.audit.writes.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.spy.list_calls.load(Ordering::SeqCst), 0);
}

/// STA-18: a consumer cannot revoke another consumer's token.
#[tokio::test]
async fn sta_18_unauthorized_revoke() {
    let fixture = fixture();
    let consumer = "consumer-read-only";
    let victim = "victim-read-only";
    mint(&fixture.authority, "TA-1", consumer, &[Scope::MessagesRead]);
    mint(&fixture.authority, "TA-2", victim, &[Scope::MessagesRead]);
    let baseline_generation = fixture
        .authority
        .authority_generation()
        .expect("generation");

    for path in [
        "/v1/tokens/TA-2",
        "/v1/tokens/TA-2/revoke",
        "/tokens/TA-2",
        "/v1/admin/tokens/TA-2",
    ] {
        let (status, body) = send(
            fixture.app.clone(),
            Method::DELETE,
            path,
            Some(consumer),
            None,
        )
        .await;
        assert_absent_route(status, &body, path);
        // The GET form is just as absent.
        let (status, body) =
            send(fixture.app.clone(), Method::GET, path, Some(consumer), None).await;
        assert_absent_route(status, &body, path);
    }

    // An MCP revoke tool does not exist.
    let mut params = metadata();
    params["name"] = json!("revoke_service_token");
    params["arguments"] = json!({ "token_id": "TA-2" });
    let (status, body) = mcp(
        fixture.app.clone(),
        "tools/call",
        Some("revoke_service_token"),
        params,
        Some(consumer),
    )
    .await;
    assert!(!status.is_success(), "body: {body}");

    // The victim token is untouched and still authorized.
    let (status, body) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some(victim),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(
        fixture
            .authority
            .authority_generation()
            .expect("generation"),
        baseline_generation,
        "a refused revoke must not advance the authority generation"
    );
    let victim_record = fixture
        .authority
        .find(&TokenId::new("TA-2").expect("id"))
        .expect("find")
        .expect("record");
    assert!(!victim_record.is_revoked());
    assert_eq!(fixture.audit.writes.load(Ordering::SeqCst), 0);
}

/// STA-19: an administrator revoke takes effect on the next request while an
/// unrelated token still answers.
#[tokio::test]
async fn sta_19_revoke_effective() {
    let fixture = fixture();
    let revoked_secret = "revoke-me";
    let surviving_secret = "keep-me";
    mint(
        &fixture.authority,
        "TA-1",
        revoked_secret,
        &[Scope::MessagesRead],
    );
    mint(
        &fixture.authority,
        "TA-2",
        surviving_secret,
        &[Scope::MessagesRead],
    );

    let (status, body) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some(revoked_secret),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let (status, body) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some(surviving_secret),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    // The administrator's operator-local write is the same durable authority the
    // running server reads on every request, so no restart or cache expiry is
    // part of the bound.
    fixture
        .authority
        .revoke_token(&TokenId::new("TA-1").expect("id"), now_unix())
        .expect("admin revoke");

    let (status, body) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some(revoked_secret),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");
    assert_eq!(
        serde_json::from_str::<Value>(&body).expect("json")["error"],
        "invalid_token"
    );
    let (status, body) = send(
        fixture.app,
        Method::GET,
        "/threads",
        Some(surviving_secret),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    // Denials and admits perform no admin effect: the authority records are the
    // only durable state, and the single audit write is the composed gate's
    // content-free `authorization_denied` record for the revoked-token probe
    // (IRIS-142), not an admin write.
    assert_eq!(fixture.audit.writes.load(Ordering::SeqCst), 1);
    let records = fixture.authority.list_records().expect("listing");
    assert_eq!(records.len(), 2, "the revoke changed state, not membership");
    assert_eq!(
        records.iter().filter(|record| record.is_revoked()).count(),
        1,
        "exactly the administrator-revoked token is revoked"
    );
}

#[tokio::test]
async fn the_authority_path_is_the_only_shared_state() {
    // Two independent handles on the same file, as the CLI process and the server
    // process would be: a write through one is visible through the other.
    let directory = tempfile::tempdir().expect("temp dir");
    let path = directory.path().join("token-authority.sqlite3");
    let cli = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("open one");
    let server = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("open two");
    mint(&cli, "TA-SHARED", "shared-secret", &[Scope::MessagesRead]);
    assert_eq!(server.list_records().expect("listing").len(), 1);
    let listed = server.list_records().expect("listing");
    assert_eq!(listed[0].token_id.as_str(), "TA-SHARED");
    assert!(matches!(listed[0].source_grants, SourceGrantSet::None));
}
