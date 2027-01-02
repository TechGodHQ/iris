//! HTTP boundary for the composed scoped-token authorization gate (IRIS-138).
//!
//! Matrix rows covered: STA-01 through STA-04, STA-06 through STA-10, STA-15,
//! STA-21, STA-26, STA-27 and STA-29 of
//! `openspec/changes/add-scoped-token-authentication/design.md`, plus the same
//! read/send checks over the MCP Streamable HTTP mount.
//!
//! Every denial asserts zero provider, send and store effects: the provider spy
//! is the only effect source a denied request could reach, and the ingest checks
//! prove the credential is authenticated before the body is parsed.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use axum::{
    Router,
    body::Body,
    http::{HeaderMap, Method, Request, StatusCode, header},
};
use iris_core::{
    AttachmentContent, AttachmentRef, AttachmentStore, AuditEntry, AuditFilter, AuditLog,
    AuthorityGeneration, ClientId, ClockSkew, Contact, IrisError, Message, MessageProvider,
    MintTokenRequest, OutboundMessage, PrincipalId, PrincipalRevocation, ProviderCapability,
    ProviderMetadata, RecordOutcome, Result as IrisResult, Scope, ScopeSet, ScopedTokenAuthority,
    SourceGrantSet, SourceId, StoredTokenRecord, Thread, ThreadFilter, TokenAuthorityError,
    TokenDigest, TokenGrants, TokenId, TokenState,
};
use iris_server::{
    AuthModeSetting, AuthSettings, IngestPublicationSettings, ScopedAuthSettings, SseSettings,
    create_app_with_auth_settings,
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;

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

/// Counts the provider work a denied request must never reach.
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

/// Audit backend that absorbs denial entries without touching disk.
#[derive(Debug)]
struct NullAudit;

#[async_trait]
impl AuditLog for NullAudit {
    async fn record(&self, event: iris_core::AuditEvent) -> IrisResult<AuditEntry> {
        Ok(AuditEntry {
            id: uuid::Uuid::new_v4(),
            event,
            prev_hash: None,
            self_hash: String::new(),
        })
    }

    async fn query(&self, _filter: &AuditFilter) -> IrisResult<Vec<AuditEntry>> {
        Ok(Vec::new())
    }

    async fn verify_chain(&self) -> IrisResult<bool> {
        Ok(true)
    }

    async fn record_once(
        &self,
        provider: &str,
        source_id: &str,
        mut event: iris_core::AuditEvent,
    ) -> IrisResult<RecordOutcome> {
        provider.clone_into(&mut event.provider);
        event.source_id = Some(source_id.to_owned());
        Ok(RecordOutcome::Inserted)
    }
}

/// In-memory durable authority with a switchable outage.
#[derive(Debug, Default)]
struct TestAuthority {
    records: Mutex<Vec<StoredTokenRecord>>,
    unavailable: AtomicBool,
    reads: AtomicUsize,
}

impl TestAuthority {
    fn with_records(records: Vec<StoredTokenRecord>) -> Arc<Self> {
        Arc::new(Self {
            records: Mutex::new(records),
            ..Self::default()
        })
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    fn set_unavailable(&self, unavailable: bool) {
        self.unavailable.store(unavailable, Ordering::SeqCst);
    }

    fn revoke(&self, token_id: &TokenId) {
        let mut records = self.records.lock().expect("authority records");
        for record in &mut *records {
            if record.token_id == *token_id {
                record.state = TokenState::Revoked;
                record.revoked_at_unix = Some(now_unix());
            }
        }
    }
}

impl ScopedTokenAuthority for TestAuthority {
    fn mint(&self, _request: MintTokenRequest) -> Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("authorization-boundary tests do not mint")
    }

    fn update_grants(
        &self,
        _token_id: &TokenId,
        _grants: TokenGrants,
    ) -> Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("authorization-boundary tests do not change grants")
    }

    fn revoke_token(
        &self,
        _token_id: &TokenId,
        _revoked_at_unix: u64,
    ) -> Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("authorization-boundary tests revoke through the fixture")
    }

    fn revoke_principal(
        &self,
        _principal_id: &PrincipalId,
        _revoked_at_unix: u64,
    ) -> Result<PrincipalRevocation, TokenAuthorityError> {
        unimplemented!("authorization-boundary tests do not revoke principals")
    }

    fn find_by_digest(
        &self,
        digest: TokenDigest,
    ) -> Result<Option<StoredTokenRecord>, TokenAuthorityError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(TokenAuthorityError::Unavailable {
                reason: "synthetic authority outage".to_owned(),
            });
        }
        Ok(self
            .records
            .lock()
            .expect("authority records")
            .iter()
            .find(|record| record.digest.ct_eq(digest))
            .cloned())
    }

    fn find(&self, token_id: &TokenId) -> Result<Option<StoredTokenRecord>, TokenAuthorityError> {
        Ok(self
            .records
            .lock()
            .expect("authority records")
            .iter()
            .find(|record| record.token_id == *token_id)
            .cloned())
    }

    fn list_records(&self) -> Result<Vec<StoredTokenRecord>, TokenAuthorityError> {
        Ok(self.records.lock().expect("authority records").clone())
    }

    fn authority_generation(&self) -> Result<AuthorityGeneration, TokenAuthorityError> {
        Ok(AuthorityGeneration::new(1))
    }
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after the epoch")
        .as_secs()
}

fn record(
    token_id: &str,
    secret: &str,
    scopes: &[Scope],
    revoked: bool,
    expires_in_seconds: i64,
) -> StoredTokenRecord {
    let now = now_unix();
    let issued = now.saturating_sub(100);
    let expires = if expires_in_seconds >= 0 {
        now.saturating_add(expires_in_seconds.unsigned_abs())
    } else {
        now.saturating_sub(expires_in_seconds.unsigned_abs())
    };
    StoredTokenRecord {
        token_id: TokenId::new(token_id).expect("token id"),
        digest: TokenDigest::of_secret(secret),
        principal_id: PrincipalId::new("P-A").expect("principal"),
        client_id: ClientId::new("C-A").expect("client"),
        label: None,
        scopes: ScopeSet::from_scopes(scopes.iter().copied()),
        source_grants: SourceGrantSet::all(),
        issued_at_unix: issued,
        expires_at_unix: expires,
        revoked_at_unix: revoked.then_some(now),
        state: if revoked {
            TokenState::Revoked
        } else {
            TokenState::Active
        },
        authority_generation: AuthorityGeneration::new(1),
        created_by: PrincipalId::new("OPS").expect("operator"),
        audit_correlation_id: uuid::Uuid::nil(),
    }
}

struct Fixture {
    app: Router,
    spy: Arc<SpyProvider>,
    authority: Arc<TestAuthority>,
    attachments: Arc<CountingStore>,
    _tmp: TempDir,
}

/// Attachment store wrapper that counts `get` calls, so a denial can prove the
/// handler never reached storage.
#[derive(Debug)]
struct CountingStore {
    inner: iris_storage::LocalFsStore,
    reads: AtomicUsize,
}

impl CountingStore {
    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl AttachmentStore for CountingStore {
    async fn store(&self, content: AttachmentContent) -> IrisResult<AttachmentRef> {
        self.inner.store(content).await
    }

    async fn get(&self, id: &uuid::Uuid) -> IrisResult<AttachmentContent> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.get(id).await
    }

    async fn delete(&self, id: &uuid::Uuid) -> IrisResult<()> {
        self.inner.delete(id).await
    }
}

fn fixture(
    mode: AuthModeSetting,
    api_token: Option<&str>,
    authority: Arc<TestAuthority>,
) -> Fixture {
    let tmp = tempfile::tempdir().expect("tempdir");
    let spy = Arc::new(SpyProvider::default());
    let attachments = Arc::new(CountingStore {
        inner: iris_storage::LocalFsStore::new(tmp.path()),
        reads: AtomicUsize::new(0),
    });
    let auth = AuthSettings {
        mode,
        scoped: Some(ScopedAuthSettings {
            authority: authority.clone(),
            generation_floor: AuthorityGeneration::new(0),
            clock_skew: ClockSkew::ZERO,
        }),
    };
    let app = create_app_with_auth_settings(
        vec![spy.clone() as Arc<dyn MessageProvider>],
        attachments.clone(),
        Arc::new(NullAudit),
        None,
        [],
        BTreeMap::new(),
        SseSettings::default(),
        api_token.map(str::to_owned),
        IngestPublicationSettings::default(),
        Vec::new(),
        None,
        auth,
    );
    Fixture {
        app,
        spy,
        authority,
        attachments,
        _tmp: tmp,
    }
}

async fn send(
    app: Router,
    method: Method,
    path: &str,
    bearer: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, String, HeaderMap) {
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
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    (
        status,
        String::from_utf8_lossy(&bytes).into_owned(),
        headers,
    )
}

async fn send_with_duplicate_authorization(
    app: Router,
    path: &str,
    values: &[&str],
) -> (StatusCode, String) {
    let mut builder = Request::builder().method(Method::GET).uri(path);
    for value in values {
        builder = builder.header(header::AUTHORIZATION, *value);
    }
    let response = app
        .oneshot(builder.body(Body::empty()).expect("request"))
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

fn assert_error(body: &str, code: &str) {
    let value: Value = serde_json::from_str(body).expect("JSON error body");
    assert_eq!(value["error"], code, "body: {body}");
}

#[tokio::test]
async fn sta_01_valid_service_principal_reads() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::MessagesRead],
        false,
        3_600,
    )]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);
    let (status, body, _) =
        send(fixture.app, Method::GET, "/threads", Some("secret-a"), None).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(fixture.spy.list_calls(), 1);
    assert!(fixture.authority.reads() >= 1);
}

#[tokio::test]
async fn sta_02_missing_credential_is_401_with_zero_effects() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::MessagesRead],
        false,
        3_600,
    )]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);
    let (status, body, _) = send(fixture.app, Method::GET, "/threads", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_error(&body, "invalid_token");
    assert_eq!(fixture.spy.list_calls(), 0);
}

#[tokio::test]
async fn sta_03_bad_or_duplicate_scheme_is_401_with_zero_effects() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::MessagesRead],
        false,
        3_600,
    )]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);

    let (status, body, _) =
        send(fixture.app.clone(), Method::GET, "/threads", Some(""), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_error(&body, "invalid_token");

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "positive control: {body}");

    let (status, body) = send_with_duplicate_authorization(
        fixture.app,
        "/threads",
        &["Bearer secret-a", "Bearer secret-a"],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_error(&body, "invalid_token");
    assert_eq!(fixture.spy.list_calls(), 1, "only the positive control ran");
}

#[tokio::test]
async fn sta_04_expired_token_is_401_with_zero_effects() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::MessagesRead],
        false,
        -10,
    )]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);
    let (status, body, _) =
        send(fixture.app, Method::GET, "/threads", Some("secret-a"), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_error(&body, "invalid_token");
    assert_eq!(fixture.spy.list_calls(), 0);
}

#[tokio::test]
async fn sta_06_revoked_token_is_401_and_other_tokens_still_work() {
    let authority = TestAuthority::with_records(vec![
        record("TA-1", "secret-a", &[Scope::MessagesRead], true, 3_600),
        record("TA-2", "secret-b", &[Scope::MessagesRead], false, 3_600),
    ]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_error(&body, "invalid_token");
    let (status, body, _) =
        send(fixture.app, Method::GET, "/threads", Some("secret-b"), None).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(fixture.spy.list_calls(), 1);
}

#[tokio::test]
async fn sta_07_revocation_between_requests_is_denied_at_admission() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::MessagesRead],
        false,
        3_600,
    )]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);
    let (status, _, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(fixture.spy.list_calls(), 1);

    fixture
        .authority
        .revoke(&TokenId::new("TA-1").expect("token id"));
    let (status, body, _) =
        send(fixture.app, Method::GET, "/threads", Some("secret-a"), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_error(&body, "invalid_token");
    assert_eq!(fixture.spy.list_calls(), 1, "no second provider call");
}

#[tokio::test]
async fn sta_08_no_positive_cache_reads_authority_every_request() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::MessagesRead],
        false,
        3_600,
    )]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);
    let (status, _, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let reads_after_first = fixture.authority.reads();
    fixture
        .authority
        .revoke(&TokenId::new("TA-1").expect("token id"));
    let (status, body, _) =
        send(fixture.app, Method::GET, "/threads", Some("secret-a"), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_error(&body, "invalid_token");
    assert_eq!(
        fixture.authority.reads(),
        reads_after_first + 1,
        "the second request re-read the authority"
    );
}

#[tokio::test]
async fn sta_10_send_scope_denied_with_zero_send_effects() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::MessagesRead],
        false,
        3_600,
    )]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);
    let (status, body, headers) = send(
        fixture.app,
        Method::POST,
        "/messages/TH-A",
        Some("secret-a"),
        Some(json!({ "body": "synthetic" })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_error(&body, "insufficient_scope");
    assert_eq!(fixture.spy.send_calls(), 0);
    assert!(
        headers
            .get(header::WWW_AUTHENTICATE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.contains("scope=\"iris.messages.send\""))
    );
}

#[tokio::test]
async fn sta_15_no_global_token_ingest_exemption() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::StatusRead],
        false,
        3_600,
    )]);
    let fixture = fixture(
        AuthModeSetting::ScopedTokens,
        Some("deployment-static"),
        authority,
    );

    // The static bearer is refused in scoped-only mode, and the refusal happens
    // before the ingest body is parsed: malformed JSON still yields 401, not 400.
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::POST,
        "/ingest",
        Some("deployment-static"),
        Some(json!({ "not": "a batch" })),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_error(&body, "invalid_token");

    // A scoped token without the ingest scope is denied before the body too.
    let (status, body, _) = send(
        fixture.app,
        Method::POST,
        "/ingest",
        Some("secret-a"),
        Some(json!({ "not": "a batch" })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_error(&body, "insufficient_scope");
    assert_eq!(fixture.spy.list_calls(), 0);
}

#[tokio::test]
async fn sta_21_unavailable_authority_is_503_with_no_fallback() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::MessagesRead],
        false,
        3_600,
    )]);
    authority.set_unavailable(true);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);
    let (status, body, headers) =
        send(fixture.app, Method::GET, "/threads", Some("secret-a"), None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_error(&body, "authorization_authority_unavailable");
    assert_eq!(
        headers
            .get(header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()),
        Some("30")
    );
    assert_eq!(fixture.spy.list_calls(), 0);
}

async fn get_threads(fixture: &Fixture, bearer: &str) -> (StatusCode, String) {
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some(bearer),
        None,
    )
    .await;
    (status, body)
}

#[tokio::test]
async fn sta_26_modes_and_rollback() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::MessagesRead],
        false,
        3_600,
    )]);

    let static_mode = fixture(
        AuthModeSetting::StaticBearer,
        Some("deployment-static"),
        authority.clone(),
    );
    assert_eq!(
        get_threads(&static_mode, "deployment-static").await.0,
        StatusCode::OK
    );
    assert_eq!(
        get_threads(&static_mode, "secret-a").await.0,
        StatusCode::UNAUTHORIZED,
        "static mode ignores scoped tokens"
    );
    assert_eq!(
        static_mode.authority.reads(),
        0,
        "static mode never reads the store"
    );

    let dual = fixture(
        AuthModeSetting::StaticBearerPlusScoped,
        Some("deployment-static"),
        authority.clone(),
    );
    assert_eq!(
        get_threads(&dual, "deployment-static").await.0,
        StatusCode::OK
    );
    assert_eq!(get_threads(&dual, "secret-a").await.0, StatusCode::OK);

    let scoped = fixture(
        AuthModeSetting::ScopedTokens,
        Some("deployment-static"),
        authority.clone(),
    );
    let (status, body) = get_threads(&scoped, "deployment-static").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_error(&body, "invalid_token");
    assert_eq!(get_threads(&scoped, "secret-a").await.0, StatusCode::OK);

    // Rollback restores the configured static behavior without deleting records.
    let rolled_back = fixture(
        AuthModeSetting::StaticBearer,
        Some("deployment-static"),
        authority.clone(),
    );
    assert_eq!(
        get_threads(&rolled_back, "deployment-static").await.0,
        StatusCode::OK
    );
    assert_eq!(
        authority
            .find(&TokenId::new("TA-1").expect("token id"))
            .expect("find")
            .expect("record retained")
            .state,
        TokenState::Active,
        "rollback deletes nothing"
    );
}

#[tokio::test]
async fn sta_27_no_retained_to_legacy_downgrade() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::StatusRead],
        false,
        3_600,
    )]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);
    let (status, body, _) = send(
        fixture.app,
        Method::GET,
        "/v2/threads",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_error(&body, "insufficient_scope");
    assert_eq!(fixture.spy.list_calls(), 0);
}

#[tokio::test]
async fn sta_29_caller_supplied_principal_is_ignored() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::MessagesRead],
        false,
        3_600,
    )]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);

    let mut builder = Request::builder()
        .method(Method::GET)
        .uri("/threads?principal_id=P-B&scope=iris.admin")
        .header("X-Iris-Principal", "P-B");
    let response = fixture
        .app
        .clone()
        .oneshot(builder.body(Body::empty()).expect("request"))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    builder = Request::builder()
        .method(Method::POST)
        .uri("/messages/TH-A")
        .header(header::AUTHORIZATION, "Bearer secret-a")
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Iris-Principal", "P-B");
    let response = fixture
        .app
        .oneshot(
            builder
                .body(Body::from(
                    json!({ "body": "x", "principal_id": "P-B", "scope": "iris.admin" })
                        .to_string(),
                ))
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(fixture.spy.send_calls(), 0);
}

#[tokio::test]
async fn health_is_the_only_open_route() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-1",
        "secret-a",
        &[Scope::StatusRead],
        false,
        3_600,
    )]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);

    let (status, _, _) = send(fixture.app.clone(), Method::GET, "/health", None, None).await;
    assert_eq!(status, StatusCode::OK);
    for path in ["/status", "/contract", "/threads"] {
        let (status, body, _) = send(fixture.app.clone(), Method::GET, path, None, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "path {path}: {body}");
    }

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/status",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/contract",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let (status, body, _) =
        send(fixture.app, Method::GET, "/threads", Some("secret-a"), None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
}

#[tokio::test]
async fn mcp_tools_require_the_same_scope_as_http() {
    let authority = TestAuthority::with_records(vec![
        record("TA-1", "secret-a", &[Scope::MessagesRead], false, 3_600),
        record("TA-2", "secret-b", &[Scope::MessagesSend], false, 3_600),
    ]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);

    // Protocol discovery requires authentication but no operation scope.
    let (status, body) = mcp(
        fixture.app.clone(),
        "server/discover",
        None,
        metadata(),
        Some("secret-b"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    // A read key can list threads but cannot send.
    let mut params = metadata();
    params["name"] = json!("list_threads");
    params["arguments"] = json!({});
    let (status, body) = mcp(
        fixture.app.clone(),
        "tools/call",
        Some("list_threads"),
        params,
        Some("secret-a"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(fixture.spy.list_calls(), 1);

    let mut params = metadata();
    params["name"] = json!("send_message");
    params["arguments"] = json!({ "thread_id": "TH-A", "body": "synthetic" });
    let (status, body) = mcp(
        fixture.app.clone(),
        "tools/call",
        Some("send_message"),
        params,
        Some("secret-a"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
    assert_error(&body, "insufficient_scope");
    assert_eq!(fixture.spy.send_calls(), 0);

    // A send key cannot list threads.
    let mut params = metadata();
    params["name"] = json!("list_threads");
    params["arguments"] = json!({});
    let (status, body) = mcp(
        fixture.app,
        "tools/call",
        Some("list_threads"),
        params,
        Some("secret-b"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
    assert_error(&body, "insufficient_scope");
    assert_eq!(fixture.spy.list_calls(), 1, "no second list call");
}

/// The handwritten `/v1/attachments/{id}/content` route is bound by the same
/// gate: a key without `iris.attachments.read` is refused before the handler
/// touches storage, and a key with it receives the stored bytes.
#[tokio::test]
async fn attachment_content_requires_the_attachments_scope() {
    let authority = TestAuthority::with_records(vec![
        record("TA-1", "secret-a", &[Scope::MessagesRead], false, 3_600),
        record("TA-2", "secret-b", &[Scope::AttachmentsRead], false, 3_600),
    ]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority);
    let bytes = b"synthetic attachment bytes".to_vec();
    let stored = fixture
        .attachments
        .store(AttachmentContent {
            mime_type: "text/plain".to_owned(),
            filename: Some("synthetic.txt".to_owned()),
            bytes: bytes.clone(),
        })
        .await
        .expect("store attachment");
    let path = format!("/v1/attachments/{}/content", stored.id);

    // No credential: the route is not open.
    let (status, body, _) = send(fixture.app.clone(), Method::GET, &path, None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");
    assert_eq!(
        fixture.attachments.reads(),
        0,
        "an unauthenticated request must not read the attachment store"
    );

    // A key without iris.attachments.read is refused before any store read.
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        &path,
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
    assert_error(&body, "insufficient_scope");
    assert_eq!(
        fixture.attachments.reads(),
        0,
        "a denied request must not read the attachment store"
    );

    // HEAD is the same route under the same scope.
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::HEAD,
        &path,
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
    assert_eq!(
        fixture.attachments.reads(),
        0,
        "a denied HEAD must not read the attachment store"
    );

    // A key holding iris.attachments.read gets the stored bytes.
    let (status, body, headers) = send(
        fixture.app.clone(),
        Method::GET,
        &path,
        Some("secret-b"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body.as_bytes(), bytes.as_slice());
    assert_eq!(
        headers
            .get(header::CONTENT_TYPE)
            .expect("content type")
            .to_str()
            .expect("ascii"),
        "text/plain"
    );
    assert_eq!(fixture.attachments.reads(), 1, "one admitted read");
}

/// STA-09 also needs a scoped source-grant read: with an explicit grant, only
/// the granted instance is queried and only its records are returned.
#[derive(Debug)]
struct GrantProvider {
    instance: &'static str,
    thread: Thread,
    list_calls: AtomicUsize,
}

impl GrantProvider {
    fn list_calls(&self) -> usize {
        self.list_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl MessageProvider for GrantProvider {
    fn metadata(&self) -> &ProviderMetadata {
        &METADATA
    }

    fn id(&self) -> &str {
        self.instance
    }

    async fn list_threads(
        &self,
        _limit: Option<u32>,
        _filter: &ThreadFilter,
    ) -> IrisResult<Vec<Thread>> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![self.thread.clone()])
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
        Err(IrisError::UnsupportedCapability {
            provider: self.instance.to_owned(),
            capability: "send_message".to_owned(),
        })
    }
}

fn grant_record(
    token_id: &str,
    secret: &str,
    scopes: &[Scope],
    instances: &[&str],
) -> StoredTokenRecord {
    let mut record = record(token_id, secret, scopes, false, 3_600);
    record.source_grants = SourceGrantSet::explicit(
        instances
            .iter()
            .map(|instance| SourceId::new(*instance).expect("instance id")),
    );
    record
}

fn grant_thread(instance: &str, id: u128) -> Thread {
    Thread {
        id: uuid::Uuid::from_u128(id),
        source: "email".to_owned(),
        provider_instance: Some(instance.to_owned()),
        source_id: format!("{instance}-thread"),
        title: Some(instance.to_owned()),
        participants: Vec::new(),
        last_message_at: chrono::Utc::now(),
        unread_count: None,
        metadata: json!({}),
    }
}

#[tokio::test]
async fn sta_09_consumer_scoped_read() {
    let authority = TestAuthority::with_records(vec![grant_record(
        "TA-A",
        "secret-a",
        &[Scope::MessagesRead],
        &["alpha.primary"],
    )]);
    let tmp = tempfile::tempdir().expect("tempdir");
    let alpha = Arc::new(GrantProvider {
        instance: "alpha.primary",
        thread: grant_thread("alpha.primary", 0xA1),
        list_calls: AtomicUsize::new(0),
    });
    let ops = Arc::new(GrantProvider {
        instance: "email.ops",
        thread: grant_thread("email.ops", 0xB1),
        list_calls: AtomicUsize::new(0),
    });
    let auth = AuthSettings {
        mode: AuthModeSetting::ScopedTokens,
        scoped: Some(ScopedAuthSettings {
            authority: authority.clone(),
            generation_floor: AuthorityGeneration::new(0),
            clock_skew: ClockSkew::ZERO,
        }),
    };
    let app = create_app_with_auth_settings(
        vec![
            alpha.clone() as Arc<dyn MessageProvider>,
            ops.clone() as Arc<dyn MessageProvider>,
        ],
        Arc::new(CountingStore {
            inner: iris_storage::LocalFsStore::new(tmp.path()),
            reads: AtomicUsize::new(0),
        }),
        Arc::new(NullAudit),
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

    let (status, body, _) = send(app, Method::GET, "/threads", Some("secret-a"), None).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(body.contains("alpha.primary"), "body: {body}");
    assert!(
        !body.contains("email.ops"),
        "ungranted source absent: {body}"
    );
    assert_eq!(alpha.list_calls(), 1);
    assert_eq!(ops.list_calls(), 0, "ungranted instance never queried");
}
