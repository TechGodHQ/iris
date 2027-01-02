//! HTTP boundary for the composed scoped-token `/ingest` surface (IRIS-141).
//!
//! Matrix rows covered: STA-14 (a scoped token with `iris.ingest.write` and the
//! exact source grant admits one batch exactly once), STA-15 (no global/static
//! token or missing source grant is exempt) and STA-16 (unregistered and
//! mismatched sources are denied before the store, without revealing another
//! source's registration).
//!
//! The same rows are proved over the MCP Streamable HTTP mount (`/mcp`
//! `tools/call ingest_batch`), because that mount is an alternate ingest
//! surface: the positive case uses one key on both surfaces, and the denial
//! cases prove the identical `resource_not_granted`/`ingest_requires_scoped_token`
//! answers with zero store writes.
//!
//! Every denial proves the credential is checked before the body is parsed and
//! that zero store writes or provider calls occurred: the exact same batch is
//! still applicable to the durable store afterwards, and the provider spy
//! counters stay at zero. All fixtures are synthetic; no real credential,
//! message, provider or network is used.

use std::{
    sync::{
        Arc, Mutex,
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
use chrono::{TimeZone, Utc};
use iris_core::{
    AttachmentContent, AttachmentRef, AttachmentStore, AuditEntry, AuditEvent, AuditFilter,
    AuditLog, AuthorityGeneration, ClientId, ClockSkew, Contact, IngestBatch, IngestMutation,
    IngestOutcome, IngestScope, IngestScopeRegistration, IngestScopeRegistry, IngestStore,
    IrisError, Message, MessageProvider, MintTokenRequest, OutboundMessage, PrincipalId,
    PrincipalRevocation, ProviderCapability, ProviderMetadata, RecordOutcome, Result as IrisResult,
    Scope, ScopeSet, ScopedTokenAuthority, SourceGrantSet, SourceId, StoredTokenRecord, Thread,
    ThreadFilter, TokenAuthorityError, TokenDigest, TokenGrants, TokenId, TokenState,
    ingested_thread,
};
use iris_server::{
    AuthModeSetting, AuthSettings, IngestPublicationSettings, ScopedAuthSettings, SseSettings,
    create_app_with_auth_settings,
};
use iris_storage::LocalFsIngestStore;
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;
use uuid::Uuid;

const SOURCE: &str = "alpha";
const OTHER_SOURCE: &str = "beta";
const INSTALLATION: &str = "install-ingest";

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

/// Counts the provider work an ingest request must never cause.
#[derive(Debug, Default)]
struct SpyProvider {
    calls: AtomicUsize,
}

impl SpyProvider {
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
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
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Vec::new())
    }

    async fn list_messages(
        &self,
        _thread_id: &str,
        _before: Option<chrono::DateTime<chrono::Utc>>,
        _limit: Option<u32>,
    ) -> IrisResult<Vec<Message>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Vec::new())
    }

    async fn list_contacts(&self, _limit: Option<u32>) -> IrisResult<Vec<Contact>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Vec::new())
    }

    async fn send_message(
        &self,
        _thread_id: &str,
        _message: &OutboundMessage,
    ) -> IrisResult<Message> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(IrisError::UnsupportedCapability {
            provider: METADATA.id.to_owned(),
            capability: "send_message".to_owned(),
        })
    }
}

/// Audit backend that absorbs denial entries without touching disk; the
/// positive ingest path records nothing because a content-free batch carries
/// no audit event.
#[derive(Debug)]
struct NullAudit;

#[async_trait]
impl AuditLog for NullAudit {
    async fn record(&self, event: AuditEvent) -> IrisResult<AuditEntry> {
        Ok(AuditEntry {
            id: Uuid::new_v4(),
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
        _provider: &str,
        _source_id: &str,
        _event: AuditEvent,
    ) -> IrisResult<RecordOutcome> {
        Ok(RecordOutcome::Inserted)
    }
}

#[derive(Debug)]
struct NullStore;

#[async_trait]
impl AttachmentStore for NullStore {
    async fn store(&self, _content: AttachmentContent) -> IrisResult<AttachmentRef> {
        unimplemented!("synthetic ingest acceptance never stores attachments")
    }

    async fn get(&self, _id: &Uuid) -> IrisResult<AttachmentContent> {
        unimplemented!("synthetic ingest acceptance never reads attachments")
    }

    async fn delete(&self, _id: &Uuid) -> IrisResult<()> {
        unimplemented!("synthetic ingest acceptance never deletes attachments")
    }
}

/// In-memory durable authority for the synthetic tokens below.
#[derive(Debug, Default)]
struct TestAuthority {
    records: Mutex<Vec<StoredTokenRecord>>,
}

impl TestAuthority {
    fn with_records(records: Vec<StoredTokenRecord>) -> Arc<Self> {
        Arc::new(Self {
            records: Mutex::new(records),
        })
    }
}

impl ScopedTokenAuthority for TestAuthority {
    fn mint(&self, _request: MintTokenRequest) -> Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("ingest acceptance does not mint")
    }

    fn update_grants(
        &self,
        _token_id: &TokenId,
        _grants: TokenGrants,
    ) -> Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("ingest acceptance does not change grants")
    }

    fn revoke_token(
        &self,
        _token_id: &TokenId,
        _revoked_at_unix: u64,
    ) -> Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("ingest acceptance does not revoke")
    }

    fn revoke_principal(
        &self,
        _principal_id: &PrincipalId,
        _revoked_at_unix: u64,
    ) -> Result<PrincipalRevocation, TokenAuthorityError> {
        unimplemented!("ingest acceptance does not revoke principals")
    }

    fn find_by_digest(
        &self,
        digest: TokenDigest,
    ) -> Result<Option<StoredTokenRecord>, TokenAuthorityError> {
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

fn source(value: &str) -> SourceId {
    SourceId::new(value).expect("valid synthetic source")
}

fn record(
    token_id: &str,
    secret: &str,
    scopes: &[Scope],
    grants: SourceGrantSet,
) -> StoredTokenRecord {
    let now = now_unix();
    StoredTokenRecord {
        token_id: TokenId::new(token_id).expect("token id"),
        digest: TokenDigest::of_secret(secret),
        principal_id: PrincipalId::new("P-A").expect("principal"),
        client_id: ClientId::new("C-A").expect("client"),
        label: None,
        scopes: ScopeSet::from_scopes(scopes.iter().copied()),
        source_grants: grants,
        issued_at_unix: now.saturating_sub(100),
        expires_at_unix: now.saturating_add(3_600),
        revoked_at_unix: None,
        state: TokenState::Active,
        authority_generation: AuthorityGeneration::new(1),
        created_by: PrincipalId::new("OPS").expect("operator"),
        audit_correlation_id: Uuid::nil(),
    }
}

fn registry() -> IngestScopeRegistry {
    IngestScopeRegistry::new(
        [
            IngestScopeRegistration {
                scope: IngestScope::new(SOURCE, INSTALLATION).expect("scope"),
                registration_id: "reg-ingest".into(),
            },
            IngestScopeRegistration {
                scope: IngestScope::new(OTHER_SOURCE, INSTALLATION).expect("scope"),
                registration_id: "reg-other".into(),
            },
            // Registered in the store so a denied submission can be probed for
            // zero writes, but absent from the deployment's trusted source list
            // below: the composed gate must deny it before the store.
            IngestScopeRegistration {
                scope: IngestScope::new("gamma", INSTALLATION).expect("scope"),
                registration_id: "reg-gamma".into(),
            },
        ],
        [],
    )
    .expect("synthetic registry")
}

fn batch(replay_key: &str, batch_source: &str) -> IngestBatch {
    let thread = ingested_thread(
        &IngestScope::new(batch_source, INSTALLATION).expect("scope"),
        "session-ingest",
        Some("Synthetic ingest thread".into()),
        Vec::new(),
        Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
        json!({}),
    )
    .expect("synthetic thread");
    IngestBatch {
        source: batch_source.to_owned(),
        installation_id: INSTALLATION.to_owned(),
        replay_key: replay_key.to_owned(),
        mutations: vec![IngestMutation::UpsertThread(thread)],
        cursor: None,
        audit: None,
    }
}

struct Fixture {
    app: Router,
    spy: Arc<SpyProvider>,
    store: Arc<LocalFsIngestStore>,
    _tmp: TempDir,
}

fn fixture(
    mode: AuthModeSetting,
    api_token: Option<&str>,
    authority: Arc<TestAuthority>,
    ingest_sources: &[&str],
) -> Fixture {
    let tmp = TempDir::new().expect("tempdir");
    let spy = Arc::new(SpyProvider::default());
    let store = Arc::new(LocalFsIngestStore::new(tmp.path(), registry()));
    let auth = AuthSettings {
        mode,
        scoped: Some(ScopedAuthSettings {
            authority,
            generation_floor: AuthorityGeneration::new(0),
            clock_skew: ClockSkew::ZERO,
        }),
    };
    let app = create_app_with_auth_settings(
        vec![spy.clone() as Arc<dyn MessageProvider>],
        Arc::new(NullStore),
        Arc::new(NullAudit),
        Some(store.clone() as Arc<dyn IngestStore>),
        ingest_sources.iter().map(|source| (*source).to_owned()),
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
        store,
        _tmp: tmp,
    }
}

async fn send(app: Router, bearer: Option<&str>, body: Option<Value>) -> (StatusCode, String) {
    let mut builder = Request::builder().method(Method::POST).uri("/ingest");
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
    let bytes = axum::body::to_bytes(response.into_body(), 2 << 21)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// The exact same batch must still be applicable, proving the denial wrote
/// nothing: a matching replay would otherwise be `AlreadyApplied`.
async fn assert_store_untouched(store: &LocalFsIngestStore, batch: &IngestBatch) {
    assert!(
        matches!(
            store.apply_batch(batch.clone()).await.expect("store probe"),
            IngestOutcome::Applied { .. }
        ),
        "a denied request must perform zero store writes"
    );
}

#[tokio::test]
async fn sta_14_exact_source_grant_admits_one_ingest() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-GRANTED",
        "secret-granted",
        &[Scope::IngestWrite],
        SourceGrantSet::explicit([source(SOURCE)]),
    )]);
    let fixture = fixture(
        AuthModeSetting::ScopedTokens,
        None,
        authority,
        &[SOURCE, OTHER_SOURCE],
    );

    let response = send(
        fixture.app.clone(),
        Some("secret-granted"),
        Some(json!({ "batch": batch("event-14", SOURCE) })),
    )
    .await;
    assert_eq!(response.0, StatusCode::CREATED, "{}", response.1);
    let outcome: Value = serde_json::from_str(&response.1).expect("outcome json");
    assert_eq!(outcome["outcome"], "applied");

    // The identical replay is acknowledged without a second write.
    let replay = send(
        fixture.app,
        Some("secret-granted"),
        Some(json!({ "batch": batch("event-14", SOURCE) })),
    )
    .await;
    assert_eq!(replay.0, StatusCode::OK, "{}", replay.1);
    let replay_outcome: Value = serde_json::from_str(&replay.1).expect("outcome json");
    assert_eq!(replay_outcome["outcome"], "already_applied");
    assert_eq!(fixture.spy.calls(), 0, "ingest never calls a provider");
}

#[tokio::test]
async fn sta_15_no_global_or_shared_credential_is_exempt() {
    // Compatibility mode with a configured deployment-wide token: the static
    // bearer is authenticated for other routes but never opens `/ingest`.
    let authority = TestAuthority::with_records(vec![
        record(
            "TA-NO-GRANT",
            "secret-no-grant",
            &[Scope::IngestWrite],
            SourceGrantSet::explicit([source(OTHER_SOURCE)]),
        ),
        record(
            "TA-READ",
            "secret-read-only",
            &[Scope::MessagesRead],
            SourceGrantSet::all(),
        ),
    ]);
    let granted_fixture = fixture(
        AuthModeSetting::StaticBearerPlusScoped,
        Some("deployment-static"),
        authority,
        &[SOURCE, OTHER_SOURCE],
    );

    let (status, body) = send(
        granted_fixture.app.clone(),
        Some("deployment-static"),
        Some(json!({ "batch": batch("event-15", SOURCE) })),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    let error: Value = serde_json::from_str(&body).expect("error json");
    assert_eq!(error["error"], "ingest_requires_scoped_token");
    assert_store_untouched(&granted_fixture.store, &batch("event-15", SOURCE)).await;

    // A scoped token without the exact source grant is denied before the store.
    let (status, body) = send(
        granted_fixture.app.clone(),
        Some("secret-no-grant"),
        Some(json!({ "batch": batch("event-15b", SOURCE) })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let error: Value = serde_json::from_str(&body).expect("error json");
    assert_eq!(error["error"], "resource_not_granted");
    assert_store_untouched(&granted_fixture.store, &batch("event-15b", SOURCE)).await;

    // A scoped token without the ingest scope is refused before the malformed
    // body is parsed: 403, never the body's 400.
    let (status, body) = send(
        granted_fixture.app.clone(),
        Some("secret-read-only"),
        Some(json!({ "not": "a batch" })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let error: Value = serde_json::from_str(&body).expect("error json");
    assert_eq!(error["error"], "insufficient_scope");

    // static_bearer mode answers "needs a key" whether or not the deployment
    // static token is presented, and even with a malformed body.
    let static_authority = TestAuthority::with_records(Vec::new());
    let static_fixture = fixture(
        AuthModeSetting::StaticBearer,
        Some("deployment-static"),
        static_authority,
        &[SOURCE],
    );
    for (bearer, body) in [
        (None, json!({ "not": "a batch" })),
        (Some("deployment-static"), json!({ "not": "a batch" })),
    ] {
        let (status, body) = send(static_fixture.app.clone(), bearer, Some(body)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        let error: Value = serde_json::from_str(&body).expect("error json");
        assert_eq!(error["error"], "ingest_requires_scoped_token");
    }
    assert_store_untouched(&static_fixture.store, &batch("event-15c", SOURCE)).await;
    assert_eq!(granted_fixture.spy.calls(), 0);
    assert_eq!(static_fixture.spy.calls(), 0);
}

#[tokio::test]
async fn sta_16_unregistered_and_mismatched_sources_are_denied_alike() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-ALPHA",
        "secret-alpha",
        &[Scope::IngestWrite],
        SourceGrantSet::explicit([source(SOURCE)]),
    )]);
    let fixture = fixture(
        AuthModeSetting::ScopedTokens,
        None,
        authority,
        &[SOURCE, OTHER_SOURCE],
    );

    // Registered but outside the token's exact grant.
    let mut mismatched = batch("event-16a", OTHER_SOURCE);
    mismatched.source = OTHER_SOURCE.to_owned();
    let (status, mismatched_body) = send(
        fixture.app.clone(),
        Some("secret-alpha"),
        Some(json!({ "batch": mismatched })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{mismatched_body}");

    // Not registered at all: the exact same denial, so the caller cannot learn
    // whether another source is registered.
    let (status, unregistered_body) = send(
        fixture.app.clone(),
        Some("secret-alpha"),
        Some(json!({ "batch": batch("event-16b", "gamma") })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{unregistered_body}");
    assert_eq!(mismatched_body, unregistered_body);
    let error: Value = serde_json::from_str(&mismatched_body).expect("error json");
    assert_eq!(error["error"], "resource_not_granted");

    assert_store_untouched(&fixture.store, &batch("event-16a", OTHER_SOURCE)).await;
    assert_store_untouched(&fixture.store, &batch("event-16b", "gamma")).await;
    assert_eq!(fixture.spy.calls(), 0);
}

#[tokio::test]
async fn authentication_precedes_body_parsing_and_size_limits() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-GRANTED",
        "secret-granted",
        &[Scope::IngestWrite],
        SourceGrantSet::explicit([source(SOURCE)]),
    )]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority, &[SOURCE]);

    // No credential plus a malformed body: 401, never the body's 400.
    let (status, body) = send(fixture.app.clone(), None, Some(json!({ "not": "a batch" }))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    let error: Value = serde_json::from_str(&body).expect("error json");
    assert_eq!(error["error"], "invalid_token");

    // No credential plus an oversized body: still 401 before the bound.
    let oversized = "x".repeat(1024 * 1024 + 32);
    let (status, body) = send(
        fixture.app.clone(),
        None,
        Some(json!({ "batch": oversized })),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    // An admitted credential then hits the bounded-body 400 with the original
    // message; the malformed request never reaches the store.
    let (status, body) = send(
        fixture.app.clone(),
        Some("secret-granted"),
        Some(json!({ "not": "a batch" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let error: Value = serde_json::from_str(&body).expect("error json");
    assert!(
        error["error"]
            .as_str()
            .expect("error text")
            .contains("batch"),
        "{body}"
    );
    assert_store_untouched(&fixture.store, &batch("event-auth", SOURCE)).await;
    assert_eq!(fixture.spy.calls(), 0);
}

/// Call one MCP tool over the Streamable HTTP mount, as an MCP client would.
async fn mcp_tool_call(
    app: Router,
    bearer: Option<&str>,
    tool: &str,
    arguments: Value,
) -> (StatusCode, String) {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {}
            },
            "name": tool,
            "arguments": arguments
        }
    })
    .to_string();
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2026-07-28")
        .header("Mcp-Method", "tools/call")
        .header("Mcp-Name", tool);
    if let Some(bearer) = bearer {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {bearer}"));
    }
    let response = app
        .oneshot(builder.body(Body::from(body)).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 2 << 21)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// The exact same batch must be acknowledged, not applied again, proving one
/// store write happened through the MCP surface.
async fn assert_batch_applied_once(store: &LocalFsIngestStore, batch: &IngestBatch) {
    assert!(
        matches!(
            store.apply_batch(batch.clone()).await.expect("store probe"),
            IngestOutcome::AlreadyApplied { .. }
        ),
        "the MCP call must have applied this exact batch once"
    );
}

#[tokio::test]
async fn sta_14_mcp_ingest_uses_the_same_composed_gate() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-GRANTED",
        "secret-granted",
        &[Scope::IngestWrite],
        SourceGrantSet::explicit([source(SOURCE)]),
    )]);
    let fixture = fixture(
        AuthModeSetting::ScopedTokens,
        None,
        authority,
        &[SOURCE, OTHER_SOURCE],
    );

    // The same key writes one batch through POST /ingest...
    let (status, body) = send(
        fixture.app.clone(),
        Some("secret-granted"),
        Some(json!({ "batch": batch("event-14-http", SOURCE) })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // ...and a second batch through the MCP mount, with the same admission
    // and grant decisions.
    let (status, body) = mcp_tool_call(
        fixture.app.clone(),
        Some("secret-granted"),
        "ingest_batch",
        json!({ "batch": batch("event-14-mcp", SOURCE) }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let result: Value = serde_json::from_str(&body).expect("MCP result json");
    assert_eq!(result["result"]["resultType"], "complete", "{body}");
    assert_eq!(
        result["result"]["structuredContent"]["outcome"], "applied",
        "{body}"
    );
    assert_batch_applied_once(&fixture.store, &batch("event-14-mcp", SOURCE)).await;
    assert_eq!(fixture.spy.calls(), 0, "ingest never calls a provider");
}

#[tokio::test]
async fn sta_15_mcp_static_bearer_and_missing_scope_never_open_ingest() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-READ",
        "secret-read-only",
        &[Scope::MessagesRead],
        SourceGrantSet::all(),
    )]);
    let dual = fixture(
        AuthModeSetting::StaticBearerPlusScoped,
        Some("deployment-static"),
        authority,
        &[SOURCE],
    );

    // A presented deployment-wide token is authenticated for other MCP tools
    // but is refused for ingest, before the arguments are read.
    let (status, body) = mcp_tool_call(
        dual.app.clone(),
        Some("deployment-static"),
        "ingest_batch",
        json!({ "batch": batch("event-15-mcp-static", SOURCE) }),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    let error: Value = serde_json::from_str(&body).expect("error json");
    assert_eq!(error["error"], "ingest_requires_scoped_token");

    // The refusal does not depend on the argument shape.
    let (status, body) = mcp_tool_call(
        dual.app.clone(),
        Some("deployment-static"),
        "ingest_batch",
        json!({ "not": "a batch" }),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    // A scoped key without iris.ingest.write is refused by the same per-tool
    // scope check every other MCP tool uses.
    let (status, body) = mcp_tool_call(
        dual.app.clone(),
        Some("secret-read-only"),
        "ingest_batch",
        json!({ "batch": batch("event-15-mcp-scope", SOURCE) }),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let error: Value = serde_json::from_str(&body).expect("error json");
    assert_eq!(error["error"], "insufficient_scope");

    // static_bearer mode, with and without a configured deployment token,
    // answers "needs a key" on the MCP ingest surface too.
    for api_token in [Some("deployment-static"), None] {
        let static_mode = fixture(
            AuthModeSetting::StaticBearer,
            api_token,
            TestAuthority::with_records(Vec::new()),
            &[SOURCE],
        );
        let (status, body) = mcp_tool_call(
            static_mode.app.clone(),
            api_token,
            "ingest_batch",
            json!({ "batch": batch("event-15-mcp-bare", SOURCE) }),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        let error: Value = serde_json::from_str(&body).expect("error json");
        assert_eq!(error["error"], "ingest_requires_scoped_token");
        assert_store_untouched(&static_mode.store, &batch("event-15-mcp-bare", SOURCE)).await;
        assert_eq!(static_mode.spy.calls(), 0);
    }

    assert_store_untouched(&dual.store, &batch("event-15-mcp-static", SOURCE)).await;
    assert_store_untouched(&dual.store, &batch("event-15-mcp-scope", SOURCE)).await;
    assert_eq!(dual.spy.calls(), 0);
}

#[tokio::test]
async fn sta_16_mcp_unregistered_and_mismatched_sources_are_denied_alike() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-ALPHA",
        "secret-alpha",
        &[Scope::IngestWrite],
        SourceGrantSet::explicit([source(SOURCE)]),
    )]);
    let fixture = fixture(
        AuthModeSetting::ScopedTokens,
        None,
        authority,
        &[SOURCE, OTHER_SOURCE],
    );

    // Registered but outside the token's exact grant.
    let (status, mismatched_body) = mcp_tool_call(
        fixture.app.clone(),
        Some("secret-alpha"),
        "ingest_batch",
        json!({ "batch": batch("event-16-mcp-a", OTHER_SOURCE) }),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{mismatched_body}");

    // Not registered at all: the exact same denial, so the MCP caller cannot
    // learn whether another source is registered.
    let (status, unregistered_body) = mcp_tool_call(
        fixture.app.clone(),
        Some("secret-alpha"),
        "ingest_batch",
        json!({ "batch": batch("event-16-mcp-b", "gamma") }),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{unregistered_body}");
    assert_eq!(mismatched_body, unregistered_body);
    let error: Value = serde_json::from_str(&mismatched_body).expect("error json");
    assert_eq!(error["error"], "resource_not_granted");

    assert_store_untouched(&fixture.store, &batch("event-16-mcp-a", OTHER_SOURCE)).await;
    assert_store_untouched(&fixture.store, &batch("event-16-mcp-b", "gamma")).await;
    assert_eq!(fixture.spy.calls(), 0);
}

#[tokio::test]
async fn mcp_ingest_applies_the_same_bounded_body() {
    let authority = TestAuthority::with_records(vec![record(
        "TA-GRANTED",
        "secret-granted",
        &[Scope::IngestWrite],
        SourceGrantSet::explicit([source(SOURCE)]),
    )]);
    let fixture = fixture(AuthModeSetting::ScopedTokens, None, authority, &[SOURCE]);

    let mut arguments = json!({ "batch": batch("event-bound-mcp", SOURCE) });
    arguments["padding"] = json!("x".repeat(1024 * 1024 + 64));
    let (status, body) = mcp_tool_call(
        fixture.app.clone(),
        Some("secret-granted"),
        "ingest_batch",
        arguments,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let error: Value = serde_json::from_str(&body).expect("error json");
    assert_eq!(
        error["error"], "ingest request body exceeds the configured limit",
        "{body}"
    );
    assert_store_untouched(&fixture.store, &batch("event-bound-mcp", SOURCE)).await;
    assert_eq!(fixture.spy.calls(), 0);
}
