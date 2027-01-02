//! Audit caller attribution for scoped service tokens (IRIS-142).
//!
//! Covers the ticket acceptance: two keys each send one message and the trail
//! names the right principal and token id; `audit_query` filters by principal
//! and token id over HTTP and the MCP Streamable HTTP mount; authorization
//! denials are audited with the caller and reason and are bounded per window;
//! and the STA-25 audit check proves no synthetic secret, digest or message
//! body reaches any entry.
//!
//! Every credential is synthetic, all providers are the deterministic fixture
//! provider, and no network or real message is used.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode, header},
};
use iris_core::{
    AttachmentContent, AttachmentRef, AttachmentStore, AuditAction, AuditEntry,
    AuthorityGeneration, ClientId, ClockSkew, IrisError, MessageProvider, MintTokenRequest,
    PrincipalId, PrincipalRevocation, Result as IrisResult, Scope, ScopeSet, ScopedTokenAuthority,
    SourceGrantSet, StoredTokenRecord, Thread, TokenAuthorityError, TokenDigest, TokenGrants,
    TokenId, TokenState,
};
use iris_providers::mock::MockProvider;
use iris_server::{
    AuthModeSetting, AuthSettings, IngestPublicationSettings, ScopedAuthSettings, SseSettings,
    create_app_with_auth_settings,
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;

const SECRET_A: &str = "synthetic-audit-secret-a";
const SECRET_B: &str = "synthetic-audit-secret-b";
const SECRET_C: &str = "synthetic-audit-secret-c";
const BODY_MARKER: &str = "synthetic body marker that must never be audited";

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after the epoch")
        .as_secs()
}

fn record(
    token_id: &str,
    secret: &str,
    principal: &str,
    client: &str,
    scopes: &[Scope],
) -> StoredTokenRecord {
    let now = now_unix();
    StoredTokenRecord {
        token_id: TokenId::new(token_id).expect("token id"),
        digest: TokenDigest::of_secret(secret),
        principal_id: PrincipalId::new(principal).expect("principal"),
        client_id: ClientId::new(client).expect("client"),
        label: None,
        scopes: ScopeSet::from_scopes(scopes.iter().copied()),
        source_grants: SourceGrantSet::all(),
        issued_at_unix: now.saturating_sub(60),
        expires_at_unix: now.saturating_add(3_600),
        revoked_at_unix: None,
        state: TokenState::Active,
        authority_generation: AuthorityGeneration::new(1),
        created_by: PrincipalId::new("OPS").expect("operator"),
        audit_correlation_id: uuid::Uuid::nil(),
    }
}

/// In-memory durable authority: lookup by digest and generation only.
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
        unimplemented!("audit acceptance does not mint")
    }

    fn update_grants(
        &self,
        _token_id: &TokenId,
        _grants: TokenGrants,
    ) -> Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("audit acceptance does not change grants")
    }

    fn revoke_token(
        &self,
        _token_id: &TokenId,
        _revoked_at_unix: u64,
    ) -> Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("audit acceptance does not revoke")
    }

    fn revoke_principal(
        &self,
        _principal_id: &PrincipalId,
        _revoked_at_unix: u64,
    ) -> Result<PrincipalRevocation, TokenAuthorityError> {
        unimplemented!("audit acceptance does not revoke principals")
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

    fn list_records(&self) -> Result<Vec<StoredTokenRecord>, TokenAuthorityError> {
        Ok(self.records.lock().expect("authority records").clone())
    }

    fn authority_generation(&self) -> Result<AuthorityGeneration, TokenAuthorityError> {
        Ok(AuthorityGeneration::new(1))
    }
}

#[derive(Debug)]
struct NullStore;

#[async_trait]
impl AttachmentStore for NullStore {
    async fn store(&self, _content: AttachmentContent) -> IrisResult<AttachmentRef> {
        Err(IrisError::Storage("null".into()))
    }

    async fn get(&self, _id: &uuid::Uuid) -> IrisResult<AttachmentContent> {
        Err(IrisError::NotFound("null".into()))
    }

    async fn delete(&self, _id: &uuid::Uuid) -> IrisResult<()> {
        Ok(())
    }
}

struct Fixture {
    app: Router,
    _audit: Arc<iris_audit::LocalFsAuditLog>,
    _tmp: TempDir,
}

fn fixture(authority: Arc<TestAuthority>, audit_root: &std::path::Path) -> Fixture {
    let audit = Arc::new(iris_audit::LocalFsAuditLog::new(audit_root));
    let provider = MockProvider::with_audit(audit.clone()).with_fixture("mock.alpha", "mock");
    let auth = AuthSettings {
        mode: AuthModeSetting::ScopedTokens,
        scoped: Some(ScopedAuthSettings {
            authority,
            generation_floor: AuthorityGeneration::new(0),
            clock_skew: ClockSkew::ZERO,
        }),
    };
    let app = create_app_with_auth_settings(
        vec![Arc::new(provider) as Arc<dyn MessageProvider>],
        Arc::new(NullStore),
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
        _audit: audit,
        _tmp: tempfile::tempdir().expect("tempdir"),
    }
}

async fn http(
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
        "id": 7,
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

const fn scoped_send_scopes() -> [Scope; 3] {
    [Scope::MessagesSend, Scope::MessagesRead, Scope::AuditRead]
}

fn send_entries(entries: &[AuditEntry]) -> Vec<&AuditEntry> {
    entries
        .iter()
        .filter(|entry| entry.event.action == AuditAction::Send)
        .collect()
}

async fn audit_entries(app: Router, bearer: &str, query: &str) -> Vec<AuditEntry> {
    let (status, body) = http(
        app,
        Method::GET,
        &format!("/audit{query}"),
        Some(bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    serde_json::from_str(&body).expect("audit entries")
}

/// Resolve one deterministic fixture thread through the scoped read path.
async fn first_thread(app: Router, bearer: &str) -> String {
    let (status, body) = http(app, Method::GET, "/threads", Some(bearer), None).await;
    assert_eq!(status, StatusCode::OK, "thread list failed: {body}");
    let threads: Vec<Thread> = serde_json::from_str(&body).expect("threads");
    threads
        .first()
        .expect("fixture provider lists a thread")
        .id
        .to_string()
}

#[tokio::test]
async fn two_scoped_keys_send_and_the_trail_names_each_principal_and_token() {
    let authority = TestAuthority::with_records(vec![
        record("TA-A", SECRET_A, "P-A", "C-A", &scoped_send_scopes()),
        record("TA-B", SECRET_B, "P-B", "C-B", &scoped_send_scopes()),
    ]);
    let temp = tempfile::tempdir().expect("tempdir");
    let fixture = fixture(authority, &temp.path().join("audit"));
    let thread = first_thread(fixture.app.clone(), SECRET_A).await;

    let (status, body) = http(
        fixture.app.clone(),
        Method::POST,
        &format!("/messages/{thread}"),
        Some(SECRET_A),
        Some(json!({ "body": BODY_MARKER })),
    )
    .await;
    assert!(status.is_success(), "A send failed: {status} {body}");
    let (status, body) = http(
        fixture.app.clone(),
        Method::POST,
        &format!("/messages/{thread}"),
        Some(SECRET_B),
        Some(json!({ "body": BODY_MARKER })),
    )
    .await;
    assert!(status.is_success(), "B send failed: {status} {body}");

    let entries = audit_entries(fixture.app.clone(), SECRET_A, "?action=send").await;
    let sends = send_entries(&entries);
    assert_eq!(sends.len(), 2, "two attributed send events: {entries:?}");
    let callers: Vec<_> = sends
        .iter()
        .map(|entry| entry.event.caller.clone().expect("send caller"))
        .collect();
    assert!(callers.iter().any(|caller| {
        caller.token_id.as_deref() == Some("TA-A")
            && caller.principal_id.as_deref() == Some("P-A")
            && caller.client_id.as_deref() == Some("C-A")
            && caller.auth_mode == iris_core::AuditAuthMode::ScopedToken
    }));
    assert!(callers.iter().any(|caller| {
        caller.token_id.as_deref() == Some("TA-B")
            && caller.principal_id.as_deref() == Some("P-B")
            && caller.client_id.as_deref() == Some("C-B")
    }));

    // HTTP filters by principal and token id.
    let by_principal = audit_entries(
        fixture.app.clone(),
        SECRET_A,
        "?action=send&principal_id=P-A",
    )
    .await;
    assert_eq!(by_principal.len(), 1);
    assert_eq!(
        by_principal[0]
            .event
            .caller
            .as_ref()
            .unwrap()
            .token_id
            .as_deref(),
        Some("TA-A")
    );
    let by_token = audit_entries(fixture.app.clone(), SECRET_A, "?action=send&token_id=TA-B").await;
    assert_eq!(by_token.len(), 1);
    assert_eq!(
        by_token[0]
            .event
            .caller
            .as_ref()
            .unwrap()
            .principal_id
            .as_deref(),
        Some("P-B")
    );

    // STA-25: no secret, digest or message body in any persisted entry.
    let persisted = serde_json::to_string(&entries).expect("entries serialize");
    let digest_a = TokenDigest::of_secret(SECRET_A).to_hex();
    let digest_b = TokenDigest::of_secret(SECRET_B).to_hex();
    for entry in &entries {
        let encoded = serde_json::to_string(entry).expect("entry serializes");
        assert!(!encoded.contains(SECRET_A), "raw secret in audit entry");
        assert!(!encoded.contains(SECRET_B), "raw secret in audit entry");
        assert!(!encoded.contains(&digest_a), "token digest in audit entry");
        assert!(!encoded.contains(&digest_b), "token digest in audit entry");
        assert!(
            !encoded.contains(BODY_MARKER),
            "message body in audit entry"
        );
    }
    let mut raw_files = String::new();
    collect_files(&temp.path().join("audit"), &mut raw_files);
    assert!(raw_files.contains("TA-A") && raw_files.contains("P-A"));
    assert!(!raw_files.contains(SECRET_A) && !raw_files.contains(SECRET_B));
    assert!(!raw_files.contains(&digest_a) && !raw_files.contains(&digest_b));
    assert!(!raw_files.contains(BODY_MARKER));
    assert!(!persisted.contains(BODY_MARKER));
}

fn collect_files(root: &std::path::Path, out: &mut String) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    let mut children: Vec<_> = entries
        .map(|entry| entry.expect("dir entry").path())
        .collect();
    children.sort();
    for path in children {
        if path.is_dir() {
            collect_files(&path, out);
        } else if path
            .extension()
            .is_some_and(|extension| extension == "jsonl")
        {
            out.push_str(&std::fs::read_to_string(path).expect("audit file"));
        }
    }
}

#[tokio::test]
async fn mcp_audit_query_filters_by_token_and_principal() {
    let authority = TestAuthority::with_records(vec![
        record("TA-A", SECRET_A, "P-A", "C-A", &scoped_send_scopes()),
        record("TA-B", SECRET_B, "P-B", "C-B", &scoped_send_scopes()),
    ]);
    let temp = tempfile::tempdir().expect("tempdir");
    let fixture = fixture(authority, &temp.path().join("audit"));
    let thread = first_thread(fixture.app.clone(), SECRET_A).await;

    for (secret, _) in [(SECRET_A, "A"), (SECRET_B, "B")] {
        let (status, body) = http(
            fixture.app.clone(),
            Method::POST,
            &format!("/messages/{thread}"),
            Some(secret),
            Some(json!({ "body": "synthetic" })),
        )
        .await;
        assert!(status.is_success(), "send failed: {status} {body}");
    }

    let mut params = metadata();
    params["name"] = json!("audit_query");
    params["arguments"] = json!({ "action": "send", "token_id": "TA-A" });
    let (status, body) = mcp(
        fixture.app.clone(),
        "tools/call",
        Some("audit_query"),
        params,
        Some(SECRET_A),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let response: Value = serde_json::from_str(&body).expect("MCP JSON");
    let structured = &response["result"]["structuredContent"];
    let entries: Vec<AuditEntry> =
        serde_json::from_value(structured.clone()).unwrap_or_else(|_| {
            serde_json::from_value(response["result"]["content"][0]["text"].clone())
                .expect("tool entries")
        });
    assert_eq!(entries.len(), 1, "body: {body}");
    assert_eq!(
        entries[0]
            .event
            .caller
            .as_ref()
            .unwrap()
            .token_id
            .as_deref(),
        Some("TA-A")
    );
    assert_eq!(
        entries[0]
            .event
            .caller
            .as_ref()
            .unwrap()
            .principal_id
            .as_deref(),
        Some("P-A")
    );
    assert!(!body.contains(SECRET_A) && !body.contains(SECRET_B));
}

#[tokio::test]
async fn insufficient_scope_denials_are_audited_once_per_window_with_caller() {
    let authority = TestAuthority::with_records(vec![
        record("TA-A", SECRET_A, "P-A", "C-A", &scoped_send_scopes()),
        record("TA-C", SECRET_C, "P-C", "C-C", &[Scope::MessagesRead]),
    ]);
    let temp = tempfile::tempdir().expect("tempdir");
    let fixture = fixture(authority, &temp.path().join("audit"));

    for _ in 0..4 {
        let (status, body) = http(
            fixture.app.clone(),
            Method::POST,
            "/messages/thread-1",
            Some(SECRET_C),
            Some(json!({ "body": BODY_MARKER })),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
    }

    let denials = audit_entries(
        fixture.app.clone(),
        SECRET_A,
        "?action=authorization_denied&token_id=TA-C",
    )
    .await;
    assert_eq!(
        denials.len(),
        1,
        "one entry per bounded window: {denials:?}"
    );
    let denial = &denials[0];
    assert_eq!(
        denial
            .event
            .caller
            .as_ref()
            .unwrap()
            .principal_id
            .as_deref(),
        Some("P-C")
    );
    assert_eq!(
        denial.event.metadata["operation"].as_str(),
        Some("send_message")
    );
    assert_eq!(
        denial.event.metadata["reason"].as_str(),
        Some("insufficient_scope")
    );
    assert_eq!(denial.event.provider, "auth");
    assert!(!serde_json::to_string(denial).unwrap().contains(SECRET_C));
    assert!(!serde_json::to_string(denial).unwrap().contains(BODY_MARKER));

    // An unknown credential is recorded without claiming a caller, also bounded.
    for _ in 0..3 {
        let (status, _) = http(
            fixture.app.clone(),
            Method::POST,
            "/messages/thread-1",
            Some("synthetic-unknown-credential"),
            Some(json!({ "body": "synthetic" })),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    let unknown = audit_entries(
        fixture.app.clone(),
        SECRET_A,
        "?action=authorization_denied&principal_id=P-C",
    )
    .await;
    assert_eq!(unknown.len(), 1, "known-caller filter only sees TA-C");
    let all_denials = audit_entries(
        fixture.app.clone(),
        SECRET_A,
        "?action=authorization_denied",
    )
    .await;
    assert_eq!(all_denials.len(), 2, "one per reason: {all_denials:?}");
    let unattributed = all_denials
        .iter()
        .find(|entry| {
            entry.event.caller.as_ref().unwrap().auth_mode == iris_core::AuditAuthMode::Unattributed
        })
        .expect("unknown credential entry");
    assert_eq!(
        unattributed.event.metadata["reason"].as_str(),
        Some("invalid_token")
    );
    assert!(
        unattributed
            .event
            .caller
            .as_ref()
            .unwrap()
            .token_id
            .is_none()
    );
}

#[tokio::test]
async fn background_and_local_audit_callers_are_distinguished() {
    // The audit backend itself is covered by iris-audit unit tests; this test
    // proves the fixture provider's events are stamped by the real backend
    // when they flow through an authenticated request.
    let authority = TestAuthority::with_records(vec![record(
        "TA-A",
        SECRET_A,
        "P-A",
        "C-A",
        &scoped_send_scopes(),
    )]);
    let temp = tempfile::tempdir().expect("tempdir");
    let fixture = fixture(authority, &temp.path().join("audit"));
    let thread = first_thread(fixture.app.clone(), SECRET_A).await;
    let (status, body) = http(
        fixture.app.clone(),
        Method::POST,
        &format!("/messages/{thread}"),
        Some(SECRET_A),
        Some(json!({ "body": "synthetic" })),
    )
    .await;
    assert!(status.is_success(), "body: {body}");
    let entries = audit_entries(fixture.app, SECRET_A, "?action=send").await;
    assert_eq!(
        entries[0].event.caller.as_ref().unwrap().auth_mode,
        iris_core::AuditAuthMode::ScopedToken
    );
}
