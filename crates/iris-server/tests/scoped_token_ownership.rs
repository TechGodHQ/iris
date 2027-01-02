//! Resource/source-grant ownership boundary for scoped service tokens
//! (IRIS-140 / T7).
//!
//! Matrix rows covered: STA-09, STA-11, STA-12 and STA-13 of
//! `openspec/changes/add-scoped-token-authentication/design.md`, plus the
//! two-same-type-instance read/send checks over HTTP and the MCP Streamable
//! HTTP mount, paging, the all-sources grant and the provider/status/audit
//! visibility rules.
//!
//! Every denial asserts zero provider calls, attachment reads, sends and
//! writes: the provider spies and the counting attachment store are the only
//! effect sources a denied request could reach.

use std::{
    collections::{BTreeMap, HashMap},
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
    http::{HeaderMap, Method, Request, StatusCode, header},
};
use chrono::{DateTime, Duration, Utc};
use iris_core::{
    AttachmentContent, AttachmentRef, AttachmentStore, AuditAction, AuditEntry, AuditEvent,
    AuditFilter, AuditLog, AuthorityGeneration, ClientId, ClockSkew, Contact, IrisError, Message,
    MessageKind, MessageProvider, MintTokenRequest, OutboundMessage, PrincipalId,
    PrincipalRevocation, ProviderCapability, ProviderMetadata, RecordOutcome, Result as IrisResult,
    Scope, ScopeSet, ScopedTokenAuthority, SourceGrantSet, SourceId, StoredTokenRecord, Thread,
    ThreadFilter, TokenAuthorityError, TokenDigest, TokenGrants, TokenId, TokenState,
};
use iris_server::{
    AuthModeSetting, AuthSettings, IngestPublicationSettings, ScopedAuthSettings, SseSettings,
    create_app_with_auth_settings,
};
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

static METADATA: ProviderMetadata = ProviderMetadata {
    id: "email",
    name: "Email",
    capabilities: &[
        ProviderCapability::ListThreads,
        ProviderCapability::ListMessages,
        ProviderCapability::ListContacts,
        ProviderCapability::SendMessages,
        ProviderCapability::SendAttachments,
    ],
};

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after the epoch")
        .as_secs()
}

const fn thread_id(value: u128) -> Uuid {
    Uuid::from_u128(value)
}

const SHARED_THREAD: u128 = 0x5A4E_0000_0000_0000_0000_0000_0000_0001;
const OPS_ONLY_THREAD: u128 = 0x5A4E_0000_0000_0000_0000_0000_0000_0002;

const ALPHA: &str = "alpha.primary";
const OPS: &str = "email.ops";

fn contact(instance: &str, id: u128, name: &str) -> Contact {
    Contact {
        id: thread_id(id),
        source: "email".to_string(),
        provider_instance: Some(instance.to_string()),
        source_id: format!("{instance}-contact"),
        display_name: Some(name.to_string()),
        avatar_url: None,
        metadata: json!({}),
    }
}

fn thread(instance: &str, id: Uuid, title: &str, last_message_at: DateTime<Utc>) -> Thread {
    Thread {
        id,
        source: "email".to_string(),
        provider_instance: Some(instance.to_string()),
        source_id: format!("{instance}-{id}"),
        title: Some(title.to_string()),
        participants: vec![contact(instance, 0xC0_0001, title)],
        last_message_at,
        unread_count: None,
        metadata: json!({}),
    }
}

fn message(
    id: Uuid,
    thread_id: Uuid,
    instance: &str,
    body: &str,
    timestamp: DateTime<Utc>,
    attachment: Option<Uuid>,
) -> Message {
    Message {
        id,
        thread_id,
        source: "email".to_string(),
        source_id: format!("{instance}-{id}"),
        sender: contact(instance, 0xC0_0002, "Sender"),
        kind: MessageKind::Text,
        body: body.to_string(),
        attachments: attachment
            .map(|id| iris_core::Attachment {
                id,
                mime_type: "application/octet-stream".to_string(),
                url: format!("iris://attachment/{id}"),
                filename: Some("fixture.bin".to_string()),
                size: Some(4),
            })
            .into_iter()
            .collect(),
        timestamp,
        is_outbound: false,
        metadata: json!({}),
    }
}

/// One configured provider instance with effect counters.
#[derive(Debug)]
struct InstanceProvider {
    instance: &'static str,
    threads: Vec<Thread>,
    messages: Vec<Message>,
    contacts: Vec<Contact>,
    thread_calls: AtomicUsize,
    message_calls: AtomicUsize,
    send_calls: AtomicUsize,
}

impl InstanceProvider {
    fn thread_calls(&self) -> usize {
        self.thread_calls.load(Ordering::SeqCst)
    }

    fn message_calls(&self) -> usize {
        self.message_calls.load(Ordering::SeqCst)
    }

    fn send_calls(&self) -> usize {
        self.send_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl MessageProvider for InstanceProvider {
    fn metadata(&self) -> &ProviderMetadata {
        &METADATA
    }

    fn id(&self) -> &str {
        self.instance
    }

    async fn list_threads(
        &self,
        limit: Option<u32>,
        _filter: &ThreadFilter,
    ) -> IrisResult<Vec<Thread>> {
        self.thread_calls.fetch_add(1, Ordering::SeqCst);
        let mut threads = self.threads.clone();
        if let Some(limit) = limit {
            threads.truncate(limit as usize);
        }
        Ok(threads)
    }

    async fn list_messages(
        &self,
        thread_id: &str,
        _before: Option<DateTime<Utc>>,
        limit: Option<u32>,
    ) -> IrisResult<Vec<Message>> {
        self.message_calls.fetch_add(1, Ordering::SeqCst);
        let mut messages: Vec<Message> = self
            .messages
            .iter()
            .filter(|message| message.thread_id.to_string() == thread_id)
            .cloned()
            .collect();
        if let Some(limit) = limit {
            messages.truncate(limit as usize);
        }
        if messages.is_empty() {
            return Err(IrisError::NotFound(format!(
                "thread not found: {thread_id}"
            )));
        }
        Ok(messages)
    }

    async fn list_contacts(&self, limit: Option<u32>) -> IrisResult<Vec<Contact>> {
        self.thread_calls.fetch_add(1, Ordering::SeqCst);
        let mut contacts = self.contacts.clone();
        if let Some(limit) = limit {
            contacts.truncate(limit as usize);
        }
        Ok(contacts)
    }

    async fn send_message(
        &self,
        thread_id: &str,
        message: &OutboundMessage,
    ) -> IrisResult<Message> {
        self.send_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Message {
            id: Uuid::new_v4(),
            thread_id: thread_id.parse().expect("thread uuid"),
            source: "email".to_string(),
            source_id: "sent".to_string(),
            sender: contact(self.instance, 0xC0_0002, "Sender"),
            kind: MessageKind::Text,
            body: message.body.clone(),
            attachments: Vec::new(),
            timestamp: Utc::now(),
            is_outbound: true,
            metadata: json!({}),
        })
    }
}

/// Counting in-memory attachment store.
#[derive(Debug, Default)]
struct CountingStore {
    entries: Mutex<HashMap<Uuid, AttachmentContent>>,
    reads: AtomicUsize,
}

impl CountingStore {
    fn insert(&self, bytes: &[u8]) -> Uuid {
        let id = Uuid::new_v4();
        self.entries.lock().expect("attachment entries").insert(
            id,
            AttachmentContent {
                mime_type: "application/octet-stream".to_string(),
                filename: Some("fixture.bin".to_string()),
                bytes: bytes.to_vec(),
            },
        );
        id
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl AttachmentStore for CountingStore {
    async fn store(&self, content: AttachmentContent) -> IrisResult<AttachmentRef> {
        let id = Uuid::new_v4();
        self.entries
            .lock()
            .expect("attachment entries")
            .insert(id, content.clone());
        Ok(AttachmentRef {
            id,
            url: format!("iris://attachment/{id}"),
            mime_type: content.mime_type,
            filename: content.filename,
            size: content.bytes.len() as u64,
        })
    }

    async fn get(&self, id: &Uuid) -> IrisResult<AttachmentContent> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.entries
            .lock()
            .expect("attachment entries")
            .get(id)
            .cloned()
            .ok_or_else(|| IrisError::NotFound(format!("attachment {id} not found")))
    }

    async fn delete(&self, id: &Uuid) -> IrisResult<()> {
        self.entries.lock().expect("attachment entries").remove(id);
        Ok(())
    }
}

/// Audit backend with fixed entries, filtered exactly like the file backend.
#[derive(Debug)]
struct FixtureAudit {
    entries: Vec<AuditEntry>,
}

#[async_trait]
impl AuditLog for FixtureAudit {
    async fn record(&self, _event: AuditEvent) -> IrisResult<AuditEntry> {
        Err(iris_core::IrisError::Storage("no audit sink".to_owned()))
    }

    async fn query(&self, filter: &AuditFilter) -> IrisResult<Vec<AuditEntry>> {
        let mut entries = self.entries.clone();
        entries.retain(|entry| {
            filter
                .provider
                .as_ref()
                .is_none_or(|provider| entry.event.provider == *provider)
                && filter
                    .action
                    .is_none_or(|action| entry.event.action == action)
                && filter
                    .source_id
                    .as_ref()
                    .is_none_or(|source| entry.event.source_id.as_ref() == Some(source))
                && filter
                    .since
                    .is_none_or(|since| entry.event.timestamp >= since)
                && filter
                    .until
                    .is_none_or(|until| entry.event.timestamp <= until)
        });
        if let Some(limit) = filter.limit {
            entries.truncate(limit);
        }
        Ok(entries)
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
        Err(iris_core::IrisError::Storage("no audit sink".to_owned()))
    }
}

fn audit_entry(provider: &str, uuid: u128) -> AuditEntry {
    let timestamp = Utc::now() - Duration::seconds(10);
    AuditEntry {
        id: thread_id(uuid),
        event: AuditEvent {
            action: AuditAction::Normalize,
            provider: provider.to_string(),
            source_id: None,
            timestamp,
            metadata: json!({}),
            caller: None,
        },
        prev_hash: None,
        self_hash: "fixture".to_string(),
    }
}

/// In-memory scoped-token authority.
#[derive(Debug, Default)]
struct TestAuthority {
    records: Mutex<Vec<StoredTokenRecord>>,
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
}

impl ScopedTokenAuthority for TestAuthority {
    fn mint(&self, _request: MintTokenRequest) -> Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("ownership tests do not mint")
    }

    fn update_grants(
        &self,
        _token_id: &TokenId,
        _grants: TokenGrants,
    ) -> Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("ownership tests do not change grants")
    }

    fn revoke_token(
        &self,
        _token_id: &TokenId,
        _revoked_at_unix: u64,
    ) -> Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("ownership tests do not revoke tokens")
    }

    fn revoke_principal(
        &self,
        _principal_id: &PrincipalId,
        _revoked_at_unix: u64,
    ) -> Result<PrincipalRevocation, TokenAuthorityError> {
        unimplemented!("ownership tests do not revoke principals")
    }

    fn find_by_digest(
        &self,
        digest: TokenDigest,
    ) -> Result<Option<StoredTokenRecord>, TokenAuthorityError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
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

fn token_record(
    token_id: &str,
    secret: &str,
    scopes: &[Scope],
    grants: SourceGrantSet,
) -> StoredTokenRecord {
    let now = now_unix();
    StoredTokenRecord {
        token_id: TokenId::new(token_id).expect("token id"),
        digest: TokenDigest::of_secret(secret),
        principal_id: PrincipalId::new(format!("P-{token_id}")).expect("principal"),
        client_id: ClientId::new(format!("C-{token_id}")).expect("client"),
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

fn explicit(instances: &[&str]) -> SourceGrantSet {
    SourceGrantSet::explicit(
        instances
            .iter()
            .map(|instance| SourceId::new(*instance).expect("instance id")),
    )
}

const READ_WRITE_SCOPES: [Scope; 5] = [
    Scope::MessagesRead,
    Scope::MessagesSend,
    Scope::AttachmentsRead,
    Scope::StatusRead,
    Scope::AuditRead,
];

struct Fixture {
    app: Router,
    alpha: Arc<InstanceProvider>,
    ops: Arc<InstanceProvider>,
    store: Arc<CountingStore>,
    authority: Arc<TestAuthority>,
    attachment: Uuid,
}

fn fixture() -> Fixture {
    let now = Utc::now();
    let store = Arc::new(CountingStore::default());
    let attachment = store.insert(b"synthetic-attachment-bytes");
    let shared = thread_id(SHARED_THREAD);
    let ops_only = thread_id(OPS_ONLY_THREAD);

    let alpha = Arc::new(InstanceProvider {
        instance: ALPHA,
        threads: vec![thread(
            ALPHA,
            shared,
            "Alpha shared",
            now - Duration::seconds(60),
        )],
        messages: vec![message(
            thread_id(0xA1),
            shared,
            ALPHA,
            "alpha copy",
            now - Duration::seconds(60),
            Some(attachment),
        )],
        contacts: vec![contact(ALPHA, 0xA2, "Alpha contact")],
        thread_calls: AtomicUsize::new(0),
        message_calls: AtomicUsize::new(0),
        send_calls: AtomicUsize::new(0),
    });
    let ops = Arc::new(InstanceProvider {
        instance: OPS,
        threads: vec![
            thread(OPS, shared, "Ops shared", now),
            thread(OPS, ops_only, "Ops only", now - Duration::seconds(10)),
        ],
        messages: vec![
            message(thread_id(0xB1), shared, OPS, "ops copy", now, None),
            message(
                thread_id(0xB2),
                ops_only,
                OPS,
                "ops private",
                now - Duration::seconds(10),
                None,
            ),
        ],
        contacts: vec![contact(OPS, 0xB3, "Ops contact")],
        thread_calls: AtomicUsize::new(0),
        message_calls: AtomicUsize::new(0),
        send_calls: AtomicUsize::new(0),
    });

    let authority = TestAuthority::with_records(vec![
        token_record("TA-A", "secret-a", &READ_WRITE_SCOPES, explicit(&[ALPHA])),
        token_record("TA-B", "secret-b", &READ_WRITE_SCOPES, explicit(&[OPS])),
        token_record(
            "TA-ALL",
            "secret-all",
            &READ_WRITE_SCOPES,
            SourceGrantSet::all(),
        ),
    ]);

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
        store.clone() as Arc<dyn AttachmentStore>,
        Arc::new(FixtureAudit {
            entries: vec![audit_entry(ALPHA, 0xE1), audit_entry(OPS, 0xE2)],
        }),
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
        alpha,
        ops,
        store,
        authority,
        attachment,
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

fn metadata() -> Value {
    json!({
        "_meta": {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientCapabilities": {}
        }
    })
}

async fn mcp(app: Router, tool: &str, arguments: Value, bearer: &str) -> (StatusCode, String) {
    let mut params = metadata();
    params["name"] = json!(tool);
    params["arguments"] = arguments;
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": params
    })
    .to_string();
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/mcp")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2026-07-28")
                .header("Mcp-Method", "tools/call")
                .header("Mcp-Name", tool)
                .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
                .body(Body::from(body))
                .expect("request"),
        )
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

fn body_json(body: &str) -> Value {
    serde_json::from_str(body).unwrap_or_else(|error| panic!("body is not JSON ({error}): {body}"))
}

fn assert_error(body: &str, code: &str) {
    let value = body_json(body);
    assert_eq!(value["error"], code, "body: {body}");
}

#[tokio::test]
async fn sta_09_consumer_scoped_read_sees_only_its_granted_source() {
    let fixture = fixture();
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let threads = body_json(&body);
    assert_eq!(threads.as_array().expect("array").len(), 1, "body: {body}");
    assert_eq!(
        threads[0]["provider_instance"], ALPHA,
        "only the granted instance is listed: {body}"
    );
    assert_eq!(fixture.alpha.thread_calls(), 1);
    assert_eq!(
        fixture.ops.thread_calls(),
        0,
        "ungranted instance never queried"
    );
    assert_eq!(fixture.ops.message_calls(), 0);

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/contacts",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let contacts = body_json(&body);
    assert_eq!(contacts.as_array().expect("array").len(), 1);
    assert_eq!(contacts[0]["provider_instance"], ALPHA);
    assert_eq!(fixture.ops.thread_calls(), 0);

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/providers",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let providers = body_json(&body);
    assert_eq!(providers.as_array().expect("array").len(), 1);
    assert_eq!(providers[0]["id"], ALPHA);

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/status",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let status_body = body_json(&body);
    assert_eq!(status_body["providers"].as_array().expect("array").len(), 1);
    assert_eq!(status_body["providers"][0]["id"], ALPHA);

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/audit",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let entries = body_json(&body);
    assert_eq!(entries.as_array().expect("array").len(), 1, "body: {body}");
    assert_eq!(entries[0]["event"]["provider"], ALPHA);

    assert_eq!(fixture.authority.reads(), 5);
}

#[tokio::test]
async fn sta_11_cross_principal_thread_read_is_denied_before_provider_io() {
    let fixture = fixture();
    // Claim ownership evidence for alpha only.
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let alpha_calls = fixture.alpha.thread_calls();
    let ops_calls = fixture.ops.thread_calls();

    for path in [
        format!("/messages/{}", thread_id(OPS_ONLY_THREAD)),
        format!(
            "/messages/{}?provider_instance={OPS}",
            thread_id(OPS_ONLY_THREAD)
        ),
    ] {
        let (status, body, _) = send(
            fixture.app.clone(),
            Method::GET,
            &path,
            Some("secret-a"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "path {path}: {body}");
        assert_error(&body, "resource_not_granted");
        assert!(
            !body.contains("ops private"),
            "no provider body may be returned: {body}"
        );
        assert_eq!(fixture.alpha.thread_calls(), alpha_calls);
        assert_eq!(fixture.ops.thread_calls(), ops_calls);
        assert_eq!(fixture.alpha.message_calls(), 0);
        assert_eq!(fixture.ops.message_calls(), 0);
    }

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::POST,
        &format!("/messages/{}", thread_id(OPS_ONLY_THREAD)),
        Some("secret-a"),
        Some(json!({ "body": "cross-source send", "provider": OPS })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
    assert_error(&body, "resource_not_granted");
    assert_eq!(fixture.alpha.send_calls(), 0);
    assert_eq!(fixture.ops.send_calls(), 0);

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::POST,
        &format!("/messages/{}", thread_id(OPS_ONLY_THREAD)),
        Some("secret-a"),
        Some(json!({ "body": "unresolved owner" })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
    assert_error(&body, "resource_not_granted");
    assert_eq!(fixture.alpha.send_calls(), 0);
    assert_eq!(fixture.ops.send_calls(), 0);
}

#[tokio::test]
async fn sta_12_nested_attachment_reference_cannot_escape_ownership() {
    let fixture = fixture();
    // Alpha lists its mailbox, recording the shared thread's ownership.
    let (status, _, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    // Alpha reads its own thread; the attachment reference is now owned by
    // alpha in Iris-managed state.
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        &format!("/messages/{}", thread_id(SHARED_THREAD)),
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(fixture.store.reads(), 0);

    // Ops claims its own thread by listing it.
    let (status, _, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some("secret-b"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::POST,
        &format!("/messages/{}", thread_id(OPS_ONLY_THREAD)),
        Some("secret-b"),
        Some(json!({
            "body": "smuggled attachment",
            "attachments": [{ "stored_id": fixture.attachment.to_string() }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_error(&body, "attachment_not_available");
    assert_eq!(fixture.store.reads(), 0, "no attachment bytes read");
    assert_eq!(fixture.alpha.send_calls(), 0);
    assert_eq!(fixture.ops.send_calls(), 0);
}

#[tokio::test]
async fn sta_13_unavailable_attachment_is_structured_and_effect_free() {
    let fixture = fixture();
    let missing = Uuid::new_v4();
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::POST,
        &format!("/messages/{}", thread_id(OPS_ONLY_THREAD)),
        Some("secret-b"),
        Some(json!({
            "body": "expired reference",
            "attachments": [{ "stored_id": missing.to_string() }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_error(&body, "attachment_not_available");
    assert_eq!(fixture.store.reads(), 0);
    assert_eq!(fixture.alpha.send_calls(), 0);
    assert_eq!(fixture.ops.send_calls(), 0);
    // The same structured result is used for a guessed cross-source id and for
    // an id that does not exist: no existence leak either way.
    let (status, other, _) = send(
        fixture.app.clone(),
        Method::POST,
        &format!("/messages/{}", thread_id(OPS_ONLY_THREAD)),
        Some("secret-b"),
        Some(json!({
            "body": "other guessed reference",
            "attachments": [{ "stored_id": Uuid::new_v4().to_string() }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {other}");
    assert_eq!(body_json(&other)["error"], body_json(&body)["error"]);
    assert_eq!(fixture.store.reads(), 0);
}

#[tokio::test]
async fn same_thread_id_never_crosses_between_two_mailboxes() {
    let fixture = fixture();
    // A lists first, then B: the shared id is now owned by both instances.
    let (status, _, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some("secret-b"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        &format!("/messages/{}", thread_id(SHARED_THREAD)),
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(body.contains("alpha copy"), "alpha reads alpha: {body}");
    assert!(!body.contains("ops copy"), "alpha never reads ops: {body}");

    let alpha_message_calls = fixture.alpha.message_calls();
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        &format!("/messages/{}", thread_id(SHARED_THREAD)),
        Some("secret-b"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(body.contains("ops copy"), "ops reads ops: {body}");
    assert!(
        !body.contains("alpha copy"),
        "ops never reads alpha: {body}"
    );
    assert_eq!(fixture.alpha.message_calls(), alpha_message_calls);

    // Sending through the shared id stays inside the caller's mailbox too.
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::POST,
        &format!("/messages/{}", thread_id(SHARED_THREAD)),
        Some("secret-b"),
        Some(json!({ "body": "ops reply" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(fixture.ops.send_calls(), 1);
    assert_eq!(fixture.alpha.send_calls(), 0);
}

#[tokio::test]
async fn two_same_type_instances_hold_through_http_paging_and_mcp() {
    let fixture = fixture();
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads?limit=1",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let threads = body_json(&body);
    assert_eq!(threads.as_array().expect("array").len(), 1);
    assert_eq!(threads[0]["provider_instance"], ALPHA);
    assert_eq!(fixture.ops.thread_calls(), 0);
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        &format!("/threads?provider_instance={OPS}"),
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
    assert_error(&body, "resource_not_granted");
    assert_eq!(fixture.ops.thread_calls(), 0);

    // Listing a thread through the granted instance then reading it with an
    // explicit granted instance works over HTTP.
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        &format!(
            "/messages/{}?provider_instance={ALPHA}",
            thread_id(SHARED_THREAD)
        ),
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(body.contains("alpha copy"), "body: {body}");

    // Paging stays inside the granted instance.
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        &format!(
            "/messages/{}?provider_instance={ALPHA}&limit=1",
            thread_id(SHARED_THREAD)
        ),
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body_json(&body).as_array().expect("array").len(), 1);

    // A send names the granted instance explicitly; it narrows and succeeds.
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::POST,
        &format!("/messages/{}", thread_id(SHARED_THREAD)),
        Some("secret-a"),
        Some(json!({ "body": "alpha reply", "provider": ALPHA })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(fixture.alpha.send_calls(), 1);
    assert_eq!(fixture.ops.send_calls(), 0);

    // MCP uses the same ownership decision and the same grant check.
    let (status, body) = mcp(fixture.app.clone(), "list_threads", json!({}), "secret-a").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(body.contains(ALPHA), "body: {body}");
    assert!(!body.contains(OPS), "ungranted instance absent: {body}");
    assert_eq!(fixture.ops.thread_calls(), 0);

    let (status, body) = mcp(
        fixture.app.clone(),
        "list_messages",
        json!({ "thread_id": thread_id(OPS_ONLY_THREAD).to_string() }),
        "secret-a",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "tool error envelope: {body}");
    assert!(body.contains("resource_not_granted"), "body: {body}");
    assert_eq!(fixture.ops.thread_calls(), 0);
    assert_eq!(fixture.ops.message_calls(), 0);

    let (status, body) = mcp(
        fixture.app.clone(),
        "send_message",
        json!({
            "thread_id": thread_id(OPS_ONLY_THREAD).to_string(),
            "body": "mcp cross-source send",
            "provider": OPS
        }),
        "secret-a",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "tool error envelope: {body}");
    assert!(body.contains("resource_not_granted"), "body: {body}");
    assert_eq!(fixture.alpha.send_calls(), 1, "only the granted send above");
    assert_eq!(fixture.ops.send_calls(), 0);
}

#[tokio::test]
async fn attachment_content_is_checked_against_ownership_before_storage() {
    let fixture = fixture();
    let (status, _, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        &format!("/messages/{}", thread_id(SHARED_THREAD)),
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let (status, _, _) = send(
        fixture.app.clone(),
        Method::GET,
        &format!("/v1/attachments/{}/content", fixture.attachment),
        Some("secret-a"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(fixture.store.reads(), 1);

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        &format!("/v1/attachments/{}/content", fixture.attachment),
        Some("secret-b"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_error(&body, "attachment_not_available");
    assert_eq!(
        fixture.store.reads(),
        1,
        "denied read never touches storage"
    );
}

#[tokio::test]
async fn all_sources_grant_behaves_as_unrestricted() {
    let fixture = fixture();
    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/threads",
        Some("secret-all"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let threads = body_json(&body);
    let ops_only = thread_id(OPS_ONLY_THREAD).to_string();
    assert!(
        threads
            .as_array()
            .expect("array")
            .iter()
            .any(|thread| thread["id"].as_str() == Some(ops_only.as_str()))
    );
    assert_eq!(fixture.alpha.thread_calls(), 1);
    assert_eq!(fixture.ops.thread_calls(), 1);

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        &format!("/providers?provider_instance={OPS}"),
        Some("secret-all"),
        None,
    )
    .await;
    // `provider_instance` is not a list_providers query parameter; the
    // unscoped declaration rule still rejects it exactly as before.
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");

    let (status, body, _) = send(
        fixture.app.clone(),
        Method::GET,
        "/audit",
        Some("secret-all"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body_json(&body).as_array().expect("array").len(), 2);
}
