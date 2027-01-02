//! Generated-HTTP acceptance for COD-494 committed-ingest publication.
//!
//! Every test drives the real generated `/v1/events` and `/ingest` boundaries
//! over the durable `LocalFsIngestStore` and the server-owned publisher. The
//! fixtures are synthetic; no provider, credential or real message is used.

use std::collections::BTreeSet;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use axum::http::{Request, StatusCode, header};
use axum::response::Response;
use iris_core::{
    AttachmentContent, AttachmentRef, AttachmentStore, AuditEntry, AuditEvent, AuditFilter,
    AuditLog, AuthorityGeneration, ClientId, ClockSkew, Contact, IngestBatch, IngestMutation,
    IngestScope, IngestScopeRegistration, IngestScopeRegistry, IngestStore, IngestedInboxReader,
    IrisError, Message, MessageKind, MintTokenRequest, PrincipalId, PrincipalRevocation,
    RecordOutcome, Result, Scope, ScopeSet, ScopedTokenAuthority, SourceGrantSet,
    StoredTokenRecord, Thread, TokenAuthorityError, TokenDigest, TokenGrants, TokenId, TokenState,
    ingested_contact, ingested_message, ingested_thread,
};
use iris_server::{
    AuthModeSetting, AuthSettings, IngestPublicationSettings, ScopedAuthSettings, SseSettings,
    create_app_with_auth_settings,
};
use iris_storage::LocalFsIngestStore;
use serde_json::json;
use tokio_stream::StreamExt;
use tower::ServiceExt;
use uuid::Uuid;

const SOURCE: &str = "alpha";
const SECRET: &str = "synthetic-ingest-secret";
const THREAD_ID: Uuid = Uuid::from_u128(0xbe09adb7_86f3_5103_bae5_0c48cbe1c908);
const THREAD_TWO_ID: Uuid = Uuid::from_u128(0x9a82edee_1c89_5373_be8d_b975041c612f);
const CONTACT_ID: Uuid = Uuid::from_u128(0xa591032d_6f5a_5c6e_be59_377375cdc581);
const MESSAGE_ID: Uuid = Uuid::from_u128(0x9cb25c41_f9c7_59bb_8b2c_73b3d7e2ebfc);
const MESSAGE_TWO_ID: Uuid = Uuid::from_u128(0x9678a45b_26d6_52af_bcdb_a543cd580d6d);

fn scope() -> IngestScope {
    IngestScope::new(SOURCE, "install-srv").unwrap()
}

fn registry() -> IngestScopeRegistry {
    IngestScopeRegistry::new(
        [IngestScopeRegistration {
            scope: scope(),
            registration_id: "reg-srv".into(),
        }],
        [],
    )
    .unwrap()
}

fn store(temp: &tempfile::TempDir) -> Arc<LocalFsIngestStore> {
    Arc::new(LocalFsIngestStore::new(temp.path(), registry()))
}
/// Records pushed through one paused subscription; above the 256 live queue
/// plus the 256-frame and 64-wire handoff buffers.
const OVERFLOW_RECORDS: u64 = 640;

// ---------------------------------------------------------------------------
// Synthetic infrastructure
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct NullStore;

#[async_trait]
impl AttachmentStore for NullStore {
    async fn store(&self, _content: AttachmentContent) -> Result<AttachmentRef> {
        Err(IrisError::Storage("null store".into()))
    }
    async fn get(&self, _id: &Uuid) -> Result<AttachmentContent> {
        Err(IrisError::NotFound("null store".into()))
    }
    async fn delete(&self, _id: &Uuid) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
struct NullAudit;

#[async_trait]
impl AuditLog for NullAudit {
    async fn record(&self, _event: AuditEvent) -> Result<AuditEntry> {
        unimplemented!("no audit event in synthetic publication acceptance")
    }
    async fn query(&self, _filter: &AuditFilter) -> Result<Vec<AuditEntry>> {
        Ok(Vec::new())
    }
    async fn verify_chain(&self) -> Result<bool> {
        Ok(true)
    }
    async fn record_once(
        &self,
        _provider: &str,
        _source_id: &str,
        _event: AuditEvent,
    ) -> Result<RecordOutcome> {
        unimplemented!("no audit event in synthetic publication acceptance")
    }
}

/// Synthetic durable authority for the publication acceptance app.
#[derive(Debug, Default)]
struct PublicationAuthority {
    records: std::sync::Mutex<Vec<StoredTokenRecord>>,
}

impl PublicationAuthority {
    const fn with_records(records: Vec<StoredTokenRecord>) -> Self {
        Self {
            records: std::sync::Mutex::new(records),
        }
    }
}

impl ScopedTokenAuthority for PublicationAuthority {
    fn mint(
        &self,
        _request: MintTokenRequest,
    ) -> std::result::Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("publication acceptance does not mint")
    }

    fn update_grants(
        &self,
        _token_id: &TokenId,
        _grants: TokenGrants,
    ) -> std::result::Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("publication acceptance does not change grants")
    }

    fn revoke_token(
        &self,
        _token_id: &TokenId,
        _revoked_at_unix: u64,
    ) -> std::result::Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("publication acceptance does not revoke")
    }

    fn revoke_principal(
        &self,
        _principal_id: &PrincipalId,
        _revoked_at_unix: u64,
    ) -> std::result::Result<PrincipalRevocation, TokenAuthorityError> {
        unimplemented!("publication acceptance does not revoke principals")
    }

    fn find_by_digest(
        &self,
        digest: TokenDigest,
    ) -> std::result::Result<Option<StoredTokenRecord>, TokenAuthorityError> {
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
        token_id: &TokenId,
    ) -> std::result::Result<Option<StoredTokenRecord>, TokenAuthorityError> {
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
    ) -> std::result::Result<AuthorityGeneration, TokenAuthorityError> {
        Ok(AuthorityGeneration::new(1))
    }
}

/// One synthetic token holding exactly the ingest and events scopes.
fn token_record() -> StoredTokenRecord {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock after the epoch")
        .as_secs();
    StoredTokenRecord {
        token_id: TokenId::new("TA-PUBLICATION").expect("token id"),
        digest: TokenDigest::of_secret(SECRET),
        principal_id: PrincipalId::new("P-PUBLICATION").expect("principal"),
        client_id: ClientId::new("C-PUBLICATION").expect("client"),
        label: None,
        scopes: ScopeSet::from_scopes([Scope::IngestWrite, Scope::EventsRead, Scope::MessagesRead]),
        source_grants: SourceGrantSet::all(),
        issued_at_unix: now.saturating_sub(100),
        expires_at_unix: now.saturating_add(3_600),
        revoked_at_unix: None,
        state: TokenState::Active,
        authority_generation: AuthorityGeneration::new(1),
        created_by: PrincipalId::new("OPS").expect("operator"),
        audit_correlation_id: Uuid::nil(),
    }
}

fn app_with(store: Arc<LocalFsIngestStore>, poll_ms: u64) -> axum::Router {
    let ingest: Arc<dyn IngestStore> = store;
    let auth = AuthSettings {
        mode: AuthModeSetting::ScopedTokens,
        scoped: Some(ScopedAuthSettings {
            authority: Arc::new(PublicationAuthority::with_records(vec![token_record()])),
            generation_floor: AuthorityGeneration::new(0),
            clock_skew: ClockSkew::ZERO,
        }),
    };
    create_app_with_auth_settings(
        Vec::new(),
        Arc::new(NullStore),
        Arc::new(NullAudit),
        Some(ingest),
        [SOURCE.to_owned()],
        SseSettings {
            heartbeat_interval: Duration::from_secs(30),
        },
        None,
        IngestPublicationSettings::new(Duration::from_millis(poll_ms))
            .expect("synthetic poll interval is valid"),
        Vec::new(),
        None,
        auth,
    )
}

fn contact() -> Contact {
    let contact = ingested_contact(
        &scope(),
        "actor-1",
        Some("Synthetic Actor".into()),
        None,
        json!({"synthetic": true}),
    )
    .unwrap();
    assert_eq!(contact.id, CONTACT_ID);
    contact
}

fn thread(id: Uuid, session_id: &str) -> Thread {
    let thread = ingested_thread(
        &scope(),
        session_id,
        Some(session_id.into()),
        vec![contact()],
        chrono::TimeZone::timestamp_opt(&chrono::Utc, 1_700_000_000, 0).unwrap(),
        json!({"synthetic": true}),
    )
    .unwrap();
    assert_eq!(thread.id, id);
    thread
}

fn message(id: Uuid, thread_id: Uuid, body: &str, timestamp: i64) -> Message {
    let (session_id, occurrence_id) = match id {
        MESSAGE_ID => ("chat-1", "m-1"),
        MESSAGE_TWO_ID => ("chat-2", "m-2"),
        other => panic!("no synthetic occurrence for {other}"),
    };
    assert_eq!(
        iris_core::ingested_thread_id(&scope(), session_id),
        thread_id
    );
    let message = ingested_message(
        &scope(),
        session_id,
        occurrence_id,
        contact(),
        MessageKind::Text,
        body.into(),
        Vec::new(),
        chrono::TimeZone::timestamp_opt(&chrono::Utc, timestamp, 0).unwrap(),
        false,
        json!({"synthetic": true}),
    )
    .unwrap();
    assert_eq!(message.id, id);
    message
}

fn batch(replay_key: &str, mutations: Vec<IngestMutation>) -> IngestBatch {
    IngestBatch {
        source: SOURCE.into(),
        installation_id: "install-srv".into(),
        replay_key: replay_key.into(),
        mutations,
        cursor: None,
        audit: None,
    }
}

fn seeded_batch(replay_key: &str) -> IngestBatch {
    batch(
        replay_key,
        vec![
            IngestMutation::UpsertContact(contact()),
            IngestMutation::UpsertThread(thread(THREAD_ID, "chat-1")),
            IngestMutation::AppendMessage(message(
                MESSAGE_ID,
                THREAD_ID,
                "committed ingest",
                1_700_000_000,
            )),
        ],
    )
}

fn ingest_request(value: &IngestBatch, authorized: bool) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/ingest")
        .header(header::CONTENT_TYPE, "application/json");
    if authorized {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {SECRET}"));
    }
    builder
        .body(Body::from(
            serde_json::to_vec(&serde_json::json!({"batch": value})).unwrap(),
        ))
        .unwrap()
}

async fn post_batch(app: &axum::Router, value: &IngestBatch, authorized: bool) -> Response {
    app.clone()
        .oneshot(ingest_request(value, authorized))
        .await
        .unwrap()
}

async fn response_json(response: Response) -> serde_json::Value {
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

// ---------------------------------------------------------------------------
// SSE frame reader
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct SseFrame {
    event: String,
    id: Option<String>,
    data: String,
}

struct SseReader {
    stream:
        Pin<Box<dyn tokio_stream::Stream<Item = std::result::Result<Bytes, axum::Error>> + Send>>,
    buffer: String,
}

impl SseReader {
    fn new(response: Response) -> Self {
        Self {
            stream: Box::pin(response.into_body().into_data_stream()),
            buffer: String::new(),
        }
    }

    async fn next_frame(&mut self, timeout: Duration) -> Option<SseFrame> {
        loop {
            if let Some(frame) = take_frame(&mut self.buffer) {
                return Some(frame);
            }
            match tokio::time::timeout(timeout, self.stream.next()).await {
                Err(_) | Ok(None) => return None,
                Ok(Some(Err(error))) => panic!("SSE body error: {error}"),
                Ok(Some(Ok(bytes))) => {
                    self.buffer.push_str(&String::from_utf8_lossy(&bytes));
                }
            }
        }
    }

    async fn expect_frame(&mut self, timeout: Duration) -> SseFrame {
        self.next_frame(timeout)
            .await
            .expect("expected an SSE frame before the timeout")
    }

    async fn expect_ready(&mut self, generation: u64) {
        let frame = self.expect_frame(Duration::from_secs(3)).await;
        assert_eq!(frame.event, "control", "first frame is the ready control");
        let data: serde_json::Value = serde_json::from_str(&frame.data).unwrap();
        assert_eq!(data["kind"], "ready");
        assert_eq!(data["registration_generation"], generation);
    }

    async fn expect_message(&mut self) -> (Option<String>, Message) {
        let frame = self.expect_frame(Duration::from_secs(3)).await;
        assert_eq!(frame.event, "message", "frame is a message event");
        let message: Message = serde_json::from_str(&frame.data).unwrap();
        (frame.id, message)
    }

    async fn assert_silent(&mut self, window: Duration) {
        if let Some(frame) = self.next_frame(window).await {
            panic!(
                "expected no further event, got event={} data={}",
                frame.event, frame.data
            );
        }
    }
}

fn take_frame(buffer: &mut String) -> Option<SseFrame> {
    loop {
        let boundary = buffer.find("\n\n")?;
        let raw = buffer[..boundary].to_owned();
        buffer.drain(..boundary + 2);
        let mut event = "message".to_owned();
        let mut id = None;
        let mut data_lines = Vec::new();
        for line in raw.lines() {
            if let Some(name) = line.strip_prefix("event: ") {
                name.clone_into(&mut event);
            } else if let Some(value) = line.strip_prefix("id: ") {
                id = Some(value.to_owned());
            } else if let Some(value) = line.strip_prefix("data: ") {
                data_lines.push(value.to_owned());
            }
        }
        if !data_lines.is_empty() {
            return Some(SseFrame {
                event,
                id,
                data: data_lines.join("\n"),
            });
        }
    }
}

async fn subscribe(app: &axum::Router, uri: &str) -> SseReader {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri)
                .header(header::AUTHORIZATION, format!("Bearer {SECRET}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE).unwrap(),
        "text/event-stream; charset=utf-8"
    );
    SseReader::new(response)
}

// ---------------------------------------------------------------------------
// Acceptance
// ---------------------------------------------------------------------------

#[tokio::test]
async fn subscribe_then_ingest_publishes_the_exact_committed_message() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let app = app_with(store, 50);
    let mut reader = subscribe(&app, "/v1/events").await;
    reader.expect_ready(0).await;

    let response = post_batch(&app, &seeded_batch("event-1"), true).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(response_json(response).await["outcome"], "applied");

    let (cursor, delivered) = reader.expect_message().await;
    assert!(cursor.is_some(), "message frame carries a broker cursor");
    assert_eq!(delivered.id, MESSAGE_ID);
    assert_eq!(delivered.thread_id, THREAD_ID);
    assert_eq!(delivered.body, "committed ingest");
    assert_eq!(delivered.source, SOURCE);
}

#[tokio::test]
async fn replay_conflict_unauthorized_and_failed_batches_emit_no_new_message() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let app = app_with(store, 50);
    let mut reader = subscribe(&app, "/v1/events").await;
    reader.expect_ready(0).await;

    assert_eq!(
        post_batch(&app, &seeded_batch("event-1"), true)
            .await
            .status(),
        StatusCode::CREATED
    );
    let (_, delivered) = reader.expect_message().await;
    assert_eq!(delivered.id, MESSAGE_ID);

    // Matching replay: successful no-op, no new event.
    let replay = post_batch(&app, &seeded_batch("event-1"), true).await;
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(response_json(replay).await["outcome"], "already_applied");
    reader.assert_silent(Duration::from_millis(400)).await;

    // Same replay key with different payload: conflict, no event.
    let conflicting = batch(
        "event-1",
        vec![IngestMutation::AppendMessage(message(
            MESSAGE_ID,
            THREAD_ID,
            "divergent payload",
            1_700_000_000,
        ))],
    );
    let response = post_batch(&app, &conflicting, true).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    reader.assert_silent(Duration::from_millis(400)).await;

    // Unauthorized batch: rejected before the store, no event.
    let response = post_batch(&app, &seeded_batch("event-2"), false).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    reader.assert_silent(Duration::from_millis(400)).await;

    // Failed transaction (immutable message conflict): no event.
    let failed = batch(
        "event-3",
        vec![IngestMutation::AppendMessage(message(
            MESSAGE_ID,
            THREAD_ID,
            "changed after commit",
            1_700_000_000,
        ))],
    );
    let response = post_batch(&app, &failed, true).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    reader.assert_silent(Duration::from_millis(400)).await;
}

#[tokio::test]
async fn thread_filter_and_multi_subscriber_fanout_are_exact() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let app = app_with(store, 50);
    let mut first = subscribe(&app, &format!("/v1/events?thread_id={THREAD_ID}")).await;
    first.expect_ready(0).await;
    let mut second = subscribe(&app, &format!("/v1/events?thread_id={THREAD_TWO_ID}")).await;
    second.expect_ready(0).await;
    let mut aggregate = subscribe(&app, "/v1/events").await;
    aggregate.expect_ready(0).await;

    let response = post_batch(
        &app,
        &batch(
            "event-1",
            vec![
                IngestMutation::UpsertContact(contact()),
                IngestMutation::UpsertThread(thread(THREAD_ID, "chat-1")),
                IngestMutation::UpsertThread(thread(THREAD_TWO_ID, "chat-2")),
                IngestMutation::AppendMessage(message(
                    MESSAGE_ID,
                    THREAD_ID,
                    "first thread",
                    1_700_000_000,
                )),
                IngestMutation::AppendMessage(message(
                    MESSAGE_TWO_ID,
                    THREAD_TWO_ID,
                    "second thread",
                    1_700_000_001,
                )),
            ],
        ),
        true,
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    let (_, first_message) = first.expect_message().await;
    assert_eq!(first_message.id, MESSAGE_ID);
    first.assert_silent(Duration::from_millis(300)).await;

    let (_, second_message) = second.expect_message().await;
    assert_eq!(second_message.id, MESSAGE_TWO_ID);
    second.assert_silent(Duration::from_millis(300)).await;

    let (_, aggregate_first) = aggregate.expect_message().await;
    let (_, aggregate_second) = aggregate.expect_message().await;
    assert_eq!(
        [aggregate_first.id, aggregate_second.id],
        [MESSAGE_ID, MESSAGE_TWO_ID]
    );
}

#[tokio::test]
async fn independent_process_ingest_is_published_without_http_writer_observation() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let app = app_with(store, 50);
    let mut reader = subscribe(&app, "/v1/events").await;
    reader.expect_ready(0).await;

    // Stand in for an independent CLI/MCP process sharing the same durable
    // store root: it writes the batch without touching this server's router.
    let writer = LocalFsIngestStore::new(temp.path(), registry());
    writer.apply_batch(seeded_batch("event-cli")).await.unwrap();

    let (_, delivered) = reader.expect_message().await;
    assert_eq!(delivered.id, MESSAGE_ID);
    assert_eq!(delivered.body, "committed ingest");
}

#[tokio::test]
async fn concurrent_commit_and_subscription_loses_no_committed_message() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let app = app_with(store.clone(), 50);
    let subscribe_request = Request::builder()
        .uri("/v1/events")
        .header(header::AUTHORIZATION, format!("Bearer {SECRET}"))
        .body(Body::empty())
        .unwrap();
    let ingest = ingest_request(&seeded_batch("event-1"), true);

    let (get_response, post_response) = tokio::join!(
        app.clone().oneshot(subscribe_request),
        app.clone().oneshot(ingest)
    );
    let get_response = get_response.unwrap();
    assert_eq!(get_response.status(), StatusCode::OK);
    assert_eq!(post_response.unwrap().status(), StatusCode::CREATED);

    let mut reader = SseReader::new(get_response);
    let mut saw_live = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        let Some(frame) = reader.next_frame(remaining).await else {
            break;
        };
        if frame.event == "message" {
            let message: Message = serde_json::from_str(&frame.data).unwrap();
            assert_eq!(message.id, MESSAGE_ID);
            saw_live = true;
            break;
        }
    }

    // The protocol permits a duplicate overlap; either the live handoff or the
    // durable reader (the recovery authority) must expose the exact commit.
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v2/messages/{THREAD_ID}?limit=200"))
                .header(header::AUTHORIZATION, format!("Bearer {SECRET}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let page = response_json(response).await;
    let ids: BTreeSet<String> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["id"].as_str().unwrap().to_owned())
        .collect();
    assert!(
        ids.contains(&MESSAGE_ID.to_string()),
        "durable snapshot must contain the committed message (live_seen={saw_live})"
    );
}

#[tokio::test]
async fn crash_after_commit_before_publish_is_reoffered_after_server_start() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    // A writer completed and then the process that would have published it
    // died. The durable commit exists before this server starts.
    store
        .apply_batch(seeded_batch("event-seeded"))
        .await
        .unwrap();

    let app = app_with(store, 500);
    let mut reader = subscribe(&app, "/v1/events").await;
    // Registration is active before the publisher's delayed first scan.
    reader.expect_ready(1).await;
    let (_, delivered) = reader.expect_message().await;
    assert_eq!(delivered.id, MESSAGE_ID);
}

#[tokio::test]
async fn restart_preserves_committed_history_through_the_durable_reader() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    {
        let app = app_with(store.clone(), 50);
        let response = post_batch(&app, &seeded_batch("event-1"), true).await;
        assert_eq!(response.status(), StatusCode::CREATED);
    }

    // A new process (new router, broker and publisher task) over the same
    // durable root reads the message through generated v2 HTTP, not SSE.
    let restarted = app_with(store, 50);
    let mut reader = subscribe(&restarted, "/v1/events").await;
    reader.expect_ready(1).await;

    let response = restarted
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v2/messages/{THREAD_ID}?limit=200"))
                .header(header::AUTHORIZATION, format!("Bearer {SECRET}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let page = response_json(response).await;
    assert!(page["snapshot"]["commit_generation"].as_u64().unwrap() >= 1);
    let items = page["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["id"], MESSAGE_ID.to_string());
    assert_eq!(items[0]["body"], "committed ingest");
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn full_handoff_queue_emits_overflow_and_a_new_snapshot_recovers_every_id() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp);
    let app = app_with(store.clone(), 20);
    let mut reader = subscribe(&app, &format!("/v1/events?thread_id={THREAD_ID}")).await;
    reader.expect_ready(0).await;

    // More records than the 256-message live queue (plus the bounded frame and
    // wire queues) while the client pauses reading its snapshot pages.
    let mut mutations = vec![
        IngestMutation::UpsertContact(contact()),
        IngestMutation::UpsertThread(thread(THREAD_ID, "chat-1")),
    ];
    let mut expected = BTreeSet::new();
    for index in 0..OVERFLOW_RECORDS {
        let occurrence = format!("overflow-{index}");
        let message = ingested_message(
            &scope(),
            "chat-1",
            &occurrence,
            contact(),
            MessageKind::Text,
            format!("overflow-{index}"),
            Vec::new(),
            chrono::TimeZone::timestamp_opt(
                &chrono::Utc,
                1_700_000_000 + i64::try_from(index).unwrap(),
                0,
            )
            .unwrap(),
            false,
            json!({"synthetic": true}),
        )
        .unwrap();
        expected.insert(message.id.to_string());
        mutations.push(IngestMutation::AppendMessage(message));
    }
    let response = post_batch(&app, &batch("event-overflow", mutations), true).await;
    assert_eq!(response.status(), StatusCode::CREATED);

    // Wait until the publisher has durably handed off the whole commit.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        if store.publication_checkpoint().await.unwrap() == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "publisher did not advance its checkpoint"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let mut delivered = 0_usize;
    let mut overflow = None;
    for _ in 0..(OVERFLOW_RECORDS + 10) {
        let Some(frame) = reader.next_frame(Duration::from_secs(10)).await else {
            break;
        };
        match frame.event.as_str() {
            "message" => {
                let message: Message = serde_json::from_str(&frame.data).unwrap();
                assert!(expected.contains(&message.id.to_string()));
                delivered += 1;
            }
            "control" => {
                let data: serde_json::Value = serde_json::from_str(&frame.data).unwrap();
                if data["kind"] == "inbox_live_buffer_overflow" {
                    overflow = Some(());
                    break;
                }
            }
            other => panic!("unexpected SSE event {other}"),
        }
    }
    assert!(
        overflow.is_some(),
        "expected inbox_live_buffer_overflow after {delivered} delivered records"
    );
    assert!(delivered > 0, "the partial handoff delivered some records");
    assert!(
        delivered < usize::try_from(OVERFLOW_RECORDS).unwrap(),
        "the overflow must have dropped queued records"
    );

    // Degraded recovery: a new durable snapshot pages every retained stable ID.
    let mut cursor: Option<String> = None;
    let mut recovered = BTreeSet::new();
    loop {
        let uri = cursor.as_ref().map_or_else(
            || format!("/v2/messages/{THREAD_ID}?limit=200"),
            |token| format!("/v2/messages/{THREAD_ID}?limit=200&cursor={token}"),
        );
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header(header::AUTHORIZATION, format!("Bearer {SECRET}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let page = response_json(response).await;
        for item in page["items"].as_array().unwrap() {
            recovered.insert(item["id"].as_str().unwrap().to_owned());
        }
        cursor = page["next_cursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(recovered, expected);
}
