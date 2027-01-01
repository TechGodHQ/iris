//! Generated-surface acceptance for the outbound-history outcome contract
//! (IRIS-129 T7/T9/T10).
//!
//! Every case drives the real generated HTTP `POST /messages/{thread_id}` (and
//! the MCP mount on the same router for parity) with deterministic synthetic
//! providers and the real local durable writer. Retained reads run against an
//! application with **zero** configured providers, proving the reader answers
//! from durable storage without a provider call.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use chrono::{TimeZone, Utc};
use iris_core::{
    AuditEntry, AuditEvent, AuditFilter, AuditLog, IngestBatch, IngestOutcome, IngestScope,
    IngestScopeRegistration, IngestScopeRegistry, IngestStore, IngestedInboxReader,
    IngestedInboxSnapshot, IrisError, MessageKind, MessageProvider, OutboundCapture,
    OutboundCaptureOutcome, OutboundCaptureWriter, RecordOutcome, RetainedError, RetainedQuery,
    RetainedQueryResult, ingested_message_id,
};
use iris_providers::mock::{MockProvider, MockSendMode};
use iris_server::{SseSettings, create_app_with_ingest_sse_and_api_token};
use iris_storage::{LocalFsIngestStore, LocalFsStore};
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

fn registry(scopes: &[(&str, &str)]) -> IngestScopeRegistry {
    IngestScopeRegistry::new(
        scopes
            .iter()
            .map(|(source, installation)| IngestScopeRegistration {
                scope: IngestScope::new(*source, *installation).expect("valid test scope"),
                registration_id: format!("reg-{source}-{installation}"),
            }),
        [],
    )
    .expect("valid test registry")
}

fn store(temp: &tempfile::TempDir, scopes: &[(&str, &str)]) -> Arc<LocalFsIngestStore> {
    Arc::new(LocalFsIngestStore::new(
        temp.path().join("ingest"),
        registry(scopes),
    ))
}

fn test_audit(temp: &tempfile::TempDir) -> Arc<dyn AuditLog> {
    Arc::new(iris_audit::LocalFsAuditLog::new(temp.path().join("audit")))
}

fn app(
    providers: Vec<Arc<dyn MessageProvider>>,
    audit: Arc<dyn AuditLog>,
    ingest: Option<Arc<dyn IngestStore>>,
    temp: &tempfile::TempDir,
) -> Router {
    create_app_with_ingest_sse_and_api_token(
        providers,
        Arc::new(LocalFsStore::new(temp.path().join("attachments"))),
        audit,
        ingest,
        [],
        BTreeMap::new(),
        SseSettings::default(),
        None,
    )
}

async fn call(app: &Router, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut request = Request::builder().method(method).uri(uri);
    if body.is_some() {
        request = request.header(header::CONTENT_TYPE, "application/json");
    }
    let request = request
        .body(body.map_or_else(Body::empty, |value| Body::from(value.to_string())))
        .expect("request builds");
    let response = app.clone().oneshot(request).await.expect("router responds");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body bytes");
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("response body is JSON")
    };
    (status, value)
}

async fn send(
    app: &Router,
    provider: &str,
    thread: &str,
    body: &str,
    attachments: Option<Value>,
) -> (StatusCode, Value) {
    let mut payload = json!({ "body": body, "provider": provider });
    if let Some(attachments) = attachments {
        payload["attachments"] = attachments;
    }
    call(
        app,
        Method::POST,
        &format!("/messages/{thread}"),
        Some(payload),
    )
    .await
}

fn failure_code(body: &Value) -> &str {
    body["error"].as_str().unwrap_or_else(|| {
        panic!("expected the shared OutboundSendFailure object with an `error` code: {body}")
    })
}

fn assert_failure(body: &Value, code: &str) {
    assert_eq!(failure_code(body), code, "{body}");
    assert_eq!(body["automatic_retry"], false, "{body}");
}

async fn retained_messages(app: &Router, thread_id: &str) -> Value {
    let (status, page) = call(
        app,
        Method::GET,
        &format!("/v2/messages/{thread_id}?limit=200"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    page
}

async fn retained_thread_id(app: &Router, source_id: &str) -> String {
    let (status, page) = call(app, Method::GET, "/v2/threads?limit=200", None).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    page["items"]
        .as_array()
        .expect("thread page items")
        .iter()
        .find(|thread| thread["metadata"]["session_id"] == source_id)
        .unwrap_or_else(|| panic!("retained thread {source_id} missing: {page}"))["id"]
        .as_str()
        .expect("thread id")
        .to_owned()
}

/// Reader-only application: no providers exist, so any provider I/O would be
/// impossible. A successful page therefore proves the retained read path is
/// durable-storage-only.
fn reader_only_app(temp: &tempfile::TempDir, ingest: Arc<dyn IngestStore>) -> Router {
    app(vec![], test_audit(temp), Some(ingest), temp)
}

#[tokio::test]
async fn generated_http_accepted_text_is_retained_and_read_without_providers() {
    let temp = tempfile::tempdir().unwrap();
    let audit = test_audit(&temp);
    let ingest = store(&temp, &[("mock", "mock.ops")]);
    let provider = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops")
            .with_occurrence_id("m-1"),
    );
    let live = app(
        vec![provider.clone()],
        audit.clone(),
        Some(ingest.clone()),
        &temp,
    );

    let (status, message) = send(&live, "mock.ops", "chat-7", "hello", None).await;
    assert_eq!(status, StatusCode::OK, "{message}");
    assert_eq!(message["body"], "hello");
    assert_eq!(message["source_id"], "m-1");
    assert_eq!(message["is_outbound"], true);

    // Drop the live application and provider entirely. The reader below has
    // no provider configured, so a returned record cannot come from one.
    drop(live);
    drop(provider);
    let reader = reader_only_app(&temp, ingest);
    let thread_id = retained_thread_id(&reader, "chat-7").await;
    let page = retained_messages(&reader, &thread_id).await;
    let items = page["items"].as_array().expect("message page items");
    assert_eq!(items.len(), 1, "{page}");
    assert_eq!(items[0]["body"], "hello");
    assert_eq!(items[0]["timestamp"], message["timestamp"]);
    assert_eq!(items[0]["is_outbound"], true);
    assert_eq!(items[0]["metadata"]["occurrence_id"], "m-1");
    assert_eq!(items[0]["metadata"]["session_id"], "chat-7");
    assert_eq!(page["snapshot"]["commit_generation"], 1);
}

#[tokio::test]
async fn generated_http_accepted_prefix_reports_structured_failure_and_keeps_prefix() {
    let temp = tempfile::tempdir().unwrap();
    let audit = test_audit(&temp);
    let ingest = store(&temp, &[("mock", "mock.prefix")]);
    let provider = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.prefix")
            .with_send_mode(MockSendMode::AcceptedPrefixThenRejected)
            .with_occurrence_id("m-1"),
    );
    let live = app(vec![provider], audit, Some(ingest.clone()), &temp);
    let attachments = json!([
        {"mime_type": "image/png", "filename": "first.png", "data_base64": "aGk="}
    ]);

    let (status, failure) = send(
        &live,
        "mock.prefix",
        "chat-7",
        "with attachment",
        Some(attachments),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{failure}");
    assert_failure(&failure, "outbound_partial_failure");
    let prefixes = failure["accepted_prefixes"]
        .as_array()
        .expect("accepted-prefix identities");
    assert_eq!(prefixes.len(), 1, "{failure}");
    assert_eq!(prefixes[0]["occurrence_id"], "m-1-prefix");
    assert_eq!(prefixes[0]["source"], "mock");
    assert_eq!(
        prefixes[0]["provider_instance"],
        IngestScope::new("mock", "mock.prefix")
            .unwrap()
            .provider_instance()
    );
    assert!(
        failure["later_failure"]
            .as_str()
            .unwrap()
            .contains("mock later request was rejected"),
        "{failure}"
    );

    let reader = reader_only_app(&temp, ingest);
    let thread_id = retained_thread_id(&reader, "chat-7").await;
    let page = retained_messages(&reader, &thread_id).await;
    let items = page["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{page}");
    assert_eq!(items[0]["metadata"]["occurrence_id"], "m-1-prefix");
    assert_eq!(items[0]["attachments"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn generated_http_ambiguous_outcome_has_reconciliation_and_no_record() {
    let temp = tempfile::tempdir().unwrap();
    let audit = test_audit(&temp);
    let ingest = store(&temp, &[("mock", "mock.ops")]);
    let provider = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops")
            .with_send_mode(MockSendMode::Ambiguous)
            .with_occurrence_id("m-1"),
    );
    let live = app(vec![provider], audit, Some(ingest.clone()), &temp);

    let (status, failure) = send(&live, "mock.ops", "chat-7", "uncertain", None).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{failure}");
    assert_failure(&failure, "outbound_ambiguous");
    assert_eq!(failure["reconciliation"]["source"], "mock");
    assert_eq!(
        failure["reconciliation"]["provider_instance"],
        IngestScope::new("mock", "mock.ops")
            .unwrap()
            .provider_instance()
    );
    assert_eq!(failure["reconciliation"]["thread_source_id"], "chat-7");
    assert_eq!(failure["reconciliation"]["occurrence_id"], "m-1");

    let reader = reader_only_app(&temp, ingest);
    let (status, page) = call(&reader, Method::GET, "/v2/threads?limit=200", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["items"].as_array().unwrap().len(), 0, "{page}");
}

#[tokio::test]
async fn generated_http_identity_conflict_is_typed_and_mutates_nothing() {
    let temp = tempfile::tempdir().unwrap();
    let audit = test_audit(&temp);
    let ingest = store(&temp, &[("mock", "mock.ops")]);
    let provider = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops")
            .with_occurrence_id("m-1"),
    );
    let live = app(vec![provider], audit, Some(ingest.clone()), &temp);

    let (status, first) = send(&live, "mock.ops", "chat-7", "first", None).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let (status, conflict) = send(&live, "mock.ops", "chat-7", "different", None).await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["automatic_retry"], false, "{conflict}");
    assert!(
        matches!(
            failure_code(&conflict),
            "outbound_identity_conflict" | "outbound_replay_conflict"
        ),
        "{conflict}"
    );
    assert_eq!(conflict["accepted"]["occurrence_id"], "m-1");
    assert_eq!(
        conflict["accepted"]["message_id"],
        ingested_message_id(
            &IngestScope::new("mock", "mock.ops").unwrap(),
            "chat-7",
            "m-1"
        )
        .to_string()
    );

    let reader = reader_only_app(&temp, ingest);
    let thread_id = retained_thread_id(&reader, "chat-7").await;
    let page = retained_messages(&reader, &thread_id).await;
    let items = page["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{page}");
    assert_eq!(items[0]["body"], "first");
}

#[derive(Debug)]
struct FailingIngestStore;

#[async_trait]
impl IngestedInboxReader for FailingIngestStore {
    async fn retained_page(&self, _query: RetainedQuery) -> iris_core::Result<RetainedQueryResult> {
        Err(RetainedError::StoreUnavailable("failing fixture".into()).into())
    }

    async fn ingested_snapshot(&self) -> iris_core::Result<IngestedInboxSnapshot> {
        Err(IrisError::Storage(
            "durable writer unavailable in fixture".into(),
        ))
    }
}

#[async_trait]
impl IngestStore for FailingIngestStore {
    async fn apply_batch(&self, _batch: IngestBatch) -> iris_core::Result<IngestOutcome> {
        Err(IrisError::Storage("failing fixture".into()))
    }

    fn scope_registration(&self, _scope: &IngestScope) -> iris_core::Result<String> {
        Ok("reg-failing".into())
    }
}

#[async_trait]
impl OutboundCaptureWriter for FailingIngestStore {
    async fn capture_outbound(
        &self,
        _capture: OutboundCapture,
    ) -> iris_core::Result<OutboundCaptureOutcome> {
        Err(IrisError::Storage("failing fixture".into()))
    }
}

#[tokio::test]
async fn generated_http_capture_failure_after_acceptance_is_explicit() {
    let temp = tempfile::tempdir().unwrap();
    let audit = test_audit(&temp);
    let provider = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops")
            .with_occurrence_id("m-1"),
    );
    let failing: Arc<dyn IngestStore> = Arc::new(FailingIngestStore);
    let live = app(vec![provider], audit, Some(failing), &temp);

    let (status, failure) = send(&live, "mock.ops", "chat-7", "accepted but lost", None).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{failure}");
    assert_failure(&failure, "outbound_capture_failed");
    let accepted = &failure["accepted"];
    assert_eq!(accepted["source"], "mock");
    assert_eq!(
        accepted["provider_instance"],
        IngestScope::new("mock", "mock.ops")
            .unwrap()
            .provider_instance()
    );
    assert_eq!(accepted["thread_source_id"], "chat-7");
    assert_eq!(accepted["occurrence_id"], "m-1");
    assert!(
        failure["reason"]
            .as_str()
            .unwrap()
            .contains("durable writer unavailable in fixture"),
        "{failure}"
    );
    // The identity is explicit but the record must not be claimed visible.
    assert_ne!(accepted["message_id"], Value::Null);
}

#[derive(Debug)]
struct FailingAudit;

#[async_trait]
impl AuditLog for FailingAudit {
    async fn record(&self, _event: AuditEvent) -> iris_core::Result<AuditEntry> {
        Err(IrisError::Storage(
            "audit backend unavailable in fixture".into(),
        ))
    }

    async fn query(&self, _filter: &AuditFilter) -> iris_core::Result<Vec<AuditEntry>> {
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
    ) -> iris_core::Result<RecordOutcome> {
        Err(IrisError::Storage(
            "audit backend unavailable in fixture".into(),
        ))
    }
}

#[tokio::test]
async fn generated_http_audit_failure_keeps_the_durable_message() {
    let temp = tempfile::tempdir().unwrap();
    let audit: Arc<dyn AuditLog> = Arc::new(FailingAudit);
    let ingest = store(&temp, &[("mock", "mock.ops")]);
    let provider = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops")
            .with_occurrence_id("m-1"),
    );
    let live = app(vec![provider], audit, Some(ingest.clone()), &temp);

    let (status, failure) = send(&live, "mock.ops", "chat-7", "auditless", None).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{failure}");
    assert_failure(&failure, "outbound_audit_failed");
    assert_eq!(failure["accepted"]["occurrence_id"], "m-1");
    assert_eq!(failure["commit_generation"], 1);
    assert!(
        failure["reason"]
            .as_str()
            .unwrap()
            .contains("audit backend unavailable in fixture"),
        "{failure}"
    );

    let reader = reader_only_app(&temp, ingest);
    let thread_id = retained_thread_id(&reader, "chat-7").await;
    let page = retained_messages(&reader, &thread_id).await;
    assert_eq!(page["items"].as_array().unwrap().len(), 1, "{page}");
    assert_eq!(page["items"][0]["body"], "auditless");
}

/// A deterministic send-capable provider whose accepted normalized message
/// carries one durable Iris attachment reference and one provider URL. The
/// production mock has no attachment store; this fixture exists so the honest
/// mixed-coverage contract is exercised through the real capture boundary.
#[derive(Debug)]
struct StaticSendProvider {
    instance_id: &'static str,
    message: iris_core::Message,
}

#[async_trait]
impl MessageProvider for StaticSendProvider {
    fn metadata(&self) -> &iris_core::ProviderMetadata {
        static METADATA: iris_core::ProviderMetadata = iris_core::ProviderMetadata {
            id: "synthetic",
            name: "Synthetic",
            capabilities: &[
                iris_core::ProviderCapability::SendMessages,
                iris_core::ProviderCapability::SendAttachments,
            ],
        };
        &METADATA
    }

    fn id(&self) -> &str {
        self.instance_id
    }

    async fn list_threads(
        &self,
        _limit: Option<u32>,
        _filter: &iris_core::ThreadFilter,
    ) -> iris_core::Result<Vec<iris_core::Thread>> {
        Ok(Vec::new())
    }

    async fn list_messages(
        &self,
        _thread_id: &str,
        _before: Option<chrono::DateTime<Utc>>,
        _limit: Option<u32>,
    ) -> iris_core::Result<Vec<iris_core::Message>> {
        Ok(Vec::new())
    }

    async fn list_contacts(
        &self,
        _limit: Option<u32>,
    ) -> iris_core::Result<Vec<iris_core::Contact>> {
        Ok(Vec::new())
    }

    async fn send_message(
        &self,
        _thread_id: &str,
        _message: &iris_core::OutboundMessage,
    ) -> iris_core::Result<iris_core::Message> {
        Ok(self.message.clone())
    }
}

fn synthetic_accepted_message() -> iris_core::Message {
    let timestamp = Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap();
    let sender = iris_core::Contact {
        id: Uuid::from_u128(0x5e),
        source: "synthetic".into(),
        provider_instance: Some("synthetic.ops".into()),
        source_id: "owner".into(),
        display_name: Some("Owner".into()),
        avatar_url: None,
        metadata: Value::Null,
    };
    iris_core::Message {
        id: Uuid::from_u128(0x6e),
        thread_id: Uuid::from_u128(0x7e),
        source: "synthetic".into(),
        source_id: "m-attach".into(),
        sender,
        kind: MessageKind::Image,
        body: "with two attachments".into(),
        attachments: vec![
            iris_core::Attachment {
                id: Uuid::from_u128(0x8e),
                mime_type: "image/png".into(),
                url: "iris://attachment/00000000-0000-0000-0000-00000000008e".into(),
                filename: Some("owned.png".into()),
                size: Some(3),
            },
            iris_core::Attachment {
                id: Uuid::from_u128(0x9e),
                mime_type: "image/jpeg".into(),
                url: "https://example.invalid/provided.jpg".into(),
                filename: None,
                size: None,
            },
        ],
        timestamp,
        is_outbound: true,
        metadata: Value::Null,
    }
}

#[tokio::test]
async fn generated_http_attachment_coverage_is_honest_and_download_free() {
    let temp = tempfile::tempdir().unwrap();
    let audit = test_audit(&temp);
    let ingest = store(&temp, &[("synthetic", "synthetic.ops")]);
    let provider = Arc::new(StaticSendProvider {
        instance_id: "synthetic.ops",
        message: synthetic_accepted_message(),
    });
    let live = app(vec![provider], audit, Some(ingest.clone()), &temp);
    let (status, message) = send(
        &live,
        "synthetic.ops",
        "chat-7",
        "with two attachments",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{message}");
    assert_eq!(message["attachments"].as_array().unwrap().len(), 2);

    let reader = reader_only_app(&temp, ingest);
    let thread_id = retained_thread_id(&reader, "chat-7").await;
    let page = retained_messages(&reader, &thread_id).await;
    let items = page["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{page}");
    assert_eq!(page["coverage"]["attachment_content"], "mixed", "{page}");
    assert_eq!(
        items[0]["attachments"][0]["url"],
        "iris://attachment/00000000-0000-0000-0000-00000000008e"
    );
    assert_eq!(
        items[0]["attachments"][1]["url"],
        "https://example.invalid/provided.jpg"
    );
}

#[tokio::test]
async fn generated_http_same_type_instances_and_equal_bodies_stay_distinct() {
    let temp = tempfile::tempdir().unwrap();
    let audit = test_audit(&temp);
    let ingest = store(&temp, &[("mock", "mock.ops-a"), ("mock", "mock.ops-b")]);
    let ops_a = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops-a")
            .with_occurrence_id("m-1"),
    );
    let ops_b = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops-b")
            .with_occurrence_id("m-1"),
    );
    let live = app(vec![ops_a, ops_b], audit, Some(ingest.clone()), &temp);

    let (status, a) = send(&live, "mock.ops-a", "chat-7", "same", None).await;
    assert_eq!(status, StatusCode::OK, "{a}");
    let (status, b) = send(&live, "mock.ops-b", "chat-7", "same", None).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_ne!(a["thread_id"], b["thread_id"]);
    assert_ne!(a["id"], b["id"]);

    let reader = reader_only_app(&temp, ingest);
    let (status, thread_page) = call(&reader, Method::GET, "/v2/threads?limit=200", None).await;
    assert_eq!(status, StatusCode::OK);
    let items = thread_page["items"].as_array().unwrap();
    assert_eq!(items.len(), 2, "{thread_page}");
    let instances: Vec<&str> = items
        .iter()
        .filter_map(|thread| thread["metadata"]["installation_id"].as_str())
        .collect();
    assert!(instances.contains(&"mock.ops-a"), "{thread_page}");
    assert!(instances.contains(&"mock.ops-b"), "{thread_page}");
    for thread in items {
        let page = retained_messages(&reader, thread["id"].as_str().unwrap()).await;
        assert_eq!(page["items"].as_array().unwrap().len(), 1, "{page}");
    }

    // Equal bodies with distinct occurrence identities remain two records.
    let temp2 = tempfile::tempdir().unwrap();
    let audit2 = test_audit(&temp2);
    let ingest2 = store(&temp2, &[("mock", "mock.ops")]);
    // No occurrence override: the mock derives a distinct stable occurrence
    // identity per accepted send while the body and timestamp stay equal.
    let provider2 = Arc::new(
        MockProvider::with_audit(audit2.clone())
            .with_instance_id("mock.ops")
            .with_send_timestamp(Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap()),
    );
    let live2 = app(vec![provider2], audit2, Some(ingest2.clone()), &temp2);
    let (status, one) = send(&live2, "mock.ops", "chat-7", "same", None).await;
    assert_eq!(status, StatusCode::OK, "{one}");
    let (status, two) = send(&live2, "mock.ops", "chat-7", "same", None).await;
    assert_eq!(status, StatusCode::OK, "{two}");
    assert_ne!(one["source_id"], two["source_id"]);
    let reader2 = reader_only_app(&temp2, ingest2);
    let equal_body_thread = retained_thread_id(&reader2, "chat-7").await;
    let page = retained_messages(&reader2, &equal_body_thread).await;
    assert_eq!(page["items"].as_array().unwrap().len(), 2, "{page}");
}

#[tokio::test]
async fn generated_http_source_echo_is_idempotent() {
    let temp = tempfile::tempdir().unwrap();
    let audit = test_audit(&temp);
    let ingest = store(&temp, &[("mock", "mock.ops")]);
    let provider = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops")
            .with_send_timestamp(Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap())
            .with_occurrence_id("m-1"),
    );
    let live = app(vec![provider], audit, Some(ingest.clone()), &temp);

    let (status, first) = send(&live, "mock.ops", "chat-7", "echo", None).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let (status, second) = send(&live, "mock.ops", "chat-7", "echo", None).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(first["source_id"], second["source_id"]);
    assert_eq!(first["body"], second["body"]);

    let reader = reader_only_app(&temp, ingest);
    let thread_id = retained_thread_id(&reader, "chat-7").await;
    let page = retained_messages(&reader, &thread_id).await;
    assert_eq!(page["items"].as_array().unwrap().len(), 1, "{page}");
    assert_eq!(page["snapshot"]["commit_generation"], 1);
}

#[tokio::test]
async fn generated_http_paging_snapshot_is_immutable_under_new_sends() {
    let temp = tempfile::tempdir().unwrap();
    let audit = test_audit(&temp);
    let ingest = store(&temp, &[("mock", "mock.ops")]);
    let provider = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops")
            .with_send_timestamp(Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap())
            .with_occurrence_id("m-1"),
    );
    let live = app(vec![provider], audit.clone(), Some(ingest.clone()), &temp);
    let (status, first) = send(&live, "mock.ops", "chat-7", "one", None).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let provider2 = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops")
            .with_send_timestamp(Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 1).unwrap())
            .with_occurrence_id("m-2"),
    );
    let live2 = app(vec![provider2], audit.clone(), Some(ingest.clone()), &temp);
    let (status, second) = send(&live2, "mock.ops", "chat-7", "two", None).await;
    assert_eq!(status, StatusCode::OK, "{second}");

    let reader = reader_only_app(&temp, ingest.clone());
    let thread_id = retained_thread_id(&reader, "chat-7").await;
    let (status, page) = call(
        &reader,
        Method::GET,
        &format!("/v2/messages/{thread_id}?limit=1"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    let cursor = page["next_cursor"]
        .as_str()
        .expect("two committed messages must yield a next cursor")
        .to_owned();
    let page_generation = page["snapshot"]["commit_generation"].clone();

    // A new accepted send commits a new generation; the open page sequence is
    // still bound to its original snapshot and cursor.
    let provider3 = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops")
            .with_send_timestamp(Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 2).unwrap())
            .with_occurrence_id("m-3"),
    );
    let live3 = app(vec![provider3], audit, Some(ingest.clone()), &temp);
    let (status, third) = send(&live3, "mock.ops", "chat-7", "three", None).await;
    assert_eq!(status, StatusCode::OK, "{third}");

    let (status, continued) = call(
        &reader,
        Method::GET,
        &format!("/v2/messages/{thread_id}?limit=1&cursor={cursor}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{continued}");
    assert_eq!(continued["snapshot"]["commit_generation"], page_generation);
    assert_eq!(
        continued["items"].as_array().unwrap().len(),
        1,
        "{continued}"
    );
    assert_eq!(continued["items"][0]["body"], "two");

    let (status, fresh) = call(
        &reader,
        Method::GET,
        &format!("/v2/messages/{thread_id}?limit=200"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fresh}");
    assert_eq!(fresh["items"].as_array().unwrap().len(), 3, "{fresh}");
    assert!(
        fresh["snapshot"]["commit_generation"].as_u64().unwrap()
            > page_generation.as_u64().unwrap()
    );
}

#[tokio::test]
async fn generated_http_captured_thread_is_not_routable_to_send() {
    let temp = tempfile::tempdir().unwrap();
    let audit = test_audit(&temp);
    let ingest = store(&temp, &[("mock", "mock.ops")]);
    let provider = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops")
            .with_occurrence_id("m-1"),
    );
    let live = app(vec![provider.clone()], audit, Some(ingest.clone()), &temp);
    let (status, message) = send(&live, "mock.ops", "chat-7", "not sendable", None).await;
    assert_eq!(status, StatusCode::OK, "{message}");
    let retained_thread = message["thread_id"].as_str().unwrap().to_owned();
    // The provider itself exposes a random `thread-1` id, never the retained
    // canonical id, so ownership discovery cannot guess it.
    let sends_before = provider.recorded_sends().unwrap().len();

    let (status, failure) = call(
        &live,
        Method::POST,
        &format!("/messages/{retained_thread}"),
        Some(json!({"body": "must not dispatch"})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{failure}");
    assert!(
        failure["error"]
            .as_str()
            .unwrap()
            .contains("thread not found"),
        "{failure}"
    );
    assert_eq!(provider.recorded_sends().unwrap().len(), sends_before);
}

// ── MCP parity on the same generated operation ────────────────────────────

async fn mcp_tool_call(app: &Router, name: &str, arguments: Value) -> Value {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": name,
            "arguments": arguments,
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {}
            }
        }
    });
    let request = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2026-07-28")
        .header("Mcp-Method", "tools/call")
        .header("Mcp-Name", name)
        .body(Body::from(body.to_string()))
        .expect("MCP request builds");
    let response = app.clone().oneshot(request).await.expect("MCP responds");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    serde_json::from_slice(&bytes).expect("MCP body is JSON")
}

fn mcp_error_payload(response: &Value) -> Value {
    assert_eq!(response["result"]["isError"], true, "{response}");
    let text = response["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("MCP error content text: {response}"));
    serde_json::from_str(text)
        .unwrap_or_else(|error| panic!("MCP error payload JSON: {error}: {text}"))
}

#[tokio::test]
async fn mcp_send_failure_payload_matches_generated_http() {
    // Accepted prefix: identical deterministic identities from both surfaces.
    let temp = tempfile::tempdir().unwrap();
    let audit = test_audit(&temp);
    let ingest = store(&temp, &[("mock", "mock.prefix")]);
    let provider = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.prefix")
            .with_send_mode(MockSendMode::AcceptedPrefixThenRejected)
            .with_occurrence_id("m-1"),
    );
    let router = app(vec![provider], audit, Some(ingest), &temp);
    let attachments = json!([
        {"mime_type": "image/png", "filename": "first.png", "data_base64": "aGk="}
    ]);
    let (http_status, http_failure) = send(
        &router,
        "mock.prefix",
        "chat-7",
        "with attachment",
        Some(attachments.clone()),
    )
    .await;
    assert_eq!(http_status, StatusCode::BAD_GATEWAY, "{http_failure}");

    let temp_mcp = tempfile::tempdir().unwrap();
    let audit_mcp = test_audit(&temp_mcp);
    let ingest_mcp = store(&temp_mcp, &[("mock", "mock.prefix")]);
    let provider_mcp = Arc::new(
        MockProvider::with_audit(audit_mcp.clone())
            .with_instance_id("mock.prefix")
            .with_send_mode(MockSendMode::AcceptedPrefixThenRejected)
            .with_occurrence_id("m-1"),
    );
    let router_mcp = app(vec![provider_mcp], audit_mcp, Some(ingest_mcp), &temp_mcp);
    let mcp = mcp_tool_call(
        &router_mcp,
        "send_message",
        json!({
            "thread_id": "chat-7",
            "body": "with attachment",
            "provider": "mock.prefix",
            "attachments": attachments
        }),
    )
    .await;
    let mcp_failure = mcp_error_payload(&mcp);
    assert_eq!(mcp_failure["error"], http_failure["error"]);
    assert_eq!(
        mcp_failure["accepted_prefixes"],
        http_failure["accepted_prefixes"]
    );
    assert_eq!(mcp_failure["later_failure"], http_failure["later_failure"]);
    assert_eq!(mcp_failure["automatic_retry"], false);

    // Ambiguity carries the same reconciliation key on both surfaces.
    let temp2 = tempfile::tempdir().unwrap();
    let audit2 = test_audit(&temp2);
    let ingest2 = store(&temp2, &[("mock", "mock.ops")]);
    let provider2 = Arc::new(
        MockProvider::with_audit(audit2.clone())
            .with_instance_id("mock.ops")
            .with_send_mode(MockSendMode::Ambiguous)
            .with_occurrence_id("m-1"),
    );
    let router2 = app(vec![provider2], audit2, Some(ingest2), &temp2);
    let (_, http_ambiguous) = send(&router2, "mock.ops", "chat-7", "uncertain", None).await;

    let temp3 = tempfile::tempdir().unwrap();
    let audit3 = test_audit(&temp3);
    let ingest3 = store(&temp3, &[("mock", "mock.ops")]);
    let provider3 = Arc::new(
        MockProvider::with_audit(audit3.clone())
            .with_instance_id("mock.ops")
            .with_send_mode(MockSendMode::Ambiguous)
            .with_occurrence_id("m-1"),
    );
    let router3 = app(vec![provider3], audit3, Some(ingest3), &temp3);
    let mcp3 = mcp_tool_call(
        &router3,
        "send_message",
        json!({"thread_id": "chat-7", "body": "uncertain", "provider": "mock.ops"}),
    )
    .await;
    let mcp_ambiguous = mcp_error_payload(&mcp3);
    assert_eq!(mcp_ambiguous["error"], http_ambiguous["error"]);
    assert_eq!(
        mcp_ambiguous["reconciliation"],
        http_ambiguous["reconciliation"]
    );
}

#[tokio::test]
async fn mcp_acceptance_matches_http_for_accepted_text() {
    let temp = tempfile::tempdir().unwrap();
    let audit = test_audit(&temp);
    let ingest = store(&temp, &[("mock", "mock.ops")]);
    let provider = Arc::new(
        MockProvider::with_audit(audit.clone())
            .with_instance_id("mock.ops")
            .with_occurrence_id("m-1"),
    );
    let router = app(vec![provider], audit, Some(ingest), &temp);
    let mcp = mcp_tool_call(
        &router,
        "send_message",
        json!({"thread_id": "chat-7", "body": "via mcp", "provider": "mock.ops"}),
    )
    .await;
    assert_eq!(mcp["result"]["resultType"], "complete", "{mcp}");
    let message = &mcp["result"]["structuredContent"];
    assert_eq!(message["body"], "via mcp");
    assert_eq!(message["source_id"], "m-1");
    assert_eq!(message["is_outbound"], true);
}
