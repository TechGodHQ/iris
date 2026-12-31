//! Outbound send/capture acceptance tests for the shared producer helper.
//!
//! These exercise the five ticket scenarios through the same
//! `iris_providers::capture::send_message_and_capture` entry point the server,
//! compiled CLI and MCP call, using deterministic mock providers and the real
//! local durable writer.

use std::sync::Arc;

use async_trait::async_trait;
use iris_core::{
    AuditEntry, AuditEvent, AuditFilter, AuditLog, IngestBatch, IngestOutcome, IngestScope,
    IngestScopeRegistration, IngestScopeRegistry, IngestStore, IngestedInboxReader,
    IngestedInboxSnapshot, IrisError, OutboundAttachment, OutboundCapture, OutboundCaptureOutcome,
    OutboundCaptureWriter, OutboundMessage, RecordOutcome, RetainedError, RetainedQuery,
    RetainedQueryResult,
};
use iris_providers::capture::{SendCaptureError, send_message_and_capture};
use iris_providers::mock::{MockProvider, MockSendMode};
use iris_storage::LocalFsIngestStore;
use tempfile::TempDir;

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

fn store(temp: &TempDir, scopes: &[(&str, &str)]) -> LocalFsIngestStore {
    LocalFsIngestStore::new(temp.path(), registry(scopes))
}

fn outbound(body: &str, attachments: Vec<OutboundAttachment>) -> OutboundMessage {
    OutboundMessage {
        body: body.to_owned(),
        subject: None,
        html: None,
        attachments,
    }
}

fn attachment(name: &str) -> OutboundAttachment {
    OutboundAttachment::Bytes {
        mime_type: "image/png".to_owned(),
        filename: Some(name.to_owned()),
        bytes: vec![1, 2, 3],
    }
}

async fn snapshot(store: &LocalFsIngestStore) -> IngestedInboxSnapshot {
    store.ingested_snapshot().await.expect("snapshot")
}

#[tokio::test]
async fn accepted_text_is_retained_after_external_acceptance() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp, &[("mock", "mock.ops")]);
    let provider = MockProvider::new().with_instance_id("mock.ops");
    let message = send_message_and_capture(
        &provider,
        Some(&store),
        "thread-1",
        &outbound("hello", vec![]),
    )
    .await
    .expect("accepted send");

    let committed = snapshot(&store).await;
    assert_eq!(committed.messages.len(), 1);
    let retained = &committed.messages[0];
    assert_eq!(retained.body, "hello");
    assert_eq!(retained.timestamp, message.timestamp);
    assert!(retained.is_outbound);
    assert_eq!(retained.metadata["occurrence_id"], "thread-1-sent-1");
    assert_eq!(committed.threads.len(), 1);
    assert_eq!(committed.threads[0].last_message_at, message.timestamp);
}

#[tokio::test]
async fn accepted_attachment_prefix_survives_later_rejection() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp, &[("mock", "mock.prefix")]);
    let provider = MockProvider::new()
        .with_instance_id("mock.prefix")
        .with_send_mode(MockSendMode::AcceptedPrefixThenRejected)
        .with_occurrence_id("m-1");
    let error = send_message_and_capture(
        &provider,
        Some(&store),
        "chat-7",
        &outbound("with attachment", vec![attachment("first.png")]),
    )
    .await
    .expect_err("later request failure must be reported");

    assert!(matches!(error, SendCaptureError::PostAcceptance(_)));
    assert_eq!(error.code(), "outbound_partial_failure");
    let text = error.to_string();
    assert!(text.contains("mock later request was rejected"), "{text}");

    let committed = snapshot(&store).await;
    assert_eq!(committed.messages.len(), 1);
    let retained = &committed.messages[0];
    assert_eq!(retained.metadata["occurrence_id"], "m-1-prefix");
    assert_eq!(retained.attachments.len(), 1);
}

#[tokio::test]
async fn ambiguous_later_request_keeps_the_accepted_prefix() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp, &[("mock", "mock.ambiguous-prefix")]);
    let provider = MockProvider::new()
        .with_instance_id("mock.ambiguous-prefix")
        .with_send_mode(MockSendMode::AcceptedPrefixThenAmbiguous)
        .with_occurrence_id("m-1");
    let error = send_message_and_capture(
        &provider,
        Some(&store),
        "chat-7",
        &outbound("with attachment", vec![attachment("first.png")]),
    )
    .await
    .expect_err("ambiguous later request must be reported");

    assert_eq!(error.code(), "outbound_ambiguous");
    assert!(
        error
            .to_string()
            .contains("mock later request outcome is unknown")
    );
    let committed = snapshot(&store).await;
    assert_eq!(committed.messages.len(), 1);
    assert_eq!(
        committed.messages[0].metadata["occurrence_id"],
        "m-1-prefix"
    );
}

#[derive(Debug)]
struct FailingCaptureStore;

#[async_trait]
impl IngestedInboxReader for FailingCaptureStore {
    async fn retained_page(&self, _query: RetainedQuery) -> iris_core::Result<RetainedQueryResult> {
        Err(RetainedError::StoreUnavailable("simulated unavailable store".to_owned()).into())
    }

    async fn ingested_snapshot(&self) -> iris_core::Result<IngestedInboxSnapshot> {
        Err(RetainedError::StoreUnavailable("simulated unavailable store".to_owned()).into())
    }
}

#[async_trait]
impl OutboundCaptureWriter for FailingCaptureStore {
    async fn capture_outbound(
        &self,
        _capture: OutboundCapture,
    ) -> iris_core::Result<OutboundCaptureOutcome> {
        Err(IrisError::Storage(
            "simulated durable capture failure".to_owned(),
        ))
    }
}

#[async_trait]
impl IngestStore for FailingCaptureStore {
    async fn apply_batch(&self, _batch: IngestBatch) -> iris_core::Result<IngestOutcome> {
        Err(IrisError::Storage(
            "simulated durable capture failure".to_owned(),
        ))
    }

    fn scope_registration(&self, _scope: &IngestScope) -> iris_core::Result<String> {
        Ok("reg-simulated".to_owned())
    }
}

#[tokio::test]
async fn capture_failure_after_external_acceptance_is_explicit() {
    let provider = MockProvider::new().with_instance_id("mock.failing");
    let error = send_message_and_capture(
        &provider,
        Some(&FailingCaptureStore),
        "thread-1",
        &outbound("accepted but not durable", vec![]),
    )
    .await
    .expect_err("capture failure must be reported");

    assert_eq!(error.code(), "outbound_capture_failed");
    assert!(error.to_string().contains("simulated unavailable store"));
    assert!(error.rejection().is_none());
}

#[derive(Debug)]
struct FailingAudit;

#[async_trait]
impl AuditLog for FailingAudit {
    async fn record(&self, _event: AuditEvent) -> iris_core::Result<AuditEntry> {
        Err(IrisError::Storage(
            "simulated audit append failure".to_owned(),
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
            "simulated audit append failure".to_owned(),
        ))
    }
}

#[tokio::test]
async fn audit_failure_after_durable_capture_keeps_the_message() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp, &[("mock", "mock.audit")]);
    let provider = MockProvider::with_audit(Arc::new(FailingAudit)).with_instance_id("mock.audit");
    let error = send_message_and_capture(
        &provider,
        Some(&store),
        "thread-1",
        &outbound("audit will fail", vec![]),
    )
    .await
    .expect_err("audit failure must be reported");

    assert_eq!(error.code(), "outbound_audit_failed");
    assert!(error.to_string().contains("simulated audit append failure"));
    let committed = snapshot(&store).await;
    assert_eq!(committed.messages.len(), 1);
    assert_eq!(committed.messages[0].body, "audit will fail");
}

#[tokio::test]
async fn ambiguous_single_send_creates_no_retained_record() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp, &[("mock", "mock.ambiguous")]);
    let provider = MockProvider::new()
        .with_instance_id("mock.ambiguous")
        .with_send_mode(MockSendMode::Ambiguous)
        .with_occurrence_id("m-1");
    let error = send_message_and_capture(
        &provider,
        Some(&store),
        "thread-1",
        &outbound("who knows", vec![]),
    )
    .await
    .expect_err("ambiguous outcome must be reported");

    assert_eq!(error.code(), "outbound_ambiguous");
    assert!(!error.automatic_retry());
    let committed = snapshot(&store).await;
    assert_eq!(committed.messages.len(), 0);
}

#[tokio::test]
async fn source_echo_is_idempotent_and_configured_instances_stay_isolated() {
    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp, &[("mock", "mock.ops-a"), ("mock", "mock.ops-b")]);
    let timestamp = chrono::Utc::now();
    let first = MockProvider::new()
        .with_instance_id("mock.ops-a")
        .with_occurrence_id("m-1")
        .with_send_timestamp(timestamp);
    let second = MockProvider::new()
        .with_instance_id("mock.ops-b")
        .with_occurrence_id("m-1")
        .with_send_timestamp(timestamp);

    send_message_and_capture(&first, Some(&store), "chat-7", &outbound("echo", vec![]))
        .await
        .expect("first capture");
    send_message_and_capture(&first, Some(&store), "chat-7", &outbound("echo", vec![]))
        .await
        .expect("matching echo is idempotent");
    send_message_and_capture(&second, Some(&store), "chat-7", &outbound("echo", vec![]))
        .await
        .expect("second instance capture");

    let committed = snapshot(&store).await;
    assert_eq!(
        committed.messages.len(),
        2,
        "one record for the echo, one for the colliding other instance"
    );
    let instances = committed
        .threads
        .iter()
        .map(|thread| thread.provider_instance.clone().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(instances.len(), 2);
    assert_ne!(instances[0], instances[1]);
}

#[tokio::test]
async fn colliding_occurrence_ids_in_distinct_threads_are_both_retained() {
    use chrono::TimeZone;

    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp, &[("mock", "mock.collide")]);
    let timestamp = chrono::Utc
        .with_ymd_and_hms(2026, 12, 31, 12, 0, 0)
        .unwrap();
    let provider = MockProvider::new()
        .with_instance_id("mock.collide")
        .with_occurrence_id("m-1")
        .with_send_timestamp(timestamp);

    send_message_and_capture(
        &provider,
        Some(&store),
        "chat-a",
        &outbound("first", vec![]),
    )
    .await
    .expect("first thread capture");
    send_message_and_capture(
        &provider,
        Some(&store),
        "chat-b",
        &outbound("second", vec![]),
    )
    .await
    .expect("a colliding occurrence id in a distinct thread must not replay-conflict");

    let committed = snapshot(&store).await;
    assert_eq!(
        committed.messages.len(),
        2,
        "both accepted occurrences stay retained"
    );
    let mut bodies = committed
        .messages
        .iter()
        .map(|message| message.body.as_str())
        .collect::<Vec<_>>();
    bodies.sort_unstable();
    assert_eq!(bodies, ["first", "second"]);
    let mut thread_ids = committed
        .messages
        .iter()
        .map(|message| message.thread_id)
        .collect::<Vec<_>>();
    thread_ids.sort_unstable();
    thread_ids.dedup();
    assert_eq!(
        thread_ids.len(),
        2,
        "threads keep distinct canonical records"
    );
    assert_eq!(committed.threads.len(), 2);
    for thread in &committed.threads {
        assert_eq!(thread.last_message_at, timestamp);
    }
}

#[tokio::test]
async fn out_of_order_capture_does_not_regress_the_thread_timestamp() {
    use chrono::TimeZone;

    let temp = tempfile::tempdir().unwrap();
    let store = store(&temp, &[("mock", "mock.order")]);
    let newer = chrono::Utc
        .with_ymd_and_hms(2026, 12, 31, 12, 0, 0)
        .unwrap();
    let older = chrono::Utc
        .with_ymd_and_hms(2026, 12, 31, 11, 0, 0)
        .unwrap();
    let newer_provider = MockProvider::new()
        .with_instance_id("mock.order")
        .with_occurrence_id("m-newer")
        .with_send_timestamp(newer);
    let older_provider = MockProvider::new()
        .with_instance_id("mock.order")
        .with_occurrence_id("m-older")
        .with_send_timestamp(older);

    send_message_and_capture(
        &newer_provider,
        Some(&store),
        "chat-7",
        &outbound("newer", vec![]),
    )
    .await
    .expect("newer capture");
    send_message_and_capture(
        &older_provider,
        Some(&store),
        "chat-7",
        &outbound("older", vec![]),
    )
    .await
    .expect("out-of-order capture");

    let committed = snapshot(&store).await;
    assert_eq!(committed.messages.len(), 2);
    assert_eq!(committed.threads.len(), 1);
    assert_eq!(
        committed.threads[0].last_message_at, newer,
        "a later capture with an older accepted timestamp must not move the thread backwards"
    );
}
