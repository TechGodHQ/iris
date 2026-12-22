//! Compiled-CLI acceptance for COD-494 independent-process publication.
//!
//! The `iris ingest-batch` process writes a durable ingest transaction through
//! the shared store without touching the server's router. A separately
//! constructed server over the same root must publish that commit to its
//! generated SSE stream through the durable scanner.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use axum::http::{Request, StatusCode, header};
use axum::response::Response;
use iris_core::{
    AttachmentContent, AttachmentRef, AttachmentStore, AuditEntry, AuditEvent, AuditFilter,
    AuditLog, Contact, IngestBatch, IngestMutation, IngestStore, IrisError, Message, MessageKind,
    RecordOutcome, Result, Thread,
};
use iris_server::{
    IngestPublicationSettings, SseSettings, create_app_with_ingest_sse_api_token_and_publication,
};
use iris_storage::LocalFsIngestStore;
use serde_json::json;
use tokio::process::Command;
use tokio_stream::StreamExt;
use tower::ServiceExt;
use uuid::Uuid;

const SECRET: &str = "synthetic-cli-secret";
const THREAD_ID: Uuid = Uuid::from_u128(0x2222_2222_3333_4444_5555_6666_7777_8888);
const CONTACT_ID: Uuid = Uuid::from_u128(0xbbbb_cccc_dddd_eeee_ffff_0000_1111_2222);
const MESSAGE_ID: Uuid = Uuid::from_u128(0x0987_6543_210f_edcb_0987_6543_210f_edcb);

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
        unimplemented!("no audit event in synthetic CLI publication acceptance")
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
        unimplemented!("no audit event in synthetic CLI publication acceptance")
    }
}

fn contact() -> Contact {
    Contact {
        id: CONTACT_ID,
        source: "alpha".into(),
        provider_instance: Some("alpha.primary".into()),
        source_id: "actor-1".into(),
        display_name: Some("Synthetic CLI Actor".into()),
        avatar_url: None,
        metadata: json!({"synthetic": true}),
    }
}

fn batch() -> IngestBatch {
    IngestBatch {
        source: "alpha".into(),
        replay_key: "cli-event-1".into(),
        mutations: vec![
            IngestMutation::UpsertContact(contact()),
            IngestMutation::UpsertThread(Thread {
                id: THREAD_ID,
                source: "alpha".into(),
                provider_instance: Some("alpha.primary".into()),
                source_id: "cli-chat".into(),
                title: Some("cli-chat".into()),
                participants: vec![contact()],
                last_message_at: chrono::TimeZone::timestamp_opt(&chrono::Utc, 1_700_000_000, 0)
                    .unwrap(),
                unread_count: None,
                metadata: json!({"synthetic": true}),
            }),
            IngestMutation::AppendMessage(Message {
                id: MESSAGE_ID,
                thread_id: THREAD_ID,
                source: "alpha".into(),
                source_id: MESSAGE_ID.to_string(),
                sender: contact(),
                kind: MessageKind::Text,
                body: "from the compiled CLI process".into(),
                attachments: Vec::new(),
                timestamp: chrono::TimeZone::timestamp_opt(&chrono::Utc, 1_700_000_000, 0).unwrap(),
                is_outbound: false,
                metadata: json!({"synthetic": true}),
            }),
        ],
        cursor: None,
        audit: None,
    }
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

    async fn next_frame(&mut self, timeout: Duration) -> Option<(String, String)> {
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

    async fn expect_ready(&mut self, generation: u64) {
        let (event, data) = self
            .next_frame(Duration::from_secs(3))
            .await
            .expect("ready control frame");
        assert_eq!(event, "control");
        let data: serde_json::Value = serde_json::from_str(&data).unwrap();
        assert_eq!(data["kind"], "ready");
        assert_eq!(data["registration_generation"], generation);
    }

    async fn expect_message(&mut self) -> Message {
        let (event, data) = self
            .next_frame(Duration::from_secs(5))
            .await
            .expect("message frame");
        assert_eq!(event, "message");
        serde_json::from_str(&data).unwrap()
    }
}

fn take_frame(buffer: &mut String) -> Option<(String, String)> {
    loop {
        let boundary = buffer.find("\n\n")?;
        let raw = buffer[..boundary].to_owned();
        buffer.drain(..boundary + 2);
        let mut event = "message".to_owned();
        let mut data_lines = Vec::new();
        for line in raw.lines() {
            if let Some(name) = line.strip_prefix("event: ") {
                name.clone_into(&mut event);
            } else if let Some(value) = line.strip_prefix("data: ") {
                data_lines.push(value.to_owned());
            }
        }
        if !data_lines.is_empty() {
            return Some((event, data_lines.join("\n")));
        }
    }
}

#[tokio::test]
async fn compiled_cli_ingest_batch_is_published_from_a_separate_process() {
    let temp = tempfile::tempdir().unwrap();
    let ingest_dir = temp.path().join("ingest");
    let config_path = temp.path().join("iris.toml");
    std::fs::write(
        &config_path,
        "[ingest]\nsources = [\"alpha\"]\n\n[ingest.secrets]\nalpha = \"synthetic-cli-secret\"\n",
    )
    .unwrap();

    let store = Arc::new(LocalFsIngestStore::new(&ingest_dir));
    let ingest: Arc<dyn IngestStore> = store;
    let app = create_app_with_ingest_sse_api_token_and_publication(
        Vec::new(),
        Arc::new(NullStore),
        Arc::new(NullAudit),
        Some(ingest),
        ["alpha".to_owned()],
        BTreeMap::from([("alpha".to_owned(), SECRET.to_owned())]),
        SseSettings {
            heartbeat_interval: Duration::from_secs(30),
        },
        None,
        IngestPublicationSettings::new(Duration::from_millis(50)).unwrap(),
    );

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/events")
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
    let mut reader = SseReader::new(response);
    reader.expect_ready(0).await;

    let batch_json = serde_json::to_string(&batch()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_iris"))
        .arg("ingest-batch")
        .arg("--batch")
        .arg(&batch_json)
        .env("IRIS_CONFIG", &config_path)
        .env("IRIS_INGEST_DIR", &ingest_dir)
        .env_remove("IRIS_API_TOKEN")
        .kill_on_drop(true)
        .output()
        .await
        .expect("run compiled iris ingest-batch");
    assert!(
        output.status.success(),
        "ingest-batch failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("\"applied\""),
        "unexpected CLI output: {stdout}"
    );

    let delivered = reader.expect_message().await;
    assert_eq!(delivered.id, MESSAGE_ID);
    assert_eq!(delivered.thread_id, THREAD_ID);
    assert_eq!(delivered.body, "from the compiled CLI process");
}
