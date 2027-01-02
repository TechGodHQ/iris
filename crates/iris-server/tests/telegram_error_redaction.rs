//! IRIS-119 acceptance at the server boundary: a refused Telegram endpoint
//! must not expose the bot token through the HTTP 502 body, and the
//! aggregate-stream warning line must not log a provider error's request URL.

use std::sync::Arc;

use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use iris_core::{
    AttachmentContent, AttachmentRef, AttachmentStore, AuditEntry, AuditFilter, AuditLog, Contact,
    IrisError, Message, MessageProvider, MessageStream, OutboundMessage, ProviderCapability,
    ProviderMetadata, RecordOutcome, Result, Thread, ThreadFilter,
};
use iris_providers::telegram::TelegramProvider;
use iris_server::create_app;
use tower::ServiceExt; // oneshot

/// A made-up token whose shape matches a Telegram bot token (`digits:secret`).
const TEST_BOT_TOKEN: &str = "424242424:AAFakeIrisRedactionToken0000000000000"; // gitleaks:allow

/// An address that refuses connections: bind an ephemeral port, then close the
/// listener so nothing accepts on it.
fn refused_base_url() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let address = listener.local_addr().expect("ephemeral address");
    drop(listener);
    format!("http://{address}")
}

#[derive(Debug)]
struct NullStore;

#[async_trait]
impl AttachmentStore for NullStore {
    async fn store(&self, _content: AttachmentContent) -> Result<AttachmentRef> {
        Err(IrisError::Storage("null store".into()))
    }
    async fn get(&self, _id: &uuid::Uuid) -> Result<AttachmentContent> {
        Err(IrisError::NotFound("null store".into()))
    }
    async fn delete(&self, _id: &uuid::Uuid) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
struct NullAudit;

#[async_trait]
impl AuditLog for NullAudit {
    async fn record(&self, _event: iris_core::AuditEvent) -> Result<AuditEntry> {
        Err(iris_core::IrisError::Storage("no audit sink".to_owned()))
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
        _event: iris_core::AuditEvent,
    ) -> Result<RecordOutcome> {
        Err(iris_core::IrisError::Storage("no audit sink".to_owned()))
    }
}

#[tokio::test]
async fn refused_telegram_send_returns_502_without_the_bot_token() {
    let provider =
        TelegramProvider::with_base_url(TEST_BOT_TOKEN, refused_base_url(), Arc::new(NullStore))
            .expect("provider builds");
    let app = create_app(
        vec![Arc::new(provider)],
        Arc::new(NullStore),
        Arc::new(NullAudit),
    );

    let request = Request::post("/messages/42")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"body":"hello","provider":"telegram"}"#))
        .expect("request builds");
    let response = app.oneshot(request).await.expect("router responds");

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let body = String::from_utf8(body.to_vec()).expect("utf-8 body");

    assert!(
        !body.contains(TEST_BOT_TOKEN),
        "the bot token must not appear in the HTTP response body: {body}"
    );
    assert!(
        !body.contains("http://") && !body.contains("https://"),
        "the request URL must not appear in the HTTP response body: {body}"
    );
    // A transport failure after dispatch is the reviewed structured
    // `outbound_ambiguous` outcome (IRIS-128 classification, IRIS-129 public
    // contract); it must still name the provider operation and carry the
    // sanitized transport cause, never a fabricated provider rejection.
    let structured: serde_json::Value =
        serde_json::from_str(&body).expect("structured send failure JSON");
    assert_eq!(structured["error"], "outbound_ambiguous", "{body}");
    assert_eq!(structured["automatic_retry"], false, "{body}");
    assert!(
        structured["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("telegram sendMessage failed")),
        "the response must still name the provider and failed operation: {body}"
    );
    assert!(
        body.to_lowercase().contains("connection refused"),
        "the response must still carry the transport cause: {body}"
    );
}

/// A capability-positive provider whose initial subscription fails with a raw
/// provider error shaped like a pre-redaction `reqwest` URL error.
struct FailingRealtimeProvider {
    metadata: ProviderMetadata,
    error: IrisError,
}

#[async_trait]
impl MessageProvider for FailingRealtimeProvider {
    fn metadata(&self) -> &ProviderMetadata {
        &self.metadata
    }

    async fn list_threads(
        &self,
        _limit: Option<u32>,
        _filter: &ThreadFilter,
    ) -> Result<Vec<Thread>> {
        Ok(Vec::new())
    }

    async fn list_messages(
        &self,
        _thread_id: &str,
        _before: Option<chrono::DateTime<chrono::Utc>>,
        _limit: Option<u32>,
    ) -> Result<Vec<Message>> {
        Ok(Vec::new())
    }

    async fn list_contacts(&self, _limit: Option<u32>) -> Result<Vec<Contact>> {
        Ok(Vec::new())
    }

    async fn send_message(&self, _thread_id: &str, _message: &OutboundMessage) -> Result<Message> {
        Err(IrisError::UnsupportedCapability {
            provider: self.metadata.id.to_string(),
            capability: "SendMessages".to_string(),
        })
    }

    async fn subscribe_realtime(&self) -> Result<MessageStream> {
        Err(self.error.clone())
    }
}

/// Shared in-memory writer for capturing one test's tracing output.
#[derive(Clone, Default)]
struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn aggregate_stream_warning_redacts_provider_error_urls() {
    let captured = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
    let writer = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || CapturedLogs(writer.clone()))
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);

    let url = format!("http://127.0.0.1:9/bot{TEST_BOT_TOKEN}/getUpdates");
    let error = IrisError::Transport(format!(
        "error sending request for url ({url}): client error (Connect): tcp connect error: Connection refused (os error 111)"
    ));
    let provider = FailingRealtimeProvider {
        metadata: ProviderMetadata {
            id: "telegram",
            name: "Telegram",
            capabilities: &[ProviderCapability::ReceiveRealtime],
        },
        error,
    };
    let app = create_app(
        vec![Arc::new(provider)],
        Arc::new(NullStore),
        Arc::new(NullAudit),
    );

    let response = app
        .oneshot(
            Request::get("/v1/events")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("router responds");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    drop(guard);

    let logs = String::from_utf8(captured.lock().unwrap().clone()).expect("utf-8 logs");
    assert!(
        logs.contains("omitting unavailable realtime provider from aggregate stream"),
        "the aggregate-stream warning line must be emitted: {logs}"
    );
    assert!(
        !logs.contains(TEST_BOT_TOKEN),
        "the bot token must not appear in the log line: {logs}"
    );
    assert!(
        !logs.contains("http://"),
        "the request URL must not appear in the log line: {logs}"
    );
    assert!(
        logs.contains("<url>"),
        "the sanitized URL marker must appear in the log line: {logs}"
    );
}
