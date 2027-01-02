//! CORS allowlist behavior for the public HTTP surface.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use iris_core::{
    AttachmentStore, AuditEntry, AuditFilter, AuditLog, Contact, IrisError, Message,
    MessageProvider, MessageStream, OutboundMessage, ProviderCapability, ProviderMetadata,
    RecordOutcome, Result, Thread, ThreadFilter,
};
use iris_server::{SseSettings, create_app_with_ingest_sse_api_token_and_cors};
use tokio::sync::mpsc;
use tower::ServiceExt; // oneshot

#[derive(Debug)]
struct NullStore;

#[async_trait]
impl AttachmentStore for NullStore {
    async fn store(
        &self,
        _content: iris_core::AttachmentContent,
    ) -> Result<iris_core::AttachmentRef> {
        Err(IrisError::Storage("null store".into()))
    }
    async fn get(&self, _id: &uuid::Uuid) -> Result<iris_core::AttachmentContent> {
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

/// A realtime provider whose stream stays open and idle.
struct IdleRealtimeProvider {
    metadata: ProviderMetadata,
    senders: Arc<Mutex<Vec<mpsc::Sender<Result<Message>>>>>,
}

impl IdleRealtimeProvider {
    fn new(id: &'static str) -> Self {
        Self {
            metadata: ProviderMetadata {
                id,
                name: id,
                capabilities: &[ProviderCapability::ReceiveRealtime],
            },
            senders: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

struct IdleStream {
    rx: mpsc::Receiver<Result<Message>>,
}

impl tokio_stream::Stream for IdleStream {
    type Item = Result<Message>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

#[async_trait]
impl MessageProvider for IdleRealtimeProvider {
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
        let (sender, rx) = mpsc::channel::<Result<Message>>(8);
        self.senders.lock().expect("senders").push(sender);
        Ok(Box::pin(IdleStream { rx }))
    }
}

fn app_with_cors(
    providers: Vec<Arc<dyn MessageProvider>>,
    api_token: Option<&str>,
    origins: &[&str],
) -> axum::Router {
    let allowed_origins =
        iris_server::parse_allowed_origins(&origins.join(",")).expect("test origins parse");
    create_app_with_ingest_sse_api_token_and_cors(
        providers,
        Arc::new(NullStore),
        Arc::new(NullAudit),
        None,
        std::iter::empty(),
        BTreeMap::new(),
        SseSettings {
            heartbeat_interval: Duration::from_millis(50),
        },
        api_token.map(str::to_string),
        allowed_origins,
    )
}

#[tokio::test]
async fn unset_allowlist_emits_no_cors_headers() {
    let app = app_with_cors(Vec::new(), None, &[]);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/health")
                .header(header::ORIGIN, "https://app.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none(),
        "an unset allowlist must not emit CORS headers"
    );
}

#[tokio::test]
async fn allowed_origin_gets_headers_and_tokenless_preflight_is_204() {
    let app = app_with_cors(Vec::new(), Some("secret"), &["https://app.example.com"]);

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/providers")
                .header(header::ORIGIN, "https://app.example.com")
                .header(header::AUTHORIZATION, "Bearer secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .expect("allow-origin header"),
        "https://app.example.com"
    );
    assert!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
            .is_none(),
        "credentials mode must stay disabled"
    );

    let preflight = app
        .oneshot(
            Request::builder()
                .method(Method::OPTIONS)
                .uri("/providers")
                .header(header::ORIGIN, "https://app.example.com")
                .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
                .header(
                    header::ACCESS_CONTROL_REQUEST_HEADERS,
                    "authorization,content-type",
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        preflight
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .expect("preflight allow-origin header"),
        "https://app.example.com"
    );
    let allow_methods = preflight
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_METHODS)
        .expect("allow-methods header")
        .to_str()
        .expect("ASCII header");
    assert!(allow_methods.contains("GET"), "{allow_methods}");
    assert!(allow_methods.contains("OPTIONS"), "{allow_methods}");
    let allow_headers = preflight
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
        .expect("allow-headers header")
        .to_str()
        .expect("ASCII header")
        .to_ascii_lowercase();
    assert!(allow_headers.contains("authorization"), "{allow_headers}");
    assert!(allow_headers.contains("content-type"), "{allow_headers}");
}

#[tokio::test]
async fn disallowed_origin_gets_no_allow_origin_header() {
    let app = app_with_cors(Vec::new(), None, &["https://app.example.com"]);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/health")
                .header(header::ORIGIN, "https://evil.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none(),
        "a disallowed origin must not be echoed"
    );
}

#[tokio::test]
async fn canonicalized_configuration_entry_matches_browser_origin() {
    // Non-canonical but equivalent spellings must be normalized to the exact
    // serialization a browser sends, or tower-http's byte-exact comparison
    // silently never matches.
    let app = app_with_cors(Vec::new(), None, &["https://APP.example.com:443/"]);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/health")
                .header(header::ORIGIN, "https://app.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .expect("allow-origin header for the canonicalized entry"),
        "https://app.example.com"
    );
}

#[tokio::test]
async fn events_stream_with_allowed_origin_carries_cors_headers() {
    let provider: Arc<dyn MessageProvider> = Arc::new(IdleRealtimeProvider::new("mock"));
    let app = app_with_cors(vec![provider], Some("secret"), &["https://app.example.com"]);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events")
                .header(header::ORIGIN, "https://app.example.com")
                .header(header::AUTHORIZATION, "Bearer secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .expect("content type"),
        "text/event-stream; charset=utf-8"
    );
    assert_eq!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .expect("SSE allow-origin header"),
        "https://app.example.com"
    );
}
