//! Behavior tests for the `GET /v1/events` SSE surface (T9/T10/T12).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use iris_core::{
    AttachmentStore, AuditEntry, AuditFilter, AuditLog, Contact, IrisError, Message, MessageKind,
    MessageProvider, MessageStream, OutboundMessage, ProviderCapability, ProviderMetadata,
    RecordOutcome, Result, Thread, ThreadFilter,
};
use iris_server::{SseSettings, create_app_with_sse};
use tokio::sync::{Notify, mpsc, oneshot};
use tower::ServiceExt; // oneshot

// ---------------------------------------------------------------------------
// Test providers
// ---------------------------------------------------------------------------

/// Shared handle to a fake realtime provider's live subscriptions.
#[derive(Clone)]
struct FakeHandle {
    senders: Arc<Mutex<Vec<mpsc::Sender<Result<Message>>>>>,
    subscribe_count: Arc<AtomicUsize>,
    /// Fired (via `try_send`) when a provider stream is dropped.
    drop_signal: mpsc::Sender<()>,
}

impl FakeHandle {
    /// Deliver a message to every live subscription.
    fn emit(&self, message: &Message) {
        for sender in self.senders.lock().expect("senders").iter() {
            let _ = sender.try_send(Ok(message.clone()));
        }
    }

    /// Deliver a terminal error to every live subscription.
    fn emit_error(&self, error: &IrisError) {
        for sender in self.senders.lock().expect("senders").iter() {
            let _ = sender.try_send(Err(error.clone()));
        }
    }

    /// End every subscription (provider-side stream end).
    fn end(&self) {
        self.senders.lock().expect("senders").clear();
    }
}

/// A realtime provider driven by a test-held handle.
struct FakeRealtimeProvider {
    metadata: ProviderMetadata,
    handle: FakeHandle,
    fail_subscribe: bool,
    panic_stream: bool,
    prepare: Option<PrepareGate>,
}

/// Deterministic barrier for a provider's initial readiness attempt.
#[derive(Clone)]
struct PrepareGate {
    entered: mpsc::Sender<()>,
    release: Arc<Notify>,
}

impl FakeRealtimeProvider {
    fn realtime(id: &'static str, drop_signal: mpsc::Sender<()>) -> (Self, FakeHandle) {
        let handle = FakeHandle {
            senders: Arc::new(Mutex::new(Vec::new())),
            subscribe_count: Arc::new(AtomicUsize::new(0)),
            drop_signal,
        };
        let provider = Self {
            metadata: ProviderMetadata {
                id,
                name: id,
                capabilities: &[ProviderCapability::ReceiveRealtime],
            },
            handle: handle.clone(),
            fail_subscribe: false,
            panic_stream: false,
            prepare: None,
        };
        (provider, handle)
    }

    fn failing(id: &'static str, drop_signal: mpsc::Sender<()>) -> (Self, FakeHandle) {
        let (mut provider, handle) = Self::realtime(id, drop_signal);
        provider.fail_subscribe = true;
        (provider, handle)
    }

    fn delayed(
        id: &'static str,
        drop_signal: mpsc::Sender<()>,
        entered: mpsc::Sender<()>,
        release: Arc<Notify>,
    ) -> (Self, FakeHandle) {
        let (mut provider, handle) = Self::realtime(id, drop_signal);
        provider.prepare = Some(PrepareGate { entered, release });
        (provider, handle)
    }

    fn panicking(id: &'static str, drop_signal: mpsc::Sender<()>) -> (Self, FakeHandle) {
        let (mut provider, handle) = Self::realtime(id, drop_signal);
        provider.panic_stream = true;
        (provider, handle)
    }
}

#[async_trait]
impl MessageProvider for FakeRealtimeProvider {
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
        self.handle.subscribe_count.fetch_add(1, Ordering::SeqCst);
        if self.fail_subscribe {
            return Err(IrisError::RealtimeUnavailable {
                provider: self.metadata.id.to_string(),
                code: "test unavailability".to_string(),
            });
        }
        if let Some(prepare) = &self.prepare {
            let _ = prepare.entered.send(()).await;
            prepare.release.notified().await;
        }
        if self.panic_stream {
            return Ok(Box::pin(PanicStream));
        }
        // Keep this larger than the broker's bounded live queue so the
        // slow-consumer test can deterministically make the broker, rather
        // than this fixture, own the backpressure decision.
        let (tx, rx) = mpsc::channel::<Result<Message>>(1024);
        self.handle.senders.lock().expect("senders").push(tx);
        let signal = self.handle.drop_signal.clone();
        Ok(Box::pin(SignallingStream { rx, signal }))
    }
}

/// A stream that panics when the broker worker polls it. The worker's
/// lifecycle guard must transition state before the monitor observes the
/// join error, so a fresh subscriber can restart cleanly.
struct PanicStream;

impl tokio_stream::Stream for PanicStream {
    type Item = Result<Message>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        panic!("deterministic fake realtime stream panic");
    }
}

/// A provider stream that signals when it is dropped (disconnect-cleanup
/// evidence: the server must drop provider streams when the HTTP client
/// disconnects).
struct SignallingStream {
    rx: mpsc::Receiver<Result<Message>>,
    signal: mpsc::Sender<()>,
}

impl Drop for SignallingStream {
    fn drop(&mut self) {
        let _ = self.signal.try_send(());
    }
}

impl tokio_stream::Stream for SignallingStream {
    type Item = Result<Message>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

/// A capability-negative provider (no `ReceiveRealtime`).
struct PlainProvider {
    metadata: ProviderMetadata,
}

#[async_trait]
impl MessageProvider for PlainProvider {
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
}

fn plain(id: &'static str) -> Arc<dyn MessageProvider> {
    Arc::new(PlainProvider {
        metadata: ProviderMetadata {
            id,
            name: id,
            capabilities: &[ProviderCapability::ListMessages],
        },
    })
}

// ---------------------------------------------------------------------------
// Test plumbing
// ---------------------------------------------------------------------------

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

/// Build an app with the given providers and heartbeat interval (ms).
fn app_with(providers: Vec<Arc<dyn MessageProvider>>, heartbeat_ms: u64) -> axum::Router {
    create_app_with_sse(
        providers,
        Arc::new(NullStore),
        Arc::new(NullAudit),
        SseSettings {
            heartbeat_interval: Duration::from_millis(heartbeat_ms),
        },
    )
}

/// A fully-formed message for wire assertions.
fn sample_message(thread: &str, body: &str) -> Message {
    Message {
        id: uuid::Uuid::new_v4(),
        thread_id: uuid::Uuid::parse_str(thread).expect("thread uuid"),
        source: "fake".into(),
        source_id: "s-1".into(),
        sender: Contact {
            id: uuid::Uuid::new_v4(),
            source: "fake".into(),
            provider_instance: None,
            source_id: "sender-1".into(),
            display_name: Some("Sender".into()),
            avatar_url: None,
            metadata: serde_json::json!({}),
        },
        kind: MessageKind::Text,
        body: body.into(),
        attachments: Vec::new(),
        timestamp: chrono::Utc::now(),
        is_outbound: false,
        metadata: serde_json::json!({}),
    }
}

/// A fully-formed message with a caller-selected identity for replay tests.
fn sample_message_with_id(thread: &str, body: &str, id: &str) -> Message {
    let mut message = sample_message(thread, body);
    message.id = uuid::Uuid::parse_str(id).expect("message UUID");
    message
}

/// Read the entire SSE body as a string.
async fn read_body(response: axum::response::Response) -> String {
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body collects");
    String::from_utf8_lossy(&bytes).into_owned()
}

/// Group the wire into `(event, data)` pairs; comments are skipped.
fn sse_events(body: &str) -> Vec<(String, String)> {
    let mut events = Vec::new();
    let mut current_event = String::new();
    let mut data_lines: Vec<String> = Vec::new();
    for line in body.lines() {
        if line.is_empty() {
            if !data_lines.is_empty() {
                events.push((current_event.clone(), data_lines.join("\n")));
            }
            current_event.clear();
            data_lines.clear();
            continue;
        }
        if let Some(name) = line.strip_prefix("event: ") {
            current_event = name.to_string();
        } else if let Some(value) = line.strip_prefix("data: ") {
            data_lines.push(value.to_string());
        }
    }
    events
}

fn event_request(uri: &str) -> Request<Body> {
    Request::builder().uri(uri).body(Body::empty()).unwrap()
}

fn cursor_from_chunk(chunk: &[u8]) -> String {
    String::from_utf8_lossy(chunk)
        .lines()
        .find_map(|line| line.strip_prefix("id: "))
        .expect("message frame has an SSE id")
        .to_owned()
}

fn message_frame_from_chunk(chunk: &[u8]) -> (String, String) {
    let text = String::from_utf8_lossy(chunk);
    assert!(
        text.contains("event: message"),
        "not a message frame: {text}"
    );
    let cursor = cursor_from_chunk(chunk);
    let data = text
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .expect("message frame has a data line")
        .to_owned();
    (cursor, data)
}

fn cursor_sequence(cursor: &str) -> u64 {
    cursor
        .rsplit_once('.')
        .expect("cursor has an incarnation separator")
        .1
        .parse()
        .expect("cursor sequence is decimal")
}

fn cursor_with_sequence(cursor: &str, sequence: u64) -> String {
    let incarnation = cursor
        .rsplit_once('.')
        .expect("cursor has an incarnation separator")
        .0;
    format!("{incarnation}.{sequence}")
}

async fn next_sse_chunk<S, E>(stream: &mut S) -> Vec<u8>
where
    S: tokio_stream::Stream<Item = std::result::Result<axum::body::Bytes, E>> + Unpin,
    E: std::fmt::Debug,
{
    use tokio_stream::StreamExt;

    tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("SSE frame arrives")
        .expect("SSE stream remains open")
        .expect("SSE frame has no body error")
        .to_vec()
}

// ---------------------------------------------------------------------------
// Statuses
// ---------------------------------------------------------------------------

#[tokio::test]
async fn filtered_unknown_provider_returns_422() {
    let (provider, _handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events?provider=nonexistent")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body = read_body(response).await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({
            "error": "unsupported_realtime_provider",
            "provider": "nonexistent",
        })
    );
}

#[tokio::test]
async fn filtered_no_realtime_capability_returns_422() {
    let app = app_with(vec![plain("plain")], 15_000);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events?provider=plain")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body = read_body(response).await;
    assert!(body.contains("unsupported_realtime_provider"));
}

#[tokio::test]
async fn filtered_runtime_unready_provider_returns_422() {
    let (provider, _handle) = FakeRealtimeProvider::failing("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events?provider=fake")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body = read_body(response).await;
    assert!(body.contains("unsupported_realtime_provider"));
}

#[tokio::test]
async fn unfiltered_without_any_realtime_provider_returns_503() {
    let app = app_with(vec![plain("plain")], 15_000);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = read_body(response).await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({ "error": "no_realtime_provider" })
    );
}

// ---------------------------------------------------------------------------
// Stream content
// ---------------------------------------------------------------------------

#[tokio::test]
async fn stream_headers_and_first_frames_are_sse() {
    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let response = app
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
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream; charset=utf-8")
    );
    assert_eq!(
        response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok()),
        Some("no-cache")
    );
    handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000001",
        "hello",
    ));
    handle.end();
    let body = read_body(response).await;
    assert!(body.starts_with(": stream open"));
    let events = sse_events(&body);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].0, "message");
}

#[tokio::test]
async fn message_frames_carry_json_payload_unchanged() {
    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let message = sample_message("00000000-0000-0000-0000-000000000002", "payload body");
    let expected = serde_json::to_string(&message).unwrap();
    handle.emit(&message);
    handle.end();
    let body = read_body(response).await;
    let events = sse_events(&body);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].1, expected);
}

#[tokio::test]
async fn saved_wire_cursor_reconnects_through_the_public_router() {
    use tokio_stream::StreamExt;

    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let response = app
        .clone()
        .oneshot(event_request("/v1/events"))
        .await
        .expect("initial response");
    let mut initial = response.into_body().into_data_stream();
    let opening = initial
        .next()
        .await
        .expect("initial stream opens")
        .expect("opening bytes");
    assert!(opening.starts_with(b": stream open"));

    let first = sample_message("00000000-0000-0000-0000-000000000021", "first");
    handle.emit(&first);
    let first_chunk = next_sse_chunk(&mut initial).await;
    let (first_cursor, first_wire) = message_frame_from_chunk(&first_chunk);

    let second = sample_message("00000000-0000-0000-0000-000000000022", "second");
    handle.emit(&second);
    let second_chunk = next_sse_chunk(&mut initial).await;
    let (second_cursor, second_wire) = message_frame_from_chunk(&second_chunk);

    let third = sample_message("00000000-0000-0000-0000-000000000023", "third");
    handle.emit(&third);
    let third_chunk = next_sse_chunk(&mut initial).await;
    let (third_cursor, third_wire) = message_frame_from_chunk(&third_chunk);

    let replay_response = app
        .oneshot(event_request(&format!("/v1/events?cursor={first_cursor}")))
        .await
        .expect("replay response");
    assert_eq!(replay_response.status(), StatusCode::OK);
    let mut replay = replay_response.into_body().into_data_stream();
    let opening = replay
        .next()
        .await
        .expect("replay stream opens")
        .expect("replay opening bytes");
    assert!(opening.starts_with(b": stream open"));
    let replay_second = next_sse_chunk(&mut replay).await;
    assert_eq!(
        message_frame_from_chunk(&replay_second),
        (second_cursor.clone(), second_wire.clone())
    );

    // Registration is complete after the response exists. Append while the
    // replay driver is still draining, then prove the live event follows the
    // retained snapshot once and with its original wire identity/payload.
    handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000024",
        "fourth-live",
    ));
    let replay_third = next_sse_chunk(&mut replay).await;
    assert_eq!(
        message_frame_from_chunk(&replay_third),
        (third_cursor.clone(), third_wire.clone())
    );
    let replay_fourth = next_sse_chunk(&mut replay).await;
    let (fourth_cursor, fourth_wire) = message_frame_from_chunk(&replay_fourth);
    assert_eq!(
        cursor_sequence(&fourth_cursor),
        cursor_sequence(&third_cursor) + 1
    );
    assert!(fourth_wire.contains("\"body\":\"fourth-live\""));

    assert_ne!(first_cursor, second_cursor);
    assert_ne!(first_wire, second_wire);

    handle.end();
    drop(initial);
    drop(replay);
}

#[tokio::test]
async fn equal_body_messages_replay_with_distinct_identities() {
    use tokio_stream::StreamExt;

    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let keeper_response = app
        .clone()
        .oneshot(event_request("/v1/events?provider=fake"))
        .await
        .expect("keeper response");
    let mut keeper = keeper_response.into_body().into_data_stream();
    assert!(
        next_sse_chunk(&mut keeper)
            .await
            .starts_with(b": stream open")
    );

    let anchor = sample_message_with_id(
        "00000000-0000-0000-0000-000000000081",
        "equal-body-anchor",
        "00000000-0000-0000-0000-000000000181",
    );
    handle.emit(&anchor);
    let anchor_frame = message_frame_from_chunk(&next_sse_chunk(&mut keeper).await);

    let first = sample_message_with_id(
        "00000000-0000-0000-0000-000000000082",
        "same-body",
        "00000000-0000-0000-0000-000000000182",
    );
    let second = sample_message_with_id(
        "00000000-0000-0000-0000-000000000083",
        "same-body",
        "00000000-0000-0000-0000-000000000183",
    );
    assert_ne!(first.id, second.id);
    let first_wire = serde_json::to_string(&first).expect("first JSON");
    let second_wire = serde_json::to_string(&second).expect("second JSON");

    handle.emit(&first);
    let first_frame = message_frame_from_chunk(&next_sse_chunk(&mut keeper).await);
    handle.emit(&second);
    let second_frame = message_frame_from_chunk(&next_sse_chunk(&mut keeper).await);
    assert_eq!(first_frame.1, first_wire);
    assert_eq!(second_frame.1, second_wire);
    assert_ne!(first_frame.0, second_frame.0);

    let replay_response = app
        .clone()
        .oneshot(event_request(&format!(
            "/v1/events?provider=fake&cursor={}",
            anchor_frame.0
        )))
        .await
        .expect("equal-body replay response");
    assert_eq!(replay_response.status(), StatusCode::OK);
    let mut replay = replay_response.into_body().into_data_stream();
    assert!(
        next_sse_chunk(&mut replay)
            .await
            .starts_with(b": stream open")
    );
    assert_eq!(
        message_frame_from_chunk(&next_sse_chunk(&mut replay).await),
        first_frame
    );
    assert_eq!(
        message_frame_from_chunk(&next_sse_chunk(&mut replay).await),
        second_frame
    );

    // End the provider after the two expected frames so the stream has a
    // controlled terminal boundary. No third message may be synthesized or
    // replayed when equal text is used with distinct message identities.
    drop(keeper);
    handle.end();
    let extra = tokio::time::timeout(Duration::from_secs(2), replay.next())
        .await
        .expect("equal-body replay reaches its controlled end");
    assert!(
        extra.is_none(),
        "equal-body replay contained an extra frame"
    );
}

#[tokio::test]
async fn replay_cursor_failures_are_generated_and_pre_io() {
    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let subscribe_count = handle.subscribe_count.clone();
    let app = app_with(vec![Arc::new(provider)], 15_000);

    for cursor in [
        "not-a-cursor",
        "AAAAAAAAAAAAAAAAAAAAAA",
        "AAAAAAAAAAAAAAAAAAAAAA.1.extra",
        "AAAAAAAAAAAAAAAAAAAAAA.x",
        "AAAAAAAAAAAAAAAAAAAAAA.0",
        "AAAAAAAAAAAAAAAAAAAAAA.18446744073709551616",
        "AAAAAAAAAAAAAAAAAAAAA.1",
        "AAAAAAAAAAAAAAAAAAAAAA=.1",
        "//////////////////////.1",
    ] {
        let malformed = app
            .clone()
            .oneshot(event_request(&format!("/v1/events?cursor={cursor}")))
            .await
            .expect("malformed response");
        assert_eq!(malformed.status(), StatusCode::BAD_REQUEST, "{cursor}");
        assert_eq!(
            malformed
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("application/json"),
            "malformed cursors must not open an SSE response: {cursor}"
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&read_body(malformed).await).unwrap(),
            serde_json::json!({ "error": "invalid_replay_cursor" }),
            "{cursor}"
        );
    }
    assert_eq!(subscribe_count.load(Ordering::SeqCst), 0);

    // A canonical valid-form cursor from another process has no retained
    // history in this fresh broker. It must be an explicit 409, not a
    // live-only fallback, and it must not disclose any message content.
    let expired = app
        .oneshot(event_request("/v1/events?cursor=AAAAAAAAAAAAAAAAAAAAAA.1"))
        .await
        .expect("expired response");
    assert_eq!(expired.status(), StatusCode::CONFLICT);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&read_body(expired).await).unwrap(),
        serde_json::json!({ "error": "replay_cursor_expired" })
    );
    assert_eq!(subscribe_count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn replay_expiry_matrix_reports_observed_retention_without_data_leaks() {
    use tokio_stream::StreamExt;

    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let response = app
        .clone()
        .oneshot(event_request("/v1/events?provider=fake"))
        .await
        .expect("keeper response");
    let mut keeper = response.into_body().into_data_stream();
    assert!(
        next_sse_chunk(&mut keeper)
            .await
            .starts_with(b": stream open")
    );

    let first_message = sample_message(
        "00000000-0000-0000-0000-000000000051",
        "sensitive-retained-first",
    );
    handle.emit(&first_message);
    let first_frame = message_frame_from_chunk(&next_sse_chunk(&mut keeper).await);
    let first_sequence = cursor_sequence(&first_frame.0);
    assert_eq!(first_sequence, 1);

    let future = app
        .clone()
        .oneshot(event_request(&format!(
            "/v1/events?provider=fake&cursor={}",
            cursor_with_sequence(&first_frame.0, first_sequence + 1)
        )))
        .await
        .expect("future cursor response");
    assert_eq!(future.status(), StatusCode::CONFLICT);
    let future_body: serde_json::Value = serde_json::from_str(&read_body(future).await).unwrap();
    assert_eq!(future_body["error"], "replay_cursor_expired");
    assert_eq!(future_body["oldest_cursor"], first_frame.0);
    assert!(!future_body.to_string().contains("sensitive-retained-first"));

    let mut newest_frame = first_frame.clone();
    let mut retained_frames = Vec::with_capacity(512);
    for index in 0..512 {
        handle.emit(&sample_message(
            "00000000-0000-0000-0000-000000000052",
            &format!("retained-{index}"),
        ));
        newest_frame = message_frame_from_chunk(&next_sse_chunk(&mut keeper).await);
        retained_frames.push(newest_frame.clone());
    }
    assert_eq!(cursor_sequence(&newest_frame.0), 513);

    let evicted = app
        .clone()
        .oneshot(event_request(&format!(
            "/v1/events?provider=fake&cursor={}",
            first_frame.0
        )))
        .await
        .expect("evicted cursor response");
    assert_eq!(evicted.status(), StatusCode::CONFLICT);
    let evicted_body: serde_json::Value = serde_json::from_str(&read_body(evicted).await).unwrap();
    assert_eq!(evicted_body["error"], "replay_cursor_expired");
    let oldest = evicted_body["oldest_cursor"]
        .as_str()
        .expect("retained history exposes oldest cursor");
    assert_eq!(cursor_sequence(oldest), 2);
    assert_eq!(
        cursor_sequence(&newest_frame.0) - cursor_sequence(oldest) + 1,
        512
    );
    assert!(
        !evicted_body
            .to_string()
            .contains("sensitive-retained-first")
    );

    // Reconnect from the reported oldest retained cursor before accepting any
    // further event. A concurrent bounded drain proves the complete suffix is
    // delivered and a controlled live sentinel follows it exactly once.
    assert_eq!(oldest, retained_frames[0].0);
    let expected_replay = retained_frames[1..].to_vec();
    let rollover_live = sample_message_with_id(
        "00000000-0000-0000-0000-000000000054",
        "rollover-live-sentinel",
        "00000000-0000-0000-0000-000000000154",
    );
    let rollover_live_wire = serde_json::to_string(&rollover_live).expect("rollover live JSON");
    let (replay_done_tx, replay_done_rx) = oneshot::channel();
    let (sentinel_seen_tx, sentinel_seen_rx) = oneshot::channel();
    let (finish_tx, finish_rx) = oneshot::channel();
    let rollover_response = app
        .clone()
        .oneshot(event_request(&format!(
            "/v1/events?provider=fake&cursor={oldest}"
        )))
        .await
        .expect("oldest-retained reconnect response");
    assert_eq!(rollover_response.status(), StatusCode::OK);
    let mut rollover = rollover_response.into_body().into_data_stream();
    let collector = tokio::spawn(async move {
        assert!(
            next_sse_chunk(&mut rollover)
                .await
                .starts_with(b": stream open")
        );
        let mut replayed = Vec::with_capacity(expected_replay.len());
        for expected in expected_replay {
            let actual = message_frame_from_chunk(&next_sse_chunk(&mut rollover).await);
            assert_eq!(actual, expected);
            replayed.push(actual);
        }
        replay_done_tx
            .send(())
            .expect("replay drain barrier receiver remains live");
        let live = message_frame_from_chunk(&next_sse_chunk(&mut rollover).await);
        sentinel_seen_tx
            .send(())
            .expect("sentinel barrier receiver remains live");
        finish_rx.await.expect("finish barrier sender remains live");
        let extra = tokio::time::timeout(Duration::from_secs(2), rollover.next())
            .await
            .expect("rollover stream reaches its controlled end");
        assert!(extra.is_none(), "rollover replay contained an extra frame");
        drop(rollover);
        (replayed, live)
    });
    replay_done_rx
        .await
        .expect("oldest-retained replay drain completes");
    handle.emit(&rollover_live);
    sentinel_seen_rx
        .await
        .expect("oldest-retained sentinel arrives");
    drop(keeper);
    handle.end();
    finish_tx
        .send(())
        .expect("finish barrier receiver remains live");
    let (rollover_replayed, rollover_live_frame) =
        collector.await.expect("oldest-retained replay collector");
    assert_eq!(rollover_replayed.len(), 511);
    assert_eq!(rollover_live_frame.1, rollover_live_wire);
    assert_eq!(
        cursor_sequence(&rollover_live_frame.0),
        cursor_sequence(oldest) + 512
    );

    // The newest cursor is now the controlled live sentinel. It must produce
    // an empty replay, then the next explicitly appended event.
    let newest_response = app
        .clone()
        .oneshot(event_request(&format!(
            "/v1/events?provider=fake&cursor={}",
            rollover_live_frame.0
        )))
        .await
        .expect("newest-cursor response");
    assert_eq!(newest_response.status(), StatusCode::OK);
    let mut newest = newest_response.into_body().into_data_stream();
    assert!(
        next_sse_chunk(&mut newest)
            .await
            .starts_with(b": stream open")
    );
    handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000053",
        "newest-cursor-live",
    ));
    let live_frame = message_frame_from_chunk(&next_sse_chunk(&mut newest).await);
    assert!(live_frame.1.contains("\"body\":\"newest-cursor-live\""));
    assert_eq!(cursor_sequence(&live_frame.0), 515);

    // A new app is a new process incarnation with an empty retained history.
    // The old cursor is valid syntax but must not open a stream or expose the
    // old payload.
    let (restarted_provider, restarted_handle) =
        FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let restarted_subscribe_count = restarted_handle.subscribe_count.clone();
    let restarted_app = app_with(vec![Arc::new(restarted_provider)], 15_000);
    let restarted = restarted_app
        .oneshot(event_request(&format!(
            "/v1/events?provider=fake&cursor={}",
            newest_frame.0
        )))
        .await
        .expect("restart-expired response");
    assert_eq!(restarted.status(), StatusCode::CONFLICT);
    let restarted_body: serde_json::Value =
        serde_json::from_str(&read_body(restarted).await).unwrap();
    assert_eq!(
        restarted_body,
        serde_json::json!({ "error": "replay_cursor_expired" })
    );
    assert!(!restarted_body.to_string().contains("retained-"));
    assert_eq!(restarted_subscribe_count.load(Ordering::SeqCst), 0);

    handle.end();
    restarted_handle.end();
    drop(newest);
}

#[tokio::test]
async fn aggregate_replay_queue_preserves_broker_order_across_instances() {
    use tokio_stream::StreamExt;

    let (first_provider, first_handle) =
        FakeRealtimeProvider::realtime("telegram-primary", drop_channel().0);
    let (second_provider, second_handle) =
        FakeRealtimeProvider::realtime("telegram-archive", drop_channel().0);
    let app = app_with(
        vec![Arc::new(first_provider), Arc::new(second_provider)],
        15_000,
    );
    let response = app
        .clone()
        .oneshot(event_request("/v1/events"))
        .await
        .expect("aggregate response");
    let mut stream = response.into_body().into_data_stream();
    let opening = stream
        .next()
        .await
        .expect("aggregate stream opens")
        .expect("opening bytes");
    assert!(opening.starts_with(b": stream open"));

    first_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000031",
        "ordered primary",
    ));
    let first_chunk = next_sse_chunk(&mut stream).await;
    let first_frame = message_frame_from_chunk(&first_chunk);
    assert!(first_frame.1.contains("ordered primary"));

    second_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000032",
        "ordered archive",
    ));
    let second_chunk = next_sse_chunk(&mut stream).await;
    let second_frame = message_frame_from_chunk(&second_chunk);
    assert!(second_frame.1.contains("ordered archive"));

    first_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000033",
        "ordered primary second",
    ));
    let third_frame = message_frame_from_chunk(&next_sse_chunk(&mut stream).await);
    second_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000034",
        "ordered archive second",
    ));
    let fourth_frame = message_frame_from_chunk(&next_sse_chunk(&mut stream).await);

    assert_eq!(
        [
            cursor_sequence(&first_frame.0),
            cursor_sequence(&second_frame.0),
            cursor_sequence(&third_frame.0),
            cursor_sequence(&fourth_frame.0),
        ],
        [1, 2, 3, 4]
    );

    let replay_response = app
        .clone()
        .oneshot(event_request(&format!(
            "/v1/events?cursor={}",
            first_frame.0
        )))
        .await
        .expect("aggregate replay response");
    assert_eq!(replay_response.status(), StatusCode::OK);
    let mut replay = replay_response.into_body().into_data_stream();
    assert!(
        next_sse_chunk(&mut replay)
            .await
            .starts_with(b": stream open")
    );
    for expected in [second_frame, third_frame, fourth_frame] {
        let actual = message_frame_from_chunk(&next_sse_chunk(&mut replay).await);
        assert_eq!(actual, expected);
    }

    first_handle.end();
    second_handle.end();
    drop(stream);
    drop(replay);
}

#[tokio::test]
async fn changed_instance_and_thread_filters_empty_replay_then_accept_one_live_event() {
    let (primary, primary_handle) =
        FakeRealtimeProvider::realtime("telegram-primary", drop_channel().0);
    let (archive, archive_handle) =
        FakeRealtimeProvider::realtime("telegram-archive", drop_channel().0);
    let app = app_with(vec![Arc::new(primary), Arc::new(archive)], 15_000);
    let keeper_response = app
        .clone()
        .oneshot(event_request("/v1/events"))
        .await
        .expect("aggregate keeper response");
    let mut keeper = keeper_response.into_body().into_data_stream();
    assert!(
        next_sse_chunk(&mut keeper)
            .await
            .starts_with(b": stream open")
    );

    primary_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000062",
        "primary-before-cursor-but-filter-match",
    ));
    let primary_frame = message_frame_from_chunk(&next_sse_chunk(&mut keeper).await);
    archive_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000061",
        "archive-cursor-anchor",
    ));
    let archive_frame = message_frame_from_chunk(&next_sse_chunk(&mut keeper).await);
    assert_eq!(
        cursor_sequence(&primary_frame.0) + 1,
        cursor_sequence(&archive_frame.0)
    );

    // The reconnect changes both filters. There is no matching retained event
    // after the saved global cursor, so the first post-open message must be a
    // newly appended live event from the selected configured instance/thread.
    let filtered_response = app
        .clone()
        .oneshot(event_request(&format!(
            "/v1/events?provider=telegram-primary&thread_id=00000000-0000-0000-0000-000000000062&cursor={}",
            archive_frame.0
        )))
        .await
        .expect("changed-filter reconnect response");
    assert_eq!(filtered_response.status(), StatusCode::OK);
    let mut filtered = filtered_response.into_body().into_data_stream();
    assert!(
        next_sse_chunk(&mut filtered)
            .await
            .starts_with(b": stream open")
    );

    primary_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000062",
        "changed-filter-live",
    ));
    let live = message_frame_from_chunk(&next_sse_chunk(&mut filtered).await);
    assert!(live.1.contains("\"body\":\"changed-filter-live\""));
    assert!(!live.1.contains("primary-before-cursor-but-filter-match"));
    assert!(!live.1.contains("archive-cursor-anchor"));

    primary_handle.end();
    archive_handle.end();
    drop(keeper);
    drop(filtered);
}

#[tokio::test]
async fn aggregate_subscriber_does_not_follow_a_restarted_provider_generation() {
    use tokio_stream::StreamExt;

    let (first_provider, first_handle) = FakeRealtimeProvider::realtime("first", drop_channel().0);
    let (second_provider, second_handle) =
        FakeRealtimeProvider::realtime("second", drop_channel().0);
    let app = app_with(
        vec![Arc::new(first_provider), Arc::new(second_provider)],
        15_000,
    );
    let aggregate_response = app
        .clone()
        .oneshot(event_request("/v1/events"))
        .await
        .expect("aggregate response");
    let mut aggregate = aggregate_response.into_body().into_data_stream();
    let opening = aggregate
        .next()
        .await
        .expect("aggregate stream opens")
        .expect("opening bytes");
    assert!(opening.starts_with(b": stream open"));

    first_handle.emit_error(&IrisError::SlowConsumer);
    let terminal = tokio::time::timeout(Duration::from_secs(1), aggregate.next())
        .await
        .expect("aggregate receives the first terminal frame")
        .expect("terminal frame chunk")
        .expect("terminal frame bytes");
    assert!(String::from_utf8_lossy(&terminal).contains("slow_consumer"));

    let restarted_response = app
        .clone()
        .oneshot(event_request("/v1/events?provider=first"))
        .await
        .expect("restarted filtered response");
    assert_eq!(restarted_response.status(), StatusCode::OK);
    let mut restarted = restarted_response.into_body().into_data_stream();
    let opening = restarted
        .next()
        .await
        .expect("restarted stream opens")
        .expect("restarted opening bytes");
    assert!(opening.starts_with(b": stream open"));

    first_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000041",
        "new-generation-only",
    ));
    let restarted_message = tokio::time::timeout(Duration::from_secs(1), restarted.next())
        .await
        .expect("restarted provider receives its message")
        .expect("restarted message chunk")
        .expect("restarted message bytes");
    assert!(String::from_utf8_lossy(&restarted_message).contains("new-generation-only"));

    assert!(
        tokio::time::timeout(Duration::from_millis(100), aggregate.next())
            .await
            .is_err(),
        "old aggregate subscription must not receive the restarted provider generation"
    );

    first_handle.end();
    second_handle.end();
    drop(aggregate);
    drop(restarted);
}

#[tokio::test]
async fn unfiltered_omits_unavailable_realtime_providers() {
    let (healthy, healthy_handle) = FakeRealtimeProvider::realtime("healthy", drop_channel().0);
    let (broken, _broken_handle) = FakeRealtimeProvider::failing("broken", drop_channel().0);
    let app = app_with(vec![Arc::new(healthy), Arc::new(broken)], 15_000);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    healthy_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000001",
        "hello",
    ));
    healthy_handle.end();
    let body = read_body(response).await;
    assert!(body.contains("hello"));
    // The broken provider was omitted, not fatal.
    assert!(!body.contains("broken"));
}

#[tokio::test]
async fn terminal_error_frame_uses_public_code_and_sanitized_message() {
    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000015",
        "queued before terminal",
    ));
    handle.emit_error(&IrisError::RealtimeRetryExhausted {
        attempts: 3,
        last_error: "telegram getUpdates transient HTTP 429 at https://api.telegram.org/bot123456789:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdef0123456789/getUpdates failed".to_string(),
    });
    let body = read_body(response).await;
    let events = sse_events(&body);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].0, "message");
    assert!(events[0].1.contains("queued before terminal"));
    assert_eq!(events[1].0, "error");
    let payload: serde_json::Value = serde_json::from_str(&events[1].1).unwrap();
    assert_eq!(payload["provider"], "fake");
    assert_eq!(payload["code"], "retry_exhausted");
    let message_text = payload["message"].as_str().unwrap();
    assert!(!message_text.contains("api.telegram.org"));
    assert!(!message_text.contains("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdef"));
}

#[tokio::test]
async fn public_error_codes_cover_the_five_classes() {
    use iris_server::sse::public_error_code;
    assert_eq!(public_error_code(&IrisError::SlowConsumer), "slow_consumer");
    assert_eq!(
        public_error_code(&IrisError::RealtimeRetryExhausted {
            attempts: 3,
            last_error: String::new()
        }),
        "retry_exhausted"
    );
    assert_eq!(
        public_error_code(&IrisError::Provider {
            provider: "telegram".into(),
            message: "telegram getUpdates conflict (HTTP 409)".into(),
        }),
        "telegram_conflict"
    );
    assert_eq!(
        public_error_code(&IrisError::Storage("hash chain".into())),
        "audit_failed"
    );
    assert_eq!(
        public_error_code(&IrisError::Provider {
            provider: "telegram".into(),
            message: "telegram getUpdates terminal HTTP 400".into(),
        }),
        "provider_failed"
    );
}

// ---------------------------------------------------------------------------
// Aggregate semantics
// ---------------------------------------------------------------------------

#[tokio::test]
async fn aggregate_keeps_healthy_branch_after_one_errors() {
    let (a, a_handle) = FakeRealtimeProvider::realtime("a", drop_channel().0);
    let (b, b_handle) = FakeRealtimeProvider::realtime("b", drop_channel().0);
    let app = app_with(vec![Arc::new(a), Arc::new(b)], 15_000);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    // Branch a errors terminally.
    a_handle.emit_error(&IrisError::SlowConsumer);
    // Branch b keeps delivering, then ends so the aggregate can close.
    b_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000003",
        "still alive",
    ));
    b_handle.end();
    let body = read_body(response).await;
    let events = sse_events(&body);
    let has_a_error = events
        .iter()
        .any(|(name, data)| name == "error" && data.contains("\"provider\":\"a\""));
    let has_b_message = events
        .iter()
        .any(|(name, data)| name == "message" && data.contains("still alive"));
    assert!(has_a_error, "body: {body}");
    assert!(has_b_message, "body: {body}");
}

#[tokio::test]
async fn filtered_provider_stream_closes_after_its_error() {
    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events?provider=fake")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    handle.emit_error(&IrisError::SlowConsumer);
    let body = read_body(response).await;
    let events = sse_events(&body);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].0, "error");
    let payload: serde_json::Value = serde_json::from_str(&events[0].1).unwrap();
    assert_eq!(payload["code"], "slow_consumer");
}

#[tokio::test]
async fn thread_filter_drops_non_matching_events() {
    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events?thread_id=00000000-0000-0000-0000-000000000009")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000001",
        "wrong thread",
    ));
    handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000009",
        "right thread",
    ));
    handle.end();
    let body = read_body(response).await;
    let events = sse_events(&body);
    assert_eq!(events.len(), 1);
    let payload: serde_json::Value = serde_json::from_str(&events[0].1).unwrap();
    assert_eq!(payload["body"], "right thread");
}

#[tokio::test]
async fn concurrent_subscribers_share_one_upstream_and_each_receive_once() {
    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let (first, second) = tokio::join!(
        app.clone()
            .oneshot(event_request("/v1/events?provider=fake")),
        app.oneshot(event_request("/v1/events?provider=fake")),
    );
    let first = first.expect("first response");
    let second = second.expect("second response");
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(handle.subscribe_count.load(Ordering::SeqCst), 1);

    handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000010",
        "shared once",
    ));
    handle.end();
    for response in [first, second] {
        let body = read_body(response).await;
        let messages: Vec<serde_json::Value> = sse_events(&body)
            .into_iter()
            .filter(|(name, _)| name == "message")
            .map(|(_, data)| serde_json::from_str(&data).expect("message JSON"))
            .collect();
        assert_eq!(messages.len(), 1, "body: {body}");
        assert_eq!(messages[0]["body"], "shared once");
    }
}

#[tokio::test]
async fn nonfinal_disconnect_keeps_the_shared_upstream_alive_until_final_drop() {
    use tokio_stream::StreamExt;

    let (drop_tx, mut drop_rx) = drop_channel();
    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_tx);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let (first, second) = tokio::join!(
        app.clone()
            .oneshot(event_request("/v1/events?provider=fake")),
        app.oneshot(event_request("/v1/events?provider=fake")),
    );
    let mut first_data = first
        .expect("first response")
        .into_body()
        .into_data_stream();
    let mut second_data = second
        .expect("second response")
        .into_body()
        .into_data_stream();
    let first_open = first_data
        .next()
        .await
        .expect("first stream opens")
        .expect("first opening bytes");
    let second_open = second_data
        .next()
        .await
        .expect("second stream opens")
        .expect("second opening bytes");
    assert!(first_open.starts_with(b": stream open"));
    assert!(second_open.starts_with(b": stream open"));
    assert_eq!(handle.subscribe_count.load(Ordering::SeqCst), 1);

    drop(first_data);
    handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000013",
        "survives nonfinal disconnect",
    ));
    let delivered = tokio::time::timeout(Duration::from_secs(1), second_data.next())
        .await
        .expect("remaining subscriber receives a message")
        .expect("remaining message chunk")
        .expect("remaining message bytes");
    assert!(
        String::from_utf8_lossy(&delivered).contains("survives nonfinal disconnect"),
        "chunk: {delivered:?}"
    );
    assert!(
        drop_rx.try_recv().is_err(),
        "upstream must outlive a nonfinal drop"
    );

    drop(second_data);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), drop_rx.recv())
            .await
            .expect("final drop cancels and joins upstream")
            .is_some()
    );
}

#[tokio::test]
async fn slow_consumer_releases_the_final_shared_upstream() {
    use tokio_stream::StreamExt;

    let (drop_tx, mut drop_rx) = drop_channel();
    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_tx);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let response = app
        .oneshot(event_request("/v1/events?provider=fake"))
        .await
        .expect("response");
    let mut data = response.into_body().into_data_stream();
    let opening = data
        .next()
        .await
        .expect("stream opens")
        .expect("opening bytes");
    assert!(opening.starts_with(b": stream open"));

    // Leave the body unread after the opening frame. This fills the wire and
    // branch queues, then the broker's bounded live queue, without relying on
    // a wall-clock race.
    for index in 0..700 {
        let body = format!("burst-{index}");
        handle.emit(&sample_message(
            "00000000-0000-0000-0000-000000000014",
            &body,
        ));
    }

    assert!(
        tokio::time::timeout(Duration::from_secs(2), drop_rx.recv())
            .await
            .expect("slow-consumer cleanup completes")
            .is_some(),
        "final broker demand must cancel the provider stream"
    );
    assert_eq!(handle.subscribe_count.load(Ordering::SeqCst), 1);
    drop(data);
}

#[tokio::test]
async fn aggregate_slow_consumer_after_provider_error_releases_survivor() {
    use tokio_stream::StreamExt;

    let (a_drop_tx, mut a_drop_rx) = drop_channel();
    let (b_drop_tx, mut b_drop_rx) = drop_channel();
    let (provider_a, handle_a) = FakeRealtimeProvider::realtime("a", a_drop_tx);
    let (provider_b, handle_b) = FakeRealtimeProvider::realtime("b", b_drop_tx);
    let app = app_with(vec![Arc::new(provider_a), Arc::new(provider_b)], 15_000);
    let response = app
        .oneshot(event_request("/v1/events"))
        .await
        .expect("aggregate response");
    let mut data = response.into_body().into_data_stream();
    let opening = data
        .next()
        .await
        .expect("stream opens")
        .expect("opening bytes");
    assert!(opening.starts_with(b": stream open"));

    // Wait for A's worker to finish marking the subscriber's terminal watch
    // before driving B. This establishes failure-before-backpressure without
    // depending on scheduler luck or a sleep.
    handle_a.emit_error(&IrisError::Provider {
        provider: "a".into(),
        message: "synthetic upstream failure".into(),
    });
    assert!(
        tokio::time::timeout(Duration::from_secs(1), a_drop_rx.recv())
            .await
            .expect("failed provider worker finishes")
            .is_some(),
        "A's failed upstream must be dropped before B is saturated"
    );
    assert!(
        b_drop_rx.try_recv().is_err(),
        "a surviving provider must remain demanded after A fails"
    );

    // Leave the HTTP body open after its opening chunk. The aggregate's
    // ordered frame path fills the wire, frame, and broker queues; the final
    // slow-consumer eviction must then release B without reading or dropping
    // the body.
    // The 700 events exceed the broker's bounded live queue while the frame
    // and wire queues remain occupied by the unread body, but stay below the
    // synthetic provider's 1024-entry input buffer so the fixture itself does
    // not drop the burst before the broker makes its eviction decision.
    for index in 0..700 {
        handle_b.emit(&sample_message(
            "00000000-0000-0000-0000-000000000015",
            &format!("aggregate-burst-{index}"),
        ));
    }

    assert!(
        tokio::time::timeout(Duration::from_secs(2), b_drop_rx.recv())
            .await
            .expect("aggregate slow-consumer cleanup completes")
            .is_some(),
        "final aggregate eviction must cancel the surviving provider"
    );
    drop(data);
}

#[tokio::test]
async fn preparation_race_creates_one_upstream_owner() {
    let (entered_tx, mut entered_rx) = mpsc::channel(2);
    let release = Arc::new(Notify::new());
    let (provider, handle) =
        FakeRealtimeProvider::delayed("fake", drop_channel().0, entered_tx, release.clone());
    let app = app_with(vec![Arc::new(provider)], 15_000);

    let first_app = app.clone();
    let first = tokio::spawn(async move {
        first_app
            .oneshot(event_request("/v1/events?provider=fake"))
            .await
            .expect("first response")
    });
    assert!(
        entered_rx.recv().await.is_some(),
        "first preparation entered"
    );

    let second_app = app.clone();
    let second = tokio::spawn(async move {
        second_app
            .oneshot(event_request("/v1/events?provider=fake"))
            .await
            .expect("second response")
    });
    release.notify_one();

    let first = first.await.expect("first task");
    let second = second.await.expect("second task");
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(handle.subscribe_count.load(Ordering::SeqCst), 1);
    handle.end();
    let _ = read_body(first).await;
    let _ = read_body(second).await;
}

#[tokio::test]
async fn cancelled_first_preparation_releases_waiters_for_a_fresh_attempt() {
    let (entered_tx, mut entered_rx) = mpsc::channel(3);
    let release = Arc::new(Notify::new());
    let (provider, handle) =
        FakeRealtimeProvider::delayed("fake", drop_channel().0, entered_tx, release.clone());
    let app = app_with(vec![Arc::new(provider)], 15_000);

    let first_app = app.clone();
    let first = tokio::spawn(async move {
        first_app
            .oneshot(event_request("/v1/events?provider=fake"))
            .await
            .expect("cancelled request must not complete")
    });
    assert!(
        entered_rx.recv().await.is_some(),
        "first preparation entered"
    );
    first.abort();
    assert!(first.await.is_err(), "first request was cancelled");

    let second_app = app.clone();
    let second = tokio::spawn(async move {
        second_app
            .oneshot(event_request("/v1/events?provider=fake"))
            .await
            .expect("second response")
    });
    assert!(
        tokio::time::timeout(Duration::from_secs(1), entered_rx.recv())
            .await
            .expect("a fresh preparation must start")
            .is_some()
    );
    release.notify_one();
    let second = second.await.expect("second task");
    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(handle.subscribe_count.load(Ordering::SeqCst), 2);
    handle.end();
    let _ = read_body(second).await;
}

#[tokio::test]
async fn cursor_eviction_during_readiness_returns_expiry_and_rolls_back_demand() {
    let (anchor, anchor_handle) = FakeRealtimeProvider::realtime("anchor", drop_channel().0);
    let (entered_tx, mut entered_rx) = mpsc::channel(3);
    let release = Arc::new(Notify::new());
    let (slow_drop_tx, mut slow_drop_rx) = drop_channel();
    let (slow, slow_handle) =
        FakeRealtimeProvider::delayed("slow", slow_drop_tx, entered_tx, release.clone());
    let slow_subscribe_count = slow_handle.subscribe_count.clone();
    let app = app_with(vec![Arc::new(anchor), Arc::new(slow)], 15_000);

    let anchor_response = app
        .clone()
        .oneshot(event_request("/v1/events?provider=anchor"))
        .await
        .expect("anchor response");
    let mut anchor_stream = anchor_response.into_body().into_data_stream();
    assert!(
        next_sse_chunk(&mut anchor_stream)
            .await
            .starts_with(b": stream open")
    );
    anchor_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000071",
        "cursor-before-readiness-race",
    ));
    let anchor_cursor = message_frame_from_chunk(&next_sse_chunk(&mut anchor_stream).await).0;

    let pending_app = app.clone();
    let pending_cursor = anchor_cursor.clone();
    let pending = tokio::spawn(async move {
        pending_app
            .oneshot(event_request(&format!(
                "/v1/events?provider=slow&cursor={pending_cursor}"
            )))
            .await
            .expect("pending reconnect response")
    });
    assert!(
        tokio::time::timeout(Duration::from_secs(1), entered_rx.recv())
            .await
            .expect("slow provider readiness begins")
            .is_some()
    );

    // The reconnect passed its preflight check and is now blocked before the
    // atomic register. Accept 512 later anchor events through the keeper so
    // the saved cursor is definitely evicted while readiness is pending.
    for index in 0..512 {
        anchor_handle.emit(&sample_message(
            "00000000-0000-0000-0000-000000000072",
            &format!("eviction-{index}"),
        ));
        let _ = next_sse_chunk(&mut anchor_stream).await;
    }
    release.notify_one();
    let expired = pending.await.expect("pending task");
    assert_eq!(expired.status(), StatusCode::CONFLICT);
    let expired_body: serde_json::Value = serde_json::from_str(&read_body(expired).await).unwrap();
    assert_eq!(expired_body["error"], "replay_cursor_expired");
    assert_eq!(
        cursor_sequence(expired_body["oldest_cursor"].as_str().unwrap()),
        2
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(1), slow_drop_rx.recv())
            .await
            .expect("failed registration drops its prepared stream")
            .is_some(),
        "expired registration must not retain the uncommitted provider stream"
    );

    // The prepared stream was never committed into an HTTP registration. A
    // fresh attempt must be able to start, proving the failed commit cleared
    // the Starting entry rather than leaving a stale owner behind.
    assert_eq!(slow_subscribe_count.load(Ordering::SeqCst), 1);
    let latest_cursor = cursor_with_sequence(&anchor_cursor, 513);
    let retry_app = app.clone();
    let retry = tokio::spawn(async move {
        retry_app
            .oneshot(event_request(&format!(
                "/v1/events?provider=slow&cursor={latest_cursor}"
            )))
            .await
            .expect("retry response")
    });
    assert!(
        tokio::time::timeout(Duration::from_secs(1), entered_rx.recv())
            .await
            .expect("retry readiness begins after rollback")
            .is_some()
    );
    release.notify_one();
    let retry_response = retry.await.expect("retry task");
    assert_eq!(retry_response.status(), StatusCode::OK);
    let mut retry_stream = retry_response.into_body().into_data_stream();
    assert!(
        next_sse_chunk(&mut retry_stream)
            .await
            .starts_with(b": stream open")
    );
    drop(retry_stream);
    assert_eq!(slow_subscribe_count.load(Ordering::SeqCst), 2);

    anchor_handle.end();
    slow_handle.end();
    drop(anchor_stream);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), slow_drop_rx.recv())
            .await
            .expect("retry registration joins its provider stream")
            .is_some()
    );
}

#[tokio::test]
async fn successful_registration_boundary_replays_active_event_and_then_live() {
    use tokio_stream::StreamExt;

    let (entered_tx, mut entered_rx) = mpsc::channel(1);
    let release = Arc::new(Notify::new());
    let (active, active_handle) = FakeRealtimeProvider::realtime("active", drop_channel().0);
    let (delayed, delayed_handle) =
        FakeRealtimeProvider::delayed("delayed", drop_channel().0, entered_tx, release.clone());
    let app = app_with(vec![Arc::new(active), Arc::new(delayed)], 15_000);

    // Keep one provider active while the aggregate reconnect prepares its
    // second provider. This gives the boundary a real retained/live source.
    let keeper_response = app
        .clone()
        .oneshot(event_request("/v1/events?provider=active"))
        .await
        .expect("active keeper response");
    let mut keeper = keeper_response.into_body().into_data_stream();
    assert!(
        next_sse_chunk(&mut keeper)
            .await
            .starts_with(b": stream open")
    );

    let anchor = sample_message_with_id(
        "00000000-0000-0000-0000-000000000091",
        "registration-anchor",
        "00000000-0000-0000-0000-000000000191",
    );
    let anchor_wire = serde_json::to_string(&anchor).expect("anchor JSON");
    active_handle.emit(&anchor);
    let anchor_frame = message_frame_from_chunk(&next_sse_chunk(&mut keeper).await);
    assert_eq!(anchor_frame.1, anchor_wire);

    let pending_app = app.clone();
    let pending_cursor = anchor_frame.0.clone();
    let pending = tokio::spawn(async move {
        pending_app
            .oneshot(event_request(&format!(
                "/v1/events?cursor={pending_cursor}"
            )))
            .await
            .expect("aggregate reconnect response")
    });
    assert!(
        tokio::time::timeout(Duration::from_secs(1), entered_rx.recv())
            .await
            .expect("delayed provider readiness begins")
            .is_some()
    );

    // This event is accepted while the second provider is still preparing. It
    // must be in the atomic replay snapshot, not lost between preflight and
    // registration.
    let during = sample_message_with_id(
        "00000000-0000-0000-0000-000000000092",
        "during-registration",
        "00000000-0000-0000-0000-000000000192",
    );
    let during_wire = serde_json::to_string(&during).expect("during-registration JSON");
    active_handle.emit(&during);
    let during_frame = message_frame_from_chunk(&next_sse_chunk(&mut keeper).await);
    assert_eq!(during_frame.1, during_wire);
    assert_eq!(
        cursor_sequence(&during_frame.0),
        cursor_sequence(&anchor_frame.0) + 1
    );

    release.notify_one();
    let aggregate_response = pending.await.expect("aggregate reconnect task");
    assert_eq!(aggregate_response.status(), StatusCode::OK);
    assert_eq!(delayed_handle.subscribe_count.load(Ordering::SeqCst), 1);
    let mut aggregate = aggregate_response.into_body().into_data_stream();
    assert!(
        next_sse_chunk(&mut aggregate)
            .await
            .starts_with(b": stream open")
    );
    assert_eq!(
        message_frame_from_chunk(&next_sse_chunk(&mut aggregate).await),
        during_frame
    );

    let after = sample_message_with_id(
        "00000000-0000-0000-0000-000000000093",
        "after-registration",
        "00000000-0000-0000-0000-000000000193",
    );
    let after_wire = serde_json::to_string(&after).expect("after-registration JSON");
    active_handle.emit(&after);
    let after_keeper_frame = message_frame_from_chunk(&next_sse_chunk(&mut keeper).await);
    let after_frame = message_frame_from_chunk(&next_sse_chunk(&mut aggregate).await);
    assert_eq!(after_keeper_frame.1, after_wire);
    assert_eq!(after_frame, after_keeper_frame);
    assert_eq!(
        cursor_sequence(&after_frame.0),
        cursor_sequence(&during_frame.0) + 1
    );

    drop(keeper);
    active_handle.end();
    delayed_handle.end();
    let extra = tokio::time::timeout(Duration::from_secs(2), aggregate.next())
        .await
        .expect("registration-boundary stream reaches its controlled end");
    assert!(
        extra.is_none(),
        "registration-boundary replay contained an extra frame"
    );
    drop(aggregate);
}

#[tokio::test]
async fn stalled_aggregate_preparation_does_not_block_ready_filtered_claim() {
    let (slow_entered_tx, mut slow_entered_rx) = mpsc::channel(2);
    let slow_release = Arc::new(Notify::new());
    let (ready, ready_handle) = FakeRealtimeProvider::realtime("ready", drop_channel().0);
    let (slow, _slow_handle) = FakeRealtimeProvider::delayed(
        "slow",
        drop_channel().0,
        slow_entered_tx,
        slow_release.clone(),
    );
    let app = app_with(vec![Arc::new(ready), Arc::new(slow)], 15_000);

    let initial = app
        .clone()
        .oneshot(event_request("/v1/events?provider=ready"))
        .await
        .expect("initial ready response");
    assert_eq!(ready_handle.subscribe_count.load(Ordering::SeqCst), 1);

    let aggregate_app = app.clone();
    let aggregate = tokio::spawn(async move {
        aggregate_app
            .oneshot(event_request("/v1/events"))
            .await
            .expect("aggregate response")
    });
    assert!(
        slow_entered_rx.recv().await.is_some(),
        "aggregate began only the slow preparation"
    );

    let filtered = tokio::time::timeout(
        Duration::from_secs(1),
        app.clone()
            .oneshot(event_request("/v1/events?provider=ready")),
    )
    .await
    .expect("ready filtered request must not wait for slow preparation")
    .expect("ready filtered response");
    assert_eq!(filtered.status(), StatusCode::OK);
    assert_eq!(ready_handle.subscribe_count.load(Ordering::SeqCst), 1);

    slow_release.notify_one();
    let aggregate = aggregate.await.expect("aggregate task");
    drop(initial);
    drop(filtered);
    drop(aggregate);
}

#[tokio::test]
async fn independent_same_type_configured_ids_own_independent_upstreams() {
    let (first_provider, first_handle) =
        FakeRealtimeProvider::realtime("telegram-primary", drop_channel().0);
    let (second_provider, second_handle) =
        FakeRealtimeProvider::realtime("telegram-archive", drop_channel().0);
    let app = app_with(
        vec![Arc::new(first_provider), Arc::new(second_provider)],
        15_000,
    );
    let first = app
        .clone()
        .oneshot(event_request("/v1/events?provider=telegram-primary"))
        .await
        .expect("primary response");
    let second = app
        .oneshot(event_request("/v1/events?provider=telegram-archive"))
        .await
        .expect("archive response");
    assert_eq!(first_handle.subscribe_count.load(Ordering::SeqCst), 1);
    assert_eq!(second_handle.subscribe_count.load(Ordering::SeqCst), 1);

    first_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000011",
        "primary message",
    ));
    second_handle.emit(&sample_message(
        "00000000-0000-0000-0000-000000000012",
        "archive message",
    ));
    first_handle.end();
    second_handle.end();
    let first_body = read_body(first).await;
    let second_body = read_body(second).await;
    assert!(first_body.contains("primary message"), "body: {first_body}");
    assert!(
        !first_body.contains("archive message"),
        "body: {first_body}"
    );
    assert!(
        second_body.contains("archive message"),
        "body: {second_body}"
    );
    assert!(
        !second_body.contains("primary message"),
        "body: {second_body}"
    );
}

#[tokio::test]
async fn ending_or_panicking_upstream_restarts_without_stale_running_owner() {
    let (provider, handle) = FakeRealtimeProvider::realtime("ending", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let first = app
        .clone()
        .oneshot(event_request("/v1/events?provider=ending"))
        .await
        .expect("first response");
    handle.end();
    let _ = read_body(first).await;
    let second = app
        .oneshot(event_request("/v1/events?provider=ending"))
        .await
        .expect("second response after end");
    assert_eq!(handle.subscribe_count.load(Ordering::SeqCst), 2);
    handle.end();
    let _ = read_body(second).await;

    let (panic_provider, panic_handle) = FakeRealtimeProvider::panicking("panic", drop_channel().0);
    let panic_app = app_with(vec![Arc::new(panic_provider)], 15_000);
    for expected_starts in [1, 2] {
        let response = panic_app
            .clone()
            .oneshot(event_request("/v1/events?provider=panic"))
            .await
            .expect("panic response");
        let body = tokio::time::timeout(Duration::from_secs(1), read_body(response))
            .await
            .expect("panic must close its HTTP branch");
        let errors: Vec<(String, String)> = sse_events(&body)
            .into_iter()
            .filter(|(name, _)| name == "error")
            .collect();
        assert_eq!(errors.len(), 1, "body: {body}");
        assert!(errors[0].1.contains("provider_failed"), "body: {body}");
        assert_eq!(
            panic_handle.subscribe_count.load(Ordering::SeqCst),
            expected_starts
        );
    }
}

// ---------------------------------------------------------------------------
// Heartbeat
// ---------------------------------------------------------------------------

#[tokio::test]
async fn heartbeat_emitted_on_wire_idle() {
    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 20);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    // Idle past two heartbeat windows, then end.
    tokio::time::sleep(Duration::from_millis(60)).await;
    handle.end();
    let body = read_body(response).await;
    let heartbeats = body.matches(": heartbeat").count();
    assert!(heartbeats >= 2, "body: {body}");
}

#[tokio::test]
async fn filtered_out_events_do_not_reset_the_heartbeat() {
    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_channel().0);
    let app = app_with(vec![Arc::new(provider)], 40);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events?thread_id=00000000-0000-0000-0000-000000000009")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    // Filtered-out events stream in across the idle window.
    for _ in 0..6 {
        handle.emit(&sample_message(
            "00000000-0000-0000-0000-000000000001",
            "wrong thread",
        ));
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    handle.end();
    let body = read_body(response).await;
    let heartbeats = body.matches(": heartbeat").count();
    assert!(heartbeats >= 1, "body: {body}");
    assert!(!body.contains("wrong thread"));
}

// ---------------------------------------------------------------------------
// Disconnect cleanup
// ---------------------------------------------------------------------------

#[tokio::test]
async fn dropping_the_connection_releases_the_subscription() {
    use tokio_stream::StreamExt;
    let (drop_tx, mut drop_rx) = drop_channel();
    let (provider, handle) = FakeRealtimeProvider::realtime("fake", drop_tx);
    let app = app_with(vec![Arc::new(provider)], 15_000);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v1/events")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    // Establish the stream (read the first chunk — the open comment),
    // then drop the body: the client disconnect.
    let (parts, body) = response.into_parts();
    let _ = parts;
    let mut data = body.into_data_stream();
    let first = data
        .next()
        .await
        .expect("stream opens with a chunk")
        .expect("chunk is bytes");
    assert!(first.starts_with(b": stream open"), "first: {first:?}");
    drop(data);
    let dropped = tokio::time::timeout(Duration::from_secs(2), drop_rx.recv())
        .await
        .expect("drop signal within 2s")
        .is_some();
    assert!(dropped, "provider stream must be dropped on disconnect");
    let _ = handle;
}

/// Fresh drop-signal channel pair.
fn drop_channel() -> (mpsc::Sender<()>, mpsc::Receiver<()>) {
    mpsc::channel(4)
}
