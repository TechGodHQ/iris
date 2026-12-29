//! Realtime SSE surface — the `GET /v1/events` `subscribe_events` handler.
//!
//! This module implements the frozen `add-realtime-subscriptions` design's
//! SSE surface: provider selection (422 for an unusable filtered provider,
//! 503 when no capability-positive provider can subscribe), broker-owned
//! per-instance upstream lifecycle, a wire driver over broker registrations,
//! the five public terminal error codes with sanitized messages, a wire-idle
//! comment heartbeat, and disconnect-driven subscriber cleanup. Providers
//! supply [`MessageStream`]s through
//! [`MessageProvider::subscribe_realtime`](iris_core::MessageProvider); the
//! broker, not an individual HTTP request, owns consumption and fan-out.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::{
    body::Body,
    extract::{Query, State},
    http::{StatusCode, header},
    response::Response,
};
use iris_core::{IrisError, MessageProvider};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::mpsc;
use tokio_stream::Stream;

use crate::{
    app::AppState,
    replay_broker::{
        BrokerEvent, BrokerSubscription, RegisterError, ReplayCursor, ReplayFilter,
        RetainedMessage, SubscriberTerminal,
    },
    routes::{invalid_replay_cursor_response, replay_cursor_expired_response},
};

/// Default wire-idle heartbeat interval (design-frozen at 15 seconds).
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

/// Minimum heartbeat interval accepted by [`SseSettings::validate`].
const MIN_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(10);

/// Validated SSE settings.
///
/// The heartbeat interval follows the promoted COD-368 convention: numeric
/// parameters that control loop behavior are validated against a minimum
/// bound in [`SseSettings::validate`], not just parsed. Tests shrink the
/// interval for deterministic heartbeat assertions instead of sleeping a
/// real 15-second window.
#[derive(Debug, Clone)]
pub struct SseSettings {
    /// Maximum wire-idle time before an SSE comment heartbeat is written.
    pub heartbeat_interval: Duration,
}

impl Default for SseSettings {
    fn default() -> Self {
        Self {
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
        }
    }
}

impl SseSettings {
    /// Validate settings, rejecting a heartbeat below the minimum bound.
    ///
    /// # Errors
    /// Returns [`IrisError::Config`] when `heartbeat_interval` is below
    /// 10ms (a zero or near-zero interval would spin the driver loop).
    pub fn validate(&self) -> iris_core::Result<()> {
        if self.heartbeat_interval < MIN_HEARTBEAT_INTERVAL {
            return Err(IrisError::Config(
                "sse heartbeat_interval must be at least 10ms".into(),
            ));
        }
        Ok(())
    }
}

/// Query parameters of `GET /v1/events`.
#[derive(Debug, Default, Deserialize)]
pub struct SubscribeEventsQuery {
    /// Optional exact-match provider filter.
    pub provider: Option<String>,
    /// Optional exact-match Iris thread filter.
    pub thread_id: Option<String>,
    /// Optional opaque broker cursor used to resume retained delivery.
    pub cursor: Option<String>,
}

/// A rendered SSE frame ready for the wire.
#[derive(Debug)]
struct WireFrame(String);

/// The `GET /v1/events` SSE handler.
///
/// SSE-only: stream responses carry `Content-Type:
/// text/event-stream; charset=utf-8` and `Cache-Control: no-cache`.
/// Provider-selection failures are ordinary HTTP statuses (422/503) with
/// JSON bodies, decided before any stream frame is written.
pub(crate) async fn subscribe_events(
    State(state): State<AppState>,
    Query(query): Query<SubscribeEventsQuery>,
) -> Response {
    if let Err(error) = state.sse.validate() {
        return json_status(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({ "error": "invalid_sse_settings", "detail": error.to_string() }),
        );
    }

    let cursor = match query.cursor.as_deref() {
        Some(value) => match ReplayCursor::parse_wire_value(value) {
            Ok(cursor) => Some(cursor),
            Err(()) => return invalid_replay_cursor_response(),
        },
        None => None,
    };
    if let Some(cursor) = cursor
        && let Err(RegisterError::Expired { oldest_cursor }) =
            state.replay_broker.validate_cursor(cursor)
    {
        return replay_cursor_expired_response(oldest_cursor);
    }

    let (subscription, inbox) = match select_subscription(&state, &query, cursor).await {
        Ok(subscription) => subscription,
        Err(status) => return *status,
    };

    // Read the durable generation only after the live registration is active.
    // A commit that lands from now on is queued for this subscriber, while any
    // earlier commit is inside the durable snapshot the consumer opens next.
    let ready_generation = if inbox {
        let Some(store) = state.ingest.as_ref() else {
            return json_status(
                StatusCode::SERVICE_UNAVAILABLE,
                &json!({ "error": "inbox_unavailable" }),
            );
        };
        match store.current_commit_generation().await {
            Ok(generation) => Some(generation),
            Err(error) => {
                tracing::error!(
                    %error,
                    "cannot read durable commit generation for SSE registration"
                );
                return json_status(
                    StatusCode::SERVICE_UNAVAILABLE,
                    &json!({ "error": "inbox_unavailable" }),
                );
            }
        }
    } else {
        None
    };

    let body_stream =
        spawn_sse_pipeline(subscription, state.sse.heartbeat_interval, ready_generation);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(Body::from_stream(body_stream))
        .expect("static SSE response parts are valid")
}

/// Resolve provider selection, then register broker-owned branches.
///
/// Metadata selection happens before broker registration. A filtered request
/// whose selected provider cannot establish its first shared upstream retains
/// HTTP 422; an aggregate request omits a provider that cannot establish and
/// retains HTTP 503 when none can establish.
async fn select_subscription(
    state: &AppState,
    query: &SubscribeEventsQuery,
    cursor: Option<ReplayCursor>,
) -> std::result::Result<(BrokerSubscription, bool), Box<Response>> {
    let (providers, inbox) = match query.provider.as_deref() {
        Some(provider_id) => (select_filtered(state, provider_id)?, false),
        None => (select_aggregate(state), state.ingest.is_some()),
    };
    let filter = ReplayFilter {
        provider_id: query.provider.clone(),
        thread_id: query.thread_id.clone(),
    };
    let result = state
        .replay_broker
        .subscribe_many_with_inbox(providers, filter, cursor, inbox)
        .await;
    let result = match result {
        Ok(result) => result,
        Err(RegisterError::Expired { oldest_cursor }) => {
            return Err(Box::new(replay_cursor_expired_response(oldest_cursor)));
        }
    };
    for (provider, error) in &result.failures {
        tracing::warn!(
            provider,
            error = %sanitize_error_message(error),
            "omitting unavailable realtime provider from aggregate stream"
        );
    }
    let Some(subscription) = result.subscription else {
        if let Some(provider_id) = query.provider.as_deref() {
            return Err(Box::new(unsupported_response(provider_id)));
        }
        return Err(Box::new(json_status(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({ "error": "no_realtime_provider" }),
        )));
    };
    Ok((subscription, inbox))
}

/// Select the single capability-positive branch of a provider-filtered request.
fn select_filtered(
    state: &AppState,
    provider_id: &str,
) -> std::result::Result<Vec<Arc<dyn MessageProvider>>, Box<Response>> {
    let provider = state
        .providers
        .iter()
        .find(|provider| provider.id() == provider_id)
        .filter(|provider| provider.metadata().has_realtime())
        .cloned();
    let Some(provider) = provider else {
        return Err(Box::new(unsupported_response(provider_id)));
    };
    Ok(vec![provider])
}

/// Select all capability-positive branches of an aggregate request.
fn select_aggregate(state: &AppState) -> Vec<Arc<dyn MessageProvider>> {
    state
        .providers
        .iter()
        .filter(|provider| provider.metadata().has_realtime())
        .cloned()
        .collect()
}

/// The HTTP 422 `unsupported_realtime_provider` response for `provider`.
fn unsupported_response(provider: &str) -> Response {
    json_status(
        StatusCode::UNPROCESSABLE_ENTITY,
        &json!({
            "error": "unsupported_realtime_provider",
            "provider": provider,
        }),
    )
}

/// Build a JSON status response.
fn json_status(status: StatusCode, body: &serde_json::Value) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .expect("static response parts are valid")
}

/// Spawn the single ordered subscription driver and the wire driver; return the
/// wire body stream.
///
/// The broker owns one bounded queue for the whole selected provider set. That
/// is important for aggregate replay: independent per-provider branch tasks
/// could concatenate snapshots correctly while still reordering live frames.
fn spawn_sse_pipeline(
    subscription: BrokerSubscription,
    heartbeat: Duration,
    ready_generation: Option<u64>,
) -> SseBodyStream {
    let (frame_tx, frame_rx) = mpsc::channel::<WireFrame>(256);
    let driver_tx = frame_tx.clone();
    tokio::spawn(async move {
        run_subscription(subscription, driver_tx, ready_generation).await;
    });
    drop(frame_tx);

    let (wire_tx, wire_rx) = mpsc::channel::<Result<Vec<u8>, std::io::Error>>(64);
    tokio::spawn(run_wire_driver(frame_rx, wire_tx, heartbeat));
    SseBodyStream { wire: wire_rx }
}

/// Forward one ordered broker subscription into the shared frame channel.
///
/// Terminal failures use an out-of-band unbounded signal plus a broker sequence
/// watermark. This keeps the error observable even when the bounded live queue
/// is full, while still draining every queued message that was accepted before
/// the failing upstream became terminal.
// This state machine keeps replay, sequence-watermarked terminal draining, and
// bounded live delivery together so their ordering invariants are auditable.
#[allow(clippy::too_many_lines)]
async fn run_subscription(
    subscription: BrokerSubscription,
    frame_tx: mpsc::Sender<WireFrame>,
    ready_generation: Option<u64>,
) {
    let (replay, mut live, terminal, mut terminal_events, _registration) =
        subscription.into_parts();
    let mut slow_terminal = terminal.clone();
    if let Some(generation) = ready_generation {
        // Registration is already active (the broker subscription owns the
        // live queue), so `ready` truthfully describes the handoff boundary.
        match send_subscription_frame(
            &frame_tx,
            WireFrame(render_ready_frame(generation)),
            &mut slow_terminal,
        )
        .await
        {
            BranchSend::Sent => {}
            BranchSend::SlowConsumer => {
                report_slow_consumer(&frame_tx, "sse");
                return;
            }
            BranchSend::Closed => return,
        }
    }
    let mut inbox_overflow = false;
    for event in replay {
        match send_subscription_frame(
            &frame_tx,
            WireFrame(render_message_frame(&event)),
            &mut slow_terminal,
        )
        .await
        {
            BranchSend::Sent => {}
            BranchSend::SlowConsumer => {
                report_slow_consumer(&frame_tx, "sse");
                return;
            }
            BranchSend::Closed => return,
        }
    }

    let mut pending_terminal_errors: VecDeque<(String, IrisError, u64)> = VecDeque::new();
    let mut deferred_live: Option<Box<RetainedMessage>> = None;
    let mut live_closed = false;
    let mut terminal_events_closed = false;
    loop {
        while let Ok(signal) = terminal_events.try_recv() {
            match signal {
                SubscriberTerminal::UpstreamError {
                    provider,
                    error,
                    through_sequence,
                } => pending_terminal_errors.push_back((provider, error, through_sequence)),
                SubscriberTerminal::InboxOverflow => inbox_overflow = true,
                SubscriberTerminal::Open | SubscriberTerminal::SlowConsumer => {}
            }
        }

        if inbox_overflow {
            finish_inbox_overflow(&frame_tx, &mut live, &mut slow_terminal).await;
            return;
        }

        if let Some(signal) = pending_terminal_errors.front().cloned() {
            if let Some(event) = deferred_live.take() {
                if event.cursor.sequence() <= signal.2 {
                    match send_subscription_frame(
                        &frame_tx,
                        WireFrame(render_message_frame(&event)),
                        &mut slow_terminal,
                    )
                    .await
                    {
                        BranchSend::Sent => continue,
                        BranchSend::SlowConsumer => {
                            report_slow_consumer(&frame_tx, "sse");
                            return;
                        }
                        BranchSend::Closed => return,
                    }
                }
                deferred_live = Some(event);
            } else {
                match live.try_recv() {
                    Ok(BrokerEvent::Message(event)) if event.cursor.sequence() <= signal.2 => {
                        match send_subscription_frame(
                            &frame_tx,
                            WireFrame(render_message_frame(&event)),
                            &mut slow_terminal,
                        )
                        .await
                        {
                            BranchSend::Sent => continue,
                            BranchSend::SlowConsumer => {
                                report_slow_consumer(&frame_tx, "sse");
                                return;
                            }
                            BranchSend::Closed => return,
                        }
                    }
                    Ok(BrokerEvent::Message(event)) => deferred_live = Some(event),
                    Err(mpsc::error::TryRecvError::Empty) => {}
                    Err(mpsc::error::TryRecvError::Disconnected) => live_closed = true,
                }
            }
            {
                pending_terminal_errors.pop_front();
                let frame = WireFrame(render_error_frame(
                    &signal.0,
                    public_error_code(&signal.1),
                    &sanitize_error_message(&signal.1),
                ));
                match send_subscription_frame(&frame_tx, frame, &mut slow_terminal).await {
                    BranchSend::Sent => continue,
                    BranchSend::SlowConsumer => {
                        report_slow_consumer(&frame_tx, "sse");
                        return;
                    }
                    BranchSend::Closed => return,
                }
            }
        }

        if let Some(event) = deferred_live.take() {
            match send_subscription_frame(
                &frame_tx,
                WireFrame(render_message_frame(&event)),
                &mut slow_terminal,
            )
            .await
            {
                BranchSend::Sent => continue,
                BranchSend::SlowConsumer => {
                    report_slow_consumer(&frame_tx, "sse");
                    return;
                }
                BranchSend::Closed => return,
            }
        }
        if live_closed {
            return;
        }

        tokio::select! {
            biased;
            () = frame_tx.closed() => return,
            () = wait_for_slow_consumer(&mut slow_terminal) => {
                report_slow_consumer(&frame_tx, "sse");
                return;
            }
            signal = terminal_events.recv(), if !terminal_events_closed => match signal {
                Some(SubscriberTerminal::UpstreamError {
                    provider,
                    error,
                    through_sequence,
                }) => pending_terminal_errors.push_back((provider, error, through_sequence)),
                Some(SubscriberTerminal::InboxOverflow) => inbox_overflow = true,
                Some(SubscriberTerminal::Open | SubscriberTerminal::SlowConsumer) => {}
                None => {
                    terminal_events_closed = true;
                }
            },
            event = live.recv() => match event {
                None => live_closed = true,
                Some(BrokerEvent::Message(event)) => {
                    while let Ok(signal) = terminal_events.try_recv() {
                        match signal {
                            SubscriberTerminal::UpstreamError {
                                provider,
                                error,
                                through_sequence,
                            } => pending_terminal_errors
                                .push_back((provider, error, through_sequence)),
                            SubscriberTerminal::InboxOverflow => inbox_overflow = true,
                            SubscriberTerminal::Open | SubscriberTerminal::SlowConsumer => {}
                        }
                    }
                    if pending_terminal_errors.front().is_some_and(|signal| {
                        event.cursor.sequence() > signal.2
                    }) {
                        deferred_live = Some(event);
                        continue;
                    }
                    match send_subscription_frame(
                        &frame_tx,
                        WireFrame(render_message_frame(&event)),
                        &mut slow_terminal,
                    )
                    .await
                    {
                        BranchSend::Sent => {}
                        BranchSend::SlowConsumer => {
                            report_slow_consumer(&frame_tx, "sse");
                            return;
                        }
                        BranchSend::Closed => return,
                    }
                }
            },
        }
    }
}

/// Outcome of forwarding one broker event toward a connection's wire driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BranchSend {
    Sent,
    SlowConsumer,
    Closed,
}

/// Forward one frame unless the client disconnects or the broker evicts this
/// branch for bounded-queue backpressure.
///
/// Watching the broker terminal signal while awaiting `frame_tx.send` is
/// essential: a non-reading HTTP body can fill the wire and frame queues while
/// the broker simultaneously fills the live queue. In that case the branch
/// must release its registration so the final-demand cancellation path runs.
async fn send_subscription_frame(
    frame_tx: &mpsc::Sender<WireFrame>,
    frame: WireFrame,
    terminal: &mut tokio::sync::watch::Receiver<SubscriberTerminal>,
) -> BranchSend {
    tokio::select! {
        biased;
        () = frame_tx.closed() => BranchSend::Closed,
        () = wait_for_slow_consumer(terminal) => BranchSend::SlowConsumer,
        sent = frame_tx.send(frame) => {
            if sent.is_ok() {
                BranchSend::Sent
            } else {
                BranchSend::Closed
            }
        }
    }
}

/// Wait only for an actual slow-consumer terminal signal.
///
/// Normal stream completion drops the sender after queued messages have been
/// accepted. That sender-close must not preempt draining those live messages;
/// `live.recv()` owns the ordinary end-of-stream transition. A closed signal
/// that never became `SlowConsumer` therefore remains pending forever here.
async fn wait_for_slow_consumer(terminal: &mut tokio::sync::watch::Receiver<SubscriberTerminal>) {
    loop {
        let signal = terminal.borrow_and_update().clone();
        match signal {
            SubscriberTerminal::SlowConsumer => return,
            // A separate receiver owns terminal-error delivery so a frame
            // currently being forwarded is not preempted and lost. Keep
            // observing the watch, however: an aggregate can report one
            // provider's error and later be evicted for slow consumption.
            SubscriberTerminal::UpstreamError { .. }
            | SubscriberTerminal::InboxOverflow
            | SubscriberTerminal::Open => {}
        }
        if terminal.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Drain messages the broker already accepted, then emit the terminal
/// `inbox_live_buffer_overflow` control record and close the handoff.
///
/// The overflow reason arrives out-of-band through the terminal channel, so a
/// full bounded data queue cannot consume the only overflow signal. Messages
/// already accepted before the overflow remain deliverable; a consumer that
/// receives the control record marks recovery degraded and repeats the
/// subscribe-then-snapshot protocol.
async fn finish_inbox_overflow(
    frame_tx: &mpsc::Sender<WireFrame>,
    live: &mut mpsc::Receiver<BrokerEvent>,
    terminal: &mut tokio::sync::watch::Receiver<SubscriberTerminal>,
) {
    while let Ok(BrokerEvent::Message(event)) = live.try_recv() {
        match send_subscription_frame(frame_tx, WireFrame(render_message_frame(&event)), terminal)
            .await
        {
            BranchSend::Sent => {}
            BranchSend::SlowConsumer | BranchSend::Closed => return,
        }
    }
    let _ = frame_tx
        .send(WireFrame(render_inbox_overflow_frame()))
        .await;
}

/// Report a slow consumer when the wire still has capacity, then always let the
/// branch end. If the wire is already saturated, closure is the bounded,
/// truthful outcome; waiting for an error frame would recreate the leak that
/// this signal prevents.
fn report_slow_consumer(frame_tx: &mpsc::Sender<WireFrame>, provider: &str) {
    let error = IrisError::SlowConsumer;
    let _ = frame_tx.try_send(WireFrame(render_error_frame(
        provider,
        public_error_code(&error),
        &sanitize_error_message(&error),
    )));
}

/// Multiplex rendered frames into wire bytes with a wire-idle heartbeat.
///
/// Any wire write (frame or heartbeat) restarts the idle window. The
/// driver ends when all branches have ended (frame channel closed) or the
/// wire receiver is gone (client disconnected).
async fn run_wire_driver(
    mut frame_rx: mpsc::Receiver<WireFrame>,
    wire_tx: mpsc::Sender<Result<Vec<u8>, std::io::Error>>,
    heartbeat: Duration,
) {
    // Opening comment so idle streams establish the response promptly.
    if send_wire(&wire_tx, ": stream open\n\n").await.is_err() {
        return;
    }
    loop {
        // A fresh idle window per iteration: dropped and recreated on any
        // wire write, so no pinned timer is needed across iterations.
        let idle = tokio::time::sleep(heartbeat);
        tokio::select! {
            frame = frame_rx.recv() => match frame {
                Some(frame) => {
                    if send_wire(&wire_tx, &frame.0).await.is_err() {
                        return;
                    }
                }
                None => return, // every branch has ended; aggregate closes
            },
            () = idle => {
                if send_wire(&wire_tx, ": heartbeat\n\n").await.is_err() {
                    return;
                }
            },
            () = wire_tx.closed() => return, // client dropped the connection
        }
    }
}

/// Write one chunk to the wire channel, mapping send failure to `Err`.
async fn send_wire(
    wire_tx: &mpsc::Sender<Result<Vec<u8>, std::io::Error>>,
    chunk: &str,
) -> std::result::Result<(), ()> {
    wire_tx
        .send(Ok(chunk.as_bytes().to_vec()))
        .await
        .map_err(|_| ())
}

/// Render an `event: message` frame with its broker cursor and unchanged JSON
/// message payload.
fn render_message_frame(event: &RetainedMessage) -> String {
    let data = serde_json::to_string(&event.message)
        .unwrap_or_else(|_| json!({ "error": "message_serialization_failed" }).to_string());
    format!(
        "event: message\nid: {}\ndata: {data}\n\n",
        event.cursor.as_wire_value()
    )
}

/// Render the buffered-live `ready` control record.
///
/// `registration_generation` is the durable commit generation read while the
/// broker registration was becoming active; the consumer's next durable
/// snapshot must be at least this generation.
fn render_ready_frame(registration_generation: u64) -> String {
    format!(
        "event: control\ndata: {}\n\n",
        json!({ "kind": "ready", "registration_generation": registration_generation })
    )
}

/// Render the terminal overflow control record for a dropped handoff queue.
fn render_inbox_overflow_frame() -> String {
    format!(
        "event: control\ndata: {}\n\n",
        json!({ "kind": "inbox_live_buffer_overflow" })
    )
}

/// Render an `event: error` frame with the public terminal diagnostic.
fn render_error_frame(provider: &str, code: &str, message: &str) -> String {
    let data = json!({
        "provider": provider,
        "code": code,
        "message": message,
    });
    format!("event: error\ndata: {data}\n\n")
}

/// Map an [`IrisError`] to one of the five design-frozen public codes.
///
/// Public codes are exactly `slow_consumer`, `telegram_conflict`,
/// `audit_failed`, `retry_exhausted`, and `provider_failed`.
#[must_use]
pub fn public_error_code(error: &IrisError) -> &'static str {
    match error {
        IrisError::SlowConsumer => "slow_consumer",
        IrisError::RealtimeRetryExhausted { .. } => "retry_exhausted",
        // The Telegram hub reports a terminal HTTP 409 as a Provider error
        // whose message carries the status; that is the design's
        // `telegram_conflict` class.
        IrisError::Provider { message, .. } if message.contains("(HTTP 409)") => {
            "telegram_conflict"
        }
        IrisError::Storage(_) => "audit_failed",
        _ => "provider_failed",
    }
}

/// Sanitize an error message for the public wire.
///
/// Strips absolute URLs (which may embed credentials such as Telegram bot
/// tokens) and bare Telegram-style bot tokens, keeping the class
/// information while removing upstream and credential detail.
#[must_use]
pub fn sanitize_error_message(error: &IrisError) -> String {
    let raw = error.to_string();
    let no_urls = replace_urls(&raw);
    replace_bare_tokens(&no_urls)
}

/// Replace `http(s)://…` spans with `<url>`.
fn replace_urls(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = find_url_start(rest) {
        out.push_str(&rest[..start]);
        out.push_str("<url>");
        let remainder = &rest[start..];
        let end = remainder
            .find(char::is_whitespace)
            .unwrap_or(remainder.len());
        rest = &remainder[end..];
    }
    out.push_str(rest);
    out
}

/// Find the byte offset of the next `http://` or `https://` span.
fn find_url_start(text: &str) -> Option<usize> {
    match (text.find("http://"), text.find("https://")) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/// Replace Telegram bot-token-shaped substrings (`123456789:AA…` — a
/// numeric ID of any length followed by `:` and a 30+ character secret
/// run) with `<token>`.
fn replace_bare_tokens(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < chars.len() {
        if chars[i].is_ascii_digit() {
            let digits_start = i;
            while i < chars.len() && chars[i].is_ascii_digit() {
                i += 1;
            }
            if i > digits_start
                && i + 1 < chars.len()
                && chars[i] == ':'
                && chars[i + 1].is_ascii_alphanumeric()
            {
                let mut j = i + 1;
                let mut token_len = 0;
                while j < chars.len()
                    && (chars[j].is_ascii_alphanumeric() || chars[j] == '_' || chars[j] == '-')
                {
                    j += 1;
                    token_len += 1;
                }
                if token_len >= 30 {
                    out.push_str("<token>");
                    i = j;
                    continue;
                }
            }
            out.extend(&chars[digits_start..i]);
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

/// The SSE wire body: the driver's output channel as a byte stream.
struct SseBodyStream {
    wire: mpsc::Receiver<Result<Vec<u8>, std::io::Error>>,
}

impl Stream for SseBodyStream {
    type Item = std::result::Result<Vec<u8>, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.wire).poll_recv(cx)
    }
}

/// Convenience alias mirroring [`iris_core`] usage in this module.
#[allow(dead_code)]
type SharedProvider = Arc<dyn MessageProvider>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn slow_consumer_signal_is_observed_after_prior_upstream_error() {
        use std::future::Future;
        use std::sync::Arc;

        let (frame_tx, mut frame_rx) = tokio::sync::mpsc::channel(1);
        frame_tx
            .try_send(WireFrame("already queued".into()))
            .expect("test frame channel starts full");
        let (terminal_tx, terminal_rx) =
            tokio::sync::watch::channel(SubscriberTerminal::UpstreamError {
                provider: "failed-provider".into(),
                error: IrisError::Provider {
                    provider: "failed-provider".into(),
                    message: "synthetic failure".into(),
                },
                through_sequence: 0,
            });
        let blocked = Arc::new(tokio::sync::Notify::new());
        let blocked_wait = blocked.notified();
        let blocked_signal = Arc::clone(&blocked);
        let waiter = tokio::spawn(async move {
            let mut terminal_rx = terminal_rx;
            let mut send = Box::pin(send_subscription_frame(
                &frame_tx,
                WireFrame("must remain pending".into()),
                &mut terminal_rx,
            ));
            std::future::poll_fn(|cx| {
                let poll = send.as_mut().poll(cx);
                if poll.is_pending() {
                    blocked_signal.notify_one();
                }
                poll
            })
            .await
        });

        tokio::time::timeout(Duration::from_secs(1), blocked_wait)
            .await
            .expect("frame forwarding must reach its blocked first poll");
        assert_eq!(
            frame_rx.capacity(),
            0,
            "the downstream channel remains full"
        );
        assert!(
            !waiter.is_finished(),
            "an observed upstream error must not finish the blocked send"
        );

        terminal_tx.send_replace(SubscriberTerminal::SlowConsumer);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), waiter)
                .await
                .expect("slow-consumer cancellation must wake the watcher")
                .expect("watcher task must complete"),
            BranchSend::SlowConsumer
        );
        assert!(
            frame_rx.try_recv().is_ok(),
            "the blocked frame must not drain the downstream channel"
        );
    }
}
