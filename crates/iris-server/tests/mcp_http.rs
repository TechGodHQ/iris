//! Loopback acceptance for the MCP Streamable HTTP mount at `/mcp`.
//!
//! Exercises the real Axum router over TCP exactly as an MCP client would:
//! discovery, tool listing, tool calls through the shared operation handlers,
//! bearer protection and Origin rejection. Modeled on Hydra's
//! `examples/notes/tests/mcp_http.rs`.

use std::{collections::BTreeMap, fmt::Write as _, net::SocketAddr, sync::Arc, time::Duration};

use axum::Router;
use chrono::{TimeZone, Utc};
use iris_core::{AuditAction, AuditFilter, AuditLog, MessageProvider};
use iris_providers::mock::MockProvider;
use iris_server::SseSettings;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const PROTOCOL_VERSION: &str = "2026-07-28";

async fn post_json(
    address: SocketAddr,
    method: &str,
    name: Option<&str>,
    params: Value,
    id: u64,
    bearer: Option<&str>,
    origin: Option<&str>,
) -> (u16, String, Value) {
    let body = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params
    })
    .to_string();
    let mut request = format!(
        "POST /mcp HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nMCP-Protocol-Version: {PROTOCOL_VERSION}\r\nMcp-Method: {method}\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(name) = name {
        let _ = write!(request, "Mcp-Name: {name}\r\n");
    }
    if let Some(bearer) = bearer {
        let _ = write!(request, "Authorization: Bearer {bearer}\r\n");
    }
    if let Some(origin) = origin {
        let _ = write!(request, "Origin: {origin}\r\n");
    }
    request.push_str("\r\n");

    let response = tokio::time::timeout(REQUEST_TIMEOUT, async {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        stream.write_all(body.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        stream
            .take((MAX_RESPONSE_BYTES + 1) as u64)
            .read_to_end(&mut response)
            .await
            .unwrap();
        response
    })
    .await
    .expect("HTTP request exceeded its per-request timeout");
    assert!(
        response.len() <= MAX_RESPONSE_BYTES,
        "HTTP response exceeded the configured size limit"
    );

    let separator = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("HTTP response headers");
    let header_text = String::from_utf8(response[..separator].to_vec()).unwrap();
    let status = header_text
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let value = match serde_json::from_slice(&response[separator + 4..]) {
        Ok(value) => value,
        Err(error) => {
            panic!(
                "unparseable response body: {error}; status line: {:?}; body: {:?}",
                header_text.lines().next(),
                String::from_utf8_lossy(&response[separator + 4..])
            );
        }
    };
    (status, header_text, value)
}

fn metadata() -> Value {
    json!({
        "_meta": {
            "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
            "io.modelcontextprotocol/clientCapabilities": {}
        }
    })
}

async fn serve(app: Router) -> (SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown, shutdown_signal) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown_signal.await;
            })
            .await
            .unwrap();
    });
    (address, shutdown, server)
}

fn app_with(
    providers: Vec<Arc<dyn MessageProvider>>,
    audit: Arc<dyn AuditLog>,
    attachment_root: &std::path::Path,
    api_token: Option<&str>,
) -> Router {
    iris_server::create_app_with_ingest_sse_and_api_token(
        providers,
        Arc::new(iris_storage::LocalFsStore::new(attachment_root)),
        audit,
        None,
        [],
        BTreeMap::new(),
        SseSettings::default(),
        api_token.map(str::to_owned),
    )
}

#[tokio::test]
async fn discovery_reports_iris_and_the_generated_tool_list() {
    let tmp = tempfile::tempdir().unwrap();
    let audit: Arc<dyn AuditLog> = Arc::new(iris_audit::LocalFsAuditLog::new(tmp.path()));
    let mock = Arc::new(MockProvider::with_audit(audit.clone()));
    let app = app_with(vec![mock.clone()], audit.clone(), tmp.path(), None);
    let (address, shutdown, server) = serve(app).await;

    // The v0.4.0 runtime exposes the 2026-07-28 discovery method; the server
    // identity and supported protocol are what the ticket's `initialize`
    // acceptance requires a client to observe.
    let (status, headers, discover) =
        post_json(address, "server/discover", None, metadata(), 1, None, None).await;
    assert_eq!(status, 200);
    assert!(headers.contains("content-type: application/json"));
    assert_eq!(discover["result"]["resultType"], "complete");
    assert_eq!(
        discover["result"]["supportedVersions"],
        json!([PROTOCOL_VERSION])
    );
    assert_eq!(
        discover["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
        "iris"
    );
    assert_eq!(
        discover["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["version"],
        env!("CARGO_PKG_VERSION")
    );

    let (status, _, list) = post_json(address, "tools/list", None, metadata(), 2, None, None).await;
    assert_eq!(status, 200);
    let generated: Value =
        serde_json::from_str(include_str!("../../../generated/mcp.json")).unwrap();
    assert_eq!(list["result"]["tools"], generated["tools"]);
    let names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "list_messages",
            "list_threads",
            "list_contacts",
            "list_providers",
            "list_messages_v2",
            "list_threads_v2",
            "list_contacts_v2",
            "poll_messages",
            "poll_threads",
            "send_message",
            "audit_query",
            "ingest_batch"
        ]
    );

    shutdown.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn tool_calls_share_the_rest_operation_handlers() {
    let tmp = tempfile::tempdir().unwrap();
    let audit: Arc<dyn AuditLog> = Arc::new(iris_audit::LocalFsAuditLog::new(tmp.path()));
    let mock = Arc::new(MockProvider::with_audit(audit.clone()));
    let app = app_with(vec![mock.clone()], audit.clone(), tmp.path(), None);
    let (address, shutdown, server) = serve(app).await;

    // `list_threads` dispatches through the same generated operation handler
    // the REST route uses (parameters routed by the generated locations table).
    let mut params = metadata();
    params["name"] = json!("list_threads");
    params["arguments"] = json!({ "limit": 1 });
    let (status, _, listed) = post_json(
        address,
        "tools/call",
        Some("list_threads"),
        params,
        3,
        None,
        None,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(listed["result"]["resultType"], "complete");
    let threads = listed["result"]["structuredContent"].as_array().unwrap();
    assert_eq!(threads.len(), 1);
    assert_eq!(threads[0]["title"], "Test Conversation");

    // `send_message` reaches the fake provider through the shared send
    // handler and records the same audit event as a REST send.
    let mut params = metadata();
    params["name"] = json!("send_message");
    params["arguments"] = json!({
        "thread_id": "thread-1",
        "body": "hello over mcp",
        "provider": "mock"
    });
    let (status, _, sent) = post_json(
        address,
        "tools/call",
        Some("send_message"),
        params,
        4,
        None,
        None,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(
        sent["result"]["structuredContent"]["body"],
        "hello over mcp"
    );
    assert_eq!(sent["result"]["structuredContent"]["is_outbound"], true);
    let sends = mock.recorded_sends().unwrap();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].thread_id, "thread-1");
    assert_eq!(sends[0].body, "hello over mcp");
    let send_events = audit
        .query(&AuditFilter {
            provider: Some("mock".to_owned()),
            action: Some(AuditAction::Send),
            since: None,
            until: None,
            limit: None,
            source_id: None,
            principal_id: None,
            token_id: None,
        })
        .await
        .unwrap();
    assert_eq!(send_events.len(), 1);
    assert_eq!(send_events[0].event.source_id.as_deref(), Some("thread-1"));

    shutdown.send(()).unwrap();
    server.await.unwrap();
}

struct ScopedProvider {
    instance_id: &'static str,
    threads: Vec<iris_core::Thread>,
}

#[async_trait::async_trait]
impl MessageProvider for ScopedProvider {
    fn metadata(&self) -> &iris_core::ProviderMetadata {
        static METADATA: iris_core::ProviderMetadata = iris_core::ProviderMetadata {
            id: "email",
            name: "Email",
            capabilities: &[iris_core::ProviderCapability::ListThreads],
        };
        &METADATA
    }

    fn id(&self) -> &str {
        self.instance_id
    }

    async fn list_threads(
        &self,
        limit: Option<u32>,
        _filter: &iris_core::ThreadFilter,
    ) -> iris_core::Result<Vec<iris_core::Thread>> {
        let mut threads = self.threads.clone();
        for thread in &mut threads {
            thread.provider_instance = Some(self.instance_id.to_owned());
        }
        if let Some(limit) = limit {
            threads.truncate(limit as usize);
        }
        Ok(threads)
    }

    async fn list_messages(
        &self,
        _thread_id: &str,
        _before: Option<chrono::DateTime<chrono::Utc>>,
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
        Err(iris_core::IrisError::UnsupportedCapability {
            provider: self.instance_id.to_owned(),
            capability: "SendMessages".to_owned(),
        })
    }
}

fn scoped_thread(id: uuid::Uuid, day: u32) -> iris_core::Thread {
    iris_core::Thread {
        id,
        source: "email".to_owned(),
        provider_instance: None,
        source_id: format!("email-{id}"),
        title: Some(format!("Thread {day}")),
        participants: Vec::new(),
        last_message_at: Utc.with_ymd_and_hms(2026, 7, day, 12, 0, 0).unwrap(),
        unread_count: None,
        metadata: Value::Null,
    }
}

#[tokio::test]
async fn tool_calls_scope_list_threads_to_one_provider_instance() {
    let tmp = tempfile::tempdir().unwrap();
    let audit: Arc<dyn AuditLog> = Arc::new(iris_audit::LocalFsAuditLog::new(tmp.path()));
    let ops_thread = uuid::Uuid::new_v4();
    let support_thread = uuid::Uuid::new_v4();
    let ops = Arc::new(ScopedProvider {
        instance_id: "email.ops",
        threads: vec![scoped_thread(ops_thread, 15)],
    });
    let support = Arc::new(ScopedProvider {
        instance_id: "email.support",
        threads: vec![scoped_thread(support_thread, 16)],
    });
    let app = app_with(
        vec![
            ops as Arc<dyn MessageProvider>,
            support as Arc<dyn MessageProvider>,
        ],
        audit,
        tmp.path(),
        None,
    );
    let (address, shutdown, server) = serve(app).await;

    // limit=1 plus one instance id returns that instance's thread even though
    // the other instance holds a newer thread.
    let mut params = metadata();
    params["name"] = json!("list_threads");
    params["arguments"] = json!({
        "limit": 1,
        "provider_instance": "email.ops"
    });
    let (status, _, listed) = post_json(
        address,
        "tools/call",
        Some("list_threads"),
        params,
        11,
        None,
        None,
    )
    .await;
    assert_eq!(status, 200);
    let threads = listed["result"]["structuredContent"]
        .as_array()
        .expect("thread list");
    assert_eq!(threads.len(), 1);
    assert_eq!(threads[0]["id"], ops_thread.to_string());
    assert_eq!(threads[0]["provider_instance"], "email.ops");

    let mut params = metadata();
    params["name"] = json!("list_threads");
    params["arguments"] = json!({"provider_instance": "email.missing"});
    let (status, _, missing) = post_json(
        address,
        "tools/call",
        Some("list_threads"),
        params,
        12,
        None,
        None,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(missing["result"]["isError"], true, "{missing}");
    let message = missing["result"]["content"][0]["text"]
        .as_str()
        .expect("tool error text");
    assert!(message.contains("provider_instance"), "{message}");
    assert!(message.contains("email.missing"), "{message}");

    shutdown.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn origin_and_undeclared_tools_are_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    let audit: Arc<dyn AuditLog> = Arc::new(iris_audit::LocalFsAuditLog::new(tmp.path()));
    let mock = Arc::new(MockProvider::with_audit(audit.clone()));
    let app = app_with(vec![mock], audit, tmp.path(), None);
    let (address, shutdown, server) = serve(app).await;

    // A presented Origin is rejected by the transport with a JSON-RPC error.
    let (status, headers, rejected) = post_json(
        address,
        "tools/list",
        None,
        metadata(),
        5,
        None,
        Some("https://untrusted.example"),
    )
    .await;
    assert_eq!(status, 403);
    assert_eq!(rejected["error"]["code"], -32600);
    assert_eq!(rejected["error"]["message"], "Origin rejected");
    assert!(!headers.to_ascii_lowercase().contains("access-control-"));

    // An undeclared tool yields a JSON-RPC parameter error, not a dispatch.
    let mut params = metadata();
    params["name"] = json!("undeclared_fixture_tool");
    params["arguments"] = json!({});
    let (status, _, unknown) = post_json(
        address,
        "tools/call",
        Some("undeclared_fixture_tool"),
        params,
        6,
        None,
        None,
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(unknown["error"]["code"], -32602);
    assert_eq!(
        unknown["error"]["message"],
        "tools/call names an undeclared tool"
    );

    shutdown.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn mcp_mount_requires_the_rest_bearer_token() {
    let tmp = tempfile::tempdir().unwrap();
    let audit: Arc<dyn AuditLog> = Arc::new(iris_audit::LocalFsAuditLog::new(tmp.path()));
    let mock = Arc::new(MockProvider::with_audit(audit.clone()));
    let app = app_with(
        vec![mock as Arc<dyn MessageProvider>],
        audit,
        tmp.path(),
        Some("mcp-test-token"),
    );
    let (address, shutdown, server) = serve(app).await;

    let (status, _, missing) =
        post_json(address, "tools/list", None, metadata(), 1, None, None).await;
    assert_eq!(status, 401);
    assert_eq!(missing["error"], "invalid or missing bearer authorization");

    let (status, _, _wrong) = post_json(
        address,
        "tools/list",
        None,
        metadata(),
        2,
        Some("not-the-token"),
        None,
    )
    .await;
    assert_eq!(status, 401);

    let (status, _, authorized) = post_json(
        address,
        "tools/list",
        None,
        metadata(),
        3,
        Some("mcp-test-token"),
        None,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(authorized["result"]["tools"].as_array().unwrap().len(), 12);

    shutdown.send(()).unwrap();
    server.await.unwrap();
}
