//! Declared-input and cross-surface acceptance for the live list operations.
//!
//! The test reads `generated/mcp.json` and requires a case for every declared
//! input of `list_threads`, `list_contacts` and `list_messages` on each of the
//! four surfaces: HTTP, `/mcp`, stdio MCP and the compiled CLI. All surfaces
//! run against the same deterministic mock fixture (two same-type instances
//! plus one other provider instance) loaded from one config file.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::process::Command;

use async_trait::async_trait;
use iris_core::{AttachmentStore, AuditLog};
use iris_mcp::McpServer;
use iris_providers::config::{IrisConfig, providers_from_config};
use iris_server::create_app;
use serde_json::{Value, json};

const FIXTURE_CONFIG: &str = r#"
[providers.mock.instances.alpha]
[providers.mock.instances.alpha.credentials]
fixture = "live-lists-v1"

[providers.mock.instances.beta]
[providers.mock.instances.beta.credentials]
fixture = "live-lists-v1"

[providers.mock.instances.other]
[providers.mock.instances.other.credentials]
fixture = "live-lists-v1"
source = "other"
"#;

/// Same-type instances share thread ids (the IRIS-105 collision case) while
/// each instance carries its own message bodies; `other` stays distinct.
const SHARED_THREAD_CONFIG: &str = r#"
[providers.mock.instances.alpha]
[providers.mock.instances.alpha.credentials]
fixture = "shared-thread-v1"

[providers.mock.instances.beta]
[providers.mock.instances.beta.credentials]
fixture = "shared-thread-v1"

[providers.mock.instances.other]
[providers.mock.instances.other.credentials]
fixture = "shared-thread-v1"
source = "other"
"#;

const PROTOCOL_VERSION: &str = "2026-07-28";

fn expected_inputs(operation: &str) -> BTreeSet<String> {
    let inputs: &[&str] = match operation {
        "list_threads" => &[
            "limit",
            "cursor",
            "provider_instance",
            "from",
            "to",
            "query",
        ],
        "list_contacts" => &["limit", "cursor"],
        "list_messages" => &["thread_id", "limit", "before", "provider_instance"],
        other => panic!("unexpected operation {other}"),
    };
    inputs.iter().map(|input| (*input).to_owned()).collect()
}

fn assert_generated_inputs(operation: &str) {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../generated/mcp.json");
    let manifest: Value =
        serde_json::from_str(&std::fs::read_to_string(path).expect("read generated contract"))
            .expect("generated contract is JSON");
    let tool = manifest["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .find(|tool| tool["name"].as_str() == Some(operation))
        .unwrap_or_else(|| panic!("generated contract has no {operation}"));
    let generated: BTreeSet<String> = tool["inputSchema"]["properties"]
        .as_object()
        .expect("input schema properties")
        .keys()
        .cloned()
        .collect();
    assert_eq!(
        generated,
        expected_inputs(operation),
        "generated {operation} inputs changed without a declared-input case"
    );
}

struct Fixture {
    _temp: tempfile::TempDir,
    config_path: PathBuf,
    audit_dir: PathBuf,
    attachment_dir: PathBuf,
    address: String,
    client: reqwest::Client,
    mcp: std::sync::Arc<McpServer>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn start() -> Self {
        Self::start_with(FIXTURE_CONFIG).await
    }

    async fn start_with(config_text: &str) -> Self {
        let temp = tempfile::tempdir().expect("temporary test directory");
        let config_path = temp.path().join("iris.toml");
        std::fs::write(&config_path, config_text).expect("write fixture config");
        let audit_dir = temp.path().join("audit");
        let attachment_dir = temp.path().join("attachments");
        let config = IrisConfig::from_path(&config_path).expect("valid fixture config");
        let store: std::sync::Arc<dyn AttachmentStore> =
            std::sync::Arc::new(iris_storage::LocalFsStore::new(attachment_dir.clone()));
        let audit: std::sync::Arc<dyn AuditLog> =
            std::sync::Arc::new(iris_audit::LocalFsAuditLog::new(audit_dir.clone()));
        let providers =
            providers_from_config(&config, &store, &audit).expect("fixture providers build");
        assert_eq!(providers.len(), 3, "three configured fixture providers");
        let app = create_app(providers.clone(), store, audit.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("fixture HTTP server runs");
        });
        let mcp = std::sync::Arc::new(McpServer::new(providers, audit));
        Self {
            _temp: temp,
            config_path,
            audit_dir,
            attachment_dir,
            address: address.to_string(),
            client: reqwest::Client::new(),
            mcp,
            server,
        }
    }

    fn surfaces(&self) -> Vec<Box<dyn ListSurface + '_>> {
        vec![
            Box::new(HttpSurface { fixture: self }),
            Box::new(McpHttpSurface { fixture: self }),
            Box::new(StdioMcpSurface { fixture: self }),
            Box::new(CliSurface { fixture: self }),
        ]
    }

    async fn http_items(
        &self,
        path: &str,
        query: &[(String, String)],
    ) -> Result<Vec<Value>, String> {
        let mut request = self.client.get(format!("http://{}{path}", self.address));
        if !query.is_empty() {
            request = request.query(query);
        }
        let response = request.send().await.map_err(|error| error.to_string())?;
        let status = response.status();
        let body = response.text().await.map_err(|error| error.to_string())?;
        let value: Value =
            serde_json::from_str(&body).map_err(|error| format!("{error}: {body}"))?;
        if status.is_success() {
            value
                .as_array()
                .cloned()
                .ok_or_else(|| format!("expected an array: {body}"))
        } else {
            Err(value["error"].as_str().unwrap_or(&body).to_owned())
        }
    }

    async fn mcp_http_items(&self, name: &str, arguments: Value) -> Result<Vec<Value>, String> {
        let request = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
                    "io.modelcontextprotocol/clientCapabilities": {}
                },
                "name": name,
                "arguments": arguments
            }
        });
        let response = self
            .client
            .post(format!("http://{}/mcp", self.address))
            .header("Accept", "application/json, text/event-stream")
            .header("MCP-Protocol-Version", PROTOCOL_VERSION)
            .header("Mcp-Method", "tools/call")
            .header("Mcp-Name", name)
            .json(&request)
            .send()
            .await
            .map_err(|error| error.to_string())?;
        let body = response.text().await.map_err(|error| error.to_string())?;
        let value: Value =
            serde_json::from_str(&body).map_err(|error| format!("{error}: {body}"))?;
        mcp_items(&value)
    }

    async fn stdio_items(&self, name: &str, arguments: Value) -> Result<Vec<Value>, String> {
        let response = self
            .mcp
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments}
            }))
            .await;
        mcp_items(&response)
    }

    fn cli_items(&self, args: &[String]) -> Result<Vec<Value>, String> {
        let output = Command::new(env!("CARGO_BIN_EXE_iris"))
            .env("IRIS_CONFIG", &self.config_path)
            .env("IRIS_AUDIT_DIR", &self.audit_dir)
            .env("IRIS_ATTACHMENT_DIR", &self.attachment_dir)
            .args(args)
            .output()
            .map_err(|error| error.to_string())?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).into_owned());
        }
        let value: Value = serde_json::from_slice(&output.stdout)
            .map_err(|error| format!("{error}: {}", String::from_utf8_lossy(&output.stdout)))?;
        value
            .as_array()
            .cloned()
            .ok_or_else(|| "CLI did not emit an array".to_owned())
    }

    /// `iris providers` keeps its human-readable one-line-per-instance format;
    /// extract the configured ids in emitted order for cross-surface equality.
    fn cli_provider_ids(&self) -> Result<Vec<String>, String> {
        let output = Command::new(env!("CARGO_BIN_EXE_iris"))
            .env("IRIS_CONFIG", &self.config_path)
            .env("IRIS_AUDIT_DIR", &self.audit_dir)
            .env("IRIS_ATTACHMENT_DIR", &self.attachment_dir)
            .arg("providers")
            .output()
            .map_err(|error| error.to_string())?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).into_owned());
        }
        let stdout = String::from_utf8(output.stdout).map_err(|error| error.to_string())?;
        stdout
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                line.trim()
                    .split_once(" (")
                    .map(|(id, _)| id.to_owned())
                    .ok_or_else(|| format!("unparseable providers line: {line}"))
            })
            .collect()
    }
}

fn mcp_items(response: &Value) -> Result<Vec<Value>, String> {
    if let Some(message) = response["error"]["message"].as_str() {
        return Err(message.to_owned());
    }
    let result = response
        .get("result")
        .ok_or_else(|| "missing result".to_owned())?;
    if result["isError"].as_bool() == Some(true) {
        return Err(result["content"][0]["text"]
            .as_str()
            .unwrap_or("MCP tool error")
            .to_owned());
    }
    if let Some(items) = result["structuredContent"].as_array() {
        return Ok(items.clone());
    }
    let text = result["content"][0]["text"]
        .as_str()
        .ok_or_else(|| "MCP result has no items".to_owned())?;
    let value: Value = serde_json::from_str(text).map_err(|error| error.to_string())?;
    value
        .as_array()
        .cloned()
        .ok_or_else(|| "MCP result is not an array".to_owned())
}

#[async_trait]
trait ListSurface: Send + Sync {
    fn name(&self) -> &'static str;

    async fn threads(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
        provider_instance: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        self.threads_filtered(limit, cursor, provider_instance, None, None, None)
            .await
    }

    async fn threads_filtered(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
        provider_instance: Option<&str>,
        from: Option<&str>,
        to: Option<&str>,
        query: Option<&str>,
    ) -> Result<Vec<Value>, String>;

    async fn contacts(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Vec<Value>, String>;

    async fn messages(
        &self,
        thread_id: &str,
        before: Option<&str>,
        limit: Option<u32>,
        provider_instance: Option<&str>,
    ) -> Result<Vec<Value>, String>;
}

struct HttpSurface<'a> {
    fixture: &'a Fixture,
}

#[async_trait]
impl ListSurface for HttpSurface<'_> {
    fn name(&self) -> &'static str {
        "http"
    }

    async fn threads_filtered(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
        provider_instance: Option<&str>,
        from: Option<&str>,
        to: Option<&str>,
        query: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let mut query_params = Vec::new();
        if let Some(limit) = limit {
            query_params.push(("limit".to_owned(), limit.to_string()));
        }
        if let Some(cursor) = cursor {
            query_params.push(("cursor".to_owned(), cursor.to_owned()));
        }
        if let Some(provider_instance) = provider_instance {
            query_params.push(("provider_instance".to_owned(), provider_instance.to_owned()));
        }
        for (name, value) in [("from", from), ("to", to), ("query", query)] {
            if let Some(value) = value {
                query_params.push((name.to_owned(), value.to_owned()));
            }
        }
        self.fixture.http_items("/threads", &query_params).await
    }

    async fn contacts(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let mut query = Vec::new();
        if let Some(limit) = limit {
            query.push(("limit".to_owned(), limit.to_string()));
        }
        if let Some(cursor) = cursor {
            query.push(("cursor".to_owned(), cursor.to_owned()));
        }
        self.fixture.http_items("/contacts", &query).await
    }

    async fn messages(
        &self,
        thread_id: &str,
        before: Option<&str>,
        limit: Option<u32>,
        provider_instance: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let mut query = Vec::new();
        if let Some(limit) = limit {
            query.push(("limit".to_owned(), limit.to_string()));
        }
        if let Some(before) = before {
            query.push(("before".to_owned(), before.to_owned()));
        }
        if let Some(provider_instance) = provider_instance {
            query.push(("provider_instance".to_owned(), provider_instance.to_owned()));
        }
        self.fixture
            .http_items(&format!("/messages/{thread_id}"), &query)
            .await
    }
}

struct McpHttpSurface<'a> {
    fixture: &'a Fixture,
}

#[async_trait]
impl ListSurface for McpHttpSurface<'_> {
    fn name(&self) -> &'static str {
        "/mcp"
    }

    async fn threads_filtered(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
        provider_instance: Option<&str>,
        from: Option<&str>,
        to: Option<&str>,
        query: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let mut arguments = serde_json::Map::new();
        if let Some(limit) = limit {
            arguments.insert("limit".to_owned(), json!(limit));
        }
        if let Some(cursor) = cursor {
            arguments.insert("cursor".to_owned(), json!(cursor));
        }
        if let Some(provider_instance) = provider_instance {
            arguments.insert("provider_instance".to_owned(), json!(provider_instance));
        }
        for (name, value) in [("from", from), ("to", to), ("query", query)] {
            if let Some(value) = value {
                arguments.insert(name.to_owned(), json!(value));
            }
        }
        self.fixture
            .mcp_http_items("list_threads", Value::Object(arguments))
            .await
    }

    async fn contacts(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let mut arguments = serde_json::Map::new();
        if let Some(limit) = limit {
            arguments.insert("limit".to_owned(), json!(limit));
        }
        if let Some(cursor) = cursor {
            arguments.insert("cursor".to_owned(), json!(cursor));
        }
        self.fixture
            .mcp_http_items("list_contacts", Value::Object(arguments))
            .await
    }

    async fn messages(
        &self,
        thread_id: &str,
        before: Option<&str>,
        limit: Option<u32>,
        provider_instance: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let mut arguments = serde_json::Map::new();
        arguments.insert("thread_id".to_owned(), json!(thread_id));
        if let Some(limit) = limit {
            arguments.insert("limit".to_owned(), json!(limit));
        }
        if let Some(before) = before {
            arguments.insert("before".to_owned(), json!(before));
        }
        if let Some(provider_instance) = provider_instance {
            arguments.insert("provider_instance".to_owned(), json!(provider_instance));
        }
        self.fixture
            .mcp_http_items("list_messages", Value::Object(arguments))
            .await
    }
}

struct StdioMcpSurface<'a> {
    fixture: &'a Fixture,
}

#[async_trait]
impl ListSurface for StdioMcpSurface<'_> {
    fn name(&self) -> &'static str {
        "stdio-mcp"
    }

    async fn threads_filtered(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
        provider_instance: Option<&str>,
        from: Option<&str>,
        to: Option<&str>,
        query: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let mut arguments = serde_json::Map::new();
        if let Some(limit) = limit {
            arguments.insert("limit".to_owned(), json!(limit));
        }
        if let Some(cursor) = cursor {
            arguments.insert("cursor".to_owned(), json!(cursor));
        }
        if let Some(provider_instance) = provider_instance {
            arguments.insert("provider_instance".to_owned(), json!(provider_instance));
        }
        for (name, value) in [("from", from), ("to", to), ("query", query)] {
            if let Some(value) = value {
                arguments.insert(name.to_owned(), json!(value));
            }
        }
        self.fixture
            .stdio_items("list_threads", Value::Object(arguments))
            .await
    }

    async fn contacts(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let mut arguments = serde_json::Map::new();
        if let Some(limit) = limit {
            arguments.insert("limit".to_owned(), json!(limit));
        }
        if let Some(cursor) = cursor {
            arguments.insert("cursor".to_owned(), json!(cursor));
        }
        self.fixture
            .stdio_items("list_contacts", Value::Object(arguments))
            .await
    }

    async fn messages(
        &self,
        thread_id: &str,
        before: Option<&str>,
        limit: Option<u32>,
        provider_instance: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let mut arguments = serde_json::Map::new();
        arguments.insert("thread_id".to_owned(), json!(thread_id));
        if let Some(limit) = limit {
            arguments.insert("limit".to_owned(), json!(limit));
        }
        if let Some(before) = before {
            arguments.insert("before".to_owned(), json!(before));
        }
        if let Some(provider_instance) = provider_instance {
            arguments.insert("provider_instance".to_owned(), json!(provider_instance));
        }
        self.fixture
            .stdio_items("list_messages", Value::Object(arguments))
            .await
    }
}

struct CliSurface<'a> {
    fixture: &'a Fixture,
}

#[async_trait]
impl ListSurface for CliSurface<'_> {
    fn name(&self) -> &'static str {
        "cli"
    }

    async fn threads_filtered(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
        provider_instance: Option<&str>,
        from: Option<&str>,
        to: Option<&str>,
        query: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let mut args = vec!["list-threads".to_owned()];
        if let Some(limit) = limit {
            args.push("--limit".to_owned());
            args.push(limit.to_string());
        }
        if let Some(cursor) = cursor {
            args.push("--cursor".to_owned());
            args.push(cursor.to_owned());
        }
        if let Some(provider_instance) = provider_instance {
            args.push("--provider-instance".to_owned());
            args.push(provider_instance.to_owned());
        }
        for (name, value) in [("--from", from), ("--to", to), ("--query", query)] {
            if let Some(value) = value {
                args.push(name.to_owned());
                args.push(value.to_owned());
            }
        }
        self.fixture.cli_items(&args)
    }

    async fn contacts(
        &self,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let mut args = vec!["list-contacts".to_owned()];
        if let Some(limit) = limit {
            args.push("--limit".to_owned());
            args.push(limit.to_string());
        }
        if let Some(cursor) = cursor {
            args.push("--cursor".to_owned());
            args.push(cursor.to_owned());
        }
        self.fixture.cli_items(&args)
    }

    async fn messages(
        &self,
        thread_id: &str,
        before: Option<&str>,
        limit: Option<u32>,
        provider_instance: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let mut args = vec!["list-messages".to_owned(), thread_id.to_owned()];
        if let Some(limit) = limit {
            args.push("--limit".to_owned());
            args.push(limit.to_string());
        }
        if let Some(before) = before {
            args.push("--before".to_owned());
            args.push(before.to_owned());
        }
        if let Some(provider_instance) = provider_instance {
            args.push("--provider-instance".to_owned());
            args.push(provider_instance.to_owned());
        }
        self.fixture.cli_items(&args)
    }
}

fn timestamp(value: &Value) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(value["last_message_at"].as_str().unwrap_or_default())
        .expect("thread timestamp")
        .with_timezone(&chrono::Utc)
}

fn message_timestamp(value: &Value) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(value["timestamp"].as_str().unwrap_or_default())
        .expect("message timestamp")
        .with_timezone(&chrono::Utc)
}

fn thread_cursor(thread: &Value) -> String {
    format!(
        "{}|{}|{}",
        thread["last_message_at"].as_str().expect("thread time"),
        thread["source"].as_str().expect("thread source"),
        thread["id"].as_str().expect("thread id")
    )
}

fn assert_sorted_threads(threads: &[Value], surface: &str) {
    for pair in threads.windows(2) {
        let (first, second) = (&pair[0], &pair[1]);
        let first_key = (
            std::cmp::Reverse(timestamp(first)),
            first["source"].as_str().unwrap_or_default(),
            first["id"].as_str().unwrap_or_default(),
        );
        let second_key = (
            std::cmp::Reverse(timestamp(second)),
            second["source"].as_str().unwrap_or_default(),
            second["id"].as_str().unwrap_or_default(),
        );
        assert!(
            first_key <= second_key,
            "{surface}: threads are not globally sorted: {first} then {second}"
        );
    }
}

fn assert_sorted_contacts(contacts: &[Value], surface: &str) {
    for pair in contacts.windows(2) {
        let (first, second) = (&pair[0], &pair[1]);
        let first_key = (
            first["display_name"].as_str().unwrap_or_default(),
            first["source"].as_str().unwrap_or_default(),
            first["id"].as_str().unwrap_or_default(),
        );
        let second_key = (
            second["display_name"].as_str().unwrap_or_default(),
            second["source"].as_str().unwrap_or_default(),
            second["id"].as_str().unwrap_or_default(),
        );
        assert!(
            first_key <= second_key,
            "{surface}: contacts are not globally sorted: {first} then {second}"
        );
    }
}

fn assert_sorted_messages(messages: &[Value], surface: &str) {
    for pair in messages.windows(2) {
        let (first, second) = (&pair[0], &pair[1]);
        assert!(
            message_timestamp(first) <= message_timestamp(second),
            "{surface}: messages are not sorted oldest-first"
        );
    }
}

#[tokio::test]
async fn declared_list_threads_inputs_have_cases_on_every_surface() {
    let fixture = Fixture::start().await;
    for surface in fixture.surfaces() {
        let name = surface.name();
        assert_generated_inputs("list_threads");
        let full = surface
            .threads(None, None, None)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(full.len(), 9, "{name}: three threads from three instances");
        assert_sorted_threads(&full, name);

        let limited = surface.threads(Some(2), None, None).await.unwrap();
        assert_eq!(limited, full[..2].to_vec(), "{name}: limit");
        assert!(
            surface
                .threads(Some(0), None, None)
                .await
                .unwrap()
                .is_empty(),
            "{name}: limit 0 must be empty"
        );

        let cursor = thread_cursor(&full[0]);
        let after = surface.threads(None, Some(&cursor), None).await.unwrap();
        assert_eq!(after, full[1..].to_vec(), "{name}: cursor");

        let after_one = surface.threads(Some(1), Some(&cursor), None).await.unwrap();
        assert_eq!(after_one, full[1..2].to_vec(), "{name}: limit+cursor");

        let scoped = surface
            .threads(None, None, Some("mock.alpha"))
            .await
            .unwrap();
        let expected: Vec<_> = full
            .iter()
            .filter(|thread| thread["provider_instance"] == "mock.alpha")
            .cloned()
            .collect();
        assert_eq!(scoped, expected, "{name}: provider_instance");
        assert!(scoped.len() < full.len());

        let from_filtered = surface
            .threads_filtered(None, None, None, Some("Contact 0"), None, None)
            .await
            .unwrap();
        assert_eq!(from_filtered.len(), 9, "{name}: from filter");
        assert!(
            from_filtered
                .iter()
                .all(|thread| thread["participants"]
                    .as_array()
                    .is_some_and(|participants| participants.iter().any(|participant| {
                        participant["display_name"]
                            .as_str()
                            .is_some_and(|name| name.to_lowercase().contains("contact 0"))
                    }))),
            "{name}: from filter must only return matching threads"
        );

        let query_filtered = surface
            .threads_filtered(None, None, None, None, None, Some("THREAD 0"))
            .await
            .unwrap();
        assert_eq!(query_filtered.len(), 3, "{name}: query filter");
        assert!(
            query_filtered.iter().all(|thread| thread["title"]
                .as_str()
                .is_some_and(|title| title.to_lowercase().contains("thread 0"))),
            "{name}: query filter must be case-insensitive over titles"
        );

        let to_filtered = surface
            .threads_filtered(None, None, None, None, Some("Contact 0"), None)
            .await
            .unwrap();
        assert!(
            to_filtered.is_empty(),
            "{name}: a provider without recipient data must not match to"
        );

        let missing = surface
            .threads(
                None,
                Some("2026-07-16T12:00:00Z|mock|00000000-0000-0000-0000-000000000000"),
                None,
            )
            .await;
        assert!(
            missing.is_err() || missing.as_ref().is_ok_and(Vec::is_empty),
            "{name}: a non-matching cursor must not return the full set"
        );

        assert!(
            surface
                .threads(None, None, Some("mock.missing"))
                .await
                .is_err(),
            "{name}: a non-matching provider instance must error"
        );
    }
}

#[tokio::test]
async fn declared_list_contacts_inputs_have_cases_on_every_surface() {
    let fixture = Fixture::start().await;
    for surface in fixture.surfaces() {
        let name = surface.name();
        assert_generated_inputs("list_contacts");
        let full = surface
            .contacts(None, None)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(full.len(), 9, "{name}: three contacts from three instances");
        assert_sorted_contacts(&full, name);

        let limited = surface.contacts(Some(2), None).await.unwrap();
        assert_eq!(limited, full[..2].to_vec(), "{name}: limit");
        assert!(
            surface.contacts(Some(0), None).await.unwrap().is_empty(),
            "{name}: limit 0 must be empty"
        );

        let cursor = full[0]["id"].as_str().expect("contact id");
        let after = surface.contacts(None, Some(cursor)).await.unwrap();
        assert_eq!(after, full[1..].to_vec(), "{name}: cursor");

        let after_one = surface.contacts(Some(1), Some(cursor)).await.unwrap();
        assert_eq!(after_one, full[1..2].to_vec(), "{name}: limit+cursor");

        let missing = surface
            .contacts(None, Some("00000000-0000-0000-0000-000000000000"))
            .await;
        assert!(
            missing.is_err() || missing.as_ref().is_ok_and(Vec::is_empty),
            "{name}: a non-matching cursor must not return the full set"
        );
    }
}

#[tokio::test]
async fn declared_list_messages_inputs_have_cases_on_every_surface() {
    let fixture = Fixture::start().await;
    for surface in fixture.surfaces() {
        let name = surface.name();
        assert_generated_inputs("list_messages");
        let threads = surface
            .threads(None, None, Some("mock.other"))
            .await
            .unwrap();
        let thread = &threads[0];
        let thread_id = thread["id"].as_str().expect("other thread id");
        let other_thread_id = threads[1]["id"].as_str().expect("second other thread id");

        let full = surface
            .messages(thread_id, None, None, None)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(full.len(), 3, "{name}: messages in the owning thread");
        assert!(
            full.iter()
                .all(|message| message["thread_id"].as_str() == Some(thread_id)),
            "{name}: messages must belong to the requested thread"
        );
        assert_sorted_messages(&full, name);

        let limited = surface
            .messages(thread_id, None, Some(1), None)
            .await
            .unwrap();
        assert_eq!(limited, full[..1].to_vec(), "{name}: limit");

        let before = full[1]["timestamp"].as_str().expect("message time");
        let older = surface
            .messages(thread_id, Some(before), None, None)
            .await
            .unwrap();
        assert_eq!(older, full[..1].to_vec(), "{name}: before");
        assert!(
            surface
                .messages(thread_id, Some("1970-01-01T00:00:00Z"), None, None)
                .await
                .unwrap()
                .is_empty(),
            "{name}: a filter matching nothing must be empty"
        );

        let other = surface
            .messages(other_thread_id, None, None, None)
            .await
            .unwrap();
        assert_ne!(other[0]["id"], full[0]["id"], "{name}: thread_id");

        assert!(
            surface
                .messages("00000000-0000-0000-0000-000000000000", None, None, None)
                .await
                .is_err(),
            "{name}: an unknown thread must error"
        );
    }
}

#[tokio::test]
async fn same_fixture_returns_identical_bodies_across_all_surfaces() {
    let fixture = Fixture::start().await;
    let surfaces = fixture.surfaces();
    let baseline_threads = surfaces[0].threads(None, None, None).await.unwrap();
    let cursor = thread_cursor(&baseline_threads[0]);
    let paged_threads = surfaces[0]
        .threads(Some(2), Some(&cursor), None)
        .await
        .unwrap();
    let scoped_threads = surfaces[0]
        .threads(None, None, Some("mock.other"))
        .await
        .unwrap();
    let baseline_contacts = surfaces[0].contacts(None, None).await.unwrap();
    let contact_cursor = baseline_contacts[0]["id"].as_str().unwrap().to_owned();
    let paged_contacts = surfaces[0]
        .contacts(Some(2), Some(&contact_cursor))
        .await
        .unwrap();
    let message_thread = baseline_threads
        .iter()
        .find(|thread| thread["provider_instance"] == "mock.other")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let baseline_messages = surfaces[0]
        .messages(&message_thread, None, None, None)
        .await
        .unwrap();

    for surface in &surfaces[1..] {
        let name = surface.name();
        assert_eq!(
            surface.threads(None, None, None).await.unwrap(),
            baseline_threads,
            "{name}: no input"
        );
        assert_eq!(
            surface.threads(Some(2), Some(&cursor), None).await.unwrap(),
            paged_threads,
            "{name}: limit+cursor"
        );
        assert_eq!(
            surface
                .threads(None, None, Some("mock.other"))
                .await
                .unwrap(),
            scoped_threads,
            "{name}: provider_instance"
        );
        assert_eq!(
            surface.contacts(None, None).await.unwrap(),
            baseline_contacts,
            "{name}: contacts"
        );
        assert_eq!(
            surface
                .contacts(Some(2), Some(&contact_cursor))
                .await
                .unwrap(),
            paged_contacts,
            "{name}: contact limit+cursor"
        );
        assert_eq!(
            surface
                .messages(&message_thread, None, None, None)
                .await
                .unwrap(),
            baseline_messages,
            "{name}: messages"
        );
    }
}

/// The four drift cases named by the ticket, exercised on every surface.
#[tokio::test]
async fn drift_regressions_hold_on_every_surface() {
    let fixture = Fixture::start().await;
    for surface in fixture.surfaces() {
        let name = surface.name();
        let threads = surface.threads(None, None, None).await.unwrap();
        // CLI list-threads used to append provider batches without a global sort.
        assert_sorted_threads(&threads, name);

        let contacts = surface.contacts(None, None).await.unwrap();
        // CLI list-contacts used to ignore --cursor entirely.
        let cursor = contacts[0]["id"].as_str().unwrap();
        assert_eq!(
            surface.contacts(None, Some(cursor)).await.unwrap(),
            contacts[1..].to_vec(),
            "{name}: contact cursor"
        );
        // Stdio MCP list_contacts used to pass the limit to every provider
        // before the cursor was applied; a deep cursor + small limit failed.
        let deep = contacts[6]["id"].as_str().unwrap();
        assert_eq!(
            surface.contacts(Some(2), Some(deep)).await.unwrap(),
            contacts[7..].to_vec(),
            "{name}: contact limit+cursor"
        );

        // CLI list-messages used to query every provider and fail on the
        // non-owning instances; the owner-first path must succeed.
        let other_thread = threads
            .iter()
            .find(|thread| thread["provider_instance"] == "mock.other")
            .unwrap();
        let messages = surface
            .messages(other_thread["id"].as_str().unwrap(), None, None, None)
            .await
            .unwrap();
        assert_eq!(messages.len(), 3, "{name}: owner-first messages");
    }
}

/// IRIS-105 acceptance: a message read can name one exact provider instance,
/// even when two same-type instances hold the same thread id with different
/// messages. Each scoped read stays on its own instance in either listing
/// order; unknown instances and threads outside the instance are errors.
#[tokio::test]
async fn scoped_message_reads_name_one_exact_provider_instance() {
    let fixture = Fixture::start_with(SHARED_THREAD_CONFIG).await;
    for surface in fixture.surfaces() {
        assert_scoped_reads_stay_on_one_instance(surface.as_ref()).await;
        assert_scoped_read_errors_are_typed(surface.as_ref()).await;
    }
}

/// Scoped reads return only the named instance's messages, in either listing
/// order, and the unscoped read keeps resolving an owner.
#[allow(clippy::future_not_send)] // test-only helpers borrow a local fixture surface
async fn assert_scoped_reads_stay_on_one_instance(surface: &dyn ListSurface) {
    let name = surface.name();
    let alpha_threads = surface
        .threads(None, None, Some("mock.alpha"))
        .await
        .unwrap();
    let beta_threads = surface
        .threads(None, None, Some("mock.beta"))
        .await
        .unwrap();
    assert_eq!(alpha_threads.len(), 3, "{name}: alpha threads");
    let thread_id = alpha_threads[0]["id"].as_str().expect("alpha thread id");
    assert_eq!(
        beta_threads[0]["id"].as_str(),
        Some(thread_id),
        "{name}: same-type instances must share the thread id"
    );

    let alpha = surface
        .messages(thread_id, None, None, Some("mock.alpha"))
        .await
        .unwrap();
    assert_eq!(alpha.len(), 3, "{name}: alpha messages");
    assert!(
        alpha.iter().all(|message| {
            message["body"]
                .as_str()
                .is_some_and(|body| body.starts_with("mock.alpha thread"))
        }),
        "{name}: an alpha read must return only alpha messages"
    );
    let beta = surface
        .messages(thread_id, None, None, Some("mock.beta"))
        .await
        .unwrap();
    assert!(
        beta.iter().all(|message| {
            message["body"]
                .as_str()
                .is_some_and(|body| body.starts_with("mock.beta thread"))
        }),
        "{name}: a beta read must return only beta messages"
    );
    assert_ne!(
        alpha, beta,
        "{name}: the two copies carry different messages"
    );

    // Each scoped read stays on its own instance in either listing order,
    // including right after the other instance was listed.
    surface
        .threads(None, None, Some("mock.beta"))
        .await
        .unwrap();
    assert_eq!(
        surface
            .messages(thread_id, None, None, Some("mock.alpha"))
            .await
            .unwrap(),
        alpha,
        "{name}: alpha read after a beta listing"
    );
    surface
        .threads(None, None, Some("mock.alpha"))
        .await
        .unwrap();
    assert_eq!(
        surface
            .messages(thread_id, None, None, Some("mock.beta"))
            .await
            .unwrap(),
        beta,
        "{name}: beta read after an alpha listing"
    );

    // Without the parameter the owner-first read is unchanged.
    let unscoped = surface.messages(thread_id, None, None, None).await.unwrap();
    assert_eq!(unscoped.len(), 3, "{name}: unscoped read resolves an owner");
    assert!(
        unscoped == alpha || unscoped == beta,
        "{name}: an unscoped read returns one instance's copy"
    );
}

/// Unknown instances and threads outside the named instance are errors that
/// name the offending value.
#[allow(clippy::future_not_send)] // test-only helpers borrow a local fixture surface
async fn assert_scoped_read_errors_are_typed(surface: &dyn ListSurface) {
    let name = surface.name();
    let thread_id = surface
        .threads(None, None, Some("mock.alpha"))
        .await
        .unwrap()[0]["id"]
        .as_str()
        .expect("alpha thread id")
        .to_owned();

    let unknown = surface
        .messages(&thread_id, None, None, Some("mock.missing"))
        .await
        .unwrap_err();
    assert!(
        unknown.contains("provider_instance") && unknown.contains("mock.missing"),
        "{name}: an unknown instance must name the value: {unknown}"
    );

    let other_threads = surface
        .threads(None, None, Some("mock.other"))
        .await
        .unwrap();
    let other_thread = other_threads[0]["id"]
        .as_str()
        .expect("other thread id")
        .to_owned();
    let foreign = surface
        .messages(&other_thread, None, None, Some("mock.alpha"))
        .await
        .unwrap_err();
    assert!(
        foreign.contains("thread not found"),
        "{name}: a thread outside the named instance must be an error: {foreign}"
    );
}

/// The generated contract declares `list_providers` as a zero-input read
/// operation, and the manifest carries it with no inputs on any surface.
#[test]
fn generated_list_providers_declares_no_inputs() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../generated/mcp.json");
    let manifest: Value =
        serde_json::from_str(&std::fs::read_to_string(path).expect("read generated contract"))
            .expect("generated contract is JSON");
    let tool = manifest["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .find(|tool| tool["name"].as_str() == Some("list_providers"))
        .expect("generated contract has list_providers");
    assert_eq!(
        tool["inputSchema"]["properties"],
        json!({}),
        "list_providers must declare no inputs"
    );
    assert_eq!(tool["inputSchema"]["required"], json!([]));
    assert_eq!(
        manifest["locations"]["list_providers"],
        json!({}),
        "list_providers must carry an empty locations entry"
    );
}

/// ISSUE-121 acceptance: HTTP, `/mcp`, stdio MCP and the CLI report the same
/// configured instance ids in the same order, with the same JSON fields the
/// hand-written route returned and no credentials, usernames, hosts or
/// addresses.
#[tokio::test]
async fn list_providers_matches_across_http_mcp_and_cli() {
    let fixture = Fixture::start().await;
    let http = fixture
        .http_items("/providers", &[])
        .await
        .expect("http providers");
    let mcp_http = fixture
        .mcp_http_items("list_providers", json!({}))
        .await
        .expect("/mcp providers");
    let stdio = fixture
        .stdio_items("list_providers", json!({}))
        .await
        .expect("stdio providers");
    let cli = fixture.cli_provider_ids().expect("cli providers");

    let ids = |items: &[Value]| {
        items
            .iter()
            .map(|provider| provider["id"].as_str().expect("provider id").to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        ids(&http),
        vec!["mock.alpha", "mock.beta", "mock.other"],
        "http: configured instance order"
    );
    assert_eq!(ids(&mcp_http), ids(&http), "/mcp: id order");
    assert_eq!(ids(&stdio), ids(&http), "stdio-mcp: id order");
    assert_eq!(cli, ids(&http), "cli: id order");

    for (surface, items) in [("http", &http), ("/mcp", &mcp_http), ("stdio-mcp", &stdio)] {
        for provider in items {
            assert_eq!(
                provider["provider_type"].as_str(),
                Some("mock"),
                "{surface}: static provider type"
            );
            let mut fields = provider
                .as_object()
                .expect("provider object")
                .keys()
                .cloned()
                .collect::<Vec<_>>();
            fields.sort();
            assert_eq!(
                fields,
                vec!["capabilities", "id", "name", "provider_type"],
                "{surface}: discovery fields changed"
            );
        }
        let text = serde_json::to_string(items).expect("provider JSON");
        for forbidden in ["@", "://", "token", "password", "secret", "username"] {
            assert!(
                !text.contains(forbidden),
                "{surface}: provider discovery leaked {forbidden:?}: {text}"
            );
        }
    }
}
