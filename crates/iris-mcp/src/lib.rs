//! Iris MCP server — exposes Iris operations as MCP tools.
//!
//! Tool definitions are generated from the core API definition by iris-codegen.
//! The runtime speaks newline-delimited JSON-RPC over stdio, which is the
//! transport agents expect for local MCP servers.

use std::{collections::BTreeSet, sync::Arc};

use iris_core::{
    AuditAction, AuditEntry, AuditFilter, AuditLog, Contact, IngestBatch, IngestOutcome,
    IngestStore, IrisError, Message, MessageProvider, OutboundMessage, PrincipalContext,
    ProviderDescriptor, RetainedError, RetainedPage, SessionAdmission, Thread, ThreadFilter,
};
use iris_providers::forward_poll::ForwardPollService;
use iris_providers::live::LiveQueryService;
use iris_providers::retained::{RetainedQueryService, retained_error_json};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

/// Constant identifying the MCP server name.
pub const SERVER_NAME: &str = "iris";
/// Constant identifying the MCP server version.
pub const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Generated MCP tool definitions as JSON.
pub const GENERATED_TOOLS_JSON: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../generated/mcp.json"
));

/// Return generated MCP tool definitions.
pub fn generated_tools() -> serde_json::Result<Value> {
    serde_json::from_str(GENERATED_TOOLS_JSON)
}

/// MCP server runtime backed by Iris message providers.
#[derive(Clone)]
pub struct McpServer {
    providers: Vec<Arc<dyn MessageProvider>>,
    audit: Arc<dyn AuditLog>,
    ingest: Option<Arc<dyn IngestStore>>,
    ingest_sources: BTreeSet<String>,
    ingest_secret_sources: BTreeSet<String>,
    session: Option<Arc<SessionAdmission>>,
    forward_poll: Option<Arc<ForwardPollService>>,
}

impl McpServer {
    /// Create an MCP server backed by the given providers and audit log.
    #[must_use]
    pub fn new(providers: Vec<Arc<dyn MessageProvider>>, audit: Arc<dyn AuditLog>) -> Self {
        Self {
            providers,
            audit,
            ingest: None,
            ingest_sources: BTreeSet::new(),
            ingest_secret_sources: BTreeSet::new(),
            session: None,
            forward_poll: None,
        }
    }

    /// Attach the local transactional ingest backend for the generated ingest tool.
    #[must_use]
    pub fn with_ingest(
        mut self,
        ingest: Arc<dyn IngestStore>,
        sources: impl IntoIterator<Item = String>,
        secret_sources: impl IntoIterator<Item = String>,
    ) -> Self {
        self.ingest = Some(ingest);
        self.ingest_sources = sources.into_iter().collect();
        self.ingest_secret_sources = secret_sources.into_iter().collect();
        self
    }

    /// Attach the launch-verified session admission gate.
    #[must_use]
    pub fn with_session_admission(mut self, admission: Arc<SessionAdmission>) -> Self {
        self.session = Some(admission);
        self
    }

    /// Attach the shared forward-poll service. Without it (or without a
    /// launch-verified session) both poll tools fail closed with
    /// `forward_cursor_auth_unavailable`.
    #[must_use]
    pub fn with_forward_poll(mut self, service: Arc<ForwardPollService>) -> Self {
        self.forward_poll = Some(service);
        self
    }

    /// The launch-verified session principal, when a gate is attached.
    #[must_use]
    pub fn session_principal(&self) -> Option<&iris_core::PrincipalContext> {
        self.session.as_ref().map(|admission| admission.context())
    }

    /// Handle a single JSON-RPC request value and return a JSON-RPC response.
    pub async fn handle_jsonrpc(&self, request: Value) -> Value {
        iris_audit::with_local_caller_if_unset(self.handle_jsonrpc_inner(request)).await
    }

    async fn handle_jsonrpc_inner(&self, request: Value) -> Value {
        let id = request.get("id").cloned().unwrap_or(Value::Null);
        let Some(method) = request.get("method").and_then(Value::as_str) else {
            return error_response(&id, -32600, "missing JSON-RPC method");
        };
        let params = request.get("params").cloned().unwrap_or(Value::Null);

        match self.handle_method(method, params).await {
            Ok(result) => success_response(&id, &result),
            Err(error) => error_response(&id, -32000, &error.to_string()),
        }
    }

    async fn handle_method(&self, method: &str, params: Value) -> anyhow::Result<Value> {
        match method {
            "initialize" => Ok(json!({
                "protocolVersion": "2024-11-05",
                "capabilities": { "tools": {} },
                "serverInfo": { "name": SERVER_NAME, "version": SERVER_VERSION },
                "instructions": "Local-process authority: this stdio host runs Iris in-process with local \
                                 configuration and no remote token. Remote MCP over HTTP is not \
                                 implemented in this binary; use `iris serve` (POST /mcp) or the local \
                                 stdio host.",
            })),
            "notifications/initialized" => Ok(Value::Null),
            "tools/list" => tools_list_result(),
            "tools/call" => self.tools_call(params).await,
            other => anyhow::bail!("unsupported MCP method: {other}"),
        }
    }

    async fn tools_call(&self, params: Value) -> anyhow::Result<Value> {
        let request: ToolCallRequest = serde_json::from_value(params)?;
        if let Some(admission) = self.session.as_ref() {
            match admission.admit() {
                Err(rejection) => {
                    return Ok(tool_result(&json!({ "error": rejection.code() }), true));
                }
                Ok(context) => {
                    // A launch-verified reader session holds exactly the five
                    // read grants: any write, ingest, audit or administrative
                    // tool is denied before dispatch.
                    if context.authorize_name(&request.name).is_err() {
                        return Ok(tool_error("insufficient_scope"));
                    }
                }
            }
        }
        let result = match request.name.as_str() {
            "list_providers" => serde_json::to_value(self.list_providers())?,
            "list_threads" => serde_json::to_value(self.list_threads(&request.arguments).await?)?,
            "list_contacts" => serde_json::to_value(self.list_contacts(&request.arguments).await?)?,
            "list_messages" => serde_json::to_value(self.list_messages(&request.arguments).await?)?,
            "list_messages_v2" => match self.list_messages_v2(&request.arguments).await {
                Ok(page) => json!(page),
                Err(error) => return Ok(tool_result(&retained_error_json(&error), true)),
            },
            "list_threads_v2" => match self.list_threads_v2(&request.arguments).await {
                Ok(page) => json!(page),
                Err(error) => return Ok(tool_result(&retained_error_json(&error), true)),
            },
            "list_contacts_v2" => match self.list_contacts_v2(&request.arguments).await {
                Ok(page) => json!(page),
                Err(error) => return Ok(tool_result(&retained_error_json(&error), true)),
            },
            "send_message" => match self.send_message(&request.arguments).await {
                Ok(message) => serde_json::to_value(message)?,
                Err(error) => {
                    // Carry the shared `OutboundSendFailure` object verbatim so
                    // this transport reports the same code and accepted
                    // identities as generated HTTP and the compiled CLI. A
                    // pre-acceptance rejection keeps the historical error text.
                    if let Some(capture) =
                        error.downcast_ref::<iris_providers::capture::SendCaptureError>()
                        && let Some(failure) = capture.wire_failure()
                    {
                        return Ok(tool_result(&failure, true));
                    }
                    return Err(error);
                }
            },
            "audit_query" => serde_json::to_value(self.audit_query(&request.arguments).await?)?,
            "ingest_batch" => serde_json::to_value(self.ingest_batch(&request.arguments).await?)?,
            "poll_messages" => {
                let args: PollMessagesArgs = serde_json::from_value(request.arguments.clone())?;
                match self.forward_poll_messages(&args).await {
                    Ok(page) => json!(page),
                    Err(code) => return Ok(tool_error(&code)),
                }
            }
            "poll_threads" => {
                let args: PollThreadsArgs = serde_json::from_value(request.arguments.clone())?;
                match self.forward_poll_threads(&args).await {
                    Ok(page) => json!(page),
                    Err(code) => return Ok(tool_error(&code)),
                }
            }
            other => anyhow::bail!("unknown Iris MCP tool: {other}"),
        };

        Ok(tool_result(&result, false))
    }

    /// Every configured provider instance, in the same order the HTTP
    /// `list_providers` operation and the CLI report.
    fn list_providers(&self) -> Vec<ProviderDescriptor> {
        self.providers
            .iter()
            .map(|provider| ProviderDescriptor::from_provider(provider.as_ref()))
            .collect()
    }

    async fn list_threads(&self, arguments: &Value) -> anyhow::Result<Vec<Thread>> {
        let args: ListThreadsArgs = serde_json::from_value(arguments.clone())?;
        let service = LiveQueryService::new(self.providers.clone());
        let filter = ThreadFilter {
            from: args.from,
            to: args.to,
            query: args.query,
        };
        Ok(service
            .list_threads(
                args.limit,
                args.cursor.as_deref(),
                args.provider_instance.as_deref(),
                &filter,
                None,
            )
            .await?)
    }

    async fn list_contacts(&self, arguments: &Value) -> anyhow::Result<Vec<Contact>> {
        let args: ListContactsArgs = serde_json::from_value(arguments.clone())?;
        let service = LiveQueryService::new(self.providers.clone());
        Ok(service
            .list_contacts(args.limit, args.cursor.as_deref())
            .await?)
    }

    async fn list_messages(&self, arguments: &Value) -> anyhow::Result<Vec<Message>> {
        let args: ListMessagesArgs = serde_json::from_value(arguments.clone())?;
        let before = args
            .before
            .as_deref()
            .map(chrono::DateTime::parse_from_rfc3339)
            .transpose()?
            .map(|timestamp| timestamp.with_timezone(&chrono::Utc));
        let service = LiveQueryService::new(self.providers.clone());
        Ok(service
            .list_messages(
                &args.thread_id,
                before,
                args.limit,
                args.provider_instance.as_deref(),
                None,
            )
            .await?)
    }

    async fn forward_poll_messages(
        &self,
        args: &PollMessagesArgs,
    ) -> std::result::Result<iris_core::ForwardPollPage<Message>, String> {
        let context = self.admit_poll_principal()?;
        let service = self
            .forward_poll
            .as_ref()
            .ok_or_else(|| "forward_cursor_auth_unavailable".to_owned())?;
        service
            .poll_messages(&context, &args.thread_id, args.since.as_deref(), args.limit)
            .await
            .map_err(|error| error.code().to_owned())
    }

    async fn forward_poll_threads(
        &self,
        args: &PollThreadsArgs,
    ) -> std::result::Result<iris_core::ForwardPollPage<Thread>, String> {
        let context = self.admit_poll_principal()?;
        let service = self
            .forward_poll
            .as_ref()
            .ok_or_else(|| "forward_cursor_auth_unavailable".to_owned())?;
        service
            .poll_threads(
                &context,
                &args.provider_instance,
                args.since.as_deref(),
                args.limit,
            )
            .await
            .map_err(|error| error.code().to_owned())
    }

    fn admit_poll_principal(&self) -> std::result::Result<PrincipalContext, String> {
        let Some(admission) = self.session.as_ref() else {
            return Err("forward_cursor_auth_unavailable".to_owned());
        };
        admission
            .admit()
            .map_err(|rejection| rejection.code().to_owned())
    }

    fn retained_service(&self) -> std::result::Result<RetainedQueryService, IrisError> {
        let Some(store) = self.ingest.as_ref() else {
            return Err(RetainedError::StoreUnavailable(
                "ingest service is not configured".to_owned(),
            )
            .into());
        };
        Ok(RetainedQueryService::new(store.clone()))
    }

    async fn list_messages_v2(
        &self,
        arguments: &Value,
    ) -> std::result::Result<RetainedPage<Message>, IrisError> {
        let args: ListMessagesV2Args = serde_json::from_value(arguments.clone())
            .map_err(|error| RetainedError::QueryInvalid(error.to_string()))?;
        self.retained_service()?
            .list_messages(&args.thread_id, args.limit, args.cursor)
            .await
    }

    async fn list_threads_v2(
        &self,
        arguments: &Value,
    ) -> std::result::Result<RetainedPage<Thread>, IrisError> {
        let args: ListPageArgs = serde_json::from_value(arguments.clone())
            .map_err(|error| RetainedError::QueryInvalid(error.to_string()))?;
        self.retained_service()?
            .list_threads(args.limit, args.cursor)
            .await
    }

    async fn list_contacts_v2(
        &self,
        arguments: &Value,
    ) -> std::result::Result<RetainedPage<Contact>, IrisError> {
        let args: ListPageArgs = serde_json::from_value(arguments.clone())
            .map_err(|error| RetainedError::QueryInvalid(error.to_string()))?;
        self.retained_service()?
            .list_contacts(args.limit, args.cursor)
            .await
    }

    async fn send_message(&self, arguments: &Value) -> anyhow::Result<Message> {
        let args: SendMessageArgs = serde_json::from_value(arguments.clone())?;
        let attachments = iris_core::decode_attachments(args.attachments.as_ref())?;
        let outbound = OutboundMessage {
            body: args.body,
            subject: args.subject,
            html: args.html,
            attachments,
        };
        // An explicit configured instance is authoritative: callers discover it
        // from the provider listing and Iris dispatches to that exact instance.
        // Without one, resolve ownership from the thread.
        let provider = match args.provider.as_deref() {
            Some(provider_id) => self.provider_by_id(provider_id)?,
            None => self.provider_for_thread(&args.thread_id).await?,
        };
        iris_providers::capture::send_message_and_capture(
            provider.as_ref(),
            self.ingest.as_deref(),
            &args.thread_id,
            &outbound,
        )
        .await
        .map_err(anyhow::Error::new)
    }

    async fn ingest_batch(&self, arguments: &Value) -> anyhow::Result<Value> {
        let batch: IngestBatch = serde_json::from_value(
            arguments
                .get("batch")
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("missing ingest batch"))?,
        )?;
        if !self.ingest_sources.contains(&batch.source) {
            anyhow::bail!("ingest source is not configured: {}", batch.source);
        }
        if !self.ingest_secret_sources.contains(&batch.source) {
            anyhow::bail!("ingest source secret is not configured: {}", batch.source);
        }
        let store = self
            .ingest
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("ingest service is not configured"))?;
        store.scope_registration(&batch.scope())?;
        Ok(match store.apply_batch(batch).await? {
            IngestOutcome::Applied { committed_at } => {
                json!({"outcome": "applied", "committed_at": committed_at})
            }
            IngestOutcome::AlreadyApplied { committed_at } => {
                json!({"outcome": "already_applied", "committed_at": committed_at})
            }
            IngestOutcome::ReplayConflict => {
                anyhow::bail!("replay key conflicts with an existing batch")
            }
            IngestOutcome::AlreadyPresent => {
                json!({"outcome": "already_present"})
            }
            IngestOutcome::ArchivedThread => {
                anyhow::bail!("batch would change an archived thread")
            }
            IngestOutcome::MessageConflict => {
                anyhow::bail!("message identity conflicts with an existing stored payload")
            }
        })
    }

    async fn audit_query(&self, arguments: &Value) -> anyhow::Result<Vec<AuditEntry>> {
        let args: AuditQueryArgs = serde_json::from_value(arguments.clone())?;
        if args
            .since
            .is_some_and(|since| args.until.is_some_and(|until| since > until))
        {
            anyhow::bail!("since must be before or equal to until");
        }
        Ok(self
            .audit
            .query(&AuditFilter {
                provider: args.provider,
                action: args.action,
                since: args.since,
                until: args.until,
                limit: args.limit.map(|limit| limit as usize),
                source_id: args.source_id,
                principal_id: args.principal_id,
                token_id: args.token_id,
            })
            .await?)
    }

    async fn provider_for_thread(
        &self,
        thread_id: &str,
    ) -> anyhow::Result<Arc<dyn MessageProvider>> {
        for provider in &self.providers {
            let threads = provider
                .list_threads(None, &ThreadFilter::default())
                .await?;
            if threads
                .iter()
                .any(|thread| thread.id.to_string() == thread_id)
            {
                return Ok(Arc::clone(provider));
            }
        }
        Err(IrisError::NotFound(format!("thread not found: {thread_id}")).into())
    }

    fn provider_by_id(&self, provider_id: &str) -> anyhow::Result<Arc<dyn MessageProvider>> {
        self.providers
            .iter()
            .find(|provider| provider.id() == provider_id)
            .map(Arc::clone)
            .ok_or_else(|| IrisError::ProviderNotFound(provider_id.to_string()).into())
    }
}

/// Run the server over newline-delimited JSON-RPC streams.
pub async fn run_jsonrpc<R, W>(server: McpServer, reader: R, mut writer: W) -> anyhow::Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut lines = reader.lines();
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let response = match serde_json::from_str::<Value>(&line) {
            Ok(request) => server.handle_jsonrpc(request).await,
            Err(error) => error_response(&Value::Null, -32700, &format!("parse error: {error}")),
        };
        writer
            .write_all(serde_json::to_string(&response)?.as_bytes())
            .await?;
        writer.write_all(b"\n").await?;
        writer.flush().await?;
    }
    Ok(())
}

fn tools_list_result() -> anyhow::Result<Value> {
    let tools = generated_tools()?;
    Ok(json!({"tools": tools["tools"].clone()}))
}

fn tool_result(value: &Value, is_error: bool) -> Value {
    json!({
        "content": [{"type": "text", "text": serde_json::to_string_pretty(&value).expect("JSON serialization cannot fail")}],
        "isError": is_error,
    })
}

/// Failed tool result carrying the exact stable `{"error":"<code>"}` text.
fn tool_error(code: &str) -> Value {
    json!({
        "content": [{"type": "text", "text": format!("{{\"error\":\"{code}\"}}")}],
        "isError": true,
    })
}

fn success_response(id: &Value, result: &Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn error_response(id: &Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListThreadsArgs {
    limit: Option<u32>,
    cursor: Option<String>,
    provider_instance: Option<String>,
    from: Option<String>,
    to: Option<String>,
    query: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListContactsArgs {
    limit: Option<u32>,
    cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ListMessagesV2Args {
    thread_id: String,
    limit: Option<u32>,
    cursor: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct ListPageArgs {
    limit: Option<u32>,
    cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ListMessagesArgs {
    thread_id: String,
    limit: Option<u32>,
    before: Option<String>,
    provider_instance: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PollMessagesArgs {
    thread_id: String,
    since: Option<String>,
    limit: Option<u32>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PollThreadsArgs {
    provider_instance: String,
    since: Option<String>,
    limit: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct SendMessageArgs {
    thread_id: String,
    body: String,
    /// Optional subject for a new email thread; ignored by providers without a
    /// subject concept and by replies to an existing email thread.
    subject: Option<String>,
    /// Optional HTML body for the email provider; ignored by providers without
    /// an HTML body concept.
    html: Option<String>,
    provider: Option<String>,
    #[serde(default)]
    attachments: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct AuditQueryArgs {
    provider: Option<String>,
    action: Option<AuditAction>,
    since: Option<chrono::DateTime<chrono::Utc>>,
    until: Option<chrono::DateTime<chrono::Utc>>,
    source_id: Option<String>,
    principal_id: Option<String>,
    token_id: Option<String>,
    limit: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct ToolCallRequest {
    name: String,
    #[serde(default)]
    arguments: Value,
}

#[derive(Debug, Serialize)]
struct _ProtocolMarker;

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use iris_core::{
        AuditAction, AuditEvent, AuditLog, IngestMutation, ProviderCapability, ProviderMetadata,
    };
    use iris_providers::mock::{MockProvider, MockSendMode};
    use pretty_assertions::assert_eq;
    use serde_json::json;
    use tokio::io::BufReader;

    fn server() -> McpServer {
        McpServer::new(
            vec![Arc::new(MockProvider::new())],
            Arc::new(iris_audit::LocalFsAuditLog::new("/tmp/iris-mcp-test-audit")),
        )
    }

    #[test]
    fn generated_tools_include_core_operations() {
        let tools = generated_tools().expect("generated tools parse");
        let names: Vec<_> = tools["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .map(|tool| tool["name"].as_str().expect("tool name"))
            .collect();

        assert!(names.contains(&"list_messages"));
        assert!(names.contains(&"list_threads"));
        assert!(names.contains(&"list_contacts"));
        assert!(names.contains(&"send_message"));
        assert!(names.contains(&"audit_query"));
    }

    #[test]
    fn generated_list_threads_schema_carries_provider_instance_only_there() {
        let tools = generated_tools().expect("generated tools parse");
        let list_threads = tools["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .find(|tool| tool["name"] == "list_threads")
            .expect("list_threads tool");
        assert_eq!(
            list_threads["inputSchema"]["properties"]["provider_instance"]["type"],
            "string"
        );
        assert_eq!(
            tools["locations"]["list_threads"]["provider_instance"],
            "query"
        );

        let list_contacts = tools["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .find(|tool| tool["name"] == "list_contacts")
            .expect("list_contacts tool");
        assert!(
            list_contacts["inputSchema"]["properties"]
                .get("provider_instance")
                .is_none()
        );
        assert!(
            tools["locations"]["list_contacts"]
                .get("provider_instance")
                .is_none()
        );
    }

    #[tokio::test]
    async fn initialize_returns_mcp_server_info() {
        let response = server()
            .handle_jsonrpc(json!({"jsonrpc":"2.0","id":1,"method":"initialize"}))
            .await;

        assert_eq!(response["jsonrpc"], "2.0");
        assert_eq!(response["id"], 1);
        assert_eq!(response["result"]["serverInfo"]["name"], SERVER_NAME);
        assert_eq!(response["result"]["capabilities"]["tools"], json!({}));
    }

    #[tokio::test]
    async fn tools_list_returns_all_generated_tools() {
        let response = server()
            .handle_jsonrpc(json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}))
            .await;
        let names: Vec<_> = response["result"]["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .map(|tool| tool["name"].as_str().expect("tool name"))
            .collect();

        assert!(names.contains(&"list_messages"));
        assert!(names.contains(&"list_threads"));
        assert!(names.contains(&"list_contacts"));
        assert!(names.contains(&"send_message"));
        assert!(names.contains(&"audit_query"));
    }

    #[tokio::test]
    async fn tools_call_list_threads_scopes_to_one_instance_and_pages() {
        let ops_first = uuid::Uuid::new_v4();
        let ops_second = uuid::Uuid::new_v4();
        let support = uuid::Uuid::new_v4();
        let server = McpServer::new(
            vec![
                Arc::new(ScopedFakeProvider {
                    instance_id: "email.ops",
                    threads: vec![scoped_thread(ops_first, 16), scoped_thread(ops_second, 14)],
                }) as Arc<dyn MessageProvider>,
                Arc::new(ScopedFakeProvider {
                    instance_id: "email.support",
                    threads: vec![scoped_thread(support, 20)],
                }) as Arc<dyn MessageProvider>,
            ],
            Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-mcp-scope-test-audit",
            )),
        );

        // limit=1 plus one id returns that instance's thread even when the
        // other instance holds a newer one.
        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 20,
                "method": "tools/call",
                "params": {
                    "name": "list_threads",
                    "arguments": {"limit": 1, "provider_instance": "email.ops"}
                }
            }))
            .await;
        assert_eq!(response["error"], Value::Null, "{response}");
        assert_eq!(response["result"]["isError"], false);
        let threads: Vec<Thread> = serde_json::from_str(
            response["result"]["content"][0]["text"]
                .as_str()
                .expect("text content"),
        )
        .expect("thread JSON");
        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].id, ops_first);
        assert_eq!(threads[0].provider_instance.as_deref(), Some("email.ops"));

        // Paging one instance with limit and cursor returns each of its
        // threads once and none of another's.
        let cursor = format!("2026-07-16T12:00:00Z|email|{ops_first}");
        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 21,
                "method": "tools/call",
                "params": {
                    "name": "list_threads",
                    "arguments": {
                        "limit": 1,
                        "cursor": cursor,
                        "provider_instance": "email.ops"
                    }
                }
            }))
            .await;
        assert_eq!(response["result"]["isError"], false, "{response}");
        let threads: Vec<Thread> = serde_json::from_str(
            response["result"]["content"][0]["text"]
                .as_str()
                .expect("text content"),
        )
        .expect("thread JSON");
        assert_eq!(
            threads.iter().map(|thread| thread.id).collect::<Vec<_>>(),
            vec![ops_second]
        );

        // A wrong instance id is an MCP error, never the merged list.
        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 22,
                "method": "tools/call",
                "params": {
                    "name": "list_threads",
                    "arguments": {"provider_instance": "email.missing"}
                }
            }))
            .await;
        assert_ne!(response["error"], Value::Null, "{response}");
        let message = response["error"]["message"]
            .as_str()
            .expect("error message");
        assert!(message.contains("provider_instance"), "{message}");
        assert!(message.contains("email.missing"), "{message}");
    }

    struct ScopedFakeProvider {
        instance_id: &'static str,
        threads: Vec<Thread>,
    }

    #[async_trait::async_trait]
    impl MessageProvider for ScopedFakeProvider {
        fn metadata(&self) -> &ProviderMetadata {
            static METADATA: ProviderMetadata = ProviderMetadata {
                id: "email",
                name: "Email",
                capabilities: &[ProviderCapability::ListThreads],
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
        ) -> iris_core::Result<Vec<Thread>> {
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
        ) -> iris_core::Result<Vec<Message>> {
            Ok(Vec::new())
        }

        async fn list_contacts(&self, _limit: Option<u32>) -> iris_core::Result<Vec<Contact>> {
            Ok(Vec::new())
        }

        async fn send_message(
            &self,
            _thread_id: &str,
            _message: &OutboundMessage,
        ) -> iris_core::Result<Message> {
            Err(IrisError::UnsupportedCapability {
                provider: self.instance_id.to_owned(),
                capability: "SendMessages".to_owned(),
            })
        }
    }

    fn scoped_thread(id: uuid::Uuid, day: u32) -> Thread {
        Thread {
            id,
            source: "email".into(),
            provider_instance: None,
            source_id: format!("email-{id}"),
            title: Some(format!("Thread {day}")),
            participants: Vec::new(),
            last_message_at: Utc.with_ymd_and_hms(2026, 7, day, 12, 0, 0).unwrap(),
            unread_count: None,
            metadata: serde_json::Value::Null,
        }
    }

    #[tokio::test]
    async fn tools_call_list_providers_returns_configured_instances_in_order() {
        let providers: Vec<Arc<dyn MessageProvider>> = vec![
            Arc::new(ScopedFakeProvider {
                instance_id: "email.ops",
                threads: Vec::new(),
            }),
            Arc::new(ScopedFakeProvider {
                instance_id: "email.support",
                threads: Vec::new(),
            }),
        ];
        let server = McpServer::new(
            providers,
            Arc::new(iris_audit::LocalFsAuditLog::new("/tmp/iris-mcp-test-audit")),
        );
        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 30,
                "method": "tools/call",
                "params": {"name": "list_providers", "arguments": {}}
            }))
            .await;
        assert_eq!(response["result"]["isError"], false, "{response}");
        let text = response["result"]["content"][0]["text"]
            .as_str()
            .expect("text content");
        let providers: Vec<Value> = serde_json::from_str(text).expect("provider array");
        assert_eq!(
            providers
                .iter()
                .map(|provider| provider["id"].as_str().expect("id"))
                .collect::<Vec<_>>(),
            vec!["email.ops", "email.support"]
        );
        assert_eq!(
            providers[0],
            json!({
                "id": "email.ops",
                "provider_type": "email",
                "name": "Email",
                "capabilities": ["list_threads"]
            })
        );
    }

    #[tokio::test]
    async fn tools_call_executes_against_mock_provider() {
        let response = server()
            .handle_jsonrpc(json!({
                "jsonrpc":"2.0",
                "id":3,
                "method":"tools/call",
                "params":{"name":"list_threads","arguments":{"limit":1}}
            }))
            .await;

        assert_eq!(response["error"], Value::Null);
        assert_eq!(response["result"]["isError"], false);
        let text = response["result"]["content"][0]["text"]
            .as_str()
            .expect("text content");
        let threads: Vec<Thread> = serde_json::from_str(text).expect("thread JSON");
        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].source, "mock");
    }

    #[tokio::test]
    async fn tools_call_queries_audit_entries() {
        let temp = tempfile::tempdir().unwrap();
        let audit: Arc<dyn AuditLog> = Arc::new(iris_audit::LocalFsAuditLog::new(temp.path()));
        let expected = audit
            .record(AuditEvent {
                action: AuditAction::Send,
                provider: "telegram".into(),
                source_id: Some("outgoing-1".into()),
                timestamp: Utc.with_ymd_and_hms(2026, 8, 14, 12, 0, 0).unwrap(),
                metadata: json!({}),
                caller: None,
            })
            .await
            .unwrap();
        let server = McpServer::new(vec![Arc::new(MockProvider::new())], audit);

        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "audit_query",
                    "arguments": {"action": "send", "provider": "telegram"}
                }
            }))
            .await;

        assert_eq!(response["result"]["isError"], false);
        let entries: Vec<AuditEntry> =
            serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())
                .unwrap();
        assert_eq!(entries, vec![expected]);
    }

    #[tokio::test]
    async fn send_message_tool_returns_the_shared_structured_failure_payload() {
        let temp = tempfile::tempdir().unwrap();
        let audit: Arc<dyn AuditLog> =
            Arc::new(iris_audit::LocalFsAuditLog::new(temp.path().join("audit")));
        let mock = Arc::new(
            MockProvider::with_audit(audit.clone())
                .with_instance_id("mock.prefix")
                .with_send_mode(MockSendMode::AcceptedPrefixThenRejected)
                .with_occurrence_id("m-1"),
        );
        let server = McpServer::new(vec![mock as Arc<dyn MessageProvider>], audit);

        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": {
                    "name": "send_message",
                    "arguments": {
                        "thread_id": "chat-7",
                        "body": "with attachment",
                        "provider": "mock.prefix",
                        "attachments": [{
                            "mime_type": "image/png",
                            "filename": "first.png",
                            "data_base64": "aGk="
                        }]
                    }
                }
            }))
            .await;

        assert_eq!(response["result"]["isError"], true);
        let text = response["result"]["content"][0]["text"]
            .as_str()
            .expect("error content text");
        let failure: Value = serde_json::from_str(text).expect("structured failure JSON");
        assert_eq!(failure["error"], "outbound_partial_failure");
        assert_eq!(failure["automatic_retry"], false);
        assert_eq!(
            failure["accepted_prefixes"][0]["occurrence_id"],
            "m-1-prefix"
        );
        assert_eq!(failure["accepted_prefixes"][0]["source"], "mock");
    }

    #[tokio::test]
    async fn run_jsonrpc_handles_line_delimited_requests() {
        let input = br#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"list_contacts","arguments":{"limit":1}}}
"#;
        let mut output = Vec::new();

        run_jsonrpc(server(), BufReader::new(&input[..]), &mut output)
            .await
            .expect("stdio run succeeds");

        let lines: Vec<_> = std::str::from_utf8(&output)
            .expect("utf8")
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).expect("response JSON"))
            .collect();
        assert_eq!(lines.len(), 2);
        let tools = lines[0]["result"]["tools"].as_array().expect("tools");
        assert_eq!(tools.len(), 12);
        assert!(tools.iter().any(|tool| tool["name"] == "list_messages_v2"));
        assert!(tools.iter().any(|tool| tool["name"] == "list_threads_v2"));
        assert!(tools.iter().any(|tool| tool["name"] == "list_contacts_v2"));
        assert!(tools.iter().any(|tool| tool["name"] == "list_providers"));
        assert!(tools.iter().any(|tool| tool["name"] == "poll_messages"));
        assert!(tools.iter().any(|tool| tool["name"] == "poll_threads"));
        assert_eq!(lines[1]["result"]["isError"], false);
    }

    #[tokio::test]
    async fn send_message_tool_accepts_inline_and_stored_attachments() {
        use iris_core::AttachmentStore as _;

        let tmp = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(iris_storage::LocalFsStore::new(tmp.path()));
        let stored = store
            .store(iris_core::AttachmentContent {
                mime_type: "text/plain".to_string(),
                filename: Some("stored.txt".to_string()),
                bytes: b"stored-bytes".to_vec(),
            })
            .await
            .unwrap();
        let mock = std::sync::Arc::new(MockProvider::new().with_store(store));
        let server = McpServer::new(
            vec![mock.clone() as Arc<dyn MessageProvider>],
            Arc::new(iris_audit::LocalFsAuditLog::new(tmp.path().join("audit"))),
        );
        // The mock mints a fresh thread UUID on every list_threads call, so
        // thread-owner routing cannot match; route by explicit provider id.
        let thread_id = "11111111-1111-1111-1111-111111111111".to_string();

        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {
                    "name": "send_message",
                    "arguments": {
                        "thread_id": thread_id,
                        "body": "see files",
                        "provider": "mock",
                        "attachments": [
                            {"mime_type": "image/png", "filename": "a.png", "data_base64": "aGk="},
                            {"stored_id": stored.id.to_string()},
                        ],
                    }
                }
            }))
            .await;

        assert_eq!(response["error"], Value::Null, "{response}");
        assert_eq!(response["result"]["isError"], false);
        let sends = mock.recorded_sends().expect("records readable");
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].attachments.len(), 2);
        assert_eq!(sends[0].attachments[0].bytes, b"hi".to_vec());
        assert_eq!(
            sends[0].attachments[1].filename.as_deref(),
            Some("stored.txt")
        );
    }

    #[tokio::test]
    async fn send_message_tool_commits_retained_record_when_ingest_configured() {
        use iris_core::{
            IngestScope, IngestScopeRegistration, IngestScopeRegistry, IngestStore,
            IngestedInboxReader,
        };

        let tmp = tempfile::tempdir().unwrap();
        let scope = IngestScope::new("mock", "mock").unwrap();
        let registry = IngestScopeRegistry::new(
            [IngestScopeRegistration {
                scope: scope.clone(),
                registration_id: "reg-mcp-outbound".to_owned(),
            }],
            [],
        )
        .unwrap();
        let ingest = Arc::new(iris_storage::LocalFsIngestStore::new(
            tmp.path().join("ingest"),
            registry,
        ));
        let mock = std::sync::Arc::new(MockProvider::new());
        let server = McpServer::new(
            vec![mock as Arc<dyn MessageProvider>],
            Arc::new(iris_audit::LocalFsAuditLog::new(tmp.path().join("audit"))),
        )
        .with_ingest(
            ingest.clone() as Arc<dyn IngestStore>,
            std::iter::empty::<String>(),
            std::iter::empty::<String>(),
        );

        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 9,
                "method": "tools/call",
                "params": {
                    "name": "send_message",
                    "arguments": {
                        "thread_id": "chat-1",
                        "body": "captured by mcp",
                        "provider": "mock",
                    }
                }
            }))
            .await;
        assert_eq!(response["error"], Value::Null, "{response}");
        assert_eq!(response["result"]["isError"], false);

        let snapshot = ingest.ingested_snapshot().await.unwrap();
        assert_eq!(snapshot.messages.len(), 1);
        assert_eq!(snapshot.messages[0].body, "captured by mcp");

        let thread_id = iris_core::ingested_thread_id(&scope, "chat-1");
        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "list_messages_v2",
                    "arguments": {
                        "thread_id": thread_id.to_string(),
                        "limit": 10,
                    }
                }
            }))
            .await;
        assert_eq!(response["result"]["isError"], false, "{response}");
        let page: Value = serde_json::from_str(
            response["result"]["content"][0]["text"]
                .as_str()
                .expect("tool text"),
        )
        .expect("page JSON");
        assert_eq!(page["items"][0]["body"], "captured by mcp");
    }

    #[tokio::test]
    async fn send_message_tool_accepts_and_passes_subject() {
        let mock = std::sync::Arc::new(MockProvider::new());
        let server = McpServer::new(
            vec![mock.clone() as Arc<dyn MessageProvider>],
            Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-mcp-subject-test-audit",
            )),
        );
        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 9,
                "method": "tools/call",
                "params": {
                    "name": "send_message",
                    "arguments": {
                        "thread_id": "11111111-1111-1111-1111-111111111111",
                        "body": "fleet digest failed",
                        "subject": "Nightly fleet digest failed",
                        "provider": "mock"
                    }
                }
            }))
            .await;

        assert_eq!(response["error"], Value::Null, "{response}");
        assert_eq!(response["result"]["isError"], false);
        let sends = mock.recorded_sends().expect("records readable");
        assert_eq!(sends.len(), 1);
        assert_eq!(
            sends[0].subject.as_deref(),
            Some("Nightly fleet digest failed")
        );
    }

    #[tokio::test]
    async fn send_message_tool_accepts_and_passes_html() {
        let mock = std::sync::Arc::new(MockProvider::new());
        let server = McpServer::new(
            vec![mock.clone() as Arc<dyn MessageProvider>],
            Arc::new(iris_audit::LocalFsAuditLog::new(
                "/tmp/iris-mcp-html-test-audit",
            )),
        );
        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "send_message",
                    "arguments": {
                        "thread_id": "11111111-1111-1111-1111-111111111111",
                        "body": "fleet digest failed",
                        "html": "<p>fleet digest failed</p>",
                        "provider": "mock"
                    }
                }
            }))
            .await;

        assert_eq!(response["error"], Value::Null, "{response}");
        assert_eq!(response["result"]["isError"], false);
        let sends = mock.recorded_sends().expect("records readable");
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].html.as_deref(), Some("<p>fleet digest failed</p>"));
    }

    #[tokio::test]
    async fn generated_mcp_send_routes_to_discovered_named_instance() {
        let ops = Arc::new(MockProvider::new().with_instance_id("mock.ops"));
        let support = Arc::new(MockProvider::new().with_instance_id("mock.support"));
        let server = McpServer::new(
            vec![
                ops.clone() as Arc<dyn MessageProvider>,
                support.clone() as Arc<dyn MessageProvider>,
            ],
            Arc::new(iris_audit::LocalFsAuditLog::new("/tmp/iris-mcp-test-audit")),
        );
        let request = |provider: &str| {
            json!({
                "jsonrpc": "2.0", "id": 10, "method": "tools/call",
                "params": {"name": "send_message", "arguments": {
                    "thread_id": "11111111-1111-1111-1111-111111111111",
                    "body": "named route", "provider": provider
                }}
            })
        };
        let sent = server.handle_jsonrpc(request("mock.ops")).await;
        assert_eq!(sent["error"], Value::Null, "{sent}");
        assert_eq!(ops.recorded_sends().unwrap().len(), 1);
        assert!(support.recorded_sends().unwrap().is_empty());

        let missing = server.handle_jsonrpc(request("mock.missing")).await;
        assert_ne!(missing["error"], Value::Null, "{missing}");
        assert!(
            missing["error"]["message"]
                .as_str()
                .unwrap()
                .contains("provider")
        );
        assert_eq!(ops.recorded_sends().unwrap().len(), 1);
        assert!(support.recorded_sends().unwrap().is_empty());
    }

    #[tokio::test]
    async fn send_message_tool_rejects_mixed_attachment_union() {
        let response = server()
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 8,
                "method": "tools/call",
                "params": {
                    "name": "send_message",
                    "arguments": {
                        "thread_id": "11111111-1111-1111-1111-111111111111",
                        "body": "hello",
                        "attachments": [{
                            "mime_type": "image/png",
                            "data_base64": "aGk=",
                            "stored_id": "22222222-2222-2222-2222-222222222222",
                        }],
                    }
                }
            }))
            .await;

        assert_ne!(response["error"], Value::Null, "{response}");
        let message = response["error"]["message"].as_str().unwrap();
        assert!(message.contains("mixes"), "{message}");
    }

    #[tokio::test]
    async fn send_message_tool_rejects_invalid_stored_uuid() {
        let response = server()
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 9,
                "method": "tools/call",
                "params": {
                    "name": "send_message",
                    "arguments": {
                        "thread_id": "11111111-1111-1111-1111-111111111111",
                        "body": "hello",
                        "attachments": [{"stored_id": "not-a-uuid"}],
                    }
                }
            }))
            .await;

        assert_ne!(response["error"], Value::Null, "{response}");
        let message = response["error"]["message"].as_str().unwrap();
        assert!(message.contains("invalid UUID"), "{message}");
    }

    #[test]
    fn generated_send_message_schema_carries_declared_union() {
        let tools = generated_tools().expect("generated tools parse");
        let tool = tools["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .find(|tool| tool["name"] == "send_message")
            .expect("send_message tool");
        let attachments = &tool["inputSchema"]["properties"]["attachments"];
        assert_eq!(attachments["type"], "array");
        let variants = attachments["items"]["oneOf"]
            .as_array()
            .expect("closed union variants");
        assert_eq!(variants.len(), 2);
        assert_eq!(variants[0]["required"], json!(["mime_type", "data_base64"]));
        assert_eq!(variants[0]["additionalProperties"], false);
        assert_eq!(variants[1]["required"], json!(["stored_id"]));
        assert_eq!(variants[1]["additionalProperties"], false);

        let subject = &tool["inputSchema"]["properties"]["subject"];
        assert_eq!(subject["type"], "string");
        assert!(
            subject["description"]
                .as_str()
                .expect("subject description")
                .contains("new email thread"),
            "{}",
            subject["description"]
        );
        assert!(
            tool["inputSchema"]["required"]
                .as_array()
                .expect("required list")
                .iter()
                .all(|required| required != "subject")
        );
        assert_eq!(tools["locations"]["send_message"]["subject"], "body");
    }

    fn retained_scope() -> iris_core::IngestScope {
        iris_core::IngestScope::new("alpha", "install-mcp").unwrap()
    }

    fn retained_batch() -> IngestBatch {
        let scope = retained_scope();
        let contact =
            iris_core::ingested_contact(&scope, "actor-42", Some("Actor".into()), None, json!({}))
                .unwrap();
        let at = Utc.timestamp_opt(1_700_000_100, 0).unwrap();
        let thread = iris_core::ingested_thread(
            &scope,
            "chat-7",
            Some("chat-7".into()),
            vec![],
            at,
            json!({}),
        )
        .unwrap();
        let message = iris_core::ingested_message(
            &scope,
            "chat-7",
            "m-1",
            contact.clone(),
            iris_core::MessageKind::Text,
            "same body".into(),
            vec![],
            at,
            false,
            json!({}),
        )
        .unwrap();
        IngestBatch {
            source: "alpha".into(),
            installation_id: "install-mcp".into(),
            replay_key: "event-1".into(),
            mutations: vec![
                IngestMutation::UpsertContact(contact),
                IngestMutation::UpsertThread(thread),
                IngestMutation::AppendMessage(message),
            ],
            cursor: None,
            audit: None,
        }
    }

    fn tool_payload(response: &Value) -> Value {
        serde_json::from_str(
            response["result"]["content"][0]["text"]
                .as_str()
                .expect("tool result text"),
        )
        .expect("tool result JSON")
    }

    fn retained_server(path: &std::path::Path) -> McpServer {
        let registry = iris_core::IngestScopeRegistry::new(
            [iris_core::IngestScopeRegistration {
                scope: retained_scope(),
                registration_id: "reg-mcp".into(),
            }],
            [],
        )
        .unwrap();
        McpServer::new(
            Vec::new(),
            Arc::new(iris_audit::LocalFsAuditLog::new(path.join("audit"))),
        )
        .with_ingest(
            Arc::new(iris_storage::LocalFsIngestStore::new(path, registry)),
            ["alpha".to_string()],
            ["alpha".to_string()],
        )
    }

    #[tokio::test]
    async fn retained_v2_tools_read_durable_store_without_providers() {
        let temp = tempfile::tempdir().unwrap();
        let server = retained_server(temp.path());
        let batch = retained_batch();
        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "ingest_batch",
                    "arguments": {"batch": serde_json::to_value(&batch).unwrap()},
                },
            }))
            .await;
        assert_eq!(response["result"]["isError"], false);

        let response = server
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "list_messages_v2",
                    "arguments": {
                        "thread_id": "c408c284-5739-52ee-a36b-c34f8dd889eb",
                        "limit": 1,
                    },
                },
            }))
            .await;
        let first = tool_payload(&response);
        assert_eq!(first["items"][0]["body"], "same body");
        assert_eq!(first["snapshot"]["commit_generation"], 1);
        assert_eq!(first["coverage"]["status"], "partial");
        assert!(first["next_cursor"].is_null());

        let restarted = retained_server(temp.path());
        let threads_response = restarted
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "list_threads_v2", "arguments": {}},
            }))
            .await;
        let threads = tool_payload(&threads_response);
        assert_eq!(
            threads["items"][0]["id"],
            "c408c284-5739-52ee-a36b-c34f8dd889eb"
        );

        let contacts_response = restarted
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "list_contacts_v2", "arguments": {}},
            }))
            .await;
        let contacts = tool_payload(&contacts_response);
        assert_eq!(contacts["items"][0]["metadata"]["actor_id"], "actor-42");

        let bad_cursor = restarted
            .handle_jsonrpc(json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "list_messages_v2",
                    "arguments": {
                        "thread_id": "c408c284-5739-52ee-a36b-c34f8dd889eb",
                        "cursor": "zzz",
                    },
                },
            }))
            .await;
        assert_eq!(bad_cursor["result"]["isError"], true);
        let error = tool_payload(&bad_cursor);
        assert_eq!(error["error"], "retained_cursor_invalid");
    }
}
