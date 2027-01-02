//! MCP Streamable HTTP surface for Iris.
//!
//! Serves the generated MCP tool manifest through Hydra's stateless
//! `hydra-mcp-http` runtime, mounted at `/mcp` on the same listener as the
//! REST API. Tool calls are adapted by the generated parameter-location
//! table and dispatched through [`crate::routes::execute_generated_operation`],
//! so every operation keeps exactly one implementation across HTTP and MCP.

use std::collections::BTreeMap;

use axum::{Router, body::to_bytes, http::StatusCode};
use serde_json::{Map, Value};

use crate::app::AppState;
use crate::routes::{execute_generated_operation, generated::GeneratedOperationInput};

const GENERATED_MCP_JSON: &str = include_str!("../../../generated/mcp.json");
const MAX_TOOL_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

/// Extract the generated parameter-location table shared by both MCP
/// transports. The table is emitted by Hydra; no parameter-name inference is
/// performed here.
fn mcp_locations(tools: &Value) -> Value {
    tools
        .get("locations")
        .and_then(|locations| locations.get("tools"))
        .cloned()
        .unwrap_or_else(|| tools.get("locations").cloned().unwrap_or(Value::Null))
}

/// Render a JSON scalar as the textual value the HTTP query/path surfaces
/// accept. Strings are passed through unchanged; other scalars use their JSON
/// literal form.
fn scalar_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Adapt a generated MCP tool call to the one HTTP/MCP operation executor.
///
/// Arguments are routed strictly by the generated `locations` table: `path`
/// entries become path parameters, `query` entries become query parameters,
/// and everything else is assembled into the JSON body. Absent or null
/// arguments are omitted so optional parameters keep their HTTP defaults.
async fn dispatch_mcp_tool(
    state: &AppState,
    locations: &Value,
    name: &str,
    args: Value,
) -> Result<Value, String> {
    let Some(args) = args.as_object() else {
        return Err("tool arguments must be an object".to_owned());
    };
    let op_locations = locations
        .as_object()
        .and_then(|object| object.get(name))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut path = BTreeMap::new();
    let mut query = BTreeMap::new();
    let mut body = Map::new();
    for (key, location) in &op_locations {
        let Some(value) = args.get(key).filter(|value| !value.is_null()) else {
            continue;
        };
        match location.as_str().unwrap_or("body") {
            "path" => {
                path.insert(key.clone(), scalar_text(value));
            }
            "query" => {
                query.insert(key.clone(), scalar_text(value));
            }
            _ => {
                body.insert(key.clone(), value.clone());
            }
        }
    }
    let input = GeneratedOperationInput {
        path,
        query,
        body: if body.is_empty() {
            Value::Null
        } else {
            Value::Object(body)
        },
    };
    let response = execute_generated_operation(state, name, input, None).await;
    let status = response.status();
    let bytes = to_bytes(response.into_body(), MAX_TOOL_RESPONSE_BYTES)
        .await
        .map_err(|error| format!("operation response could not be read: {error}"))?;
    let value: Value = serde_json::from_slice(&bytes)
        .map_err(|error| format!("operation response was not JSON: {error}"))?;
    if status.is_success() {
        Ok(value)
    } else {
        Err(error_text(status, &value))
    }
}

/// Surface the operation error message declared by the shared HTTP handlers.
///
/// A structured error body (one carrying more than the stable `error` code,
/// such as the shared `OutboundSendFailure` object) is carried through as its
/// exact JSON so MCP clients observe the same code and accepted identities as
/// the HTTP and CLI send surfaces.
fn error_text(status: StatusCode, value: &Value) -> String {
    let structured = value
        .as_object()
        .is_some_and(|object| object.len() > 1 && object.contains_key("error"));
    if structured {
        return value.to_string();
    }
    value.get("error").and_then(Value::as_str).map_or_else(
        || format!("operation failed with HTTP {status}"),
        str::to_owned,
    )
}

/// Build the Iris MCP-over-HTTP router without binding a listener.
///
/// The returned router serves one POST endpoint at `/`; the embedding server
/// nests it at an explicit path (`/mcp`).
///
/// # Errors
///
/// Returns an error if the committed generated manifest or the static Origin
/// policy cannot be represented by the transport.
pub fn mcp_http_router(state: AppState) -> anyhow::Result<Router> {
    let tools: Value = serde_json::from_str(GENERATED_MCP_JSON)
        .map_err(|error| anyhow::anyhow!("generated MCP manifest is not JSON: {error}"))?;
    let locations = mcp_locations(&tools);
    let config = hydra_mcp_http::ServerConfig::new(
        "iris",
        env!("CARGO_PKG_VERSION"),
        tools,
        hydra_mcp_http::OriginPolicy::RejectPresented,
    );
    let middleware_state = state.clone();
    let runtime = hydra_mcp_http::router(config, move |name, args| {
        let state = state.clone();
        let locations = locations.clone();
        async move { dispatch_mcp_tool(&state, &locations, &name, args).await }
    })
    .map_err(|error| anyhow::anyhow!("MCP HTTP configuration error: {error}"))?;
    // The outer authorization gate has already authenticated this request.
    // This inner layer enforces the same per-operation scope as the equivalent
    // HTTP row for every JSON-RPC `tools/call`, and composes the ingest
    // source-registration/grant checks before an `ingest_batch` call dispatches.
    Ok(runtime.layer(axum::middleware::from_fn_with_state(
        middleware_state,
        crate::auth::authorize_mcp_tool,
    )))
}
