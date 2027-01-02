//! Remote HTTP execution for the compiled CLI.
//!
//! The request shape comes from the committed generated contract, so remote
//! mode invokes exactly the operations the HTTP server already declares. A
//! remote request never falls back to local execution: every non-success
//! response is a non-zero exit with a secret-free diagnostic.

use std::fmt;

use serde_json::Value;

use crate::generated;
use crate::invocation::{RemoteTarget, remote_http_error_message};

/// One remote CLI failure with its stable process exit code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteCliError {
    code: u8,
    message: String,
}

impl RemoteCliError {
    fn config(message: impl Into<String>) -> Self {
        Self {
            code: 2,
            message: message.into(),
        }
    }

    fn http(message: impl Into<String>) -> Self {
        Self {
            code: 1,
            message: message.into(),
        }
    }

    /// The process exit code this failure requires.
    pub fn exit_code(&self) -> std::process::ExitCode {
        std::process::ExitCode::from(self.code)
    }
}

impl fmt::Display for RemoteCliError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

/// Execute one generated operation against the configured remote server.
///
/// # Errors
/// Returns a [`RemoteCliError`] for an unknown operation, a missing required
/// input, a transport failure or any non-success response. Remote errors never
/// include the key.
pub async fn execute_operation(
    operation: &str,
    parameters: &Value,
    target: &RemoteTarget,
) -> Result<(), RemoteCliError> {
    let contract: Value =
        serde_json::from_str(generated::GENERATED_CONTRACT_JSON).map_err(|error| {
            RemoteCliError::config(format!("generated contract is invalid: {error}"))
        })?;
    let declaration = contract
        .get("operations")
        .and_then(Value::as_array)
        .and_then(|operations| {
            operations
                .iter()
                .find(|candidate| candidate.get("name").and_then(Value::as_str) == Some(operation))
        })
        .ok_or_else(|| {
            RemoteCliError::config(format!(
                "operation {operation:?} is not declared over HTTP and cannot run in remote mode"
            ))
        })?;
    build_and_send(declaration, parameters, target).await
}

/// Execute one remote `send_message`, translating local attachment arguments
/// into the declared HTTP wire union.
///
/// # Errors
/// Returns a [`RemoteCliError`] for unreadable attachments, a missing required
/// input, a transport failure or any non-success response.
pub async fn execute_send_message(
    arguments: &generated::SendMessageArgs,
    target: &RemoteTarget,
) -> Result<(), RemoteCliError> {
    let contract: Value =
        serde_json::from_str(generated::GENERATED_CONTRACT_JSON).map_err(|error| {
            RemoteCliError::config(format!("generated contract is invalid: {error}"))
        })?;
    let declaration = contract
        .get("operations")
        .and_then(Value::as_array)
        .and_then(|operations| {
            operations.iter().find(|candidate| {
                candidate.get("name").and_then(Value::as_str) == Some("send_message")
            })
        })
        .ok_or_else(|| RemoteCliError::config("send_message is not declared over HTTP"))?;

    let mut parameters = serde_json::Map::new();
    parameters.insert(
        "thread_id".to_owned(),
        Value::String(arguments.thread_id.clone()),
    );
    parameters.insert("body".to_owned(), Value::String(arguments.body.clone()));
    if let Some(subject) = &arguments.subject {
        parameters.insert("subject".to_owned(), Value::String(subject.clone()));
    }
    if let Some(html) = &arguments.html {
        parameters.insert("html".to_owned(), Value::String(html.clone()));
    }
    if let Some(provider) = &arguments.provider {
        parameters.insert("provider".to_owned(), Value::String(provider.clone()));
    }
    if let Some(attachments) = &arguments.attachments {
        let planned = iris_core::plan_attachments(
            attachments,
            arguments.attach_mime.as_deref().unwrap_or(&[]),
        )
        .map_err(|error| RemoteCliError::config(error.to_string()))?;
        let mut wire = Vec::with_capacity(planned.len());
        for item in planned {
            match item {
                iris_core::PlannedAttachment::LocalFile {
                    path,
                    mime_type,
                    filename,
                } => {
                    let bytes = std::fs::read(&path).map_err(|error| {
                        RemoteCliError::config(format!(
                            "cannot read attachment {}: {error}",
                            path.display()
                        ))
                    })?;
                    if bytes.is_empty() {
                        return Err(RemoteCliError::config(format!(
                            "attachment file is empty: {}",
                            path.display()
                        )));
                    }
                    let mut entry = serde_json::Map::new();
                    entry.insert("mime_type".to_owned(), Value::String(mime_type));
                    entry.insert(
                        "data_base64".to_owned(),
                        Value::String(base64_encode(&bytes)),
                    );
                    if let Some(filename) = filename {
                        entry.insert("filename".to_owned(), Value::String(filename));
                    }
                    wire.push(Value::Object(entry));
                }
                iris_core::PlannedAttachment::Stored(id) => {
                    wire.push(serde_json::json!({ "stored_id": id.to_string() }));
                }
            }
        }
        parameters.insert("attachments".to_owned(), Value::Array(wire));
    }

    build_and_send(declaration, &Value::Object(parameters), target).await
}

struct ResolvedRequest {
    method: String,
    url: String,
    query: Vec<(String, String)>,
    body: Option<Value>,
}

fn resolve_request(
    declaration: &Value,
    parameters: &Value,
    target: &RemoteTarget,
) -> Result<ResolvedRequest, RemoteCliError> {
    let method = declaration
        .get("method")
        .and_then(Value::as_str)
        .ok_or_else(|| RemoteCliError::config("declared operation has no HTTP method"))?;
    let path = declaration
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| RemoteCliError::config("declared operation has no HTTP path"))?;
    let inputs = declaration
        .get("parameters")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let mut resolved_path = path.to_owned();
    let mut query = Vec::new();
    let mut body = serde_json::Map::new();
    for input in &inputs {
        let name = input
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| RemoteCliError::config("declared input has no name"))?;
        let location = input
            .get("location")
            .and_then(Value::as_str)
            .ok_or_else(|| RemoteCliError::config("declared input has no location"))?;
        let value = parameters.get(name).filter(|value| !value.is_null());
        match location {
            "path" => {
                let Some(value) = value.and_then(Value::as_str) else {
                    return Err(RemoteCliError::config(format!(
                        "remote operation requires the {name} path input"
                    )));
                };
                resolved_path = resolved_path
                    .replace(&format!("{{{name}}}"), &percent_encode_path_segment(value));
            }
            "query" => {
                if let Some(value) = value
                    && let Some(text) = query_value(value)
                {
                    query.push((name.to_owned(), text));
                }
            }
            "body" => {
                if let Some(value) = value {
                    body.insert(name.to_owned(), body_value(name, value)?);
                }
            }
            other => {
                return Err(RemoteCliError::config(format!(
                    "declared input {name} has unsupported location {other:?}"
                )));
            }
        }
    }
    if resolved_path.contains('{') && resolved_path.contains('}') {
        return Err(RemoteCliError::config(
            "remote operation has an unresolved path placeholder",
        ));
    }

    let body = if method == "POST" {
        Some(Value::Object(body))
    } else {
        None
    };
    Ok(ResolvedRequest {
        method: method.to_owned(),
        url: format!(
            "{}{}",
            target.base_url().trim_end_matches('/'),
            resolved_path
        ),
        query,
        body,
    })
}

async fn build_and_send(
    declaration: &Value,
    parameters: &Value,
    target: &RemoteTarget,
) -> Result<(), RemoteCliError> {
    let request = resolve_request(declaration, parameters, target)?;
    let client = reqwest::Client::new();
    let builder = match request.method.as_str() {
        "GET" => client.get(&request.url),
        "POST" => client.post(&request.url),
        other => {
            return Err(RemoteCliError::config(format!(
                "declared operation uses unsupported HTTP method {other:?}"
            )));
        }
    };
    let builder = if request.query.is_empty() {
        builder
    } else {
        builder.query(&request.query)
    };
    let builder = match request.body {
        Some(body) => builder.json(&body),
        None => builder,
    };

    let response = builder
        .bearer_auth(target.api_key())
        .send()
        .await
        .map_err(|error| RemoteCliError::http(format!("remote request failed: {error}")))?;
    let status = response.status();
    let challenge = response
        .headers()
        .get(reqwest::header::WWW_AUTHENTICATE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let text = response.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(RemoteCliError::http(remote_http_error_message(
            status.as_u16(),
            status.canonical_reason(),
            challenge.as_deref(),
            &text,
        )));
    }

    match serde_json::from_str::<Value>(&text) {
        Ok(value) => println!(
            "{}",
            serde_json::to_string_pretty(&value).map_err(|error| RemoteCliError::http(format!(
                "cannot render response: {error}"
            )))?
        ),
        Err(_) => print!("{text}"),
    }
    Ok(())
}

fn query_value(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        Value::Bool(boolean) => Some(boolean.to_string()),
        _ => None,
    }
}

fn body_value(name: &str, value: &Value) -> Result<Value, RemoteCliError> {
    if name == "batch"
        && let Value::String(encoded) = value
    {
        return serde_json::from_str(encoded)
            .map_err(|error| RemoteCliError::config(format!("batch is not valid JSON: {error}")));
    }
    Ok(value.clone())
}

fn percent_encode_path_segment(value: &str) -> String {
    use std::fmt::Write as _;

    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

fn base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut encoded = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let first = chunk[0];
        let second = chunk.get(1).copied();
        let third = chunk.get(2).copied();
        encoded.push(char::from(ALPHABET[usize::from(first >> 2)]));
        encoded.push(char::from(
            ALPHABET[usize::from(((first & 0b11) << 4) | (second.unwrap_or(0) >> 4))],
        ));
        match second {
            Some(second) => encoded.push(char::from(
                ALPHABET[usize::from(((second & 0b1111) << 2) | (third.unwrap_or(0) >> 6))],
            )),
            None => encoded.push('='),
        }
        match third {
            Some(third) => encoded.push(char::from(ALPHABET[usize::from(third & 0b11_1111)])),
            None => encoded.push('='),
        }
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_segments_encode_reserved_characters() {
        assert_eq!(
            percent_encode_path_segment("a@b.com/x y"),
            "a%40b.com%2Fx%20y"
        );
        assert_eq!(
            percent_encode_path_segment("plain-id_1.0~"),
            "plain-id_1.0~"
        );
    }

    #[test]
    fn base64_matches_known_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"hi"), "aGk=");
    }
}
