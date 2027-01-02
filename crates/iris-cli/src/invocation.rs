//! Explicit CLI invocation modes and the remote endpoint/key resolution.
//!
//! The compiled CLI runs one operation in exactly one declared mode:
//!
//! - `local`: in-process execution with local configuration and local-process
//!   authority. No key is read and no remote endpoint is contacted.
//! - `remote`: HTTP execution against an explicitly configured server. The
//!   server address and a key are both required; a missing one is an error,
//!   never a silent fall back to local execution.
//!
//! Keys are read from the environment or a file only. The key never enters
//! `argv`, help text, tool descriptions, diagnostics or logs, and the resolved
//! target redacts it in `Debug`.

use std::fmt;
use std::io;
use std::path::Path;

use clap::ValueEnum;

/// Where one compiled-CLI operation executes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum InvocationMode {
    /// In-process execution with local configuration and local-process authority.
    Local,
    /// HTTP execution against an explicit server address and key.
    Remote,
}

impl fmt::Display for InvocationMode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local => formatter.write_str("local"),
            Self::Remote => formatter.write_str("remote"),
        }
    }
}

/// Environment variable carrying the explicit remote server base URL.
pub const SERVER_URL_ENV: &str = "IRIS_SERVER_URL";
/// Environment variable carrying a scoped key for the remote server.
pub const API_KEY_ENV: &str = "IRIS_API_KEY";
/// Environment variable carrying a file path whose contents are the key.
pub const API_KEY_FILE_ENV: &str = "IRIS_API_KEY_FILE";
/// Environment variable carrying the legacy static deployment bearer.
pub const API_TOKEN_ENV: &str = "IRIS_API_TOKEN";
/// Largest accepted key file, in bytes.
pub const MAX_KEY_FILE_BYTES: u64 = 65_536;

/// One resolved remote target: offer URL plus the key held in memory only.
pub struct RemoteTarget {
    base_url: String,
    api_key: String,
}

impl RemoteTarget {
    /// The trimmed server base URL (no trailing slash is removed here).
    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// The key presented to the server. Never rendered by `Debug`.
    #[must_use]
    pub fn api_key(&self) -> &str {
        &self.api_key
    }
}

impl fmt::Debug for RemoteTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RemoteTarget")
            .field("base_url", &self.base_url)
            .field("api_key", &"<redacted>")
            .finish()
    }
}

/// Why remote mode could not be configured.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteConfigError {
    /// No explicit server base URL was configured.
    MissingServerUrl,
    /// The configured server base URL is blank.
    BlankServerUrl,
    /// No key source was configured.
    MissingKey,
    /// The configured key file could not be read.
    KeyFileUnreadable(String),
    /// The configured key file is empty, oversized or not UTF-8.
    KeyFileInvalid(String),
    /// The key environment value is blank.
    BlankKey,
}

impl fmt::Display for RemoteConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingServerUrl => write!(
                formatter,
                "remote mode requires an explicit server address: set {SERVER_URL_ENV} to the server base URL"
            ),
            Self::BlankServerUrl => write!(
                formatter,
                "remote mode requires a non-blank {SERVER_URL_ENV} server address"
            ),
            Self::MissingKey => write!(
                formatter,
                "remote mode requires a key: set {API_KEY_ENV}, {API_KEY_FILE_ENV}, or {API_TOKEN_ENV}"
            ),
            Self::KeyFileUnreadable(target) => write!(
                formatter,
                "remote mode cannot read {API_KEY_FILE_ENV} file {target}"
            ),
            Self::KeyFileInvalid(target) => write!(
                formatter,
                "remote mode key file {target} is empty, larger than {MAX_KEY_FILE_BYTES} bytes, or not UTF-8"
            ),
            Self::BlankKey => write!(formatter, "remote mode key from {API_KEY_ENV} is blank"),
        }
    }
}

/// Resolve the remote target from ambient environment values.
///
/// # Errors
/// Returns the stable configuration error when the address or key is absent,
/// blank or unreadable. Never falls back to a default address or no key.
pub fn resolve_remote_target() -> Result<RemoteTarget, RemoteConfigError> {
    resolve_remote_target_from(
        std::env::var(SERVER_URL_ENV).ok().as_deref(),
        std::env::var(API_KEY_ENV).ok().as_deref(),
        std::env::var(API_KEY_FILE_ENV).ok().as_deref(),
        std::env::var(API_TOKEN_ENV).ok().as_deref(),
        read_key_file,
    )
}

/// Resolve a remote target from explicit values and a key-file reader.
///
/// Key precedence is deliberate: a scoped `IRIS_API_KEY` wins, then
/// `IRIS_API_KEY_FILE`, and only then the legacy static `IRIS_API_TOKEN`.
/// An explicitly configured key file that cannot be read is an error rather
/// than a silent fall back to the static token.
///
/// # Errors
/// Returns [`RemoteConfigError`] per the documented rules.
pub fn resolve_remote_target_from(
    server_url: Option<&str>,
    api_key: Option<&str>,
    api_key_file: Option<&str>,
    api_token: Option<&str>,
    read_file: impl FnOnce(&Path) -> io::Result<String>,
) -> Result<RemoteTarget, RemoteConfigError> {
    let Some(server_url) = server_url else {
        return Err(RemoteConfigError::MissingServerUrl);
    };
    let server_url = server_url.trim().trim_end_matches('/').to_owned();
    if server_url.is_empty() {
        return Err(RemoteConfigError::BlankServerUrl);
    }

    let api_key = match api_key {
        Some(value) if !value.trim().is_empty() => value.trim().to_owned(),
        Some(_) => return Err(RemoteConfigError::BlankKey),
        None => match api_key_file {
            Some(path) if !path.trim().is_empty() => {
                let path = Path::new(path.trim());
                let contents = read_file(path).map_err(|_| {
                    RemoteConfigError::KeyFileUnreadable(path.display().to_string())
                })?;
                let trimmed = contents.trim().to_owned();
                if trimmed.is_empty() || contents.len() as u64 > MAX_KEY_FILE_BYTES {
                    return Err(RemoteConfigError::KeyFileInvalid(
                        path.display().to_string(),
                    ));
                }
                trimmed
            }
            Some(_) => return Err(RemoteConfigError::MissingKey),
            None => match api_token {
                Some(token) if !token.trim().is_empty() => token.trim().to_owned(),
                Some(_) | None => return Err(RemoteConfigError::MissingKey),
            },
        },
    };

    Ok(RemoteTarget {
        base_url: server_url,
        api_key,
    })
}

/// Read one key file, refusing anything that is not a bounded regular file.
fn read_key_file(path: &Path) -> io::Result<String> {
    let metadata = std::fs::metadata(path)?;
    if !metadata.is_file() || metadata.len() > MAX_KEY_FILE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "key file is not a bounded regular file",
        ));
    }
    let bytes = std::fs::read(path)?;
    String::from_utf8(bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "key file is not UTF-8"))
}

/// Extract the required scope from a `WWW-Authenticate` challenge.
#[must_use]
pub fn scope_from_challenge(challenge: &str) -> Option<String> {
    for part in challenge.split(',') {
        let part = part.trim();
        let Some(value) = part.strip_prefix("scope=") else {
            continue;
        };
        let value = value.trim().trim_matches('"');
        if !value.is_empty() {
            return Some(value.to_owned());
        }
    }
    None
}

/// Extract the required scope from the server's error description.
#[must_use]
pub fn scope_from_description(description: &str) -> Option<String> {
    let (_, scope) = description.split_once("required scope:")?;
    let scope = scope.trim();
    if scope.is_empty() {
        None
    } else {
        Some(scope.split_whitespace().next().unwrap_or(scope).to_owned())
    }
}

/// Stable, secret-free message for one non-success remote HTTP response.
///
/// The key and request headers never enter the message. When the server names
/// the missing scope (challenge or description) the message names it too.
#[must_use]
pub fn remote_http_error_message(
    status: u16,
    reason: Option<&str>,
    challenge: Option<&str>,
    body: &str,
) -> String {
    let parsed: Option<serde_json::Value> = serde_json::from_str(body).ok();
    let error = parsed
        .as_ref()
        .and_then(|value| value.get("error"))
        .and_then(serde_json::Value::as_str);
    let description = parsed
        .as_ref()
        .and_then(|value| value.get("error_description"))
        .and_then(serde_json::Value::as_str);
    let scope = challenge
        .and_then(scope_from_challenge)
        .or_else(|| description.and_then(scope_from_description));

    let mut message = format!("HTTP {status}");
    if let Some(reason) = reason.filter(|reason| !reason.is_empty()) {
        message.push(' ');
        message.push_str(reason);
    }
    if let Some(error) = error {
        message.push_str(": ");
        message.push_str(error);
    }
    if let Some(description) = description {
        message.push_str(": ");
        message.push_str(description);
    }
    if let Some(scope) = scope {
        if message.contains(&scope) {
            message.push_str(" (missing scope named above)");
        } else {
            message.push_str(" (required scope: ");
            message.push_str(&scope);
            message.push(')');
        }
    }
    if status == 401 {
        message.push_str(" (set IRIS_API_KEY, IRIS_API_KEY_FILE, or IRIS_API_TOKEN)");
    }
    message
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolve(
        server: Option<&str>,
        key: Option<&str>,
        key_file: Option<&str>,
        token: Option<&str>,
    ) -> Result<RemoteTarget, RemoteConfigError> {
        resolve_remote_target_from(server, key, key_file, token, |_| {
            Err(io::Error::new(io::ErrorKind::NotFound, "missing"))
        })
    }

    #[test]
    fn remote_requires_an_explicit_address() {
        assert!(matches!(
            resolve(None, Some("key"), None, None),
            Err(RemoteConfigError::MissingServerUrl)
        ));
        assert!(matches!(
            resolve(Some("  "), Some("key"), None, None),
            Err(RemoteConfigError::BlankServerUrl)
        ));
    }

    #[test]
    fn remote_requires_a_key() {
        assert!(matches!(
            resolve(Some("http://127.0.0.1:9876"), None, None, None),
            Err(RemoteConfigError::MissingKey)
        ));
    }

    #[test]
    fn scoped_key_wins_over_static_token() {
        let target = resolve(
            Some("http://127.0.0.1:9876/"),
            Some("scoped"),
            None,
            Some("static"),
        )
        .expect("target");
        assert_eq!(target.base_url(), "http://127.0.0.1:9876");
        assert_eq!(target.api_key(), "scoped");
        assert!(!format!("{target:?}").contains("scoped"));
    }

    #[test]
    fn key_file_is_trimmed_and_static_token_is_the_last_resort() {
        let target = resolve_remote_target_from(
            Some("http://127.0.0.1:9876"),
            None,
            Some("/run/key"),
            Some("static"),
            |_| Ok("file-key\n".to_owned()),
        )
        .expect("target");
        assert_eq!(target.api_key(), "file-key");

        let target =
            resolve(Some("http://127.0.0.1:9876"), None, None, Some("static")).expect("target");
        assert_eq!(target.api_key(), "static");
    }

    #[test]
    fn unreadable_key_file_never_falls_back_to_the_static_token() {
        let error = resolve_remote_target_from(
            Some("http://127.0.0.1:9876"),
            None,
            Some("/run/missing"),
            Some("static"),
            |_| Err(io::Error::new(io::ErrorKind::NotFound, "missing")),
        )
        .expect_err("error");
        assert!(matches!(error, RemoteConfigError::KeyFileUnreadable(_)));
    }

    #[test]
    fn challenge_scope_is_extracted() {
        assert_eq!(
            scope_from_challenge(
                "Bearer realm=\"iris\", error=\"insufficient_scope\", scope=\"iris.events.read\""
            ),
            Some("iris.events.read".to_owned())
        );
        assert_eq!(
            scope_from_description("required scope: iris.messages.send"),
            Some("iris.messages.send".to_owned())
        );
    }

    #[test]
    fn error_message_names_the_missing_scope_and_never_the_key() {
        let message = remote_http_error_message(
            403,
            Some("Forbidden"),
            Some(
                "Bearer realm=\"iris\", error=\"insufficient_scope\", scope=\"iris.messages.send\"",
            ),
            r#"{"error":"insufficient_scope","error_description":"required scope: iris.messages.send"}"#,
        );
        assert!(message.contains("403"));
        assert!(message.contains("insufficient_scope"));
        assert!(message.contains("iris.messages.send"));
        assert!(!message.contains("synthetic"));
    }
}
