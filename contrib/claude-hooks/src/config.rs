//! Runtime configuration for the packaged bridge executables.
//!
//! The bridge is configured entirely from the process environment so that no
//! credential, endpoint or identity literal is ever written into tracked
//! Claude Code hook settings. Configuration is content-free: nothing here reads
//! hook payload text, transcripts, tool payloads or working directories.

use std::{env, net::IpAddr, path::PathBuf, time::Duration};

use iris_providers::claude_hooks::HookSourceConfig;
use reqwest::Url;
use thiserror::Error;

/// The hook contract this bridge package implements.
pub const CONTRACT_VERSION: &str = "claude-hooks/v1";

/// Environment variable naming the bridge state root.
pub const STATE_DIR_ENV: &str = "IRIS_HOOK_STATE_DIR";

/// Environment variable naming the configured ingest source namespace.
pub const SOURCE_ENV: &str = "IRIS_HOOK_SOURCE";

/// Environment variable naming the stable installed-bridge identity.
pub const INSTALLATION_ID_ENV: &str = "IRIS_HOOK_INSTALLATION_ID";

/// Environment variable naming the installation-global source actor identity.
pub const ACTOR_ID_ENV: &str = "IRIS_HOOK_ACTOR_ID";

/// Environment variable enabling explicit operator consent for reply/alert text.
pub const CONTENT_OPT_IN_ENV: &str = "IRIS_HOOK_CONTENT_OPT_IN";

/// Environment variable carrying the explicit project label.
pub const PROJECT_LABEL_ENV: &str = "IRIS_HOOK_PROJECT_LABEL";

/// Environment variable declaring source-authoritative owner origination.
pub const OWNER_ORIGINATED_ENV: &str = "IRIS_HOOK_OWNER_ORIGINATED";

/// Environment variable carrying provenance for owner origination.
pub const OWNER_ORIGINATION_EVIDENCE_ENV: &str = "IRIS_HOOK_OWNER_ORIGINATION_EVIDENCE";

/// Environment variable naming the generic Iris ingest endpoint.
pub const INGEST_URL_ENV: &str = "IRIS_INGEST_URL";

/// Environment variable naming the environment variable that holds the bearer
/// credential. The credential value itself is never part of bridge config.
pub const INGEST_TOKEN_ENV_ENV: &str = "IRIS_INGEST_TOKEN_ENV";

/// Environment variable that names the Claude Code binary for version probing.
pub const CLAUDE_BIN_ENV: &str = "IRIS_CLAUDE_BIN";

/// Default environment variable that may hold the sender bearer credential.
pub const DEFAULT_TOKEN_ENV: &str = "IRIS_INGEST_TOKEN";

/// Default sender poll interval.
pub const DEFAULT_SEND_INTERVAL: Duration = Duration::from_secs(2);

/// A configuration failure. Diagnostics never include a credential or payload.
#[derive(Debug, Error)]
pub enum ConfigError {
    /// A required variable is absent or blank.
    #[error("required environment variable is missing or blank: {0}")]
    Missing(String),
    /// A variable has an unusable value.
    #[error("environment variable {name} is invalid: {reason}")]
    Invalid {
        /// Variable name.
        name: &'static str,
        /// Content-free reason.
        reason: &'static str,
    },
    /// The ingest endpoint is unusable.
    #[error("IRIS_INGEST_URL is invalid: {0}")]
    InvalidEndpoint(String),
}

/// Bridge identity and local state configuration used by `enqueue`.
#[derive(Debug, Clone)]
pub struct HookEnvConfig {
    /// Durable bridge state root (receipt records, spool and quarantine).
    pub state_root: PathBuf,
    /// Configured ingest source namespace.
    pub source: String,
    /// Stable installed-bridge identity.
    pub installation_id: String,
    /// Installation-global actor identity, when one exists.
    pub actor_id: Option<String>,
    /// Explicit operator consent for reply/alert text.
    pub content_opt_in: bool,
    /// Explicit configuration label.
    pub project_label: Option<String>,
    /// Explicit source-authoritative direction fact.
    pub owner_originated: bool,
    /// Source-authoritative provenance for `owner_originated`.
    pub owner_origination_evidence: Option<String>,
}

impl HookEnvConfig {
    /// Map the environment facts onto the pure mapper configuration.
    #[must_use]
    pub fn mapper_config(&self) -> HookSourceConfig {
        HookSourceConfig {
            source: self.source.clone(),
            installation_id: self.installation_id.clone(),
            actor_id: self.actor_id.clone(),
            content_opt_in: self.content_opt_in,
            project_label: self.project_label.clone(),
            owner_originated: self.owner_originated,
            owner_origination_evidence: self.owner_origination_evidence.clone(),
        }
    }
}

/// Sender configuration used by `send`.
#[derive(Debug, Clone)]
pub struct SendEnvConfig {
    /// Durable bridge state root holding the spool.
    pub state_root: PathBuf,
    /// Declared generic ingest endpoint.
    pub endpoint: Url,
    /// Name of the environment variable holding the bearer credential.
    pub token_env: String,
    /// Delay between delivery passes.
    pub interval: Duration,
}

/// Resolve the durable bridge state root.
///
/// Priority: `IRIS_HOOK_STATE_DIR`, then `$XDG_STATE_HOME/iris/claude-hooks`,
/// then `$HOME/.local/state/iris/claude-hooks`.
///
/// # Errors
/// Returns [`ConfigError::Missing`] when no home directory can be derived.
pub fn state_root() -> Result<PathBuf, ConfigError> {
    if let Some(value) = non_empty_env(STATE_DIR_ENV) {
        return Ok(PathBuf::from(value));
    }
    if let Some(value) = non_empty_env("XDG_STATE_HOME") {
        return Ok(PathBuf::from(value).join("iris").join("claude-hooks"));
    }
    if let Some(value) = non_empty_env("HOME") {
        return Ok(PathBuf::from(value)
            .join(".local")
            .join("state")
            .join("iris")
            .join("claude-hooks"));
    }
    Err(ConfigError::Missing(format!(
        "{STATE_DIR_ENV}, XDG_STATE_HOME or HOME"
    )))
}

/// Load the `enqueue` identity configuration from the environment.
///
/// # Errors
/// Returns [`ConfigError`] when a required value is missing or unusable.
pub fn load_hook_config() -> Result<HookEnvConfig, ConfigError> {
    let state_root = state_root()?;
    let source = required(SOURCE_ENV)?;
    let installation_id = required(INSTALLATION_ID_ENV)?;
    let actor_id = non_empty_env(ACTOR_ID_ENV);
    let content_opt_in = parse_bool(CONTENT_OPT_IN_ENV, false)?;
    let project_label = non_empty_env(PROJECT_LABEL_ENV);
    let owner_originated = parse_bool(OWNER_ORIGINATED_ENV, false)?;
    let owner_origination_evidence = non_empty_env(OWNER_ORIGINATION_EVIDENCE_ENV);
    if owner_originated && owner_origination_evidence.is_none() {
        return Err(ConfigError::Invalid {
            name: OWNER_ORIGINATED_ENV,
            reason: "explicit source-authoritative evidence is required",
        });
    }
    Ok(HookEnvConfig {
        state_root,
        source,
        installation_id,
        actor_id,
        content_opt_in,
        project_label,
        owner_originated,
        owner_origination_evidence,
    })
}

/// Load the `send` configuration from the environment.
///
/// # Errors
/// Returns [`ConfigError`] when the endpoint or token reference is missing or
/// unusable.
pub fn load_send_config(interval_override: Option<u64>) -> Result<SendEnvConfig, ConfigError> {
    let state_root = state_root()?;
    let mut endpoint = validate_ingest_url(&required(INGEST_URL_ENV)?)?;
    if endpoint.path() == "/" || endpoint.path().is_empty() {
        endpoint.set_path("/ingest");
    }
    let token_env =
        non_empty_env(INGEST_TOKEN_ENV_ENV).unwrap_or_else(|| DEFAULT_TOKEN_ENV.to_owned());
    if !valid_env_name(&token_env) {
        return Err(ConfigError::Invalid {
            name: INGEST_TOKEN_ENV_ENV,
            reason: "must name an environment variable",
        });
    }
    let interval = interval_override.map_or(DEFAULT_SEND_INTERVAL, Duration::from_secs);
    if interval.is_zero() {
        return Err(ConfigError::Invalid {
            name: "IRIS_HOOK_SEND_INTERVAL",
            reason: "must be at least one second",
        });
    }
    Ok(SendEnvConfig {
        state_root,
        endpoint,
        token_env,
        interval,
    })
}

/// Read the bearer credential from its configured environment variable.
///
/// The value is returned to the caller only and is never logged, persisted or
/// included in a diagnostic.
///
/// # Errors
/// Returns [`ConfigError::Missing`] when the referenced variable is unset or
/// blank.
pub fn resolve_token(token_env: &str) -> Result<String, ConfigError> {
    match env::var(token_env) {
        Ok(value) if !value.trim().is_empty() => Ok(value),
        _ => Err(ConfigError::Missing(token_env.to_owned())),
    }
}

/// Validate a configured generic ingest endpoint.
///
/// HTTPS is always accepted. Plain HTTP is accepted only for a loopback host,
/// the explicitly documented trusted local transport used by local acceptance.
/// Userinfo, query strings and fragments are refused so one configured URL
/// cannot smuggle per-event routing or credential material.
///
/// # Errors
/// Returns [`ConfigError::InvalidEndpoint`] for an unusable URL.
pub fn validate_ingest_url(raw: &str) -> Result<Url, ConfigError> {
    let url = Url::parse(raw).map_err(|error| {
        ConfigError::InvalidEndpoint(bounded_endpoint_error(&error.to_string()))
    })?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(ConfigError::InvalidEndpoint(
            "URL must not carry userinfo credentials".to_owned(),
        ));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(ConfigError::InvalidEndpoint(
            "URL must not carry a query string or fragment".to_owned(),
        ));
    }
    let Some(host) = url.host_str() else {
        return Err(ConfigError::InvalidEndpoint(
            "URL must name a host".to_owned(),
        ));
    };
    match url.scheme() {
        "https" => {}
        "http" if host_is_loopback(host) => {}
        "http" => {
            return Err(ConfigError::InvalidEndpoint(
                "plain HTTP is allowed only for a loopback host; use HTTPS for remote endpoints"
                    .to_owned(),
            ));
        }
        other => {
            return Err(ConfigError::InvalidEndpoint(format!(
                "unsupported URL scheme: {other}"
            )));
        }
    }
    Ok(url)
}

fn host_is_loopback(host: &str) -> bool {
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    bare.eq_ignore_ascii_case("localhost")
        || bare
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

fn bounded_endpoint_error(message: &str) -> String {
    message.chars().take(120).collect()
}

fn required(name: &'static str) -> Result<String, ConfigError> {
    non_empty_env(name).ok_or_else(|| ConfigError::Missing(name.to_owned()))
}

fn non_empty_env(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn parse_bool(name: &'static str, default: bool) -> Result<bool, ConfigError> {
    match env::var(name) {
        Err(env::VarError::NotPresent) => Ok(default),
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(ConfigError::Invalid {
                name,
                reason: "expected true or false",
            }),
        },
        Err(env::VarError::NotUnicode(_)) => Err(ConfigError::Invalid {
            name,
            reason: "value is not valid UTF-8",
        }),
    }
}

fn valid_env_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn https_endpoint_is_accepted() {
        let url = validate_ingest_url("https://iris.example.com/ingest").expect("valid");
        assert_eq!(url.path(), "/ingest");
    }

    #[test]
    fn loopback_http_is_accepted() {
        for candidate in [
            "http://127.0.0.1:9876/ingest",
            "http://localhost:9876/ingest",
            "http://[::1]:9876/ingest",
        ] {
            assert!(validate_ingest_url(candidate).is_ok(), "{candidate}");
        }
    }

    #[test]
    fn remote_plain_http_is_refused() {
        assert!(validate_ingest_url("http://iris.example.com/ingest").is_err());
    }

    #[test]
    fn userinfo_query_and_fragment_are_refused() {
        assert!(validate_ingest_url("https://user:secret@iris.example.com/ingest").is_err());
        assert!(validate_ingest_url("https://iris.example.com/ingest?token=x").is_err());
        assert!(validate_ingest_url("https://iris.example.com/ingest#fragment").is_err());
    }

    #[test]
    fn unsupported_scheme_is_refused() {
        assert!(validate_ingest_url("ftp://iris.example.com/ingest").is_err());
    }

    #[test]
    fn environment_names_are_validated() {
        assert!(valid_env_name("IRIS_INGEST_TOKEN"));
        assert!(!valid_env_name(""));
        assert!(!valid_env_name("1TOKEN"));
        assert!(!valid_env_name("TOKEN-NAME"));
    }
}
