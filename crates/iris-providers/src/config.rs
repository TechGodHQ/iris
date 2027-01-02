//! Provider configuration loading and registry construction.
//!
//! Iris reads TOML configuration and overlays environment configuration to
//! decide which built-in providers to enable. Secrets may be provided inline
//! for local development or by naming an environment variable. Env-backed
//! secrets keep credentials out of config files.

use std::{
    collections::BTreeMap,
    env, fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use iris_core::{
    AttachmentStore, AuditEntry, AuditEvent, AuditFilter, AuditLog, Contact, CredentialEntry,
    CredentialEpoch, CredentialPolicy, ForwardCursorKeys, IngestScope, IngestScopeRegistration,
    IngestScopeRegistry, Message, MessageProvider, MessageStream, OutboundMessage, PrincipalId,
    RealtimeStatus, RecordOutcome, Result as IrisResult, Thread, ThreadFilter,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::email::EmailProvider;
use crate::instagram::InstagramProvider;
use crate::mock::{MockProvider, MockSendMode};
use crate::sms::SmsProvider;
use crate::telegram::TelegramProvider;

/// Environment variable used to point Iris at a config file.
pub const CONFIG_PATH_ENV: &str = "IRIS_CONFIG";

/// Comma-separated provider ids enabled by environment configuration.
pub const ENABLED_PROVIDERS_ENV: &str = "IRIS_ENABLED_PROVIDERS";

/// Top-level Iris configuration.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
pub struct IrisConfig {
    /// Provider declarations keyed by provider id.
    #[serde(default)]
    pub providers: BTreeMap<String, ProviderConfig>,
    /// Source-authorized normalized batch ingestion configuration.
    #[serde(default)]
    pub ingest: IngestConfig,
    /// Deployment reader credentials for protected forward polling.
    #[serde(default)]
    pub trusted_context: TrustedContextConfig,
    /// Forward-poll cursor key configuration; absent makes polling unavailable.
    #[serde(default)]
    pub forward_cursor: Option<ForwardCursorConfig>,
}

/// Deployment reader-credential policy for protected forward polling.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
pub struct TrustedContextConfig {
    /// Admitted reader credentials.
    #[serde(default)]
    pub readers: Vec<ReaderCredentialConfig>,
}

/// One admitted reader credential.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReaderCredentialConfig {
    /// Presented credential; prefer `{ env = "NAME" }` over an inline literal.
    pub secret: SecretValue,
    /// Stable opaque principal subject this credential resolves to.
    pub principal_id: String,
    /// Opaque credential generation used only for revocation/supersession.
    pub credential_epoch: u64,
    /// Refuse the credential before this Unix time.
    #[serde(default)]
    pub not_before: Option<u64>,
    /// Refuse the credential at or after this Unix time.
    #[serde(default)]
    pub not_after: Option<u64>,
}

/// Forward-poll cursor key configuration.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ForwardCursorConfig {
    /// Current 256-bit issuing key identifier.
    pub current_key_id: String,
    /// Current 256-bit issuing key as 64 hex characters.
    pub current_key_hex: SecretValue,
    /// Prior verification keys accepted only for decoding during rotation.
    #[serde(default)]
    pub verification_keys: BTreeMap<String, SecretValue>,
}

/// Configuration for normalized batch ingestion.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct IngestConfig {
    /// Sources permitted to submit normalized batches.
    #[serde(default = "default_ingest_sources")]
    pub sources: Vec<String>,
    /// Per-source bearer secrets.
    #[serde(default)]
    pub secrets: BTreeMap<String, SecretValue>,
    /// Declared source-installation scopes and their trusted registrations.
    #[serde(default)]
    pub scopes: Vec<IngestScopeConfig>,
    /// Explicit legacy source-to-installation mapping used only to migrate
    /// pre-v1 `LocalFs` state.
    #[serde(default)]
    pub legacy: Vec<LegacyIngestMapping>,
}

/// One configured ingest scope.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct IngestScopeConfig {
    /// Source namespace.
    pub source: String,
    /// Stable source-installation identifier.
    pub installation_id: String,
    /// Opaque, operator-generated binding for this logical installation.
    pub registration_id: String,
}

/// One explicit legacy source-to-installation migration mapping.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LegacyIngestMapping {
    /// Pre-v1 source namespace present in durable state.
    pub source: String,
    /// Declared installation identity that source migrates to.
    pub installation_id: String,
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            sources: default_ingest_sources(),
            secrets: BTreeMap::new(),
            scopes: Vec::new(),
            legacy: Vec::new(),
        }
    }
}

fn default_ingest_sources() -> Vec<String> {
    vec!["herdr".to_owned()]
}

/// Configuration for one provider.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct ProviderConfig {
    /// Whether the provider should be registered.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Provider credentials and options.
    #[serde(default)]
    pub credentials: BTreeMap<String, SecretValue>,
    /// Named instances of this provider type. The enclosing declaration is the
    /// backwards-compatible default instance (for example `[providers.email]`).
    #[serde(default)]
    pub instances: BTreeMap<String, Self>,
}

impl Default for ProviderConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            credentials: BTreeMap::new(),
            instances: BTreeMap::new(),
        }
    }
}

/// Secret or option value loaded from config.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum SecretValue {
    /// Inline literal value.
    Inline(String),
    /// Value loaded from an environment variable.
    FromEnv { env: String },
}

/// A provider entry with credentials resolved from the environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedProviderConfig {
    /// Stable configured instance id (`email` or `email.ops-codefold`).
    pub id: String,
    /// Static provider type used for construction (`email`, never inferred from `id`).
    pub provider_type: String,
    /// Resolved credentials and options.
    pub credentials: BTreeMap<String, String>,
}

const fn default_enabled() -> bool {
    true
}

/// Load config from the default Iris config path.
///
/// If `IRIS_CONFIG` is set, that path is required. Otherwise Iris tries
/// `./iris.toml` and then `$HOME/.config/iris/config.toml`; if neither exists,
/// an empty config is returned.
pub fn load_default_config() -> anyhow::Result<IrisConfig> {
    let mut config = if let Ok(path) = env::var(CONFIG_PATH_ENV) {
        let path = PathBuf::from(path);
        if path.exists() {
            IrisConfig::from_path(path)?
        } else {
            IrisConfig::default()
        }
    } else {
        default_config_paths()
            .into_iter()
            .find(|path| path.exists())
            .map(IrisConfig::from_path)
            .transpose()?
            .unwrap_or_default()
    };
    config.apply_env_overrides()?;
    Ok(config)
}

/// Default config file candidates when `IRIS_CONFIG` is not set.
pub fn default_config_paths() -> Vec<PathBuf> {
    let mut paths = vec![PathBuf::from("iris.toml")];
    if let Some(home) = env::var_os("HOME") {
        paths.push(PathBuf::from(home).join(".config/iris/config.toml"));
    }
    paths
}

impl IrisConfig {
    /// Parse Iris config from TOML text.
    pub fn from_toml(input: &str) -> anyhow::Result<Self> {
        let config: Self = toml::from_str(input)?;
        config.validate_provider_identifiers()?;
        Ok(config)
    }

    /// Load Iris config from a TOML file.
    pub fn from_path(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let input = fs::read_to_string(path)?;
        Self::from_toml(&input)
    }

    /// Apply native Iris environment configuration over this file/default config.
    pub fn apply_env_overrides(&mut self) -> anyhow::Result<()> {
        if let Ok(providers) = env::var(ENABLED_PROVIDERS_ENV) {
            let ids: Vec<_> = providers
                .split(',')
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .collect();
            if ids.is_empty() {
                anyhow::bail!("{ENABLED_PROVIDERS_ENV} must contain at least one provider id");
            }
            for provider in self.providers.values_mut() {
                provider.enabled = false;
                for instance in provider.instances.values_mut() {
                    instance.enabled = false;
                }
            }
            for id in ids {
                let (provider_type, instance) = id.split_once('.').unwrap_or((id, ""));
                if provider_type.is_empty() || !valid_identifier(provider_type) {
                    anyhow::bail!("invalid provider id `{id}` in {ENABLED_PROVIDERS_ENV}");
                }
                let provider = self
                    .providers
                    .entry(provider_type.to_owned())
                    .or_insert_with(|| ProviderConfig {
                        enabled: false,
                        ..ProviderConfig::default()
                    });
                if instance.is_empty() {
                    provider.enabled = true;
                } else {
                    if !valid_identifier(instance) {
                        anyhow::bail!(
                            "invalid provider instance `{id}` in {ENABLED_PROVIDERS_ENV}"
                        );
                    }
                    provider
                        .instances
                        .entry(instance.to_owned())
                        .or_default()
                        .enabled = true;
                }
            }
        }
        self.validate_provider_identifiers()?;
        for (provider_type, config) in &mut self.providers {
            apply_provider_env(config, provider_type, None);
            for (instance, instance_config) in &mut config.instances {
                apply_provider_env(instance_config, provider_type, Some(instance));
            }
        }
        Ok(())
    }

    fn validate_provider_identifiers(&self) -> anyhow::Result<()> {
        for (provider_type, config) in &self.providers {
            if provider_type.contains('.') || !valid_identifier(provider_type) {
                anyhow::bail!(
                    "invalid provider type `{provider_type}`; use a lowercase identifier without dots"
                );
            }
            for instance in config.instances.keys() {
                if !valid_identifier(instance) {
                    anyhow::bail!(
                        "invalid provider instance `{provider_type}.{instance}`; use lowercase letters, digits, and hyphens"
                    );
                }
            }
        }
        Ok(())
    }

    /// Every enabled configured provider-instance id, without resolving any
    /// credential.
    ///
    /// This applies exactly the enablement rule [`Self::resolved_enabled_providers`]
    /// applies — a default declaration exists only when it has no named instances
    /// or carries its own credentials — and returns exactly the identifiers that
    /// resolution would produce, but never reads an environment variable. It
    /// exists so an operator command that only validates a name (for example
    /// minting a scoped token for one configured mailbox) cannot fail on an
    /// unrelated provider's missing credential value.
    pub fn enabled_provider_instance_ids(&self) -> anyhow::Result<Vec<String>> {
        self.validate_provider_identifiers()?;
        let mut ids = Vec::new();
        for (provider_type, provider) in &self.providers {
            if provider.enabled
                && (provider.instances.is_empty() || !provider.credentials.is_empty())
            {
                ids.push(provider_type.clone());
            }
            for (instance, instance_config) in &provider.instances {
                if instance_config.enabled {
                    ids.push(format!("{provider_type}.{instance}"));
                }
            }
        }
        Ok(ids)
    }

    /// Resolve enabled provider entries and their env-backed secrets.
    pub fn resolved_enabled_providers(&self) -> anyhow::Result<Vec<ResolvedProviderConfig>> {
        self.validate_provider_identifiers()?;
        let mut resolved = Vec::new();
        for (provider_type, provider) in &self.providers {
            // A TOML parent table is synthesized when only named children are
            // declared. Do not turn that structural parent into a credentialless
            // default provider; an explicit/default-only declaration has no
            // instances and remains enabled as before.
            if provider.enabled
                && (provider.instances.is_empty() || !provider.credentials.is_empty())
            {
                resolved.push(resolve_provider(provider_type, provider_type, provider)?);
            }
            for (instance, instance_config) in &provider.instances {
                if instance_config.enabled {
                    resolved.push(resolve_provider(
                        &format!("{provider_type}.{instance}"),
                        provider_type,
                        instance_config,
                    )?);
                }
            }
        }
        Ok(resolved)
    }

    /// Resolve configured batch-ingest secrets. Missing environment-backed
    /// values remain absent so transports can report an unavailable service.
    pub fn resolved_ingest_secrets(&self) -> BTreeMap<String, String> {
        self.ingest
            .secrets
            .iter()
            .filter_map(|(source, secret)| {
                secret.resolve().ok().map(|value| (source.clone(), value))
            })
            .filter(|(_, secret)| !secret.trim().is_empty())
            .collect()
    }

    /// Resolve the deployment reader-credential policy.
    ///
    /// A missing environment-backed secret is a startup error: a credential that
    /// cannot be resolved must never become a silently absent grant.
    pub fn resolved_credential_policy(&self) -> anyhow::Result<CredentialPolicy> {
        let mut entries = Vec::with_capacity(self.trusted_context.readers.len());
        for reader in &self.trusted_context.readers {
            let secret = reader.secret.resolve()?;
            if secret.trim().is_empty() {
                anyhow::bail!("trusted_context.readers secret must not be empty");
            }
            let principal = PrincipalId::new(reader.principal_id.clone())
                .map_err(|error| anyhow::anyhow!("invalid reader principal_id: {error}"))?;
            let mut entry = CredentialEntry::reader(
                secret,
                principal,
                CredentialEpoch::new(reader.credential_epoch),
            );
            if let Some(not_before) = reader.not_before {
                entry = entry.with_not_before(not_before);
            }
            if let Some(not_after) = reader.not_after {
                entry = entry.with_not_after(not_after);
            }
            entries.push(entry);
        }
        Ok(CredentialPolicy::new(entries))
    }

    /// Resolve the forward-poll cursor key configuration, if present.
    pub fn resolved_forward_cursor_keys(&self) -> anyhow::Result<Option<ForwardCursorKeys>> {
        let Some(config) = &self.forward_cursor else {
            return Ok(None);
        };
        let current = decode_cursor_key(&config.current_key_hex.resolve()?)?;
        let mut keys = ForwardCursorKeys::new(config.current_key_id.clone(), current)
            .map_err(|error| anyhow::anyhow!("invalid forward cursor current key: {error}"))?;
        for (key_id, value) in &config.verification_keys {
            let key = decode_cursor_key(&value.resolve()?)?;
            keys = keys
                .with_verification_key(key_id.clone(), key)
                .map_err(|error| {
                    anyhow::anyhow!("invalid forward cursor verification key: {error}")
                })?;
        }
        Ok(Some(keys))
    }

    /// Derive one configuration-lifetime incarnation per enabled instance.
    ///
    /// The value is deterministic over the instance identity, static provider
    /// type and complete resolved credential map, so a configuration change
    /// produces a new incarnation without a separate mutable registry.
    pub fn resolved_instance_incarnations(&self) -> anyhow::Result<BTreeMap<String, u64>> {
        let mut incarnations = BTreeMap::new();
        for provider in self.resolved_enabled_providers()? {
            let mut hasher = Sha256::new();
            hasher.update(provider.id.as_bytes());
            hasher.update([0_u8]);
            hasher.update(provider.provider_type.as_bytes());
            for (name, value) in &provider.credentials {
                hasher.update([0_u8]);
                hasher.update(name.as_bytes());
                hasher.update([0_u8]);
                hasher.update(value.as_bytes());
            }
            let digest = hasher.finalize();
            let mut bytes = [0_u8; 8];
            bytes.copy_from_slice(&digest[..8]);
            let incarnation = u64::from_be_bytes(bytes).max(1);
            incarnations.insert(provider.id, incarnation);
        }
        Ok(incarnations)
    }

    /// Resolve and validate the installation-scope registry.
    ///
    /// The registry never infers an installation ID and never loads state; it
    /// only validates the operator-declared scopes, their trusted registration
    /// bindings, and the explicit legacy migration mapping.
    ///
    /// # Errors
    /// Returns an error for blank identifiers, duplicate scopes, one
    /// registration ID shared by different scopes, an ambiguous legacy source
    /// target, or a legacy mapping to an undeclared scope.
    pub fn resolved_ingest_scopes(&self) -> anyhow::Result<IngestScopeRegistry> {
        let registrations = self
            .ingest
            .scopes
            .iter()
            .map(|entry| {
                Ok(IngestScopeRegistration {
                    scope: IngestScope::new(entry.source.clone(), entry.installation_id.clone())?,
                    registration_id: entry.registration_id.clone(),
                })
            })
            .collect::<Result<Vec<_>, iris_core::IrisError>>()?;
        let legacy = self
            .ingest
            .legacy
            .iter()
            .map(|entry| {
                Ok((
                    entry.source.clone(),
                    IngestScope::new(entry.source.clone(), entry.installation_id.clone())?,
                ))
            })
            .collect::<Result<Vec<_>, iris_core::IrisError>>()?;
        Ok(IngestScopeRegistry::new(registrations, legacy)?)
    }
}

const fn provider_env_fields() -> &'static [(&'static str, &'static [(&'static str, &'static str)])]
{
    &[
        ("mock", &[("mode", "IRIS_MOCK_MODE")]),
        ("telegram", &[("bot_token", "IRIS_TELEGRAM_BOT_TOKEN")]),
        (
            "email",
            &[
                ("imap_host", "IRIS_EMAIL_IMAP_HOST"),
                ("imap_port", "IRIS_EMAIL_IMAP_PORT"),
                ("smtp_host", "IRIS_EMAIL_SMTP_HOST"),
                ("smtp_port", "IRIS_EMAIL_SMTP_PORT"),
                ("username", "IRIS_EMAIL_USERNAME"),
                ("password", "IRIS_EMAIL_PASSWORD"),
                ("mailbox", "IRIS_EMAIL_MAILBOX"),
                ("from", "IRIS_EMAIL_FROM"),
                ("page_size", "IRIS_EMAIL_PAGE_SIZE"),
                ("max_messages", "IRIS_EMAIL_MAX_MESSAGES"),
            ],
        ),
        (
            "sms",
            &[
                ("ssh_host", "IRIS_SMS_SSH_HOST"),
                ("ssh_command", "IRIS_SMS_SSH_COMMAND"),
                ("self_number", "IRIS_SMS_SELF_NUMBER"),
            ],
        ),
        (
            "instagram",
            &[
                ("access_token", "IRIS_INSTAGRAM_ACCESS_TOKEN"),
                ("ig_user_id", "IRIS_INSTAGRAM_IG_USER_ID"),
                ("base_url", "IRIS_INSTAGRAM_BASE_URL"),
            ],
        ),
    ]
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn resolve_provider(
    id: &str,
    provider_type: &str,
    provider: &ProviderConfig,
) -> anyhow::Result<ResolvedProviderConfig> {
    let credentials = provider
        .credentials
        .iter()
        .map(|(key, value)| value.resolve().map(|resolved| (key.clone(), resolved)))
        .collect::<anyhow::Result<BTreeMap<_, _>>>()?;
    Ok(ResolvedProviderConfig {
        id: id.to_owned(),
        provider_type: provider_type.to_owned(),
        credentials,
    })
}

const LEGACY_TELEGRAM_BOT_TOKEN_ENV: &str = "TELEGRAM_BOT_TOKEN";
const CANONICAL_TELEGRAM_BOT_TOKEN_ENV: &str = "IRIS_TELEGRAM_BOT_TOKEN";

fn apply_provider_env(config: &mut ProviderConfig, provider_type: &str, instance: Option<&str>) {
    let fields: &[(&str, &str)] = provider_env_fields()
        .iter()
        .find(|(name, _)| *name == provider_type)
        .map_or(&[], |(_, fields)| *fields);
    for (field, default_variable) in fields {
        let variable = instance.map_or_else(
            || (*default_variable).to_owned(),
            |instance| {
                format!(
                    "IRIS_{}__{}__{}",
                    provider_type.to_ascii_uppercase(),
                    instance.replace('-', "_").to_ascii_uppercase(),
                    field.to_ascii_uppercase(),
                )
            },
        );
        if env::var_os(&variable).is_some() {
            config
                .credentials
                .insert((*field).to_owned(), SecretValue::FromEnv { env: variable });
        }
    }

    // v0.1.0 documented this unprefixed variable. Retain it only for the
    // default Telegram instance so existing deployments can upgrade in place.
    if provider_type == "telegram"
        && instance.is_none()
        && env::var_os(CANONICAL_TELEGRAM_BOT_TOKEN_ENV).is_none()
        && env::var_os(LEGACY_TELEGRAM_BOT_TOKEN_ENV).is_some()
    {
        tracing::warn!(
            legacy_env = LEGACY_TELEGRAM_BOT_TOKEN_ENV,
            canonical_env = CANONICAL_TELEGRAM_BOT_TOKEN_ENV,
            "deprecated Telegram credential environment variable selected; the canonical variable takes precedence when both are set"
        );
        config.credentials.insert(
            "bot_token".to_owned(),
            SecretValue::FromEnv {
                env: LEGACY_TELEGRAM_BOT_TOKEN_ENV.to_owned(),
            },
        );
    }
}

impl SecretValue {
    /// Resolve a secret value, reading from the environment when requested.
    pub fn resolve(&self) -> anyhow::Result<String> {
        match self {
            Self::Inline(value) => Ok(value.clone()),
            Self::FromEnv { env: name } => env::var(name).map_err(|error| {
                anyhow::anyhow!("failed to read environment variable {name}: {error}")
            }),
        }
    }
}

/// Decode exactly 32 bytes from 64 hex characters (case-insensitive).
fn decode_cursor_key(value: &str) -> anyhow::Result<[u8; 32]> {
    let value = value.trim();
    if value.len() != 64 {
        anyhow::bail!("cursor key must be exactly 64 hex characters (256 bits)");
    }
    let mut key = [0_u8; 32];
    let (chunks, _remainder) = value.as_bytes().as_chunks::<2>();
    for (index, chunk) in chunks.iter().enumerate() {
        let high = hex_nibble(chunk[0])?;
        let low = hex_nibble(chunk[1])?;
        key[index] = (high << 4) | low;
    }
    Ok(key)
}

fn hex_nibble(byte: u8) -> anyhow::Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(anyhow::anyhow!("cursor key contains a non-hex character")),
    }
}

/// Build providers from the default config path.
pub fn providers_from_default_config(
    attachments: &Arc<dyn AttachmentStore>,
    audit: &Arc<dyn AuditLog>,
) -> anyhow::Result<Vec<Arc<dyn MessageProvider>>> {
    let has_config_file = env::var(CONFIG_PATH_ENV)
        .ok()
        .map(PathBuf::from)
        .is_some_and(|path| path.exists())
        || default_config_paths().into_iter().any(|path| path.exists());
    let config = load_default_config()?;
    if config.providers.is_empty() && !has_config_file {
        Ok(vec![Arc::new(MockProvider::with_audit(audit.clone()))])
    } else {
        providers_from_config(&config, attachments, audit)
    }
}

/// Build providers from a loaded config.
///
/// Only enabled known provider declarations are registered. An empty explicit
/// config returns an empty provider list; development fallback providers are
/// added only by [`providers_from_default_config`] when no config file exists.
pub fn providers_from_config(
    config: &IrisConfig,
    attachments: &Arc<dyn AttachmentStore>,
    audit: &Arc<dyn AuditLog>,
) -> anyhow::Result<Vec<Arc<dyn MessageProvider>>> {
    config
        .resolved_enabled_providers()?
        .into_iter()
        .map(|provider| build_provider(&provider, attachments, audit))
        .collect()
}

fn build_provider(
    provider: &ResolvedProviderConfig,
    attachments: &Arc<dyn AttachmentStore>,
    audit: &Arc<dyn AuditLog>,
) -> anyhow::Result<Arc<dyn MessageProvider>> {
    let audit: Arc<dyn AuditLog> = Arc::new(InstanceAuditLog {
        provider_id: provider.id.clone(),
        inner: audit.clone(),
    });
    let built: Arc<dyn MessageProvider> = match provider.provider_type.as_str() {
        "mock" => {
            let mut mock = MockProvider::with_audit(audit.clone());
            if let Some(fixture) = provider.credentials.get("fixture") {
                let source = provider
                    .credentials
                    .get("source")
                    .map_or("mock", String::as_str);
                mock = if fixture == "shared-thread-v1" {
                    mock.with_shared_thread_fixture(&provider.id, source)
                } else {
                    mock.with_fixture(&provider.id, source)
                };
            }
            // Deterministic synthetic send fixtures for the generated-surface
            // acceptance path. They only script this development mock; no real
            // provider reads them and the default remains `Accepted`.
            if let Some(mode) = provider.credentials.get("mode") {
                mock = mock.with_send_mode(match mode.as_str() {
                    "accepted" => MockSendMode::Accepted,
                    "ambiguous" => MockSendMode::Ambiguous,
                    "accepted-prefix-then-rejected" => MockSendMode::AcceptedPrefixThenRejected,
                    "accepted-prefix-then-ambiguous" => MockSendMode::AcceptedPrefixThenAmbiguous,
                    other => anyhow::bail!(
                        "mock provider '{}' declares unsupported send mode {other:?}",
                        provider.id
                    ),
                });
            }
            if let Some(occurrence) = provider.credentials.get("occurrence_id") {
                mock = mock.with_occurrence_id(occurrence);
            }
            if let Some(timestamp) = provider.credentials.get("timestamp") {
                let parsed = chrono::DateTime::parse_from_rfc3339(timestamp).map_err(|error| {
                    anyhow::anyhow!(
                        "mock provider '{}' declares an invalid send timestamp {timestamp:?}: {error}",
                        provider.id
                    )
                })?;
                mock = mock.with_send_timestamp(parsed.with_timezone(&chrono::Utc));
            }
            Arc::new(mock)
        }
        "telegram" => Arc::new(
            TelegramProvider::from_credentials(&provider.credentials, attachments.clone())?
                .with_audit(audit.clone()),
        ),
        "email" => Arc::new(
            EmailProvider::from_credentials(&provider.credentials, attachments.clone())?
                .with_audit(audit.clone()),
        ),
        "sms" => Arc::new(
            SmsProvider::from_credentials(&provider.credentials)?.with_audit(audit.clone()),
        ),
        "instagram" => Arc::new(
            InstagramProvider::from_credentials(&provider.credentials)?.with_audit(audit.clone()),
        ),
        other => anyhow::bail!("provider is configured but not available in this build: {other}"),
    };
    Ok(Arc::new(InstanceProvider {
        id: provider.id.clone(),
        inner: built,
    }))
}

/// Scopes provider-originated audit entries and idempotency keys to a configured
/// instance, so same-type providers do not share provenance.
#[derive(Debug)]
struct InstanceAuditLog {
    provider_id: String,
    inner: Arc<dyn AuditLog>,
}

#[async_trait]
impl AuditLog for InstanceAuditLog {
    async fn record(&self, mut event: AuditEvent) -> IrisResult<AuditEntry> {
        event.provider.clone_from(&self.provider_id);
        self.inner.record(event).await
    }

    async fn query(&self, filter: &AuditFilter) -> IrisResult<Vec<AuditEntry>> {
        self.inner.query(filter).await
    }

    async fn verify_chain(&self) -> IrisResult<bool> {
        self.inner.verify_chain().await
    }

    async fn record_once(
        &self,
        _provider: &str,
        source_id: &str,
        mut event: AuditEvent,
    ) -> IrisResult<RecordOutcome> {
        event.provider.clone_from(&self.provider_id);
        self.inner
            .record_once(&self.provider_id, source_id, event)
            .await
    }
}

/// Makes a concrete provider addressable by its configured instance id while
/// retaining its provider-type metadata and implementation.
struct InstanceProvider {
    id: String,
    inner: Arc<dyn MessageProvider>,
}

#[async_trait]
impl MessageProvider for InstanceProvider {
    fn metadata(&self) -> &iris_core::ProviderMetadata {
        self.inner.metadata()
    }

    fn id(&self) -> &str {
        &self.id
    }

    fn forward_polling(&self) -> Option<&dyn iris_core::ForwardPolling> {
        self.inner
            .forward_polling()
            .map(|_| self as &dyn iris_core::ForwardPolling)
    }

    async fn acquisition_threads(&self) -> IrisResult<Vec<Thread>> {
        let mut threads = self.inner.acquisition_threads().await?;
        for thread in &mut threads {
            thread.provider_instance = Some(self.id.clone());
            for contact in &mut thread.participants {
                contact.provider_instance = Some(self.id.clone());
            }
        }
        Ok(threads)
    }

    async fn list_threads(
        &self,
        limit: Option<u32>,
        filter: &ThreadFilter,
    ) -> IrisResult<Vec<Thread>> {
        let mut threads = self.inner.list_threads(limit, filter).await?;
        for thread in &mut threads {
            thread.provider_instance = Some(self.id.clone());
            for contact in &mut thread.participants {
                contact.provider_instance = Some(self.id.clone());
            }
        }
        Ok(threads)
    }

    async fn list_messages(
        &self,
        thread_id: &str,
        before: Option<DateTime<Utc>>,
        limit: Option<u32>,
    ) -> IrisResult<Vec<Message>> {
        self.inner.list_messages(thread_id, before, limit).await
    }

    async fn list_contacts(&self, limit: Option<u32>) -> IrisResult<Vec<Contact>> {
        let mut contacts = self.inner.list_contacts(limit).await?;
        for contact in &mut contacts {
            contact.provider_instance = Some(self.id.clone());
        }
        Ok(contacts)
    }

    async fn send_message(
        &self,
        thread_id: &str,
        message: &OutboundMessage,
    ) -> IrisResult<Message> {
        self.inner.send_message(thread_id, message).await
    }

    async fn send_message_outcome(
        &self,
        thread_id: &str,
        message: &OutboundMessage,
    ) -> iris_core::SendMessageOutcome {
        self.inner.send_message_outcome(thread_id, message).await
    }

    async fn subscribe_realtime(&self) -> IrisResult<MessageStream> {
        self.inner.subscribe_realtime().await
    }

    fn realtime_status(&self) -> RealtimeStatus {
        self.inner.realtime_status()
    }

    async fn shutdown_realtime(&self) -> IrisResult<()> {
        self.inner.shutdown_realtime().await
    }
}

/// Decorate forward-poll thread snapshots with the configured instance
/// identity, exactly as `list_threads` does, so a consumer polling an exact
/// instance can tell which instance produced the snapshot.
#[async_trait]
impl iris_core::ForwardPolling for InstanceProvider {
    async fn poll_messages(
        &self,
        thread_id: &str,
        since: Option<&str>,
        limit: u32,
    ) -> IrisResult<iris_core::ForwardPollPage<iris_core::Message>> {
        let polling = self.inner.forward_polling().ok_or_else(|| {
            iris_core::IrisError::ForwardPollUnsupported {
                provider: self.id.clone(),
            }
        })?;
        polling.poll_messages(thread_id, since, limit).await
    }

    async fn poll_threads(
        &self,
        since: Option<&str>,
        limit: u32,
    ) -> IrisResult<iris_core::ForwardPollPage<Thread>> {
        let polling = self.inner.forward_polling().ok_or_else(|| {
            iris_core::IrisError::ForwardPollUnsupported {
                provider: self.id.clone(),
            }
        })?;
        let mut page = polling.poll_threads(since, limit).await?;
        for thread in &mut page.items {
            thread.provider_instance = Some(self.id.clone());
            for contact in &mut thread.participants {
                contact.provider_instance = Some(self.id.clone());
            }
        }
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, OnceLock};

    use super::*;
    use async_trait::async_trait;
    use iris_core::{AttachmentContent, AttachmentRef, IrisError};

    fn env_lock() -> &'static Mutex<()> {
        static ENV_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        ENV_LOCK.get_or_init(|| Mutex::new(()))
    }

    /// No-op attachment store for config tests — these tests only verify
    /// provider construction, not attachment persistence.
    #[derive(Debug)]
    struct NullStore;

    #[async_trait]
    impl AttachmentStore for NullStore {
        async fn store(&self, _content: AttachmentContent) -> iris_core::Result<AttachmentRef> {
            unreachable!("config tests never store attachments")
        }
        async fn get(&self, _id: &uuid::Uuid) -> iris_core::Result<AttachmentContent> {
            Err(IrisError::NotFound("null store".into()))
        }
        async fn delete(&self, _id: &uuid::Uuid) -> iris_core::Result<()> {
            Ok(())
        }
    }

    fn test_store() -> Arc<dyn AttachmentStore> {
        Arc::new(NullStore)
    }

    #[derive(Debug)]
    struct NullAudit;

    #[async_trait]
    impl AuditLog for NullAudit {
        async fn record(
            &self,
            event: iris_core::AuditEvent,
        ) -> iris_core::Result<iris_core::AuditEntry> {
            Ok(iris_core::AuditEntry {
                id: uuid::Uuid::nil(),
                event,
                prev_hash: None,
                self_hash: "test".into(),
            })
        }
        async fn record_once(
            &self,
            _provider: &str,
            _source_id: &str,
            _event: iris_core::AuditEvent,
        ) -> iris_core::Result<iris_core::RecordOutcome> {
            unreachable!("config tests never record audit events")
        }
        async fn query(
            &self,
            _filter: &iris_core::AuditFilter,
        ) -> iris_core::Result<Vec<iris_core::AuditEntry>> {
            Ok(Vec::new())
        }
        async fn verify_chain(&self) -> iris_core::Result<bool> {
            Ok(true)
        }
    }

    fn test_audit() -> Arc<dyn AuditLog> {
        Arc::new(NullAudit)
    }

    #[test]
    fn parses_enabled_provider_with_env_secret() {
        let config = IrisConfig::from_toml(
            r#"
[providers.mock]
enabled = true

[providers.mock.credentials]
token = { env = "IRIS_TEST_TOKEN" }
mode = "development"
"#,
        )
        .expect("valid config");

        assert!(config.providers["mock"].enabled);
        assert_eq!(
            config.providers["mock"].credentials["token"],
            SecretValue::FromEnv {
                env: "IRIS_TEST_TOKEN".into()
            }
        );
    }

    #[test]
    fn disabled_providers_are_not_registered() {
        let config = IrisConfig::from_toml(
            r"
[providers.mock]
enabled = false
",
        )
        .expect("valid config");

        let providers =
            providers_from_config(&config, &test_store(), &test_audit()).expect("registry builds");
        assert!(providers.is_empty());
    }

    #[test]
    fn empty_explicit_config_registers_no_providers() {
        let providers = providers_from_config(&IrisConfig::default(), &test_store(), &test_audit())
            .expect("registry builds");
        assert!(providers.is_empty());
    }

    #[test]
    fn ingest_configuration_defaults_and_resolves_per_source_secrets() {
        let config = IrisConfig::from_toml(
            r#"
[ingest]
sources = ["alpha", "beta"]

[ingest.secrets]
alpha = "alpha-secret"
beta = "beta-secret"
"#,
        )
        .expect("valid config");
        assert_eq!(config.ingest.sources, ["alpha", "beta"]);
        assert_eq!(config.resolved_ingest_secrets().len(), 2);
        assert_eq!(IrisConfig::default().ingest.sources, ["herdr"]);
        assert_eq!(
            IrisConfig::default().ingest.scopes,
            [] as [IngestScopeConfig; 0]
        );
        assert!(
            IrisConfig::default()
                .resolved_ingest_scopes()
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn ingest_scopes_resolve_with_an_explicit_legacy_mapping() {
        let config = IrisConfig::from_toml(
            r#"
[[ingest.scopes]]
source = "herdr"
installation_id = "install-a"
registration_id = "reg-a"

[[ingest.scopes]]
source = "herdr"
installation_id = "install-b"
registration_id = "reg-b"

[[ingest.legacy]]
source = "herdr"
installation_id = "install-a"
"#,
        )
        .expect("valid config");
        let registry = config.resolved_ingest_scopes().expect("valid registry");
        assert_eq!(registry.len(), 2);
        let scope = iris_core::IngestScope::new("herdr", "install-a").expect("valid test scope");
        assert_eq!(registry.registration_id(&scope), Some("reg-a"));
        assert_eq!(
            registry
                .legacy_scope("herdr")
                .map(|scope| scope.installation_id.as_str()),
            Some("install-a")
        );
    }

    #[test]
    fn ingest_scopes_reject_duplicate_declarations_and_ambiguous_legacy_targets() {
        let duplicate = IrisConfig::from_toml(
            r#"
[[ingest.scopes]]
source = "herdr"
installation_id = "install-a"
registration_id = "reg-a"

[[ingest.scopes]]
source = "herdr"
installation_id = "install-a"
registration_id = "reg-b"
"#,
        )
        .expect("TOML parses");
        assert!(duplicate.resolved_ingest_scopes().is_err());

        let ambiguous = IrisConfig::from_toml(
            r#"
[[ingest.scopes]]
source = "herdr"
installation_id = "install-a"
registration_id = "reg-a"

[[ingest.scopes]]
source = "herdr"
installation_id = "install-b"
registration_id = "reg-b"

[[ingest.legacy]]
source = "herdr"
installation_id = "install-a"

[[ingest.legacy]]
source = "herdr"
installation_id = "install-b"
"#,
        )
        .expect("TOML parses");
        let error = ambiguous
            .resolved_ingest_scopes()
            .expect_err("ambiguous mapping must fail");
        assert!(error.to_string().contains("ambiguous"));

        let undeclared = IrisConfig::from_toml(
            r#"
[[ingest.scopes]]
source = "herdr"
installation_id = "install-a"
registration_id = "reg-a"

[[ingest.legacy]]
source = "other"
installation_id = "install-a"
"#,
        )
        .expect("TOML parses");
        assert!(undeclared.resolved_ingest_scopes().is_err());
    }

    #[test]
    fn env_backed_secret_reports_missing_variable() {
        let error = SecretValue::FromEnv {
            env: "IRIS_TEST_SECRET_DOES_NOT_EXIST".into(),
        }
        .resolve()
        .expect_err("missing env value should fail");

        assert!(
            error
                .to_string()
                .contains("IRIS_TEST_SECRET_DOES_NOT_EXIST")
        );
    }

    #[test]
    fn builds_telegram_provider_from_bot_token() {
        let config = IrisConfig::from_toml(
            r#"
[providers.telegram]
enabled = true

[providers.telegram.credentials]
bot_token = "123:abc"
"#,
        )
        .expect("valid config");

        let providers =
            providers_from_config(&config, &test_store(), &test_audit()).expect("registry builds");
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id(), "telegram");
    }

    #[test]
    fn legacy_telegram_token_env_builds_default_provider() {
        let _guard = env_lock().lock().expect("environment lock");
        temp_env::with_vars(
            [
                (ENABLED_PROVIDERS_ENV, Some("telegram")),
                (LEGACY_TELEGRAM_BOT_TOKEN_ENV, Some("legacy-token")),
                (CANONICAL_TELEGRAM_BOT_TOKEN_ENV, None),
            ],
            || {
                let mut config = IrisConfig::default();
                config.apply_env_overrides().expect("env applies");
                let resolved = config
                    .resolved_enabled_providers()
                    .expect("provider resolves");
                assert_eq!(resolved[0].credentials["bot_token"], "legacy-token");
                let providers = providers_from_config(&config, &test_store(), &test_audit())
                    .expect("legacy token constructs Telegram provider");
                assert_eq!(providers[0].id(), "telegram");
            },
        );
    }

    #[test]
    fn canonical_telegram_token_env_builds_default_provider() {
        let _guard = env_lock().lock().expect("environment lock");
        temp_env::with_vars(
            [
                (ENABLED_PROVIDERS_ENV, Some("telegram")),
                (LEGACY_TELEGRAM_BOT_TOKEN_ENV, None),
                (CANONICAL_TELEGRAM_BOT_TOKEN_ENV, Some("canonical-token")),
            ],
            || {
                let mut config = IrisConfig::default();
                config.apply_env_overrides().expect("env applies");
                let resolved = config
                    .resolved_enabled_providers()
                    .expect("provider resolves");
                assert_eq!(resolved[0].credentials["bot_token"], "canonical-token");
            },
        );
    }

    #[test]
    fn canonical_telegram_token_env_wins_over_legacy() {
        let _guard = env_lock().lock().expect("environment lock");
        temp_env::with_vars(
            [
                (ENABLED_PROVIDERS_ENV, Some("telegram")),
                (LEGACY_TELEGRAM_BOT_TOKEN_ENV, Some("legacy-token")),
                (CANONICAL_TELEGRAM_BOT_TOKEN_ENV, Some("canonical-token")),
            ],
            || {
                let mut config = IrisConfig::default();
                config.apply_env_overrides().expect("env applies");
                let resolved = config
                    .resolved_enabled_providers()
                    .expect("provider resolves");
                assert_eq!(resolved[0].credentials["bot_token"], "canonical-token");
            },
        );
    }

    #[test]
    fn legacy_telegram_token_env_does_not_overlay_unrelated_provider() {
        let _guard = env_lock().lock().expect("environment lock");
        temp_env::with_vars(
            [
                (ENABLED_PROVIDERS_ENV, Some("mock")),
                (LEGACY_TELEGRAM_BOT_TOKEN_ENV, Some("legacy-token")),
                (CANONICAL_TELEGRAM_BOT_TOKEN_ENV, None),
            ],
            || {
                let mut config = IrisConfig::default();
                config.apply_env_overrides().expect("env applies");
                let resolved = config
                    .resolved_enabled_providers()
                    .expect("provider resolves");
                assert_eq!(resolved.len(), 1);
                assert_eq!(resolved[0].id, "mock");
                assert!(resolved[0].credentials.is_empty());
            },
        );
    }

    #[test]
    fn builds_email_provider_from_credentials() {
        let config = IrisConfig::from_toml(
            r#"
[providers.email]
enabled = true

[providers.email.credentials]
imap_host = "imap.example.com"
smtp_host = "smtp.example.com"
username = "alice@example.com"
password = "app-password"
from = "alice@example.com"
"#,
        )
        .expect("valid config");

        let providers =
            providers_from_config(&config, &test_store(), &test_audit()).expect("registry builds");
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id(), "email");
    }

    #[test]
    fn resolves_default_and_named_email_instances_without_type_inference() {
        let config = IrisConfig::from_toml(
            r#"
[providers.email]
enabled = true
[providers.email.credentials]
username = "default@example.com"

[providers.email.instances.ops-codefold]
enabled = true
[providers.email.instances.ops-codefold.credentials]
username = "ops@example.com"
"#,
        )
        .expect("valid config");

        let resolved = config
            .resolved_enabled_providers()
            .expect("providers resolve");
        assert_eq!(resolved.len(), 2);
        assert_eq!(resolved[0].id, "email");
        assert_eq!(resolved[0].provider_type, "email");
        assert_eq!(resolved[1].id, "email.ops-codefold");
        assert_eq!(resolved[1].provider_type, "email");
        assert_eq!(resolved[1].credentials["username"], "ops@example.com");
    }

    #[test]
    fn rejects_invalid_instance_identifiers() {
        let error = IrisConfig::from_toml(
            r#"
[providers.email.instances."ops_codefold"]
enabled = true
"#,
        )
        .expect_err("underscore must be rejected during TOML parsing");
        assert!(error.to_string().contains("invalid provider instance"));
    }

    #[test]
    fn builds_named_instances_with_distinct_runtime_ids() {
        let config = IrisConfig::from_toml(
            r#"
[providers.email.instances.ops-codefold.credentials]
imap_host = "imap.ops.example.com"
smtp_host = "smtp.ops.example.com"
username = "ops@example.com"
password = "app-password"
from = "ops@example.com"

[providers.email.instances.support-codefold.credentials]
imap_host = "imap.support.example.com"
smtp_host = "smtp.support.example.com"
username = "support@example.com"
password = "app-password"
from = "support@example.com"
"#,
        )
        .expect("valid config");

        let providers =
            providers_from_config(&config, &test_store(), &test_audit()).expect("registry builds");
        let ids: Vec<_> = providers.iter().map(|provider| provider.id()).collect();
        assert_eq!(ids, ["email.ops-codefold", "email.support-codefold"]);
        assert!(
            providers
                .iter()
                .all(|provider| provider.metadata().id == "email")
        );
    }

    #[tokio::test]
    async fn named_mock_instances_attribute_threads_and_contacts() {
        let config = IrisConfig::from_toml(
            r"
[providers.mock.instances.alpha]
[providers.mock.instances.beta]
",
        )
        .expect("valid config");
        let providers =
            providers_from_config(&config, &test_store(), &test_audit()).expect("registry builds");
        assert_eq!(providers.len(), 2);
        for provider in providers {
            let instance = provider.id().to_owned();
            let threads = provider
                .list_threads(Some(1), &ThreadFilter::default())
                .await
                .expect("list threads");
            let contacts = provider
                .list_contacts(Some(1))
                .await
                .expect("list contacts");
            assert_eq!(
                threads[0].provider_instance.as_deref(),
                Some(instance.as_str())
            );
            assert_eq!(
                contacts[0].provider_instance.as_deref(),
                Some(instance.as_str())
            );
        }
    }

    #[test]
    fn named_env_selection_disables_default_and_unselected_instances() {
        let _guard = env_lock().lock().expect("environment lock");
        temp_env::with_vars(
            [
                (ENABLED_PROVIDERS_ENV, Some("email.ops-codefold")),
                (
                    "IRIS_EMAIL__OPS_CODEFOLD__USERNAME",
                    Some("ops@example.com"),
                ),
            ],
            || {
                let mut config = IrisConfig::from_toml(
                    r#"
[providers.email.credentials]
username = "default@example.com"
[providers.email.instances.ops-codefold.credentials]
username = "configured-ops@example.com"
[providers.email.instances.support-codefold.credentials]
username = "support@example.com"
"#,
                )
                .expect("valid config");
                config.apply_env_overrides().expect("env applies");
                let resolved = config
                    .resolved_enabled_providers()
                    .expect("providers resolve");
                assert_eq!(resolved.len(), 1);
                assert_eq!(resolved[0].id, "email.ops-codefold");
                assert_eq!(resolved[0].credentials["username"], "ops@example.com");
            },
        );
    }

    #[test]
    fn named_env_selection_creates_no_default_instance() {
        let _guard = env_lock().lock().expect("environment lock");
        temp_env::with_vars(
            [
                (ENABLED_PROVIDERS_ENV, Some("email.ops-codefold")),
                ("IRIS_EMAIL_USERNAME", Some("legacy-default@example.com")),
                (
                    "IRIS_EMAIL__OPS_CODEFOLD__USERNAME",
                    Some("ops@example.com"),
                ),
            ],
            || {
                let mut config = IrisConfig::default();
                config.apply_env_overrides().expect("env applies");
                let resolved = config
                    .resolved_enabled_providers()
                    .expect("providers resolve");
                assert_eq!(resolved.len(), 1);
                assert_eq!(resolved[0].id, "email.ops-codefold");
                assert_eq!(resolved[0].credentials["username"], "ops@example.com");
            },
        );
    }

    #[test]
    fn rejects_invalid_identifiers_without_env_overlays() {
        let error = IrisConfig::from_toml(
            r#"
[providers.email.instances."ops_codefold"]
enabled = true
"#,
        )
        .expect_err("TOML loading must validate identifiers");
        assert!(error.to_string().contains("invalid provider instance"));
    }

    #[test]
    fn builds_sms_provider_from_ssh_host() {
        let config = IrisConfig::from_toml(
            r#"
[providers.sms]
enabled = true

[providers.sms.credentials]
ssh_host = "termux-phone"
self_number = "+1 575 555 0199"
"#,
        )
        .expect("valid config");

        let providers =
            providers_from_config(&config, &test_store(), &test_audit()).expect("registry builds");
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id(), "sms");
    }

    #[test]
    fn builds_instagram_provider_from_access_token() {
        let config = IrisConfig::from_toml(
            r#"
[providers.instagram]
enabled = true

[providers.instagram.credentials]
access_token = "long-lived-token"
ig_user_id = "17841400000000000"
"#,
        )
        .expect("valid config");

        let providers =
            providers_from_config(&config, &test_store(), &test_audit()).expect("registry builds");
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id(), "instagram");
        assert_eq!(providers[0].metadata().id, "instagram");

        let missing = IrisConfig::from_toml(
            r"
[providers.instagram]
enabled = true
",
        )
        .expect("valid config");
        assert!(providers_from_config(&missing, &test_store(), &test_audit()).is_err());
    }

    #[test]
    fn instagram_access_token_env_builds_default_provider() {
        let _guard = env_lock().lock().expect("environment lock");
        temp_env::with_vars(
            [
                (ENABLED_PROVIDERS_ENV, Some("instagram")),
                ("IRIS_INSTAGRAM_ACCESS_TOKEN", Some("env-token")),
                ("IRIS_INSTAGRAM_IG_USER_ID", Some("17841400000000000")),
            ],
            || {
                let mut config = IrisConfig::default();
                config.apply_env_overrides().expect("env applies");
                let resolved = config
                    .resolved_enabled_providers()
                    .expect("provider resolves");
                assert_eq!(resolved.len(), 1);
                assert_eq!(resolved[0].provider_type, "instagram");
                assert_eq!(resolved[0].credentials["access_token"], "env-token");
                assert_eq!(resolved[0].credentials["ig_user_id"], "17841400000000000");
            },
        );
    }

    #[tokio::test]
    async fn instance_provider_decorates_forward_poll_threads() {
        let inner: Arc<dyn MessageProvider> =
            Arc::new(MockProvider::new().with_fixture("mock-source", "mock-source"));
        let provider = InstanceProvider {
            id: "mock-instance".to_owned(),
            inner,
        };
        let polling = provider
            .forward_polling()
            .expect("fixture-backed mock supports polling");
        let page = polling
            .poll_threads(Some("v1:none"), 10)
            .await
            .expect("poll succeeds");
        assert!(!page.items.is_empty(), "fixture exposes thread snapshots");
        for thread in page.items {
            assert_eq!(
                thread.provider_instance.as_deref(),
                Some("mock-instance"),
                "poll_threads must carry the configured instance identity"
            );
            for contact in thread.participants {
                assert_eq!(
                    contact.provider_instance.as_deref(),
                    Some("mock-instance"),
                    "participants must carry the configured instance identity"
                );
            }
        }
    }

    #[test]
    fn enabled_provider_instance_ids_lists_configured_instances_without_resolving_secrets() {
        let _guard = env_lock().lock().expect("environment lock");
        let mut config = IrisConfig::default();

        // A default declaration with its own credentials is an instance; its
        // named instance's credential is environment-backed and definitely unset,
        // so naming it must not require resolving that value.
        let email = ProviderConfig {
            credentials: BTreeMap::from([(
                "imap_host".to_owned(),
                SecretValue::Inline("imap.example".to_owned()),
            )]),
            instances: BTreeMap::from([(
                "ops-codefold".to_owned(),
                ProviderConfig {
                    credentials: BTreeMap::from([(
                        "imap_host".to_owned(),
                        SecretValue::FromEnv {
                            env: "IRIS_TEST_UNSET_IMAP_HOST_FOR_LISTING".to_owned(),
                        },
                    )]),
                    ..ProviderConfig::default()
                },
            )]),
            ..ProviderConfig::default()
        };
        config.providers.insert("email".to_owned(), email);

        // A structural parent with only named children is not an instance.
        let telegram = ProviderConfig {
            instances: BTreeMap::from([(
                "alerts".to_owned(),
                ProviderConfig {
                    credentials: BTreeMap::from([(
                        "bot_token".to_owned(),
                        SecretValue::Inline("synthetic-bot-value".to_owned()),
                    )]),
                    ..ProviderConfig::default()
                },
            )]),
            ..ProviderConfig::default()
        };
        config.providers.insert("telegram".to_owned(), telegram);

        // A disabled declaration and a disabled instance are both excluded.
        config.providers.insert(
            "sms".to_owned(),
            ProviderConfig {
                enabled: false,
                ..ProviderConfig::default()
            },
        );
        let mock = ProviderConfig {
            instances: BTreeMap::from([(
                "retired".to_owned(),
                ProviderConfig {
                    enabled: false,
                    credentials: BTreeMap::from([(
                        "imap_host".to_owned(),
                        SecretValue::Inline("imap.example".to_owned()),
                    )]),
                    ..ProviderConfig::default()
                },
            )]),
            ..ProviderConfig::default()
        };
        config.providers.insert("mock".to_owned(), mock);

        assert_eq!(
            config
                .enabled_provider_instance_ids()
                .expect("identifiers resolve"),
            vec![
                "email".to_owned(),
                "email.ops-codefold".to_owned(),
                "telegram.alerts".to_owned(),
            ],
            "only enabled declarations/instances are named, and nothing is resolved"
        );

        // The contrast is deliberate: full resolution needs that env value and
        // fails without it, which is exactly why the listing helper exists.
        assert!(
            config.resolved_enabled_providers().is_err(),
            "resolving credentials would fail while the unset value stays unset"
        );
    }
}
