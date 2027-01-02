//! Shared forward-poll orchestration.
//!
//! One implementation serves HTTP, direct CLI and local MCP. It enforces the
//! fixed validation order: authentication result, operation grant, bounded
//! syntax, cursor-key availability, structural cursor validation, trusted owner
//! resolution (zero provider I/O), cursor authentication/binding comparison, and
//! only then the operation's provider page read.
//!
//! The service never discovers ownership from a provider: an absent, cold,
//! stale, ambiguous or uncertified owner index is an explicit rejection.

use std::collections::BTreeMap;
use std::sync::Arc;

use iris_core::{
    AuthorizationError, CredentialRejection, DEFAULT_FORWARD_POLL_LIMIT, ForwardCursorBinding,
    ForwardCursorCipher, ForwardCursorCryptoError, ForwardPollPage, IrisError,
    MAX_FORWARD_POLL_LIMIT, Message, MessageProvider, OwnerIndexError, OwnerResolution,
    PrincipalContext, ProviderInstanceId, ReaderOperation, Thread, TrustedOwnerIndex,
};
use uuid::Uuid;

/// One forward-poll rejection with its stable surface code and HTTP status.
#[derive(Debug)]
pub enum ForwardPollError {
    /// The presented credential did not resolve.
    Credential(CredentialRejection),
    /// The principal lacks the invoked reader grant.
    Authorization(AuthorizationError),
    /// Cursor keys are not configured; polling is unavailable.
    CursorUnavailable,
    /// The frozen invalid-cursor rejection.
    InvalidCursor,
    /// Trusted owner-index rejection.
    Owner(OwnerIndexError),
    /// The provider's source epoch changed (email UIDVALIDITY).
    EpochChanged,
    /// The provider cannot establish an ordered poll position.
    Unsupported { provider: String },
    /// The provider's page read failed.
    Provider { provider: String, source: IrisError },
    /// Internal failure that must not expose provider or credential detail.
    Internal(String),
}

impl ForwardPollError {
    /// Stable machine-readable code shared by HTTP, CLI and MCP.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Credential(rejection) => rejection.code(),
            Self::Authorization(_) => AuthorizationError::CODE,
            Self::CursorUnavailable => "forward_cursor_auth_unavailable",
            Self::InvalidCursor => "invalid_forward_cursor",
            Self::Owner(error) => error.code(),
            Self::EpochChanged => "forward_cursor_epoch_changed",
            Self::Unsupported { .. } => "forward_poll_unsupported",
            Self::Provider { .. } => "provider_error",
            Self::Internal(_) => "internal_error",
        }
    }

    /// HTTP status for this rejection.
    #[must_use]
    pub const fn http_status(&self) -> u16 {
        match self {
            Self::Credential(_) => 401,
            Self::Authorization(_) => 403,
            Self::CursorUnavailable => 503,
            Self::InvalidCursor => 400,
            Self::Owner(OwnerIndexError::ThreadNotFound(_)) => 404,
            Self::Owner(_) | Self::EpochChanged => 409,
            Self::Unsupported { .. } => 422,
            Self::Provider { .. } => 502,
            Self::Internal(_) => 500,
        }
    }
}

impl std::fmt::Display for ForwardPollError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Credential(rejection) => write!(formatter, "{}", rejection.code()),
            Self::Authorization(error) => write!(formatter, "{error}"),
            Self::CursorUnavailable => {
                formatter.write_str("forward cursor authentication is unavailable")
            }
            Self::InvalidCursor => formatter.write_str("invalid forward cursor"),
            Self::Owner(error) => write!(formatter, "{error}"),
            Self::EpochChanged => formatter.write_str("forward cursor epoch changed"),
            Self::Unsupported { provider } => {
                write!(
                    formatter,
                    "provider '{provider}' does not support forward polling"
                )
            }
            Self::Provider { source, .. } => write!(formatter, "{source}"),
            Self::Internal(message) => write!(formatter, "{message}"),
        }
    }
}

impl std::error::Error for ForwardPollError {}

/// Provider-backed forward polling shared by every generated surface.
#[derive(Clone)]
pub struct ForwardPollService {
    providers: Vec<Arc<dyn MessageProvider>>,
    owners: Option<Arc<dyn TrustedOwnerIndex>>,
    cipher: Option<Arc<ForwardCursorCipher>>,
    incarnations: BTreeMap<String, u64>,
}

impl ForwardPollService {
    /// Build the service over configured providers, the authoritative owner
    /// view, the cursor cipher and each instance's configuration incarnation.
    #[must_use]
    pub fn new(
        providers: Vec<Arc<dyn MessageProvider>>,
        owners: Option<Arc<dyn TrustedOwnerIndex>>,
        cipher: Option<Arc<ForwardCursorCipher>>,
        incarnations: BTreeMap<String, u64>,
    ) -> Self {
        Self {
            providers,
            owners,
            cipher,
            incarnations,
        }
    }

    /// Poll normalized messages in one exact thread.
    pub async fn poll_messages(
        &self,
        principal: &PrincipalContext,
        thread_id: &str,
        since: Option<&str>,
        limit: Option<u32>,
    ) -> Result<ForwardPollPage<Message>, ForwardPollError> {
        principal
            .authorize(ReaderOperation::PollMessages)
            .map_err(ForwardPollError::Authorization)?;
        let limit = normalized_limit(limit);
        let cipher = self
            .cipher
            .as_ref()
            .ok_or(ForwardPollError::CursorUnavailable)?;
        let thread_uuid =
            Uuid::parse_str(thread_id).map_err(|_| ForwardPollError::InvalidCursor)?;
        if let Some(token) = since {
            cipher.precheck(token).map_err(map_crypto_error)?;
        }
        let owners = self.owners.as_ref().ok_or_else(|| {
            ForwardPollError::Owner(OwnerIndexError::Incomplete(
                "owner index is not configured".to_owned(),
            ))
        })?;
        let resolution: OwnerResolution = owners
            .validate_owner(&thread_uuid, None)
            .map_err(ForwardPollError::Owner)?;
        // The resolved owner must still be the configured instance and
        // incarnation: an index published under an earlier configuration
        // generation is stale authority and fails closed before any page read.
        let configured_incarnation =
            *self
                .incarnations
                .get(&resolution.instance_id)
                .ok_or_else(|| {
                    ForwardPollError::Owner(OwnerIndexError::Incomplete(format!(
                        "resolved owner instance '{}' is not a configured instance",
                        resolution.instance_id
                    )))
                })?;
        if configured_incarnation != resolution.instance_incarnation {
            return Err(ForwardPollError::Owner(OwnerIndexError::InstanceRetired(
                resolution.instance_id.clone(),
            )));
        }
        let instance = ProviderInstanceId::new(resolution.instance_id.clone()).map_err(|_| {
            ForwardPollError::Owner(OwnerIndexError::Incomplete(
                "resolved owner instance identity is invalid".to_owned(),
            ))
        })?;
        let binding = ForwardCursorBinding::poll_messages(
            principal.principal_id.clone(),
            instance,
            resolution.instance_incarnation,
            thread_id,
        )
        .map_err(|_| ForwardPollError::InvalidCursor)?;
        let position = match since {
            Some(token) => Some(
                cipher
                    .decode(&binding, token)
                    .and_then(|bytes| {
                        String::from_utf8(bytes).map_err(|_| ForwardCursorCryptoError::Invalid)
                    })
                    .map_err(map_crypto_error)?,
            ),
            None => None,
        };
        let provider =
            self.provider_by_instance(&resolution.instance_id)
                .ok_or(ForwardPollError::Owner(OwnerIndexError::InstanceRetired(
                    resolution.instance_id,
                )))?;
        let polling = provider
            .forward_polling()
            .ok_or_else(|| ForwardPollError::Unsupported {
                provider: provider.id().to_owned(),
            })?;
        let page = polling
            .poll_messages(thread_id, position.as_deref(), limit)
            .await
            .map_err(|error| map_provider_error(provider.id(), error))?;
        let next_since = match since {
            Some(token) if page.items.is_empty() => token.to_owned(),
            _ => cipher
                .encode(&binding, page.next_since.as_bytes())
                .map_err(map_crypto_error)?,
        };
        Ok(ForwardPollPage {
            items: page.items,
            next_since,
        })
    }

    /// Poll ordered thread-change observations for one exact configured instance.
    pub async fn poll_threads(
        &self,
        principal: &PrincipalContext,
        provider_instance: &str,
        since: Option<&str>,
        limit: Option<u32>,
    ) -> Result<ForwardPollPage<Thread>, ForwardPollError> {
        principal
            .authorize(ReaderOperation::PollThreads)
            .map_err(ForwardPollError::Authorization)?;
        let limit = normalized_limit(limit);
        let cipher = self
            .cipher
            .as_ref()
            .ok_or(ForwardPollError::CursorUnavailable)?;
        if let Some(token) = since {
            cipher.precheck(token).map_err(map_crypto_error)?;
        }
        let incarnation = *self.incarnations.get(provider_instance).ok_or_else(|| {
            ForwardPollError::Owner(OwnerIndexError::Incomplete(format!(
                "provider instance '{provider_instance}' is not in the authoritative universe"
            )))
        })?;
        let instance = ProviderInstanceId::new(provider_instance).map_err(|_| {
            ForwardPollError::Owner(OwnerIndexError::Incomplete(
                "provider instance identity is invalid".to_owned(),
            ))
        })?;
        let binding = ForwardCursorBinding::poll_threads(
            principal.principal_id.clone(),
            instance,
            incarnation,
        );
        let position = match since {
            Some(token) => Some(
                cipher
                    .decode(&binding, token)
                    .and_then(|bytes| {
                        String::from_utf8(bytes).map_err(|_| ForwardCursorCryptoError::Invalid)
                    })
                    .map_err(map_crypto_error)?,
            ),
            None => None,
        };
        let provider = self
            .provider_by_instance(provider_instance)
            .ok_or_else(|| {
                ForwardPollError::Owner(OwnerIndexError::InstanceRetired(
                    provider_instance.to_owned(),
                ))
            })?;
        let polling = provider
            .forward_polling()
            .ok_or_else(|| ForwardPollError::Unsupported {
                provider: provider.id().to_owned(),
            })?;
        let page = polling
            .poll_threads(position.as_deref(), limit)
            .await
            .map_err(|error| map_provider_error(provider.id(), error))?;
        let next_since = match since {
            Some(token) if page.items.is_empty() => token.to_owned(),
            _ => cipher
                .encode(&binding, page.next_since.as_bytes())
                .map_err(map_crypto_error)?,
        };
        Ok(ForwardPollPage {
            items: page.items,
            next_since,
        })
    }

    /// Resolve the authoritative owner instance for one thread without provider
    /// I/O.
    ///
    /// Applies the same configured-instance and incarnation validation the poll
    /// path uses, so a caller can authorize the exact instance before any
    /// provider page read.
    pub fn resolve_thread_owner(&self, thread_id: &str) -> Result<String, ForwardPollError> {
        let thread_uuid =
            Uuid::parse_str(thread_id).map_err(|_| ForwardPollError::InvalidCursor)?;
        let owners = self.owners.as_ref().ok_or_else(|| {
            ForwardPollError::Owner(OwnerIndexError::Incomplete(
                "owner index is not configured".to_owned(),
            ))
        })?;
        let resolution: OwnerResolution = owners
            .validate_owner(&thread_uuid, None)
            .map_err(ForwardPollError::Owner)?;
        let configured_incarnation =
            *self
                .incarnations
                .get(&resolution.instance_id)
                .ok_or_else(|| {
                    ForwardPollError::Owner(OwnerIndexError::Incomplete(format!(
                        "resolved owner instance '{}' is not a configured instance",
                        resolution.instance_id
                    )))
                })?;
        if configured_incarnation != resolution.instance_incarnation {
            return Err(ForwardPollError::Owner(OwnerIndexError::InstanceRetired(
                resolution.instance_id,
            )));
        }
        Ok(resolution.instance_id)
    }

    fn provider_by_instance(&self, provider_instance: &str) -> Option<Arc<dyn MessageProvider>> {
        self.providers
            .iter()
            .find(|provider| provider.id() == provider_instance)
            .map(Arc::clone)
    }
}

#[allow(clippy::missing_const_for_fn)]
fn normalized_limit(limit: Option<u32>) -> u32 {
    limit
        .unwrap_or(DEFAULT_FORWARD_POLL_LIMIT)
        .clamp(1, MAX_FORWARD_POLL_LIMIT)
}

const fn map_crypto_error(error: ForwardCursorCryptoError) -> ForwardPollError {
    match error {
        ForwardCursorCryptoError::Unavailable => ForwardPollError::CursorUnavailable,
        ForwardCursorCryptoError::Invalid => ForwardPollError::InvalidCursor,
    }
}

fn map_provider_error(provider: &str, error: IrisError) -> ForwardPollError {
    match error {
        IrisError::ForwardPollUnsupported { .. } => ForwardPollError::Unsupported {
            provider: provider.to_owned(),
        },
        IrisError::ForwardCursorEpochChanged => ForwardPollError::EpochChanged,
        other => ForwardPollError::Provider {
            provider: provider.to_owned(),
            source: other,
        },
    }
}
