//! Provider trait — the contract every source connector must implement.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::outbound::OutboundMessage;
use crate::{Contact, IrisError, Message, MessageStream, RealtimeStatus, Result, Thread};

/// Capabilities a provider may support. Not all providers support all operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProviderCapability {
    /// Can list historical messages.
    ListMessages,
    /// Can send outbound messages.
    SendMessages,
    /// Can send outbound attachments alongside message text.
    SendAttachments,
    /// Can list threads/conversations.
    ListThreads,
    /// Can list contacts.
    ListContacts,
    /// Supports real-time message reception (webhooks, polling, streaming).
    ReceiveRealtime,
    /// Supports ordered forward polling with an opaque continuation.
    ForwardPolling,
    /// Supports marking messages as read.
    MarkRead,
    /// Supports deletion of messages.
    DeleteMessages,
}

impl ProviderCapability {
    /// The stable lowercase token exposed by the generated `list_providers`
    /// operation and its CLI, HTTP, MCP and TypeScript projections.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ListMessages => "list_messages",
            Self::SendMessages => "send_messages",
            Self::SendAttachments => "send_attachments",
            Self::ListThreads => "list_threads",
            Self::ListContacts => "list_contacts",
            Self::ReceiveRealtime => "receive_realtime",
            Self::ForwardPolling => "forward_polling",
            Self::MarkRead => "mark_read",
            Self::DeleteMessages => "delete_messages",
        }
    }
}

/// Static metadata about a provider.
#[derive(Debug, Clone)]
pub struct ProviderMetadata {
    /// Short identifier (e.g. "telegram", "sms", "email").
    pub id: &'static str,
    /// Human-readable name.
    pub name: &'static str,
    /// Capabilities supported by this provider.
    pub capabilities: &'static [ProviderCapability],
}

impl ProviderMetadata {
    /// Whether this provider advertises the `ReceiveRealtime` capability.
    pub fn has_realtime(&self) -> bool {
        self.capabilities
            .contains(&ProviderCapability::ReceiveRealtime)
    }
}

/// One configured provider instance as reported by the generated
/// `list_providers` operation.
///
/// The shape carries only discovery data: the configured instance id, its
/// static provider type, its display name and its capability tokens. It never
/// carries credentials, usernames, addresses or hosts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderDescriptor {
    /// Configured provider instance id (for example `email.ops-codefold`).
    pub id: String,
    /// Static provider type (for example `email`).
    pub provider_type: String,
    /// Human-readable provider name.
    pub name: String,
    /// Capability tokens supported by this instance, in declaration order.
    pub capabilities: Vec<String>,
}

impl ProviderDescriptor {
    /// Describe one configured provider instance from its live metadata.
    #[must_use]
    pub fn from_provider(provider: &dyn MessageProvider) -> Self {
        let metadata = provider.metadata();
        Self {
            id: provider.id().to_owned(),
            provider_type: metadata.id.to_owned(),
            name: metadata.name.to_owned(),
            capabilities: metadata
                .capabilities
                .iter()
                .map(|capability| capability.as_str().to_owned())
                .collect(),
        }
    }
}

/// Optional case-insensitive substring filters for thread listings.
///
/// All three fields are combined with AND. A provider that knows which message
/// a thread's sender and recipient belong to must require a single message to
/// satisfy both `from` and `to`; `query` matches the thread title/subject or
/// any participant. A source with no recipient data never matches `to`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ThreadFilter {
    /// Match the name or address of a message's sender.
    pub from: Option<String>,
    /// Match the name or address of a message's recipient.
    pub to: Option<String>,
    /// Match the thread title/subject or any participant's name or address.
    pub query: Option<String>,
}

impl ThreadFilter {
    /// Whether no filter is active.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.from.is_none() && self.to.is_none() && self.query.is_none()
    }

    /// Case-insensitive substring match.
    #[must_use]
    pub fn matches_text(value: &str, needle: &str) -> bool {
        value.to_lowercase().contains(&needle.to_lowercase())
    }

    /// Whether a contact's display name, source id or known address metadata
    /// matches `needle`.
    #[must_use]
    pub fn contact_matches(contact: &crate::Contact, needle: &str) -> bool {
        contact
            .display_name
            .as_deref()
            .is_some_and(|name| Self::matches_text(name, needle))
            || Self::matches_text(&contact.source_id, needle)
            || ["email", "address", "phone", "username"].iter().any(|key| {
                contact
                    .metadata
                    .get(*key)
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|value| Self::matches_text(value, needle))
            })
    }

    /// Generic fallback for providers that do not expose sender/recipient
    /// roles. `from` and `query` inspect the thread participants; `to` never
    /// matches because this fallback has no recipient information.
    #[must_use]
    pub fn matches_thread(&self, thread: &crate::Thread) -> bool {
        if self.to.is_some() {
            return false;
        }
        if let Some(from) = &self.from
            && !thread
                .participants
                .iter()
                .any(|contact| Self::contact_matches(contact, from))
        {
            return false;
        }
        if let Some(query) = &self.query {
            let title_matches = thread
                .title
                .as_deref()
                .is_some_and(|title| Self::matches_text(title, query));
            let participant_matches = thread
                .participants
                .iter()
                .any(|contact| Self::contact_matches(contact, query));
            if !title_matches && !participant_matches {
                return false;
            }
        }
        true
    }
}

/// Source-neutral classification of one external send attempt.
///
/// Providers report only what they can establish about the external request.
/// A transport failure after dispatch is [`Self::Ambiguous`], never a
/// rejection; an explicit source rejection is [`Self::Rejected`]; and a
/// multi-request send that failed after an accepted request keeps the accepted
/// prefix in [`Self::Partial`].
#[derive(Debug)]
pub enum SendMessageOutcome {
    /// The provider positively accepted at least one external request.
    Accepted {
        /// Accepted normalized messages in dispatch order. The first entry is
        /// the existing public send value.
        messages: Vec<Message>,
        /// Sanitized provider-audit failure recorded after acceptance, when
        /// the provider could not append its own audit event.
        audit_failure: Option<String>,
    },
    /// Every external request was rejected before acceptance.
    Rejected(IrisError),
    /// The provider could not establish whether the request was accepted.
    Ambiguous {
        /// Sanitized reason without credentials or raw configuration.
        reason: String,
        /// Source-supported occurrence identity, when the source supplied one.
        reconciliation_occurrence: Option<String>,
    },
    /// One or more earlier requests were accepted and a later request failed.
    Partial {
        /// Accepted normalized messages in dispatch order.
        accepted: Vec<Message>,
        /// Classification of the later request failure.
        later: SendLaterFailure,
    },
}

/// Classification of the request failure that ended a multi-request send.
#[derive(Debug)]
pub enum SendLaterFailure {
    /// The later request was rejected before acceptance.
    Rejected(IrisError),
    /// The later request's external outcome is unknown.
    Ambiguous {
        /// Sanitized reason without credentials or raw configuration.
        reason: String,
        /// Source-supported occurrence identity, when the source supplied one.
        reconciliation_occurrence: Option<String>,
    },
}

impl SendMessageOutcome {
    /// The first accepted normalized message, when any request was accepted.
    #[must_use]
    pub fn first_accepted(&self) -> Option<&Message> {
        match self {
            Self::Accepted { messages, .. }
            | Self::Partial {
                accepted: messages, ..
            } => messages.first(),
            Self::Rejected(_) | Self::Ambiguous { .. } => None,
        }
    }

    /// Collapse the structured outcome into the legacy `send_message` result.
    ///
    /// This preserves the pre-capture public behavior for callers that still
    /// use the typed message result: accepted requests return the first
    /// message, a later failure returns its original rejection, and an
    /// unestablished outcome surfaces as a provider error naming the stable
    /// outcome code. The capture helper consumes the structured outcome
    /// instead of this projection.
    ///
    /// # Errors
    /// Returns the original rejection, or a provider error carrying
    /// `outbound_audit_failed`, `outbound_ambiguous` or
    /// `outbound_partial_failure` when the send was accepted with a
    /// post-acceptance failure.
    pub fn into_public_message(self, provider: &str) -> Result<Message> {
        match self {
            Self::Accepted {
                messages,
                audit_failure,
            } => {
                if let Some(reason) = audit_failure {
                    return Err(IrisError::Provider {
                        provider: provider.to_owned(),
                        message: format!("outbound_audit_failed: {reason}"),
                    });
                }
                messages
                    .into_iter()
                    .next()
                    .ok_or_else(|| IrisError::Provider {
                        provider: provider.to_owned(),
                        message: "provider reported an accepted send without a message".to_owned(),
                    })
            }
            Self::Rejected(error) => Err(error),
            Self::Ambiguous { reason, .. } => Err(IrisError::Provider {
                provider: provider.to_owned(),
                message: format!("outbound_ambiguous: {reason}"),
            }),
            Self::Partial { later, .. } => match later {
                SendLaterFailure::Rejected(error) => Err(error),
                SendLaterFailure::Ambiguous { reason, .. } => Err(IrisError::Provider {
                    provider: provider.to_owned(),
                    message: format!("outbound_partial_failure: outbound_ambiguous: {reason}"),
                }),
            },
        }
    }
}

/// The core trait every messaging source must implement.
///
/// Providers normalize their source-specific data into Iris's unified model.
/// The trait is async because all providers involve some form of I/O
/// (API calls, database queries, webhook processing).
// Trait methods return `Result`, which is already `#[must_use]`; suppress the
// redundant-attribute lint that rust 1.99's clippy raises on async traits.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait MessageProvider: Send + Sync {
    /// Static metadata about this provider.
    fn metadata(&self) -> &ProviderMetadata;

    /// Convenience: the provider's short ID.
    fn id(&self) -> &str {
        self.metadata().id
    }

    /// List threads (conversations) from this provider.
    ///
    /// Returns threads ordered by `last_message_at` descending.
    /// `limit` caps the returned thread count; `None` means every thread in
    /// the provider's read window. Filtering happens before the limit, and a
    /// provider that can identify message sender and recipient roles requires
    /// one single message to satisfy both `from` and `to`.
    async fn list_threads(&self, limit: Option<u32>, filter: &ThreadFilter) -> Result<Vec<Thread>>;

    /// List messages in a thread, optionally paginated by time cursor.
    ///
    /// Returns messages ordered oldest-first within the window.
    /// - `thread_id`: The Iris thread ID to query.
    /// - `before`: If provided, only return messages before this timestamp.
    /// - `limit`: Maximum number of messages to return.
    async fn list_messages(
        &self,
        thread_id: &str,
        before: Option<DateTime<Utc>>,
        limit: Option<u32>,
    ) -> Result<Vec<Message>>;

    /// List contacts known to this provider.
    async fn list_contacts(&self, limit: Option<u32>) -> Result<Vec<Contact>>;

    /// Send a message. Only available if the provider has `SendMessages` capability.
    ///
    /// The structured [`OutboundMessage`] carries the body text, an optional
    /// subject for channels that have one, and optional attachments. Providers
    /// without a subject concept ignore the subject. Providers that do not
    /// advertise `SendAttachments` must
    /// reject a non-empty attachment list with
    /// [`IrisError::UnsupportedCapability`](crate::IrisError::UnsupportedCapability)
    /// before making any external request; text-only sends behave exactly as
    /// before this contract existed. The returned [`Message`] is the one
    /// produced by the provider's first external request (for multi-request
    /// sends, later media are not synthesized into it).
    async fn send_message(&self, thread_id: &str, message: &OutboundMessage) -> Result<Message>;

    /// Classify one external send attempt without discarding post-acceptance
    /// facts.
    ///
    /// The default is the conservative legacy mapping: `Ok` is one accepted
    /// message and `Err` is a rejection. Send-capable providers override this
    /// to distinguish a transport failure after dispatch (ambiguous), an
    /// explicit source rejection, and a multi-request send that failed after
    /// an accepted request.
    async fn send_message_outcome(
        &self,
        thread_id: &str,
        message: &OutboundMessage,
    ) -> SendMessageOutcome {
        match self.send_message(thread_id, message).await {
            Ok(message) => SendMessageOutcome::Accepted {
                messages: vec![message],
                audit_failure: None,
            },
            Err(error) => SendMessageOutcome::Rejected(error),
        }
    }

    /// Subscribe to a fallible realtime stream of normalized messages.
    ///
    /// The outer `Result` rejects an unavailable subscription: a provider that
    /// does not advertise `ReceiveRealtime`, or one whose runtime readiness
    /// (enabled configuration, audit sink) is not satisfied, fails here rather
    /// than yielding an invented message. Stream items carry runtime failures;
    /// a stream error is terminal for that subscriber unless a future typed
    /// event contract explicitly marks it recoverable.
    ///
    /// Only available if the provider advertises the `ReceiveRealtime`
    /// capability. The default implementation returns
    /// [`IrisError::UnsupportedCapability`](crate::IrisError::UnsupportedCapability).
    async fn subscribe_realtime(&self) -> Result<MessageStream> {
        Err(crate::IrisError::UnsupportedCapability {
            provider: self.metadata().id.to_string(),
            capability: "ReceiveRealtime".to_string(),
        })
    }

    /// Return a side-effect-free snapshot of realtime lifecycle state.
    ///
    /// This must not perform I/O or initialize polling infrastructure.
    fn realtime_status(&self) -> RealtimeStatus {
        RealtimeStatus::inactive()
    }

    /// The optional ordered forward-poll capability.
    ///
    /// Providers that cannot guarantee an immutable, totally ordered source
    /// position keep the default `None` and reject polling with
    /// `forward_poll_unsupported` before any page read.
    fn forward_polling(&self) -> Option<&dyn crate::forward_poll::ForwardPolling> {
        None
    }

    /// Exhaustive thread snapshot for trusted owner-index acquisition.
    ///
    /// This is a server acquisition, not a display listing: it must observe
    /// every thread on the configured instance and must not apply the
    /// `list_threads` display or message-window caps. A bounded listing is
    /// never a coverage certificate, so providers that cannot attest
    /// completeness keep the default error and owner acquisition fails
    /// closed with `owner_index_incomplete` instead of publishing a false
    /// certificate.
    async fn acquisition_threads(&self) -> Result<Vec<Thread>> {
        Err(crate::IrisError::OwnerIndex(
            crate::OwnerIndexError::Incomplete(format!(
                "provider '{}' cannot attest exhaustive owner acquisition",
                self.id()
            )),
        ))
    }

    /// Shut down realtime infrastructure owned by this provider.
    ///
    /// Cancels any in-flight long poll, joins the poller task, and releases
    /// hub capacity. The default is a no-op for providers without realtime
    /// support. Idempotent: calling it after a prior shutdown succeeds.
    /// Server application shutdown owns invoking this for every instantiated
    /// provider.
    async fn shutdown_realtime(&self) -> Result<()> {
        Ok(())
    }
}

/// The standard error for calling `subscribe_realtime` on a provider that does
/// not advertise `ReceiveRealtime`.
pub fn unsupported_realtime(provider: &dyn MessageProvider) -> crate::IrisError {
    crate::IrisError::UnsupportedCapability {
        provider: provider.metadata().id.to_string(),
        capability: "ReceiveRealtime".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::IrisError;

    struct NonRealtimeProvider;

    #[async_trait]
    impl MessageProvider for NonRealtimeProvider {
        fn metadata(&self) -> &ProviderMetadata {
            const METADATA: ProviderMetadata = ProviderMetadata {
                id: "nonrealtime",
                name: "Non-Realtime Provider",
                capabilities: &[],
            };
            &METADATA
        }

        async fn list_threads(
            &self,
            _limit: Option<u32>,
            _filter: &ThreadFilter,
        ) -> Result<Vec<Thread>> {
            Ok(Vec::new())
        }

        async fn list_messages(
            &self,
            _thread_id: &str,
            _before: Option<DateTime<Utc>>,
            _limit: Option<u32>,
        ) -> Result<Vec<Message>> {
            Ok(Vec::new())
        }

        async fn list_contacts(&self, _limit: Option<u32>) -> Result<Vec<Contact>> {
            Ok(Vec::new())
        }

        async fn send_message(
            &self,
            _thread_id: &str,
            _message: &OutboundMessage,
        ) -> Result<Message> {
            unreachable!("test provider never sends")
        }
    }

    #[tokio::test]
    async fn non_realtime_provider_rejects_subscription_by_default() {
        let provider = NonRealtimeProvider;
        let error = provider
            .subscribe_realtime()
            .await
            .err()
            .expect("default subscription is unsupported");
        assert!(matches!(
            error,
            IrisError::UnsupportedCapability { ref provider, ref capability }
                if provider == "nonrealtime" && capability == "ReceiveRealtime"
        ));
        // Shutdown is an idempotent no-op by default.
        provider.shutdown_realtime().await.expect("shutdown no-op");
    }
}
