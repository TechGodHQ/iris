//! Mock provider for testing and development.
//!
//! Returns canned data. Useful for local development without real credentials.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use iris_core::outbound::{ResolvedAttachment, enforce_capability, resolve_attachments};
use iris_core::{
    AuditAction, AuditEvent, AuditLog, Contact, IrisError, Message, MessageKind, MessageProvider,
    OutboundMessage, ProviderCapability, ProviderMetadata, Result, SendLaterFailure,
    SendMessageOutcome, Thread, ThreadFilter,
};
use serde_json::json;
use uuid::Uuid;

const METADATA: ProviderMetadata = ProviderMetadata {
    id: "mock",
    name: "Mock Provider",
    capabilities: &[
        ProviderCapability::ListMessages,
        ProviderCapability::SendMessages,
        ProviderCapability::SendAttachments,
        ProviderCapability::ListThreads,
        ProviderCapability::ListContacts,
    ],
};

/// Scripted external outcome for the mock provider's send fixture.
///
/// The default is a single accepted message. The scripted variants exist only
/// for deterministic acceptance tests of the source-neutral send outcome and
/// capture boundary; they never change default mock behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MockSendMode {
    /// The provider positively accepts the send.
    #[default]
    Accepted,
    /// The provider cannot establish whether the request was accepted.
    Ambiguous,
    /// One attachment request is accepted and a later request is rejected.
    AcceptedPrefixThenRejected,
    /// One attachment request is accepted and a later request is ambiguous.
    AcceptedPrefixThenAmbiguous,
}

/// A simple mock provider that returns static test data.
#[derive(Debug, Default)]
pub struct MockProvider {
    instance_id: String,
    audit: Option<Arc<dyn AuditLog>>,
    store: Option<Arc<dyn iris_core::AttachmentStore>>,
    outbound: std::sync::Mutex<Vec<RecordedSend>>,
    fixture: Option<FixtureData>,
    send_mode: MockSendMode,
    occurrence_override: Option<String>,
    send_timestamp: Option<chrono::DateTime<Utc>>,
    send_sequence: std::sync::atomic::AtomicU64,
}

/// Deterministic synthetic data for cross-surface acceptance tests.
///
/// Enabled only by an explicit `fixture` credential in the mock provider
/// configuration; the default mock behavior is unchanged.
#[derive(Debug, Clone)]
struct FixtureData {
    threads: Vec<Thread>,
    contacts: Vec<Contact>,
    messages: Vec<Message>,
}

/// A deterministic record of one outbound send, for round-trip tests.
#[derive(Debug, Clone)]
pub struct RecordedSend {
    /// The thread the message was sent to.
    pub thread_id: String,
    /// The message body text.
    pub body: String,
    /// Optional subject supplied by the caller; the mock has no subject
    /// concept of its own but records it for surface pass-through tests.
    pub subject: Option<String>,
    /// Optional HTML body supplied by the caller; recorded for surface
    /// pass-through tests even though the mock has no HTML concept.
    pub html: Option<String>,
    /// Resolved attachments in dispatch order.
    pub attachments: Vec<ResolvedAttachment>,
}

impl MockProvider {
    /// Creates a mock provider without audit instrumentation.
    #[must_use]
    pub fn new() -> Self {
        Self {
            instance_id: METADATA.id.to_owned(),
            audit: None,
            store: None,
            outbound: std::sync::Mutex::new(Vec::new()),
            fixture: None,
            send_mode: MockSendMode::Accepted,
            occurrence_override: None,
            send_timestamp: None,
            send_sequence: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Assign a configured instance ID while retaining the `mock` provider type.
    #[must_use]
    pub fn with_instance_id(mut self, instance_id: impl Into<String>) -> Self {
        self.instance_id = instance_id.into();
        self
    }

    /// Creates a mock provider that records operation metadata in `audit`.
    #[must_use]
    pub fn with_audit(audit: Arc<dyn AuditLog>) -> Self {
        Self {
            instance_id: METADATA.id.to_owned(),
            audit: Some(audit),
            store: None,
            outbound: std::sync::Mutex::new(Vec::new()),
            fixture: None,
            send_mode: MockSendMode::Accepted,
            occurrence_override: None,
            send_timestamp: None,
            send_sequence: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Script the mock provider's external send outcome.
    ///
    /// Development/test support only; the default accepted behavior is
    /// unchanged.
    #[must_use]
    pub const fn with_send_mode(mut self, mode: MockSendMode) -> Self {
        self.send_mode = mode;
        self
    }

    /// Bind every send to one explicit source occurrence identity.
    ///
    /// Used by source-echo fixtures that must re-deliver the same accepted
    /// occurrence. Development/test support only.
    #[must_use]
    pub fn with_occurrence_id(mut self, occurrence_id: impl Into<String>) -> Self {
        self.occurrence_override = Some(occurrence_id.into());
        self
    }

    /// Bind every send to one exact provider timestamp.
    ///
    /// Used by idempotent replay fixtures. Development/test support only.
    #[must_use]
    pub const fn with_send_timestamp(mut self, timestamp: chrono::DateTime<Utc>) -> Self {
        self.send_timestamp = Some(timestamp);
        self
    }

    fn next_sequence(&self) -> u64 {
        self.send_sequence
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            .saturating_add(1)
    }

    /// Attaches the deterministic synthetic fixture used by cross-surface
    /// acceptance tests.
    ///
    /// This is development/test support only; it is enabled by configuration
    /// and never changes the default mock data.
    #[must_use]
    pub fn with_fixture(mut self, instance_id: &str, source: &str) -> Self {
        self.fixture = Some(fixture_data(instance_id, source, instance_id));
        self
    }

    /// Attaches the deterministic synthetic fixture whose thread and contact
    /// ids depend on the source instead of the instance id, so same-type
    /// instances expose the same thread ids with per-instance content.
    ///
    /// This reproduces the documented collision where one thread id exists in
    /// two configured instances of the same provider type. Development/test
    /// support only; the default mock data is unchanged.
    #[must_use]
    pub fn with_shared_thread_fixture(mut self, instance_id: &str, source: &str) -> Self {
        self.fixture = Some(fixture_data(instance_id, source, source));
        self
    }

    /// Attaches a store used to resolve stored outbound attachment references.
    ///
    /// Without a store, sends carrying `Stored(..)` attachments fail with a
    /// configuration error at resolution time; inline attachments still work.
    #[must_use]
    pub fn with_store(mut self, store: Arc<dyn iris_core::AttachmentStore>) -> Self {
        self.store = Some(store);
        self
    }

    /// All outbound sends recorded so far, in send order.
    ///
    /// # Errors
    ///
    /// Returns a provider error if the internal record mutex is poisoned.
    pub fn recorded_sends(&self) -> Result<Vec<RecordedSend>> {
        self.outbound
            .lock()
            .map(|records| records.clone())
            .map_err(|_| IrisError::Provider {
                provider: METADATA.id.to_owned(),
                message: "outbound record lock poisoned".to_owned(),
            })
    }

    async fn record(
        &self,
        action: AuditAction,
        source_id: Option<String>,
        metadata: serde_json::Value,
    ) -> Result<()> {
        if let Some(audit) = &self.audit {
            audit
                .record(AuditEvent {
                    action,
                    provider: METADATA.id.to_owned(),
                    source_id,
                    timestamp: Utc::now(),
                    metadata,
                    caller: None,
                })
                .await?;
        }
        Ok(())
    }

    /// Every thread this mock instance exposes, without display caps.
    fn all_threads(&self) -> Vec<Thread> {
        self.fixture.as_ref().map_or_else(
            || {
                vec![Thread {
                    id: Uuid::new_v4(),
                    source: "mock".into(),
                    provider_instance: None,
                    source_id: "thread-1".into(),
                    title: Some("Test Conversation".into()),
                    participants: vec![],
                    last_message_at: Utc::now(),
                    unread_count: Some(0),
                    metadata: serde_json::Value::Null,
                }]
            },
            |fixture| fixture.threads.clone(),
        )
    }
}

#[async_trait]
impl MessageProvider for MockProvider {
    fn metadata(&self) -> &ProviderMetadata {
        &METADATA
    }

    fn id(&self) -> &str {
        &self.instance_id
    }

    fn forward_polling(&self) -> Option<&dyn iris_core::ForwardPolling> {
        self.fixture
            .as_ref()
            .map(|_fixture| self as &dyn iris_core::ForwardPolling)
    }

    async fn list_threads(&self, limit: Option<u32>, filter: &ThreadFilter) -> Result<Vec<Thread>> {
        let mut threads: Vec<_> = self
            .all_threads()
            .into_iter()
            .filter(|thread| filter.matches_thread(thread))
            .collect();
        if let Some(limit) = limit {
            threads.truncate(limit as usize);
        }
        self.record(
            AuditAction::Normalize,
            None,
            json!({ "operation": "list_threads", "count": threads.len() }),
        )
        .await?;
        Ok(threads)
    }

    async fn acquisition_threads(&self) -> Result<Vec<Thread>> {
        let threads = self.all_threads();
        self.record(
            AuditAction::Normalize,
            None,
            json!({ "operation": "owner_acquisition", "count": threads.len() }),
        )
        .await?;
        Ok(threads)
    }

    async fn list_messages(
        &self,
        thread_id: &str,
        before: Option<chrono::DateTime<Utc>>,
        limit: Option<u32>,
    ) -> Result<Vec<Message>> {
        let messages = match &self.fixture {
            Some(fixture) => {
                if !fixture
                    .threads
                    .iter()
                    .any(|thread| thread.id.to_string() == thread_id)
                {
                    return Err(IrisError::NotFound(format!(
                        "thread not found: {thread_id}"
                    )));
                }
                fixture
                    .messages
                    .iter()
                    .filter(|message| message.thread_id.to_string() == thread_id)
                    .filter(|message| before.is_none_or(|before| message.timestamp < before))
                    .cloned()
                    .collect()
            }
            None => vec![Message {
                id: Uuid::new_v4(),
                thread_id: Uuid::new_v4(),
                source: "mock".into(),
                source_id: format!("{thread_id}-msg-1"),
                sender: Contact {
                    id: Uuid::new_v4(),
                    source: "mock".into(),
                    provider_instance: None,
                    source_id: "user-1".into(),
                    display_name: Some("Test User".into()),
                    avatar_url: None,
                    metadata: serde_json::Value::Null,
                },
                kind: MessageKind::Text,
                body: "Hello from the mock provider!".into(),
                attachments: vec![],
                timestamp: Utc::now(),
                is_outbound: false,
                metadata: serde_json::Value::Null,
            }],
        };
        let messages: Vec<_> = messages
            .into_iter()
            .take(limit.unwrap_or(50) as usize)
            .collect();
        self.record(
            AuditAction::Normalize,
            Some(thread_id.to_owned()),
            json!({ "operation": "list_messages", "count": messages.len() }),
        )
        .await?;
        Ok(messages)
    }

    async fn list_contacts(&self, limit: Option<u32>) -> Result<Vec<Contact>> {
        let contacts = self.fixture.as_ref().map_or_else(
            || {
                vec![Contact {
                    id: Uuid::new_v4(),
                    source: "mock".into(),
                    provider_instance: None,
                    source_id: "user-1".into(),
                    display_name: Some("Test User".into()),
                    avatar_url: None,
                    metadata: serde_json::Value::Null,
                }]
            },
            |fixture| fixture.contacts.clone(),
        );
        let contacts: Vec<_> = contacts
            .into_iter()
            .take(limit.unwrap_or(50) as usize)
            .collect();
        self.record(
            AuditAction::Normalize,
            None,
            json!({ "operation": "list_contacts", "count": contacts.len() }),
        )
        .await?;
        Ok(contacts)
    }

    async fn send_message(&self, thread_id: &str, message: &OutboundMessage) -> Result<Message> {
        self.send_message_outcome(thread_id, message)
            .await
            .into_public_message(METADATA.id)
    }

    async fn send_message_outcome(
        &self,
        thread_id: &str,
        message: &OutboundMessage,
    ) -> SendMessageOutcome {
        if let Err(error) = enforce_capability(message, METADATA.id, true) {
            return SendMessageOutcome::Rejected(error);
        }
        let resolved = match resolve_attachments(message, self.store.as_ref()).await {
            Ok(resolved) => resolved,
            Err(error) => return SendMessageOutcome::Rejected(error),
        };
        if self.send_mode == MockSendMode::Ambiguous {
            return SendMessageOutcome::Ambiguous {
                reason: "mock provider could not establish the external outcome".to_owned(),
                reconciliation_occurrence: self.occurrence_override.clone(),
            };
        }

        let occurrence = self
            .occurrence_override
            .clone()
            .unwrap_or_else(|| format!("{thread_id}-sent-{}", self.next_sequence()));
        let timestamp = self.send_timestamp.unwrap_or_else(Utc::now);
        let sent = Self::sent_message(message, &resolved, &occurrence, timestamp);
        let attachment_summaries = iris_core::outbound::audit_summaries(&resolved);
        let audit_metadata = json!({
            "operation": "send_message",
            "message_id": sent.source_id,
            "attachment_count": message.attachments.len(),
            "attachments": attachment_summaries,
        });

        if self.send_mode == MockSendMode::Accepted {
            let audit_failure = self
                .record(
                    AuditAction::Send,
                    Some(thread_id.to_owned()),
                    audit_metadata,
                )
                .await
                .err()
                .map(|error| error.to_string());
            self.record_outbound(thread_id, message, resolved);
            return SendMessageOutcome::Accepted {
                messages: vec![sent],
                audit_failure,
            };
        }

        // Scripted accepted-prefix fixtures: the first attachment request is
        // accepted, the later request is rejected or ambiguous.
        if resolved.is_empty() {
            return SendMessageOutcome::Rejected(IrisError::Provider {
                provider: METADATA.id.to_owned(),
                message: "mock accepted-prefix mode requires at least one attachment".to_owned(),
            });
        }
        let prefix_occurrence = format!("{occurrence}-prefix");
        let prefix = Self::sent_message(message, &resolved[..1], &prefix_occurrence, timestamp);
        let _ = self
            .record(
                AuditAction::Send,
                Some(thread_id.to_owned()),
                json!({
                    "operation": "send_message",
                    "outcome": "partial_dispatch",
                    "attachment_count": 1,
                }),
            )
            .await;
        self.record_outbound(thread_id, message, resolved[..1].to_vec());
        let later = match self.send_mode {
            MockSendMode::AcceptedPrefixThenRejected => {
                SendLaterFailure::Rejected(IrisError::Provider {
                    provider: METADATA.id.to_owned(),
                    message: "mock later request was rejected".to_owned(),
                })
            }
            MockSendMode::AcceptedPrefixThenAmbiguous => SendLaterFailure::Ambiguous {
                reason: "mock later request outcome is unknown".to_owned(),
                reconciliation_occurrence: Some(format!("{occurrence}-later")),
            },
            MockSendMode::Accepted | MockSendMode::Ambiguous => {
                unreachable!("prefix modes only")
            }
        };
        SendMessageOutcome::Partial {
            accepted: vec![prefix],
            later,
        }
    }
}

impl MockProvider {
    fn sent_message(
        message: &OutboundMessage,
        resolved: &[ResolvedAttachment],
        occurrence: &str,
        timestamp: chrono::DateTime<Utc>,
    ) -> Message {
        Message {
            id: Uuid::new_v4(),
            thread_id: Uuid::new_v4(),
            source: "mock".into(),
            source_id: occurrence.to_owned(),
            sender: Contact {
                id: Uuid::new_v4(),
                source: "mock".into(),
                provider_instance: None,
                source_id: "self".into(),
                display_name: Some("You".into()),
                avatar_url: None,
                metadata: serde_json::Value::Null,
            },
            kind: MessageKind::Text,
            body: message.body.clone(),
            attachments: resolved
                .iter()
                .map(|attachment| iris_core::Attachment {
                    id: Uuid::new_v4(),
                    mime_type: attachment.mime_type.clone(),
                    url: String::new(),
                    filename: attachment.filename.clone(),
                    size: Some(attachment.bytes.len() as u64),
                })
                .collect(),
            timestamp,
            is_outbound: true,
            metadata: serde_json::Value::Null,
        }
    }

    fn record_outbound(
        &self,
        thread_id: &str,
        message: &OutboundMessage,
        resolved: Vec<ResolvedAttachment>,
    ) {
        if let Ok(mut outbound) = self.outbound.lock() {
            outbound.push(RecordedSend {
                thread_id: thread_id.to_owned(),
                body: message.body.clone(),
                subject: message.subject.clone(),
                html: message.html.clone(),
                attachments: resolved,
            });
        }
    }
}

#[allow(clippy::needless_pass_by_value)]
fn _ensure_error_variant_exists() -> IrisError {
    IrisError::ProviderNotFound("unused".into())
}

/// Build the deterministic synthetic fixture used by cross-surface tests.
///
/// Values depend only on the configured instance id, source and the id
/// namespace, so independent processes (the compiled CLI, an stdio MCP server
/// and the HTTP runtime) produce exactly the same ids, timestamps and ordering.
fn fixture_data(instance_id: &str, source: &str, id_namespace: &str) -> FixtureData {
    let mut contacts = Vec::new();
    for index in 0..3_u32 {
        let id = Uuid::new_v5(
            &Uuid::NAMESPACE_OID,
            format!("iris-live-list-fixture:{id_namespace}:contact:{index}").as_bytes(),
        );
        contacts.push(Contact {
            id,
            source: source.to_owned(),
            provider_instance: Some(instance_id.to_owned()),
            source_id: format!("{instance_id}-contact-{index}"),
            display_name: Some(format!("Contact {index} {instance_id}")),
            avatar_url: None,
            metadata: serde_json::Value::Null,
        });
    }

    let mut threads = Vec::new();
    let mut messages = Vec::new();
    for (thread_index, day) in [16_u32, 15, 14].into_iter().enumerate() {
        let thread_id = Uuid::new_v5(
            &Uuid::NAMESPACE_OID,
            format!("iris-live-list-fixture:{id_namespace}:thread:{thread_index}").as_bytes(),
        );
        let thread_time = Utc
            .with_ymd_and_hms(2026, 7, day, 12, 0, 0)
            .single()
            .expect("fixture timestamp is valid");
        threads.push(Thread {
            id: thread_id,
            source: source.to_owned(),
            provider_instance: Some(instance_id.to_owned()),
            source_id: format!("{instance_id}-thread-{thread_index}"),
            title: Some(format!("Thread {thread_index} {instance_id}")),
            participants: vec![contacts[0].clone()],
            last_message_at: thread_time,
            unread_count: None,
            metadata: serde_json::Value::Null,
        });
        let message_namespace = if id_namespace == instance_id {
            instance_id.to_owned()
        } else {
            format!("{id_namespace}:{instance_id}")
        };
        for message_index in 0..3_u32 {
            let message_id = Uuid::new_v5(
                &Uuid::NAMESPACE_OID,
                format!(
                    "iris-live-list-fixture:{message_namespace}:thread:{thread_index}:message:{message_index}"
                )
                .as_bytes(),
            );
            messages.push(Message {
                id: message_id,
                thread_id,
                source: source.to_owned(),
                source_id: format!("{instance_id}-thread-{thread_index}-message-{message_index}"),
                sender: contacts[0].clone(),
                kind: MessageKind::Text,
                body: format!("{instance_id} thread {thread_index} message {message_index}"),
                attachments: Vec::new(),
                timestamp: thread_time - chrono::Duration::hours(3 - i64::from(message_index)),
                is_outbound: false,
                metadata: serde_json::Value::Null,
            });
        }
    }

    FixtureData {
        threads,
        contacts,
        messages,
    }
}

/// Format one deterministic mock source position.
fn format_mock_position(index: Option<usize>) -> String {
    index.map_or_else(|| "v1:none".to_owned(), |index| format!("v1:{index}"))
}

/// Parse one deterministic mock source position.
fn parse_mock_position(position: &str) -> Result<Option<usize>> {
    let Some(raw) = position.strip_prefix("v1:") else {
        return Err(IrisError::Provider {
            provider: METADATA.id.to_owned(),
            message: "mock forward position has an unsupported version".to_owned(),
        });
    };
    if raw == "none" {
        return Ok(None);
    }
    raw.parse::<usize>()
        .map(Some)
        .map_err(|_| IrisError::Provider {
            provider: METADATA.id.to_owned(),
            message: "mock forward position is malformed".to_owned(),
        })
}

fn sorted_fixture_messages(fixture: &FixtureData) -> Vec<&Message> {
    let mut messages: Vec<&Message> = fixture.messages.iter().collect();
    messages.sort_by(|left, right| {
        left.timestamp
            .cmp(&right.timestamp)
            .then_with(|| left.id.cmp(&right.id))
    });
    messages
}

#[async_trait]
impl iris_core::ForwardPolling for MockProvider {
    async fn poll_messages(
        &self,
        thread_id: &str,
        since: Option<&str>,
        limit: u32,
    ) -> Result<iris_core::ForwardPollPage<Message>> {
        let fixture = self.fixture.as_ref().ok_or_else(|| IrisError::Provider {
            provider: METADATA.id.to_owned(),
            message: "mock forward polling requires the deterministic fixture".to_owned(),
        })?;
        if !fixture
            .threads
            .iter()
            .any(|thread| thread.id.to_string() == thread_id)
        {
            return Err(IrisError::NotFound(format!(
                "thread not found: {thread_id}"
            )));
        }
        let messages: Vec<&Message> = sorted_fixture_messages(fixture)
            .into_iter()
            .filter(|message| message.thread_id.to_string() == thread_id)
            .collect();
        let Some(since) = since else {
            let checkpoint = messages.len().checked_sub(1);
            return Ok(iris_core::ForwardPollPage {
                items: Vec::new(),
                next_since: format_mock_position(checkpoint),
            });
        };
        let start = parse_mock_position(since)?.map_or(0, |index| index.saturating_add(1));
        if start >= messages.len() {
            return Ok(iris_core::ForwardPollPage {
                items: Vec::new(),
                next_since: since.to_owned(),
            });
        }
        let items: Vec<Message> = messages[start..]
            .iter()
            .take(limit as usize)
            .map(|message| (*message).clone())
            .collect();
        let last = start + items.len() - 1;
        Ok(iris_core::ForwardPollPage {
            items,
            next_since: format_mock_position(Some(last)),
        })
    }

    async fn poll_threads(
        &self,
        since: Option<&str>,
        limit: u32,
    ) -> Result<iris_core::ForwardPollPage<Thread>> {
        let fixture = self.fixture.as_ref().ok_or_else(|| IrisError::Provider {
            provider: METADATA.id.to_owned(),
            message: "mock forward polling requires the deterministic fixture".to_owned(),
        })?;
        let messages = sorted_fixture_messages(fixture);
        let Some(since) = since else {
            let checkpoint = messages.len().checked_sub(1);
            return Ok(iris_core::ForwardPollPage {
                items: Vec::new(),
                next_since: format_mock_position(checkpoint),
            });
        };
        let start = parse_mock_position(since)?.map_or(0, |index| index.saturating_add(1));
        if start >= messages.len() {
            return Ok(iris_core::ForwardPollPage {
                items: Vec::new(),
                next_since: since.to_owned(),
            });
        }
        let mut items = Vec::new();
        let mut last = start;
        for (offset, message) in messages[start..].iter().enumerate() {
            let Some(thread) = fixture
                .threads
                .iter()
                .find(|thread| thread.id == message.thread_id)
            else {
                return Err(IrisError::Provider {
                    provider: METADATA.id.to_owned(),
                    message: "fixture message references an unknown thread".to_owned(),
                });
            };
            items.push(thread.clone());
            last = start + offset;
            if items.len() >= limit as usize {
                break;
            }
        }
        Ok(iris_core::ForwardPollPage {
            items,
            next_since: format_mock_position(Some(last)),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use iris_core::{AuditEntry, AuditFilter, OutboundAttachment};

    use super::*;

    #[derive(Debug, Default)]
    struct RecordingAuditLog(Mutex<Vec<AuditEvent>>);

    #[async_trait]
    impl AuditLog for RecordingAuditLog {
        async fn record(&self, event: AuditEvent) -> iris_core::Result<AuditEntry> {
            self.0.lock().expect("audit lock").push(event.clone());
            Ok(AuditEntry {
                id: Uuid::new_v4(),
                event,
                prev_hash: None,
                self_hash: "test".into(),
            })
        }

        async fn record_once(
            &self,
            provider: &str,
            source_id: &str,
            event: AuditEvent,
        ) -> iris_core::Result<iris_core::RecordOutcome> {
            let duplicate = {
                let events = self.0.lock().expect("audit lock");
                events.iter().any(|entry| {
                    entry.provider == provider && entry.source_id.as_deref() == Some(source_id)
                })
            };
            if duplicate {
                return Ok(iris_core::RecordOutcome::AlreadyRecorded);
            }
            self.0.lock().expect("audit lock").push(event);
            Ok(iris_core::RecordOutcome::Inserted)
        }

        async fn query(&self, _filter: &AuditFilter) -> iris_core::Result<Vec<AuditEntry>> {
            Ok(Vec::new())
        }

        async fn verify_chain(&self) -> iris_core::Result<bool> {
            Ok(true)
        }
    }

    #[tokio::test]
    async fn audit_records_operation_metadata_without_message_body() {
        let audit = Arc::new(RecordingAuditLog::default());
        let provider = MockProvider::with_audit(audit.clone());

        provider
            .send_message(
                "thread-1",
                &OutboundMessage::text("this must not be audited"),
            )
            .await
            .expect("send succeeds");

        let events = audit.0.lock().expect("audit lock");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].action, AuditAction::Send);
        assert_eq!(events[0].source_id.as_deref(), Some("thread-1"));
        assert_eq!(events[0].metadata["operation"], "send_message");
        assert!(
            !events[0]
                .metadata
                .to_string()
                .contains("this must not be audited")
        );
        drop(events);
    }

    #[derive(Debug)]
    struct FixedStore(std::collections::HashMap<Uuid, iris_core::AttachmentContent>);

    #[async_trait::async_trait]
    impl iris_core::AttachmentStore for FixedStore {
        async fn store(
            &self,
            _content: iris_core::AttachmentContent,
        ) -> iris_core::Result<iris_core::AttachmentRef> {
            Err(IrisError::Storage("read-only test store".to_owned()))
        }

        async fn get(&self, id: &Uuid) -> iris_core::Result<iris_core::AttachmentContent> {
            self.0
                .get(id)
                .cloned()
                .ok_or_else(|| IrisError::NotFound(format!("attachment {id} not found")))
        }

        async fn delete(&self, _id: &Uuid) -> iris_core::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn mock_records_complete_outbound_message_with_attachments() {
        let stored_id = Uuid::new_v4();
        let mut entries = std::collections::HashMap::new();
        entries.insert(
            stored_id,
            iris_core::AttachmentContent {
                mime_type: "text/plain".to_owned(),
                filename: Some("stored.txt".to_owned()),
                bytes: b"stored-bytes".to_vec(),
            },
        );
        let provider = MockProvider::new().with_store(Arc::new(FixedStore(entries)));

        provider
            .send_message(
                "thread-7",
                &OutboundMessage {
                    body: "see files".to_owned(),
                    subject: None,
                    html: None,
                    attachments: vec![
                        OutboundAttachment::Bytes {
                            mime_type: "image/png".to_owned(),
                            filename: Some("inline.png".to_owned()),
                            bytes: vec![1, 2, 3],
                        },
                        OutboundAttachment::Stored(stored_id),
                    ],
                },
            )
            .await
            .expect("send succeeds");

        let sends = provider.recorded_sends().expect("records readable");
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].thread_id, "thread-7");
        assert_eq!(sends[0].body, "see files");
        assert_eq!(sends[0].attachments.len(), 2);
        assert_eq!(
            sends[0].attachments[0].filename.as_deref(),
            Some("inline.png")
        );
        assert_eq!(sends[0].attachments[0].bytes, vec![1, 2, 3]);
        assert_eq!(
            sends[0].attachments[1].filename.as_deref(),
            Some("stored.txt")
        );
        assert_eq!(sends[0].attachments[1].bytes, b"stored-bytes".to_vec());

        // The returned message mirrors the resolved attachments.
        let message = provider
            .send_message("thread-7", &OutboundMessage::text("plain"))
            .await
            .expect("text send succeeds");
        assert_eq!(message.attachments, [] as [iris_core::Attachment; 0]);
        assert_eq!(
            provider.recorded_sends().expect("records readable").len(),
            2
        );
    }

    #[tokio::test]
    async fn mock_without_store_rejects_stored_references() {
        let provider = MockProvider::new();
        let error = provider
            .send_message(
                "thread-1",
                &OutboundMessage {
                    body: String::new(),
                    subject: None,
                    html: None,
                    attachments: vec![OutboundAttachment::Stored(Uuid::new_v4())],
                },
            )
            .await
            .expect_err("stored reference without store must fail");
        assert!(
            matches!(error, IrisError::Config(ref message) if message.contains("no attachment store")),
            "unexpected error: {error:?}"
        );
        assert!(
            provider
                .recorded_sends()
                .expect("records readable")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn mock_without_store_accepts_inline_attachments() {
        let provider = MockProvider::new();
        provider
            .send_message(
                "thread-2",
                &OutboundMessage {
                    body: "inline only".to_owned(),
                    subject: None,
                    html: None,
                    attachments: vec![OutboundAttachment::Bytes {
                        mime_type: "image/png".to_owned(),
                        filename: Some("inline.png".to_owned()),
                        bytes: vec![9, 9, 9],
                    }],
                },
            )
            .await
            .expect("inline attachments resolve without a store");

        let sends = provider.recorded_sends().expect("records readable");
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].attachments.len(), 1);
        assert_eq!(sends[0].attachments[0].bytes, vec![9, 9, 9]);
    }
}
