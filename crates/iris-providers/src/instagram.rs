//! Instagram provider backed by the Meta Graph API.
//!
//! The provider is token-configured: it authenticates with one long-lived
//! Instagram Graph API access token and has no OAuth flow. It normalizes
//! conversations into Iris threads, conversation messages into the core model,
//! and conversation participants into contacts, and it sends text direct
//! messages through the graph `messages` edge.
//!
//! Media attachments are surfaced with their Graph API URLs; this slice does
//! not download or persist attachment bytes and does not advertise
//! `SendAttachments`. Story replies are represented as [`MessageKind::Text`]
//! messages whose `metadata` retains the original `reply_to` payload, because
//! the core model has no dedicated story-reply kind. Every attachment's raw
//! Graph type is retained in the message `metadata` (`attachment_types`);
//! kinds without a core equivalent (for example shares or story mentions) map
//! to [`MessageKind::Unknown`].
//!
//! The account id defaults to the Graph `me` alias and is resolved once to the
//! numeric id through `GET /me?fields=id`, so a single long-lived access token
//! is enough for outbound classification, contact filtering and sends.
//!
//! Pagination is deliberately bounded: each call reads at most one page capped
//! by the caller's `limit`, and the provider never backfills history on its
//! own.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use iris_core::model::Attachment;
use iris_core::outbound::enforce_capability;
use iris_core::{
    AuditAction, AuditEvent, AuditLog, Contact, IrisError, Message, MessageKind, MessageProvider,
    OutboundMessage, ProviderCapability, ProviderMetadata, Result, SendMessageOutcome, Thread,
    ThreadFilter,
};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::sync::OnceCell;
use uuid::Uuid;

const PROVIDER_ID: &str = "instagram";
const DEFAULT_BASE_URL: &str = "https://graph.facebook.com/v23.0";
const DEFAULT_ACCOUNT: &str = "me";
const DEFAULT_LIMIT: u32 = 50;
const MAX_LIMIT: u32 = 100;
const CONVERSATION_FIELDS: &str = "id,updated_time,participants,unread_count,message_count";
const MESSAGE_FIELDS: &str = "id,created_time,from,to,message,attachments,reply_to";
const RATE_LIMIT_CODES: &[i64] = &[4, 17, 32, 613, 80004];
const UUID_NAMESPACE: Uuid = Uuid::from_u128(0x6e6c_4e12_1a7d_4a3c_8b53_8914_42f3_0004);

const METADATA: ProviderMetadata = ProviderMetadata {
    id: PROVIDER_ID,
    name: "Instagram",
    capabilities: &[
        ProviderCapability::ListMessages,
        ProviderCapability::SendMessages,
        ProviderCapability::ListThreads,
        ProviderCapability::ListContacts,
    ],
};

/// Instagram provider backed by the Meta Graph API.
///
/// The access token authenticates through the `Authorization` header and is
/// deliberately absent from `Debug` output: the manual impl prints a fixed
/// placeholder instead of the secret.
#[derive(Clone)]
pub struct InstagramProvider {
    client: reqwest::Client,
    base_url: String,
    access_token: String,
    account: String,
    resolved_account: Arc<OnceCell<String>>,
    audit: Option<Arc<dyn AuditLog>>,
}

impl std::fmt::Debug for InstagramProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InstagramProvider")
            .field("base_url", &self.base_url)
            .field("access_token", &"<redacted>")
            .field("account", &self.account)
            .finish_non_exhaustive()
    }
}

/// One failed Graph send request, classified at the dispatch boundary.
///
/// A 4xx Graph response is an authoritative refusal; a 5xx response or an
/// unobserved transport/decode failure cannot establish non-acceptance.
#[derive(Debug)]
enum GraphSendError {
    /// The server explicitly refused the request; nothing was accepted.
    Rejected(IrisError),
    /// The request may have been dispatched but its outcome is unknown.
    Ambiguous(IrisError),
}

impl InstagramProvider {
    /// Create an Instagram provider for the authenticated account.
    ///
    /// The graph path defaults to `me`, which the provider resolves once to the
    /// numeric account id through `GET /me?fields=id`, so a single long-lived
    /// access token is sufficient for the common single-account deployment. Use
    /// [`with_account`](Self::with_account) to pin an explicit account id.
    pub fn new(access_token: impl Into<String>) -> Result<Self> {
        Self::with_base_url(access_token, DEFAULT_BASE_URL)
    }

    /// Create an Instagram provider with an explicit graph base URL.
    ///
    /// The base URL selects the Graph API version, for example
    /// `https://graph.facebook.com/v23.0`, and can point at a local mock in
    /// tests. A trailing slash is ignored.
    pub fn with_base_url(
        access_token: impl Into<String>,
        base_url: impl Into<String>,
    ) -> Result<Self> {
        let access_token = access_token.into();
        if access_token.trim().is_empty() {
            return Err(IrisError::Config(
                "instagram access_token is required".into(),
            ));
        }
        let base_url = base_url.into();
        let base_url = base_url.trim_end_matches('/');
        if base_url.is_empty() {
            return Err(IrisError::Config(
                "instagram base_url cannot be empty".into(),
            ));
        }
        Ok(Self {
            client: reqwest::Client::new(),
            base_url: base_url.to_owned(),
            access_token,
            account: DEFAULT_ACCOUNT.to_owned(),
            resolved_account: Arc::new(OnceCell::new()),
            audit: None,
        })
    }

    /// Pin the Instagram professional account id used in graph paths.
    ///
    /// Blank values and the `me` alias leave the default account in place; the
    /// alias is resolved once through `GET /me?fields=id` on first use. A
    /// numeric id is used directly.
    #[must_use]
    pub fn with_account(mut self, ig_user_id: impl Into<String>) -> Self {
        let ig_user_id = ig_user_id.into();
        let ig_user_id = ig_user_id.trim();
        if !ig_user_id.is_empty() && ig_user_id != DEFAULT_ACCOUNT {
            ig_user_id.clone_into(&mut self.account);
            self.resolved_account = Arc::new(OnceCell::from(self.account.clone()));
        }
        self
    }

    /// Attach an audit sink for non-secret operation metadata.
    #[must_use]
    pub fn with_audit(mut self, audit: Arc<dyn AuditLog>) -> Self {
        self.audit = Some(audit);
        self
    }

    /// Build from resolved provider credentials.
    ///
    /// `access_token` is required (`token` is accepted as an alias); `ig_user_id`
    /// and `base_url` are optional.
    pub fn from_credentials(credentials: &BTreeMap<String, String>) -> Result<Self> {
        let token = credentials
            .get("access_token")
            .or_else(|| credentials.get("token"))
            .ok_or_else(|| {
                IrisError::Config("instagram credentials.access_token is required".into())
            })?;
        let base_url = credentials
            .get("base_url")
            .map_or(DEFAULT_BASE_URL, String::as_str);
        let provider = Self::with_base_url(token.clone(), base_url)?;
        let Some(account) = credentials.get("ig_user_id") else {
            return Ok(provider);
        };
        if account.trim().is_empty() {
            return Err(IrisError::Config(
                "instagram credentials.ig_user_id cannot be blank".into(),
            ));
        }
        Ok(provider.with_account(account.clone()))
    }

    /// Record one content-free audit event, when a sink is attached.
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
                    provider: PROVIDER_ID.into(),
                    source_id,
                    timestamp: Utc::now(),
                    metadata,
                    caller: None,
                })
                .await?;
        }
        Ok(())
    }

    fn url(&self, path: &str) -> String {
        format!("{}/{}", self.base_url, path.trim_start_matches('/'))
    }

    /// Describe a `reqwest` failure without the request URL.
    ///
    /// The access token is sent in the `Authorization` header, never in the
    /// URL, but a `reqwest` error's Display still includes the request URL.
    /// [`reqwest::Error::without_url`] removes it; the source chain is appended
    /// because `reqwest`'s own Display omits the underlying cause. `operation`
    /// names the failed Graph call so the error still says what failed.
    fn reqwest_error_text(operation: &str, error: reqwest::Error) -> String {
        let error = error.without_url();
        let mut text = format!("instagram {operation} failed: {error}");
        let mut source = std::error::Error::source(&error);
        while let Some(cause) = source {
            text.push_str(": ");
            text.push_str(&cause.to_string());
            source = cause.source();
        }
        text
    }

    /// Issue one authenticated Graph `GET` request and decode its body.
    ///
    /// The access token travels in the `Authorization: Bearer` header, so no
    /// URL or query string built by this provider carries it.
    async fn get<T: DeserializeOwned>(&self, path: &str, query: &[(&str, String)]) -> Result<T> {
        let operation = format!("GET {path}");
        let response = self
            .client
            .get(self.url(path))
            .bearer_auth(&self.access_token)
            .query(query)
            .send()
            .await
            .map_err(|error| IrisError::Transport(Self::reqwest_error_text(&operation, error)))?;
        self.decode(response, &operation).await
    }

    /// Issue one authenticated Graph `POST` request for the send path.
    ///
    /// A Graph 4xx response is an explicit refusal: the server received and
    /// refused the request, so no message was accepted. A 5xx response, a
    /// response-body read failure or an undecodable success body cannot
    /// establish non-acceptance and stays ambiguous.
    async fn post_send<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &Value,
    ) -> std::result::Result<T, GraphSendError> {
        let operation = format!("POST {path}");
        let response = self
            .client
            .post(self.url(path))
            .bearer_auth(&self.access_token)
            .json(body)
            .send()
            .await
            .map_err(|error| {
                GraphSendError::Ambiguous(IrisError::Transport(Self::reqwest_error_text(
                    &operation, error,
                )))
            })?;
        let status = response.status();
        let bytes = response.bytes().await.map_err(|error| {
            GraphSendError::Ambiguous(IrisError::Transport(Self::reqwest_error_text(
                &operation, error,
            )))
        })?;
        if !status.is_success() {
            let error = graph_error(status, &bytes);
            return Err(if status.is_client_error() {
                GraphSendError::Rejected(error)
            } else {
                GraphSendError::Ambiguous(error)
            });
        }
        serde_json::from_slice(&bytes)
            .map_err(|error| GraphSendError::Ambiguous(IrisError::Serialization(error.to_string())))
    }

    /// Decode a Graph response, mapping error payloads to provider failures.
    async fn decode<T: DeserializeOwned>(
        &self,
        response: reqwest::Response,
        operation: &str,
    ) -> Result<T> {
        let status = response.status();
        let bytes = response
            .bytes()
            .await
            .map_err(|error| IrisError::Transport(Self::reqwest_error_text(operation, error)))?;
        if !status.is_success() {
            return Err(graph_error(status, &bytes));
        }
        serde_json::from_slice(&bytes).map_err(|error| IrisError::Serialization(error.to_string()))
    }

    /// Read one bounded page of conversations for the configured account.
    async fn conversations(&self, limit: u32) -> Result<Vec<GraphConversation>> {
        let page: GraphList<GraphConversation> = self
            .get(
                &format!("{}/conversations", self.account),
                &[
                    ("fields", CONVERSATION_FIELDS.to_owned()),
                    ("limit", limit.to_string()),
                ],
            )
            .await?;
        Ok(page.data)
    }

    /// Resolve the configured account to the numeric Graph account id.
    ///
    /// An explicit `ig_user_id` is used as is. The default `me` alias is
    /// resolved once through `GET /me?fields=id` and cached on the provider.
    async fn resolve_account_id(&self) -> Result<&str> {
        if self.account != DEFAULT_ACCOUNT {
            return Ok(self.account.as_str());
        }
        self.resolved_account
            .get_or_try_init(|| async {
                let account: GraphAccount = self
                    .get(DEFAULT_ACCOUNT, &[("fields", "id".to_owned())])
                    .await?;
                if account.id.trim().is_empty() {
                    return Err(IrisError::Serialization(
                        "instagram /me response has no account id".into(),
                    ));
                }
                Ok(account.id)
            })
            .await
            .map(String::as_str)
    }

    /// Resolve an Iris thread id or raw conversation id to a Graph conversation id.
    async fn conversation_id_for(&self, thread_id: &str) -> Result<String> {
        let Ok(thread_uuid) = Uuid::parse_str(thread_id) else {
            return Ok(thread_id.to_owned());
        };
        for conversation in self.conversations(MAX_LIMIT).await? {
            if thread_uuid_for(&conversation.id) == thread_uuid {
                return Ok(conversation.id);
            }
        }
        Err(IrisError::NotFound(format!(
            "instagram thread not found: {thread_id}"
        )))
    }

    fn contact_from_participant(participant: &GraphParticipant) -> Contact {
        Contact {
            id: contact_uuid(&participant.id),
            source: PROVIDER_ID.into(),
            provider_instance: None,
            source_id: participant.id.clone(),
            display_name: participant
                .name
                .clone()
                .or_else(|| participant.username.clone()),
            avatar_url: None,
            metadata: json!({ "username": participant.username }),
        }
    }

    fn thread_from_conversation(conversation: &GraphConversation, account: &str) -> Result<Thread> {
        let participants: Vec<Contact> = conversation
            .participants
            .as_ref()
            .map_or(&[][..], |participants| participants.data.as_slice())
            .iter()
            .map(Self::contact_from_participant)
            .collect();
        let updated_time = conversation.updated_time.as_deref().ok_or_else(|| {
            IrisError::Serialization(format!(
                "instagram conversation {} has no updated_time",
                conversation.id
            ))
        })?;
        let last_message_at = parse_graph_time(updated_time, "conversation updated_time")?;
        Ok(Thread {
            id: thread_uuid_for(&conversation.id),
            source: PROVIDER_ID.into(),
            provider_instance: None,
            source_id: conversation.id.clone(),
            title: thread_title(&participants, account),
            participants,
            last_message_at,
            unread_count: conversation.unread_count,
            metadata: json!({
                "conversation_id": conversation.id,
                "message_count": conversation.message_count,
            }),
        })
    }

    fn message_from_graph(
        conversation_id: &str,
        message: &GraphMessage,
        account: &str,
    ) -> Result<Message> {
        let created_time = message.created_time.as_deref().ok_or_else(|| {
            IrisError::Serialization(format!(
                "instagram message {} has no created_time",
                message.id
            ))
        })?;
        let timestamp = parse_graph_time(created_time, "message created_time")?;
        let sender = message.sender.as_ref().map_or_else(
            || Contact {
                id: contact_uuid(&format!("unknown:{}", message.id)),
                source: PROVIDER_ID.into(),
                provider_instance: None,
                source_id: "unknown".to_owned(),
                display_name: None,
                avatar_url: None,
                metadata: Value::Null,
            },
            Self::contact_from_participant,
        );
        let is_outbound = message
            .sender
            .as_ref()
            .is_some_and(|sender| sender.id == account);
        let (kind, attachments, attachment_types) = normalized_content(message);
        let mut metadata = serde_json::Map::new();
        metadata.insert("conversation_id".to_owned(), json!(conversation_id));
        if let Some(reply_to) = &message.reply_to {
            metadata.insert("reply_to".to_owned(), reply_to.clone());
        }
        if !attachment_types.is_empty() {
            metadata.insert("attachment_types".to_owned(), json!(attachment_types));
        }
        if let Some(recipients) = &message.to {
            metadata.insert(
                "recipients".to_owned(),
                json!(
                    recipients
                        .data
                        .iter()
                        .map(|participant| participant.id.clone())
                        .collect::<Vec<_>>()
                ),
            );
        }
        Ok(Message {
            id: message_uuid(&message.id),
            thread_id: thread_uuid_for(conversation_id),
            source: PROVIDER_ID.into(),
            source_id: message.id.clone(),
            sender,
            kind,
            body: message.message.clone().unwrap_or_default(),
            attachments,
            timestamp,
            is_outbound,
            metadata: Value::Object(metadata),
        })
    }

    /// Resolve a send target into a recipient IGSID and its conversation.
    ///
    /// A UUID thread id is matched against the conversation listing; any other
    /// value is treated as the Graph conversation id (the thread's
    /// `source_id`).
    async fn resolve_recipient(&self, thread_id: &str) -> Result<(String, String)> {
        let account = self.resolve_account_id().await?;
        let conversation_id = self.conversation_id_for(thread_id).await?;
        let conversation: GraphConversation = self
            .get(
                &conversation_id,
                &[("fields", "id,participants".to_owned())],
            )
            .await?;
        let participants = conversation
            .participants
            .as_ref()
            .map_or(&[][..], |participants| participants.data.as_slice());
        let candidates: Vec<&GraphParticipant> = participants
            .iter()
            .filter(|participant| participant.id != account)
            .collect();
        let recipient = match candidates.as_slice() {
            [recipient] => recipient.id.clone(),
            _ => {
                return Err(IrisError::Config(
                    "instagram conversation does not resolve to exactly one recipient; \
                     configure ig_user_id or send from the account's side"
                        .into(),
                ));
            }
        };
        Ok((recipient, conversation_id))
    }
}

#[async_trait]
impl MessageProvider for InstagramProvider {
    fn metadata(&self) -> &ProviderMetadata {
        &METADATA
    }

    async fn list_threads(&self, limit: Option<u32>, filter: &ThreadFilter) -> Result<Vec<Thread>> {
        let limit = effective_limit(limit);
        let account = self.resolve_account_id().await?;
        // Filters run over the whole conversation page before the output
        // limit truncates it; an unfiltered call keeps the historical page.
        let fetch_limit = if filter.is_empty() { limit } else { MAX_LIMIT };
        let mut threads: Vec<Thread> = self
            .conversations(fetch_limit)
            .await?
            .iter()
            .map(|conversation| Self::thread_from_conversation(conversation, account))
            .collect::<Result<_>>()?;
        threads.retain(|thread| instagram_thread_matches(thread, filter));
        threads.sort_by_key(|thread| std::cmp::Reverse(thread.last_message_at));
        threads.truncate(limit as usize);
        self.record(
            AuditAction::Normalize,
            None,
            json!({ "operation": "list_threads", "count": threads.len() }),
        )
        .await?;
        Ok(threads)
    }

    async fn list_messages(
        &self,
        thread_id: &str,
        before: Option<DateTime<Utc>>,
        limit: Option<u32>,
    ) -> Result<Vec<Message>> {
        let limit = effective_limit(limit);
        let account = self.resolve_account_id().await?;
        let conversation_id = self.conversation_id_for(thread_id).await?;
        let page: GraphList<GraphMessage> = self
            .get(
                &format!("{conversation_id}/messages"),
                &[
                    ("fields", MESSAGE_FIELDS.to_owned()),
                    ("limit", limit.to_string()),
                ],
            )
            .await?;
        let mut messages: Vec<Message> = page
            .data
            .iter()
            .map(|message| Self::message_from_graph(&conversation_id, message, account))
            .collect::<Result<_>>()?;
        messages.retain(|message| before.is_none_or(|cursor| message.timestamp < cursor));
        messages.sort_by_key(|message| std::cmp::Reverse(message.timestamp));
        messages.truncate(limit as usize);
        messages.sort_by_key(|message| message.timestamp);
        self.record(
            AuditAction::Normalize,
            Some(thread_id.to_owned()),
            json!({ "operation": "list_messages", "count": messages.len() }),
        )
        .await?;
        Ok(messages)
    }

    async fn list_contacts(&self, limit: Option<u32>) -> Result<Vec<Contact>> {
        let limit = effective_limit(limit);
        let account = self.resolve_account_id().await?;
        let mut by_source_id = BTreeMap::<String, Contact>::new();
        for conversation in self.conversations(MAX_LIMIT).await? {
            if let Some(participants) = &conversation.participants {
                for participant in &participants.data {
                    if participant.id == account {
                        continue;
                    }
                    by_source_id
                        .entry(participant.id.clone())
                        .or_insert_with(|| Self::contact_from_participant(participant));
                }
            }
        }
        let mut contacts: Vec<Contact> = by_source_id.into_values().collect();
        contacts.truncate(limit as usize);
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
            .into_public_message(PROVIDER_ID)
    }

    async fn send_message_outcome(
        &self,
        thread_id: &str,
        message: &OutboundMessage,
    ) -> SendMessageOutcome {
        if let Err(error) = enforce_capability(message, PROVIDER_ID, false) {
            return SendMessageOutcome::Rejected(error);
        }
        let account = match self.resolve_account_id().await {
            Ok(account) => account,
            Err(error) => return SendMessageOutcome::Rejected(error),
        };
        let (recipient, conversation_id) = match self.resolve_recipient(thread_id).await {
            Ok(resolved) => resolved,
            Err(error) => return SendMessageOutcome::Rejected(error),
        };
        let body = json!({
            "recipient": { "id": recipient },
            "message": { "text": message.body },
        });
        let sent: GraphSendResponse =
            match self.post_send(&format!("{account}/messages"), &body).await {
                Ok(sent) => sent,
                Err(GraphSendError::Rejected(error)) => {
                    return SendMessageOutcome::Rejected(error);
                }
                Err(GraphSendError::Ambiguous(error)) => {
                    // A dispatched request whose response could not establish
                    // non-acceptance leaves the external outcome unresolved.
                    return SendMessageOutcome::Ambiguous {
                        reason: error.to_string(),
                        reconciliation_occurrence: None,
                    };
                }
            };
        let sent_message = Message {
            id: message_uuid(&sent.message_id),
            thread_id: thread_uuid_for(&conversation_id),
            source: PROVIDER_ID.into(),
            source_id: sent.message_id.clone(),
            sender: Contact {
                id: contact_uuid(account),
                source: PROVIDER_ID.into(),
                provider_instance: None,
                source_id: account.to_owned(),
                display_name: None,
                avatar_url: None,
                metadata: json!({ "self": true }),
            },
            kind: MessageKind::Text,
            body: message.body.clone(),
            attachments: Vec::new(),
            timestamp: Utc::now(),
            is_outbound: true,
            metadata: json!({
                "conversation_id": conversation_id,
                "recipient_id": sent.recipient_id,
            }),
        };
        let audit_failure = self
            .record(
                AuditAction::Send,
                Some(thread_id.to_owned()),
                json!({
                    "operation": "send_message",
                    "message_id": sent_message.source_id,
                    "attachment_count": 0,
                }),
            )
            .await
            .err()
            .map(|error| error.to_string());
        SendMessageOutcome::Accepted {
            messages: vec![sent_message],
            audit_failure,
        }
    }
}

/// One page of Graph nodes.
#[derive(Debug, Deserialize)]
struct GraphList<T> {
    data: Vec<T>,
}

/// One Instagram direct-message conversation.
#[derive(Debug, Deserialize)]
struct GraphConversation {
    id: String,
    #[serde(default)]
    updated_time: Option<String>,
    #[serde(default)]
    participants: Option<GraphParticipantList>,
    #[serde(default)]
    unread_count: Option<u32>,
    #[serde(default)]
    message_count: Option<u32>,
}

/// Participants attached to a conversation.
#[derive(Debug, Deserialize)]
struct GraphParticipantList {
    data: Vec<GraphParticipant>,
}

/// One Instagram user in a conversation.
#[derive(Debug, Deserialize)]
struct GraphParticipant {
    id: String,
    #[serde(default)]
    username: Option<String>,
    #[serde(default)]
    name: Option<String>,
}

/// One message on the conversation messages edge.
#[derive(Debug, Deserialize)]
struct GraphMessage {
    id: String,
    #[serde(default)]
    created_time: Option<String>,
    #[serde(default, rename = "from")]
    sender: Option<GraphParticipant>,
    #[serde(default)]
    to: Option<GraphParticipantList>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    attachments: Option<GraphAttachmentList>,
    /// Original story-reply or reaction payload, retained in message metadata.
    #[serde(default)]
    reply_to: Option<Value>,
}

/// Attachments returned on a message.
#[derive(Debug, Deserialize)]
struct GraphAttachmentList {
    data: Vec<GraphAttachment>,
}

/// One attachment object, tolerant of the Messenger and Instagram payload shapes.
#[derive(Debug, Deserialize)]
struct GraphAttachment {
    #[serde(default, rename = "type")]
    media_type: Option<String>,
    #[serde(default)]
    mime_type: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    size: Option<u64>,
    #[serde(default)]
    payload: Option<GraphMediaPayload>,
    #[serde(default)]
    image_data: Option<GraphMediaPayload>,
    #[serde(default)]
    video_data: Option<GraphMediaPayload>,
    #[serde(default)]
    audio_data: Option<GraphMediaPayload>,
    #[serde(default)]
    file_data: Option<GraphMediaPayload>,
}

impl GraphAttachment {
    fn kind_name(&self) -> Option<&str> {
        if let Some(media_type) = self.media_type.as_deref() {
            return Some(media_type);
        }
        self.mime_type.as_deref().map(|mime_type| {
            if mime_type.starts_with("image/") {
                "image"
            } else if mime_type.starts_with("video/") {
                "video"
            } else if mime_type.starts_with("audio/") {
                "audio"
            } else {
                "file"
            }
        })
    }

    fn message_kind(&self) -> MessageKind {
        match self.kind_name() {
            Some("image") => MessageKind::Image,
            Some("video") => MessageKind::Video,
            Some("audio") => MessageKind::Audio,
            Some("file") => MessageKind::File,
            _ => MessageKind::Unknown,
        }
    }

    fn default_mime_type(&self) -> &'static str {
        match self.kind_name() {
            Some("image") => "image/jpeg",
            Some("video") => "video/mp4",
            Some("audio") => "audio/mpeg",
            _ => "application/octet-stream",
        }
    }

    fn url(&self) -> Option<&str> {
        self.payload
            .as_ref()
            .and_then(|payload| payload.url.as_deref())
            .or_else(|| {
                self.image_data
                    .as_ref()
                    .and_then(|data| data.url.as_deref())
            })
            .or_else(|| {
                self.video_data
                    .as_ref()
                    .and_then(|data| data.url.as_deref())
            })
            .or_else(|| {
                self.audio_data
                    .as_ref()
                    .and_then(|data| data.url.as_deref())
            })
            .or_else(|| self.file_data.as_ref().and_then(|data| data.url.as_deref()))
    }
}

/// A media URL returned either inside `payload` or a `*_data` object.
#[derive(Debug, Deserialize)]
struct GraphMediaPayload {
    #[serde(default)]
    url: Option<String>,
}

/// Graph API error envelope.
#[derive(Debug, Deserialize)]
struct GraphErrorEnvelope {
    error: GraphErrorBody,
}

/// Error body returned by the Graph API.
#[derive(Debug, Deserialize)]
struct GraphErrorBody {
    #[serde(default)]
    message: String,
    #[serde(default)]
    code: Option<i64>,
    #[serde(default)]
    error_subcode: Option<i64>,
}

/// Successful response from the graph messages edge.
#[derive(Debug, Deserialize)]
struct GraphSendResponse {
    #[serde(default)]
    recipient_id: Option<String>,
    message_id: String,
}

/// The authenticated account returned by `GET /me`.
#[derive(Debug, Deserialize)]
struct GraphAccount {
    id: String,
}

fn effective_limit(limit: Option<u32>) -> u32 {
    match limit {
        Some(0) => 1,
        Some(limit) => limit.min(MAX_LIMIT),
        None => DEFAULT_LIMIT,
    }
}

/// Parse a Graph API timestamp, accepting RFC 3339 and Meta's `+0000` offset form.
fn parse_graph_time(value: &str, field: &str) -> Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .or_else(|_| DateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%z"))
        .map(|timestamp| timestamp.with_timezone(&Utc))
        .map_err(|error| {
            IrisError::Serialization(format!(
                "instagram {field} `{value}` is not a valid timestamp: {error}"
            ))
        })
}

/// Map a failed Graph response to an ordinary provider error.
fn graph_error(status: reqwest::StatusCode, body: &[u8]) -> IrisError {
    let parsed: Option<GraphErrorEnvelope> = serde_json::from_slice(body).ok();
    let (message, code, subcode) = parsed.map_or_else(
        || {
            (
                String::from_utf8_lossy(body)
                    .trim()
                    .chars()
                    .take(300)
                    .collect::<String>(),
                None,
                None,
            )
        },
        |envelope| {
            (
                envelope.error.message,
                envelope.error.code,
                envelope.error.error_subcode,
            )
        },
    );
    let lowercase = message.to_ascii_lowercase();
    let rate_limited = status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || code.is_some_and(|code| RATE_LIMIT_CODES.contains(&code))
        || lowercase.contains("rate limit")
        || lowercase.contains("limit reached");
    let mut detail = message;
    if let Some(code) = code {
        detail = format!("{detail} (code {code})");
    }
    if let Some(subcode) = subcode {
        detail = format!("{detail} (subcode {subcode})");
    }
    let failure = if rate_limited {
        "rate limit"
    } else {
        "API error"
    };
    IrisError::Provider {
        provider: PROVIDER_ID.into(),
        message: format!("instagram {failure}: {detail}"),
    }
}

/// Derive the normalized kind and attachments for one Graph message.
///
/// The returned type list mirrors the attachment order. Each entry is the raw
/// Graph `type` when present, or the MIME-family fallback used to choose the
/// normalized kind.
fn normalized_content(message: &GraphMessage) -> (MessageKind, Vec<Attachment>, Vec<String>) {
    let mut attachments = Vec::new();
    let mut attachment_types = Vec::new();
    if let Some(list) = &message.attachments {
        for (index, attachment) in list.data.iter().enumerate() {
            attachment_types.push(attachment.kind_name().unwrap_or("unknown").to_owned());
            attachments.push(Attachment {
                id: attachment_uuid(&message.id, index),
                mime_type: attachment
                    .mime_type
                    .clone()
                    .unwrap_or_else(|| attachment.default_mime_type().to_owned()),
                url: attachment.url().map_or_else(
                    || format!("instagram:attachment:{}:{index}", message.id),
                    ToOwned::to_owned,
                ),
                filename: attachment.name.clone(),
                size: attachment.size,
            });
        }
    }
    if let Some(first) = message
        .attachments
        .as_ref()
        .and_then(|list| list.data.first())
    {
        return (first.message_kind(), attachments, attachment_types);
    }
    let kind = if message
        .message
        .as_deref()
        .is_some_and(|body| !body.trim().is_empty())
        || message.reply_to.is_some()
    {
        MessageKind::Text
    } else {
        MessageKind::Unknown
    };
    (kind, attachments, attachment_types)
}

/// Whether a conversation thread matches the sender, recipient and text
/// filters.
///
/// The conversation listing exposes the participants (the conversation's
/// senders and recipients) and the derived title, but not per-message bodies,
/// so `from` and `to` match against the participant set and `query` matches
/// the title or any participant. All fields combine with AND and are
/// case-insensitive substring matches.
fn instagram_thread_matches(thread: &Thread, filter: &ThreadFilter) -> bool {
    let participant_matches = |needle: &str| {
        thread
            .participants
            .iter()
            .any(|contact| ThreadFilter::contact_matches(contact, needle))
    };
    if let Some(from) = filter.from.as_deref()
        && !participant_matches(from)
    {
        return false;
    }
    if let Some(to) = filter.to.as_deref()
        && !participant_matches(to)
    {
        return false;
    }
    filter.query.as_deref().is_none_or(|query| {
        thread
            .title
            .as_deref()
            .is_some_and(|title| ThreadFilter::matches_text(title, query))
            || participant_matches(query)
    })
}

/// Human-readable thread title from participants, excluding the configured account.
fn thread_title(participants: &[Contact], account: &str) -> Option<String> {
    let mut names: Vec<&str> = participants
        .iter()
        .filter(|contact| contact.source_id != account)
        .map(|contact| {
            contact
                .display_name
                .as_deref()
                .unwrap_or(contact.source_id.as_str())
        })
        .collect();
    if names.is_empty() {
        names = participants
            .iter()
            .map(|contact| contact.source_id.as_str())
            .collect();
    }
    (!names.is_empty()).then(|| names.join(", "))
}

fn thread_uuid_for(conversation_id: &str) -> Uuid {
    Uuid::new_v5(
        &UUID_NAMESPACE,
        format!("thread:{conversation_id}").as_bytes(),
    )
}

fn message_uuid(source_id: &str) -> Uuid {
    Uuid::new_v5(&UUID_NAMESPACE, format!("message:{source_id}").as_bytes())
}

fn contact_uuid(source_id: &str) -> Uuid {
    Uuid::new_v5(&UUID_NAMESPACE, format!("contact:{source_id}").as_bytes())
}

fn attachment_uuid(message_id: &str, index: usize) -> Uuid {
    Uuid::new_v5(
        &UUID_NAMESPACE,
        format!("attachment:{message_id}:{index}").as_bytes(),
    )
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use wiremock::matchers::{body_json, header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    const ACCOUNT: &str = "17841400000000000";
    const TOKEN: &str = "test-token";

    fn provider(server: &MockServer) -> InstagramProvider {
        InstagramProvider::with_base_url(TOKEN, format!("{}/v23.0", server.uri()))
            .expect("provider builds")
            .with_account(ACCOUNT)
    }

    /// Match only a request whose URL carries no Instagram access token.
    ///
    /// Every mocked Graph call includes this matcher, so a regression that
    /// moved the token back into the query string fails the mock instead of
    /// being silently accepted.
    fn url_without_access_token(request: &wiremock::Request) -> bool {
        !request
            .url
            .query_pairs()
            .any(|(key, _)| key == "access_token")
            && !request.url.as_str().contains(TOKEN)
    }

    /// A loopback base URL whose port has no listener, for refused connections.
    fn closed_loopback_base_url() -> String {
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("bind a loopback test port");
        let port = listener.local_addr().expect("loopback address").port();
        drop(listener);
        format!("http://127.0.0.1:{port}/v23.0")
    }

    #[test]
    fn constructs_from_single_access_token() {
        let provider = InstagramProvider::new("token").expect("provider builds");
        assert_eq!(provider.metadata().id, "instagram");
        assert_eq!(
            provider.metadata().capabilities,
            &[
                ProviderCapability::ListMessages,
                ProviderCapability::SendMessages,
                ProviderCapability::ListThreads,
                ProviderCapability::ListContacts,
            ]
        );
        assert_eq!(provider.account, "me");

        assert!(InstagramProvider::new("   ").is_err());
        assert!(InstagramProvider::from_credentials(&BTreeMap::new()).is_err());

        let mut credentials = BTreeMap::new();
        credentials.insert("access_token".to_owned(), "token".to_owned());
        let from_credentials =
            InstagramProvider::from_credentials(&credentials).expect("credentials build");
        assert_eq!(from_credentials.account, "me");

        credentials.insert("ig_user_id".to_owned(), ACCOUNT.to_owned());
        let with_account =
            InstagramProvider::from_credentials(&credentials).expect("account builds");
        assert_eq!(with_account.account, ACCOUNT);
    }

    #[tokio::test]
    async fn lists_conversations_as_threads() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/v23.0/{ACCOUNT}/conversations")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .and(query_param("fields", CONVERSATION_FIELDS))
            .and(query_param("limit", "50"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [{
                    "id": "t_1001",
                    "updated_time": "2026-12-15T10:00:00+0000",
                    "unread_count": 2,
                    "message_count": 7,
                    "participants": {"data": [
                        {"id": "igsid-alice", "username": "alice"},
                        {"id": ACCOUNT, "username": "mybrand"}
                    ]}
                }]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let threads = provider(&server)
            .list_threads(None, &ThreadFilter::default())
            .await
            .expect("threads list");

        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].id, thread_uuid_for("t_1001"));
        assert_eq!(threads[0].source_id, "t_1001");
        assert_eq!(threads[0].title.as_deref(), Some("alice"));
        assert_eq!(threads[0].participants.len(), 2);
        assert_eq!(threads[0].participants[0].source_id, "igsid-alice");
        assert_eq!(threads[0].unread_count, Some(2));
        assert_eq!(
            threads[0].last_message_at.to_rfc3339(),
            "2026-12-15T10:00:00+00:00"
        );
    }

    #[tokio::test]
    async fn filters_conversations_by_sender_recipient_and_query() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/v23.0/{ACCOUNT}/conversations")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .and(query_param("fields", CONVERSATION_FIELDS))
            .and(query_param("limit", "100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {
                        "id": "t_alice",
                        "updated_time": "2026-12-15T10:00:00+0000",
                        "participants": {"data": [
                            {"id": "igsid-alice", "username": "alice"},
                            {"id": ACCOUNT, "username": "mybrand"}
                        ]}
                    },
                    {
                        "id": "t_bob",
                        "updated_time": "2026-12-15T09:00:00+0000",
                        "participants": {"data": [
                            {"id": "igsid-bob", "username": "bob"},
                            {"id": ACCOUNT, "username": "mybrand"}
                        ]}
                    },
                    {
                        "id": "t_carol",
                        "updated_time": "2026-12-15T08:00:00+0000",
                        "participants": {"data": [
                            {"id": "igsid-carol", "name": "Carol Jones"},
                            {"id": ACCOUNT, "username": "mybrand"}
                        ]}
                    }
                ]
            })))
            .expect(3)
            .mount(&server)
            .await;

        let source_ids = |threads: Vec<Thread>| {
            threads
                .into_iter()
                .map(|thread| thread.source_id)
                .collect::<Vec<_>>()
        };

        let from_alice = ThreadFilter {
            from: Some("alice".to_owned()),
            ..ThreadFilter::default()
        };
        assert_eq!(
            source_ids(
                provider(&server)
                    .list_threads(None, &from_alice)
                    .await
                    .expect("from filter")
            ),
            vec!["t_alice"]
        );

        let to_bob = ThreadFilter {
            to: Some("bob".to_owned()),
            ..ThreadFilter::default()
        };
        assert_eq!(
            source_ids(
                provider(&server)
                    .list_threads(None, &to_bob)
                    .await
                    .expect("to filter")
            ),
            vec!["t_bob"]
        );

        let query = ThreadFilter {
            query: Some("carol jones".to_owned()),
            ..ThreadFilter::default()
        };
        assert_eq!(
            source_ids(
                provider(&server)
                    .list_threads(None, &query)
                    .await
                    .expect("query filter")
            ),
            vec!["t_carol"]
        );
    }

    #[tokio::test]
    async fn combines_thread_filters_with_and() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/v23.0/{ACCOUNT}/conversations")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .and(query_param("fields", CONVERSATION_FIELDS))
            .and(query_param("limit", "100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {
                        "id": "t_alice",
                        "updated_time": "2026-12-15T10:00:00+0000",
                        "participants": {"data": [
                            {"id": "igsid-alice", "username": "alice"},
                            {"id": ACCOUNT, "username": "mybrand"}
                        ]}
                    },
                    {
                        "id": "t_bob",
                        "updated_time": "2026-12-15T09:00:00+0000",
                        "participants": {"data": [
                            {"id": "igsid-bob", "username": "bob"},
                            {"id": ACCOUNT, "username": "mybrand"}
                        ]}
                    }
                ]
            })))
            .expect(2)
            .mount(&server)
            .await;

        let from_alice_to_brand = ThreadFilter {
            from: Some("alice".to_owned()),
            to: Some("mybrand".to_owned()),
            query: None,
        };
        let threads = provider(&server)
            .list_threads(None, &from_alice_to_brand)
            .await
            .expect("combined filter");
        assert_eq!(
            threads
                .into_iter()
                .map(|thread| thread.source_id)
                .collect::<Vec<_>>(),
            vec!["t_alice"]
        );

        let from_alice_to_bob = ThreadFilter {
            from: Some("alice".to_owned()),
            to: Some("bob".to_owned()),
            query: None,
        };
        let threads = provider(&server)
            .list_threads(None, &from_alice_to_bob)
            .await
            .expect("non-matching combined filter");
        assert_eq!(threads, Vec::<Thread>::new());
    }

    #[tokio::test]
    async fn filters_conversations_before_applying_the_thread_limit() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/v23.0/{ACCOUNT}/conversations")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .and(query_param("fields", CONVERSATION_FIELDS))
            .and(query_param("limit", "100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {
                        "id": "t_alice",
                        "updated_time": "2026-12-15T10:00:00+0000",
                        "participants": {"data": [
                            {"id": "igsid-alice", "username": "alice"},
                            {"id": ACCOUNT, "username": "mybrand"}
                        ]}
                    },
                    {
                        "id": "t_bob",
                        "updated_time": "2026-12-15T09:00:00+0000",
                        "participants": {"data": [
                            {"id": "igsid-bob", "username": "bob"},
                            {"id": ACCOUNT, "username": "mybrand"}
                        ]}
                    }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let from_bob = ThreadFilter {
            from: Some("bob".to_owned()),
            ..ThreadFilter::default()
        };
        let threads = provider(&server)
            .list_threads(Some(1), &from_bob)
            .await
            .expect("filtered list");

        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].source_id, "t_bob");
    }

    #[tokio::test]
    async fn lists_messages_with_kind_and_attachment_mapping() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v23.0/t_1001/messages"))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .and(query_param("fields", MESSAGE_FIELDS))
            .and(query_param("limit", "50"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {
                        "id": "m3",
                        "created_time": "2026-12-15T10:03:00+0000",
                        "from": {"id": "igsid-alice", "username": "alice"},
                        "message": "",
                        "reply_to": {"story": {"url": "https://example.invalid/story"}}
                    },
                    {
                        "id": "m2",
                        "created_time": "2026-12-15T10:02:00+0000",
                        "from": {"id": "igsid-alice", "username": "alice"},
                        "attachments": {"data": [
                            {"type": "image", "payload": {"url": "https://example.invalid/photo.jpg"}}
                        ]}
                    },
                    {
                        "id": "m1",
                        "created_time": "2026-12-15T10:01:00+0000",
                        "from": {"id": ACCOUNT, "username": "mybrand"},
                        "message": "hello"
                    }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let messages = provider(&server)
            .list_messages("t_1001", None, None)
            .await
            .expect("messages list");

        assert_eq!(messages.len(), 3);
        assert_eq!(messages[0].source_id, "m1");
        assert_eq!(messages[0].kind, MessageKind::Text);
        assert!(messages[0].is_outbound);
        assert_eq!(messages[1].kind, MessageKind::Image);
        assert_eq!(messages[1].attachments.len(), 1);
        assert_eq!(messages[1].attachments[0].mime_type, "image/jpeg");
        assert_eq!(
            messages[1].attachments[0].url,
            "https://example.invalid/photo.jpg"
        );
        assert_eq!(messages[1].metadata["attachment_types"], json!(["image"]));
        assert_eq!(messages[2].kind, MessageKind::Text);
        assert_eq!(
            messages[2].metadata["reply_to"]["story"]["url"],
            "https://example.invalid/story"
        );
    }

    #[tokio::test]
    async fn resolves_me_account_from_access_token_only() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v23.0/me"))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .and(query_param("fields", "id"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id": ACCOUNT})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v23.0/t_1001/messages"))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .and(query_param("fields", MESSAGE_FIELDS))
            .and(query_param("limit", "50"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [{
                    "id": "m1",
                    "created_time": "2026-12-15T10:01:00+0000",
                    "from": {"id": ACCOUNT, "username": "mybrand"},
                    "message": "hello"
                }]
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v23.0/t_1001"))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .and(query_param("fields", "id,participants"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "t_1001",
                "participants": {"data": [
                    {"id": "igsid-alice", "username": "alice"},
                    {"id": ACCOUNT, "username": "mybrand"}
                ]}
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("/v23.0/{ACCOUNT}/messages")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .and(body_json(json!({
                "recipient": {"id": "igsid-alice"},
                "message": {"text": "hi alice"}
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "recipient_id": "igsid-alice",
                "message_id": "mid.124"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let provider = InstagramProvider::with_base_url(TOKEN, format!("{}/v23.0", server.uri()))
            .expect("provider builds");

        let messages = provider
            .list_messages("t_1001", None, None)
            .await
            .expect("messages list");
        assert_eq!(messages.len(), 1);
        assert!(messages[0].is_outbound);

        let sent = provider
            .send_message("t_1001", &OutboundMessage::text("hi alice"))
            .await
            .expect("send succeeds");
        assert!(sent.is_outbound);
        assert_eq!(sent.sender.source_id, ACCOUNT);

        // The `me` alias is resolved once via GET /me and cached (mock expects one call).
        assert_eq!(provider.account, DEFAULT_ACCOUNT);
    }

    #[tokio::test]
    async fn retains_raw_attachment_types_for_unsupported_kinds() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v23.0/t_2002/messages"))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [{
                    "id": "m_share",
                    "created_time": "2026-12-15T11:00:00+0000",
                    "from": {"id": "igsid-alice", "username": "alice"},
                    "attachments": {"data": [
                        {"type": "share", "payload": {"url": "https://example.invalid/share"}},
                        {"type": "story_mention", "payload": {"url": "https://example.invalid/story"}}
                    ]}
                }]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let messages = provider(&server)
            .list_messages("t_2002", None, None)
            .await
            .expect("messages list");

        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].kind, MessageKind::Unknown);
        assert_eq!(
            messages[0].metadata["attachment_types"],
            json!(["share", "story_mention"])
        );
    }

    #[tokio::test]
    async fn derives_contacts_from_conversation_participants() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/v23.0/{ACCOUNT}/conversations")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {"id": "t_1001", "participants": {"data": [
                        {"id": "igsid-bob", "username": "bob"},
                        {"id": ACCOUNT, "username": "mybrand"}
                    ]}},
                    {"id": "t_1002", "participants": {"data": [
                        {"id": "igsid-alice", "name": "Alice", "username": "alice"},
                        {"id": "igsid-bob", "username": "bob"}
                    ]}}
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let contacts = provider(&server)
            .list_contacts(None)
            .await
            .expect("contacts list");

        assert_eq!(contacts.len(), 2);
        assert_eq!(contacts[0].source_id, "igsid-alice");
        assert_eq!(contacts[0].display_name.as_deref(), Some("Alice"));
        assert_eq!(contacts[1].source_id, "igsid-bob");
        assert_eq!(contacts[1].id, contact_uuid("igsid-bob"));
    }

    #[tokio::test]
    async fn sends_text_message_from_resolved_conversation() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v23.0/t_1001"))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .and(query_param("fields", "id,participants"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "t_1001",
                "participants": {"data": [
                    {"id": "igsid-alice", "username": "alice"},
                    {"id": ACCOUNT, "username": "mybrand"}
                ]}
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("/v23.0/{ACCOUNT}/messages")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .and(body_json(json!({
                "recipient": {"id": "igsid-alice"},
                "message": {"text": "hi alice"}
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "recipient_id": "igsid-alice",
                "message_id": "mid.123"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let sent = provider(&server)
            .send_message("t_1001", &OutboundMessage::text("hi alice"))
            .await
            .expect("send succeeds");

        assert_eq!(sent.source_id, "mid.123");
        assert_eq!(sent.thread_id, thread_uuid_for("t_1001"));
        assert!(sent.is_outbound);
        assert_eq!(sent.body, "hi alice");
        assert_eq!(sent.metadata["recipient_id"], "igsid-alice");
    }

    /// Mount the conversation lookup the send path performs before dispatch.
    async fn mount_conversation(server: &MockServer) {
        Mock::given(method("GET"))
            .and(path("/v23.0/t_1001"))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .and(query_param("fields", "id,participants"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": "t_1001",
                "participants": {"data": [
                    {"id": "igsid-alice", "username": "alice"},
                    {"id": ACCOUNT, "username": "mybrand"}
                ]}
            })))
            .expect(1)
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn classifies_graph_client_errors_as_rejected_sends() {
        let server = MockServer::start().await;
        mount_conversation(&server).await;
        Mock::given(method("POST"))
            .and(path(format!("/v23.0/{ACCOUNT}/messages")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": {"message": "Invalid parameter", "code": 100}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = provider(&server)
            .send_message_outcome("t_1001", &OutboundMessage::text("hi alice"))
            .await;

        match outcome {
            SendMessageOutcome::Rejected(IrisError::Provider { message, .. }) => {
                assert!(message.contains("Invalid parameter"), "{message}");
            }
            other => panic!("expected an explicit rejection, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn classifies_graph_server_errors_as_ambiguous_sends() {
        let server = MockServer::start().await;
        mount_conversation(&server).await;
        Mock::given(method("POST"))
            .and(path(format!("/v23.0/{ACCOUNT}/messages")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .respond_with(ResponseTemplate::new(503).set_body_json(json!({
                "error": {"message": "Service temporarily unavailable", "code": 2}
            })))
            .expect(1)
            .mount(&server)
            .await;

        let outcome = provider(&server)
            .send_message_outcome("t_1001", &OutboundMessage::text("hi alice"))
            .await;

        match outcome {
            SendMessageOutcome::Ambiguous { reason, .. } => {
                assert!(
                    reason.contains("Service temporarily unavailable"),
                    "{reason}"
                );
            }
            other => panic!("a Graph 5xx after dispatch must be ambiguous, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn rejects_attachment_sends_before_any_request() {
        let server = MockServer::start().await;
        let message = OutboundMessage {
            body: "with attachment".to_owned(),
            subject: None,
            html: None,
            attachments: vec![iris_core::outbound::OutboundAttachment::Stored(
                Uuid::new_v4(),
            )],
        };
        let error = provider(&server)
            .send_message("t_1001", &message)
            .await
            .expect_err("attachment send is unsupported");
        assert!(matches!(
            error,
            IrisError::UnsupportedCapability {
                ref provider,
                ref capability,
            } if provider == PROVIDER_ID && capability == "SendAttachments"
        ));
    }

    #[tokio::test]
    async fn maps_graph_errors_and_rate_limits_to_provider_errors() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/v23.0/{ACCOUNT}/conversations")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": {
                    "message": "Invalid OAuth access token.",
                    "type": "OAuthException",
                    "code": 190
                }
            })))
            .expect(1)
            .mount(&server)
            .await;

        let error = provider(&server)
            .list_threads(None, &ThreadFilter::default())
            .await
            .expect_err("graph error surfaces");
        assert!(matches!(
            error,
            IrisError::Provider { ref message, .. }
                if message.contains("Invalid OAuth access token.") && message.contains("code 190")
        ));

        let rate_limited = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/v23.0/{ACCOUNT}/conversations")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .and(url_without_access_token)
            .respond_with(ResponseTemplate::new(429).set_body_json(json!({
                "error": {
                    "message": "Calls to this api have exceeded the rate limit.",
                    "code": 613
                }
            })))
            .expect(1)
            .mount(&rate_limited)
            .await;

        let error = provider(&rate_limited)
            .list_contacts(None)
            .await
            .expect_err("rate limit surfaces");
        assert!(matches!(
            error,
            IrisError::Provider { ref message, .. }
                if message.contains("rate limit") && message.contains("code 613")
        ));
    }

    #[test]
    fn debug_output_redacts_the_access_token() {
        let provider = InstagramProvider::new("debug-output-secret").expect("provider builds");
        let debug = format!("{provider:?}");
        assert!(
            !debug.contains("debug-output-secret"),
            "Debug leaked the access token: {debug}"
        );
        assert!(
            debug.contains("<redacted>"),
            "Debug should print the fixed placeholder: {debug}"
        );
    }

    #[tokio::test]
    async fn refused_connection_error_carries_no_token_or_url() {
        const SECRET: &str = "instagram-made-up-non-secret-token";
        let provider = InstagramProvider::with_base_url(SECRET, closed_loopback_base_url())
            .expect("provider builds");
        let error = provider
            .list_contacts(None)
            .await
            .expect_err("refused connection fails");
        let display = error.to_string();
        let debug = format!("{error:?}");
        assert!(
            !display.contains(SECRET),
            "Display leaked the token: {display}"
        );
        assert!(!debug.contains(SECRET), "Debug leaked the token: {debug}");
        assert!(
            !display.contains("127.0.0.1"),
            "Display carried the request URL: {display}"
        );
        assert!(
            display.contains("instagram GET me failed"),
            "Display should name the failed operation: {display}"
        );
    }
}
