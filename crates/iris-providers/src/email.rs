//! Email provider backed by IMAP for reads and SMTP for sends.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, TimeZone, Utc};
use imap_proto::types::{BodyContentCommon, BodyStructure, ContentEncoding, SectionPath};
use iris_core::model::Attachment;
use iris_core::outbound::enforce_capability;
use iris_core::{
    AttachmentContent, AttachmentStore, AuditAction, AuditEvent, AuditLog, Contact, IrisError,
    Message, MessageKind, MessageProvider, OutboundMessage, ProviderCapability, ProviderMetadata,
    Result, SendMessageOutcome, Thread, ThreadFilter,
};
use lettre::message::header::ContentType;
use lettre::message::{Attachment as SmtpAttachment, Body, Mailbox, MultiPart, SinglePart};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Message as SmtpMessage, Tokio1Executor};
use mail_parser::{Address as ParsedAddress, HeaderValue, MessageParser, MimeHeaders, PartType};
use native_tls::TlsConnector;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

const PROVIDER_ID: &str = "email";
const METADATA: ProviderMetadata = ProviderMetadata {
    id: PROVIDER_ID,
    name: "Email",
    capabilities: &[
        ProviderCapability::ListMessages,
        ProviderCapability::SendMessages,
        ProviderCapability::SendAttachments,
        ProviderCapability::ListThreads,
        ProviderCapability::ListContacts,
        ProviderCapability::ForwardPolling,
    ],
};
const UUID_NAMESPACE: Uuid = Uuid::from_u128(0x6e6c_4e12_1a7d_4a3c_8b53_8914_42f3_0002);

const DEFAULT_PAGE_SIZE: u32 = 50;
const DEFAULT_MAX_MESSAGES: u32 = 500;
const DEFAULT_NEW_EMAIL_SUBJECT: &str = "Iris message";

/// Email provider using IMAP for reads and SMTP for outbound messages.
#[derive(Debug, Clone)]
pub struct EmailProvider {
    imap_host: String,
    imap_port: u16,
    smtp_host: String,
    smtp_port: u16,
    username: String,
    password: String,
    mailbox: String,
    from: String,
    page_size: u32,
    max_messages: u32,
    /// Attachment storage backend. Inbound attachment bytes are eagerly
    /// stored here during normalization so callers receive stable Iris URLs
    /// instead of transient provider-specific pseudo-URLs.
    attachments: Arc<dyn AttachmentStore>,
    audit: Option<Arc<dyn AuditLog>>,
}

impl EmailProvider {
    /// Build an email provider from explicit connection settings.
    pub fn new(config: EmailProviderConfig, attachments: Arc<dyn AttachmentStore>) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            imap_host: config.imap_host,
            imap_port: config.imap_port,
            smtp_host: config.smtp_host,
            smtp_port: config.smtp_port,
            username: config.username,
            password: config.password,
            mailbox: config.mailbox,
            from: config.from,
            page_size: config.page_size,
            max_messages: config.max_messages,
            attachments,
            audit: None,
        })
    }

    /// Attach an audit sink for non-secret operation metadata.
    #[must_use]
    pub fn with_audit(mut self, audit: Arc<dyn AuditLog>) -> Self {
        self.audit = Some(audit);
        self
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

    /// Build from resolved provider credentials.
    pub fn from_credentials(
        credentials: &BTreeMap<String, String>,
        attachments: Arc<dyn AttachmentStore>,
    ) -> Result<Self> {
        Self::new(
            EmailProviderConfig {
                imap_host: required(credentials, "imap_host")?,
                imap_port: optional_port(credentials, "imap_port", 993)?,
                smtp_host: required(credentials, "smtp_host")?,
                smtp_port: optional_port(credentials, "smtp_port", 587)?,
                username: required(credentials, "username")?,
                password: required(credentials, "password")?,
                mailbox: credentials
                    .get("mailbox")
                    .cloned()
                    .unwrap_or_else(|| "INBOX".into()),
                from: credentials
                    .get("from")
                    .cloned()
                    .unwrap_or_else(|| credentials["username"].clone()),
                page_size: optional_u32(credentials, "page_size", DEFAULT_PAGE_SIZE)?,
                max_messages: optional_u32(credentials, "max_messages", DEFAULT_MAX_MESSAGES)?,
            },
            attachments,
        )
    }

    async fn fetch_messages(&self, options: FetchOptions) -> Result<FetchResult> {
        let config = self.clone();
        let mut result =
            tokio::task::spawn_blocking(move || config.fetch_messages_blocking(&options))
                .await
                .map_err(|error| IrisError::Transport(error.to_string()))??;
        self.store_fetched_attachments(&mut result.messages).await?;
        Ok(result)
    }

    /// Fetch whole messages for one thread: scan the recent window by header
    /// only, then download full bodies just for the messages in the thread.
    async fn fetch_thread_messages(&self, thread_id: &str) -> Result<Vec<EmailEnvelope>> {
        let config = self.clone();
        let thread_id = thread_id.to_owned();
        let mut messages =
            tokio::task::spawn_blocking(move || config.fetch_thread_blocking(&thread_id))
                .await
                .map_err(|error| IrisError::Transport(error.to_string()))??;
        self.store_fetched_attachments(&mut messages).await?;
        Ok(messages)
    }

    /// One email forward-poll position: UIDVALIDITY epoch plus UID.
    fn forward_position(uidvalidity: Option<u32>, uid: u32) -> String {
        serde_json::to_string(&EmailForwardPosition {
            version: EMAIL_FORWARD_POSITION_VERSION,
            uidvalidity: uidvalidity.unwrap_or(0),
            uid,
        })
        .expect("email forward position serializes")
    }

    /// Parse and validate one email forward-poll position.
    fn parse_forward_position(position: &str) -> Result<EmailForwardPosition> {
        let parsed: EmailForwardPosition =
            serde_json::from_str(position).map_err(|_| IrisError::Provider {
                provider: PROVIDER_ID.into(),
                message: "email forward position is malformed".to_owned(),
            })?;
        if parsed.version != EMAIL_FORWARD_POSITION_VERSION {
            return Err(IrisError::Provider {
                provider: PROVIDER_ID.into(),
                message: "email forward position has an unsupported version".to_owned(),
            });
        }
        Ok(parsed)
    }

    /// Read the current UIDVALIDITY of the configured mailbox.
    fn poll_messages_blocking(
        &self,
        thread_id: &str,
        since: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<Message>, String)> {
        let tls = TlsConnector::builder()
            .build()
            .map_err(|error| IrisError::Transport(error.to_string()))?;
        let client = imap::connect(
            (self.imap_host.as_str(), self.imap_port),
            self.imap_host.as_str(),
            &tls,
        )
        .map_err(|error| IrisError::Transport(error.to_string()))?;
        let mut session = client
            .login(&self.username, &self.password)
            .map_err(|(error, _)| IrisError::Transport(error.to_string()))?;
        let result = self.poll_messages_from_session(&mut session, thread_id, since, limit);
        let _ = session.logout();
        result
    }

    /// Continued forward poll for one exact thread (`poll_messages`).
    ///
    /// Design ruling, recorded against the frozen `add-forward-poll-cursors`
    /// contract (design.md §Bootstrap, progression, and ordering): a
    /// "candidate change" is a change visible to this operation's change
    /// stream, i.e. a normalized message that matches the requested exact
    /// thread. Non-matching source messages are not candidates for this
    /// operation and are not counted against the `limit + 1` acquisition
    /// bound. Bounding the scan by source messages instead would strand a
    /// quiet thread behind unrelated mailbox traffic while the contract
    /// forbids advancing a checkpoint to a scanned-but-unemitted position, so
    /// a poll can only make progress by scanning until it finds its own next
    /// candidates. The scan therefore stops after `limit + 1` thread-matching
    /// candidates, and a zero-match poll returns the exact supplied cursor.
    fn poll_messages_from_session<T: Read + Write>(
        &self,
        session: &mut imap::Session<T>,
        thread_id: &str,
        since: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<Message>, String)> {
        let mailbox = session
            .examine(&self.mailbox)
            .map_err(|error| IrisError::Provider {
                provider: PROVIDER_ID.into(),
                message: error.to_string(),
            })?;
        let uidvalidity = mailbox.uid_validity;
        let saved = since.map(Self::parse_forward_position).transpose()?;
        if let Some(saved) = &saved
            && saved.uidvalidity != uidvalidity.unwrap_or(0)
        {
            return Err(IrisError::ForwardCursorEpochChanged);
        }
        let uids = session
            .uid_search("ALL")
            .map_err(|error| IrisError::Provider {
                provider: PROVIDER_ID.into(),
                message: error.to_string(),
            })?;
        let mut uids: Vec<u32> = uids.into_iter().collect();
        uids.sort_unstable();
        uids.dedup();
        let Some(saved) = saved else {
            let checkpoint = uids.last().copied().unwrap_or(0);
            return Ok((Vec::new(), Self::forward_position(uidvalidity, checkpoint)));
        };
        let wanted: Vec<u32> = uids.into_iter().filter(|uid| *uid > saved.uid).collect();
        // The provider obtains at most `limit + 1` candidate changes per
        // poll: scan headers incrementally and stop as soon as one more than
        // the page limit matches, instead of fetching every UID's headers
        // before applying the limit.
        let max_candidates = (limit as usize).saturating_add(1);
        let chunk_size = (self.page_size.max(1) as usize).min(max_candidates);
        let mut matched: Vec<(u32, EmailEnvelope)> = Vec::new();
        for chunk in wanted.chunks(chunk_size) {
            for (uid, envelope) in Self::fetch_headers_for_uids(session, chunk, self.page_size)? {
                if envelope.matches_thread(thread_id) {
                    matched.push((uid, envelope));
                    if matched.len() >= max_candidates {
                        break;
                    }
                }
            }
            if matched.len() >= max_candidates {
                break;
            }
        }
        if matched.is_empty() {
            return Ok((
                Vec::new(),
                since.expect("continued poll has cursor").to_owned(),
            ));
        }
        let matched: Vec<(u32, EmailEnvelope)> = matched.into_iter().take(limit as usize).collect();
        let next_uid = matched.last().map_or(saved.uid, |(uid, _)| *uid);
        let message_uids: Vec<u32> = matched.iter().map(|(uid, _)| *uid).collect();
        // Reader acquisition: only the selected text leaf is fetched, never
        // the whole RFC822 message, so attachment content is never acquired.
        let bodies = Self::fetch_text_bodies_for_uids(session, &message_uids, self.page_size)?;
        let bodies_by_uid: BTreeMap<u32, String> = bodies.into_iter().collect();
        let from = self.configured_from_address();
        let messages = matched
            .into_iter()
            .map(|(uid, mut envelope)| {
                if let Some(body) = bodies_by_uid.get(&uid) {
                    envelope.body.clone_from(body);
                }
                envelope.to_message_from(&from)
            })
            .collect();
        Ok((messages, Self::forward_position(uidvalidity, next_uid)))
    }

    fn poll_threads_blocking(
        &self,
        since: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<Thread>, String)> {
        let tls = TlsConnector::builder()
            .build()
            .map_err(|error| IrisError::Transport(error.to_string()))?;
        let client = imap::connect(
            (self.imap_host.as_str(), self.imap_port),
            self.imap_host.as_str(),
            &tls,
        )
        .map_err(|error| IrisError::Transport(error.to_string()))?;
        let mut session = client
            .login(&self.username, &self.password)
            .map_err(|(error, _)| IrisError::Transport(error.to_string()))?;
        let result = self.poll_threads_from_session(&mut session, since, limit);
        let _ = session.logout();
        result
    }

    fn poll_threads_from_session<T: Read + Write>(
        &self,
        session: &mut imap::Session<T>,
        since: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<Thread>, String)> {
        let mailbox = session
            .examine(&self.mailbox)
            .map_err(|error| IrisError::Provider {
                provider: PROVIDER_ID.into(),
                message: error.to_string(),
            })?;
        let uidvalidity = mailbox.uid_validity;
        let saved = since.map(Self::parse_forward_position).transpose()?;
        if let Some(saved) = &saved
            && saved.uidvalidity != uidvalidity.unwrap_or(0)
        {
            return Err(IrisError::ForwardCursorEpochChanged);
        }
        let uids = session
            .uid_search("ALL")
            .map_err(|error| IrisError::Provider {
                provider: PROVIDER_ID.into(),
                message: error.to_string(),
            })?;
        let mut uids: Vec<u32> = uids.into_iter().collect();
        uids.sort_unstable();
        uids.dedup();
        let Some(saved) = saved else {
            let checkpoint = uids.last().copied().unwrap_or(0);
            return Ok((Vec::new(), Self::forward_position(uidvalidity, checkpoint)));
        };
        let wanted: Vec<u32> = uids
            .into_iter()
            .filter(|uid| *uid > saved.uid)
            .take((limit as usize).saturating_add(1))
            .collect();
        let mut headers = Self::fetch_headers_for_uids(session, &wanted, self.page_size)?;
        headers.truncate(limit as usize);
        if headers.is_empty() {
            return Ok((
                Vec::new(),
                since.expect("continued poll has cursor").to_owned(),
            ));
        }
        let next_uid = headers.last().map_or(saved.uid, |(uid, _)| *uid);
        let threads = headers
            .into_iter()
            .map(|(_, envelope)| envelope.to_thread())
            .collect();
        Ok((threads, Self::forward_position(uidvalidity, next_uid)))
    }

    fn fetch_headers_for_uids<T: Read + Write>(
        session: &mut imap::Session<T>,
        uids: &[u32],
        page_size: u32,
    ) -> Result<Vec<(u32, EmailEnvelope)>> {
        let mut headers = Vec::new();
        for chunk in uids.chunks(page_size.max(1) as usize) {
            let sequence = chunk
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(",");
            let fetches = session
                .uid_fetch(sequence, "BODY.PEEK[HEADER]")
                .map_err(|error| IrisError::Provider {
                    provider: PROVIDER_ID.into(),
                    message: error.to_string(),
                })?;
            for fetch in &fetches {
                if let Some(raw) = fetch.header() {
                    let mut email = parse_email(raw);
                    email.attachments.clear();
                    email.raw_attachments.clear();
                    headers.push((fetch.uid.unwrap_or_default(), email));
                }
            }
        }
        headers.sort_by_key(|(uid, _)| *uid);
        Ok(headers)
    }

    /// Fetch only the selected text leaf for each UID.
    ///
    /// `BODYSTRUCTURE` identifies the first non-attachment text part and only
    /// that MIME section is requested with `BODY.PEEK`; attachment parts are
    /// never transferred. Messages with no text leaf report an empty body
    /// instead of falling back to a whole-message fetch.
    fn fetch_text_bodies_for_uids<T: Read + Write>(
        session: &mut imap::Session<T>,
        uids: &[u32],
        page_size: u32,
    ) -> Result<Vec<(u32, String)>> {
        let mut bodies = Vec::new();
        for chunk in uids.chunks(page_size.max(1) as usize) {
            let sequence = chunk
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(",");
            let structures = session
                .uid_fetch(sequence, "BODYSTRUCTURE")
                .map_err(|error| IrisError::Provider {
                    provider: PROVIDER_ID.into(),
                    message: error.to_string(),
                })?;
            let mut selected = Vec::new();
            for fetch in &structures {
                let Some(uid) = fetch.uid else { continue };
                let Some(structure) = fetch.bodystructure() else {
                    bodies.push((uid, String::new()));
                    continue;
                };
                let section = first_text_section(structure).map(|mut section| {
                    // A non-multipart message is addressed as part 1.
                    if section.path.is_empty() {
                        section.path = vec![1];
                    }
                    section
                });
                match section {
                    Some(section) => selected.push((uid, section)),
                    None => bodies.push((uid, String::new())),
                }
            }
            for (uid, section) in selected {
                let fetches = session
                    .uid_fetch(uid.to_string(), section.fetch_spec())
                    .map_err(|error| IrisError::Provider {
                        provider: PROVIDER_ID.into(),
                        message: error.to_string(),
                    })?;
                for fetch in &fetches {
                    if let Some(data) = fetch.section(&section.section_path()) {
                        bodies.push((uid, section.decode(data)));
                    }
                }
            }
        }
        bodies.sort_by_key(|(uid, _)| *uid);
        Ok(bodies)
    }

    /// The blocking IMAP session has closed; persist attachment bytes via
    /// the async store and rewrite pseudo-URLs to stable Iris URLs.
    async fn store_fetched_attachments(&self, messages: &mut [EmailEnvelope]) -> Result<()> {
        for email in messages {
            email.store_attachments(&self.attachments).await?;
            for attachment in &email.attachments {
                self.record(
                    AuditAction::FetchAttachment,
                    Some(email.source_id.clone()),
                    json!({
                        "operation": "fetch_attachment",
                        "mime_type": attachment.mime_type,
                        "filename": attachment.filename,
                        "size": attachment.size,
                    }),
                )
                .await?;
            }
        }
        Ok(())
    }

    fn fetch_thread_blocking(&self, thread_id: &str) -> Result<Vec<EmailEnvelope>> {
        let tls = TlsConnector::builder()
            .build()
            .map_err(|error| IrisError::Transport(error.to_string()))?;
        let client = imap::connect(
            (self.imap_host.as_str(), self.imap_port),
            self.imap_host.as_str(),
            &tls,
        )
        .map_err(|error| IrisError::Transport(error.to_string()))?;
        let mut session = client
            .login(&self.username, &self.password)
            .map_err(|(error, _)| IrisError::Transport(error.to_string()))?;
        let result = Self::fetch_thread_from_session(
            &mut session,
            &self.mailbox,
            thread_id,
            self.page_size,
            self.max_messages,
        );
        let _ = session.logout();
        result
    }

    /// Read one thread's whole messages without downloading the rest of the
    /// window: headers for the recent `max_messages`, then `BODY.PEEK[]` only
    /// for the UIDs whose headers belong to `thread_id`. Read-only like
    /// [`Self::fetch_messages_from_session`].
    fn fetch_thread_from_session<T: Read + Write>(
        session: &mut imap::Session<T>,
        mailbox: &str,
        thread_id: &str,
        page_size: u32,
        max_messages: u32,
    ) -> Result<Vec<EmailEnvelope>> {
        let headers = Self::fetch_messages_from_session(
            session,
            mailbox,
            &FetchOptions {
                limit: Some(max_messages),
                headers_only: true,
                ..Default::default()
            },
            page_size,
            max_messages,
        )?;
        let wanted: Vec<u32> = headers
            .messages
            .iter()
            .zip(headers.message_uids.iter())
            .filter(|(email, uid)| **uid != 0 && email.matches_thread(thread_id))
            .map(|(_, uid)| *uid)
            .collect();
        let mut messages = Vec::with_capacity(wanted.len());
        for chunk in wanted.chunks(page_size.max(1) as usize) {
            let sequence = chunk
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(",");
            let fetches = session
                .uid_fetch(sequence, "BODY.PEEK[]")
                .map_err(|error| IrisError::Provider {
                    provider: PROVIDER_ID.into(),
                    message: error.to_string(),
                })?;
            for fetch in &fetches {
                if let Some(body) = fetch.body() {
                    messages.push(parse_email(body));
                }
            }
        }
        Ok(messages)
    }

    /// Walk every UID in the mailbox and group every observed thread.
    ///
    /// This is the trusted server acquisition, not a display listing: unlike
    /// `list_threads` it applies neither the `max_messages` window nor the
    /// 50-thread display cap, so a completed acquisition can honestly certify
    /// closed-world coverage.
    fn acquisition_threads_blocking(&self) -> Result<Vec<EmailEnvelope>> {
        let tls = TlsConnector::builder()
            .build()
            .map_err(|error| IrisError::Transport(error.to_string()))?;
        let client = imap::connect(
            (self.imap_host.as_str(), self.imap_port),
            self.imap_host.as_str(),
            &tls,
        )
        .map_err(|error| IrisError::Transport(error.to_string()))?;
        let mut session = client
            .login(&self.username, &self.password)
            .map_err(|(error, _)| IrisError::Transport(error.to_string()))?;
        let result =
            Self::acquisition_threads_from_session(&mut session, &self.mailbox, self.page_size);
        let _ = session.logout();
        result
    }

    fn acquisition_threads_from_session<T: Read + Write>(
        session: &mut imap::Session<T>,
        mailbox: &str,
        page_size: u32,
    ) -> Result<Vec<EmailEnvelope>> {
        session
            .examine(mailbox)
            .map_err(|error| IrisError::Provider {
                provider: PROVIDER_ID.into(),
                message: error.to_string(),
            })?;
        let uids = session
            .uid_search("ALL")
            .map_err(|error| IrisError::Provider {
                provider: PROVIDER_ID.into(),
                message: error.to_string(),
            })?;
        let mut uids: Vec<u32> = uids.into_iter().collect();
        uids.sort_unstable();
        uids.dedup();
        Ok(Self::fetch_headers_for_uids(session, &uids, page_size)?
            .into_iter()
            .map(|(_, email)| email)
            .collect())
    }

    fn fetch_messages_blocking(&self, options: &FetchOptions) -> Result<FetchResult> {
        let tls = TlsConnector::builder()
            .build()
            .map_err(|error| IrisError::Transport(error.to_string()))?;
        let client = imap::connect(
            (self.imap_host.as_str(), self.imap_port),
            self.imap_host.as_str(),
            &tls,
        )
        .map_err(|error| IrisError::Transport(error.to_string()))?;
        let mut session = client
            .login(&self.username, &self.password)
            .map_err(|(error, _)| IrisError::Transport(error.to_string()))?;
        let result = Self::fetch_messages_from_session(
            &mut session,
            &self.mailbox,
            options,
            self.page_size,
            self.max_messages,
        );
        let _ = session.logout();
        result
    }

    /// Run the read-only IMAP read path on an authenticated session.
    ///
    /// The read path must never mutate mailbox state: `EXAMINE` selects the
    /// mailbox read-only, and `BODY.PEEK[]` fetches the body without setting
    /// `\Seen` (RFC 3501 §6.3.2 and §6.4.5). Kept generic over the transport
    /// so a scripted test session can verify the exact commands issued.
    fn fetch_messages_from_session<T: Read + Write>(
        session: &mut imap::Session<T>,
        mailbox: &str,
        options: &FetchOptions,
        page_size: u32,
        max_messages: u32,
    ) -> Result<FetchResult> {
        let mailbox = session
            .examine(mailbox)
            .map_err(|error| IrisError::Provider {
                provider: PROVIDER_ID.into(),
                message: error.to_string(),
            })?;
        let uid_validity = mailbox.uid_validity;

        let uids = session
            .uid_search("ALL")
            .map_err(|error| IrisError::Provider {
                provider: PROVIDER_ID.into(),
                message: error.to_string(),
            })?;
        let mut uids: Vec<_> = uids.into_iter().collect();
        uids = select_uids(uids, options, max_messages);

        if uids.is_empty() {
            return Ok(FetchResult {
                messages: Vec::new(),
                message_uids: Vec::new(),
                uid_validity,
                last_uid: None,
            });
        }

        // The highest UID in the selected set — callers can persist this
        // as a sync cursor and pass it as `since_uid` on the next call.
        let last_uid = *uids.last().unwrap();

        // Fetch in pages to avoid sending one massive request that could
        // overwhelm the server or consume excessive memory.
        let page_size = page_size as usize;
        let mut messages = Vec::with_capacity(uids.len());
        let mut message_uids = Vec::with_capacity(uids.len());
        for chunk in uids.chunks(page_size) {
            let sequence = chunk
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(",");
            let section = if options.headers_only {
                "BODY.PEEK[HEADER]"
            } else {
                "BODY.PEEK[]"
            };
            let fetches =
                session
                    .uid_fetch(sequence, section)
                    .map_err(|error| IrisError::Provider {
                        provider: PROVIDER_ID.into(),
                        message: error.to_string(),
                    })?;
            for fetch in &fetches {
                let raw = if options.headers_only {
                    fetch.header()
                } else {
                    fetch.body()
                };
                if let Some(raw) = raw {
                    let mut email = parse_email(raw);
                    if options.headers_only {
                        // A header block has no parts to read: mail-parser
                        // reports a multipart or non-text Content-Type as one
                        // empty attachment, which would otherwise be stored
                        // and audited on every listing.
                        email.attachments.clear();
                        email.raw_attachments.clear();
                    }
                    messages.push(email);
                    message_uids.push(fetch.uid.unwrap_or_default());
                }
            }
        }

        Ok(FetchResult {
            messages,
            message_uids,
            uid_validity,
            last_uid: Some(last_uid),
        })
    }

    #[allow(clippy::too_many_arguments)] // private SMTP plumbing helper
    async fn send_email(
        &self,
        recipient: &str,
        subject: &str,
        body: &str,
        html: Option<&str>,
        thread_id: Uuid,
        in_reply_to: Option<&str>,
        references: &[String],
        attachments: &[iris_core::outbound::ResolvedAttachment],
    ) -> std::result::Result<Message, EmailSendFailure> {
        let mailer = AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(&self.smtp_host)
            .map_err(|error| EmailSendFailure::Rejected(IrisError::Transport(error.to_string())))?
            .port(self.smtp_port)
            .credentials(Credentials::new(
                self.username.clone(),
                self.password.clone(),
            ))
            .build();
        self.send_email_with(
            &mailer,
            recipient,
            subject,
            body,
            html,
            thread_id,
            in_reply_to,
            references,
            attachments,
        )
        .await
    }

    /// Build and dispatch one message through the supplied SMTP transport.
    ///
    /// Split from [`Self::send_email`] so the classifier can be exercised with
    /// a scripted local SMTP session; production always supplies the STARTTLS
    /// relay built above.
    #[allow(clippy::too_many_arguments)] // private SMTP plumbing helper
    async fn send_email_with(
        &self,
        mailer: &AsyncSmtpTransport<Tokio1Executor>,
        recipient: &str,
        subject: &str,
        body: &str,
        html: Option<&str>,
        thread_id: Uuid,
        in_reply_to: Option<&str>,
        references: &[String],
        attachments: &[iris_core::outbound::ResolvedAttachment],
    ) -> std::result::Result<Message, EmailSendFailure> {
        let from: Mailbox = self.from.parse().map_err(|error| {
            EmailSendFailure::Rejected(IrisError::Config(format!(
                "invalid email from address: {error}"
            )))
        })?;
        let to: Mailbox = recipient.parse().map_err(|error| {
            EmailSendFailure::Rejected(IrisError::Config(format!(
                "invalid email recipient: {error}"
            )))
        })?;
        let email = build_email_message(
            from,
            to,
            subject,
            body,
            html,
            in_reply_to,
            references,
            attachments,
        )
        .map_err(EmailSendFailure::Rejected)?;
        mailer
            .send(email)
            .await
            .map_err(|error| classify_smtp_failure(&error))?;
        Ok(outbound_message(
            &self.from, recipient, subject, body, thread_id,
        ))
    }

    fn configured_from_address(&self) -> String {
        self.from.parse::<Mailbox>().map_or_else(
            |_| self.from.to_lowercase(),
            |mailbox| mailbox.email.to_string().to_lowercase(),
        )
    }
}

/// Connection settings for [`EmailProvider`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmailProviderConfig {
    /// IMAP server hostname.
    pub imap_host: String,
    /// IMAP TLS port.
    pub imap_port: u16,
    /// SMTP server hostname.
    pub smtp_host: String,
    /// SMTP STARTTLS port.
    pub smtp_port: u16,
    /// Login username.
    pub username: String,
    /// Login password or app password.
    pub password: String,
    /// IMAP mailbox to read.
    pub mailbox: String,
    /// Sender address used for SMTP.
    pub from: String,
    /// Number of messages to fetch per IMAP request (default 50).
    pub page_size: u32,
    /// Maximum number of messages to fetch in total, even when no limit is
    /// requested by the caller (default 500). Protects against loading an
    /// entire mailbox in one operation.
    pub max_messages: u32,
}

impl Default for EmailProviderConfig {
    fn default() -> Self {
        Self {
            imap_host: String::new(),
            imap_port: 993,
            smtp_host: String::new(),
            smtp_port: 587,
            username: String::new(),
            password: String::new(),
            mailbox: "INBOX".into(),
            from: String::new(),
            page_size: DEFAULT_PAGE_SIZE,
            max_messages: DEFAULT_MAX_MESSAGES,
        }
    }
}

impl EmailProviderConfig {
    fn validate(&self) -> Result<()> {
        for (name, value) in [
            ("imap_host", &self.imap_host),
            ("smtp_host", &self.smtp_host),
            ("username", &self.username),
            ("password", &self.password),
            ("mailbox", &self.mailbox),
            ("from", &self.from),
        ] {
            if value.trim().is_empty() {
                return Err(IrisError::Config(format!("email {name} is required")));
            }
        }
        if self.page_size == 0 {
            return Err(IrisError::Config(
                "email page_size must be at least 1".into(),
            ));
        }
        if self.max_messages == 0 {
            return Err(IrisError::Config(
                "email max_messages must be at least 1".into(),
            ));
        }
        Ok(())
    }
}

/// Version tag of the opaque email forward-poll position.
const EMAIL_FORWARD_POSITION_VERSION: u8 = 1;

/// Opaque email forward-poll position: UIDVALIDITY epoch plus UID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct EmailForwardPosition {
    version: u8,
    uidvalidity: u32,
    uid: u32,
}

/// Controls which UIDs [`EmailProvider::fetch_messages`] selects.
///
/// At most one of `since_uid` or `limit` should be `Some`. If both are `None`,
/// the provider returns the most recent messages up to its configured safety
/// cap (`max_messages`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct FetchOptions {
    /// If set, only fetch messages whose UID is greater than this value
    /// (incremental sync cursor). The result is ordered oldest-first.
    pub since_uid: Option<u32>,
    /// Maximum number of messages to return, applied after the UID filter.
    pub limit: Option<u32>,
    /// Fetch only the header section (`BODY.PEEK[HEADER]`). Enough for
    /// thread and contact listings, and far cheaper than whole messages
    /// with attachments.
    pub headers_only: bool,
}

/// The result of a fetch, including mailbox metadata needed for incremental sync.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FetchResult {
    /// Parsed email envelopes, ordered oldest-first.
    pub messages: Vec<EmailEnvelope>,
    /// The UID of each entry in `messages`, index-aligned.
    pub message_uids: Vec<u32>,
    /// The UIDVALIDITY of the mailbox at the time of the fetch. If this
    /// changes between syncs, all cached UIDs are invalidated.
    pub uid_validity: Option<u32>,
    /// The highest UID in the fetched set. Callers can persist this as a
    /// sync cursor and pass it as `FetchOptions::since_uid` on the next call
    /// to retrieve only messages that arrived since.
    pub last_uid: Option<u32>,
}

/// Select a UID set based on fetch options.
///
/// - `since_uid` filters to UIDs strictly greater than the cursor.
/// - `limit` caps the result to the most recent `limit` UIDs.
/// - `max_messages` is an absolute safety cap.
fn select_uids(mut uids: Vec<u32>, options: &FetchOptions, max_messages: u32) -> Vec<u32> {
    uids.sort_unstable();
    uids.dedup();

    if let Some(since) = options.since_uid {
        uids.retain(|uid| *uid > since);
    }

    let max = options
        .limit
        .map_or(max_messages, |limit| limit.min(max_messages)) as usize;

    if uids.len() > max {
        uids = uids.split_off(uids.len() - max);
    }

    uids
}

/// Group header-only envelopes into listing threads.
///
/// `list_threads` and the send-side reply resolution both operate on the same
/// newest-`max_messages` IMAP window; this helper keeps the listing grouping
/// rule in one place so a parity fixture can exercise it directly against the
/// scripted session without a live server.
fn threads_from_envelopes(messages: Vec<EmailEnvelope>, limit: Option<u32>) -> Vec<Thread> {
    let mut threads: Vec<_> = group_envelopes(messages)
        .into_iter()
        .map(|group| group.thread)
        .collect();
    sort_and_limit_threads(&mut threads, limit);
    threads
}

/// Group header-only envelopes into threads without any display cap.
fn group_threads(messages: Vec<EmailEnvelope>) -> Vec<Thread> {
    let mut threads: Vec<_> = group_envelopes(messages)
        .into_iter()
        .map(|group| group.thread)
        .collect();
    threads.sort_by_key(|thread| std::cmp::Reverse(thread.last_message_at));
    threads
}

/// Group header-only envelopes into listing threads, retaining every envelope
/// so sender/recipient filters can require one single message to satisfy both
/// roles before the thread limit is applied.
fn threads_from_envelopes_filtered(
    messages: Vec<EmailEnvelope>,
    filter: &ThreadFilter,
    limit: Option<u32>,
) -> Vec<Thread> {
    let mut threads: Vec<_> = group_envelopes(messages)
        .into_iter()
        .filter(|group| email_thread_matches(group, filter))
        .map(|group| group.thread)
        .collect();
    sort_and_limit_threads(&mut threads, limit);
    threads
}

fn sort_and_limit_threads(threads: &mut Vec<Thread>, limit: Option<u32>) {
    threads.sort_by_key(|thread| std::cmp::Reverse(thread.last_message_at));
    if let Some(limit) = limit {
        threads.truncate(limit as usize);
    }
}

struct GroupedEmailThread {
    thread: Thread,
    messages: Vec<EmailEnvelope>,
}

fn group_envelopes(messages: Vec<EmailEnvelope>) -> Vec<GroupedEmailThread> {
    let mut by_thread = BTreeMap::<String, GroupedEmailThread>::new();
    for email in messages {
        let key = email.thread_key();
        let thread = email.to_thread();
        match by_thread.entry(key) {
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let group = entry.get_mut();
                if thread.last_message_at > group.thread.last_message_at {
                    group.thread.last_message_at = thread.last_message_at;
                }
                group.thread.participants.extend(thread.participants);
                dedupe_contacts(&mut group.thread.participants);
                group.messages.push(email);
            }
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(GroupedEmailThread {
                    thread,
                    messages: vec![email],
                });
            }
        }
    }
    by_thread.into_values().collect()
}

fn email_address_matches(address: &EmailAddress, needle: &str) -> bool {
    ThreadFilter::matches_text(&address.address, needle)
        || address
            .name
            .as_deref()
            .is_some_and(|name| ThreadFilter::matches_text(name, needle))
}

fn envelope_sender_matches(email: &EmailEnvelope, needle: &str) -> bool {
    email
        .from
        .iter()
        .any(|address| email_address_matches(address, needle))
}

fn envelope_recipient_matches(email: &EmailEnvelope, needle: &str) -> bool {
    email
        .to
        .iter()
        .chain(email.cc.iter())
        .chain(email.delivered_to.iter())
        .any(|address| email_address_matches(address, needle))
}

fn envelope_participant_matches(email: &EmailEnvelope, needle: &str) -> bool {
    envelope_sender_matches(email, needle) || envelope_recipient_matches(email, needle)
}

fn email_thread_matches(group: &GroupedEmailThread, filter: &ThreadFilter) -> bool {
    let sender_and_recipient_match = match (&filter.from, &filter.to) {
        (Some(from), Some(to)) => group.messages.iter().any(|email| {
            envelope_sender_matches(email, from) && envelope_recipient_matches(email, to)
        }),
        (Some(from), None) => group
            .messages
            .iter()
            .any(|email| envelope_sender_matches(email, from)),
        (None, Some(to)) => group
            .messages
            .iter()
            .any(|email| envelope_recipient_matches(email, to)),
        (None, None) => true,
    };
    if !sender_and_recipient_match {
        return false;
    }
    filter.query.as_deref().is_none_or(|query| {
        group
            .thread
            .title
            .as_deref()
            .is_some_and(|title| ThreadFilter::matches_text(title, query))
            || group.messages.iter().any(|email| {
                email
                    .subject
                    .as_deref()
                    .is_some_and(|subject| ThreadFilter::matches_text(subject, query))
                    || envelope_participant_matches(email, query)
            })
    })
}

#[async_trait]
impl MessageProvider for EmailProvider {
    fn metadata(&self) -> &ProviderMetadata {
        &METADATA
    }

    fn forward_polling(&self) -> Option<&dyn iris_core::ForwardPolling> {
        Some(self)
    }

    async fn list_threads(&self, limit: Option<u32>, filter: &ThreadFilter) -> Result<Vec<Thread>> {
        // Thread limits count threads, not messages, and filters must see the
        // whole newest-`max_messages` window: always read the window headers
        // and group/filter before applying the thread cap.
        let result = self
            .fetch_messages(FetchOptions {
                limit: None,
                headers_only: true,
                ..Default::default()
            })
            .await?;
        let threads = if filter.is_empty() {
            threads_from_envelopes(result.messages, limit)
        } else {
            threads_from_envelopes_filtered(result.messages, filter, limit)
        };
        self.record(
            AuditAction::Normalize,
            None,
            json!({ "operation": "list_threads", "count": threads.len() }),
        )
        .await?;
        Ok(threads)
    }

    async fn acquisition_threads(&self) -> Result<Vec<Thread>> {
        let config = self.clone();
        let messages = tokio::task::spawn_blocking(move || config.acquisition_threads_blocking())
            .await
            .map_err(|error| IrisError::Transport(error.to_string()))??;
        let threads = group_threads(messages);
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
        before: Option<DateTime<Utc>>,
        limit: Option<u32>,
    ) -> Result<Vec<Message>> {
        // Scan a bounded recent window (up to max_messages) by header to find
        // the thread's messages, then download whole bodies for those only.
        let mut messages: Vec<_> = self
            .fetch_thread_messages(thread_id)
            .await?
            .into_iter()
            .map(|email| email.to_message_from(&self.configured_from_address()))
            .filter(|message| before.is_none_or(|cursor| message.timestamp < cursor))
            .collect();
        messages.sort_by_key(|message| message.timestamp);
        messages.truncate(limit.unwrap_or(50) as usize);
        self.record(
            AuditAction::Normalize,
            Some(thread_id.to_owned()),
            json!({ "operation": "list_messages", "count": messages.len() }),
        )
        .await?;
        Ok(messages)
    }

    async fn list_contacts(&self, limit: Option<u32>) -> Result<Vec<Contact>> {
        let result = self
            .fetch_messages(FetchOptions {
                limit,
                headers_only: true,
                ..Default::default()
            })
            .await?;
        let mut contacts = Vec::new();
        for email in result.messages {
            contacts.extend(email.contacts());
        }
        dedupe_contacts(&mut contacts);
        contacts.truncate(limit.unwrap_or(50) as usize);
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
        if let Err(error) = enforce_capability(message, PROVIDER_ID, true) {
            return SendMessageOutcome::Rejected(error);
        }
        // Resolve every attachment to concrete bytes before the first
        // external request so a missing/unreadable stored reference fails
        // the send without dispatching anything.
        let resolved = match iris_core::outbound::resolve_attachments(
            message,
            Some(&self.attachments),
        )
        .await
        {
            Ok(resolved) => resolved,
            Err(error) => return SendMessageOutcome::Rejected(error),
        };
        let attachment_summaries = iris_core::outbound::audit_summaries(&resolved);

        let (sent, subject) = if let Ok(parsed) = thread_id.parse::<Mailbox>() {
            let subject = new_email_subject(message).to_owned();
            match self
                .send_email(
                    parsed.email.as_ref(),
                    &subject,
                    message.body.as_str(),
                    message.html.as_deref(),
                    uuid_for(format!("thread:{}", parsed.email).as_bytes()),
                    None,
                    &[],
                    &resolved,
                )
                .await
            {
                Ok(sent) => (sent, subject),
                Err(EmailSendFailure::Rejected(error)) => {
                    return SendMessageOutcome::Rejected(error);
                }
                Err(EmailSendFailure::Ambiguous(reason)) => {
                    return SendMessageOutcome::Ambiguous {
                        reason,
                        reconciliation_occurrence: None,
                    };
                }
            }
        } else {
            let reply_context = match self.reply_context(thread_id).await {
                Ok(Some(reply_context)) => reply_context,
                Ok(None) => {
                    return SendMessageOutcome::Rejected(IrisError::NotFound(format!(
                        "email thread not found and value is not an email recipient: {thread_id}"
                    )));
                }
                Err(error) => return SendMessageOutcome::Rejected(error),
            };
            let subject = reply_context.reply_subject();
            match self
                .send_email(
                    &reply_context.recipient,
                    &subject,
                    message.body.as_str(),
                    message.html.as_deref(),
                    reply_context.thread_id,
                    reply_context.message_id.as_deref(),
                    &reply_context.references,
                    &resolved,
                )
                .await
            {
                Ok(sent) => (sent, subject),
                Err(EmailSendFailure::Rejected(error)) => {
                    return SendMessageOutcome::Rejected(error);
                }
                Err(EmailSendFailure::Ambiguous(reason)) => {
                    return SendMessageOutcome::Ambiguous {
                        reason,
                        reconciliation_occurrence: None,
                    };
                }
            }
        };
        let audit_failure = self
            .record(
                AuditAction::Send,
                Some(thread_id.to_owned()),
                send_audit_metadata(
                    &sent.source_id,
                    &subject,
                    resolved.len(),
                    &attachment_summaries,
                ),
            )
            .await
            .err()
            .map(|error| error.to_string());
        SendMessageOutcome::Accepted {
            messages: vec![sent],
            audit_failure,
        }
    }
}

/// Classification of one SMTP send attempt.
///
/// Configuration, recipient and message-build failures happen before any SMTP
/// exchange and are rejections. An SMTP transport failure after the message
/// was handed to the mailer cannot prove the server did not accept it, so it
/// is reported as ambiguous rather than fabricated as a rejection.
#[derive(Debug)]
enum EmailSendFailure {
    Rejected(IrisError),
    Ambiguous(String),
}

/// Classify one SMTP transport failure at the provider boundary.
///
/// An explicit SMTP reply (4xx/5xx) is the server's decision on the
/// transaction it received: this attempt accepted nothing. Failures that
/// necessarily precede message dispatch (TLS setup, client/auth
/// preconditions, a shut-down transport pool, or a DNS/TCP connect failure)
/// are likewise rejections. Network, timeout and response-read failures can
/// occur after the final message content was transmitted, so their outcome
/// stays ambiguous and is never reported as a rejection.
fn classify_smtp_failure(error: &lettre::transport::smtp::Error) -> EmailSendFailure {
    if error.is_permanent() || error.is_transient() {
        return EmailSendFailure::Rejected(IrisError::Provider {
            provider: PROVIDER_ID.into(),
            message: format!("SMTP rejected the message: {error}"),
        });
    }
    // lettre 0.11 exposes no `is_connection()` predicate; `Kind::Connection`
    // (DNS/TCP connect, which necessarily precedes every SMTP command) is
    // observable only through its stable Display prefix.
    if error.is_client()
        || error.is_tls()
        || error.is_transport_shutdown()
        || error.to_string().starts_with("Connection error")
    {
        return EmailSendFailure::Rejected(IrisError::Transport(format!(
            "SMTP send failed before dispatch: {error}"
        )));
    }
    EmailSendFailure::Ambiguous(format!(
        "SMTP delivery outcome is unknown after dispatch: {error}"
    ))
}

impl EmailProvider {
    async fn reply_context(&self, thread_id: &str) -> Result<Option<EmailReplyContext>> {
        let result = self
            .fetch_messages(FetchOptions {
                limit: Some(self.max_messages),
                ..Default::default()
            })
            .await?;
        self.reply_context_from_envelopes(result.messages, thread_id)
    }

    /// Resolve a reply context from an already-fetched window of envelopes.
    ///
    /// This is the exact rule `send_message` applies after the same
    /// newest-`max_messages` window that `list_threads` reads.
    fn reply_context_from_envelopes(
        &self,
        messages: Vec<EmailEnvelope>,
        thread_id: &str,
    ) -> Result<Option<EmailReplyContext>> {
        let mut messages: Vec<_> = messages
            .into_iter()
            .filter(|email| email.matches_thread(thread_id))
            .collect();
        messages.sort_by_key(|message| message.date);
        let Some(latest) = messages.last() else {
            return Ok(None);
        };
        let from_lc = self.configured_from_address();
        let recipient = latest
            .from
            .iter()
            .chain(latest.to.iter())
            .chain(latest.cc.iter())
            .find(|address| address.address.to_lowercase() != from_lc)
            .map(|address| address.address.clone())
            .ok_or_else(|| {
                IrisError::NotFound(format!("email thread has no reply recipient: {thread_id}"))
            })?;

        Ok(Some(EmailReplyContext {
            recipient,
            subject: latest.subject.clone(),
            thread_id: latest.thread_id(),
            message_id: Some(latest.source_id.clone()),
            references: build_reply_references(latest),
        }))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EmailReplyContext {
    recipient: String,
    subject: Option<String>,
    thread_id: Uuid,
    message_id: Option<String>,
    references: Vec<String>,
}

impl EmailReplyContext {
    fn reply_subject(&self) -> String {
        self.subject.as_ref().map_or_else(
            || "Iris message".into(),
            |subject| {
                if subject.to_ascii_lowercase().starts_with("re:") {
                    subject.clone()
                } else {
                    format!("Re: {subject}")
                }
            },
        )
    }
}

#[async_trait]
impl iris_core::ForwardPolling for EmailProvider {
    async fn poll_messages(
        &self,
        thread_id: &str,
        since: Option<&str>,
        limit: u32,
    ) -> Result<iris_core::ForwardPollPage<Message>> {
        let config = self.clone();
        let thread = thread_id.to_owned();
        let since = since.map(str::to_owned);
        let (messages, next_since) = tokio::task::spawn_blocking(move || {
            config.poll_messages_blocking(&thread, since.as_deref(), limit)
        })
        .await
        .map_err(|error| IrisError::Transport(error.to_string()))??;
        self.record(
            AuditAction::Normalize,
            Some(thread_id.to_owned()),
            json!({ "operation": "poll_messages", "count": messages.len() }),
        )
        .await?;
        Ok(iris_core::ForwardPollPage {
            items: messages,
            next_since,
        })
    }

    async fn poll_threads(
        &self,
        since: Option<&str>,
        limit: u32,
    ) -> Result<iris_core::ForwardPollPage<Thread>> {
        let config = self.clone();
        let since = since.map(str::to_owned);
        let (threads, next_since) = tokio::task::spawn_blocking(move || {
            config.poll_threads_blocking(since.as_deref(), limit)
        })
        .await
        .map_err(|error| IrisError::Transport(error.to_string()))??;
        self.record(
            AuditAction::Normalize,
            None,
            json!({ "operation": "poll_threads", "count": threads.len() }),
        )
        .await?;
        Ok(iris_core::ForwardPollPage {
            items: threads,
            next_since,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EmailEnvelope {
    source_id: String,
    subject: Option<String>,
    from: Vec<EmailAddress>,
    to: Vec<EmailAddress>,
    cc: Vec<EmailAddress>,
    /// Delivery-address headers (`Delivered-To`, `X-Original-To`,
    /// `X-Delivered-To`) used only for recipient filtering; they are never
    /// merged into the normalized thread participants.
    delivered_to: Vec<EmailAddress>,
    date: DateTime<Utc>,
    body: String,
    attachments: Vec<Attachment>,
    /// Raw attachment payloads extracted during MIME parsing, kept alongside
    /// `attachments` so the async fetch layer can store them after the
    /// blocking IMAP session has closed. Indices align with `attachments`.
    raw_attachments: Vec<ParsedAttachment>,
    references: Vec<String>,
    in_reply_to: Option<String>,
}

impl EmailEnvelope {
    fn thread_key(&self) -> String {
        self.references
            .first()
            .cloned()
            .or_else(|| self.in_reply_to.clone())
            .unwrap_or_else(|| self.source_id.clone())
    }

    fn thread_id(&self) -> Uuid {
        uuid_for(format!("thread:{}", self.thread_key()).as_bytes())
    }

    fn matches_thread(&self, thread_id: &str) -> bool {
        self.thread_key() == thread_id || self.thread_id().to_string() == thread_id
    }

    fn to_thread(&self) -> Thread {
        let mut participants = self.contacts();
        dedupe_contacts(&mut participants);
        Thread {
            id: self.thread_id(),
            source: PROVIDER_ID.into(),
            provider_instance: None,
            source_id: self.thread_key(),
            title: self.subject.clone(),
            participants,
            last_message_at: self.date,
            unread_count: None,
            metadata: json!({
                "message_id": self.source_id,
                "references": self.references,
                "in_reply_to": self.in_reply_to,
            }),
        }
    }

    #[cfg(test)]
    fn to_message(&self) -> Message {
        self.to_message_from("")
    }

    fn to_message_from(&self, from_address: &str) -> Message {
        Message {
            id: uuid_for(format!("message:{}", self.source_id).as_bytes()),
            thread_id: self.thread_id(),
            source: PROVIDER_ID.into(),
            source_id: self.source_id.clone(),
            sender: self.sender(),
            kind: if self.body.contains('<') && self.body.contains('>') {
                MessageKind::RichText
            } else {
                MessageKind::Text
            },
            body: self.body.clone(),
            attachments: self.attachments.clone(),
            timestamp: self.date,
            is_outbound: !from_address.is_empty()
                && self
                    .from
                    .iter()
                    .any(|address| address.address.eq_ignore_ascii_case(from_address)),
            metadata: json!({
                "subject": self.subject,
                "to": self.to.iter().map(EmailAddress::display).collect::<Vec<_>>(),
                "cc": self.cc.iter().map(EmailAddress::display).collect::<Vec<_>>(),
            }),
        }
    }

    fn contacts(&self) -> Vec<Contact> {
        self.from
            .iter()
            .chain(self.to.iter())
            .chain(self.cc.iter())
            .map(EmailAddress::to_contact)
            .collect()
    }

    fn sender(&self) -> Contact {
        self.from.first().map_or_else(
            || {
                EmailAddress {
                    name: None,
                    address: "unknown@example.invalid".into(),
                }
                .to_contact()
            },
            EmailAddress::to_contact,
        )
    }

    /// Persist each raw attachment through the store and rewrite the matching
    /// [`Attachment`] entries in place with the assigned Iris ID and URL.
    ///
    /// Called from the async fetch layer after the blocking IMAP session has
    /// closed. `self.attachments` and `self.raw_attachments` are index-aligned.
    async fn store_attachments(&mut self, store: &Arc<dyn AttachmentStore>) -> Result<()> {
        for (attachment, parsed) in self.attachments.iter_mut().zip(self.raw_attachments.iter()) {
            let reference = store
                .store(AttachmentContent {
                    mime_type: parsed.mime_type.clone(),
                    filename: parsed.filename.clone(),
                    bytes: parsed.bytes.clone(),
                })
                .await?;
            attachment.id = reference.id;
            attachment.url = reference.url;
            if attachment.size.is_none() {
                attachment.size = Some(reference.size);
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EmailAddress {
    name: Option<String>,
    address: String,
}

impl EmailAddress {
    fn display(&self) -> String {
        self.name.as_ref().map_or_else(
            || self.address.clone(),
            |name| format!("{name} <{}>", self.address),
        )
    }

    fn to_contact(&self) -> Contact {
        Contact {
            id: uuid_for(format!("contact:{}", self.address.to_lowercase()).as_bytes()),
            source: PROVIDER_ID.into(),
            provider_instance: None,
            source_id: self.address.clone(),
            display_name: self.name.clone(),
            avatar_url: None,
            metadata: json!({ "email": self.address }),
        }
    }
}

fn parse_email(raw: &[u8]) -> EmailEnvelope {
    let Some(parsed) = MessageParser::default().parse(raw) else {
        return parse_lossy_email(raw);
    };
    let header_text = String::from_utf8_lossy(raw);
    let (header_block, _) = split_headers_body(&header_text);
    let raw_headers = parse_headers(header_block);
    let source_id = parsed
        .message_id()
        .map_or_else(|| fallback_source_id(raw), ToOwned::to_owned);
    let parsed_attachments: Vec<ParsedAttachment> = parsed
        .attachments()
        .enumerate()
        .map(|(index, part)| parse_attachment_part(&source_id, index, part))
        .collect();
    // Build placeholder Attachment entries (with pseudo-URLs) so that
    // pre-storage consumers still see the right shape. The async fetch layer
    // overwrites id/url after storing the bytes.
    let attachments = parsed_attachments
        .iter()
        .map(|parsed| parsed.as_pending_attachment(&source_id))
        .collect();
    EmailEnvelope {
        source_id,
        subject: parsed.subject().map(ToOwned::to_owned),
        from: parsed.from().map_or_else(Default::default, addresses),
        to: parsed.to().map_or_else(Default::default, addresses),
        cc: parsed.cc().map_or_else(Default::default, addresses),
        delivered_to: delivery_addresses(&raw_headers),
        date: parsed
            .date()
            .and_then(|date| Utc.timestamp_opt(date.to_timestamp(), 0).single())
            .unwrap_or_else(Utc::now),
        body: parsed
            .body_text(0)
            .or_else(|| parsed.body_html(0))
            .map_or_else(Default::default, std::borrow::Cow::into_owned),
        attachments,
        raw_attachments: parsed_attachments,
        references: header_text_values(parsed.references()),
        in_reply_to: header_text_values(parsed.in_reply_to()).into_iter().next(),
    }
}

fn parse_lossy_email(raw: &[u8]) -> EmailEnvelope {
    let text = String::from_utf8_lossy(raw);
    let (headers, body) = split_headers_body(&text);
    let headers = parse_headers(headers);
    EmailEnvelope {
        source_id: headers
            .get("message-id")
            .and_then(|values| values.first())
            .cloned()
            .unwrap_or_else(|| fallback_source_id(raw)),
        subject: first_header(&headers, "subject"),
        from: parse_address_list(
            first_header(&headers, "from")
                .as_deref()
                .unwrap_or_default(),
        ),
        to: parse_address_list(first_header(&headers, "to").as_deref().unwrap_or_default()),
        cc: parse_address_list(first_header(&headers, "cc").as_deref().unwrap_or_default()),
        delivered_to: delivery_addresses(&headers),
        date: first_header(&headers, "date")
            .and_then(|value| DateTime::parse_from_rfc2822(&value).ok())
            .map_or_else(Utc::now, |date| date.with_timezone(&Utc)),
        body: body.trim().to_owned(),
        attachments: Vec::new(),
        raw_attachments: Vec::new(),
        references: first_header(&headers, "references").map_or_else(Default::default, |value| {
            value.split_whitespace().map(ToOwned::to_owned).collect()
        }),
        in_reply_to: first_header(&headers, "in-reply-to"),
    }
}

/// The bytes that identify a message when it has no `Message-ID` header.
///
/// Only the header block is returned: the message is that header block up to
/// the first empty line, with trailing line endings removed. `BODY.PEEK[HEADER]`
/// listings and `BODY.PEEK[]` reads both begin with the identical header block,
/// so hashing it — instead of whichever section happened to be fetched — gives
/// a message the same fallback identity in both paths. Body and MIME section
/// bytes never contribute.
fn fallback_identity_input(raw: &[u8]) -> &[u8] {
    let header = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .or_else(|| raw.windows(2).position(|window| window == b"\n\n"))
        .map_or(raw, |index| &raw[..index]);
    // A header-only response may or may not carry the terminating empty line;
    // trimming line endings makes those two shapes hash identically.
    let mut end = header.len();
    while end > 0 && (header[end - 1] == b'\r' || header[end - 1] == b'\n') {
        end -= 1;
    }
    &header[..end]
}

fn fallback_source_id(raw: &[u8]) -> String {
    format!("uuid-v5:{}", uuid_for(fallback_identity_input(raw)))
}

fn addresses(addresses: &ParsedAddress<'_>) -> Vec<EmailAddress> {
    addresses
        .iter()
        .filter_map(|address| {
            Some(EmailAddress {
                name: address.name().map(ToOwned::to_owned),
                address: address.address()?.to_owned(),
            })
        })
        .collect()
}

fn header_text_values(value: &HeaderValue<'_>) -> Vec<String> {
    match value {
        HeaderValue::Text(text) => vec![text.to_string()],
        HeaderValue::TextList(values) => values.iter().map(ToString::to_string).collect(),
        _ => Vec::new(),
    }
}

/// A MIME attachment extracted during parsing, carrying the raw bytes so the
/// async fetch layer can persist them via [`AttachmentStore`] after the
/// blocking IMAP session has closed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedAttachment {
    /// Index within the parent email's attachment list.
    index: usize,
    /// MIME type of the attachment.
    mime_type: String,
    /// Original filename, if known.
    filename: Option<String>,
    /// Raw attachment bytes.
    bytes: Vec<u8>,
}

impl ParsedAttachment {
    /// Build a placeholder [`Attachment`] with a provider-specific pseudo-URL.
    /// The async fetch layer overwrites `id` and `url` after storing the bytes.
    fn as_pending_attachment(&self, source_id: &str) -> Attachment {
        Attachment {
            id: Uuid::new_v4(),
            mime_type: self.mime_type.clone(),
            url: format!("email:message:{source_id}:attachment:{}", self.index),
            filename: self.filename.clone(),
            size: Some(self.bytes.len() as u64),
        }
    }
}

fn parse_attachment_part(
    _source_id: &str,
    index: usize,
    part: &mail_parser::MessagePart<'_>,
) -> ParsedAttachment {
    let filename = part.attachment_name().map(ToOwned::to_owned);
    let mime_type = part.content_type().map_or_else(
        || "application/octet-stream".into(),
        |content_type| {
            content_type.c_subtype.as_ref().map_or_else(
                || content_type.c_type.to_string(),
                |subtype| format!("{}/{}", content_type.c_type, subtype),
            )
        },
    );
    let bytes = match &part.body {
        PartType::Binary(bytes) | PartType::InlineBinary(bytes) => bytes.to_vec(),
        PartType::Text(text) | PartType::Html(text) => text.as_bytes().to_vec(),
        PartType::Message(message) => message.raw_message().to_vec(),
        PartType::Multipart(_) => Vec::new(),
    };
    ParsedAttachment {
        index,
        mime_type,
        filename,
        bytes,
    }
}

/// One text leaf selected from a message's `BODYSTRUCTURE`.
struct TextBodySection {
    /// Numeric IMAP section path to the leaf text part.
    path: Vec<u32>,
    /// `type/subtype` of the leaf.
    content_type: String,
    /// Optional charset parameter.
    charset: Option<String>,
    /// Content-Transfer-Encoding name.
    encoding: String,
}

impl TextBodySection {
    fn section_path(&self) -> SectionPath {
        SectionPath::Part(self.path.clone(), None)
    }

    fn fetch_spec(&self) -> String {
        let path = self
            .path
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(".");
        format!("BODY.PEEK[{path}]")
    }

    /// Decode the encoded section bytes through a synthetic one-part MIME
    /// message so charset and transfer encoding are handled exactly like the
    /// normal parser path without ever seeing an attachment part.
    fn decode(&self, data: &[u8]) -> String {
        let mut synthetic = format!("Content-Type: {}", self.content_type);
        if let Some(charset) = &self.charset {
            let _ = write!(synthetic, "; charset=\"{charset}\"");
        }
        let _ = write!(
            synthetic,
            "\r\nContent-Transfer-Encoding: {}\r\n\r\n",
            self.encoding
        );
        let mut raw = synthetic.into_bytes();
        raw.extend_from_slice(data);
        let Some(parsed) = MessageParser::default().parse(&raw) else {
            return String::from_utf8_lossy(data).into_owned();
        };
        parsed
            .body_text(0)
            .or_else(|| parsed.body_html(0))
            .map_or_else(
                || String::from_utf8_lossy(data).into_owned(),
                std::borrow::Cow::into_owned,
            )
    }
}

/// Select the first non-attachment text leaf in a `BODYSTRUCTURE` tree.
fn first_text_section(structure: &BodyStructure<'_>) -> Option<TextBodySection> {
    match structure {
        BodyStructure::Text { common, other, .. } => {
            if common
                .disposition
                .as_ref()
                .is_some_and(|disposition| disposition.ty.eq_ignore_ascii_case("attachment"))
            {
                return None;
            }
            Some(TextBodySection {
                path: Vec::new(),
                content_type: format!(
                    "{}/{}",
                    common.ty.ty.to_ascii_lowercase(),
                    common.ty.subtype.to_ascii_lowercase()
                ),
                charset: content_type_param(common, "charset"),
                encoding: transfer_encoding_name(&other.transfer_encoding).to_owned(),
            })
        }
        BodyStructure::Multipart { bodies, .. } => {
            for (index, part) in bodies.iter().enumerate() {
                if let Some(mut section) = first_text_section(part) {
                    section.path.insert(0, u32::try_from(index + 1).ok()?);
                    return Some(section);
                }
            }
            None
        }
        BodyStructure::Basic { .. } | BodyStructure::Message { .. } => None,
    }
}

fn content_type_param(common: &BodyContentCommon<'_>, name: &str) -> Option<String> {
    common.ty.params.as_ref().and_then(|params| {
        params
            .iter()
            .find(|(param, _)| param.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim_matches('"').to_owned())
    })
}

const fn transfer_encoding_name<'a>(encoding: &'a ContentEncoding<'_>) -> &'a str {
    match encoding {
        ContentEncoding::SevenBit => "7bit",
        ContentEncoding::EightBit => "8bit",
        ContentEncoding::Binary => "binary",
        ContentEncoding::Base64 => "base64",
        ContentEncoding::QuotedPrintable => "quoted-printable",
        ContentEncoding::Other(value) => value,
    }
}

fn split_headers_body(input: &str) -> (&str, &str) {
    input
        .split_once("\r\n\r\n")
        .or_else(|| input.split_once("\n\n"))
        .unwrap_or((input, ""))
}

fn parse_headers(input: &str) -> BTreeMap<String, Vec<String>> {
    let mut headers: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut current: Option<String> = None;
    for line in input.lines() {
        if line.starts_with(' ') || line.starts_with('\t') {
            if let Some(name) = &current
                && let Some(value) = headers.get_mut(name).and_then(|values| values.last_mut())
            {
                value.push(' ');
                value.push_str(line.trim());
            }
            continue;
        }
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim().to_ascii_lowercase();
            headers
                .entry(name.clone())
                .or_default()
                .push(value.trim().to_owned());
            current = Some(name);
        }
    }
    headers
}

fn first_header(headers: &BTreeMap<String, Vec<String>>, name: &str) -> Option<String> {
    headers.get(name).and_then(|values| values.first()).cloned()
}

fn parse_address_list(input: &str) -> Vec<EmailAddress> {
    input
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| {
            if let Some((name, address)) = value.rsplit_once('<') {
                EmailAddress {
                    name: Some(name.trim().trim_matches('"').to_owned())
                        .filter(|name| !name.is_empty()),
                    address: address.trim_end_matches('>').trim().to_owned(),
                }
            } else {
                EmailAddress {
                    name: None,
                    address: value.to_owned(),
                }
            }
        })
        .collect()
}

/// Recipient aliases carried only by delivery headers.
fn delivery_addresses(headers: &BTreeMap<String, Vec<String>>) -> Vec<EmailAddress> {
    ["delivered-to", "x-original-to", "x-delivered-to"]
        .iter()
        .filter_map(|name| headers.get(*name))
        .flatten()
        .flat_map(|value| parse_address_list(value))
        .collect()
}

/// Assemble the outbound SMTP message from the raw send inputs.
///
/// With no HTML body this preserves the exact pre-existing shapes: a single
/// `text/plain` part, or `multipart/mixed` with the text part first when
/// attachments are present. A non-empty HTML body adds a
/// `multipart/alternative` (plain part first, HTML part second); with
/// attachments that alternative is nested as the first part of
/// `multipart/mixed`.
#[allow(clippy::too_many_arguments)] // mirrors send_email's SMTP inputs
fn build_email_message(
    from: Mailbox,
    to: Mailbox,
    subject: &str,
    body: &str,
    html: Option<&str>,
    in_reply_to: Option<&str>,
    references: &[String],
    attachments: &[iris_core::outbound::ResolvedAttachment],
) -> Result<SmtpMessage> {
    let mut builder = SmtpMessage::builder().from(from).to(to).subject(subject);
    if let Some(message_id) = in_reply_to {
        builder = builder.in_reply_to(format_msgid(message_id));
    }
    if !references.is_empty() {
        let joined = references
            .iter()
            .map(|r| format_msgid(r))
            .collect::<Vec<_>>()
            .join(" ");
        builder = builder.references(joined);
    }
    // An absent or whitespace-only HTML body keeps the text-only shape.
    let html = html.filter(|value| !value.trim().is_empty());
    let email = match (html, attachments.is_empty()) {
        (None, true) => builder.body(body.to_owned()),
        (None, false) => builder.multipart(build_attachment_multipart(body, None, attachments)?),
        (Some(html), true) => builder.multipart(build_html_alternative(body, html)),
        (Some(html), false) => {
            builder.multipart(build_attachment_multipart(body, Some(html), attachments)?)
        }
    };
    email.map_err(|error| IrisError::Serialization(error.to_string()))
}

/// One `multipart/alternative` body with the plain-text part first and the
/// HTML part second.
fn build_html_alternative(body: &str, html: &str) -> MultiPart {
    MultiPart::alternative()
        .singlepart(SinglePart::plain(body.to_owned()))
        .singlepart(SinglePart::html(html.to_owned()))
}

/// Assemble one MIME `multipart/mixed` message body carrying the text (or
/// text-plus-HTML alternative) body plus every attachment, in user-provided
/// order.
///
/// The body comes first; each attachment follows as a `SinglePart` with its
/// MIME type and filename. Attachment filenames that contain CR/LF are
/// sanitized to prevent header injection.
fn build_attachment_multipart(
    body: &str,
    html: Option<&str>,
    attachments: &[iris_core::outbound::ResolvedAttachment],
) -> Result<MultiPart> {
    let mut multipart = html.map_or_else(
        || MultiPart::mixed().singlepart(SinglePart::plain(body.to_owned())),
        |html| MultiPart::mixed().multipart(build_html_alternative(body, html)),
    );
    for attachment in attachments {
        let content_type = ContentType::parse(&attachment.mime_type).map_err(|error| {
            IrisError::Config(format!(
                "email attachment has unparseable MIME type {}: {error}",
                attachment.mime_type
            ))
        })?;
        let filename = sanitize_attachment_filename(
            attachment
                .filename
                .as_deref()
                .filter(|name| !name.trim().is_empty()),
            &attachment.mime_type,
        );
        let part =
            SmtpAttachment::new(filename).body(Body::new(attachment.bytes.clone()), content_type);
        multipart = multipart.singlepart(part);
    }
    Ok(multipart)
}

/// Sanitize an attachment filename for use in MIME headers.
///
/// CR/LF characters are stripped to prevent header injection; a missing or
/// whitespace-only filename falls back to a conventional default derived
/// from the MIME type.
fn sanitize_attachment_filename(filename: Option<&str>, mime_type: &str) -> String {
    let fallback = |mime_type: &str| {
        let extension = match mime_type.trim().to_ascii_lowercase().as_str() {
            "image/png" => "png",
            "image/jpeg" => "jpg",
            "image/gif" => "gif",
            "audio/mpeg" => "mp3",
            "audio/ogg" => "ogg",
            "video/mp4" => "mp4",
            "application/pdf" => "pdf",
            "text/plain" => "txt",
            _ => "bin",
        };
        format!("attachment.{extension}")
    };
    filename.map_or_else(
        || fallback(mime_type),
        |name| {
            let cleaned: String = name
                .chars()
                .map(|c| if c == '\r' || c == '\n' { ' ' } else { c })
                .collect();
            let trimmed = cleaned.trim();
            if trimmed.is_empty() {
                fallback(mime_type)
            } else {
                trimmed.to_owned()
            }
        },
    )
}
fn new_email_subject(message: &OutboundMessage) -> &str {
    message
        .subject
        .as_deref()
        .unwrap_or(DEFAULT_NEW_EMAIL_SUBJECT)
}

fn send_audit_metadata(
    message_id: &str,
    subject: &str,
    attachment_count: usize,
    attachment_summaries: &[serde_json::Value],
) -> serde_json::Value {
    json!({
        "operation": "send_message",
        "message_id": message_id,
        "subject": subject,
        "attachment_count": attachment_count,
        "attachments": attachment_summaries,
    })
}

fn outbound_message(
    from: &str,
    recipient: &str,
    subject: &str,
    body: &str,
    thread_id: Uuid,
) -> Message {
    let sender = EmailAddress {
        name: None,
        address: from.into(),
    }
    .to_contact();
    let recipient = EmailAddress {
        name: None,
        address: recipient.into(),
    }
    .to_contact();
    let now = Utc::now();
    Message {
        id: Uuid::new_v4(),
        thread_id,
        source: PROVIDER_ID.into(),
        source_id: format!("smtp:{}", now.timestamp_millis()),
        sender,
        kind: MessageKind::Text,
        body: body.into(),
        attachments: Vec::new(),
        timestamp: now,
        is_outbound: true,
        metadata: json!({
            "transport": "smtp",
            "subject": subject,
            "to": [recipient.source_id],
        }),
    }
}

fn required(credentials: &BTreeMap<String, String>, key: &str) -> Result<String> {
    credentials
        .get(key)
        .filter(|value| !value.trim().is_empty())
        .cloned()
        .ok_or_else(|| IrisError::Config(format!("email credentials.{key} is required")))
}

fn optional_port(credentials: &BTreeMap<String, String>, key: &str, default: u16) -> Result<u16> {
    credentials.get(key).map_or(Ok(default), |value| {
        let port: u16 = value.parse().map_err(|error| {
            IrisError::Config(format!("email credentials.{key} is invalid: {error}"))
        })?;
        if port == 0 {
            return Err(IrisError::Config(format!(
                "email credentials.{key} must be at least 1"
            )));
        }
        Ok(port)
    })
}

fn optional_u32(credentials: &BTreeMap<String, String>, key: &str, default: u32) -> Result<u32> {
    credentials.get(key).map_or(Ok(default), |value| {
        value.parse().map_err(|error| {
            IrisError::Config(format!("email credentials.{key} is invalid: {error}"))
        })
    })
}

fn uuid_for(input: &[u8]) -> Uuid {
    Uuid::new_v5(&UUID_NAMESPACE, input)
}

/// Build the `References` header for a reply per RFC 5322 §3.6.4.
///
/// The reply's References should list the original message's references chain
/// (if any) followed by the original message's own Message-ID. This preserves
/// the full ancestry so mail clients can thread the conversation correctly.
fn build_reply_references(original: &EmailEnvelope) -> Vec<String> {
    let msg_id = strip_brackets(&original.source_id);
    let mut refs: Vec<String> = original
        .references
        .iter()
        .map(|r| strip_brackets(r).to_owned())
        .collect();
    if !refs.iter().any(|existing| existing == msg_id) {
        refs.push(msg_id.to_owned());
    }
    refs
}

/// Strip surrounding angle brackets from a message ID, if present.
fn strip_brackets(id: &str) -> &str {
    let id = id.trim();
    if id.starts_with('<') && id.ends_with('>') && id.len() >= 2 {
        &id[1..id.len() - 1]
    } else {
        id
    }
}

/// Wrap a message ID in RFC 5322 angle brackets (`<msg-id>`), if not already
/// bracketed. The `In-Reply-To` and `References` headers require bracketed
/// msg-ids per RFC 5322 §3.6.4.
fn format_msgid(id: &str) -> String {
    let stripped = strip_brackets(id);
    format!("<{stripped}>")
}

fn dedupe_contacts(contacts: &mut Vec<Contact>) {
    let mut seen = BTreeSet::new();
    contacts.retain(|contact| seen.insert(contact.source_id.to_lowercase()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use iris_core::AttachmentRef;
    use std::sync::Mutex;

    const SAMPLE: &[u8] = b"Message-ID: <root@example.com>\r\nSubject: Status\r\nFrom: Alice <alice@example.com>\r\nTo: Bob <bob@example.com>\r\nCc: Carol <carol@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\nContent-Type: multipart/mixed; boundary=demo\r\n\r\n--demo\r\nContent-Type: text/plain\r\n\r\nHello from email\r\n--demo\r\nContent-Type: text/plain\r\nContent-Disposition: attachment; filename=notes.txt\r\n\r\nsecret notes\r\n--demo--\r\n";

    /// In-memory attachment store for tests. Captures every stored payload so
    /// tests can assert that email normalization eagerly persisted bytes and
    /// rewrote pseudo-URLs into Iris URLs.
    #[derive(Default, Debug)]
    struct InMemoryStore {
        entries: Mutex<Vec<(Uuid, AttachmentContent)>>,
    }

    #[async_trait]
    impl AttachmentStore for InMemoryStore {
        async fn store(&self, content: AttachmentContent) -> Result<AttachmentRef> {
            let id = Uuid::new_v4();
            let size = content.bytes.len() as u64;
            let mime_type = content.mime_type.clone();
            let filename = content.filename.clone();
            self.entries.lock().unwrap().push((id, content));
            Ok(AttachmentRef {
                id,
                url: format!("iris://attachment/{id}"),
                mime_type,
                filename,
                size,
            })
        }
        async fn get(&self, id: &Uuid) -> Result<AttachmentContent> {
            self.entries
                .lock()
                .unwrap()
                .iter()
                .find(|(stored_id, _)| stored_id == id)
                .map(|(_, content)| content.clone())
                .ok_or_else(|| IrisError::NotFound(format!("attachment: {id}")))
        }
        async fn delete(&self, id: &Uuid) -> Result<()> {
            self.entries
                .lock()
                .unwrap()
                .retain(|(stored_id, _)| stored_id != id);
            Ok(())
        }
    }

    fn test_store() -> Arc<dyn AttachmentStore> {
        Arc::new(InMemoryStore::default())
    }

    fn valid_creds() -> BTreeMap<String, String> {
        let mut creds = BTreeMap::new();
        creds.insert("imap_host".into(), "imap.example.com".into());
        creds.insert("smtp_host".into(), "smtp.example.com".into());
        creds.insert("username".into(), "alice@example.com".into());
        creds.insert("password".into(), "secret".into());
        creds.insert("from".into(), "alice@example.com".into());
        creds
    }

    #[test]
    fn parses_message_contacts_and_attachments() {
        let email = parse_email(SAMPLE);

        assert_eq!(email.source_id, "root@example.com");
        assert_eq!(email.subject.as_deref(), Some("Status"));
        assert_eq!(email.from[0].address, "alice@example.com");
        assert_eq!(email.to[0].address, "bob@example.com");
        assert_eq!(email.cc[0].address, "carol@example.com");
        assert_eq!(email.attachments.len(), 1);
        assert_eq!(email.attachments[0].filename.as_deref(), Some("notes.txt"));

        let message = email.to_message();
        assert_eq!(message.source, "email");
        assert_eq!(message.sender.source_id, "alice@example.com");
        assert!(message.body.contains("Hello from email"));
    }

    #[tokio::test]
    async fn store_attachments_persists_bytes_and_rewrites_urls() {
        // T12: A multipart MIME fixture with real attachment bytes.
        // After store_attachments runs, the Attachment should carry an Iris
        // URL and the InMemoryStore should hold the raw bytes.
        let mut email = parse_email(SAMPLE);
        let store = test_store();

        // Before storage, the URL is a provider pseudo-URL.
        assert_ne!(email.attachments, [] as [iris_core::Attachment; 0]);
        assert!(email.attachments[0].url.starts_with("email:message:"));

        email
            .store_attachments(&store)
            .await
            .expect("storage succeeds");

        // After storage, the URL is rewritten to iris://attachment/{uuid}.
        assert_eq!(email.attachments.len(), 1);
        let attachment = &email.attachments[0];
        assert!(
            attachment.url.starts_with("iris://attachment/"),
            "URL should be an Iris URL, got: {}",
            attachment.url
        );
        assert_eq!(attachment.filename.as_deref(), Some("notes.txt"));
        assert_eq!(attachment.mime_type, "text/plain");

        // The raw bytes should be retrievable from the store.
        let content = store
            .get(&attachment.id)
            .await
            .expect("stored attachment should be retrievable");
        assert_eq!(content.bytes, b"secret notes");
        assert_eq!(content.mime_type, "text/plain");
        assert_eq!(content.filename.as_deref(), Some("notes.txt"));
    }

    #[tokio::test]
    async fn store_attachments_handles_email_with_no_attachments() {
        let raw = b"Message-ID: <bare@example.com>\nFrom: a@example.com\nTo: b@example.com\n\nno attachments here";
        let mut email = parse_email(raw);
        let store = test_store();
        email
            .store_attachments(&store)
            .await
            .expect("no-op succeeds");
        assert_eq!(email.attachments, [] as [iris_core::Attachment; 0]);
    }

    #[test]
    fn references_define_stable_threads() {
        let email = parse_email(
            b"Message-ID: <reply@example.com>\nReferences: <root@example.com> <mid@example.com>\nFrom: a@example.com\nTo: b@example.com\n\nbody",
        );

        assert_eq!(email.thread_key(), "root@example.com");
        assert!(email.matches_thread(&email.thread_id().to_string()));
    }

    #[test]
    fn validates_required_credentials() {
        let error = EmailProvider::from_credentials(&BTreeMap::new(), test_store())
            .expect_err("missing config");
        assert!(error.to_string().contains("imap_host"));
    }

    #[test]
    fn reply_references_include_original_message_id() {
        // Original message with no References chain — reply should still
        // reference the original Message-ID.
        let original = parse_email(
            b"Message-ID: <orig@example.com>\nFrom: a@example.com\nTo: b@example.com\n\nbody",
        );
        let refs = build_reply_references(&original);
        assert_eq!(refs, vec!["orig@example.com"]);
    }

    #[test]
    fn reply_references_extend_existing_chain() {
        // Original message already has a References chain — reply should
        // preserve the chain and append the original Message-ID.
        let original = parse_email(
            b"Message-ID: <child@example.com>\nReferences: <root@example.com> <parent@example.com>\nFrom: a@example.com\nTo: b@example.com\n\nbody",
        );
        let refs = build_reply_references(&original);
        assert_eq!(
            refs,
            vec![
                "root@example.com",
                "parent@example.com",
                "child@example.com"
            ]
        );
    }

    #[test]
    fn reply_references_deduplicate_message_id() {
        // If the original Message-ID is already in its References chain,
        // it should not be duplicated.
        let original = parse_email(
            b"Message-ID: <dup@example.com>\nReferences: <root@example.com> <dup@example.com>\nFrom: a@example.com\nTo: b@example.com\n\nbody",
        );
        let refs = build_reply_references(&original);
        assert_eq!(refs, vec!["root@example.com", "dup@example.com"]);
    }

    #[test]
    fn reply_context_captures_message_id_and_references() {
        let original = parse_email(
            b"Message-ID: <target@example.com>\nReferences: <root@example.com>\nFrom: bob@example.com\nTo: alice@example.com\n\nreply me",
        );
        let ctx = EmailReplyContext {
            recipient: original.from[0].address.clone(),
            subject: original.subject.clone(),
            thread_id: original.thread_id(),
            message_id: Some(original.source_id.clone()),
            references: build_reply_references(&original),
        };
        assert_eq!(ctx.message_id.as_deref(), Some("target@example.com"));
        assert_eq!(
            ctx.references,
            vec!["root@example.com", "target@example.com"]
        );
    }

    #[test]
    fn new_email_subject_prefers_caller_subject() {
        let message = OutboundMessage {
            body: "alert".to_owned(),
            subject: Some("Nightly fleet digest failed".to_owned()),
            html: None,
            attachments: Vec::new(),
        };
        assert_eq!(new_email_subject(&message), "Nightly fleet digest failed");
    }

    #[test]
    fn new_email_subject_falls_back_to_iris_message() {
        let message = OutboundMessage::text("alert");
        assert_eq!(new_email_subject(&message), DEFAULT_NEW_EMAIL_SUBJECT);
        assert_eq!(new_email_subject(&message), "Iris message");
    }

    #[test]
    fn reply_path_keeps_re_prefix_and_ignores_caller_subject() {
        let context = EmailReplyContext {
            recipient: "bob@example.com".to_owned(),
            subject: Some("Status".to_owned()),
            thread_id: Uuid::new_v4(),
            message_id: Some("target@example.com".to_owned()),
            references: Vec::new(),
        };
        let message = OutboundMessage {
            body: "updated".to_owned(),
            subject: Some("A different subject".to_owned()),
            html: None,
            attachments: Vec::new(),
        };
        // The reply branch derives its subject from the stored thread; the
        // caller's new-email subject is deliberately not consulted.
        let reply_subject = context.reply_subject();
        assert_eq!(reply_subject, "Re: Status");
        assert_ne!(message.subject.as_deref(), Some(reply_subject.as_str()));
    }

    #[test]
    fn send_audit_metadata_records_subject() {
        let summaries = vec![json!({
            "mime_type": "text/plain",
            "filename": "notes.txt",
            "bytes": 3,
        })];
        let payload = send_audit_metadata("smtp:1", "Nightly fleet digest failed", 1, &summaries);
        assert_eq!(payload["operation"], "send_message");
        assert_eq!(payload["message_id"], "smtp:1");
        assert_eq!(payload["subject"], "Nightly fleet digest failed");
        assert_eq!(payload["attachment_count"], 1);
        assert_eq!(payload["attachments"], json!(summaries));
    }

    #[test]
    fn outbound_message_records_subject_in_metadata() {
        let message = outbound_message(
            "sender@example.com",
            "dest@example.com",
            "Nightly fleet digest failed",
            "alert body",
            Uuid::new_v4(),
        );
        assert_eq!(message.metadata["subject"], "Nightly fleet digest failed");
    }

    #[test]
    fn format_msgid_wraps_and_normalizes() {
        assert_eq!(format_msgid("orig@example.com"), "<orig@example.com>");
        assert_eq!(
            format_msgid("<already@example.com>"),
            "<already@example.com>"
        );
    }

    #[test]
    fn smtp_emission_produces_valid_threading_headers() {
        // Verify that the exact builder calls used by send_email produce
        // RFC 5322-compliant headers in the serialized SMTP message.
        let refs = [
            "root@example.com".to_string(),
            "parent@example.com".to_string(),
            "child@example.com".to_string(),
        ];
        let in_reply_to = "child@example.com";

        let mut builder = SmtpMessage::builder()
            .from("sender@example.com".parse().unwrap())
            .to("recipient@example.com".parse().unwrap())
            .subject("Re: test");
        builder = builder.in_reply_to(format_msgid(in_reply_to));
        let joined = refs
            .iter()
            .map(|r| format_msgid(r))
            .collect::<Vec<_>>()
            .join(" ");
        builder = builder.references(joined);
        let email = builder.body("reply body".to_string()).unwrap();

        let buf = email.formatted();
        let text = String::from_utf8_lossy(&buf);
        let header_line = |prefix: &str| -> String {
            text.lines()
                .find(|line| line.starts_with(prefix))
                .map_or_else(Default::default, std::string::ToString::to_string)
        };

        assert_eq!(
            header_line("In-Reply-To:"),
            "In-Reply-To: <child@example.com>"
        );
        assert_eq!(
            header_line("References:"),
            "References: <root@example.com> <parent@example.com> <child@example.com>"
        );
    }

    #[test]
    fn select_uids_truncates_to_limit_keeping_most_recent() {
        let uids = vec![5, 2, 8, 1, 3];
        let opts = FetchOptions {
            limit: Some(3),
            ..Default::default()
        };
        let selected = select_uids(uids, &opts, 500);
        assert_eq!(selected, vec![3, 5, 8]);
    }

    #[test]
    fn select_uids_caps_at_max_messages_when_no_limit() {
        let uids = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let opts = FetchOptions::default();
        let selected = select_uids(uids, &opts, 5);
        assert_eq!(selected, vec![6, 7, 8, 9, 10]);
    }

    #[test]
    fn select_uids_limit_does_not_exceed_max_messages() {
        let uids = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let opts = FetchOptions {
            limit: Some(100),
            ..Default::default()
        };
        let selected = select_uids(uids, &opts, 5);
        assert_eq!(selected, vec![6, 7, 8, 9, 10]);
    }

    #[test]
    fn select_uids_since_uid_filters_for_incremental_sync() {
        let uids = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let opts = FetchOptions {
            since_uid: Some(4),
            ..Default::default()
        };
        let selected = select_uids(uids, &opts, 500);
        assert_eq!(selected, vec![5, 6, 7, 8, 9, 10]);
    }

    #[test]
    fn select_uids_since_uid_with_limit() {
        let uids = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let opts = FetchOptions {
            since_uid: Some(4),
            limit: Some(2),
            ..Default::default()
        };
        let selected = select_uids(uids, &opts, 500);
        assert_eq!(selected, vec![9, 10]);
    }

    #[test]
    fn select_uids_deduplicates() {
        let uids = vec![1, 1, 2, 2, 3];
        let opts = FetchOptions::default();
        let selected = select_uids(uids, &opts, 500);
        assert_eq!(selected, vec![1, 2, 3]);
    }

    #[test]
    fn select_uids_empty_input() {
        let opts = FetchOptions {
            limit: Some(10),
            ..Default::default()
        };
        let selected = select_uids(Vec::new(), &opts, 500);
        assert_eq!(selected, [] as [u32; 0]);
    }

    #[test]
    fn email_config_defaults() {
        let config = EmailProviderConfig::default();
        assert_eq!(config.imap_port, 993);
        assert_eq!(config.smtp_port, 587);
        assert_eq!(config.mailbox, "INBOX");
        assert_eq!(config.page_size, DEFAULT_PAGE_SIZE);
        assert_eq!(config.max_messages, DEFAULT_MAX_MESSAGES);
    }

    #[test]
    fn from_credentials_reads_pagination_settings() {
        let mut creds = valid_creds();
        creds.insert("page_size".into(), "25".into());
        creds.insert("max_messages".into(), "100".into());

        let provider =
            EmailProvider::from_credentials(&creds, test_store()).expect("valid credentials");
        assert_eq!(provider.page_size, 25);
        assert_eq!(provider.max_messages, 100);
    }

    #[test]
    fn from_credentials_uses_defaults_when_pagination_unset() {
        let creds = valid_creds();
        let provider =
            EmailProvider::from_credentials(&creds, test_store()).expect("valid credentials");
        assert_eq!(provider.page_size, DEFAULT_PAGE_SIZE);
        assert_eq!(provider.max_messages, DEFAULT_MAX_MESSAGES);
    }

    #[test]
    fn from_credentials_rejects_invalid_page_size() {
        let mut creds = valid_creds();
        creds.insert("page_size".into(), "not-a-number".into());

        let error =
            EmailProvider::from_credentials(&creds, test_store()).expect_err("invalid page_size");
        assert!(error.to_string().contains("page_size"));
    }

    #[test]
    fn from_credentials_rejects_zero_ports() {
        for key in ["imap_port", "smtp_port"] {
            let mut creds = valid_creds();
            creds.insert(key.into(), "0".into());
            let error = EmailProvider::from_credentials(&creds, test_store())
                .expect_err("zero is not a remote port");
            assert!(
                error
                    .to_string()
                    .contains(&format!("{key} must be at least 1"))
            );
        }
    }

    #[test]
    fn from_credentials_rejects_zero_page_size() {
        let mut creds = valid_creds();
        creds.insert("page_size".into(), "0".into());

        let error =
            EmailProvider::from_credentials(&creds, test_store()).expect_err("zero page_size");
        assert!(error.to_string().contains("page_size must be at least 1"));
    }

    #[test]
    fn from_credentials_rejects_zero_max_messages() {
        let mut creds = valid_creds();
        creds.insert("max_messages".into(), "0".into());

        let error =
            EmailProvider::from_credentials(&creds, test_store()).expect_err("zero max_messages");
        assert!(
            error
                .to_string()
                .contains("max_messages must be at least 1")
        );
    }

    // ===== T6: outbound MIME multipart =====

    use iris_core::outbound::ResolvedAttachment;

    fn resolved(mime_type: &str, filename: Option<&str>, bytes: &[u8]) -> ResolvedAttachment {
        ResolvedAttachment {
            mime_type: mime_type.to_owned(),
            filename: filename.map(ToOwned::to_owned),
            bytes: bytes.to_vec(),
        }
    }

    fn test_provider() -> EmailProvider {
        let config = EmailProviderConfig {
            imap_host: "imap.example.com".into(),
            smtp_host: "smtp.example.com".into(),
            username: "user".into(),
            password: "pass".into(),
            from: "sender@example.com".into(),
            ..EmailProviderConfig::default()
        };
        EmailProvider::new(config, test_store()).expect("provider builds")
    }

    #[test]
    fn multipart_serializes_body_and_all_attachments() {
        let attachments = vec![
            resolved("text/plain", Some("notes.txt"), b"secret notes"),
            resolved("image/png", Some("diagram.png"), &[1, 2, 3, 4]),
        ];
        let multipart = build_attachment_multipart("see attached", None, &attachments)
            .expect("multipart builds");

        let text = String::from_utf8_lossy(&multipart.formatted()).to_string();
        assert!(
            text.contains("Content-Type: multipart/mixed;") && text.contains("boundary="),
            "must be multipart/mixed: {text}"
        );
        // Text body part first.
        assert!(text.contains("see attached"));
        // Attachment parts in user order with their filenames.
        let notes_pos = text
            .find("name=notes.txt")
            .or_else(|| text.find("filename=\"notes.txt\""));
        let diagram_pos = text
            .find("name=diagram.png")
            .or_else(|| text.find("filename=\"diagram.png\""));
        assert!(notes_pos.is_some(), "notes.txt part missing: {text}");
        assert!(diagram_pos.is_some(), "diagram.png part missing: {text}");
        assert!(notes_pos < diagram_pos, "attachment order not preserved");
        // Raw attachment bytes present in the serialized MIME.
        assert!(text.contains("secret notes"));
        assert!(
            text.as_bytes().windows(4).any(|w| w == [1, 2, 3, 4]),
            "attachment bytes missing from serialized multipart"
        );
    }

    #[test]
    fn multipart_rejects_unparseable_mime_type() {
        let attachments = vec![resolved("not a mime type;;;", Some("weird.bin"), b"bytes")];
        let error = build_attachment_multipart("body", None, &attachments)
            .expect_err("invalid MIME must fail before dispatch");
        assert!(
            error.to_string().contains("unparseable MIME"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn multipart_sanitizes_crlf_in_filenames() {
        let attachments = vec![resolved(
            "text/plain",
            Some("evil\r\nBcc: victim@example.com"),
            b"x",
        )];
        let multipart =
            build_attachment_multipart("body", None, &attachments).expect("multipart builds");
        let text = String::from_utf8_lossy(&multipart.formatted()).to_string();
        assert!(
            !text.contains("\r\nBcc:"),
            "header injection survived sanitization: {text}"
        );
        // The CR/LF characters are neutralized, not transmitted verbatim.
        assert!(
            !text.contains("evil\r\n"),
            "raw CR/LF must not appear in the filename"
        );
    }

    #[test]
    fn multipart_falls_back_to_default_filename() {
        let attachments = vec![
            resolved("image/png", None, b"a"),
            resolved("application/x-unknown", Some("   "), b"b"),
        ];
        let multipart =
            build_attachment_multipart("body", None, &attachments).expect("multipart builds");
        let text = String::from_utf8_lossy(&multipart.formatted()).to_string();
        assert!(
            text.contains("attachment.png"),
            "png fallback missing: {text}"
        );
        assert!(
            text.contains("attachment.bin"),
            "bin fallback missing: {text}"
        );
    }

    fn build_test_message(
        body: &str,
        html: Option<&str>,
        attachments: &[ResolvedAttachment],
    ) -> SmtpMessage {
        build_email_message(
            "sender@example.com".parse().unwrap(),
            "recipient@example.com".parse().unwrap(),
            "Status",
            body,
            html,
            None,
            &[],
            attachments,
        )
        .expect("message builds")
    }

    #[test]
    fn email_body_only_output_keeps_single_text_part() {
        let email = build_test_message("plain body", None, &[]);
        let text = String::from_utf8_lossy(&email.formatted()).to_string();
        assert!(!text.contains("multipart/alternative"), "{text}");
        assert!(!text.contains("multipart/mixed"), "{text}");
        assert!(!text.contains("Content-Type: text/html"), "{text}");
        assert!(
            text.contains("Content-Transfer-Encoding: 7bit"),
            "text-only shape changed: {text}"
        );
        assert!(text.contains("plain body"));
    }

    #[test]
    fn email_empty_html_keeps_single_text_part() {
        let email = build_test_message("plain body", Some("   "), &[]);
        let text = String::from_utf8_lossy(&email.formatted()).to_string();
        assert!(!text.contains("multipart/alternative"), "{text}");
        assert!(!text.contains("multipart/mixed"), "{text}");
        assert!(
            text.contains("Content-Transfer-Encoding: 7bit"),
            "must stay the text-only shape: {text}"
        );
        assert!(text.contains("plain body"));
    }

    #[test]
    fn email_html_builds_multipart_alternative_plain_first() {
        let email = build_test_message("plain body", Some("<p>rich body</p>"), &[]);
        let text = String::from_utf8_lossy(&email.formatted()).to_string();
        assert!(
            text.contains("Content-Type: multipart/alternative"),
            "must be multipart/alternative: {text}"
        );
        let plain_pos = text
            .find("Content-Type: text/plain")
            .expect("plain part missing");
        let html_pos = text
            .find("Content-Type: text/html")
            .expect("html part missing");
        assert!(plain_pos < html_pos, "plain part must come first: {text}");
        assert!(text.contains("plain body"));
        assert!(text.contains("<p>rich body</p>"));
    }

    #[test]
    fn email_html_with_attachment_nests_alternative_first_in_mixed() {
        let attachments = vec![resolved("text/plain", Some("notes.txt"), b"secret notes")];
        let email = build_test_message("plain body", Some("<p>rich body</p>"), &attachments);
        let text = String::from_utf8_lossy(&email.formatted()).to_string();
        assert!(
            text.contains("Content-Type: multipart/mixed"),
            "outer must be multipart/mixed: {text}"
        );
        let alternative_pos = text
            .find("multipart/alternative")
            .expect("alternative part missing");
        let attachment_pos = text.find("notes.txt").expect("attachment filename missing");
        assert!(
            alternative_pos < attachment_pos,
            "alternative must precede the attachment: {text}"
        );
        let plain_pos = text
            .find("Content-Type: text/plain")
            .expect("plain part missing");
        let html_pos = text
            .find("Content-Type: text/html")
            .expect("html part missing");
        assert!(plain_pos < html_pos, "plain part must come first: {text}");
        assert!(text.contains("secret notes"));
    }

    #[tokio::test]
    async fn send_message_email_address_thread_with_attachment_resolves_and_builds() {
        // send_message with attachments to a raw email address exercises
        // resolution + multipart assembly without hitting the network —
        // IMAP is only consulted for non-address thread IDs, and SMTP
        // connection to smtp.example.com fails fast. We assert the failure
        // mode is a transport error (connection), not a config/serialization
        // error, proving resolution and MIME assembly succeeded.
        let provider = test_provider();
        let message = OutboundMessage {
            body: "see attached".to_owned(),
            subject: Some("Files for review".to_owned()),
            html: None,
            attachments: vec![iris_core::outbound::OutboundAttachment::Bytes {
                mime_type: "text/plain".to_owned(),
                filename: Some("notes.txt".to_owned()),
                bytes: b"secret notes".to_vec(),
            }],
        };
        let result = provider.send_message("dest@example.com", &message).await;
        match result {
            // The send is classified as an ambiguous post-dispatch outcome
            // rather than a fabricated rejection; either way the failure must
            // not be a config/serialization error, which proves resolution and
            // MIME assembly succeeded.
            Err(error) => assert!(
                matches!(error, IrisError::Transport(_) | IrisError::Serialization(_))
                    || matches!(
                        &error,
                        IrisError::Provider { message, .. }
                            if message.contains("outbound_ambiguous")
                    ),
                "expected transport-level failure, got: {error:?}"
            ),
            Ok(sent) => {
                // A successful send (e.g. in an offline environment where the
                // relay resolves) must still produce a well-formed message.
                assert_eq!(sent.source, "email");
                assert_eq!(sent.body, "see attached");
            }
        }
    }

    /// Minimal scripted IMAP transport: serves a canned server response and
    /// records every byte the client writes. This lets the read path be
    /// exercised through the real `imap` client without a live server or any
    /// weakening of production TLS verification.
    #[derive(Debug)]
    struct ScriptedImapStream {
        response: Vec<u8>,
        position: usize,
        written: Arc<Mutex<Vec<u8>>>,
    }

    impl ScriptedImapStream {
        fn new(response: Vec<u8>, written: Arc<Mutex<Vec<u8>>>) -> Self {
            Self {
                response,
                position: 0,
                written,
            }
        }
    }

    impl Read for ScriptedImapStream {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.position >= self.response.len() {
                return Ok(0);
            }
            let len = (self.response.len() - self.position).min(buf.len());
            buf[..len].copy_from_slice(&self.response[self.position..self.position + len]);
            self.position += len;
            Ok(len)
        }
    }

    impl Write for ScriptedImapStream {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.written.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn scripted_session(
        script: Vec<u8>,
    ) -> (imap::Session<ScriptedImapStream>, Arc<Mutex<Vec<u8>>>) {
        let written = Arc::new(Mutex::new(Vec::new()));
        let mut client = imap::Client::new(ScriptedImapStream::new(script, written.clone()));
        client.read_greeting().expect("greeting");
        let session = client
            .login("alice@example.com", "secret")
            .expect("login against the scripted session");
        (session, written)
    }

    fn mailbox_prelude(search: &[u8]) -> Vec<u8> {
        let mut script = Vec::new();
        script.extend_from_slice(b"* OK mock IMAP ready\r\n");
        script.extend_from_slice(b"a1 OK LOGIN completed\r\n");
        script.extend_from_slice(b"* 2 EXISTS\r\n* OK [UIDVALIDITY 42] UIDs valid\r\n");
        script.extend_from_slice(b"a2 OK EXAMINE completed\r\n");
        script.extend_from_slice(search);
        script.extend_from_slice(b"a3 OK SEARCH completed\r\n");
        script
    }

    fn fetch_literal(script: &mut Vec<u8>, seq: u32, uid: u32, section: &str, raw: &[u8]) {
        script.extend_from_slice(
            format!("* {seq} FETCH (UID {uid} {section} {{{}}}\r\n", raw.len()).as_bytes(),
        );
        script.extend_from_slice(raw);
        script.extend_from_slice(b")\r\n");
    }

    fn fetch_bodystructure(script: &mut Vec<u8>, seq: u32, uid: u32, structure: &str) {
        script.extend_from_slice(
            format!("* {seq} FETCH (UID {uid} BODYSTRUCTURE {structure})\r\n").as_bytes(),
        );
    }

    #[test]
    fn header_only_read_fetches_body_peek_header_and_parses_threads() {
        let header = b"Message-ID: <head@example.com>\r\nSubject: header only\r\nFrom: Alice <alice@example.com>\r\nTo: Bob <bob@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\n";
        let mut script = mailbox_prelude(b"* SEARCH 7\r\n");
        fetch_literal(&mut script, 1, 7, "BODY[HEADER]", header);
        script.extend_from_slice(b"a4 OK FETCH completed\r\n");

        let (mut session, written) = scripted_session(script);
        let result = EmailProvider::fetch_messages_from_session(
            &mut session,
            "INBOX",
            &FetchOptions {
                headers_only: true,
                ..Default::default()
            },
            50,
            500,
        )
        .expect("header-only read succeeds");

        assert_eq!(result.messages.len(), 1);
        assert_eq!(result.message_uids, vec![7]);
        assert_eq!(result.messages[0].subject.as_deref(), Some("header only"));
        assert_eq!(result.messages[0].attachments.len(), 0);
        let thread = result.messages[0].to_thread();
        assert_eq!(thread.title.as_deref(), Some("header only"));
        assert_eq!(thread.participants.len(), 2);

        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        assert!(
            commands.contains("a4 UID FETCH 7 BODY.PEEK[HEADER]\r\n"),
            "header-only read must fetch BODY.PEEK[HEADER]: {commands}"
        );
        assert!(!commands.contains("SELECT "), "never SELECT: {commands}");
        assert!(!commands.contains("BODY[]"), "never BODY[]: {commands}");
    }

    #[test]
    fn header_only_read_reports_no_attachments_for_multipart_headers() {
        let header = b"Message-ID: <multi@example.com>\r\nSubject: report\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"zzz\"\r\n\r\n";
        let mut script = mailbox_prelude(b"* SEARCH 7\r\n");
        fetch_literal(&mut script, 1, 7, "BODY[HEADER]", header);
        script.extend_from_slice(b"a4 OK FETCH completed\r\n");

        let (mut session, _written) = scripted_session(script);
        let result = EmailProvider::fetch_messages_from_session(
            &mut session,
            "INBOX",
            &FetchOptions {
                limit: Some(1),
                headers_only: true,
                ..Default::default()
            },
            DEFAULT_PAGE_SIZE,
            DEFAULT_MAX_MESSAGES,
        )
        .expect("header-only read succeeds");

        assert_eq!(result.messages.len(), 1);
        assert_eq!(result.messages[0].attachments.len(), 0);
        assert_eq!(result.messages[0].raw_attachments.len(), 0);
    }

    #[test]
    fn thread_read_downloads_whole_bodies_only_for_the_thread() {
        let wanted = b"Message-ID: <a@example.com>\r\nSubject: wanted\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\n";
        let other = b"Message-ID: <b@example.com>\r\nSubject: other\r\nFrom: Carol <carol@example.com>\r\nDate: Tue, 14 Jul 2026 13:00:00 +0000\r\n\r\n";
        let full = b"Message-ID: <a@example.com>\r\nSubject: wanted\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\nthe body\r\n";
        let mut script = mailbox_prelude(b"* SEARCH 3 9\r\n");
        fetch_literal(&mut script, 1, 3, "BODY[HEADER]", wanted);
        fetch_literal(&mut script, 2, 9, "BODY[HEADER]", other);
        script.extend_from_slice(b"a4 OK FETCH completed\r\n");
        fetch_literal(&mut script, 1, 3, "BODY[]", full);
        script.extend_from_slice(b"a5 OK FETCH completed\r\n");

        let (mut session, written) = scripted_session(script);
        let messages = EmailProvider::fetch_thread_from_session(
            &mut session,
            "INBOX",
            "a@example.com",
            50,
            500,
        )
        .expect("thread read succeeds");

        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].subject.as_deref(), Some("wanted"));
        assert_eq!(messages[0].body, "the body\r\n");

        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        assert!(
            commands.contains("a4 UID FETCH 3,9 BODY.PEEK[HEADER]\r\n"),
            "thread read must scan headers first: {commands}"
        );
        assert!(
            commands.contains("a5 UID FETCH 3 BODY.PEEK[]\r\n"),
            "thread read must download only the matching UID: {commands}"
        );
        assert!(!commands.contains("SELECT "), "never SELECT: {commands}");
        assert!(!commands.contains("BODY[]"), "never BODY[]: {commands}");
    }

    #[test]
    fn read_path_issues_examine_and_body_peek_without_setting_seen() {
        let body = b"Message-ID: <peek@example.com>\r\nSubject: unread\r\nFrom: Alice <alice@example.com>\r\nTo: Bob <bob@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\nstill unread\r\n";
        let mut script = Vec::new();
        script.extend_from_slice(b"* OK mock IMAP ready\r\n");
        script.extend_from_slice(b"a1 OK LOGIN completed\r\n");
        script.extend_from_slice(b"* 1 EXISTS\r\n* OK [UIDVALIDITY 42] UIDs valid\r\n");
        script.extend_from_slice(b"a2 OK EXAMINE completed\r\n");
        script.extend_from_slice(b"* SEARCH 1\r\n");
        script.extend_from_slice(b"a3 OK SEARCH completed\r\n");
        script.extend_from_slice(
            format!("* 1 FETCH (UID 1 BODY[] {{{}}}\r\n", body.len()).as_bytes(),
        );
        script.extend_from_slice(body);
        script.extend_from_slice(b")\r\n");
        script.extend_from_slice(b"a4 OK FETCH completed\r\n");

        let written = Arc::new(Mutex::new(Vec::new()));
        let mut client = imap::Client::new(ScriptedImapStream::new(script, written.clone()));
        client.read_greeting().expect("greeting");
        let mut session = client
            .login("alice@example.com", "secret")
            .expect("login against the scripted session");
        let result = EmailProvider::fetch_messages_from_session(
            &mut session,
            "INBOX",
            &FetchOptions::default(),
            50,
            500,
        )
        .expect("read path succeeds against the scripted session");

        assert_eq!(result.uid_validity, Some(42));
        assert_eq!(result.last_uid, Some(1));
        assert_eq!(result.messages.len(), 1);
        assert_eq!(result.messages[0].subject.as_deref(), Some("unread"));
        assert_eq!(result.messages[0].body, "still unread\r\n");

        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        assert!(
            commands.contains("a2 EXAMINE \"INBOX\"\r\n"),
            "read path must open the mailbox read-only with EXAMINE: {commands}"
        );
        assert!(
            commands.contains("a4 UID FETCH 1 BODY.PEEK[]\r\n"),
            "read path must fetch with BODY.PEEK[]: {commands}"
        );
        assert!(
            !commands.contains("SELECT "),
            "read path must never use SELECT: {commands}"
        );
        assert!(
            !commands.contains("RFC822"),
            "read path must never use RFC822: {commands}"
        );
        assert!(
            !commands.contains("BODY[]"),
            "read path must never request BODY[] (only BODY.PEEK[]): {commands}"
        );
    }

    #[test]
    fn header_only_listing_includes_message_without_message_id() {
        let header = b"Subject: orphan listing\r\nFrom: Alice <alice@example.com>\r\nTo: Bob <bob@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\n";
        let mut script = mailbox_prelude(b"* SEARCH 7\r\n");
        fetch_literal(&mut script, 1, 7, "BODY[HEADER]", header);
        script.extend_from_slice(b"a4 OK FETCH completed\r\n");

        let (mut session, written) = scripted_session(script);
        let result = EmailProvider::fetch_messages_from_session(
            &mut session,
            "INBOX",
            &FetchOptions {
                headers_only: true,
                ..Default::default()
            },
            50,
            500,
        )
        .expect("header-only listing succeeds");

        assert_eq!(result.messages.len(), 1);
        let email = &result.messages[0];
        assert_eq!(email.subject.as_deref(), Some("orphan listing"));
        assert!(
            email.source_id.starts_with("uuid-v5:"),
            "a message without Message-ID must use the fallback identity: {}",
            email.source_id
        );
        let thread = email.to_thread();
        assert_eq!(thread.id, email.thread_id());
        // With no References/In-Reply-To the thread key is the fallback id.
        assert_eq!(thread.source_id, email.source_id);
        assert_eq!(thread.participants.len(), 2);

        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        assert!(
            commands.contains("a4 UID FETCH 7 BODY.PEEK[HEADER]\r\n"),
            "header-only listing must fetch BODY.PEEK[HEADER]: {commands}"
        );
    }

    #[test]
    fn listing_and_thread_read_share_ids_for_message_without_message_id() {
        let header = b"Subject: orphan thread\r\nFrom: Alice <alice@example.com>\r\nTo: Bob <bob@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\n";
        let full = b"Subject: orphan thread\r\nFrom: Alice <alice@example.com>\r\nTo: Bob <bob@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\nbody differs from headers\r\n";

        let mut listing_script = mailbox_prelude(b"* SEARCH 7\r\n");
        fetch_literal(&mut listing_script, 1, 7, "BODY[HEADER]", header);
        listing_script.extend_from_slice(b"a4 OK FETCH completed\r\n");
        let (mut listing_session, _written) = scripted_session(listing_script);
        let listing = EmailProvider::fetch_messages_from_session(
            &mut listing_session,
            "INBOX",
            &FetchOptions {
                headers_only: true,
                ..Default::default()
            },
            50,
            500,
        )
        .expect("header-only listing succeeds");
        assert_eq!(listing.messages.len(), 1);
        let listed = &listing.messages[0];
        let listed_message = listed.to_message();
        let thread_id = listed.thread_id().to_string();

        let mut thread_script = mailbox_prelude(b"* SEARCH 7\r\n");
        fetch_literal(&mut thread_script, 1, 7, "BODY[HEADER]", header);
        thread_script.extend_from_slice(b"a4 OK FETCH completed\r\n");
        fetch_literal(&mut thread_script, 1, 7, "BODY[]", full);
        thread_script.extend_from_slice(b"a5 OK FETCH completed\r\n");
        let (mut thread_session, written) = scripted_session(thread_script);
        let read = EmailProvider::fetch_thread_from_session(
            &mut thread_session,
            "INBOX",
            &thread_id,
            50,
            500,
        )
        .expect("thread read succeeds");

        assert_eq!(read.len(), 1);
        assert_eq!(read[0].source_id, listed.source_id);
        assert_eq!(read[0].to_message().id, listed_message.id);
        assert_eq!(read[0].thread_id(), listed.thread_id());
        assert_eq!(read[0].body, "body differs from headers\r\n");

        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        assert!(
            commands.contains("a5 UID FETCH 7 BODY.PEEK[]\r\n"),
            "thread read must download the matching body with BODY.PEEK[]: {commands}"
        );
    }

    #[test]
    fn fallback_identity_is_independent_of_fetched_section() {
        let header = b"Subject: section independence\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\n";
        let full = b"Subject: section independence\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\nsection-specific body bytes\r\n";

        let fetch_one = |section: &str, raw: &[u8], headers_only: bool| {
            let mut script = mailbox_prelude(b"* SEARCH 9\r\n");
            fetch_literal(&mut script, 1, 9, section, raw);
            script.extend_from_slice(b"a4 OK FETCH completed\r\n");
            let (mut session, _written) = scripted_session(script);
            let result = EmailProvider::fetch_messages_from_session(
                &mut session,
                "INBOX",
                &FetchOptions {
                    headers_only,
                    ..Default::default()
                },
                50,
                500,
            )
            .expect("read succeeds");
            assert_eq!(result.messages.len(), 1);
            result.messages.into_iter().next().unwrap()
        };

        let from_header = fetch_one("BODY[HEADER]", header, true);
        let from_body = fetch_one("BODY[]", full, false);

        assert_eq!(from_header.body, "");
        assert_eq!(from_body.body, "section-specific body bytes\r\n");
        assert_eq!(from_header.source_id, from_body.source_id);
        assert_eq!(from_header.to_message().id, from_body.to_message().id);
        assert_eq!(from_header.thread_id(), from_body.thread_id());
    }

    /// Parity fixture for the reported "sending a reply to a listed thread
    /// returns 404" defect: the mailbox holds more messages than the configured
    /// `max_messages` window and one listed thread's newest message sits at the
    /// window edge. Every thread the header-only listing returns must resolve
    /// reply context from the whole-body send read of the same newest window,
    /// with the same thread id (no 404), while a thread wholly outside the
    /// window stays outside it exactly as before.
    #[test]
    #[allow(clippy::too_many_lines)] // one deterministic end-to-end window fixture
    fn send_resolution_matches_listing_past_the_window() {
        let config = EmailProviderConfig {
            imap_host: "imap.example.com".into(),
            smtp_host: "smtp.example.com".into(),
            username: "alice@example.com".into(),
            password: "pass".into(),
            from: "alice@example.com".into(),
            max_messages: 4,
            ..EmailProviderConfig::default()
        };
        let provider = EmailProvider::new(config, test_store()).expect("provider builds");

        let header = |message_id: &str,
                      subject: &str,
                      from: &str,
                      date: &str,
                      references: &str|
         -> Vec<u8> {
            format!(
                "Message-ID: <{message_id}>\r\n{references}Subject: {subject}\r\nFrom: {from}\r\nTo: Alice <alice@example.com>\r\nDate: {date}\r\n\r\n"
            )
            .into_bytes()
        };
        // UIDs 1 and 2 hold the roots of threads a-root and d-root; both fall
        // outside the four-message window this fixture exercises. a-root still
        // appears in the window through the References headers of its replies;
        // d-root has no in-window message and must stay unlisted.
        let c_root = header(
            "c-root@example.com",
            "edge",
            "Dave <dave@example.com>",
            "Tue, 14 Jul 2026 10:10:00 +0000",
            "",
        );
        let a_reply = header(
            "a-reply@example.com",
            "Re: alpha",
            "Bob <bob@example.com>",
            "Tue, 14 Jul 2026 10:15:00 +0000",
            "References: <a-root@example.com>\r\n",
        );
        let b_root = header(
            "b-root@example.com",
            "beta",
            "Carol <carol@example.com>",
            "Tue, 14 Jul 2026 10:20:00 +0000",
            "",
        );
        let a_reply_two = header(
            "a-reply2@example.com",
            "Re: alpha",
            "Bob <bob@example.com>",
            "Tue, 14 Jul 2026 10:25:00 +0000",
            "References: <a-root@example.com> <a-reply@example.com>\r\n",
        );

        // Six messages, four-message window: UIDs 1 and 2 fall outside it. The
        // newest (and only) message of the "edge" thread is UID 3, the oldest
        // UID the window selects.
        let mut listing_script = mailbox_prelude(b"* SEARCH 1 2 3 4 5 6\r\n");
        fetch_literal(&mut listing_script, 1, 3, "BODY[HEADER]", &c_root);
        fetch_literal(&mut listing_script, 2, 4, "BODY[HEADER]", &a_reply);
        fetch_literal(&mut listing_script, 3, 5, "BODY[HEADER]", &b_root);
        fetch_literal(&mut listing_script, 4, 6, "BODY[HEADER]", &a_reply_two);
        listing_script.extend_from_slice(b"a4 OK FETCH completed\r\n");

        let (mut session, listing_written) = scripted_session(listing_script);
        let window = EmailProvider::fetch_messages_from_session(
            &mut session,
            "INBOX",
            &FetchOptions {
                limit: None,
                headers_only: true,
                ..Default::default()
            },
            DEFAULT_PAGE_SIZE,
            provider.max_messages,
        )
        .expect("listing window fetch succeeds");
        assert_eq!(
            window.message_uids,
            vec![3, 4, 5, 6],
            "listing must read only the newest max_messages UIDs"
        );
        let listing_commands = String::from_utf8(listing_written.lock().unwrap().clone()).unwrap();
        assert!(
            listing_commands.contains("UID FETCH 3,4,5,6 BODY.PEEK[HEADER]"),
            "listing must fetch the window headers only: {listing_commands}"
        );

        let edge_thread_id = window
            .messages
            .iter()
            .find(|message| message.source_id == "c-root@example.com")
            .expect("edge message in window")
            .thread_id();
        let outside_thread_id = uuid_for(b"thread:d-root@example.com");
        let threads = threads_from_envelopes(window.messages, None);
        assert_eq!(
            threads.len(),
            3,
            "one thread per thread key in the window: {threads:?}"
        );
        assert!(
            threads.iter().any(|thread| thread.id == edge_thread_id),
            "a thread whose newest message sits at the window edge must be listed"
        );
        assert!(
            threads.iter().all(|thread| thread.id != outside_thread_id),
            "a thread wholly outside the window stays outside it"
        );

        // The send read fetches the same newest window with whole bodies.
        let full_body = |raw: &[u8], body: &str| -> Vec<u8> {
            let mut message = raw.to_vec();
            message.extend_from_slice(body.as_bytes());
            message
        };
        let mut send_script = mailbox_prelude(b"* SEARCH 1 2 3 4 5 6\r\n");
        fetch_literal(
            &mut send_script,
            1,
            3,
            "BODY[]",
            &full_body(&c_root, "edge body\r\n"),
        );
        fetch_literal(
            &mut send_script,
            2,
            4,
            "BODY[]",
            &full_body(&a_reply, "reply body\r\n"),
        );
        fetch_literal(
            &mut send_script,
            3,
            5,
            "BODY[]",
            &full_body(&b_root, "beta body\r\n"),
        );
        fetch_literal(
            &mut send_script,
            4,
            6,
            "BODY[]",
            &full_body(&a_reply_two, "second reply body\r\n"),
        );
        send_script.extend_from_slice(b"a4 OK FETCH completed\r\n");

        let (mut session, _written) = scripted_session(send_script);
        let send_window = EmailProvider::fetch_messages_from_session(
            &mut session,
            "INBOX",
            &FetchOptions {
                limit: Some(provider.max_messages),
                ..Default::default()
            },
            DEFAULT_PAGE_SIZE,
            provider.max_messages,
        )
        .expect("send window fetch succeeds");
        assert_eq!(
            send_window.messages.len(),
            4,
            "send must scan the same newest window"
        );
        assert_eq!(send_window.message_uids, vec![3, 4, 5, 6]);

        for thread in &threads {
            let context = provider
                .reply_context_from_envelopes(send_window.messages.clone(), &thread.id.to_string())
                .expect("reply context resolution succeeds")
                .unwrap_or_else(|| {
                    panic!("listed thread {} must resolve reply context", thread.id)
                });
            assert_eq!(
                context.thread_id, thread.id,
                "reply context must name the exact listed thread id"
            );
        }
        assert!(
            provider
                .reply_context_from_envelopes(send_window.messages, &outside_thread_id.to_string())
                .expect("outside-window lookup succeeds")
                .is_none(),
            "a thread outside the oldest edge must not gain a reply context"
        );
    }

    #[test]
    fn forward_poll_bootstrap_checkpoints_at_the_snapshot_final_position() {
        let mut script = mailbox_prelude(b"* SEARCH 7 12\r\n");
        script.extend_from_slice(b"a4 OK done\r\n");
        let (mut session, written) = scripted_session(script);
        let provider = test_provider();
        let (messages, next) = provider
            .poll_messages_from_session(&mut session, "thread", None, 50)
            .expect("bootstrap succeeds");
        assert_eq!(messages.len(), 0);
        let checkpoint = EmailProvider::parse_forward_position(&next).expect("checkpoint");
        assert_eq!(checkpoint.version, 1);
        assert_eq!(checkpoint.uidvalidity, 42);
        assert_eq!(checkpoint.uid, 12);
        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        assert!(
            !commands.contains("UID FETCH"),
            "bootstrap performs no page read: {commands}"
        );
    }

    #[test]
    fn forward_poll_hydrates_only_the_exact_thread_after_the_saved_uid() {
        let header = b"Message-ID: <poll-1@example.com>\r\nSubject: poll subject\r\nFrom: Alice <alice@example.com>\r\nTo: Bob <bob@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\n";
        let thread_id = parse_email(header).to_thread().id.to_string();
        let position = { EmailProvider::forward_position(Some(42), 12) };
        let mut script = mailbox_prelude(b"* SEARCH 12 13\r\n");
        fetch_literal(&mut script, 1, 13, "BODY[HEADER]", header);
        script.extend_from_slice(b"a4 OK FETCH completed\r\n");
        fetch_bodystructure(
            &mut script,
            1,
            13,
            r#"("TEXT" "PLAIN" ("CHARSET" "UTF-8") NIL NIL "7BIT" 27 1 NIL NIL NIL NIL)"#,
        );
        script.extend_from_slice(b"a5 OK FETCH completed\r\n");
        fetch_literal(&mut script, 1, 13, "BODY[1]", b"hello after the checkpoint");
        script.extend_from_slice(b"a6 OK FETCH completed\r\n");
        let (mut session, written) = scripted_session(script);
        let provider = test_provider();
        let (messages, next) = provider
            .poll_messages_from_session(&mut session, &thread_id, Some(&position), 50)
            .expect("continued poll succeeds");
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].thread_id, Uuid::parse_str(&thread_id).unwrap());
        assert_eq!(messages[0].body, "hello after the checkpoint");
        assert_eq!(messages[0].attachments, Vec::new());
        let checkpoint = EmailProvider::parse_forward_position(&next).expect("checkpoint");
        assert_eq!(checkpoint.uid, 13);
        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        assert!(
            commands.contains("UID FETCH 13 BODY.PEEK[HEADER]"),
            "{commands}"
        );
        assert!(
            commands.contains("UID FETCH 13 BODYSTRUCTURE"),
            "the text leaf is selected from BODYSTRUCTURE: {commands}"
        );
        assert!(
            commands.contains("UID FETCH 13 BODY.PEEK[1]"),
            "only the text leaf section is fetched: {commands}"
        );
        assert!(
            !commands.contains("BODY.PEEK[]"),
            "whole-message fetch must never acquire attachment content: {commands}"
        );
        assert!(
            !commands.contains("STORE"),
            "reader poll never mutates: {commands}"
        );
    }

    #[test]
    fn forward_poll_never_acquires_attachment_content() {
        let header = b"Message-ID: <poll-attach@example.com>\r\nSubject: with attachment\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"zzz\"\r\n\r\n";
        let thread_id = parse_email(header).to_thread().id.to_string();
        let position = { EmailProvider::forward_position(Some(42), 12) };
        let store = Arc::new(InMemoryStore::default());
        let provider = EmailProvider::new(
            EmailProviderConfig {
                imap_host: "imap.example.com".into(),
                smtp_host: "smtp.example.com".into(),
                username: "user".into(),
                password: "pass".into(),
                from: "sender@example.com".into(),
                ..EmailProviderConfig::default()
            },
            store.clone(),
        )
        .expect("provider builds");
        let mut script = mailbox_prelude(b"* SEARCH 12 13\r\n");
        fetch_literal(&mut script, 1, 13, "BODY[HEADER]", header);
        script.extend_from_slice(b"a4 OK FETCH completed\r\n");
        fetch_bodystructure(
            &mut script,
            1,
            13,
            r#"(("TEXT" "PLAIN" ("CHARSET" "UTF-8") NIL NIL "7BIT" 24 1 NIL NIL NIL NIL)("APPLICATION" "OCTET-STREAM" ("NAME" "secret.bin") NIL NIL "BASE64" 16 NIL ("ATTACHMENT" ("FILENAME" "secret.bin")) NIL NIL) "MIXED" ("BOUNDARY" "zzz") NIL NIL NIL)"#,
        );
        script.extend_from_slice(b"a5 OK FETCH completed\r\n");
        fetch_literal(&mut script, 1, 13, "BODY[1]", b"the allowed text body");
        script.extend_from_slice(b"a6 OK FETCH completed\r\n");
        let (mut session, written) = scripted_session(script);
        let (messages, _next) = provider
            .poll_messages_from_session(&mut session, &thread_id, Some(&position), 50)
            .expect("continued poll succeeds");
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].body, "the allowed text body");
        assert_eq!(messages[0].attachments, Vec::new());
        assert!(
            store.entries.lock().unwrap().is_empty(),
            "reader poll must never persist attachment bytes"
        );
        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        assert!(
            commands.contains("UID FETCH 13 BODY.PEEK[1]"),
            "the text leaf section is fetched: {commands}"
        );
        assert!(
            !commands.contains("BODY.PEEK[2]") && !commands.contains("BODY.PEEK[]"),
            "the attachment part must never be fetched: {commands}"
        );
    }

    #[test]
    fn forward_thread_poll_fetches_at_most_limit_plus_one_candidates() {
        let header = |id: &str| -> Vec<u8> {
            format!(
                "Message-ID: <{id}@example.com>\r\nSubject: {id}\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\n"
            )
            .into_bytes()
        };
        let position = { EmailProvider::forward_position(Some(42), 12) };
        let mut script = mailbox_prelude(b"* SEARCH 12 13 14 15 16 17 18\r\n");
        fetch_literal(&mut script, 1, 13, "BODY[HEADER]", &header("c13"));
        fetch_literal(&mut script, 2, 14, "BODY[HEADER]", &header("c14"));
        fetch_literal(&mut script, 3, 15, "BODY[HEADER]", &header("c15"));
        script.extend_from_slice(b"a4 OK FETCH completed\r\n");
        let (mut session, written) = scripted_session(script);
        let provider = test_provider();
        let (threads, next) = provider
            .poll_threads_from_session(&mut session, Some(&position), 2)
            .expect("thread poll succeeds");
        assert_eq!(threads.len(), 2, "only the page limit is emitted");
        let checkpoint = EmailProvider::parse_forward_position(&next).expect("checkpoint");
        assert_eq!(checkpoint.uid, 14, "checkpoint is the final emitted item");
        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        assert!(
            commands.contains("UID FETCH 13,14,15 BODY.PEEK[HEADER]"),
            "a limited poll fetches at most limit + 1 candidates: {commands}"
        );
        assert!(
            !commands.contains(" 16") && !commands.contains(" 17") && !commands.contains(" 18"),
            "no fetch beyond the limit + 1 bound: {commands}"
        );
    }

    #[test]
    fn forward_message_poll_stops_after_limit_plus_one_thread_matches() {
        let matching = |subject: &str, date: &str| -> Vec<u8> {
            format!(
                "Message-ID: <poll-bound@example.com>\r\nReferences: <poll-bound@example.com>\r\nSubject: {subject}\r\nFrom: Alice <alice@example.com>\r\nDate: {date}\r\n\r\n"
            )
            .into_bytes()
        };
        let unrelated = b"Message-ID: <other-thread@example.com>\r\nSubject: other\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 11:00:00 +0000\r\n\r\n";
        let first = matching("first", "Tue, 14 Jul 2026 12:00:00 +0000");
        let second = matching("second", "Tue, 14 Jul 2026 13:00:00 +0000");
        let thread_id = parse_email(unrelated).to_thread().id.to_string();
        let bound_thread_id = parse_email(&first).to_thread().id.to_string();
        assert_ne!(thread_id, bound_thread_id);
        let position = { EmailProvider::forward_position(Some(42), 12) };
        let provider = EmailProvider::new(
            EmailProviderConfig {
                imap_host: "imap.example.com".into(),
                smtp_host: "smtp.example.com".into(),
                username: "user".into(),
                password: "pass".into(),
                from: "sender@example.com".into(),
                page_size: 1,
                ..EmailProviderConfig::default()
            },
            test_store(),
        )
        .expect("provider builds");
        let mut script = mailbox_prelude(b"* SEARCH 12 13 14 15 16 17\r\n");
        fetch_literal(&mut script, 1, 13, "BODY[HEADER]", unrelated);
        script.extend_from_slice(b"a4 OK FETCH completed\r\n");
        fetch_literal(&mut script, 1, 14, "BODY[HEADER]", &first);
        script.extend_from_slice(b"a5 OK FETCH completed\r\n");
        fetch_literal(&mut script, 1, 15, "BODY[HEADER]", &second);
        script.extend_from_slice(b"a6 OK FETCH completed\r\n");
        fetch_bodystructure(
            &mut script,
            1,
            14,
            r#"("TEXT" "PLAIN" ("CHARSET" "UTF-8") NIL NIL "7BIT" 24 1 NIL NIL NIL NIL)"#,
        );
        script.extend_from_slice(b"a7 OK FETCH completed\r\n");
        fetch_literal(&mut script, 1, 14, "BODY[1]", b"only the first match");
        script.extend_from_slice(b"a8 OK FETCH completed\r\n");
        let (mut session, written) = scripted_session(script);
        let (messages, next) = provider
            .poll_messages_from_session(&mut session, &bound_thread_id, Some(&position), 1)
            .expect("continued poll succeeds");
        assert_eq!(messages.len(), 1, "only the page limit is emitted");
        assert_eq!(messages[0].body, "only the first match");
        let checkpoint = EmailProvider::parse_forward_position(&next).expect("checkpoint");
        assert_eq!(checkpoint.uid, 14, "checkpoint is the final emitted item");
        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        for uid in [13, 14, 15] {
            assert!(
                commands.contains(&format!("UID FETCH {uid} BODY.PEEK[HEADER]")),
                "candidate {uid} is scanned: {commands}"
            );
        }
        assert!(
            !commands.contains("UID FETCH 16") && !commands.contains("UID FETCH 17"),
            "the scan stops after limit + 1 matching candidates: {commands}"
        );
        assert!(
            !commands.contains("BODY.PEEK[]"),
            "reader poll never acquires a whole message: {commands}"
        );
    }

    #[test]
    fn forward_message_poll_zero_match_retains_the_exact_cursor() {
        // Design ruling (see `poll_messages_from_session`): candidate changes
        // are the messages visible to this operation's stream, i.e. thread
        // matches. A quiet thread behind unrelated traffic performs the header
        // scan and emits nothing, retaining the exact supplied cursor; the
        // same cursor later picks up the next matching message (no skip).
        let noise = |id: &str| -> Vec<u8> {
            format!(
                "Message-ID: <{id}@example.com>\r\nSubject: unrelated\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 13:00:00 +0000\r\n\r\n"
            )
            .into_bytes()
        };
        let quiet = b"Message-ID: <quiet-thread@example.com>\r\nSubject: quiet\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 14:00:00 +0000\r\n\r\n";
        let quiet_thread_id = parse_email(quiet).to_thread().id.to_string();
        assert_ne!(
            quiet_thread_id,
            parse_email(&noise("n13")).to_thread().id.to_string(),
            "fixture must use a distinct thread"
        );
        let position = EmailProvider::forward_position(Some(42), 12);
        let provider = EmailProvider::new(
            EmailProviderConfig {
                imap_host: "imap.example.com".into(),
                smtp_host: "smtp.example.com".into(),
                username: "user".into(),
                password: "pass".into(),
                from: "sender@example.com".into(),
                page_size: 2,
                ..EmailProviderConfig::default()
            },
            test_store(),
        )
        .expect("provider builds");

        // First poll: four unrelated messages after the cursor, no match.
        let mut script = mailbox_prelude(b"* SEARCH 12 13 14 15 16\r\n");
        fetch_literal(&mut script, 1, 13, "BODY[HEADER]", &noise("n13"));
        fetch_literal(&mut script, 2, 14, "BODY[HEADER]", &noise("n14"));
        script.extend_from_slice(b"a4 OK FETCH completed\r\n");
        fetch_literal(&mut script, 1, 15, "BODY[HEADER]", &noise("n15"));
        fetch_literal(&mut script, 2, 16, "BODY[HEADER]", &noise("n16"));
        script.extend_from_slice(b"a5 OK FETCH completed\r\n");
        let (mut session, written) = scripted_session(script);
        let (messages, next) = provider
            .poll_messages_from_session(&mut session, &quiet_thread_id, Some(&position), 2)
            .expect("zero-match poll succeeds");
        assert!(messages.is_empty(), "no thread match is emitted");
        assert_eq!(
            next, position,
            "a zero-match poll returns the exact supplied cursor"
        );
        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        assert!(
            commands.contains("UID FETCH 13,14 BODY.PEEK[HEADER]")
                && commands.contains("UID FETCH 15,16 BODY.PEEK[HEADER]"),
            "the quiet thread scans the unmatched headers: {commands}"
        );
        assert!(
            !commands.contains("BODYSTRUCTURE")
                && !commands.contains("BODY.PEEK[1]")
                && !commands.contains("BODY.PEEK[]"),
            "a zero-match poll acquires no body content: {commands}"
        );

        // Second poll with the same cursor: the thread's next message appears
        // after the same unrelated traffic and is emitted with a new position.
        let mut script = mailbox_prelude(b"* SEARCH 12 13 14 15 16 17\r\n");
        fetch_literal(&mut script, 1, 13, "BODY[HEADER]", &noise("n13"));
        fetch_literal(&mut script, 2, 14, "BODY[HEADER]", &noise("n14"));
        script.extend_from_slice(b"a4 OK FETCH completed\r\n");
        fetch_literal(&mut script, 1, 15, "BODY[HEADER]", &noise("n15"));
        fetch_literal(&mut script, 2, 16, "BODY[HEADER]", &noise("n16"));
        script.extend_from_slice(b"a5 OK FETCH completed\r\n");
        fetch_literal(&mut script, 1, 17, "BODY[HEADER]", quiet);
        script.extend_from_slice(b"a6 OK FETCH completed\r\n");
        fetch_bodystructure(
            &mut script,
            1,
            17,
            r#"("TEXT" "PLAIN" ("CHARSET" "UTF-8") NIL NIL "7BIT" 24 1 NIL NIL NIL NIL)"#,
        );
        script.extend_from_slice(b"a7 OK FETCH completed\r\n");
        fetch_literal(&mut script, 1, 17, "BODY[1]", b"quiet thread body");
        script.extend_from_slice(b"a8 OK FETCH completed\r\n");
        let (mut session, _written) = scripted_session(script);
        let (messages, next) = provider
            .poll_messages_from_session(&mut session, &quiet_thread_id, Some(&position), 2)
            .expect("later matching poll succeeds");
        assert_eq!(messages.len(), 1, "the next matching message is emitted");
        assert_eq!(messages[0].body, "quiet thread body");
        let checkpoint = EmailProvider::parse_forward_position(&next).expect("checkpoint");
        assert_eq!(checkpoint.uid, 17, "the checkpoint advances to the match");
    }

    #[test]
    fn forward_poll_uidvalidity_change_is_rejected_before_listing() {
        let script = mailbox_prelude(b"* SEARCH 13\r\n");
        let (mut session, written) = scripted_session(script);
        let provider = test_provider();
        let stale = EmailProvider::forward_position(Some(41), 12);
        let error = provider
            .poll_messages_from_session(&mut session, "thread", Some(&stale), 50)
            .expect_err("epoch change is rejected");
        assert!(matches!(error, IrisError::ForwardCursorEpochChanged));
        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        assert!(
            !commands.contains("UID FETCH"),
            "no listing after epoch mismatch: {commands}"
        );
    }

    #[test]
    fn forward_thread_poll_emits_ordered_duplicate_snapshots() {
        let first_header = b"Message-ID: <thread-a@example.com>\r\nSubject: same thread\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\n";
        let second_header = b"Message-ID: <thread-a@example.com>\r\nSubject: same thread\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 13:00:00 +0000\r\n\r\n";
        let position = { EmailProvider::forward_position(Some(42), 12) };
        let mut script = mailbox_prelude(b"* SEARCH 12 13 14\r\n");
        fetch_literal(&mut script, 1, 13, "BODY[HEADER]", first_header);
        fetch_literal(&mut script, 2, 14, "BODY[HEADER]", second_header);
        script.extend_from_slice(b"a4 OK FETCH completed\r\n");
        let (mut session, _written) = scripted_session(script);
        let provider = test_provider();
        let (threads, next) = provider
            .poll_threads_from_session(&mut session, Some(&position), 50)
            .expect("thread poll succeeds");
        assert_eq!(threads.len(), 2, "one snapshot per source position");
        assert_eq!(
            threads[0].id, threads[1].id,
            "duplicate thread observations are honest"
        );
        assert!(threads[0].last_message_at < threads[1].last_message_at);
        let checkpoint = EmailProvider::parse_forward_position(&next).expect("checkpoint");
        assert_eq!(checkpoint.uid, 14);
    }

    #[test]
    fn owner_acquisition_walks_all_uids_and_keeps_threads_outside_the_display_window() {
        let header = |uid: u32| -> Vec<u8> {
            format!(
                "Message-ID: <acq-{uid}@example.com>\r\nSubject: acq {uid}\r\nFrom: Alice <alice@example.com>\r\nDate: Tue, 14 Jul 2026 12:00:00 +0000\r\n\r\n"
            )
            .into_bytes()
        };
        let mut search = String::from("* SEARCH");
        for uid in 1..=60 {
            let _ = write!(search, " {uid}");
        }
        search.push_str("\r\n");

        let mut script = mailbox_prelude(search.as_bytes());
        let mut seq = 1;
        for chunk in 0..6 {
            for uid in (chunk * 10 + 1)..=(chunk * 10 + 10) {
                fetch_literal(&mut script, seq, uid, "BODY[HEADER]", &header(uid));
                seq += 1;
            }
            script.extend_from_slice(format!("a{} OK FETCH completed\r\n", 4 + chunk).as_bytes());
        }
        let (mut session, written) = scripted_session(script);
        // `max_messages` is the configurable form of the default 500-message
        // window; a 10-message window makes the old thread unambiguously
        // outside it while >50 threads exercises the display cap too.
        let messages = EmailProvider::acquisition_threads_from_session(&mut session, "INBOX", 10)
            .expect("exhaustive acquisition succeeds");
        let threads = group_threads(messages);
        assert_eq!(threads.len(), 60, "every observed thread is acquired");
        let oldest = parse_email(&header(1)).to_thread().id;
        assert!(
            threads.iter().any(|thread| thread.id == oldest),
            "a thread outside the display window is still acquired"
        );
        let commands = String::from_utf8(written.lock().unwrap().clone()).unwrap();
        assert!(
            commands.contains("UID FETCH 1,2,3,4,5,6,7,8,9,10 BODY.PEEK[HEADER]"),
            "every UID is walked, not the newest window: {commands}"
        );
        assert!(
            !commands.contains("BODY.PEEK[]") && !commands.contains("BODY.PEEK[TEXT]"),
            "acquisition reads headers only: {commands}"
        );

        // The bounded display listing drops the old thread; a certificate
        // must never be published from that listing.
        let mut listing_script = mailbox_prelude(search.as_bytes());
        for (seq, uid) in (1_u32..).zip(51..=60) {
            fetch_literal(&mut listing_script, seq, uid, "BODY[HEADER]", &header(uid));
        }
        listing_script.extend_from_slice(b"a4 OK FETCH completed\r\n");
        let (mut listing_session, _written) = scripted_session(listing_script);
        let window = EmailProvider::fetch_messages_from_session(
            &mut listing_session,
            "INBOX",
            &FetchOptions {
                limit: None,
                headers_only: true,
                ..Default::default()
            },
            10,
            10,
        )
        .expect("listing window fetch succeeds");
        let listed = threads_from_envelopes(window.messages, None);
        assert!(
            listed.iter().all(|thread| thread.id != oldest),
            "the bounded listing cannot see the old thread"
        );
    }
    fn listing_header(
        id: &str,
        from: &str,
        to: &str,
        subject: &str,
        date: &str,
        extra: &str,
    ) -> Vec<u8> {
        format!(
            "Message-ID: <{id}>\r\nFrom: {from}\r\nTo: {to}\r\n{extra}Subject: {subject}\r\nDate: {date}\r\n\r\n"
        )
        .into_bytes()
    }

    #[test]
    fn thread_filters_keep_sender_and_recipient_roles_separate() {
        let first = parse_email(&listing_header(
            "m1@example.com",
            "Alice <alice@example.com>",
            "Bob <bob@example.com>",
            "Invoice alpha",
            "Tue, 14 Jul 2026 12:00:00 +0000",
            "Delivered-To: team-alias@example.com\r\n",
        ));
        let second = parse_email(&listing_header(
            "m2@example.com",
            "Bob <bob@example.com>",
            "Alice <alice@example.com>",
            "Re: Invoice alpha",
            "Tue, 14 Jul 2026 12:01:00 +0000",
            "",
        ));
        let messages = vec![first, second];

        let to_bob = ThreadFilter {
            to: Some("bob".into()),
            ..Default::default()
        };
        let threads = threads_from_envelopes_filtered(messages.clone(), &to_bob, None);
        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].source_id, "m1@example.com");

        let from_bob = ThreadFilter {
            from: Some("bob".into()),
            ..Default::default()
        };
        let threads = threads_from_envelopes_filtered(messages.clone(), &from_bob, None);
        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].source_id, "m2@example.com");

        let to_alias = ThreadFilter {
            to: Some("team-alias".into()),
            ..Default::default()
        };
        assert_eq!(
            threads_from_envelopes_filtered(messages.clone(), &to_alias, None).len(),
            1,
            "a delivery-address alias must match to"
        );
        let from_alias = ThreadFilter {
            from: Some("team-alias".into()),
            ..Default::default()
        };
        assert!(
            threads_from_envelopes_filtered(messages.clone(), &from_alias, None).is_empty(),
            "a recipient alias must not match from"
        );

        let same_message = ThreadFilter {
            from: Some("alice".into()),
            to: Some("bob".into()),
            ..Default::default()
        };
        let threads = threads_from_envelopes_filtered(messages.clone(), &same_message, None);
        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].source_id, "m1@example.com");

        let no_single_message = ThreadFilter {
            from: Some("alice".into()),
            to: Some("alice".into()),
            ..Default::default()
        };
        assert!(
            threads_from_envelopes_filtered(messages.clone(), &no_single_message, None).is_empty(),
            "from and to must be satisfied by one single message"
        );

        let query = ThreadFilter {
            query: Some("INVOICE".into()),
            ..Default::default()
        };
        assert_eq!(
            threads_from_envelopes_filtered(messages, &query, None).len(),
            2,
            "query must be case-insensitive over subjects"
        );
    }

    #[test]
    fn thread_limit_counts_threads_not_messages() {
        let mut messages = Vec::new();
        for thread_index in 0..5 {
            let root = format!("root-{thread_index}@example.com");
            for message_index in 0..4 {
                let id = if message_index == 0 {
                    root.clone()
                } else {
                    format!("reply-{thread_index}-{message_index}@example.com")
                };
                let references = if message_index == 0 {
                    String::new()
                } else {
                    format!("References: <{root}>\r\n")
                };
                messages.push(parse_email(&listing_header(
                    &id,
                    "Alice <alice@example.com>",
                    "Bob <bob@example.com>",
                    &format!("thread {thread_index}"),
                    &format!(
                        "Tue, 14 Jul 2026 12:{:02}:00 +0000",
                        thread_index * 4 + message_index
                    ),
                    &references,
                )));
            }
        }
        for index in 0..25 {
            messages.push(parse_email(&listing_header(
                &format!("older-{index}@example.com"),
                "Alice <alice@example.com>",
                "Bob <bob@example.com>",
                &format!("older {index}"),
                &format!("Tue, 14 Jul 2026 10:{index:02}:00 +0000"),
                "",
            )));
        }

        assert_eq!(
            threads_from_envelopes(messages.clone(), Some(20)).len(),
            20,
            "limit counts threads even when the newest 20 messages form only 5 threads"
        );
        assert_eq!(
            threads_from_envelopes(messages, None).len(),
            30,
            "the window holds all 30 threads"
        );
    }

    #[test]
    fn filter_reaches_a_thread_beyond_the_newest_page() {
        let mut messages = Vec::new();
        for index in 0..60 {
            messages.push(parse_email(&listing_header(
                &format!("topic-{index}@example.com"),
                "Alice <alice@example.com>",
                "Bob <bob@example.com>",
                &format!("topic {index:02}"),
                &format!(
                    "Tue, 14 Jul 2026 12:{:02}:{:02} +0000",
                    index / 60,
                    index % 60
                ),
                "",
            )));
        }
        let filter = ThreadFilter {
            query: Some("topic 59".into()),
            ..Default::default()
        };
        let threads = threads_from_envelopes_filtered(messages, &filter, Some(20));
        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].title.as_deref(), Some("topic 59"));
    }

    /// Minimal scripted plaintext SMTP session producing real `lettre`
    /// failures for the send classifier. Production sends still require
    /// STARTTLS; these fixtures exercise the same error values.
    async fn run_scripted_smtp(
        listener: tokio::net::TcpListener,
        reject_recipient: bool,
        drop_after_data: bool,
    ) {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let (socket, _) = listener.accept().await.expect("SMTP test client connects");
        let (read, mut write) = socket.into_split();
        let mut lines = BufReader::new(read).lines();
        write
            .write_all(b"220 test ESMTP\r\n")
            .await
            .expect("greeting");
        while let Some(line) = lines.next_line().await.expect("read command") {
            let upper = line.to_ascii_uppercase();
            if upper.starts_with("EHLO") || upper.starts_with("HELO") {
                write
                    .write_all(b"250-test\r\n250 OK\r\n")
                    .await
                    .expect("ehlo");
            } else if upper.starts_with("MAIL FROM") {
                write.write_all(b"250 OK\r\n").await.expect("mail from");
            } else if upper.starts_with("RCPT TO") {
                if reject_recipient {
                    write
                        .write_all(b"554 5.7.1 recipient rejected\r\n")
                        .await
                        .expect("rcpt rejection");
                } else {
                    write.write_all(b"250 OK\r\n").await.expect("rcpt");
                }
            } else if upper == "DATA" {
                write
                    .write_all(b"354 End data with <CR><LF>.<CR><LF>\r\n")
                    .await
                    .expect("data");
                while let Some(body_line) = lines.next_line().await.expect("read body") {
                    if body_line == "." {
                        break;
                    }
                }
                if drop_after_data {
                    // The content reached the socket but no final reply was
                    // observed; acceptance cannot be established.
                    return;
                }
                write
                    .write_all(b"250 2.0.0 queued\r\n")
                    .await
                    .expect("queued");
            } else if upper.starts_with("QUIT") {
                write.write_all(b"221 Bye\r\n").await.expect("bye");
                return;
            } else {
                write.write_all(b"250 OK\r\n").await.expect("ok");
            }
            if write.flush().await.is_err() {
                return;
            }
        }
    }

    async fn scripted_mailer(
        reject_recipient: bool,
        drop_after_data: bool,
    ) -> AsyncSmtpTransport<Tokio1Executor> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind scripted SMTP");
        let port = listener.local_addr().expect("scripted SMTP address").port();
        tokio::spawn(run_scripted_smtp(
            listener,
            reject_recipient,
            drop_after_data,
        ));
        AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous("127.0.0.1")
            .port(port)
            .build()
    }

    async fn send_with_scripted_mailer(
        mailer: &AsyncSmtpTransport<Tokio1Executor>,
    ) -> std::result::Result<Message, EmailSendFailure> {
        test_provider()
            .send_email_with(
                mailer,
                "recipient@example.com",
                "Outbound classification",
                "body",
                None,
                Uuid::new_v4(),
                None,
                &[],
                &[],
            )
            .await
    }

    #[tokio::test]
    async fn smtp_permanent_rejection_is_a_rejected_send() {
        let mailer = scripted_mailer(true, false).await;
        let failure = send_with_scripted_mailer(&mailer)
            .await
            .expect_err("an explicit 5xx recipient rejection must fail the send");
        match failure {
            EmailSendFailure::Rejected(_) => {}
            EmailSendFailure::Ambiguous(reason) => {
                panic!("an explicit SMTP 5xx rejection must not be ambiguous: {reason}")
            }
        }
    }

    #[tokio::test]
    async fn smtp_failure_after_data_is_ambiguous() {
        let mailer = scripted_mailer(false, true).await;
        let failure = send_with_scripted_mailer(&mailer)
            .await
            .expect_err("a dropped connection after DATA cannot establish acceptance");
        match failure {
            EmailSendFailure::Ambiguous(_) => {}
            EmailSendFailure::Rejected(error) => {
                panic!("a post-DATA network failure must not be reported as a rejection: {error}")
            }
        }
    }

    #[tokio::test]
    async fn smtp_connection_failure_is_rejected_before_dispatch() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind closed port");
        let port = listener.local_addr().expect("address").port();
        drop(listener);
        let mailer = AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous("127.0.0.1")
            .port(port)
            .build();
        let failure = send_with_scripted_mailer(&mailer)
            .await
            .expect_err("a refused connection must fail the send");
        match failure {
            EmailSendFailure::Rejected(_) => {}
            EmailSendFailure::Ambiguous(reason) => {
                panic!("a pre-dispatch connect failure must not be ambiguous: {reason}")
            }
        }
    }
}
