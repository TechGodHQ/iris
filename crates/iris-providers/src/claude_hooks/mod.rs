//! Pure mapping of opted-in Claude Code hook receipts into Iris v1 records.
//!
//! This module implements T3 of the merged COD-495 Phase 1 specification. It
//! turns one parsed hook receipt into exactly one canonical Iris projection or
//! an explicit ignored/rejected/unsupported outcome. It performs no filesystem,
//! network, environment, clock, or logging I/O and never reads transcripts,
//! tool payloads, raw working directories, or credentials.
//!
//! Bridge-owned receipt identity and time are inputs: the mapper never mints
//! occurrence identities, reads a clock, or fabricates a best-effort success for
//! a malformed, unsupported, or unverified input.

use chrono::{DateTime, Utc};
use iris_core::{
    Contact, IngestScope, Message, MessageKind, Thread, ingested_anonymous_sender,
    ingested_contact, ingested_message, ingested_thread,
};
use serde_json::{Map, Value};

/// Configured, source-authoritative facts for one hook installation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookSourceConfig {
    /// Configured ingest namespace, never a provider type.
    pub source: String,
    /// Stable installed-bridge identity.
    pub installation_id: String,
    /// Installation-global source actor identity, when one exists.
    pub actor_id: Option<String>,
    /// Explicit operator consent for reply/alert text.
    pub content_opt_in: bool,
    /// Explicit configuration label; never derived from `cwd`.
    pub project_label: Option<String>,
    /// Explicit source-authoritative direction fact.
    pub owner_originated: bool,
    /// Source-authoritative provenance for [`Self::owner_originated`].
    pub owner_origination_evidence: Option<String>,
}

/// Bridge-owned receipt identity fixed once at first durable receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookReceipt {
    /// Fixed occurrence identity, opaque to the mapper.
    pub occurrence_id: String,
    /// Fixed receipt time; the hook payload is not a trusted timestamp in v1.
    pub received_at: DateTime<Utc>,
}

/// One parsed hook stdin receipt and its configured source facts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookReceiptEnvelope {
    /// Configured source facts for this installation.
    pub config: HookSourceConfig,
    /// Bridge-owned identity and time for this occurrence.
    pub receipt: HookReceipt,
    /// Parsed hook stdin payload; its schema is version-gated.
    pub payload: Value,
}

/// Exact reason a verified receipt is deliberately ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IgnoredReason {
    /// A `Stop` receipt arrived while a stop hook was already continuing the session.
    StopHookActive,
    /// A `Notification` type is outside the configured attention set.
    NotificationTypeNotAttention,
}

impl IgnoredReason {
    /// Stable v1 reason code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::StopHookActive => "stop_hook_active",
            Self::NotificationTypeNotAttention => "notification_type_not_attention",
        }
    }
}

/// Exact reason a receipt is rejected before normalization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectedReason {
    /// A required identity field or configured identity is absent or blank.
    MissingRequiredField,
    /// A present field has the wrong type or invalid shape.
    MalformedField,
    /// Hook stdin was not parseable JSON; rejected by the bridge before this mapper.
    MalformedJson,
}

impl RejectedReason {
    /// Stable v1 reason code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::MissingRequiredField => "missing_required_field",
            Self::MalformedField => "malformed_field",
            Self::MalformedJson => "malformed_json",
        }
    }
}

/// Exact reason a known-but-unusable hook receipt is unsupported in v1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsupportedReason {
    /// Hook event outside the v1 semantic case set.
    UnsupportedHookEvent,
    /// `StopFailure` is known but its installed-version support is unverified.
    StopFailureUnverified,
}

impl UnsupportedReason {
    /// Stable v1 reason code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::UnsupportedHookEvent => "unsupported_hook_event",
            Self::StopFailureUnverified => "stop_failure_unverified",
        }
    }
}

/// A normalized contact/thread/message projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookProjection {
    /// Installation-global actor contact to upsert, or `None` when the
    /// message carries the embedded anonymous sender instead.
    pub contact: Option<Contact>,
    /// The canonical thread for the installation/session pair.
    pub thread: Thread,
    /// The canonical message for the installation/session/occurrence tuple.
    pub message: Message,
}

/// Exactly one outcome for one hook receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HookMappingResult {
    /// A normalized contact/thread/message projection.
    Normalized(Box<HookProjection>),
    /// The receipt is deliberately not a new event.
    Ignored {
        /// Exact ignore reason.
        reason: IgnoredReason,
    },
    /// The receipt cannot be mapped without inventing identity or content.
    Rejected {
        /// Exact rejection reason.
        reason: RejectedReason,
        /// Offending field, when one can be named without reading its content.
        field: Option<String>,
    },
    /// The receipt is a known or unknown event that v1 does not normalize.
    Unsupported {
        /// Exact unsupported reason.
        reason: UnsupportedReason,
        /// Known semantic kind (`stop_failure`) or `None`; never the raw event name.
        hook_kind: Option<String>,
    },
}

/// Maps one parsed hook receipt into exactly one canonical outcome.
///
/// This is a pure function: it performs no I/O and does not read the clock.
/// Every non-normalized outcome carries one exact reason code from the closed
/// v1 taxonomy. `MalformedJson` is never returned here because the bridge
/// rejects unparseable stdin before calling the mapper.
#[must_use]
pub fn map_receipt(envelope: &HookReceiptEnvelope) -> HookMappingResult {
    if envelope.config.source.trim().is_empty() {
        return rejected(RejectedReason::MissingRequiredField, "source");
    }
    if envelope.config.installation_id.trim().is_empty() {
        return rejected(RejectedReason::MissingRequiredField, "installation_id");
    }
    if envelope.receipt.occurrence_id.trim().is_empty() {
        return rejected(RejectedReason::MissingRequiredField, "occurrence_id");
    }
    let Some(payload) = envelope.payload.as_object() else {
        return rejected(RejectedReason::MalformedField, "payload");
    };
    let event_name = match string_field(payload, "hook_event_name") {
        Ok(Some(value)) if !value.trim().is_empty() => value,
        Ok(_) => return rejected(RejectedReason::MissingRequiredField, "hook_event_name"),
        Err(result) => return result,
    };
    match event_name {
        "Stop" => map_stop(envelope, payload),
        "Notification" => map_notification(envelope, payload),
        "StopFailure" => HookMappingResult::Unsupported {
            reason: UnsupportedReason::StopFailureUnverified,
            hook_kind: Some("stop_failure".to_owned()),
        },
        _ => HookMappingResult::Unsupported {
            reason: UnsupportedReason::UnsupportedHookEvent,
            hook_kind: None,
        },
    }
}

fn map_stop(envelope: &HookReceiptEnvelope, payload: &Map<String, Value>) -> HookMappingResult {
    let session_id = match required_string(payload, "session_id") {
        Ok(value) => value,
        Err(result) => return result,
    };
    match bool_field(payload, "stop_hook_active") {
        Ok(Some(true)) => {
            return HookMappingResult::Ignored {
                reason: IgnoredReason::StopHookActive,
            };
        }
        Ok(_) => {}
        Err(result) => return result,
    }
    let body = match optional_text(payload, "last_assistant_message") {
        Ok(text) if envelope.config.content_opt_in => text
            .filter(|value| !value.trim().is_empty())
            .map_or_else(String::new, str::to_owned),
        Ok(_) => String::new(),
        Err(result) => return result,
    };
    let prompt_id = match optional_nonblank(payload, "prompt_id") {
        Ok(value) => value,
        Err(result) => return result,
    };
    let turn_id = match optional_nonblank(payload, "turn_id") {
        Ok(value) => value,
        Err(result) => return result,
    };
    let source_metadata = None;
    normalize(
        envelope,
        session_id,
        "turn_ended",
        body,
        source_metadata,
        prompt_id,
        turn_id,
    )
}

fn map_notification(
    envelope: &HookReceiptEnvelope,
    payload: &Map<String, Value>,
) -> HookMappingResult {
    let session_id = match required_string(payload, "session_id") {
        Ok(value) => value,
        Err(result) => return result,
    };
    let notification_type = match string_field(payload, "notification_type") {
        Ok(Some(value)) if is_attention_type(value) => value,
        Ok(_) => {
            return HookMappingResult::Ignored {
                reason: IgnoredReason::NotificationTypeNotAttention,
            };
        }
        Err(result) => return result,
    };
    let body = match optional_text(payload, "message") {
        Ok(text) if envelope.config.content_opt_in => text
            .filter(|value| !value.trim().is_empty())
            .map_or_else(String::new, str::to_owned),
        Ok(_) => String::new(),
        Err(result) => return result,
    };
    let source_metadata = Some(Value::Object(Map::from_iter([(
        "notification_type".to_owned(),
        Value::String(notification_type.to_owned()),
    )])));
    normalize(
        envelope,
        session_id,
        "attention_required",
        body,
        source_metadata,
        None,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn normalize(
    envelope: &HookReceiptEnvelope,
    session_id: &str,
    event_kind: &'static str,
    body: String,
    source_metadata: Option<Value>,
    prompt_id: Option<&str>,
    turn_id: Option<&str>,
) -> HookMappingResult {
    let config = &envelope.config;
    let scope = IngestScope {
        source: config.source.clone(),
        installation_id: config.installation_id.clone(),
    };
    let (sender, contact) = match config.actor_id.as_deref() {
        None => {
            match ingested_anonymous_sender(&scope, session_id, &envelope.receipt.occurrence_id) {
                Ok(sender) => (sender, None),
                Err(_) => return rejected(RejectedReason::MissingRequiredField, "occurrence_id"),
            }
        }
        Some(actor_id) if !actor_id.trim().is_empty() => {
            match ingested_contact(&scope, actor_id, None, None, Value::Null) {
                Ok(contact) => (contact.clone(), Some(contact)),
                Err(_) => return rejected(RejectedReason::MissingRequiredField, "actor_id"),
            }
        }
        Some(_) => return rejected(RejectedReason::MissingRequiredField, "actor_id"),
    };

    let mut metadata = Map::new();
    metadata.insert(
        "event_kind".to_owned(),
        Value::String(event_kind.to_owned()),
    );
    metadata.insert("hook_kind".to_owned(), Value::String(event_kind.to_owned()));
    metadata.insert(
        "content_opt_in".to_owned(),
        Value::Bool(config.content_opt_in),
    );
    if let Some(label) = config
        .project_label
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        metadata.insert("project_label".to_owned(), Value::String(label.to_owned()));
    }
    if let Some(prompt_id) = prompt_id {
        metadata.insert("prompt_id".to_owned(), Value::String(prompt_id.to_owned()));
    }
    if let Some(turn_id) = turn_id {
        metadata.insert("turn_id".to_owned(), Value::String(turn_id.to_owned()));
    }
    if contact.is_none() {
        metadata.insert("anonymous_sender".to_owned(), Value::Bool(true));
    }
    if let Some(source_metadata) = source_metadata {
        metadata.insert("source_metadata".to_owned(), source_metadata);
    }

    let Ok(thread) = ingested_thread(
        &scope,
        session_id,
        Some(format!("Claude Code session {session_id}")),
        vec![sender.clone()],
        envelope.receipt.received_at,
        Value::Null,
    ) else {
        return rejected(RejectedReason::MissingRequiredField, "session_id");
    };
    let Ok(mut message) = ingested_message(
        &scope,
        session_id,
        &envelope.receipt.occurrence_id,
        sender,
        MessageKind::Text,
        body,
        Vec::new(),
        envelope.receipt.received_at,
        config.owner_originated,
        Value::Object(metadata),
    ) else {
        return rejected(RejectedReason::MissingRequiredField, "occurrence_id");
    };
    if config.owner_originated
        && let Some(object) = message.metadata.as_object_mut()
    {
        object.insert(
            "direction".to_owned(),
            Value::String("owner_originated".to_owned()),
        );
    }
    HookMappingResult::Normalized(Box::new(HookProjection {
        contact,
        thread,
        message,
    }))
}

const ATTENTION_TYPES: [&str; 6] = [
    "permission_prompt",
    "idle_prompt",
    "agent_needs_input",
    "elicitation_dialog",
    "elicitation_url_dialog",
    "elicitation_response",
];

fn is_attention_type(value: &str) -> bool {
    ATTENTION_TYPES.contains(&value)
}

fn rejected(reason: RejectedReason, field: &str) -> HookMappingResult {
    HookMappingResult::Rejected {
        reason,
        field: Some(field.to_owned()),
    }
}

fn string_field<'a>(
    payload: &'a Map<String, Value>,
    field: &str,
) -> Result<Option<&'a str>, HookMappingResult> {
    match payload.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(rejected(RejectedReason::MalformedField, field)),
    }
}

fn bool_field(
    payload: &Map<String, Value>,
    field: &str,
) -> Result<Option<bool>, HookMappingResult> {
    match payload.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(value)) => Ok(Some(*value)),
        Some(_) => Err(rejected(RejectedReason::MalformedField, field)),
    }
}

fn required_string<'a>(
    payload: &'a Map<String, Value>,
    field: &str,
) -> Result<&'a str, HookMappingResult> {
    match string_field(payload, field) {
        Ok(Some(value)) if !value.trim().is_empty() => Ok(value),
        Ok(_) => Err(rejected(RejectedReason::MissingRequiredField, field)),
        Err(result) => Err(result),
    }
}

fn optional_nonblank<'a>(
    payload: &'a Map<String, Value>,
    field: &str,
) -> Result<Option<&'a str>, HookMappingResult> {
    match string_field(payload, field) {
        Ok(Some(value)) if !value.trim().is_empty() => Ok(Some(value)),
        Ok(_) => Ok(None),
        Err(result) => Err(result),
    }
}

fn optional_text<'a>(
    payload: &'a Map<String, Value>,
    field: &str,
) -> Result<Option<&'a str>, HookMappingResult> {
    string_field(payload, field)
}

#[cfg(test)]
mod tests;
