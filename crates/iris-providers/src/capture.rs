//! Transport-neutral outbound send capture helper.
//!
//! One helper is shared by the server send path, the compiled CLI send path
//! and MCP. It dispatches through the provider's structured
//! [`iris_core::SendMessageOutcome`], commits every positively accepted
//! occurrence through IRIS-127's durable [`iris_core::OutboundCaptureWriter`]
//! only after external acceptance, and reports post-acceptance outcomes with
//! stable machine-readable codes. It never resends and never rewrites an
//! accepted external result as a provider rejection.
//!
//! Capture is enabled per configured instance by an operator-declared ingest
//! scope (`source` = the provider type, `installation_id` = the configured
//! instance id). An instance without a declared scope keeps the legacy send
//! result and no durable outbound record is claimed.

use std::fmt;

use iris_core::{
    AcceptedOutboundIdentity, AcceptedOutboundResult, AuditAction, AuditEvent, Contact,
    IngestScope, IngestStore, IrisError, Message, MessageProvider, OutboundCapture,
    OutboundCaptureConflict, OutboundCaptureFailure, OutboundCaptureIdentity,
    OutboundCaptureOutcome, OutboundMessage, ReconciliationKey, SendLaterFailure,
    SendMessageOutcome, Thread, ingested_message_id, ingested_thread_id,
};
use serde_json::{Value, json};
use uuid::Uuid;

/// Structured post-acceptance failure of one logical send.
#[derive(Debug)]
pub enum SendCaptureError {
    /// No external request was accepted; the original provider error stands.
    Rejected(IrisError),
    /// The provider accepted at least one request and a later durable or
    /// external step failed.
    PostAcceptance(OutboundCaptureFailure),
    /// An existing durable identity or replay binding rejected the capture.
    Conflict {
        /// Sanitized identity of the accepted occurrence.
        accepted: AcceptedOutboundIdentity,
        /// Stable conflict classification.
        conflict: OutboundCaptureConflict,
    },
}

impl SendCaptureError {
    /// Stable machine-readable outcome code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Rejected(_) => "send_rejected",
            Self::PostAcceptance(failure) => failure.code(),
            Self::Conflict { conflict, .. } => conflict.code(),
        }
    }

    /// Whether the producer may resend automatically. Always `false`.
    #[must_use]
    pub const fn automatic_retry(&self) -> bool {
        false
    }

    /// The provider rejection, when this outcome is a pre-acceptance failure.
    #[must_use]
    pub const fn rejection(&self) -> Option<&IrisError> {
        match self {
            Self::Rejected(error) => Some(error),
            Self::PostAcceptance(_) | Self::Conflict { .. } => None,
        }
    }

    /// Structured wire outcome for a post-acceptance failure.
    ///
    /// Returns `None` for a pre-acceptance provider rejection, which keeps the
    /// existing provider error response. Every returned value matches the
    /// `OutboundSendFailure` model declared once in `api/operations.yaml`:
    /// a stable `error` code, `automatic_retry: false`, and only the sanitized
    /// accepted identities, reconciliation key, commit generation and failure
    /// descriptions that the exact variant carries.
    #[must_use]
    pub fn wire_failure(&self) -> Option<Value> {
        let (code, failure) = match self {
            Self::Rejected(_) => return None,
            Self::PostAcceptance(failure) => (failure.code(), failure),
            Self::Conflict { accepted, conflict } => {
                return Some(json!({
                    "error": conflict.code(),
                    "accepted": accepted,
                    "reason": "accepted occurrence identity is already bound to a different immutable payload",
                    "automatic_retry": false,
                }));
            }
        };
        let body = match failure {
            OutboundCaptureFailure::CaptureFailed { accepted, reason } => json!({
                "error": code,
                "accepted": accepted,
                "reason": reason,
                "automatic_retry": false,
            }),
            OutboundCaptureFailure::AuditFailed {
                accepted,
                commit_generation,
                reason,
            } => json!({
                "error": code,
                "accepted": accepted,
                "commit_generation": commit_generation,
                "reason": reason,
                "automatic_retry": false,
            }),
            OutboundCaptureFailure::Ambiguous {
                reconciliation,
                reason,
            } => {
                let mut body = json!({
                    "error": code,
                    "reason": reason,
                    "automatic_retry": false,
                });
                if let Some(key) = reconciliation {
                    body["reconciliation"] = json!(key);
                }
                body
            }
            OutboundCaptureFailure::PartialFailure {
                accepted_prefixes,
                later_failure,
            } => json!({
                "error": code,
                "accepted_prefixes": accepted_prefixes,
                "later_failure": later_failure,
                "automatic_retry": false,
            }),
        };
        Some(body)
    }
}

impl fmt::Display for SendCaptureError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(error) => write!(formatter, "{error}"),
            Self::PostAcceptance(failure) => {
                write!(formatter, "{}: ", failure.code())?;
                match failure {
                    OutboundCaptureFailure::CaptureFailed { accepted, reason } => write!(
                        formatter,
                        "accepted occurrence '{}' could not be committed: {reason}",
                        accepted.occurrence_id
                    ),
                    OutboundCaptureFailure::AuditFailed {
                        accepted,
                        commit_generation,
                        reason,
                    } => write!(
                        formatter,
                        "occurrence '{}' committed at generation {commit_generation} but the provider audit append failed: {reason}",
                        accepted.occurrence_id
                    ),
                    OutboundCaptureFailure::Ambiguous { reason, .. } => formatter.write_str(reason),
                    OutboundCaptureFailure::PartialFailure {
                        accepted_prefixes,
                        later_failure,
                    } => write!(
                        formatter,
                        "{} accepted prefix occurrence(s) retained; later request failed: {later_failure}",
                        accepted_prefixes.len()
                    ),
                }
            }
            Self::Conflict { accepted, conflict } => write!(
                formatter,
                "{}: occurrence '{}' is already bound to a different immutable payload",
                conflict.code(),
                accepted.occurrence_id
            ),
        }
    }
}

impl std::error::Error for SendCaptureError {}

/// Dispatch one outbound send and durably capture every accepted occurrence.
///
/// The public shape stays the first accepted normalized message. Capture is
/// attempted only when a durable store is supplied and the configured
/// instance has an operator-declared ingest scope; otherwise the helper
/// returns the accepted message without claiming a durable record.
///
/// # Errors
/// Returns [`SendCaptureError::Rejected`] before acceptance, or
/// [`SendCaptureError::PostAcceptance`] / [`SendCaptureError::Conflict`] after
/// a provider accepted at least one request. An accepted prefix is never
/// rolled back because a later request failed.
#[allow(clippy::result_large_err)]
pub async fn send_message_and_capture(
    provider: &dyn MessageProvider,
    ingest: Option<&dyn IngestStore>,
    thread_id: &str,
    outbound: &OutboundMessage,
) -> Result<Message, SendCaptureError> {
    let scope = capture_scope(provider);
    let outcome = provider.send_message_outcome(thread_id, outbound).await;
    match outcome {
        SendMessageOutcome::Rejected(error) => Err(SendCaptureError::Rejected(error)),
        SendMessageOutcome::Ambiguous {
            reason,
            reconciliation_occurrence,
        } => Err(SendCaptureError::PostAcceptance(
            OutboundCaptureFailure::Ambiguous {
                reconciliation: reconciliation_key(&scope, thread_id, reconciliation_occurrence),
                reason,
            },
        )),
        SendMessageOutcome::Partial { accepted, later } => {
            let captured = capture_all(provider, ingest, &scope, thread_id, &accepted).await?;
            match later {
                SendLaterFailure::Rejected(error) => Err(SendCaptureError::PostAcceptance(
                    OutboundCaptureFailure::PartialFailure {
                        accepted_prefixes: captured
                            .iter()
                            .map(|occurrence| occurrence.identity.clone())
                            .collect(),
                        later_failure: error.to_string(),
                    },
                )),
                SendLaterFailure::Ambiguous {
                    reason,
                    reconciliation_occurrence,
                } => Err(SendCaptureError::PostAcceptance(
                    OutboundCaptureFailure::Ambiguous {
                        reconciliation: reconciliation_key(
                            &scope,
                            thread_id,
                            reconciliation_occurrence,
                        ),
                        reason,
                    },
                )),
            }
        }
        SendMessageOutcome::Accepted {
            messages,
            audit_failure,
        } => {
            let public = messages.first().cloned().ok_or_else(|| {
                SendCaptureError::PostAcceptance(OutboundCaptureFailure::CaptureFailed {
                    accepted: accepted_identity(&scope, thread_id, "", None),
                    reason: "provider reported an accepted send without a message".to_owned(),
                })
            })?;
            let captured = capture_all(provider, ingest, &scope, thread_id, &messages).await?;
            if let Some(reason) = audit_failure {
                let accepted = captured.first().map_or_else(
                    || accepted_identity(&scope, thread_id, "", Some(&public)),
                    |first| first.identity.clone(),
                );
                let commit_generation = captured
                    .iter()
                    .map(|occurrence| occurrence.commit_generation)
                    .max()
                    .unwrap_or(0);
                return Err(SendCaptureError::PostAcceptance(
                    OutboundCaptureFailure::AuditFailed {
                        accepted,
                        commit_generation,
                        reason,
                    },
                ));
            }
            Ok(public)
        }
    }
}

/// One accepted occurrence and the durable generation it committed at.
#[derive(Debug, Clone)]
struct CapturedOccurrence {
    identity: AcceptedOutboundIdentity,
    commit_generation: u64,
}

#[allow(clippy::result_large_err, clippy::too_many_lines)]
async fn capture_all(
    provider: &dyn MessageProvider,
    ingest: Option<&dyn IngestStore>,
    scope: &IngestScope,
    thread_id: &str,
    messages: &[Message],
) -> Result<Vec<CapturedOccurrence>, SendCaptureError> {
    let mut captured = Vec::with_capacity(messages.len());
    let Some(ingest) = ingest else {
        return Ok(messages
            .iter()
            .map(|message| CapturedOccurrence {
                identity: accepted_identity(scope, thread_id, &message.source_id, Some(message)),
                commit_generation: 0,
            })
            .collect());
    };
    if ingest.scope_registration(scope).is_err() {
        // Outbound history is not enabled for this configured instance. The
        // legacy successful send value is preserved and no durable record is
        // claimed.
        return Ok(messages
            .iter()
            .map(|message| CapturedOccurrence {
                identity: accepted_identity(scope, thread_id, &message.source_id, Some(message)),
                commit_generation: 0,
            })
            .collect());
    }
    for (index, message) in messages.iter().enumerate() {
        let occurrence_id = message.source_id.trim();
        let identity = accepted_identity(scope, thread_id, occurrence_id, Some(message));
        if occurrence_id.is_empty() {
            return Err(SendCaptureError::PostAcceptance(
                OutboundCaptureFailure::CaptureFailed {
                    accepted: identity,
                    reason: "accepted message has no stable source occurrence identity".to_owned(),
                },
            ));
        }
        let thread = capture_thread(ingest, scope, thread_id, message)
            .await
            .map_err(|error| {
                SendCaptureError::PostAcceptance(OutboundCaptureFailure::CaptureFailed {
                    accepted: identity.clone(),
                    reason: format!(
                        "accepted prefix capture failed after {index} earlier capture(s): {error}"
                    ),
                })
            })?;
        let mut contacts = Vec::with_capacity(thread.participants.len() + 1);
        contacts.push(message.sender.clone());
        contacts.extend(thread.participants.iter().cloned());
        let audit = AuditEvent {
            action: AuditAction::Send,
            provider: provider.id().to_owned(),
            source_id: Some(occurrence_id.to_owned()),
            timestamp: message.timestamp,
            metadata: json!({ "operation": "send_message" }),
            caller: None,
        };
        let accepted = AcceptedOutboundResult {
            message: message.clone(),
            thread,
            contacts,
            audit: Some(audit),
        };
        let identity_build = OutboundCaptureIdentity::new(
            scope.clone(),
            thread_id,
            occurrence_id,
            replay_key(thread_id, occurrence_id),
        );
        let identity_build = identity_build.map_err(|error| {
            SendCaptureError::PostAcceptance(OutboundCaptureFailure::CaptureFailed {
                accepted: identity.clone(),
                reason: format!("capture identity rejected: {error}"),
            })
        })?;
        let capture = OutboundCapture::new(identity_build, accepted).map_err(|error| {
            SendCaptureError::PostAcceptance(OutboundCaptureFailure::CaptureFailed {
                accepted: identity.clone(),
                reason: format!("accepted result could not be canonicalized: {error}"),
            })
        })?;
        let outcome = ingest.capture_outbound(capture).await.map_err(|error| {
            SendCaptureError::PostAcceptance(OutboundCaptureFailure::CaptureFailed {
                accepted: identity.clone(),
                reason: format!(
                    "accepted prefix capture failed after {} earlier capture(s): {error}",
                    captured.len()
                ),
            })
        })?;
        match outcome {
            OutboundCaptureOutcome::Captured {
                message_id,
                commit_generation,
                ..
            } => {
                debug_assert_eq!(message_id, identity.message_id);
                captured.push(CapturedOccurrence {
                    identity,
                    commit_generation,
                });
            }
            OutboundCaptureOutcome::AlreadyCaptured { message_id } => {
                debug_assert_eq!(message_id, identity.message_id);
                captured.push(CapturedOccurrence {
                    identity,
                    commit_generation: 0,
                });
            }
            OutboundCaptureOutcome::Conflict {
                message_id,
                conflict,
            } => {
                debug_assert_eq!(message_id, identity.message_id);
                return Err(SendCaptureError::Conflict {
                    accepted: identity,
                    conflict,
                });
            }
            OutboundCaptureOutcome::ArchivedThread { message_id } => {
                debug_assert_eq!(message_id, identity.message_id);
                return Err(SendCaptureError::PostAcceptance(
                    OutboundCaptureFailure::CaptureFailed {
                        accepted: identity,
                        reason:
                            "retained thread is archived; the accepted occurrence was not committed"
                                .to_owned(),
                    },
                ));
            }
        }
    }
    Ok(captured)
}

async fn capture_thread(
    ingest: &dyn IngestStore,
    scope: &IngestScope,
    thread_id: &str,
    message: &Message,
) -> Result<Thread, IrisError> {
    let canonical_id = ingested_thread_id(scope, thread_id);
    let snapshot = ingest.ingested_snapshot().await.map_err(|error| {
        IrisError::Storage(format!(
            "read retained snapshot before outbound capture: {error}"
        ))
    })?;
    let existing = snapshot
        .threads
        .into_iter()
        .find(|thread| thread.id == canonical_id);
    let (title, participants, metadata, previous_last_message_at) =
        existing.map_or((None, Vec::new(), Value::Null, None), |thread| {
            (
                thread.title,
                thread.participants.iter().map(restore_actor).collect(),
                thread.metadata,
                Some(thread.last_message_at),
            )
        });
    // The accepted thread is the source-normalized value, not the canonical
    // ingested record: `OutboundCapture::new` verifies its raw thread source
    // identity and then derives the canonical record itself.
    Ok(Thread {
        id: canonical_id,
        source: scope.source.clone(),
        provider_instance: Some(scope.provider_instance()),
        source_id: thread_id.to_owned(),
        title,
        participants,
        // An out-of-order capture must not move the retained thread backwards;
        // the exact-timestamp tie is resolved by the writer's stable message
        // identity ordering.
        last_message_at: previous_last_message_at.map_or(message.timestamp, |previous| {
            previous.max(message.timestamp)
        }),
        unread_count: None,
        metadata,
    })
}

/// Restore the raw actor id from a stored canonical contact so re-capturing a
/// thread preserves participant identity instead of re-canonicalizing the
/// opaque stored source id.
fn restore_actor(contact: &Contact) -> Contact {
    let actor_id = contact
        .metadata
        .get("actor_id")
        .and_then(Value::as_str)
        .unwrap_or(&contact.source_id);
    Contact {
        id: Uuid::new_v4(),
        source: contact.source.clone(),
        provider_instance: None,
        source_id: actor_id.to_owned(),
        display_name: contact.display_name.clone(),
        avatar_url: contact.avatar_url.clone(),
        metadata: contact.metadata.clone(),
    }
}

fn capture_scope(provider: &dyn MessageProvider) -> IngestScope {
    IngestScope {
        source: provider.metadata().id.to_owned(),
        installation_id: provider.id().to_owned(),
    }
}

fn accepted_identity(
    scope: &IngestScope,
    thread_id: &str,
    occurrence_id: &str,
    message: Option<&Message>,
) -> AcceptedOutboundIdentity {
    let occurrence = if occurrence_id.trim().is_empty() {
        message.map_or_else(String::new, |message| message.id.to_string())
    } else {
        occurrence_id.to_owned()
    };
    AcceptedOutboundIdentity {
        message_id: ingested_message_id(scope, thread_id, &occurrence),
        source: scope.source.clone(),
        provider_instance: scope.provider_instance(),
        thread_source_id: thread_id.to_owned(),
        occurrence_id: occurrence,
    }
}

fn reconciliation_key(
    scope: &IngestScope,
    thread_id: &str,
    occurrence: Option<String>,
) -> Option<ReconciliationKey> {
    Some(ReconciliationKey {
        source: scope.source.clone(),
        provider_instance: scope.provider_instance(),
        thread_source_id: thread_id.to_owned(),
        occurrence_id: occurrence?,
    })
}

fn replay_key(thread_id: &str, occurrence_id: &str) -> String {
    format!("outbound-send:{thread_id}:{occurrence_id}")
}
