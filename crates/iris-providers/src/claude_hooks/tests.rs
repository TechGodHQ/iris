use chrono::{TimeZone, Utc};
use iris_core::{
    Contact, Message, Thread, ingested_anonymous_sender_id, ingested_contact_id,
    ingested_message_id, ingested_thread_id,
};
use serde_json::{Value, json};

use super::{
    HookMappingResult, HookProjection, HookReceipt, HookReceiptEnvelope, HookSourceConfig,
    IgnoredReason, RejectedReason, UnsupportedReason, map_receipt,
};

fn config() -> HookSourceConfig {
    HookSourceConfig {
        source: "agent_hook".to_owned(),
        installation_id: "fixture-installation-alpha".to_owned(),
        actor_id: Some("fixture-actor-alpha".to_owned()),
        content_opt_in: true,
        project_label: None,
        owner_originated: false,
        owner_origination_evidence: None,
    }
}

fn receipt(occurrence_id: &str) -> HookReceipt {
    HookReceipt {
        occurrence_id: occurrence_id.to_owned(),
        received_at: Utc.with_ymd_and_hms(2026, 12, 15, 12, 0, 0).unwrap(),
    }
}

fn envelope(payload: Value) -> HookReceiptEnvelope {
    HookReceiptEnvelope {
        config: config(),
        receipt: receipt("fixture-occurrence-001"),
        payload,
    }
}

fn with_receipt(mut envelope: HookReceiptEnvelope, occurrence_id: &str) -> HookReceiptEnvelope {
    envelope.receipt = receipt(occurrence_id);
    envelope
}

fn normalized(result: HookMappingResult) -> (Option<Contact>, Thread, Message) {
    match result {
        HookMappingResult::Normalized(projection) => {
            let HookProjection {
                contact,
                thread,
                message,
            } = *projection;
            (contact, thread, message)
        }
        other => panic!("expected normalized result, got {other:?}"),
    }
}

fn ignored(result: HookMappingResult) -> IgnoredReason {
    match result {
        HookMappingResult::Ignored { reason } => reason,
        other => panic!("expected ignored result, got {other:?}"),
    }
}

fn rejected(result: HookMappingResult) -> (RejectedReason, Option<String>) {
    match result {
        HookMappingResult::Rejected { reason, field } => (reason, field),
        other => panic!("expected rejected result, got {other:?}"),
    }
}

fn unsupported(result: HookMappingResult) -> (UnsupportedReason, Option<String>) {
    match result {
        HookMappingResult::Unsupported { reason, hook_kind } => (reason, hook_kind),
        other => panic!("expected unsupported result, got {other:?}"),
    }
}

fn metadata_string<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

#[test]
fn stop_maps_to_turn_ended_with_canonical_identity() {
    let config = config();
    let scope = iris_core::IngestScope {
        source: config.source.clone(),
        installation_id: config.installation_id.clone(),
    };
    let envelope = HookReceiptEnvelope {
        config,
        receipt: receipt("fixture-occurrence-001"),
        payload: json!({
            "session_id": "fixture-session-1",
            "prompt_id": "fixture-prompt-1",
            "transcript_path": "/synthetic/transcripts/fixture-session-1.jsonl",
            "cwd": "/synthetic/projects/fixture-project",
            "permission_mode": "default",
            "hook_event_name": "Stop",
            "stop_hook_active": false,
            "last_assistant_message": "Synthetic turn finished: the fixture build check passed."
        }),
    };
    let (contact, thread, message) = normalized(map_receipt(&envelope));
    let contact = contact.expect("actor contact should be upserted");

    assert_eq!(
        contact.id,
        ingested_contact_id(&scope, "fixture-actor-alpha")
    );
    assert_eq!(
        message.id,
        ingested_message_id(&scope, "fixture-session-1", "fixture-occurrence-001")
    );
    assert_eq!(
        message.thread_id,
        ingested_thread_id(&scope, "fixture-session-1")
    );
    assert_eq!(thread.id, message.thread_id);
    assert_eq!(
        message.source_id,
        iris_core::ingested_message_source_id(
            &scope,
            "fixture-session-1",
            "fixture-occurrence-001"
        )
    );
    assert_eq!(message.source, "agent_hook");
    assert_eq!(message.sender.id, contact.id);
    assert_eq!(message.kind, iris_core::MessageKind::Text);
    assert_eq!(
        message.body,
        "Synthetic turn finished: the fixture build check passed."
    );
    assert_eq!(message.attachments, Vec::new());
    assert!(!message.is_outbound);
    assert_eq!(
        thread.title.as_deref(),
        Some("Claude Code session fixture-session-1")
    );
    assert_eq!(thread.participants, vec![contact]);
    assert_eq!(
        metadata_string(&message.metadata, "event_kind"),
        Some("turn_ended")
    );
    assert_eq!(
        metadata_string(&message.metadata, "hook_kind"),
        Some("turn_ended")
    );
    assert_eq!(
        metadata_string(&message.metadata, "direction"),
        Some("inbound")
    );
    assert_eq!(
        message
            .metadata
            .get("content_opt_in")
            .and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(
        metadata_string(&message.metadata, "prompt_id"),
        Some("fixture-prompt-1")
    );
    assert_eq!(message.metadata.get("schema_version"), Some(&json!(1)));
    assert_eq!(
        metadata_string(&message.metadata, "installation_id"),
        Some("fixture-installation-alpha")
    );
    assert_eq!(
        metadata_string(&message.metadata, "session_id"),
        Some("fixture-session-1")
    );
    assert_eq!(
        metadata_string(&message.metadata, "occurrence_id"),
        Some("fixture-occurrence-001")
    );
    assert!(message.metadata.get("anonymous_sender").is_none());
}

#[test]
fn notification_attention_maps_to_attention_required() {
    let mut envelope = envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Notification",
        "notification_type": "permission_prompt",
        "message": "Synthetic attention: allow the fixture test command."
    }));
    envelope.config.actor_id = None;
    let (contact, thread, message) = normalized(map_receipt(&envelope));

    assert!(contact.is_none());
    assert_eq!(
        metadata_string(&message.metadata, "event_kind"),
        Some("attention_required")
    );
    assert_eq!(
        metadata_string(&message.metadata, "hook_kind"),
        Some("attention_required")
    );
    assert_eq!(
        message.body,
        "Synthetic attention: allow the fixture test command."
    );
    assert!(!message.is_outbound);
    assert_eq!(
        metadata_string(&message.metadata, "direction"),
        Some("inbound")
    );
    assert_eq!(
        message
            .metadata
            .get("source_metadata")
            .and_then(|value| value.get("notification_type"))
            .and_then(Value::as_str),
        Some("permission_prompt")
    );
    assert_eq!(message.metadata.get("anonymous_sender"), Some(&json!(true)));
    assert_eq!(
        message.sender.id,
        ingested_anonymous_sender_id(
            &iris_core::IngestScope {
                source: "agent_hook".to_owned(),
                installation_id: "fixture-installation-alpha".to_owned(),
            },
            "fixture-session-1",
            "fixture-occurrence-001"
        )
    );
    assert_eq!(thread.participants.first(), Some(&message.sender));
}

#[test]
fn notification_outside_attention_set_is_ignored() {
    let result = map_receipt(&envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Notification",
        "notification_type": "auth_success",
        "message": "Synthetic authentication status notice."
    })));
    assert_eq!(ignored(result), IgnoredReason::NotificationTypeNotAttention);
}

#[test]
fn stop_hook_active_is_ignored() {
    let result = map_receipt(&envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": true,
        "last_assistant_message": "Synthetic continuation text."
    })));
    assert_eq!(ignored(result), IgnoredReason::StopHookActive);
}

#[test]
fn stop_failure_is_unsupported_and_never_execution_error() {
    let result = map_receipt(&envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "StopFailure",
        "error": "Synthetic failure detail that must not become a message."
    })));
    let (reason, hook_kind) = unsupported(result);
    assert_eq!(reason, UnsupportedReason::StopFailureUnverified);
    assert_eq!(hook_kind.as_deref(), Some("stop_failure"));
}

#[test]
fn unknown_hook_event_is_unsupported_without_raw_name() {
    let result = map_receipt(&envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "FixtureUnknownHook",
        "message": "Synthetic unknown event text."
    })));
    let (reason, hook_kind) = unsupported(result);
    assert_eq!(reason, UnsupportedReason::UnsupportedHookEvent);
    assert_eq!(hook_kind, None);
}

#[test]
fn missing_session_id_is_rejected() {
    let (reason, field) = rejected(map_receipt(&envelope(json!({
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": "Synthetic text with no session identity."
    }))));
    assert_eq!(reason, RejectedReason::MissingRequiredField);
    assert_eq!(field.as_deref(), Some("session_id"));
}

#[test]
fn malformed_session_id_type_is_rejected_as_malformed() {
    let (reason, field) = rejected(map_receipt(&envelope(json!({
        "session_id": 42,
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": "Synthetic text with a malformed session field."
    }))));
    assert_eq!(reason, RejectedReason::MalformedField);
    assert_eq!(field.as_deref(), Some("session_id"));
}

#[test]
fn missing_hook_event_name_is_rejected() {
    let (reason, field) = rejected(map_receipt(&envelope(json!({
        "session_id": "fixture-session-1"
    }))));
    assert_eq!(reason, RejectedReason::MissingRequiredField);
    assert_eq!(field.as_deref(), Some("hook_event_name"));
}

#[test]
fn non_object_payload_is_malformed() {
    let (reason, field) = rejected(map_receipt(&envelope(json!("not-an-object"))));
    assert_eq!(reason, RejectedReason::MalformedField);
    assert_eq!(field.as_deref(), Some("payload"));
}

#[test]
fn blank_config_identities_are_rejected() {
    let mut with_blank_source = envelope(json!({"session_id": "s"}));
    with_blank_source.config.source = "  ".to_owned();
    let (reason, field) = rejected(map_receipt(&with_blank_source));
    assert_eq!(reason, RejectedReason::MissingRequiredField);
    assert_eq!(field.as_deref(), Some("source"));

    let mut with_blank_installation = envelope(json!({"session_id": "s"}));
    with_blank_installation.config.installation_id = String::new();
    let (reason, field) = rejected(map_receipt(&with_blank_installation));
    assert_eq!(reason, RejectedReason::MissingRequiredField);
    assert_eq!(field.as_deref(), Some("installation_id"));

    let mut with_blank_occurrence = envelope(json!({"session_id": "s"}));
    with_blank_occurrence.receipt.occurrence_id = " ".to_owned();
    let (reason, field) = rejected(map_receipt(&with_blank_occurrence));
    assert_eq!(reason, RejectedReason::MissingRequiredField);
    assert_eq!(field.as_deref(), Some("occurrence_id"));

    let mut with_blank_actor = envelope(json!({
        "session_id": "s",
        "hook_event_name": "Stop"
    }));
    with_blank_actor.config.actor_id = Some(String::new());
    let (reason, field) = rejected(map_receipt(&with_blank_actor));
    assert_eq!(reason, RejectedReason::MissingRequiredField);
    assert_eq!(field.as_deref(), Some("actor_id"));
}

#[test]
fn identical_text_distinct_occurrences_stay_distinct() {
    let payload = json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": "same synthetic body"
    });
    let first = with_receipt(envelope(payload.clone()), "fixture-occurrence-009");
    let second = with_receipt(envelope(payload), "fixture-occurrence-010");
    let (_, _, first_message) = normalized(map_receipt(&first));
    let (_, _, second_message) = normalized(map_receipt(&second));
    assert_eq!(first_message.body, "same synthetic body");
    assert_eq!(second_message.body, "same synthetic body");
    assert_ne!(first_message.id, second_message.id);
    assert_eq!(first_message.thread_id, second_message.thread_id);
}

#[test]
fn retry_reuses_the_fixed_identity() {
    let envelope = envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": "Synthetic retry-safe turn text."
    }));
    let first = normalized(map_receipt(&envelope));
    let second = normalized(map_receipt(&envelope));
    assert_eq!(first.1.id, second.1.id);
    assert_eq!(first.2.id, second.2.id);
    assert_eq!(first.2, second.2);
}

#[test]
fn two_installations_share_a_session_without_collision() {
    let payload = json!({
        "session_id": "fixture-shared-session",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": "Synthetic text."
    });
    let mut alpha = envelope(payload.clone());
    alpha.receipt = receipt("fixture-occurrence-011");
    alpha.config.actor_id = Some("fixture-actor-alpha".to_owned());
    let mut beta = envelope(payload);
    beta.receipt = receipt("fixture-occurrence-012");
    beta.config.installation_id = "fixture-installation-beta".to_owned();
    beta.config.actor_id = Some("fixture-actor-beta".to_owned());

    let (_, alpha_thread, alpha_message) = normalized(map_receipt(&alpha));
    let (_, beta_thread, beta_message) = normalized(map_receipt(&beta));
    assert_ne!(alpha_thread.id, beta_thread.id);
    assert_ne!(alpha_message.id, beta_message.id);
}

#[test]
fn occurrence_id_repeats_across_sessions_without_collision() {
    let payload = json!({
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": "Synthetic text."
    });
    let mut first = envelope(payload.clone());
    first.receipt = receipt("fixture-repeated-occurrence");
    first.payload["session_id"] = json!("fixture-session-a");
    let mut second = envelope(payload);
    second.receipt = receipt("fixture-repeated-occurrence");
    second.payload["session_id"] = json!("fixture-session-b");

    let (_, first_thread, first_message) = normalized(map_receipt(&first));
    let (_, second_thread, second_message) = normalized(map_receipt(&second));
    assert_ne!(first_thread.id, second_thread.id);
    assert_ne!(first_message.id, second_message.id);
}

#[test]
fn direction_is_inbound_unless_the_explicit_owner_fact_is_set() {
    let payload = json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": "Synthetic assistant-authored text."
    });
    let inbound = envelope(payload.clone());
    let (_, _, inbound_message) = normalized(map_receipt(&inbound));
    assert!(!inbound_message.is_outbound);
    assert_eq!(
        metadata_string(&inbound_message.metadata, "direction"),
        Some("inbound")
    );

    let mut outbound = envelope(payload);
    outbound.config.owner_originated = true;
    outbound.config.owner_origination_evidence =
        Some("fixture source-authoritative mirror fact".to_owned());
    let (_, _, outbound_message) = normalized(map_receipt(&outbound));
    assert!(outbound_message.is_outbound);
    assert_eq!(
        metadata_string(&outbound_message.metadata, "direction"),
        Some("owner_originated")
    );
}

#[test]
fn content_opt_out_keeps_an_empty_body() {
    let mut envelope = envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Notification",
        "notification_type": "permission_prompt",
        "message": "Synthetic text that must not populate the body."
    }));
    envelope.config.content_opt_in = false;
    let (_, _, message) = normalized(map_receipt(&envelope));
    assert_eq!(message.body, "");
    assert_eq!(
        message
            .metadata
            .get("content_opt_in")
            .and_then(Value::as_bool),
        Some(false)
    );
    assert_eq!(
        metadata_string(&message.metadata, "event_kind"),
        Some("attention_required")
    );
}

#[test]
fn missing_or_blank_eligible_text_is_not_a_rejection() {
    let missing = envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": false
    }));
    let (_, _, message) = normalized(map_receipt(&missing));
    assert_eq!(message.body, "");

    let blank = envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": ""
    }));
    let (_, _, message) = normalized(map_receipt(&blank));
    assert_eq!(message.body, "");
}

#[test]
fn whitespace_only_eligible_text_normalizes_to_an_empty_body() {
    let stop = envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": "   "
    }));
    let (_, _, message) = normalized(map_receipt(&stop));
    assert_eq!(message.body, "");

    let notification = envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Notification",
        "notification_type": "permission_prompt",
        "message": " \n\t "
    }));
    let (_, _, message) = normalized(map_receipt(&notification));
    assert_eq!(message.body, "");

    let padded = envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": "  Synthetic padded text.  "
    }));
    let (_, _, message) = normalized(map_receipt(&padded));
    assert_eq!(message.body, "  Synthetic padded text.  ");
}

#[test]
fn unicode_quoted_multiline_text_is_preserved_exactly() {
    let text = "Synthetic line one: \"quoted\" and 'single'.\nLine two: héllo, 世界, 🚀.\nLine three: exact spacing — kept.";
    let envelope = envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": text
    }));
    let (_, _, message) = normalized(map_receipt(&envelope));
    assert_eq!(message.body, text);
}

#[test]
fn redacted_fields_never_appear_in_output() {
    let envelope = envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": "Synthetic safe body.",
        "transcript_path": "/synthetic/transcripts/SECRET-TRANSCRIPT.jsonl",
        "cwd": "/synthetic/projects/SECRET-CWD",
        "permission_mode": "SECRET-PERMISSION-MODE",
        "tool_payload": {"secret": "SECRET-TOOL-PAYLOAD"}
    }));
    let (contact, thread, message) = normalized(map_receipt(&envelope));
    let serialized = serde_json::to_string(&json!({
        "contact": contact,
        "thread": thread,
        "message": message
    }))
    .unwrap();
    for sentinel in [
        "SECRET-TRANSCRIPT",
        "SECRET-CWD",
        "SECRET-PERMISSION-MODE",
        "SECRET-TOOL-PAYLOAD",
        "transcript_path",
        "permission_mode",
        "tool_payload",
    ] {
        assert!(
            !serialized.contains(sentinel),
            "output leaked redacted marker or field: {sentinel}"
        );
    }
}

#[test]
fn optional_metadata_is_omitted_when_absent_or_blank() {
    let blank = envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "prompt_id": "  ",
        "last_assistant_message": "Synthetic body."
    }));
    let (_, _, message) = normalized(map_receipt(&blank));
    assert!(message.metadata.get("prompt_id").is_none());
    assert!(message.metadata.get("turn_id").is_none());
    assert!(message.metadata.get("project_label").is_none());

    let supplied = envelope(json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "prompt_id": "fixture-prompt-9",
        "turn_id": "fixture-turn-9",
        "last_assistant_message": "Synthetic body."
    }));
    let (_, _, message) = normalized(map_receipt(&supplied));
    assert_eq!(
        metadata_string(&message.metadata, "prompt_id"),
        Some("fixture-prompt-9")
    );
    assert_eq!(
        metadata_string(&message.metadata, "turn_id"),
        Some("fixture-turn-9")
    );
}

#[test]
fn reason_codes_are_the_frozen_v1_taxonomy() {
    assert_eq!(IgnoredReason::StopHookActive.code(), "stop_hook_active");
    assert_eq!(
        IgnoredReason::NotificationTypeNotAttention.code(),
        "notification_type_not_attention"
    );
    assert_eq!(
        RejectedReason::MissingRequiredField.code(),
        "missing_required_field"
    );
    assert_eq!(RejectedReason::MalformedField.code(), "malformed_field");
    assert_eq!(RejectedReason::MalformedJson.code(), "malformed_json");
    assert_eq!(
        UnsupportedReason::UnsupportedHookEvent.code(),
        "unsupported_hook_event"
    );
    assert_eq!(
        UnsupportedReason::StopFailureUnverified.code(),
        "stop_failure_unverified"
    );
}
