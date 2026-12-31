//! Executable T4 contract tests for the claude-hooks v1 mapper.
//!
//! This target turns the versioned synthetic fixtures merged by COD-495 into
//! executable tests. It reads only the repository fixture file; every payload
//! is synthetic, and no transcript, tool payload, prompt, credential, or real
//! working directory is read.
//!
//! Completeness is part of the contract: the exact case-name set and semantic
//! matrix are asserted, so a removed, renamed, added, or unhandled fixture case
//! fails this target instead of being silently skipped.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use iris_core::INGESTED_INBOX_V1_NAMESPACE;
use iris_providers::claude_hooks::{
    HookMappingResult, HookProjection, HookReceipt, HookReceiptEnvelope, HookSourceConfig,
    RejectedReason, map_receipt,
};
use serde_json::{Value, json};
use uuid::Uuid;

const DOMAIN: &str = "iris.ingested-inbox/v1";
const CONTRACT: &str = "claude-hooks/v1";
const SCHEMA_VERSION: u64 = 1;

const EXPECTED_MATRIX: [&str; 14] = [
    "stop_turn_ended",
    "notification_attention",
    "stop_hook_active_repeat",
    "stop_failure_disabled",
    "duplicate_occurrence_retry",
    "identical_text_distinct_occurrences",
    "two_installations_share_session",
    "occurrence_id_repeats_across_sessions",
    "unsupported_or_missing_metadata",
    "unknown_or_malformed_input",
    "missing_or_empty_optional_fields",
    "unicode_quoted_multiline_text",
    "content_consent",
    "mirrored_outbound_event",
];

const EXPECTED_CASES: [&str; 21] = [
    "stop-turn-ended-basic",
    "stop-turn-ended-anonymous-no-optional",
    "stop-turn-ended-missing-eligible-text",
    "notification-attention-permission-prompt",
    "notification-not-attention-auth-success",
    "stop-hook-active-continuation",
    "stop-failure-unverified",
    "subagent-stop-unsupported",
    "duplicate-occurrence-retry",
    "identical-text-distinct-occurrences",
    "installation-alpha-shares-session",
    "installation-beta-shares-session",
    "occurrence-repeat-session-a",
    "occurrence-repeat-session-b",
    "unicode-quoted-multiline",
    "content-opt-out-empty-body",
    "owner-originated-mirror",
    "missing-session-id",
    "malformed-json-input",
    "malformed-session-id-type",
    "unknown-hook-event",
];

/// Identities produced by one normalized case, for cross-case collision checks.
#[derive(Debug, Default)]
struct CaseIds {
    messages: Vec<Uuid>,
    threads: Vec<Uuid>,
    contacts: Vec<Uuid>,
}

/// A fixture-declared identity resolved independently under the public
/// COD-491 namespace and the canonical length-prefixed tuple encoding.
struct ExpectedIdentity {
    id: Uuid,
    source_id: String,
}

#[test]
fn claude_hooks_v1_contract_fixtures_run_as_executable_tests() {
    let fixture = load_fixtures();
    assert_eq!(
        fixture.get("contract").and_then(Value::as_str),
        Some(CONTRACT),
        "fixture contract field"
    );
    assert_eq!(
        fixture.get("schema_version").and_then(Value::as_u64),
        Some(SCHEMA_VERSION),
        "fixture schema_version field"
    );

    let matrix = object(fixture.get("matrix").expect("fixture.matrix"), "matrix");
    let matrix_keys: BTreeSet<&str> = matrix.keys().map(String::as_str).collect();
    let expected_matrix: BTreeSet<&str> = EXPECTED_MATRIX.into_iter().collect();
    assert_eq!(
        matrix_keys, expected_matrix,
        "fixture semantic matrix changed"
    );
    for (tag, description) in matrix {
        assert!(
            description
                .as_str()
                .is_some_and(|text| !text.trim().is_empty()),
            "matrix tag {tag} must carry a description"
        );
    }

    let cases = fixture
        .get("cases")
        .and_then(Value::as_array)
        .expect("fixture.cases must be an array");
    let names: Vec<&str> = cases.iter().map(|case| string(case, "name")).collect();
    assert_eq!(
        names,
        EXPECTED_CASES.to_vec(),
        "fixture case set changed: every contract case needs its executable assertion"
    );

    let mut referenced_matrix = BTreeSet::new();
    let mut seen: BTreeMap<String, CaseIds> = BTreeMap::new();
    let mut processed = BTreeSet::new();
    for case in cases {
        let name = string(case, "name");
        assert!(
            processed.insert(name.to_owned()),
            "fixture case {name} appears more than once"
        );
        assert!(
            !case
                .get("matrix")
                .and_then(Value::as_array)
                .is_none_or(Vec::is_empty),
            "fixture case {name} must reference at least one matrix tag"
        );
        for tag in case
            .get("matrix")
            .and_then(Value::as_array)
            .expect("case.matrix")
        {
            let tag = tag.as_str().expect("matrix tag must be a string");
            assert!(
                matrix_keys.contains(tag),
                "fixture case {name} references unknown matrix tag {tag}"
            );
            referenced_matrix.insert(tag.to_owned());
        }
        assert_unverified_provenance(case);
        run_case(case, &mut seen);
    }

    assert_eq!(processed.len(), EXPECTED_CASES.len());
    assert_eq!(
        referenced_matrix,
        expected_matrix
            .iter()
            .map(|tag| (*tag).to_owned())
            .collect(),
        "every fixture matrix tag must be exercised by at least one case"
    );
}

fn load_fixtures() -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/claude_hooks/v1/fixtures.json");
    let raw = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()));
    serde_json::from_str(&raw)
        .unwrap_or_else(|error| panic!("{} is not valid JSON: {error}", path.display()))
}

fn assert_unverified_provenance(case: &Value) {
    let name = string(case, "name");
    let provenance = object(
        case.get("provenance").expect("case.provenance"),
        "case.provenance",
    );
    assert_eq!(
        provenance.get("observed_version"),
        Some(&Value::Null),
        "{name}: Phase 1 must not claim an observed installed version"
    );
    assert_eq!(
        provenance.get("evidence_status").and_then(Value::as_str),
        Some("unverified"),
        "{name}: every hook claim stays unverified in this contract test"
    );
}

fn run_case(case: &Value, seen: &mut BTreeMap<String, CaseIds>) {
    let name = string(case, "name");
    let input = case.get("input").expect("case.input");
    let expected = case.get("expected").expect("case.expected");
    let outcome = string(expected, "outcome");
    let allowed = expected_fields(outcome);
    for key in object(expected, "expected").keys() {
        assert!(
            allowed.contains(&key.as_str()),
            "{name}: expected field {key} has no executable assertion"
        );
    }

    let config = config_from(input);
    if let Some(raw) = input.get("input_raw").and_then(Value::as_str) {
        assert_bridge_stage_rejection(name, expected, raw);
        return;
    }

    let envelopes = envelopes_from(input, &config);
    let results: Vec<HookMappingResult> = envelopes.iter().map(map_receipt).collect();
    match outcome {
        "normalized" => assert_normalized(name, expected, &config, &envelopes, &results, seen),
        "ignored" => assert_ignored(name, expected, &results),
        "rejected" => assert_rejected(name, expected, &results),
        "unsupported" => assert_unsupported(name, expected, &results),
        other => panic!("{name}: unknown expected outcome {other}"),
    }
}

fn expected_fields(outcome: &str) -> &'static [&'static str] {
    match outcome {
        "normalized" => &[
            "outcome",
            "event_kind",
            "hook_kind",
            "identity",
            "message",
            "messages",
            "thread",
            "metadata",
            "ignored_fields",
            "optional_metadata_absent",
            "missing_text_rule",
            "replay_behavior",
            "distinctness",
            "distinct_from",
            "preservation",
            "selectable_by_rite",
            "direction_authority",
            "semantics",
        ],
        "ignored" => &["outcome", "reason_code", "message", "identity"],
        "rejected" => &[
            "outcome",
            "reason_code",
            "field",
            "stage",
            "message",
            "identity",
        ],
        "unsupported" => &[
            "outcome",
            "reason_code",
            "hook_kind",
            "message",
            "identity",
            "never_becomes",
        ],
        other => panic!("unknown expected outcome {other}"),
    }
}

fn config_from(input: &Value) -> HookSourceConfig {
    let config = input.get("config").expect("input.config");
    HookSourceConfig {
        source: string(config, "source").to_owned(),
        installation_id: string(config, "installation_id").to_owned(),
        actor_id: optional_string(config, "actor_id"),
        content_opt_in: required_bool(config, "content_opt_in"),
        project_label: optional_string(config, "project_label"),
        owner_originated: required_bool(config, "owner_originated"),
        owner_origination_evidence: optional_string(config, "owner_origination_evidence"),
    }
}

fn envelopes_from(input: &Value, config: &HookSourceConfig) -> Vec<HookReceiptEnvelope> {
    let payload = input.get("payload").expect("input.payload").clone();
    let receipts = input.get("receipts").and_then(Value::as_array).map_or_else(
        || {
            vec![receipt_from(
                input
                    .get("receipt")
                    .expect("input.receipt or input.receipts"),
            )]
        },
        |list| list.iter().map(receipt_from).collect::<Vec<_>>(),
    );
    receipts
        .into_iter()
        .map(|receipt| HookReceiptEnvelope {
            config: config.clone(),
            receipt,
            payload: payload.clone(),
        })
        .collect()
}

fn receipt_from(value: &Value) -> HookReceipt {
    HookReceipt {
        occurrence_id: string(value, "occurrence_id").to_owned(),
        received_at: DateTime::parse_from_rfc3339(string(value, "received_at"))
            .expect("receipt.received_at must be RFC 3339")
            .with_timezone(&Utc),
    }
}

fn assert_bridge_stage_rejection(name: &str, expected: &Value, raw: &str) {
    assert_eq!(string(expected, "outcome"), "rejected", "{name}: outcome");
    assert_eq!(
        string(expected, "reason_code"),
        RejectedReason::MalformedJson.code(),
        "{name}: malformed JSON is the bridge-stage rejection code"
    );
    assert_eq!(
        string(expected, "stage"),
        "bridge-receipt",
        "{name}: malformed JSON is rejected before the pure mapper"
    );
    assert!(
        serde_json::from_str::<Value>(raw).is_err(),
        "{name}: the fixture raw input must not be parseable JSON"
    );
    assert!(expected.get("message").is_some_and(Value::is_null));
    assert!(expected.get("identity").is_some_and(Value::is_null));
}

fn assert_ignored(name: &str, expected: &Value, results: &[HookMappingResult]) {
    assert_eq!(
        results.len(),
        1,
        "{name}: ignored outcome is single-receipt"
    );
    match &results[0] {
        HookMappingResult::Ignored { reason } => assert_eq!(
            reason.code(),
            string(expected, "reason_code"),
            "{name}: ignored reason"
        ),
        other => panic!("{name}: expected ignored, got {other:?}"),
    }
    assert!(expected.get("message").is_some_and(Value::is_null));
    assert!(expected.get("identity").is_some_and(Value::is_null));
}

fn assert_rejected(name: &str, expected: &Value, results: &[HookMappingResult]) {
    assert_eq!(
        results.len(),
        1,
        "{name}: rejected outcome is single-receipt"
    );
    match &results[0] {
        HookMappingResult::Rejected { reason, field } => {
            assert_eq!(
                reason.code(),
                string(expected, "reason_code"),
                "{name}: rejected reason"
            );
            if let Some(expected_field) = expected.get("field").and_then(Value::as_str) {
                assert_eq!(
                    field.as_deref(),
                    Some(expected_field),
                    "{name}: rejected field"
                );
            }
        }
        other => panic!("{name}: expected rejected, got {other:?}"),
    }
    assert!(expected.get("message").is_some_and(Value::is_null));
    assert!(expected.get("identity").is_some_and(Value::is_null));
}

fn assert_unsupported(name: &str, expected: &Value, results: &[HookMappingResult]) {
    assert_eq!(
        results.len(),
        1,
        "{name}: unsupported outcome is single-receipt"
    );
    let (reason_code, hook_kind) = match &results[0] {
        HookMappingResult::Unsupported { reason, hook_kind } => (reason.code(), hook_kind.clone()),
        other => panic!("{name}: expected unsupported, got {other:?}"),
    };
    assert_eq!(
        reason_code,
        string(expected, "reason_code"),
        "{name}: unsupported reason"
    );
    match expected.get("hook_kind") {
        Some(Value::Null) => assert!(hook_kind.is_none(), "{name}: raw event name must not leak"),
        Some(Value::String(kind)) => {
            assert_eq!(
                hook_kind.as_deref(),
                Some(kind.as_str()),
                "{name}: hook_kind"
            );
        }
        other => panic!(
            "{name}: unsupported hook_kind expectation must be a string or null, got {other:?}"
        ),
    }
    if let Some(never) = expected.get("never_becomes").and_then(Value::as_str) {
        assert_ne!(
            hook_kind.as_deref(),
            Some(never),
            "{name}: fabricated outcome"
        );
    }
    assert!(expected.get("message").is_some_and(Value::is_null));
    assert!(expected.get("identity").is_some_and(Value::is_null));
}

#[allow(clippy::too_many_lines)]
fn assert_normalized(
    name: &str,
    expected: &Value,
    config: &HookSourceConfig,
    envelopes: &[HookReceiptEnvelope],
    results: &[HookMappingResult],
    seen: &mut BTreeMap<String, CaseIds>,
) {
    if expected
        .get("identity")
        .and_then(|identity| identity.get("messages"))
        .is_some()
    {
        assert_multi_message_case(name, expected, config, envelopes, results, seen);
        return;
    }
    assert_eq!(
        results.len(),
        1,
        "{name}: normalized outcome is single-receipt"
    );
    let HookMappingResult::Normalized(projection) = &results[0] else {
        panic!("{name}: expected normalized, got {:?}", results[0]);
    };
    let HookProjection {
        contact,
        thread,
        message,
    } = projection.as_ref();
    let envelope = &envelopes[0];
    let payload = object(&envelope.payload, "payload");
    let session_id = payload.get("session_id").and_then(Value::as_str);
    let occurrence_id = envelope.receipt.occurrence_id.clone();

    let event_kind = string(expected, "event_kind");
    assert_eq!(
        message.metadata.get("event_kind"),
        Some(&json!(event_kind)),
        "{name}: event_kind metadata"
    );
    assert_eq!(
        message.metadata.get("hook_kind"),
        Some(&json!(event_kind)),
        "{name}: hook_kind metadata"
    );
    assert_eq!(
        string(expected, "hook_kind"),
        event_kind,
        "{name}: declared hook kind equals the normalized kind"
    );

    let identity = object(
        expected.get("identity").expect("normalized identity"),
        "identity",
    );
    for key in identity.keys() {
        assert!(
            [
                "contact",
                "anonymous_sender",
                "thread",
                "message",
                "messages"
            ]
            .contains(&key.as_str()),
            "{name}: identity field {key} has no executable assertion"
        );
    }
    let mut ids = CaseIds::default();
    if let Some(contact_expect) = identity.get("contact") {
        if contact_expect.is_null() {
            assert!(contact.is_none(), "{name}: expected no upsertable contact");
        } else {
            assert_eq!(string(contact_expect, "kind"), "contact");
            let expected_contact = resolve_identity(
                contact_expect,
                "contact",
                config,
                session_id,
                Some(&occurrence_id),
            );
            let contact = contact
                .as_ref()
                .unwrap_or_else(|| panic!("{name}: expected a projected contact"));
            assert_eq!(contact.id, expected_contact.id, "{name}: contact id");
            assert_eq!(
                contact.source_id, expected_contact.source_id,
                "{name}: contact source_id"
            );
            assert_eq!(contact.source, config.source, "{name}: contact source");
            assert_eq!(
                contact.provider_instance.as_deref(),
                Some(expected_provider_instance(config).as_str()),
                "{name}: contact provider_instance"
            );
            ids.contacts.push(contact.id);
            assert_eq!(
                message.sender.id, contact.id,
                "{name}: projection sender is the contact"
            );
        }
    }
    if let Some(anonymous_expect) = identity.get("anonymous_sender") {
        assert!(
            contact.is_none(),
            "{name}: anonymous sender is not an upsertable contact"
        );
        assert_eq!(string(anonymous_expect, "kind"), "contact");
        let expected_sender = resolve_identity(
            anonymous_expect,
            "anonymous-sender",
            config,
            session_id,
            Some(&occurrence_id),
        );
        assert_eq!(
            message.sender.id, expected_sender.id,
            "{name}: anonymous sender id"
        );
        assert_eq!(
            message.sender.source_id, expected_sender.source_id,
            "{name}: anonymous sender source_id"
        );
        assert_eq!(
            message.sender.metadata.get("anonymous_sender"),
            Some(&json!(true)),
            "{name}: anonymous sender marker"
        );
    }
    if let Some(thread_expect) = identity.get("thread") {
        assert_eq!(string(thread_expect, "kind"), "thread");
        let expected_thread = resolve_identity(
            thread_expect,
            "thread",
            config,
            session_id,
            Some(&occurrence_id),
        );
        assert_eq!(thread.id, expected_thread.id, "{name}: thread id");
        assert_eq!(
            thread.source_id, expected_thread.source_id,
            "{name}: thread source_id"
        );
        assert_eq!(
            message.thread_id, thread.id,
            "{name}: message derives its thread relation"
        );
        ids.threads.push(thread.id);
    }
    if let Some(message_expect) = identity.get("message") {
        assert_eq!(string(message_expect, "kind"), "message");
        let expected_message = resolve_identity(
            message_expect,
            "message",
            config,
            session_id,
            Some(&occurrence_id),
        );
        assert_eq!(message.id, expected_message.id, "{name}: message id");
        assert_eq!(
            message.source_id, expected_message.source_id,
            "{name}: message source_id"
        );
        ids.messages.push(message.id);
    }

    assert_message_expectations(name, expected, envelope, message);
    assert_thread_expectations(name, expected, envelope, thread, message);
    assert_metadata_expectations(name, expected, message);

    if expected.get("replay_behavior").is_some() {
        assert_eq!(
            map_receipt(envelope),
            results[0],
            "{name}: a retry with the same occurrence identity must reuse the same projection"
        );
    }
    if let Some(reference) = expected.get("distinct_from").and_then(Value::as_str) {
        let referenced_case = reference
            .split(';')
            .next()
            .expect("distinct_from reference")
            .trim();
        assert_distinct_from(name, referenced_case, &ids, seen);
    }
    if matches!(expected.get("selectable_by_rite"), Some(Value::Bool(false))) {
        assert!(
            message.body.is_empty(),
            "{name}: no body means nothing Rite can select"
        );
    }
    if let Some(direction_authority) = expected.get("direction_authority").and_then(Value::as_str) {
        assert_ne!(direction_authority.trim(), "");
        assert!(
            message.is_outbound,
            "{name}: owner-originated occurrence is outbound"
        );
        assert_eq!(
            message.metadata.get("direction"),
            Some(&json!("owner_originated")),
            "{name}: explicit owner-originated direction metadata"
        );
    }
    if expected.get("preservation").is_some() {
        let source_text = payload
            .get("last_assistant_message")
            .and_then(Value::as_str)
            .expect("preservation case carries last_assistant_message");
        assert_eq!(message.body, source_text, "{name}: body preserved exactly");
    }
    if let Some(ignored_fields) = expected.get("ignored_fields").and_then(Value::as_array) {
        assert_ignored_fields(
            name,
            ignored_fields,
            &envelope.payload,
            contact.as_ref(),
            thread,
            message,
        );
    }
    if expected.get("missing_text_rule").is_some() {
        assert_eq!(
            message.body, "",
            "{name}: missing eligible text normalizes to an empty body"
        );
    }
    if let Some(input_session) = payload.get("session_id").and_then(Value::as_str) {
        assert_eq!(
            message.metadata.get("session_id"),
            Some(&json!(input_session))
        );
    }
    seen.insert(name.to_owned(), ids);
}

#[allow(clippy::too_many_lines)]
fn assert_multi_message_case(
    name: &str,
    expected: &Value,
    config: &HookSourceConfig,
    envelopes: &[HookReceiptEnvelope],
    results: &[HookMappingResult],
    seen: &mut BTreeMap<String, CaseIds>,
) {
    let identity = object(expected.get("identity").expect("identity"), "identity");
    let descriptors = identity
        .get("messages")
        .and_then(Value::as_array)
        .expect("identity.messages array");
    let message_expectations = expected
        .get("messages")
        .and_then(Value::as_array)
        .expect("expected.messages array");
    assert_eq!(
        results.len(),
        envelopes.len(),
        "{name}: one result per receipt"
    );
    assert_eq!(results.len(), 2, "{name}: fixture declares two occurrences");
    assert_eq!(
        descriptors.len(),
        results.len(),
        "{name}: one identity per occurrence"
    );
    assert_eq!(
        message_expectations.len(),
        results.len(),
        "{name}: one message expectation per occurrence"
    );
    let event_kind = string(expected, "event_kind");
    let shared_session = envelopes[0]
        .payload
        .get("session_id")
        .and_then(Value::as_str)
        .expect("multi-case payload session_id");
    let expected_contact = identity.get("contact").map(|contact_expect| {
        assert_eq!(string(contact_expect, "kind"), "contact");
        resolve_identity(
            contact_expect,
            "contact",
            config,
            Some(shared_session),
            Some(&envelopes[0].receipt.occurrence_id),
        )
    });
    let expected_thread = identity.get("thread").map(|thread_expect| {
        assert_eq!(string(thread_expect, "kind"), "thread");
        resolve_identity(
            thread_expect,
            "thread",
            config,
            Some(shared_session),
            Some(&envelopes[0].receipt.occurrence_id),
        )
    });
    let mut ids = CaseIds::default();
    let mut bodies = Vec::new();
    for (index, result) in results.iter().enumerate() {
        let HookMappingResult::Normalized(projection) = result else {
            panic!("{name}: occurrence {index} must normalize, got {result:?}");
        };
        let HookProjection {
            contact,
            thread,
            message,
        } = projection.as_ref();
        let envelope = &envelopes[index];
        assert_eq!(
            message.metadata.get("event_kind"),
            Some(&json!(event_kind)),
            "{name}: occurrence {index} event_kind"
        );
        assert_eq!(
            message.metadata.get("hook_kind"),
            Some(&json!(event_kind)),
            "{name}: occurrence {index} hook_kind"
        );
        if let Some(expected_contact) = &expected_contact {
            let contact = contact.as_ref().unwrap_or_else(|| {
                panic!("{name}: occurrence {index} must project the declared contact")
            });
            assert_eq!(
                contact.id, expected_contact.id,
                "{name}: occurrence {index} contact id"
            );
            assert_eq!(
                contact.source_id, expected_contact.source_id,
                "{name}: occurrence {index} contact source_id"
            );
            assert_eq!(
                message.sender.id, contact.id,
                "{name}: sender is the declared contact"
            );
        }
        if let Some(expected_thread) = &expected_thread {
            assert_eq!(
                thread.id, expected_thread.id,
                "{name}: occurrence {index} thread id"
            );
            assert_eq!(
                thread.source_id, expected_thread.source_id,
                "{name}: occurrence {index} thread source_id"
            );
            assert_eq!(
                message.thread_id, thread.id,
                "{name}: message derives its thread relation"
            );
            assert_eq!(
                thread.participants.len(),
                1,
                "{name}: one projected participant"
            );
            assert_eq!(
                thread.participants[0].id, message.sender.id,
                "{name}: sender participant"
            );
        }
        let expected_message = resolve_identity(
            &descriptors[index],
            "message",
            config,
            Some(
                envelope
                    .payload
                    .get("session_id")
                    .and_then(Value::as_str)
                    .expect("multi-case payload session_id"),
            ),
            Some(&envelope.receipt.occurrence_id),
        );
        assert_eq!(
            message.id, expected_message.id,
            "{name}: occurrence {index} message id"
        );
        assert_eq!(
            message.source_id, expected_message.source_id,
            "{name}: occurrence {index} message source_id"
        );
        let expectation = &message_expectations[index];
        assert_eq!(
            string(expectation, "receipt_occurrence_id"),
            envelope.receipt.occurrence_id
        );
        assert_message_expectations(name, expectation, envelope, message);
        assert_metadata_expectations(name, expectation, message);
        if let Some(contact) = contact {
            ids.contacts.push(contact.id);
        }
        ids.threads.push(thread.id);
        ids.messages.push(message.id);
        bodies.push(message.body.clone());
    }
    assert_ne!(
        ids.messages[0], ids.messages[1],
        "{name}: identical text never merges identities"
    );
    assert_eq!(bodies[0], bodies[1], "{name}: fixture text is identical");
    assert_eq!(
        ids.threads[0], ids.threads[1],
        "{name}: same session shares one thread"
    );
    if let Some(distinctness) = expected.get("distinctness").and_then(Value::as_str) {
        assert_ne!(distinctness.trim(), "");
    }
    seen.insert(name.to_owned(), ids);
}

fn assert_message_expectations(
    name: &str,
    expected: &Value,
    envelope: &HookReceiptEnvelope,
    message: &iris_core::Message,
) {
    let Some(message_expect) = expected.get("message") else {
        panic!("{name}: normalized expectation must declare a message block");
    };
    for key in object(message_expect, "message").keys() {
        assert!(
            [
                "source",
                "provider_instance_derivation",
                "source_id_derivation",
                "kind",
                "body",
                "timestamp",
                "is_outbound",
                "attachments",
            ]
            .contains(&key.as_str()),
            "{name}: message field {key} has no executable assertion"
        );
    }
    assert_eq!(
        serde_json::to_value(&message.kind).expect("message kind serializes"),
        json!(string(message_expect, "kind")),
        "{name}: message kind"
    );
    assert_eq!(
        message.body,
        string(message_expect, "body"),
        "{name}: message body"
    );
    assert_eq!(
        message.is_outbound,
        required_bool(message_expect, "is_outbound"),
        "{name}: message is_outbound"
    );
    assert_eq!(
        message.attachments.len(),
        message_expect
            .get("attachments")
            .and_then(Value::as_array)
            .map_or(0, Vec::len),
        "{name}: attachments"
    );
    if let Some(source) = message_expect.get("source").and_then(Value::as_str) {
        assert_eq!(message.source, source, "{name}: message source");
    }
    if message_expect.get("timestamp").is_some() {
        assert_eq!(
            message.timestamp, envelope.receipt.received_at,
            "{name}: timestamp is the fixed receipt time"
        );
    }
    if message_expect.get("provider_instance_derivation").is_some() {
        assert_eq!(
            message.sender.provider_instance.as_deref(),
            Some(expected_provider_instance(&envelope.config).as_str()),
            "{name}: provider_instance derivation on the projected sender"
        );
    }
    if message_expect.get("source_id_derivation").is_some() {
        assert!(
            !message.source_id.is_empty(),
            "{name}: message source_id is derived, not empty"
        );
        assert!(
            message.source_id.starts_with("ingest/v1/message/"),
            "{name}: message source_id uses the opaque v1 record encoding"
        );
    }
}

fn assert_thread_expectations(
    name: &str,
    expected: &Value,
    envelope: &HookReceiptEnvelope,
    thread: &iris_core::Thread,
    message: &iris_core::Message,
) {
    let Some(thread_expect) = expected.get("thread") else {
        return;
    };
    for key in object(thread_expect, "thread").keys() {
        assert!(
            ["title", "last_message_at", "unread_count", "participants"].contains(&key.as_str()),
            "{name}: thread field {key} has no executable assertion"
        );
    }
    if let Some(title) = thread_expect.get("title").and_then(Value::as_str) {
        assert_eq!(thread.title.as_deref(), Some(title), "{name}: thread title");
    }
    if thread_expect.get("last_message_at").is_some() {
        assert_eq!(
            thread.last_message_at, envelope.receipt.received_at,
            "{name}: thread last_message_at"
        );
    }
    if thread_expect
        .get("unread_count")
        .is_some_and(Value::is_null)
    {
        assert!(
            thread.unread_count.is_none(),
            "{name}: unread_count is null"
        );
    }
    if thread_expect.get("participants").is_some() {
        assert_eq!(
            thread.participants.len(),
            1,
            "{name}: one projected participant"
        );
        assert_eq!(
            thread.participants[0].id, message.sender.id,
            "{name}: the sender is the thread participant"
        );
    }
}

fn assert_metadata_expectations(name: &str, expected: &Value, message: &iris_core::Message) {
    if let Some(metadata) = expected.get("metadata") {
        for (key, value) in object(metadata, "metadata") {
            assert_eq!(
                message.metadata.get(key),
                Some(value),
                "{name}: metadata {key}"
            );
        }
    }
    if let Some(absent) = expected
        .get("optional_metadata_absent")
        .and_then(Value::as_array)
    {
        for key in absent {
            let key = key.as_str().expect("optional metadata key");
            assert!(
                message.metadata.get(key).is_none(),
                "{name}: optional metadata {key} must be absent"
            );
        }
    }
}

fn assert_ignored_fields(
    name: &str,
    ignored: &[Value],
    payload: &Value,
    contact: Option<&iris_core::Contact>,
    thread: &iris_core::Thread,
    message: &iris_core::Message,
) {
    let serialized = serde_json::to_string(&json!({
        "contact": contact,
        "thread": thread,
        "message": message,
    }))
    .expect("projection serializes");
    let payload = object(payload, "payload");
    for field in ignored {
        let field = field.as_str().expect("ignored field name");
        assert!(
            !serialized.contains(field),
            "{name}: ignored field {field} must not appear in the projection"
        );
        if let Some(value) = payload.get(field).and_then(Value::as_str) {
            assert!(
                !serialized.contains(value),
                "{name}: ignored field {field} content must not appear in the projection"
            );
        }
    }
}

fn assert_distinct_from(
    name: &str,
    reference: &str,
    ids: &CaseIds,
    seen: &BTreeMap<String, CaseIds>,
) {
    let previous = seen
        .get(reference)
        .unwrap_or_else(|| panic!("{name}: distinct_from references unprocessed case {reference}"));
    for message_id in &ids.messages {
        assert!(
            !previous.messages.contains(message_id),
            "{name}: message identity collides with {reference}"
        );
    }
    for thread_id in &ids.threads {
        assert!(
            !previous.threads.contains(thread_id),
            "{name}: thread identity collides with {reference}"
        );
    }
    for contact_id in &ids.contacts {
        assert!(
            !previous.contacts.contains(contact_id),
            "{name}: contact identity collides with {reference}"
        );
    }
}

fn resolve_identity(
    descriptor: &Value,
    hash_kind: &str,
    config: &HookSourceConfig,
    session_id: Option<&str>,
    occurrence_id: Option<&str>,
) -> ExpectedIdentity {
    assert_eq!(
        descriptor.get("domain").and_then(Value::as_str),
        Some(DOMAIN),
        "identity domain"
    );
    let tuple = descriptor
        .get("tuple")
        .and_then(Value::as_array)
        .expect("identity tuple");
    let declared_values = descriptor
        .get("values")
        .and_then(Value::as_array)
        .expect("identity values");
    let declared: Vec<String> = declared_values
        .iter()
        .map(|value| value.as_str().expect("identity value").to_owned())
        .collect();
    assert_eq!(tuple.len(), declared.len(), "identity tuple/value arity");
    let mut values = Vec::new();
    for (index, item) in tuple.iter().enumerate() {
        let item = item.as_str().expect("identity tuple item");
        if let Some(literal) = item.strip_prefix("literal:") {
            assert_eq!(
                declared[index], literal,
                "fixture identity literal must match its declared value"
            );
            continue;
        }
        let value = tuple_value(item, config, session_id, occurrence_id);
        assert_eq!(
            value, declared[index],
            "fixture identity tuple values must match the input"
        );
        values.push(value);
    }
    ExpectedIdentity {
        id: identity_uuid(hash_kind, &values),
        source_id: source_id(hash_kind, &values),
    }
}

fn tuple_value(
    item: &str,
    config: &HookSourceConfig,
    session_id: Option<&str>,
    occurrence_id: Option<&str>,
) -> String {
    match item {
        "source" => config.source.clone(),
        "installation_id" => config.installation_id.clone(),
        "actor_id" => config
            .actor_id
            .clone()
            .unwrap_or_else(|| panic!("identity tuple requires a configured actor_id")),
        "session_id" => session_id
            .unwrap_or_else(|| panic!("identity tuple requires a payload session_id"))
            .to_owned(),
        "occurrence_id" => occurrence_id
            .unwrap_or_else(|| panic!("identity tuple requires a receipt occurrence_id"))
            .to_owned(),
        other => panic!("unknown identity tuple item {other}"),
    }
}

fn identity_uuid(kind: &str, values: &[String]) -> Uuid {
    Uuid::new_v5(
        &INGESTED_INBOX_V1_NAMESPACE,
        &canonical_tuple(&[DOMAIN, kind], values),
    )
}

fn source_id(kind: &str, values: &[String]) -> String {
    format!(
        "ingest/v1/{kind}/{}",
        base64url_no_pad(&canonical_tuple(&[DOMAIN, kind], values))
    )
}

fn expected_provider_instance(config: &HookSourceConfig) -> String {
    format!(
        "ingest/v1/{}",
        base64url_no_pad(&canonical_tuple(
            &[DOMAIN, "provider-instance"],
            &[config.source.clone(), config.installation_id.clone()],
        ))
    )
}

/// Length-prefixed UTF-8 canonical tuple: `<len>:<part>` per component.
fn canonical_tuple(prefix: &[&str], values: &[String]) -> Vec<u8> {
    let mut parts: Vec<&str> = prefix.to_vec();
    parts.extend(values.iter().map(String::as_str));
    let mut output = Vec::new();
    for part in parts {
        output.extend_from_slice(part.len().to_string().as_bytes());
        output.push(b':');
        output.extend_from_slice(part.as_bytes());
    }
    output
}

fn base64url_no_pad(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let first = u32::from(chunk[0]);
        let second = chunk.get(1).copied().map_or(0, u32::from);
        let third = chunk.get(2).copied().map_or(0, u32::from);
        let triple = (first << 16) | (second << 8) | third;
        output.push(base64_char(triple >> 18));
        output.push(base64_char(triple >> 12));
        if chunk.len() > 1 {
            output.push(base64_char(triple >> 6));
        }
        if chunk.len() > 2 {
            output.push(base64_char(triple));
        }
    }
    output
}

fn base64_char(value: u32) -> char {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let index = u8::try_from(value & 0x3f).expect("six-bit index");
    char::from(ALPHABET[usize::from(index)])
}

fn object<'a>(value: &'a Value, context: &str) -> &'a serde_json::Map<String, Value> {
    value
        .as_object()
        .unwrap_or_else(|| panic!("{context} must be a JSON object"))
}

fn string<'a>(value: &'a Value, key: &str) -> &'a str {
    value
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("missing string field {key}"))
}

fn optional_string(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn required_bool(value: &Value, key: &str) -> bool {
    value
        .get(key)
        .and_then(Value::as_bool)
        .unwrap_or_else(|| panic!("missing boolean field {key}"))
}
