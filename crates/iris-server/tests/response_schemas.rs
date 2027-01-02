//! Fixture-provider schema conformance for the declared response models
//! (IRIS-103 Part 2).
//!
//! Every check serializes a value produced by the deterministic fixture
//! provider, the real audit log or the real durable ingest store and validates
//! it against the committed `generated/contract.json` model declaration. The
//! validator is strict: undeclared properties, missing required properties and
//! retyped values all fail, so a changed Rust structure without a matching
//! schema change cannot pass CI.
//!
//! No network, credential or real message is used.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use chrono::{TimeZone, Utc};
use iris_core::{
    AcceptedOutboundIdentity, Attachment, AuditFilter, AuditLog, AuthorityGeneration, ClientId,
    ClockSkew, Contact, ForwardPolling, IngestBatch, IngestMutation, IngestScope,
    IngestScopeRegistration, IngestScopeRegistry, IngestStore, IngestedInboxReader, Message,
    MessageKind, MessageProvider, MintTokenRequest, OutboundAttachment, OutboundCaptureConflict,
    OutboundCaptureFailure, OutboundMessage, PrincipalId, PrincipalRevocation, ProviderDescriptor,
    ReconciliationKey, RetainedOperation, RetainedQuery, RetainedQueryResult, Scope, ScopeSet,
    ScopedTokenAuthority, SourceGrantSet, StoredTokenRecord, ThreadFilter, TokenAuthorityError,
    TokenDigest, TokenGrants, TokenId, TokenState, ingested_contact, ingested_message,
    ingested_thread,
};
use iris_providers::capture::SendCaptureError;
use iris_providers::mock::MockProvider;
use iris_server::{AuthModeSetting, AuthSettings, ScopedAuthSettings, SseSettings};
use iris_storage::{LocalFsIngestStore, LocalFsStore};
use serde_json::{Map, Value, json};
use tower::ServiceExt;
use uuid::Uuid;

/// Synthetic durable authority for the HTTP schema-conformance ingest check.
#[derive(Debug)]
struct SchemaAuthority {
    records: Mutex<Vec<StoredTokenRecord>>,
}

impl SchemaAuthority {
    fn with_secret(secret: &str) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after the epoch")
            .as_secs();
        Self {
            records: Mutex::new(vec![StoredTokenRecord {
                token_id: TokenId::new("TA-SCHEMA").expect("token id"),
                digest: TokenDigest::of_secret(secret),
                principal_id: PrincipalId::new("P-SCHEMA").expect("principal"),
                client_id: ClientId::new("C-SCHEMA").expect("client"),
                label: None,
                scopes: ScopeSet::from_scopes([Scope::IngestWrite]),
                source_grants: SourceGrantSet::all(),
                issued_at_unix: now.saturating_sub(100),
                expires_at_unix: now.saturating_add(3_600),
                revoked_at_unix: None,
                state: TokenState::Active,
                authority_generation: AuthorityGeneration::new(1),
                created_by: PrincipalId::new("OPS").expect("operator"),
                audit_correlation_id: Uuid::nil(),
            }]),
        }
    }
}

impl ScopedTokenAuthority for SchemaAuthority {
    fn mint(
        &self,
        _request: MintTokenRequest,
    ) -> std::result::Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("schema conformance does not mint")
    }

    fn update_grants(
        &self,
        _token_id: &TokenId,
        _grants: TokenGrants,
    ) -> std::result::Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("schema conformance does not change grants")
    }

    fn revoke_token(
        &self,
        _token_id: &TokenId,
        _revoked_at_unix: u64,
    ) -> std::result::Result<StoredTokenRecord, TokenAuthorityError> {
        unimplemented!("schema conformance does not revoke")
    }

    fn revoke_principal(
        &self,
        _principal_id: &PrincipalId,
        _revoked_at_unix: u64,
    ) -> std::result::Result<PrincipalRevocation, TokenAuthorityError> {
        unimplemented!("schema conformance does not revoke principals")
    }

    fn find_by_digest(
        &self,
        digest: TokenDigest,
    ) -> std::result::Result<Option<StoredTokenRecord>, TokenAuthorityError> {
        Ok(self
            .records
            .lock()
            .expect("authority records")
            .iter()
            .find(|record| record.digest.ct_eq(digest))
            .cloned())
    }

    fn find(
        &self,
        token_id: &TokenId,
    ) -> std::result::Result<Option<StoredTokenRecord>, TokenAuthorityError> {
        Ok(self
            .records
            .lock()
            .expect("authority records")
            .iter()
            .find(|record| record.token_id == *token_id)
            .cloned())
    }

    fn authority_generation(
        &self,
    ) -> std::result::Result<AuthorityGeneration, TokenAuthorityError> {
        Ok(AuthorityGeneration::new(1))
    }
}

/// Models declared by the committed contract document.
fn contract_models() -> Map<String, Value> {
    let contract: Value =
        serde_json::from_str(include_str!("../../../generated/contract.json")).unwrap();
    contract["models"]
        .as_object()
        .expect("generated contract declares models")
        .clone()
}

/// Strict validator for the declared response-model subset Hydra emits.
///
/// The normalized contract closes every object schema, so an undeclared
/// property, a missing required property, an enum mismatch, a retyped value or
/// a malformed `uuid`/`date-time` string is an error.
struct SchemaValidator<'a> {
    models: &'a Map<String, Value>,
    visited: Mutex<BTreeSet<String>>,
}

impl<'a> SchemaValidator<'a> {
    const fn new(models: &'a Map<String, Value>) -> Self {
        Self {
            models,
            visited: Mutex::new(BTreeSet::new()),
        }
    }

    fn validate(&self, model: &str, value: &Value) -> Result<(), String> {
        self.visited.lock().unwrap().insert(model.to_owned());
        let schema = self
            .models
            .get(model)
            .ok_or_else(|| format!("undeclared model {model}"))?;
        self.validate_node(&format!("#/models/{model}"), schema, value)
    }

    fn validate_node(&self, path: &str, schema: &Value, value: &Value) -> Result<(), String> {
        let Some(object) = schema.as_object() else {
            return Err(format!("{path}: schema is not an object"));
        };
        if object.is_empty() {
            return Ok(());
        }
        if let Some(reference) = object.get("$ref") {
            let reference = reference
                .as_str()
                .ok_or_else(|| format!("{path}: $ref is not a string"))?;
            let name = reference
                .strip_prefix("#/models/")
                .ok_or_else(|| format!("{path}: unsupported $ref {reference}"))?;
            self.visited.lock().unwrap().insert(name.to_owned());
            let target = self
                .models
                .get(name)
                .ok_or_else(|| format!("{path}: undeclared $ref target {name}"))?;
            return self.validate_node(&format!("{path}->{name}"), target, value);
        }
        if let Some(expected) = object.get("enum") {
            let expected = expected
                .as_array()
                .ok_or_else(|| format!("{path}: enum is not an array"))?;
            if !expected.iter().any(|candidate| candidate == value) {
                return Err(format!("{path}: {value} is not an enum member"));
            }
        }
        let types = schema_types(path, object)?;
        let Some(matched) = types.iter().copied().find(|kind| matches_type(kind, value)) else {
            return Err(format!("{path}: {value} matches none of {types:?}"));
        };
        if matched == "null" {
            return Ok(());
        }
        match matched {
            "object" => self.validate_object(path, object, value),
            "array" => self.validate_array(path, object, value),
            "string" => validate_string(path, object, value),
            "integer" => validate_number(path, object, value, true),
            "number" => validate_number(path, object, value, false),
            "boolean" => Ok(()),
            other => Err(format!("{path}: unsupported type {other}")),
        }
    }

    fn validate_object(
        &self,
        path: &str,
        object: &Map<String, Value>,
        value: &Value,
    ) -> Result<(), String> {
        let value = value
            .as_object()
            .ok_or_else(|| format!("{path}: expected an object"))?;
        if let Some(required) = object.get("required") {
            let required = required
                .as_array()
                .ok_or_else(|| format!("{path}: required is not an array"))?;
            for name in required {
                let name = name
                    .as_str()
                    .ok_or_else(|| format!("{path}: required name is not a string"))?;
                if !value.contains_key(name) {
                    return Err(format!("{path}: missing required property {name}"));
                }
            }
        }
        let Some(properties) = object.get("properties").and_then(Value::as_object) else {
            return Ok(());
        };
        for (name, property_schema) in properties {
            if let Some(property_value) = value.get(name) {
                self.validate_node(
                    &format!("{path}/properties/{name}"),
                    property_schema,
                    property_value,
                )?;
            }
        }
        let open = object
            .get("additionalProperties")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !open {
            for name in value.keys() {
                if !properties.contains_key(name) {
                    return Err(format!("{path}: unexpected property {name}"));
                }
            }
        }
        Ok(())
    }

    fn validate_array(
        &self,
        path: &str,
        object: &Map<String, Value>,
        value: &Value,
    ) -> Result<(), String> {
        let values = value
            .as_array()
            .ok_or_else(|| format!("{path}: expected an array"))?;
        let items = object
            .get("items")
            .ok_or_else(|| format!("{path}: array schema has no items"))?;
        for (index, item) in values.iter().enumerate() {
            self.validate_node(&format!("{path}/items[{index}]"), items, item)?;
        }
        Ok(())
    }
}

fn schema_types<'a>(path: &str, object: &'a Map<String, Value>) -> Result<Vec<&'a str>, String> {
    match object.get("type") {
        Some(Value::String(kind)) => Ok(vec![kind]),
        Some(Value::Array(kinds)) => kinds
            .iter()
            .map(|kind| {
                kind.as_str()
                    .ok_or_else(|| format!("{path}: non-string type member"))
            })
            .collect(),
        Some(_) => Err(format!("{path}: invalid type declaration")),
        None => Err(format!("{path}: missing type")),
    }
}

fn matches_type(kind: &str, value: &Value) -> bool {
    match kind {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => false,
    }
}

fn validate_string(path: &str, object: &Map<String, Value>, value: &Value) -> Result<(), String> {
    let value = value
        .as_str()
        .ok_or_else(|| format!("{path}: expected a string"))?;
    match object.get("format").and_then(Value::as_str) {
        Some("uuid") => Uuid::parse_str(value)
            .map(|_| ())
            .map_err(|error| format!("{path}: invalid uuid {value}: {error}")),
        Some("date-time") => chrono::DateTime::parse_from_rfc3339(value)
            .map(|_| ())
            .map_err(|error| format!("{path}: invalid date-time {value}: {error}")),
        Some("uri") if value.contains("://") => Ok(()),
        Some("uri") => Err(format!("{path}: invalid uri {value}")),
        _ => Ok(()),
    }
}

fn validate_number(
    path: &str,
    object: &Map<String, Value>,
    value: &Value,
    integer: bool,
) -> Result<(), String> {
    if integer && value.as_i64().is_none() && value.as_u64().is_none() {
        return Err(format!("{path}: expected an integer, got {value}"));
    }
    let number = value
        .as_f64()
        .ok_or_else(|| format!("{path}: expected a number, got {value}"))?;
    if let Some(minimum) = object.get("minimum").and_then(Value::as_f64)
        && number < minimum
    {
        return Err(format!("{path}: {number} is below minimum {minimum}"));
    }
    if let Some(maximum) = object.get("maximum").and_then(Value::as_f64)
        && number > maximum
    {
        return Err(format!("{path}: {number} is above maximum {maximum}"));
    }
    Ok(())
}

fn expect_valid(validator: &SchemaValidator<'_>, model: &str, value: &Value) {
    validator.validate(model, value).unwrap_or_else(|error| {
        panic!("{model} serialization violates its declared schema: {error}")
    });
}

fn expect_valid_serialized<T: serde::Serialize>(
    validator: &SchemaValidator<'_>,
    model: &str,
    value: &T,
) {
    expect_valid(validator, model, &serde_json::to_value(value).unwrap());
}

/// Serialize the real fixture-provider wire values and validate every model
/// reachable from them.
async fn check_fixture_provider_values(validator: &SchemaValidator<'_>, temp: &tempfile::TempDir) {
    let audit: Arc<dyn AuditLog> =
        Arc::new(iris_audit::LocalFsAuditLog::new(temp.path().join("audit")));
    let provider =
        Arc::new(MockProvider::with_audit(audit.clone()).with_fixture("mock.alpha", "mock"));
    let threads = provider
        .list_threads(None, &ThreadFilter::default())
        .await
        .unwrap();
    assert!(!threads.is_empty(), "fixture provider must expose threads");
    expect_valid_serialized(validator, "ThreadList", &threads);
    let thread_id = threads[0].id;

    let messages = provider
        .list_messages(&thread_id.to_string(), None, None)
        .await
        .unwrap();
    assert!(
        !messages.is_empty(),
        "fixture provider must expose messages"
    );
    expect_valid_serialized(validator, "MessageList", &messages);

    let contacts = provider.list_contacts(None).await.unwrap();
    assert!(
        !contacts.is_empty(),
        "fixture provider must expose contacts"
    );
    expect_valid_serialized(validator, "ContactList", &contacts);

    let descriptor = ProviderDescriptor::from_provider(provider.as_ref());
    expect_valid_serialized(validator, "ProviderDescriptor", &descriptor);
    expect_valid_serialized(validator, "ProviderDescriptorList", &vec![descriptor]);

    // A real mocked send carries a real serialized Attachment, exercising the
    // nested model that fixture reads leave empty.
    let sent = provider
        .send_message(
            &thread_id.to_string(),
            &OutboundMessage {
                body: "schema fixture send".into(),
                subject: None,
                html: None,
                attachments: vec![OutboundAttachment::Bytes {
                    mime_type: "text/plain".into(),
                    filename: Some("fixture.txt".into()),
                    bytes: b"fixture".to_vec(),
                }],
            },
        )
        .await
        .unwrap();
    assert_eq!(sent.attachments.len(), 1);
    expect_valid_serialized(validator, "Message", &sent);

    let entries = audit.query(&AuditFilter::default()).await.unwrap();
    assert!(
        !entries.is_empty(),
        "fixture provider must record audit entries"
    );
    expect_valid_serialized(validator, "AuditEntryList", &entries);

    let polled_messages = provider
        .poll_messages(&thread_id.to_string(), Some("v1:none"), 50)
        .await
        .unwrap();
    assert!(
        !polled_messages.items.is_empty(),
        "forward poll must return fixture messages"
    );
    expect_valid_serialized(validator, "ForwardPollMessagePage", &polled_messages);

    let polled_threads = provider.poll_threads(Some("v1:none"), 50).await.unwrap();
    assert!(
        !polled_threads.items.is_empty(),
        "forward poll must return fixture threads"
    );
    expect_valid_serialized(validator, "ForwardPollThreadPage", &polled_threads);
}

/// Build real durable snapshots from v1 ingested values and validate each
/// retained page declaration.
async fn check_retained_pages(validator: &SchemaValidator<'_>, temp: &tempfile::TempDir) {
    let scope = IngestScope::new("mock", "install-schemas").unwrap();
    let timestamp = Utc.with_ymd_and_hms(2026, 12, 30, 0, 0, 0).unwrap();
    let contact = ingested_contact(
        &scope,
        "actor-1",
        Some("Fixture Contact".into()),
        None,
        json!({"fixture": true}),
    )
    .unwrap();
    let thread = ingested_thread(
        &scope,
        "session-1",
        Some("Fixture thread".into()),
        vec![contact.clone()],
        timestamp,
        json!({}),
    )
    .unwrap();
    let message = ingested_message(
        &scope,
        "session-1",
        "occurrence-1",
        contact.clone(),
        MessageKind::Text,
        "fixture body".into(),
        Vec::new(),
        timestamp,
        false,
        json!({}),
    )
    .unwrap();
    let registry = IngestScopeRegistry::new(
        [IngestScopeRegistration {
            scope: scope.clone(),
            registration_id: "reg-schemas".into(),
        }],
        [],
    )
    .unwrap();
    let store = LocalFsIngestStore::new(temp.path().join("retained"), registry);
    store
        .apply_batch(IngestBatch {
            source: scope.source.clone(),
            installation_id: scope.installation_id.clone(),
            replay_key: "schema-seed".into(),
            mutations: vec![
                IngestMutation::UpsertContact(contact),
                IngestMutation::UpsertThread(thread),
                IngestMutation::AppendMessage(message.clone()),
            ],
            cursor: None,
            audit: None,
        })
        .await
        .unwrap();

    let open = |operation| RetainedQuery {
        operation,
        limit: 50,
        cursor: None,
        access_scope: "schema-test".into(),
        allowed_provider_instances: None,
    };
    let messages = store
        .retained_page(open(RetainedOperation::Messages {
            thread_id: message.thread_id,
        }))
        .await
        .unwrap();
    match messages {
        RetainedQueryResult::Messages(page) => {
            expect_valid_serialized(validator, "RetainedMessagePage", &page);
        }
        other => panic!("expected messages page, got {other:?}"),
    }
    let threads = store
        .retained_page(open(RetainedOperation::Threads))
        .await
        .unwrap();
    match threads {
        RetainedQueryResult::Threads(page) => {
            expect_valid_serialized(validator, "RetainedThreadPage", &page);
        }
        other => panic!("expected threads page, got {other:?}"),
    }
    let contacts = store
        .retained_page(open(RetainedOperation::Contacts))
        .await
        .unwrap();
    match contacts {
        RetainedQueryResult::Contacts(page) => {
            expect_valid_serialized(validator, "RetainedContactPage", &page);
        }
        other => panic!("expected contacts page, got {other:?}"),
    }
}

/// Drive the real generated `POST /ingest` boundary and validate the success
/// body against the declared ingest outcome model.
async fn check_ingest_outcome(validator: &SchemaValidator<'_>, temp: &tempfile::TempDir) {
    let scope = IngestScope::new("mock", "install-schemas").unwrap();
    let timestamp = Utc.with_ymd_and_hms(2026, 12, 30, 0, 0, 0).unwrap();
    let contact = ingested_contact(&scope, "actor-2", None, None, json!({})).unwrap();
    let thread = ingested_thread(
        &scope,
        "session-2",
        Some("Fixture ingest thread".into()),
        vec![contact.clone()],
        timestamp,
        json!({}),
    )
    .unwrap();
    let message = ingested_message(
        &scope,
        "session-2",
        "occurrence-2",
        contact.clone(),
        MessageKind::Text,
        "fixture ingest".into(),
        Vec::new(),
        timestamp,
        false,
        json!({}),
    )
    .unwrap();
    let batch = IngestBatch {
        source: scope.source.clone(),
        installation_id: scope.installation_id.clone(),
        replay_key: "http-schema-1".into(),
        mutations: vec![
            IngestMutation::UpsertContact(contact),
            IngestMutation::UpsertThread(thread),
            IngestMutation::AppendMessage(message),
        ],
        cursor: None,
        audit: None,
    };
    let registry = IngestScopeRegistry::new(
        [IngestScopeRegistration {
            scope: scope.clone(),
            registration_id: "reg-schemas-http".into(),
        }],
        [],
    )
    .unwrap();
    let store: Arc<dyn IngestStore> =
        Arc::new(LocalFsIngestStore::new(temp.path().join("http"), registry));
    let audit: Arc<dyn AuditLog> = Arc::new(iris_audit::LocalFsAuditLog::new(
        temp.path().join("http-audit"),
    ));
    let attachments = Arc::new(LocalFsStore::new(temp.path().join("attachments")));
    let providers: Vec<Arc<dyn MessageProvider>> = Vec::new();
    let app = iris_server::create_app_with_auth_settings(
        providers,
        attachments,
        audit,
        Some(store),
        ["mock".to_string()],
        SseSettings::default(),
        None,
        iris_server::IngestPublicationSettings::default(),
        Vec::new(),
        None,
        AuthSettings {
            mode: AuthModeSetting::ScopedTokens,
            scoped: Some(ScopedAuthSettings {
                authority: Arc::new(SchemaAuthority::with_secret("schema-test-secret")),
                generation_floor: AuthorityGeneration::new(0),
                clock_skew: ClockSkew::ZERO,
            }),
        },
    );
    let body = serde_json::to_vec(&json!({ "batch": batch })).unwrap();
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/ingest")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer schema-test-secret")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let outcome: Value = serde_json::from_slice(&bytes).unwrap();
    expect_valid(validator, "IngestBatchOutcome", &outcome);
}

/// Serialize every structured send-failure variant the generated HTTP, CLI
/// and MCP surfaces share and validate each against the declared
/// `OutboundSendFailure` model and its identity/reconciliation references.
fn check_outbound_failure_schemas(validator: &SchemaValidator<'_>) {
    let accepted = AcceptedOutboundIdentity {
        message_id: Uuid::from_u128(0x0bad_c0de_0000_0000_0000_0000_0000_0001),
        source: "mock".into(),
        provider_instance: "mock.ops".into(),
        thread_source_id: "chat-7".into(),
        occurrence_id: "m-1".into(),
    };
    expect_valid_serialized(validator, "OutboundAcceptedIdentity", &accepted);
    let reconciliation = ReconciliationKey {
        source: "mock".into(),
        provider_instance: "mock.ops".into(),
        thread_source_id: "chat-7".into(),
        occurrence_id: "m-1".into(),
    };
    expect_valid_serialized(validator, "OutboundReconciliationKey", &reconciliation);

    let variants = [
        OutboundCaptureFailure::CaptureFailed {
            accepted: accepted.clone(),
            reason: "durable writer failed".to_owned(),
        },
        OutboundCaptureFailure::AuditFailed {
            accepted: accepted.clone(),
            commit_generation: 7,
            reason: "audit append failed".to_owned(),
        },
        OutboundCaptureFailure::Ambiguous {
            reconciliation: Some(reconciliation),
            reason: "external outcome unknown".to_owned(),
        },
        OutboundCaptureFailure::Ambiguous {
            reconciliation: None,
            reason: "external outcome unknown without a reconciliation key".to_owned(),
        },
        OutboundCaptureFailure::PartialFailure {
            accepted_prefixes: vec![accepted.clone()],
            later_failure: "later request rejected".to_owned(),
        },
    ];
    for failure in variants {
        let code = failure.code();
        let wire = SendCaptureError::PostAcceptance(failure)
            .wire_failure()
            .expect("post-acceptance failure emits the shared wire object");
        assert_eq!(wire["error"], code);
        assert_eq!(wire["automatic_retry"], false);
        expect_valid(validator, "OutboundSendFailure", &wire);
    }
    for conflict in [
        OutboundCaptureConflict::ImmutablePayload,
        OutboundCaptureConflict::ReplayKeyReused,
    ] {
        let wire = SendCaptureError::Conflict {
            accepted: accepted.clone(),
            conflict,
        }
        .wire_failure()
        .expect("a typed conflict emits the shared wire object");
        assert_eq!(wire["error"], conflict.code());
        assert_eq!(wire["automatic_retry"], false);
        expect_valid(validator, "OutboundSendFailure", &wire);
    }
    assert!(
        SendCaptureError::Rejected(iris_core::IrisError::Provider {
            provider: "mock".into(),
            message: "rejected before acceptance".into(),
        })
        .wire_failure()
        .is_none(),
        "a pre-acceptance rejection keeps the existing provider error"
    );
}

#[tokio::test]
async fn fixture_provider_responses_satisfy_every_declared_schema() {
    let models = contract_models();
    let validator = SchemaValidator::new(&models);
    let temp = tempfile::tempdir().unwrap();

    check_fixture_provider_values(&validator, &temp).await;
    check_retained_pages(&validator, &temp).await;
    check_ingest_outcome(&validator, &temp).await;
    check_outbound_failure_schemas(&validator);

    let visited: BTreeSet<String> = validator.visited.lock().unwrap().clone();
    let declared: BTreeSet<String> = models.keys().cloned().collect();
    assert_eq!(
        visited, declared,
        "every declared response model must be exercised by real serialized values"
    );
}

/// Negative control: the same validator must reject an added, removed or
/// retyped serialized field without any schema change.
#[test]
fn schema_validator_rejects_field_drift() {
    let models = contract_models();
    let validator = SchemaValidator::new(&models);
    let value = serde_json::to_value(sample_message()).unwrap();
    assert!(validator.validate("Message", &value).is_ok());

    let mut added = value.clone();
    added
        .as_object_mut()
        .unwrap()
        .insert("unexpected_field".into(), json!(true));
    let error = validator.validate("Message", &added).unwrap_err();
    assert!(error.contains("unexpected_field"), "{error}");

    let mut removed = value.clone();
    removed.as_object_mut().unwrap().remove("body");
    let error = validator.validate("Message", &removed).unwrap_err();
    assert!(error.contains("body"), "{error}");

    let mut retyped = value;
    retyped["body"] = json!(7);
    let error = validator.validate("Message", &retyped).unwrap_err();
    assert!(error.contains("string"), "{error}");
}

fn sample_message() -> Message {
    let timestamp = Utc.with_ymd_and_hms(2026, 12, 30, 0, 0, 0).unwrap();
    let contact = Contact {
        id: Uuid::from_u128(1),
        source: "mock".into(),
        provider_instance: Some("mock.alpha".into()),
        source_id: "actor".into(),
        display_name: Some("Actör".into()),
        avatar_url: None,
        metadata: Value::Null,
    };
    Message {
        id: Uuid::from_u128(2),
        thread_id: Uuid::from_u128(3),
        source: "mock".into(),
        source_id: "message".into(),
        sender: contact,
        kind: MessageKind::Text,
        body: "body".into(),
        attachments: vec![Attachment {
            id: Uuid::from_u128(4),
            mime_type: "text/plain".into(),
            url: "iris://attachment/4".into(),
            filename: Some("fixture.txt".into()),
            size: Some(7),
        }],
        timestamp,
        is_outbound: false,
        metadata: Value::Null,
    }
}
