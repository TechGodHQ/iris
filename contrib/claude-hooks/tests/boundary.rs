//! Integration tests for the durable receipt boundary.

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Barrier},
};

use iris_claude_hooks::{
    IngestAck, IngestSubmitter, ReceiptError, ReceiptOutcome, ReceiptRecord, ReceiptStore,
    batch_envelope,
};
use iris_providers::claude_hooks::{HookSourceConfig, IgnoredReason, RejectedReason};
use pretty_assertions::assert_eq;
use reqwest::Url;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_string, method, path},
};

fn source_config() -> HookSourceConfig {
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

fn stop_payload() -> Value {
    json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": "Synthetic retry-safe turn text.",
    })
}

fn accepted(outcome: ReceiptOutcome) -> ReceiptRecord {
    match outcome {
        ReceiptOutcome::Accepted(record) => *record,
        other => panic!("expected accepted receipt, got {other:?}"),
    }
}

fn only_record_file(root: &Path) -> PathBuf {
    let records = root.join("records");
    let mut entries: Vec<PathBuf> = fs::read_dir(&records)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(entries.len(), 1, "expected exactly one record file");
    entries.remove(0)
}

fn record_file_count(root: &Path) -> usize {
    fs::read_dir(root.join("records")).unwrap().count()
}

#[cfg(unix)]
fn mode(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn retry_reuses_fixed_identity_timestamp_and_batch() {
    let dir = tempfile::tempdir().unwrap();
    let store = ReceiptStore::open(dir.path()).unwrap();
    let config = source_config();
    let payload = stop_payload();

    let first = accepted(store.accept(&config, &payload).unwrap());
    let second = accepted(store.accept(&config, &payload).unwrap());

    assert_eq!(first, second);
    assert_eq!(first.occurrence_id.len(), 36);
    assert_eq!(record_file_count(dir.path()), 1);

    #[cfg(unix)]
    {
        assert_eq!(mode(&dir.path().join("records")), 0o700);
        assert_eq!(mode(&dir.path().join("locks")), 0o700);
        assert_eq!(mode(&dir.path().join("quarantine")), 0o700);
        assert_eq!(mode(&only_record_file(dir.path())), 0o600);
    }
}

#[test]
fn crash_after_persist_recovers_same_identity() {
    let dir = tempfile::tempdir().unwrap();
    let config = source_config();
    let payload = stop_payload();

    let first = {
        let store = ReceiptStore::open(dir.path()).unwrap();
        accepted(store.accept(&config, &payload).unwrap())
    };
    let second = {
        let store = ReceiptStore::open(dir.path()).unwrap();
        accepted(store.accept(&config, &payload).unwrap())
    };

    assert_eq!(first, second);
}

#[test]
fn explicit_keys_distinguish_identical_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let store = ReceiptStore::open(dir.path()).unwrap();
    let config = source_config();
    let payload = stop_payload();

    let first = accepted(
        store
            .accept_with_key("occurrence-a", &config, &payload)
            .unwrap(),
    );
    let second = accepted(
        store
            .accept_with_key("occurrence-b", &config, &payload)
            .unwrap(),
    );

    assert_ne!(first.occurrence_id, second.occurrence_id);
    assert_ne!(first.batch_json, second.batch_json);

    let mismatch = store
        .accept_with_key(
            "occurrence-a",
            &config,
            &json!({
                "session_id": "fixture-session-1",
                "hook_event_name": "Stop",
                "stop_hook_active": false,
                "last_assistant_message": "Different content.",
            }),
        )
        .unwrap_err();
    assert!(matches!(mismatch, ReceiptError::PayloadMismatch));
}

#[test]
fn concurrent_writers_produce_one_valid_record() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    let barrier = Arc::new(Barrier::new(2));
    let mut handles = Vec::new();

    for _ in 0..2 {
        let root = root.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let store = ReceiptStore::open(&root).unwrap();
            barrier.wait();
            accepted(store.accept(&source_config(), &stop_payload()).unwrap())
        }));
    }

    let first = handles.remove(0).join().unwrap();
    let second = handles.remove(0).join().unwrap();

    assert_eq!(first, second);
    assert_eq!(record_file_count(dir.path()), 1);
    let raw = fs::read_to_string(only_record_file(dir.path())).unwrap();
    assert!(raw.contains(first.batch_json.as_str()));
}

#[test]
fn malformed_record_is_quarantined_with_content_free_diagnostic() {
    let dir = tempfile::tempdir().unwrap();
    let store = ReceiptStore::open(dir.path()).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let _record = accepted(store.accept(&config, &payload).unwrap());
    let record_path = only_record_file(dir.path());

    fs::write(&record_path, b"{\"schema_version\":1,\"receipt_key\":").unwrap();
    let error = store.accept(&config, &payload).unwrap_err();
    let ReceiptError::CorruptRecord { diagnostic } = error else {
        panic!("expected quarantine error");
    };

    assert!(diagnostic.exists());
    let diagnostic_text = fs::read_to_string(&diagnostic).unwrap();
    assert!(diagnostic_text.contains("malformed_or_truncated_record"));
    assert!(!diagnostic_text.contains("Synthetic"));
    assert!(!diagnostic_text.contains("fixture-session"));
    assert_eq!(record_file_count(dir.path()), 0);
    assert_eq!(
        fs::read_dir(dir.path().join("quarantine")).unwrap().count(),
        2
    );
}

#[cfg(unix)]
#[test]
fn refused_write_is_reported_not_accepted() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let store = ReceiptStore::open(dir.path()).unwrap();
    let records = dir.path().join("records");
    fs::set_permissions(&records, fs::Permissions::from_mode(0o500)).unwrap();

    let error = store.accept(&source_config(), &stop_payload()).unwrap_err();

    fs::set_permissions(&records, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(matches!(error, ReceiptError::Write(_)));
    assert_eq!(record_file_count(dir.path()), 0);
}

#[test]
fn ignored_receipt_is_not_persisted() {
    let dir = tempfile::tempdir().unwrap();
    let store = ReceiptStore::open(dir.path()).unwrap();
    let payload = json!({
        "session_id": "fixture-session-1",
        "hook_event_name": "Stop",
        "stop_hook_active": true,
        "last_assistant_message": "Should not be recorded.",
    });

    let outcome = store.accept(&source_config(), &payload).unwrap();

    assert!(matches!(
        outcome,
        ReceiptOutcome::Ignored {
            reason: IgnoredReason::StopHookActive
        }
    ));
    assert_eq!(record_file_count(dir.path()), 0);
}

#[test]
fn malformed_json_is_a_bridge_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let store = ReceiptStore::open(dir.path()).unwrap();

    let outcome = store.accept_raw(&source_config(), b"{not json").unwrap();

    assert!(matches!(
        outcome,
        ReceiptOutcome::Rejected {
            reason: RejectedReason::MalformedJson,
            field: None
        }
    ));
    assert_eq!(record_file_count(dir.path()), 0);
}

#[tokio::test]
async fn submission_uses_exact_persisted_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let store = ReceiptStore::open(dir.path()).unwrap();
    let record = accepted(store.accept(&source_config(), &stop_payload()).unwrap());
    let persisted = fs::read_to_string(only_record_file(dir.path())).unwrap();
    assert!(persisted.contains(record.batch_json.as_str()));

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/ingest"))
        .and(body_string(batch_envelope(&record.batch_json)))
        .respond_with(ResponseTemplate::new(201).set_body_raw(
            r#"{"outcome":"applied","committed_at":"2026-12-30T00:00:00Z"}"#,
            "application/json",
        ))
        .mount(&server)
        .await;

    let submitter = IngestSubmitter::new(
        Url::parse(&format!("{}/ingest", server.uri())).unwrap(),
        None,
    )
    .unwrap();
    let ack = submitter.submit(&record).await.unwrap();

    assert_eq!(ack, IngestAck::Applied);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].body,
        batch_envelope(&record.batch_json).as_bytes()
    );
}

#[tokio::test]
async fn ingest_conflict_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let store = ReceiptStore::open(dir.path()).unwrap();
    let record = accepted(store.accept(&source_config(), &stop_payload()).unwrap());
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/ingest"))
        .respond_with(ResponseTemplate::new(409).set_body_raw(
            r#"{"error":"replay key conflicts with an existing batch"}"#,
            "application/json",
        ))
        .mount(&server)
        .await;

    let submitter = IngestSubmitter::new(
        Url::parse(&format!("{}/ingest", server.uri())).unwrap(),
        None,
    )
    .unwrap();
    let error = submitter.submit(&record).await.unwrap_err();

    assert!(matches!(
        error,
        ReceiptError::IngestRejected { status: 409, .. }
    ));
}

#[tokio::test]
async fn malformed_success_body_is_not_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    let store = ReceiptStore::open(dir.path()).unwrap();
    let record = accepted(store.accept(&source_config(), &stop_payload()).unwrap());
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/ingest"))
        .respond_with(ResponseTemplate::new(201).set_body_raw("not json", "application/json"))
        .mount(&server)
        .await;

    let submitter = IngestSubmitter::new(
        Url::parse(&format!("{}/ingest", server.uri())).unwrap(),
        None,
    )
    .unwrap();
    let error = submitter.submit(&record).await.unwrap_err();

    assert!(matches!(error, ReceiptError::InvalidAcknowledgement));
}
