//! Integration tests for the durable COD-496 spool.

use std::{
    fs,
    io::Read,
    net::TcpListener,
    path::{Path, PathBuf},
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use iris_claude_hooks::{
    AckKind, AttemptFailure, DeliveryReport, EntryState, IngestSubmitter, ReceiptError,
    ReceiptRecord, ReceiptStore, RetryPolicy, Spool, SpoolEntry, SpoolError, SpoolLimits,
    SpoolOutcome, TerminalCause, batch_envelope, derive_receipt_key,
};
use iris_providers::claude_hooks::HookSourceConfig;
use pretty_assertions::assert_eq;
use reqwest::Url;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, Request, Respond, ResponseTemplate,
    matchers::{method, path},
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
        "last_assistant_message": "Synthetic spool retry-safe turn text.",
    })
}

fn other_payload() -> Value {
    json!({
        "session_id": "fixture-session-2",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": "A different synthetic turn body.",
    })
}

const fn test_limits() -> SpoolLimits {
    SpoolLimits {
        max_event_bytes: 1024 * 1024,
        max_entries: 100,
        max_bytes: 64 * 1024 * 1024,
        acknowledged_retention: ChronoDuration::days(7),
    }
}

const fn test_policy(max_attempts: u32) -> RetryPolicy {
    RetryPolicy {
        max_attempts,
        base_delay: ChronoDuration::seconds(1),
        max_delay: ChronoDuration::seconds(10),
        retry_after_cap: ChronoDuration::seconds(30),
    }
}

fn utc_now() -> DateTime<Utc> {
    Utc::now()
}

fn receipt_key(config: &HookSourceConfig, payload: &Value) -> String {
    derive_receipt_key(config, payload).unwrap()
}

fn enqueued(outcome: SpoolOutcome) -> SpoolEntry {
    match outcome {
        SpoolOutcome::Enqueued(entry) => *entry,
        other => panic!("expected enqueued entry, got {other:?}"),
    }
}

fn accepted(outcome: SpoolOutcome) -> (SpoolEntry, bool) {
    match outcome {
        SpoolOutcome::Enqueued(entry) => (*entry, false),
        SpoolOutcome::AlreadyEnqueued(entry) => (*entry, true),
        SpoolOutcome::Rejected { .. } => panic!("unexpected terminal rejection"),
        SpoolOutcome::Ignored { reason } => panic!("unexpected ignore: {reason:?}"),
        SpoolOutcome::MapperRejected { reason, .. } => panic!("unexpected rejection: {reason:?}"),
        SpoolOutcome::Unsupported { reason, .. } => panic!("unexpected unsupported: {reason:?}"),
    }
}

fn entry_files(root: &Path) -> Vec<PathBuf> {
    let dir = root.join("spool").join("entries");
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().and_then(|value| value.to_str()) == Some("json"))
        .collect()
}

fn only_entry_file(root: &Path) -> PathBuf {
    let files = entry_files(root);
    assert_eq!(files.len(), 1, "expected exactly one spool entry file");
    files.into_iter().next().unwrap()
}

fn record_file_count(root: &Path) -> usize {
    fs::read_dir(root.join("records"))
        .unwrap()
        .filter(|entry| {
            let path = entry.as_ref().unwrap().path();
            path.extension().and_then(|value| value.to_str()) == Some("json")
        })
        .count()
}

fn load_record(root: &Path, key: &str) -> ReceiptRecord {
    ReceiptStore::open(root)
        .unwrap()
        .load(key)
        .unwrap()
        .expect("receipt record should exist")
}

#[cfg(unix)]
fn mode(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

async fn mount_sequence(server: &MockServer, responses: Vec<ResponseTemplate>) {
    Mock::given(method("POST"))
        .and(path("/ingest"))
        .respond_with(SequenceResponder::new(responses))
        .mount(server)
        .await;
}

struct SequenceResponder {
    calls: AtomicUsize,
    responses: Vec<ResponseTemplate>,
}

impl SequenceResponder {
    const fn new(responses: Vec<ResponseTemplate>) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            responses,
        }
    }
}

impl Respond for SequenceResponder {
    fn respond(&self, _request: &Request) -> ResponseTemplate {
        let index = self.calls.fetch_add(1, Ordering::SeqCst);
        self.responses
            .get(index)
            .cloned()
            .unwrap_or_else(|| ResponseTemplate::new(500))
    }
}

fn submitter(server: &MockServer) -> IngestSubmitter {
    IngestSubmitter::new(
        Url::parse(&format!("{}/ingest", server.uri())).unwrap(),
        None,
    )
    .unwrap()
}

fn closed_port_endpoint() -> Url {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    Url::parse(&format!("http://{addr}/ingest")).unwrap()
}

/// A one-shot server that reads one request and closes without a response.
fn response_loss_endpoint() -> (Url, Arc<Mutex<Vec<u8>>>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_in_thread = Arc::clone(&captured);
    std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buffer = vec![0_u8; 64 * 1024];
            if let Ok(count) = stream.read(&mut buffer) {
                buffer.truncate(count);
                *captured_in_thread.lock().unwrap() = buffer;
            }
        }
    });
    (
        Url::parse(&format!("http://{addr}/ingest")).unwrap(),
        captured,
    )
}

fn applied_response() -> ResponseTemplate {
    ResponseTemplate::new(201).set_body_raw(
        r#"{"outcome":"applied","committed_at":"2026-12-30T00:00:00Z"}"#,
        "application/json",
    )
}

fn already_applied_response() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_raw(r#"{"outcome":"already_applied"}"#, "application/json")
}

#[test]
fn accept_enqueues_pending_entry_with_fixed_identity() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let config = source_config();
    let payload = stop_payload();

    let (first, was_existing) = accepted(spool.accept(&config, &payload).unwrap());
    assert!(!was_existing);
    let (second, was_existing) = accepted(spool.accept(&config, &payload).unwrap());
    assert!(was_existing);

    assert_eq!(first, second);
    assert!(matches!(first.state, EntryState::Pending { .. }));
    assert_eq!(first.attempts, 0);
    assert_eq!(entry_files(dir.path()).len(), 1);
    assert_eq!(record_file_count(dir.path()), 1);

    #[cfg(unix)]
    {
        assert_eq!(mode(&dir.path().join("spool").join("entries")), 0o700);
        assert_eq!(mode(&only_entry_file(dir.path())), 0o600);
        assert_eq!(
            mode(&dir.path().join("spool").join("locks").join("capacity.lock")),
            0o600
        );
    }
}

#[test]
fn accept_is_durable_before_return_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let config = source_config();
    let payload = stop_payload();
    let stored = {
        let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
        let entry = enqueued(spool.accept(&config, &payload).unwrap());
        assert!(only_entry_file(dir.path()).exists());
        entry
    };
    let reopened = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let entry = reopened
        .entry(&stored.receipt_key)
        .unwrap()
        .expect("entry should survive reopen");
    assert_eq!(entry, stored);
}

#[cfg(unix)]
#[test]
fn refused_write_is_not_accepted() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let records = dir.path().join("records");
    fs::set_permissions(&records, fs::Permissions::from_mode(0o500)).unwrap();

    let error = spool.accept(&source_config(), &stop_payload()).unwrap_err();

    fs::set_permissions(&records, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(matches!(error, SpoolError::Receipt(ReceiptError::Write(_))));
    assert_eq!(entry_files(dir.path()).len(), 0);
}

#[test]
fn concurrent_writers_produce_one_entry() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    let barrier = Arc::new(Barrier::new(2));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let root = root.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let spool = Spool::open(&root, test_limits(), test_policy(3)).unwrap();
            barrier.wait();
            accepted(spool.accept(&source_config(), &stop_payload()).unwrap())
        }));
    }
    let first = handles.remove(0).join().unwrap();
    let second = handles.remove(0).join().unwrap();

    assert_eq!(first.0.receipt_key, second.0.receipt_key);
    assert_eq!(first.0.occurrence_id, second.0.occurrence_id);
    assert_eq!(first.0.received_at, second.0.received_at);
    assert_eq!(first.0.state, second.0.state);
    assert_eq!(entry_files(dir.path()).len(), 1);
    assert_eq!(record_file_count(dir.path()), 1);
}

#[test]
fn capacity_entry_bound_refuses_without_dropping_stored_entries() {
    let dir = tempfile::tempdir().unwrap();
    let mut limits = test_limits();
    limits.max_entries = 1;
    let spool = Spool::open(dir.path(), limits, test_policy(3)).unwrap();

    let stored = enqueued(spool.accept(&source_config(), &stop_payload()).unwrap());
    let error = spool
        .accept(&source_config(), &other_payload())
        .unwrap_err();

    assert!(matches!(
        error,
        SpoolError::QueueFull {
            entries: 1,
            bytes: _
        }
    ));
    assert_eq!(entry_files(dir.path()).len(), 1);
    assert_eq!(spool.entry(&stored.receipt_key).unwrap(), Some(stored));
    let refused_key = receipt_key(&source_config(), &other_payload());
    assert!(spool.entry(&refused_key).unwrap().is_none());
    assert_eq!(record_file_count(dir.path()), 1);
}

#[test]
fn capacity_byte_bound_refuses_before_writing_a_record() {
    let dir = tempfile::tempdir().unwrap();
    let mut limits = test_limits();
    limits.max_bytes = 1;
    let spool = Spool::open(dir.path(), limits, test_policy(3)).unwrap();

    let _stored = enqueued(spool.accept(&source_config(), &stop_payload()).unwrap());
    let refused_key = receipt_key(&source_config(), &other_payload());
    let error = spool
        .accept(&source_config(), &other_payload())
        .unwrap_err();

    assert!(matches!(error, SpoolError::QueueFull { .. }));
    assert_eq!(record_file_count(dir.path()), 1);
    assert!(spool.entry(&refused_key).unwrap().is_none());
}

#[tokio::test]
async fn oversized_event_is_recorded_terminal_and_never_submitted() {
    let dir = tempfile::tempdir().unwrap();
    let mut limits = test_limits();
    limits.max_event_bytes = 64;
    let spool = Spool::open(dir.path(), limits, test_policy(3)).unwrap();

    let outcome = spool.accept(&source_config(), &stop_payload()).unwrap();
    let SpoolOutcome::Rejected { cause, entry } = outcome else {
        panic!("expected a recorded terminal rejection");
    };
    assert_eq!(cause, TerminalCause::EventTooLarge);
    assert_eq!(
        entry.state,
        EntryState::Terminal {
            cause: TerminalCause::EventTooLarge,
            at: entry.enqueued_at,
        }
    );
    assert_eq!(entry.attempts, 0);

    let server = MockServer::start().await;
    mount_sequence(&server, vec![applied_response()]).await;
    let report = spool
        .deliver_due_at(&submitter(&server), utc_now())
        .await
        .unwrap();
    assert_eq!(report, DeliveryReport::default());
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[test]
fn corrupt_entry_is_quarantined_content_free_and_recreated_with_same_identity() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let entry = enqueued(spool.accept(&config, &payload).unwrap());
    let record = load_record(dir.path(), &entry.receipt_key);

    fs::write(only_entry_file(dir.path()), b"{broken entry").unwrap();
    let error = spool.entry(&entry.receipt_key).unwrap_err();
    let SpoolError::CorruptEntry { diagnostic } = error else {
        panic!("expected quarantine diagnostic");
    };
    assert!(diagnostic.exists());
    let diagnostic_text = fs::read_to_string(&diagnostic).unwrap();
    assert!(diagnostic_text.contains("malformed_or_truncated_entry"));
    assert!(!diagnostic_text.contains("Synthetic"));
    assert!(!diagnostic_text.contains("fixture-session"));

    let recreated = enqueued(spool.accept(&config, &payload).unwrap());
    assert_eq!(recreated.occurrence_id, record.occurrence_id);
    assert_eq!(recreated.received_at, record.received_at);
    assert_eq!(recreated.receipt_key, entry.receipt_key);
}

#[test]
fn quarantine_purge_removes_quarantined_files() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let entry = enqueued(spool.accept(&config, &payload).unwrap());
    fs::write(only_entry_file(dir.path()), b"not json").unwrap();
    let _ = spool.entry(&entry.receipt_key).unwrap_err();

    let quarantine = dir.path().join("spool").join("quarantine");
    assert_eq!(fs::read_dir(&quarantine).unwrap().count(), 2);
    assert_eq!(spool.purge_quarantine().unwrap(), 2);
    assert_eq!(fs::read_dir(&quarantine).unwrap().count(), 0);
}

#[tokio::test]
async fn deliver_due_acknowledges_applied_batch_by_exact_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let entry = enqueued(spool.accept(&config, &payload).unwrap());
    let record = load_record(dir.path(), &entry.receipt_key);

    let server = MockServer::start().await;
    mount_sequence(&server, vec![applied_response()]).await;
    let now = utc_now();
    let report = spool
        .deliver_due_at(&submitter(&server), now)
        .await
        .unwrap();

    assert_eq!(report.attempted, 1);
    assert_eq!(report.acknowledged, 1);
    assert_eq!(report.retried, 0);
    assert_eq!(report.terminal, 0);
    let entry = spool.entry(&entry.receipt_key).unwrap().unwrap();
    assert_eq!(
        entry.state,
        EntryState::Acknowledged {
            ack: AckKind::Applied,
            acknowledged_at: now,
        }
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].body,
        batch_envelope(&record.batch_json).as_bytes()
    );
}

#[tokio::test]
async fn offline_then_reconnect_retries_identical_batch() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let entry = enqueued(spool.accept(&config, &payload).unwrap());
    let record = load_record(dir.path(), &entry.receipt_key);

    let offline = IngestSubmitter::new(closed_port_endpoint(), None).unwrap();
    let now = utc_now();
    let report = spool.deliver_due_at(&offline, now).await.unwrap();
    assert_eq!(report.retried, 1);
    let pending = spool.entry(&entry.receipt_key).unwrap().unwrap();
    assert_eq!(
        pending.state,
        EntryState::Pending {
            next_attempt_at: now + ChronoDuration::seconds(1),
        }
    );
    assert_eq!(pending.attempts, 1);
    assert_eq!(pending.last_failure.as_deref(), Some("transport"));

    let server = MockServer::start().await;
    mount_sequence(&server, vec![applied_response()]).await;
    let retry_at = now + ChronoDuration::seconds(1);
    let report = spool
        .deliver_due_at(&submitter(&server), retry_at)
        .await
        .unwrap();
    assert_eq!(report.acknowledged, 1);

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].body,
        batch_envelope(&record.batch_json).as_bytes()
    );
    assert_eq!(load_record(dir.path(), &entry.receipt_key), record);
}

#[tokio::test]
async fn response_lost_after_commit_retries_with_identical_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let entry = enqueued(spool.accept(&config, &payload).unwrap());
    let record = load_record(dir.path(), &entry.receipt_key);

    let (lost_url, captured) = response_loss_endpoint();
    let ambiguous = IngestSubmitter::new(lost_url, None).unwrap();
    let now = utc_now();
    let report = spool.deliver_due_at(&ambiguous, now).await.unwrap();
    assert_eq!(report.retried, 1);
    assert!(
        !captured.lock().unwrap().is_empty(),
        "the dropped-response server should have received the request"
    );

    let server = MockServer::start().await;
    mount_sequence(&server, vec![already_applied_response()]).await;
    let report = spool
        .deliver_due_at(&submitter(&server), now + ChronoDuration::seconds(1))
        .await
        .unwrap();
    assert_eq!(report.acknowledged, 1);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].body,
        batch_envelope(&record.batch_json).as_bytes()
    );
    let entry = spool.entry(&entry.receipt_key).unwrap().unwrap();
    assert_eq!(
        entry.state,
        EntryState::Acknowledged {
            ack: AckKind::AlreadyApplied,
            acknowledged_at: now + ChronoDuration::seconds(1),
        }
    );
}

#[tokio::test]
async fn replay_conflict_is_terminal_operator_action() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let entry = enqueued(spool.accept(&config, &payload).unwrap());
    let record = load_record(dir.path(), &entry.receipt_key);

    let server = MockServer::start().await;
    mount_sequence(
        &server,
        vec![ResponseTemplate::new(409).set_body_raw(
            r#"{"error":"replay key conflicts with an existing batch"}"#,
            "application/json",
        )],
    )
    .await;
    let now = utc_now();
    let report = spool
        .deliver_due_at(&submitter(&server), now)
        .await
        .unwrap();

    assert_eq!(report.terminal, 1);
    let entry = spool.entry(&entry.receipt_key).unwrap().unwrap();
    assert_eq!(
        entry.state,
        EntryState::Terminal {
            cause: TerminalCause::ReplayConflict,
            at: now,
        }
    );
    assert_eq!(entry.attempts, 1);
    assert_eq!(
        spool
            .due_entries(now + ChronoDuration::days(1))
            .unwrap()
            .len(),
        0
    );
    assert_eq!(load_record(dir.path(), &entry.receipt_key), record);
}

#[tokio::test]
async fn auth_failure_is_terminal_and_requeue_preserves_identity() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let entry = enqueued(spool.accept(&config, &payload).unwrap());
    let record = load_record(dir.path(), &entry.receipt_key);

    let server = MockServer::start().await;
    mount_sequence(
        &server,
        vec![
            ResponseTemplate::new(401)
                .set_body_raw(r#"{"error":"unauthorized"}"#, "application/json"),
            applied_response(),
        ],
    )
    .await;
    let now = utc_now();
    let report = spool
        .deliver_due_at(&submitter(&server), now)
        .await
        .unwrap();
    assert_eq!(report.terminal, 1);
    let entry = spool.entry(&entry.receipt_key).unwrap().unwrap();
    assert_eq!(
        entry.state,
        EntryState::Terminal {
            cause: TerminalCause::AuthFailed { status: 401 },
            at: now,
        }
    );

    let requeued = spool.requeue_terminal(&entry.receipt_key, now).unwrap();
    assert!(matches!(requeued.state, EntryState::Pending { .. }));
    assert_eq!(requeued.attempts, 0);
    assert_eq!(requeued.occurrence_id, record.occurrence_id);

    let report = spool
        .deliver_due_at(&submitter(&server), now)
        .await
        .unwrap();
    assert_eq!(report.acknowledged, 1);
    assert_eq!(load_record(dir.path(), &entry.receipt_key), record);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].body,
        batch_envelope(&record.batch_json).as_bytes()
    );
}

#[tokio::test]
async fn malformed_success_body_is_never_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(2)).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let entry = enqueued(spool.accept(&config, &payload).unwrap());

    let server = MockServer::start().await;
    mount_sequence(
        &server,
        vec![
            ResponseTemplate::new(201).set_body_raw("not json", "application/json"),
            ResponseTemplate::new(201).set_body_raw("still not json", "application/json"),
        ],
    )
    .await;
    let now = utc_now();
    let report = spool
        .deliver_due_at(&submitter(&server), now)
        .await
        .unwrap();
    assert_eq!(report.retried, 1);
    let report = spool
        .deliver_due_at(&submitter(&server), now + ChronoDuration::seconds(1))
        .await
        .unwrap();
    assert_eq!(report.terminal, 1);
    let entry = spool.entry(&entry.receipt_key).unwrap().unwrap();
    assert_eq!(
        entry.state,
        EntryState::Terminal {
            cause: TerminalCause::RetryExhausted,
            at: now + ChronoDuration::seconds(1),
        }
    );
    assert_eq!(entry.attempts, 2);
    assert!(!entry.state.is_acknowledged());
}

#[tokio::test]
async fn retry_after_is_honored_and_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let mut policy = test_policy(3);
    policy.retry_after_cap = ChronoDuration::seconds(2);
    let spool = Spool::open(dir.path(), test_limits(), policy).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let entry = enqueued(spool.accept(&config, &payload).unwrap());

    let server = MockServer::start().await;
    mount_sequence(
        &server,
        vec![
            ResponseTemplate::new(429).insert_header("Retry-After", "60"),
            applied_response(),
        ],
    )
    .await;
    let now = utc_now();
    let report = spool
        .deliver_due_at(&submitter(&server), now)
        .await
        .unwrap();
    assert_eq!(report.retried, 1);
    let entry = spool.entry(&entry.receipt_key).unwrap().unwrap();
    assert_eq!(
        entry.state,
        EntryState::Pending {
            next_attempt_at: now + ChronoDuration::seconds(2),
        }
    );
    assert_eq!(entry.last_status, Some(429));

    let report = spool
        .deliver_due_at(&submitter(&server), now + ChronoDuration::seconds(2))
        .await
        .unwrap();
    assert_eq!(report.acknowledged, 1);
}

#[tokio::test]
async fn retryable_status_retries_with_backoff_then_acknowledges() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let entry = enqueued(spool.accept(&config, &payload).unwrap());

    let server = MockServer::start().await;
    mount_sequence(
        &server,
        vec![ResponseTemplate::new(503), applied_response()],
    )
    .await;
    let now = utc_now();
    let report = spool
        .deliver_due_at(&submitter(&server), now)
        .await
        .unwrap();
    assert_eq!(report.retried, 1);
    let entry = spool.entry(&entry.receipt_key).unwrap().unwrap();
    assert_eq!(
        entry.state,
        EntryState::Pending {
            next_attempt_at: now + ChronoDuration::seconds(1),
        }
    );

    let report = spool
        .deliver_due_at(&submitter(&server), now + ChronoDuration::seconds(1))
        .await
        .unwrap();
    assert_eq!(report.acknowledged, 1);
}

#[tokio::test]
async fn retry_exhaustion_is_terminal() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(2)).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let entry = enqueued(spool.accept(&config, &payload).unwrap());

    let server = MockServer::start().await;
    mount_sequence(
        &server,
        vec![ResponseTemplate::new(500), ResponseTemplate::new(500)],
    )
    .await;
    let now = utc_now();
    let report = spool
        .deliver_due_at(&submitter(&server), now)
        .await
        .unwrap();
    assert_eq!(report.retried, 1);
    let report = spool
        .deliver_due_at(&submitter(&server), now + ChronoDuration::seconds(1))
        .await
        .unwrap();
    assert_eq!(report.terminal, 1);
    let entry = spool.entry(&entry.receipt_key).unwrap().unwrap();
    assert_eq!(
        entry.state,
        EntryState::Terminal {
            cause: TerminalCause::RetryExhausted,
            at: now + ChronoDuration::seconds(1),
        }
    );
    assert_eq!(entry.attempts, 2);
}

#[tokio::test]
async fn in_flight_entry_recovers_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let config = source_config();
    let payload = stop_payload();
    let (entry, now) = {
        let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
        let entry = enqueued(spool.accept(&config, &payload).unwrap());
        let now = utc_now();
        let in_flight = spool.begin_attempt(&entry.receipt_key, now).unwrap();
        assert!(
            matches!(in_flight.state, EntryState::InFlight { started_at } if started_at == now)
        );
        (entry, now)
    };
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let due = spool.due_entries(now).unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].receipt_key, entry.receipt_key);

    let server = MockServer::start().await;
    mount_sequence(&server, vec![applied_response()]).await;
    let report = spool
        .deliver_due_at(&submitter(&server), now)
        .await
        .unwrap();
    assert_eq!(report.acknowledged, 1);
    let entry = spool.entry(&entry.receipt_key).unwrap().unwrap();
    assert_eq!(entry.attempts, 2);
    assert!(entry.state.is_acknowledged());
}

#[tokio::test]
async fn acknowledged_entries_prune_after_retention_but_pending_entries_remain() {
    let dir = tempfile::tempdir().unwrap();
    let mut limits = test_limits();
    limits.acknowledged_retention = ChronoDuration::hours(1);
    let spool = Spool::open(dir.path(), limits, test_policy(3)).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let acked = enqueued(spool.accept(&config, &payload).unwrap());

    let server = MockServer::start().await;
    mount_sequence(&server, vec![applied_response()]).await;
    let now = utc_now();
    let report = spool
        .deliver_due_at(&submitter(&server), now)
        .await
        .unwrap();
    assert_eq!(report.acknowledged, 1);
    let pending = enqueued(spool.accept(&config, &other_payload()).unwrap());

    let removed = spool
        .prune_acknowledged(now + ChronoDuration::hours(2))
        .unwrap();
    assert_eq!(removed, 1);
    assert!(spool.entry(&acked.receipt_key).unwrap().is_none());
    assert!(
        ReceiptStore::open(dir.path())
            .unwrap()
            .load(&acked.receipt_key)
            .unwrap()
            .is_none()
    );
    assert_eq!(spool.entry(&pending.receipt_key).unwrap(), Some(pending));
}

#[tokio::test]
async fn terminal_entries_are_kept_until_operator_purge() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let config = source_config();
    let payload = stop_payload();
    let entry = enqueued(spool.accept(&config, &payload).unwrap());
    let record = load_record(dir.path(), &entry.receipt_key);

    let server = MockServer::start().await;
    mount_sequence(&server, vec![ResponseTemplate::new(409)]).await;
    let now = utc_now();
    spool
        .deliver_due_at(&submitter(&server), now)
        .await
        .unwrap();
    assert_eq!(
        spool
            .prune_acknowledged(now + ChronoDuration::days(30))
            .unwrap(),
        0
    );
    assert!(
        spool
            .entry(&entry.receipt_key)
            .unwrap()
            .unwrap()
            .state
            .is_terminal()
    );

    assert!(spool.purge_terminal(&entry.receipt_key).unwrap());
    assert!(spool.entry(&entry.receipt_key).unwrap().is_none());
    assert!(
        ReceiptStore::open(dir.path())
            .unwrap()
            .load(&record.receipt_key)
            .unwrap()
            .is_none()
    );
}

#[test]
fn pending_entry_cannot_be_purged_as_terminal() {
    let dir = tempfile::tempdir().unwrap();
    let spool = Spool::open(dir.path(), test_limits(), test_policy(3)).unwrap();
    let entry = enqueued(spool.accept(&source_config(), &stop_payload()).unwrap());
    let error = spool.purge_terminal(&entry.receipt_key).unwrap_err();
    assert!(matches!(error, SpoolError::InvalidTransition(_)));
    assert!(spool.entry(&entry.receipt_key).unwrap().is_some());
}

#[test]
fn invalid_retry_policy_is_rejected_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let mut policy = test_policy(3);
    policy.max_attempts = 0;
    let error = Spool::open(dir.path(), test_limits(), policy).unwrap_err();
    assert!(matches!(error, SpoolError::InvalidConfig(_)));
}

#[test]
fn policy_classifies_operator_action_statuses() {
    let policy = test_policy(3);
    let now = utc_now();
    assert!(matches!(
        policy.decide(
            1,
            AttemptFailure::Http {
                status: 403,
                retry_after_secs: None
            },
            now
        ),
        iris_claude_hooks::RetryDecision::Terminal {
            cause: TerminalCause::AuthFailed { status: 403 }
        }
    ));
    assert!(matches!(
        policy.decide(
            1,
            AttemptFailure::Http {
                status: 422,
                retry_after_secs: None
            },
            now
        ),
        iris_claude_hooks::RetryDecision::Terminal {
            cause: TerminalCause::InvalidRequest { status: 422 }
        }
    ));
    let retry = policy.decide(
        1,
        AttemptFailure::Http {
            status: 429,
            retry_after_secs: Some(10),
        },
        now,
    );
    assert!(matches!(
        retry,
        iris_claude_hooks::RetryDecision::Retry { at } if at == now + ChronoDuration::seconds(10)
    ));
}
