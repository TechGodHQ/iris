//! Compiled-CLI acceptance for the outbound-history outcome contract
//! (IRIS-129 T7/T9/T10).
//!
//! Every case executes the real `iris` binary with a deterministic synthetic
//! mock provider and the real local durable writer. A structured
//! post-acceptance failure prints exactly the `OutboundSendFailure` JSON object
//! that generated HTTP returns in its error body and MCP returns as tool-error
//! content.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::Value;

fn write_config(temp: &Path, instances: &[(&str, &[(&str, &str)])]) -> PathBuf {
    let mut text = String::new();
    for (suffix, credentials) in instances {
        let _ = writeln!(text, "[providers.mock.instances.{suffix}]");
        let _ = writeln!(text, "[providers.mock.instances.{suffix}.credentials]");
        for (key, value) in *credentials {
            let _ = writeln!(text, "{key} = {value:?}");
        }
        text.push('\n');
    }
    text.push_str("[ingest]\nsources = [\"mock\"]\n");
    for (suffix, _) in instances {
        let instance = format!("mock.{suffix}");
        text.push_str("\n[[ingest.scopes]]\n");
        text.push_str("source = \"mock\"\n");
        let _ = writeln!(text, "installation_id = \"{instance}\"");
        let _ = writeln!(text, "registration_id = \"reg-{instance}\"");
    }
    let path = temp.join("iris.toml");
    std::fs::write(&path, text).expect("write CLI config");
    path
}

struct CliPaths {
    config: PathBuf,
    audit: PathBuf,
    attachments: PathBuf,
    ingest: PathBuf,
}

impl CliPaths {
    fn new(temp: &Path, instances: &[(&str, &[(&str, &str)])]) -> Self {
        Self {
            config: write_config(temp, instances),
            audit: temp.join("audit"),
            attachments: temp.join("attachments"),
            ingest: temp.join("ingest"),
        }
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_iris"));
        command
            .env("IRIS_CONFIG", &self.config)
            .env("IRIS_AUDIT_DIR", &self.audit)
            .env("IRIS_ATTACHMENT_DIR", &self.attachments)
            .env("IRIS_INGEST_DIR", &self.ingest);
        command
    }
}

fn run(command: &mut Command) -> Output {
    command.output().expect("iris CLI process starts")
}

fn stdout_json(output: &Output) -> Value {
    assert!(
        output.status.success(),
        "CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "stdout is not JSON: {error}: {}",
            String::from_utf8_lossy(&output.stdout)
        )
    })
}

/// Extract the structured failure object printed after `Error: ` on stderr.
fn stderr_failure(output: &Output) -> Value {
    assert!(
        !output.status.success(),
        "CLI unexpectedly succeeded: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    let start = stderr
        .find('{')
        .unwrap_or_else(|| panic!("no structured failure JSON on stderr: {stderr}"));
    let end = stderr.rfind('}').expect("failure JSON closes");
    serde_json::from_str(&stderr[start..=end])
        .unwrap_or_else(|error| panic!("stderr failure JSON is invalid: {error}: {stderr}"))
}

fn failure_code(failure: &Value) -> &str {
    failure["error"]
        .as_str()
        .unwrap_or_else(|| panic!("missing structured error code: {failure}"))
}

#[test]
fn compiled_cli_accepted_text_is_retained_and_read_without_a_provider() {
    let temp = tempfile::tempdir().unwrap();
    let cli = CliPaths::new(
        temp.path(),
        &[(
            "ops",
            &[
                ("mode", "accepted"),
                ("occurrence_id", "m-1"),
                ("timestamp", "2027-01-01T00:00:00Z"),
            ],
        )],
    );
    let sent = run(cli.command().args([
        "send-message",
        "--body",
        "hello from cli",
        "--provider",
        "mock.ops",
        "chat-7",
    ]));
    let message = stdout_json(&sent);
    assert_eq!(message["body"], "hello from cli");
    assert_eq!(message["source_id"], "m-1");
    assert_eq!(message["is_outbound"], true);

    let threads = run(cli.command().args(["list-threads-v2", "--limit", "200"]));
    let threads = stdout_json(&threads);
    let thread = threads["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|thread| thread["metadata"]["session_id"] == "chat-7")
        .expect("retained thread")
        .clone();
    let thread_id = thread["id"].as_str().unwrap().to_owned();

    let page = run(cli
        .command()
        .args(["list-messages-v2", &thread_id, "--limit", "200"]));
    let page = stdout_json(&page);
    let items = page["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{page}");
    assert_eq!(items[0]["body"], "hello from cli");
    assert_eq!(items[0]["timestamp"], message["timestamp"]);
    assert_eq!(items[0]["is_outbound"], true);
    assert_eq!(items[0]["metadata"]["occurrence_id"], "m-1");
    assert_eq!(page["snapshot"]["commit_generation"], 1);
}

#[test]
#[allow(clippy::too_many_lines)]
fn compiled_cli_structured_failures_match_the_declared_contract() {
    // Accepted prefix survives a later rejection.
    let temp = tempfile::tempdir().unwrap();
    let cli = CliPaths::new(
        temp.path(),
        &[(
            "prefix",
            &[
                ("mode", "accepted-prefix-then-rejected"),
                ("occurrence_id", "m-1"),
            ],
        )],
    );
    let attachment = temp.path().join("first.png");
    std::fs::write(&attachment, [1_u8, 2, 3]).unwrap();
    let output = run(cli.command().args([
        "send-message",
        "--body",
        "with attachment",
        "--provider",
        "mock.prefix",
        "--attach",
        attachment.to_str().unwrap(),
        "--attach-mime",
        "image/png",
        "chat-7",
    ]));
    let failure = stderr_failure(&output);
    assert_eq!(failure_code(&failure), "outbound_partial_failure");
    assert_eq!(failure["automatic_retry"], false);
    assert_eq!(
        failure["accepted_prefixes"][0]["occurrence_id"],
        "m-1-prefix"
    );
    assert!(
        failure["later_failure"]
            .as_str()
            .unwrap()
            .contains("mock later request was rejected"),
        "{failure}"
    );

    // Ambiguity exposes only the source-supported reconciliation key.
    let temp = tempfile::tempdir().unwrap();
    let cli = CliPaths::new(
        temp.path(),
        &[("ops", &[("mode", "ambiguous"), ("occurrence_id", "m-1")])],
    );
    let output = run(cli.command().args([
        "send-message",
        "--body",
        "uncertain",
        "--provider",
        "mock.ops",
        "chat-7",
    ]));
    let failure = stderr_failure(&output);
    assert_eq!(failure_code(&failure), "outbound_ambiguous");
    assert_eq!(failure["automatic_retry"], false);
    assert_eq!(failure["reconciliation"]["occurrence_id"], "m-1");
    assert_eq!(failure["reconciliation"]["thread_source_id"], "chat-7");

    // Reusing one accepted identity with a different immutable payload is a
    // typed conflict and writes nothing further.
    let temp = tempfile::tempdir().unwrap();
    let cli = CliPaths::new(
        temp.path(),
        &[
            ("ops", &[("occurrence_id", "m-1")]),
            ("empty", &[("occurrence_id", "never")]),
        ],
    );
    let first = run(cli.command().args([
        "send-message",
        "--body",
        "first",
        "--provider",
        "mock.ops",
        "chat-7",
    ]));
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let output = run(cli.command().args([
        "send-message",
        "--body",
        "different",
        "--provider",
        "mock.ops",
        "chat-7",
    ]));
    let failure = stderr_failure(&output);
    assert!(
        matches!(
            failure_code(&failure),
            "outbound_identity_conflict" | "outbound_replay_conflict"
        ),
        "{failure}"
    );
    assert_eq!(failure["automatic_retry"], false);
    assert_eq!(failure["accepted"]["occurrence_id"], "m-1");

    let threads = stdout_json(&run(cli.command().args([
        "list-threads-v2",
        "--limit",
        "200",
    ])));
    let thread = threads["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|thread| thread["metadata"]["session_id"] == "chat-7")
        .expect("retained thread");
    let page = stdout_json(&run(cli.command().args([
        "list-messages-v2",
        thread["id"].as_str().unwrap(),
        "--limit",
        "200",
    ])));
    assert_eq!(page["items"].as_array().unwrap().len(), 1, "{page}");
    assert_eq!(page["items"][0]["body"], "first");
}

#[test]
fn compiled_cli_source_echo_is_idempotent_and_instances_stay_isolated() {
    let temp = tempfile::tempdir().unwrap();
    let cli = CliPaths::new(
        temp.path(),
        &[
            (
                "ops-a",
                &[
                    ("occurrence_id", "m-1"),
                    ("timestamp", "2027-01-01T00:00:00Z"),
                ],
            ),
            (
                "ops-b",
                &[
                    ("occurrence_id", "m-1"),
                    ("timestamp", "2027-01-01T00:00:00Z"),
                ],
            ),
        ],
    );
    for _ in 0..2 {
        let sent = run(cli.command().args([
            "send-message",
            "--body",
            "echo",
            "--provider",
            "mock.ops-a",
            "chat-7",
        ]));
        stdout_json(&sent);
    }
    let sent = run(cli.command().args([
        "send-message",
        "--body",
        "echo",
        "--provider",
        "mock.ops-b",
        "chat-7",
    ]));
    stdout_json(&sent);

    let threads = stdout_json(&run(cli.command().args([
        "list-threads-v2",
        "--limit",
        "200",
    ])));
    let items = threads["items"].as_array().unwrap();
    assert_eq!(items.len(), 2, "{threads}");
    let instances: Vec<&str> = items
        .iter()
        .filter_map(|thread| thread["metadata"]["installation_id"].as_str())
        .collect();
    assert!(instances.contains(&"mock.ops-a"), "{threads}");
    assert!(instances.contains(&"mock.ops-b"), "{threads}");
    for thread in items {
        let page = stdout_json(&run(cli.command().args([
            "list-messages-v2",
            thread["id"].as_str().unwrap(),
            "--limit",
            "200",
        ])));
        assert_eq!(page["items"].as_array().unwrap().len(), 1, "{page}");
    }
}

#[test]
fn compiled_cli_capture_and_audit_failures_are_structured() {
    // Durable writer failure after external acceptance.
    let temp = tempfile::tempdir().unwrap();
    let cli = CliPaths::new(temp.path(), &[("ops", &[("occurrence_id", "m-1")])]);
    let blocker = temp.path().join("blocked");
    std::fs::write(&blocker, b"not a directory").unwrap();
    let output = cli
        .command()
        .env("IRIS_INGEST_DIR", blocker.join("ingest"))
        .args([
            "send-message",
            "--body",
            "accepted but lost",
            "--provider",
            "mock.ops",
            "chat-7",
        ])
        .output()
        .expect("iris CLI process starts");
    let failure = stderr_failure(&output);
    assert_eq!(failure_code(&failure), "outbound_capture_failed");
    assert_eq!(failure["automatic_retry"], false);
    assert_eq!(failure["accepted"]["occurrence_id"], "m-1");

    // Provider audit append failure after the capture committed.
    let temp = tempfile::tempdir().unwrap();
    let cli = CliPaths::new(temp.path(), &[("ops", &[("occurrence_id", "m-1")])]);
    let blocker = temp.path().join("blocked-audit");
    std::fs::write(&blocker, b"not a directory").unwrap();
    let output = cli
        .command()
        .env("IRIS_AUDIT_DIR", blocker.join("audit"))
        .args([
            "send-message",
            "--body",
            "auditless",
            "--provider",
            "mock.ops",
            "chat-7",
        ])
        .output()
        .expect("iris CLI process starts");
    let failure = stderr_failure(&output);
    assert_eq!(failure_code(&failure), "outbound_audit_failed");
    assert_eq!(failure["automatic_retry"], false);
    assert_eq!(failure["accepted"]["occurrence_id"], "m-1");

    // The accepted record is still durable and readable.
    let threads = stdout_json(&run(cli.command().args([
        "list-threads-v2",
        "--limit",
        "200",
    ])));
    let thread = threads["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|thread| thread["metadata"]["session_id"] == "chat-7")
        .expect("retained thread after audit failure");
    let page = stdout_json(&run(cli.command().args([
        "list-messages-v2",
        thread["id"].as_str().unwrap(),
        "--limit",
        "200",
    ])));
    assert_eq!(page["items"].as_array().unwrap().len(), 1, "{page}");
    assert_eq!(page["items"][0]["body"], "auditless");
}
