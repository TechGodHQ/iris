//! End-to-end tests for the packaged `iris-claude-hooks` executable.

use std::{
    fs,
    io::Write,
    path::PathBuf,
    process::{Command, Output, Stdio},
};

use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

const STOP_PAYLOAD: &str = r#"{
  "session_id": "fixture-session-cli",
  "prompt_id": "fixture-prompt-cli",
  "transcript_path": "/synthetic/transcripts/cli.jsonl",
  "cwd": "/synthetic/projects/cli",
  "permission_mode": "default",
  "hook_event_name": "Stop",
  "stop_hook_active": false,
  "last_assistant_message": "Synthetic CLI turn finished."
}"#;

const ATTENTION_PAYLOAD: &str = r#"{
  "session_id": "fixture-session-cli",
  "hook_event_name": "Notification",
  "notification_type": "permission_prompt",
  "message": "Synthetic CLI attention."
}"#;

struct Bridge {
    dir: tempfile::TempDir,
}

impl Bridge {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().expect("tempdir"),
        }
    }

    fn state_dir(&self) -> PathBuf {
        self.dir.path().join("state")
    }

    fn settings_path(&self) -> PathBuf {
        self.dir.path().join("settings.json")
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_iris-claude-hooks"));
        self.apply_env(&mut command);
        command
    }

    /// The fixture environment every bridge invocation shares.
    fn apply_env(&self, command: &mut Command) {
        command
            .env_clear()
            .env("HOME", self.dir.path())
            .env("PATH", "/usr/bin:/bin")
            .env("IRIS_HOOK_STATE_DIR", self.state_dir())
            .env("IRIS_HOOK_SOURCE", "agent_hook")
            .env("IRIS_HOOK_INSTALLATION_ID", "fixture-installation-cli")
            .env("IRIS_HOOK_CONTENT_OPT_IN", "true")
            .env("IRIS_HOOK_PROJECT_LABEL", "fixture-project");
    }

    fn run(&self, args: &[&str], stdin: Option<&str>) -> Output {
        let mut command = self.command();
        command
            .args(args)
            .stdin(if stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command.spawn().expect("spawn bridge");
        if let Some(payload) = stdin {
            child
                .stdin
                .as_mut()
                .expect("stdin")
                .write_all(payload.as_bytes())
                .expect("write stdin");
        }
        child.wait_with_output().expect("wait for bridge")
    }

    fn enqueue(&self, payload: &str) -> Output {
        self.run(&["enqueue", "--verbose"], Some(payload))
    }

    fn status(&self) -> Value {
        self.status_args(&["status", "--json"])
    }

    fn status_with_entries(&self) -> Value {
        self.status_args(&["status", "--json", "--entries"])
    }

    fn status_args(&self, args: &[&str]) -> Value {
        let output = self.run(args, None);
        assert!(
            output.status.success(),
            "status failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).expect("status json")
    }
}

fn assert_ok(output: &Output) {
    assert!(
        output.status.success(),
        "command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn enqueue_is_local_only_and_deduplicates_the_same_occurrence() {
    let bridge = Bridge::new();
    let first = bridge.enqueue(STOP_PAYLOAD);
    assert_ok(&first);
    assert!(first.stdout.is_empty(), "hook path must not write stdout");
    let stderr = String::from_utf8_lossy(&first.stderr);
    assert!(stderr.contains("\"outcome\":\"enqueued\""), "{stderr}");

    let attention = bridge.enqueue(ATTENTION_PAYLOAD);
    assert_ok(&attention);
    assert!(
        String::from_utf8_lossy(&attention.stderr).contains("\"outcome\":\"enqueued\""),
        "{}",
        String::from_utf8_lossy(&attention.stderr)
    );

    let second = bridge.enqueue(STOP_PAYLOAD);
    assert_ok(&second);
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(
        stderr.contains("\"outcome\":\"already_enqueued\""),
        "{stderr}"
    );

    let status = bridge.status();
    assert_eq!(status["queue"]["pending"], 2);
    assert_eq!(status["queue"]["entries"], 2);
    assert_eq!(status["source"], "agent_hook");
    assert_eq!(status["content_opt_in"], true);
}

#[test]
fn non_events_are_reported_without_creating_entries() {
    let bridge = Bridge::new();
    let stop_failure = bridge.enqueue(
        r#"{"session_id":"s-1","hook_event_name":"StopFailure","error_type":"synthetic"}"#,
    );
    assert_ok(&stop_failure);
    assert!(
        String::from_utf8_lossy(&stop_failure.stderr).contains("stop_failure_unverified"),
        "{}",
        String::from_utf8_lossy(&stop_failure.stderr)
    );

    let ignored = bridge.enqueue(
        r#"{"session_id":"s-1","hook_event_name":"Notification","notification_type":"auth_success","message":"synthetic"}"#,
    );
    assert_ok(&ignored);
    assert!(
        String::from_utf8_lossy(&ignored.stderr).contains("notification_type_not_attention"),
        "{}",
        String::from_utf8_lossy(&ignored.stderr)
    );

    let malformed = bridge.enqueue("{not json");
    assert_ok(&malformed);
    assert!(
        String::from_utf8_lossy(&malformed.stderr).contains("malformed_json"),
        "{}",
        String::from_utf8_lossy(&malformed.stderr)
    );

    let status = bridge.status();
    assert_eq!(status["queue"]["entries"], 0);
    assert_eq!(status["queue"]["pending"], 0);
}

#[test]
fn oversized_event_is_terminal_and_never_submitted() {
    let bridge = Bridge::new();
    let body = "x".repeat(1_200_000);
    let payload = json!({
        "session_id": "fixture-session-large",
        "hook_event_name": "Stop",
        "stop_hook_active": false,
        "last_assistant_message": body,
    });
    let output = bridge.enqueue(&payload.to_string());
    assert_ok(&output);
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("event_too_large"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let status = bridge.status();
    assert_eq!(status["queue"]["terminal"], 1);
    assert_eq!(status["queue"]["terminal_causes"]["event_too_large"], 1);
    assert_eq!(status["queue"]["pending"], 0);
}

#[test]
fn strict_mode_reports_configuration_failure_non_zero() {
    let bridge = Bridge::new();
    let mut command = bridge.command();
    command.env_remove("IRIS_HOOK_SOURCE");
    let mut child = command
        .args(["enqueue", "--strict"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn");
    child
        .stdin
        .as_mut()
        .expect("stdin")
        .write_all(STOP_PAYLOAD.as_bytes())
        .expect("write");
    let output = child.wait_with_output().expect("wait");
    assert!(!output.status.success());
}

#[test]
fn install_is_idempotent_and_uninstall_preserves_user_settings() {
    let bridge = Bridge::new();
    let settings_path = bridge.settings_path();
    let original = json!({
        "model": "opus",
        "hooks": {
            "Stop": [{"hooks": [{"type": "command", "command": "user-stop"}]}],
            "PreToolUse": [{"matcher": "Bash", "hooks": [{"type": "command", "command": "audit"}]}]
        }
    });
    fs::write(
        &settings_path,
        serde_json::to_string_pretty(&original).unwrap(),
    )
    .expect("seed");

    let path = settings_path.to_string_lossy().into_owned();
    let first = bridge.run(
        &["install", "--settings", &path, "--apply", "--no-probe"],
        None,
    );
    assert_ok(&first);
    let installed: Value =
        serde_json::from_str(&fs::read_to_string(&settings_path).expect("read")).expect("json");
    assert_eq!(installed["model"], "opus");
    assert_eq!(
        installed["hooks"]["PreToolUse"],
        original["hooks"]["PreToolUse"]
    );
    assert_eq!(installed["hooks"]["Stop"][0], original["hooks"]["Stop"][0]);
    assert_eq!(installed["hooks"]["Stop"].as_array().unwrap().len(), 2);
    assert_eq!(
        installed["hooks"]["Notification"].as_array().unwrap().len(),
        1
    );
    let managed = installed["hooks"]["Notification"][0]["hooks"][0]["command"]
        .as_str()
        .expect("command");
    assert!(managed.ends_with("--managed-by=iris-claude-hooks"));
    assert!(!managed.contains("token"));
    assert!(!managed.contains("http"));

    let before_second = fs::read(&settings_path).expect("read");
    let second = bridge.run(
        &["install", "--settings", &path, "--apply", "--no-probe"],
        None,
    );
    assert_ok(&second);
    assert!(
        String::from_utf8_lossy(&second.stdout).contains("no changes"),
        "{}",
        String::from_utf8_lossy(&second.stdout)
    );
    assert_eq!(fs::read(&settings_path).expect("read"), before_second);

    let uninstall = bridge.run(&["uninstall", "--settings", &path, "--apply"], None);
    assert_ok(&uninstall);
    let remaining: Value =
        serde_json::from_str(&fs::read_to_string(&settings_path).expect("read")).expect("json");
    assert_eq!(remaining["model"], "opus");
    assert_eq!(remaining["hooks"]["Stop"], original["hooks"]["Stop"]);
    assert_eq!(
        remaining["hooks"]["PreToolUse"],
        original["hooks"]["PreToolUse"]
    );
    assert!(remaining["hooks"].get("Notification").is_none());

    let again = bridge.run(&["uninstall", "--settings", &path, "--apply"], None);
    assert_ok(&again);
    assert!(String::from_utf8_lossy(&again.stdout).contains("no changes"));
}

#[cfg(unix)]
#[test]
fn new_settings_file_is_written_private() {
    use std::os::unix::fs::PermissionsExt;
    let bridge = Bridge::new();
    let settings_path = bridge.settings_path();
    let path = settings_path.to_string_lossy().into_owned();
    let output = bridge.run(
        &["install", "--settings", &path, "--apply", "--no-probe"],
        None,
    );
    assert_ok(&output);
    let mode = fs::metadata(&settings_path)
        .expect("metadata")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600);
}

#[tokio::test(flavor = "multi_thread")]
async fn send_once_posts_the_declared_batch_envelope_with_bearer() {
    let bridge = Bridge::new();
    assert_ok(&bridge.enqueue(STOP_PAYLOAD));

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/ingest"))
        .respond_with(ResponseTemplate::new(201).set_body_raw(
            r#"{"outcome":"applied","committed_at":"2026-12-30T00:00:00Z"}"#,
            "application/json",
        ))
        .mount(&server)
        .await;

    let mut command = bridge.command();
    command
        .env("IRIS_INGEST_URL", format!("{}/ingest", server.uri()))
        .env("IRIS_INGEST_TOKEN", "synthetic-bearer");
    let output = command
        .args(["send", "--once"])
        .output()
        .expect("run sender");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).expect("report");
    assert_eq!(report["attempted"], 1);
    assert_eq!(report["acknowledged"], 1);

    let requests = server.received_requests().await.expect("requests");
    assert_eq!(requests.len(), 1);
    let body: Value = serde_json::from_slice(&requests[0].body).expect("envelope json");
    assert_eq!(body["batch"]["source"], "agent_hook");
    assert_eq!(body["batch"]["installation_id"], "fixture-installation-cli");
    assert_eq!(
        requests[0].headers.get("authorization").expect("auth"),
        "Bearer synthetic-bearer"
    );

    let status = bridge.status();
    assert_eq!(status["queue"]["acknowledged"], 1);
    assert_eq!(status["queue"]["pending"], 0);
}

#[test]
fn sender_refuses_plaintext_remote_and_missing_token() {
    let bridge = Bridge::new();
    let mut command = bridge.command();
    command
        .env("IRIS_INGEST_URL", "http://iris.example.com/ingest")
        .env("IRIS_INGEST_TOKEN", "synthetic");
    let remote = command.args(["send", "--once"]).output().expect("run");
    assert!(!remote.status.success());
    let stderr = String::from_utf8_lossy(&remote.stderr);
    assert!(stderr.contains("loopback"), "{stderr}");

    let mut command = bridge.command();
    command.env("IRIS_INGEST_URL", "https://iris.example.com/ingest");
    let no_token = command.args(["send", "--once"]).output().expect("run");
    assert!(!no_token.status.success());
    let stderr = String::from_utf8_lossy(&no_token.stderr);
    assert!(stderr.contains("IRIS_INGEST_TOKEN"), "{stderr}");
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_failure_is_terminal_and_requeueable_after_a_token_fix() {
    let bridge = Bridge::new();
    assert_ok(&bridge.enqueue(STOP_PAYLOAD));

    let rejecting = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/ingest"))
        .respond_with(ResponseTemplate::new(401).set_body_raw(
            r#"{"error":"invalid or missing bearer authorization"}"#,
            "application/json",
        ))
        .mount(&rejecting)
        .await;
    let mut command = bridge.command();
    command
        .env("IRIS_INGEST_URL", format!("{}/ingest", rejecting.uri()))
        .env("IRIS_INGEST_TOKEN", "wrong-token");
    let output = command
        .args(["send", "--once"])
        .output()
        .expect("run sender");
    assert!(output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout).expect("report");
    assert_eq!(report["terminal"], 1);

    let status = bridge.status_with_entries();
    assert_eq!(status["queue"]["terminal"], 1);
    assert_eq!(status["queue"]["terminal_causes"]["auth_failed"], 1);
    let entries = status["entries"].as_array().expect("entries");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["state"], "terminal");
    assert_eq!(entries[0]["terminal_cause"], "auth_failed");
    let receipt_key = entries[0]["receipt_key"].as_str().expect("receipt key");

    let requeue = bridge.run(&["requeue", receipt_key], None);
    assert_ok(&requeue);
    assert!(
        String::from_utf8_lossy(&requeue.stdout).contains("\"outcome\":\"requeued\""),
        "{}",
        String::from_utf8_lossy(&requeue.stdout)
    );

    let accepting = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/ingest"))
        .respond_with(ResponseTemplate::new(201).set_body_raw(
            r#"{"outcome":"applied","committed_at":"2026-12-30T00:00:00Z"}"#,
            "application/json",
        ))
        .mount(&accepting)
        .await;
    let mut command = bridge.command();
    command
        .env("IRIS_INGEST_URL", format!("{}/ingest", accepting.uri()))
        .env("IRIS_INGEST_TOKEN", "corrected-token");
    let output = command
        .args(["send", "--once"])
        .output()
        .expect("run sender");
    assert!(output.status.success());
    let report: Value = serde_json::from_slice(&output.stdout).expect("report");
    assert_eq!(report["acknowledged"], 1);
    assert_eq!(bridge.status()["queue"]["acknowledged"], 1);
}

#[test]
fn installed_managed_command_is_accepted_by_the_enqueue_grammar() {
    let bridge = Bridge::new();
    let command = iris_claude_hooks::install::managed_command(std::path::Path::new(env!(
        "CARGO_BIN_EXE_iris-claude-hooks"
    )));

    // Run the exact string `install` writes, through a shell, as Claude Code
    // does. The managed marker must parse and the payload must be queued.
    let mut shell = Command::new("sh");
    shell.arg("-c").arg(&command);
    bridge.apply_env(&mut shell);
    let mut child = shell
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn managed command");
    child
        .stdin
        .as_mut()
        .expect("stdin")
        .write_all(STOP_PAYLOAD.as_bytes())
        .expect("write stdin");
    let output = child.wait_with_output().expect("wait for managed command");
    assert!(
        output.status.success(),
        "managed command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stdout.is_empty(), "hook path must not write stdout");

    let status = bridge.status();
    assert_eq!(status["queue"]["pending"], 1);
    assert_eq!(status["queue"]["entries"], 1);
}
