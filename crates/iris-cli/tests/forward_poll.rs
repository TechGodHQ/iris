//! CLI forward-poll surface: protected-launcher proof and stable exit codes.

use std::process::Command;

use iris_core::{CredentialEpoch, LaunchChannel, PrincipalContext, PrincipalId, SurfaceKind};
use tempfile::TempDir;

const SECRET: &str = "reader-secret-a";
const KEY_HEX: &str = "0707070707070707070707070707070707070707070707070707070707070707";

fn principal() -> PrincipalId {
    PrincipalId::new("reader-a").expect("principal")
}

fn channel(dir: &TempDir) -> std::path::PathBuf {
    let frame = PrincipalContext::reader(principal(), CredentialEpoch::new(5));
    let channel = LaunchChannel::create(
        dir.path(),
        SurfaceKind::DirectCli,
        &frame,
        SECRET,
        "",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs(),
        600,
    )
    .expect("channel");
    channel.root().to_path_buf()
}

fn config(dir: &TempDir) -> std::path::PathBuf {
    let path = dir.path().join("iris.toml");
    std::fs::write(
        &path,
        format!(
            r#"
[providers.mock]
enabled = true

[providers.mock.credentials]
fixture = "forward-v1"

[[trusted_context.readers]]
secret = "{SECRET}"
principal_id = "reader-a"
credential_epoch = 5

[forward_cursor]
current_key_id = "test-key"
current_key_hex = "{KEY_HEX}"
"#
        ),
    )
    .expect("config written");
    path
}

fn run(
    dir: &TempDir,
    config: &std::path::Path,
    channel: &std::path::Path,
    args: &[&str],
) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_iris"))
        .args(args)
        .env("IRIS_CONFIG", config)
        .env("IRIS_OWNER_INDEX_DIR", dir.path().join("owner-index"))
        .env("IRIS_LAUNCH_CHANNEL", channel)
        .env("IRIS_AUDIT_DIR", dir.path().join("audit"))
        .env("IRIS_ATTACHMENT_DIR", dir.path().join("attachments"))
        .output()
        .expect("run iris")
}

#[test]
fn poll_threads_bootstrap_succeeds_through_the_launcher_proof() {
    let dir = TempDir::new().unwrap();
    let config = config(&dir);
    let channel_dir = TempDir::new().unwrap();
    let channel = channel(&channel_dir);
    let output = run(
        &dir,
        &config,
        &channel,
        &["poll-threads", "--provider-instance", "mock"],
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let value: serde_json::Value = serde_json::from_str(&stdout).expect("JSON page");
    assert!(value.get("next_since").is_some(), "{stdout}");
    assert_eq!(value["items"].as_array().unwrap().len(), 0);
}

#[test]
fn invalid_cursor_exits_non_zero_with_the_stable_code() {
    let dir = TempDir::new().unwrap();
    let config = config(&dir);
    let channel_dir = TempDir::new().unwrap();
    let channel = channel(&channel_dir);
    let output = run(
        &dir,
        &config,
        &channel,
        &[
            "poll-threads",
            "--provider-instance",
            "mock",
            "--since",
            "not-a-cursor",
        ],
    );
    assert!(!output.status.success(), "invalid cursor must fail");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("invalid_forward_cursor"),
        "stable code missing: {stderr}"
    );
}
