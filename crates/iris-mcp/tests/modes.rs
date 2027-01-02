//! IRIS-143 — stdio MCP invocation modes (STA-28) and the MCP no-leak check
//! (STA-25).
//!
//! The stdio host runs local-process mode with the deterministic mock
//! provider; `remote-http` must report unavailable instead of claiming success
//! or falling back. Synthetic key markers must never reach stdout, stderr,
//! tool output or the audit trail.

use std::{
    io::Write,
    path::Path,
    process::{Command, Stdio},
};

use tempfile::TempDir;

const LEAK_MARKER: &str = "synthetic-mcp-key-marker-never-shown";

const CLEAR_VARS: &[&str] = &[
    "IRIS_CONFIG",
    "IRIS_CLI_MODE",
    "IRIS_MCP_MODE",
    "IRIS_SERVER_URL",
    "IRIS_API_KEY",
    "IRIS_API_KEY_FILE",
    "IRIS_API_TOKEN",
    "IRIS_AUTH_MODE",
    "IRIS_TOKEN_AUTHORITY_PATH",
    "IRIS_LAUNCH_CHANNEL",
    "IRIS_AUDIT_DIR",
    "IRIS_ATTACHMENT_DIR",
    "IRIS_INGEST_DIR",
    "IRIS_OWNER_INDEX_DIR",
];

fn write_config(dir: &TempDir) -> std::path::PathBuf {
    let path = dir.path().join("iris.toml");
    std::fs::write(
        &path,
        r#"
[providers.mock]
enabled = true

[providers.mock.credentials]
fixture = "modes-v1"
"#,
    )
    .expect("config written");
    path
}

fn run(
    dir: &TempDir,
    config: &Path,
    mode: Option<&str>,
    key_marker: Option<&str>,
    requests: &str,
) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_iris-mcp"));
    for name in CLEAR_VARS {
        command.env_remove(name);
    }
    command
        .env("HOME", dir.path())
        .env("IRIS_CONFIG", config)
        .env("IRIS_AUDIT_DIR", dir.path().join("audit"))
        .env("IRIS_ATTACHMENT_DIR", dir.path().join("attachments"))
        .env("IRIS_INGEST_DIR", dir.path().join("ingest"))
        .env("IRIS_OWNER_INDEX_DIR", dir.path().join("owner-index"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(mode) = mode {
        command.env("IRIS_MCP_MODE", mode);
    }
    if let Some(marker) = key_marker {
        command.env("IRIS_API_KEY", marker);
    }
    let mut child = command.spawn().expect("spawn iris-mcp");
    {
        let mut stdin = child.stdin.take().expect("mcp stdin");
        // The unavailable-mode child may exit before reading: a broken pipe is
        // expected there and is not a test failure.
        let _ = stdin.write_all(requests.as_bytes());
    }
    child.wait_with_output().expect("mcp output")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn audit_text(dir: &TempDir) -> String {
    fn walk(path: &Path, text: &mut String) {
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, text);
            } else if let Ok(contents) = std::fs::read_to_string(&path) {
                text.push_str(&contents);
                text.push('\n');
            }
        }
    }
    let mut text = String::new();
    walk(&dir.path().join("audit"), &mut text);
    text
}

const LOCAL_REQUESTS: &str = concat!(
    "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{}}\n",
    "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\",\"params\":{}}\n",
    "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"send_message\",\"arguments\":{\"thread_id\":\"thread-143\",\"body\":\"local mcp body\",\"provider\":\"mock\"}}}\n",
);

#[test]
fn sta_28_mcp_local_mode_declares_local_authority_and_remote_is_unavailable() {
    let dir = TempDir::new().expect("temp dir");
    let config = write_config(&dir);

    let local = run(&dir, &config, Some("local"), None, LOCAL_REQUESTS);
    assert!(local.status.success(), "stderr: {}", text(&local.stderr));
    let stdout = text(&local.stdout);
    assert!(
        stdout.contains("Local-process authority"),
        "initialize must declare local-process authority: {stdout}"
    );
    assert!(stdout.contains("\"tools\""), "tools/list result: {stdout}");
    assert!(stdout.contains("\"id\":3"), "send response: {stdout}");
    assert!(
        audit_text(&dir).contains("\"auth_mode\":\"local\""),
        "MCP local send must record local-process authority"
    );

    let remote = run(&dir, &config, Some("remote-http"), None, LOCAL_REQUESTS);
    assert_eq!(remote.status.code(), Some(1));
    let stderr = text(&remote.stderr);
    assert!(stderr.contains("unavailable"), "stderr: {stderr}");
    assert!(stderr.contains("remote MCP HTTP mode"), "stderr: {stderr}");
}

#[test]
fn sta_25_mcp_output_never_leaks_the_key() {
    let dir = TempDir::new().expect("temp dir");
    let config = write_config(&dir);

    let local = run(
        &dir,
        &config,
        Some("local"),
        Some(LEAK_MARKER),
        LOCAL_REQUESTS,
    );
    assert!(local.status.success(), "stderr: {}", text(&local.stderr));
    assert!(!text(&local.stdout).contains(LEAK_MARKER));
    assert!(!text(&local.stderr).contains(LEAK_MARKER));

    let remote = run(
        &dir,
        &config,
        Some("remote-http"),
        Some(LEAK_MARKER),
        LOCAL_REQUESTS,
    );
    assert_eq!(remote.status.code(), Some(1));
    assert!(!text(&remote.stdout).contains(LEAK_MARKER));
    assert!(!text(&remote.stderr).contains(LEAK_MARKER));
}
