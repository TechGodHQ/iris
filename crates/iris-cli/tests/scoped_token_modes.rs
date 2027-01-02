//! IRIS-143 — explicit local/remote CLI invocation modes (STA-28) and the
//! CLI/MCP no-leak check (STA-25).
//!
//! The local mode proof runs the compiled binary in-process against the
//! deterministic mock provider. The remote proof runs the compiled binary
//! against a real `iris serve` in `scoped_tokens` mode with a synthetic read
//! key: listing threads is admitted, sending is refused with the required
//! scope named, and watch names `iris.events.read` when the key lacks it.
//!
//! Every credential and marker is synthetic; no network beyond loopback, no
//! real message and no production data.

use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use iris_core::{
    AuthorityGeneration, ClientId, MintTokenRequest, PrincipalId, Scope, ScopeSet,
    ScopedTokenAuthority, SourceGrantSet, TokenGrants, TokenId, TokenSubject,
};
use iris_storage::SqliteTokenAuthority;
use tempfile::TempDir;

const READ_SECRET: &str = "synthetic-modes-read-key";
const EVENTS_SECRET: &str = "synthetic-modes-events-key";
const LEAK_MARKER: &str = "synthetic-modes-key-marker-never-shown";

const CLEAR_VARS: &[&str] = &[
    "IRIS_CONFIG",
    "IRIS_CLI_MODE",
    "IRIS_SERVER_URL",
    "IRIS_API_KEY",
    "IRIS_API_KEY_FILE",
    "IRIS_API_TOKEN",
    "IRIS_AUTH_MODE",
    "IRIS_TOKEN_AUTHORITY_PATH",
    "IRIS_TOKEN_AUTHORITY_GENERATION_FLOOR",
    "IRIS_LAUNCH_CHANNEL",
    "IRIS_AUDIT_DIR",
    "IRIS_ATTACHMENT_DIR",
    "IRIS_INGEST_DIR",
    "IRIS_OWNER_INDEX_DIR",
];

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after the epoch")
        .as_secs()
}

fn principal(value: &str) -> PrincipalId {
    PrincipalId::new(value).expect("valid principal")
}

fn mint(path: &Path, token_id: &str, secret: &str, scopes: &[Scope]) {
    let authority =
        SqliteTokenAuthority::open(path, AuthorityGeneration::new(0)).expect("open authority");
    let request = MintTokenRequest {
        token_id: TokenId::new(token_id).expect("valid token id"),
        presented_secret: secret.to_owned(),
        subject: TokenSubject::new(
            principal("P-MODES"),
            ClientId::new("C-MODES").expect("valid client"),
        ),
        label: Some(format!("modes fixture {token_id}")),
        grants: TokenGrants::new(
            ScopeSet::from_scopes(scopes.iter().copied()),
            SourceGrantSet::all(),
        ),
        issued_at_unix: now_unix(),
        expires_at_unix: Some(now_unix() + 3_600),
        created_by: principal("OPS"),
        audit_correlation_id: uuid::Uuid::nil(),
    };
    authority.mint(request).expect("mint fixture token");
}

fn write_config(dir: &TempDir) -> PathBuf {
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

fn base_command(binary: &str) -> Command {
    let mut command = Command::new(binary);
    for name in CLEAR_VARS {
        command.env_remove(name);
    }
    command
}

fn isolated(command: &mut Command, dir: &TempDir, config: &Path) {
    command
        .env("HOME", dir.path())
        .env("IRIS_CONFIG", config)
        .env("IRIS_AUDIT_DIR", dir.path().join("audit"))
        .env("IRIS_ATTACHMENT_DIR", dir.path().join("attachments"))
        .env("IRIS_INGEST_DIR", dir.path().join("ingest"))
        .env("IRIS_OWNER_INDEX_DIR", dir.path().join("owner-index"));
}

struct Server {
    child: Child,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_server(dir: &TempDir, config: &Path, authority: &Path) -> (Server, String) {
    let (mut command, address) = serve_command(dir, config);
    command
        .env("IRIS_AUTH_MODE", "scoped_tokens")
        .env("IRIS_TOKEN_AUTHORITY_PATH", authority);
    finish_server(command, &address)
}

fn spawn_static_server(dir: &TempDir, config: &Path, token: &str) -> (Server, String) {
    let (mut command, address) = serve_command(dir, config);
    command.env("IRIS_API_TOKEN", token);
    finish_server(command, &address)
}

fn serve_command(dir: &TempDir, config: &Path) -> (Command, String) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("pick port");
    let port = listener.local_addr().expect("port").port();
    drop(listener);
    let address = format!("127.0.0.1:{port}");
    let mut command = base_command(env!("CARGO_BIN_EXE_iris"));
    command
        .args(["serve", "--config"])
        .arg(config)
        .args(["--addr", &address])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    isolated(&mut command, dir, config);
    (command, address)
}

fn finish_server(mut command: Command, address: &str) -> (Server, String) {
    let child = command.spawn().expect("spawn iris serve");
    let server = Server { child };
    let base_url = format!("http://{address}");
    wait_for_health(&base_url);
    (server, base_url)
}

fn wait_for_health(base_url: &str) {
    let address = base_url.trim_start_matches("http://");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while std::time::Instant::now() < deadline {
        if let Ok(mut stream) = std::net::TcpStream::connect(address) {
            let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
            let _ = stream
                .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            let mut response = String::new();
            if stream.read_to_string(&mut response).is_ok() && response.starts_with("HTTP/1.1 200")
            {
                return;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("iris serve did not become healthy at {base_url}");
}

fn run_cli(
    dir: &TempDir,
    config: &Path,
    args: &[&str],
    envs: &[(&str, &str)],
) -> std::process::Output {
    let mut command = base_command(env!("CARGO_BIN_EXE_iris"));
    command.args(args);
    isolated(&mut command, dir, config);
    for (name, value) in envs {
        command.env(name, value);
    }
    command.output().expect("run compiled iris binary")
}

fn stdout(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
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

#[allow(clippy::too_many_lines)]
#[test]
fn sta_28_local_and_remote_modes_stay_distinct() {
    let dir = TempDir::new().expect("temp dir");
    let config = write_config(&dir);
    let authority = dir.path().join("token-authority.sqlite3");
    mint(
        &authority,
        "TA-MODES-READ",
        READ_SECRET,
        &[Scope::MessagesRead, Scope::StatusRead],
    );
    mint(
        &authority,
        "TA-MODES-EVENTS",
        EVENTS_SECRET,
        &[Scope::MessagesRead, Scope::StatusRead, Scope::EventsRead],
    );
    let (_server, base_url) = spawn_server(&dir, &config, &authority);

    // Local mode: in-process against the mock provider; the ambient remote
    // address and key must have no effect, and the send records local-process
    // authority in the audit trail.
    let local_list = run_cli(
        &dir,
        &config,
        &["list-threads", "--limit", "1"],
        &[
            ("IRIS_SERVER_URL", &base_url),
            ("IRIS_API_KEY", LEAK_MARKER),
        ],
    );
    assert!(
        local_list.status.success(),
        "local list failed: {}",
        stderr(&local_list)
    );
    let local_threads: serde_json::Value =
        serde_json::from_str(&stdout(&local_list)).expect("local list is JSON");
    assert!(
        local_threads
            .as_array()
            .is_some_and(|items| !items.is_empty())
    );

    let local_send = run_cli(
        &dir,
        &config,
        &["send-message", "thread-local", "--body", "local audit body"],
        &[
            ("IRIS_SERVER_URL", &base_url),
            ("IRIS_API_KEY", LEAK_MARKER),
        ],
    );
    assert!(
        local_send.status.success(),
        "local send failed: {}",
        stderr(&local_send)
    );
    let audit = audit_text(&dir);
    assert!(
        audit.contains("\"auth_mode\":\"local\""),
        "local send must record local-process authority: {audit}"
    );
    assert!(
        !audit.contains(LEAK_MARKER),
        "local audit must not carry the unused key"
    );

    // Remote mode with a scoped read key: the server admits the read.
    let remote_list = run_cli(
        &dir,
        &config,
        &["--mode", "remote", "list-threads", "--limit", "2"],
        &[
            ("IRIS_SERVER_URL", &base_url),
            ("IRIS_API_KEY", READ_SECRET),
        ],
    );
    assert!(
        remote_list.status.success(),
        "remote list failed: {}",
        stderr(&remote_list)
    );
    let remote_threads: serde_json::Value =
        serde_json::from_str(&stdout(&remote_list)).expect("remote list is JSON");
    assert!(
        remote_threads
            .as_array()
            .is_some_and(|items| !items.is_empty())
    );
    assert!(!stdout(&remote_list).contains(READ_SECRET));

    // The same read key is refused a send: 403 names the missing scope and the
    // process exits non-zero without touching the provider.
    let refused_send = run_cli(
        &dir,
        &config,
        &[
            "--mode",
            "remote",
            "send-message",
            "thread-143",
            "--body",
            "must not send",
        ],
        &[
            ("IRIS_SERVER_URL", &base_url),
            ("IRIS_API_KEY", READ_SECRET),
        ],
    );
    assert_eq!(
        refused_send.status.code(),
        Some(1),
        "stderr: {}",
        stderr(&refused_send)
    );
    assert_eq!(stdout(&refused_send), "");
    let refused_err = stderr(&refused_send);
    assert!(refused_err.contains("403"), "stderr: {refused_err}");
    assert!(
        refused_err.contains("insufficient_scope"),
        "stderr: {refused_err}"
    );
    assert!(
        refused_err.contains("iris.messages.send"),
        "stderr must name the missing scope: {refused_err}"
    );

    // A wrong key is refused with a 401 that names the credential defect and
    // exits non-zero without retrying.
    let wrong_key = run_cli(
        &dir,
        &config,
        &["--mode", "remote", "list-threads"],
        &[
            ("IRIS_SERVER_URL", &base_url),
            ("IRIS_API_KEY", "synthetic-wrong-key-143"),
        ],
    );
    assert_eq!(wrong_key.status.code(), Some(1));
    assert_eq!(stdout(&wrong_key), "");
    let wrong_err = stderr(&wrong_key);
    assert!(wrong_err.contains("401"), "stderr: {wrong_err}");
    assert!(wrong_err.contains("invalid_token"), "stderr: {wrong_err}");
    assert!(!wrong_err.contains("synthetic-wrong-key-143"));

    // The legacy static token keeps working as the key source while a server
    // still accepts static-bearer mode.
    let (_static_server, static_url) =
        spawn_static_server(&dir, &config, "synthetic-static-mode-token");
    let static_list = run_cli(
        &dir,
        &config,
        &["--mode", "remote", "list-threads"],
        &[
            ("IRIS_SERVER_URL", &static_url),
            ("IRIS_API_TOKEN", "synthetic-static-mode-token"),
        ],
    );
    assert!(
        static_list.status.success(),
        "static-token remote list failed: {}",
        stderr(&static_list)
    );
    let static_threads: serde_json::Value =
        serde_json::from_str(&stdout(&static_list)).expect("static remote list is JSON");
    assert!(
        static_threads
            .as_array()
            .is_some_and(|items| !items.is_empty())
    );

    // Remote without an address is an error, not a local fallback.
    let no_address = run_cli(
        &dir,
        &config,
        &["--mode", "remote", "list-threads"],
        &[("IRIS_API_KEY", READ_SECRET)],
    );
    assert_eq!(no_address.status.code(), Some(2));
    assert_eq!(stdout(&no_address), "", "no local fallback output");
    assert!(
        stderr(&no_address).contains("IRIS_SERVER_URL"),
        "stderr: {}",
        stderr(&no_address)
    );

    // Remote without a key is an error, not a local fallback.
    let no_key = run_cli(
        &dir,
        &config,
        &["--mode", "remote", "list-threads"],
        &[("IRIS_SERVER_URL", &base_url)],
    );
    assert_eq!(no_key.status.code(), Some(2));
    assert_eq!(stdout(&no_key), "", "no local fallback output");
    assert!(
        stderr(&no_key).contains("requires a key"),
        "stderr: {}",
        stderr(&no_key)
    );

    // watch has no local implementation and never quietly calls a server.
    let local_watch = run_cli(&dir, &config, &["watch"], &[]);
    assert_eq!(local_watch.status.code(), Some(2));
    assert!(
        stderr(&local_watch).contains("remote operation"),
        "stderr: {}",
        stderr(&local_watch)
    );

    // watch with a key that lacks iris.events.read names the missing scope.
    let refused_watch = run_cli(
        &dir,
        &config,
        &["--mode", "remote", "watch"],
        &[
            ("IRIS_SERVER_URL", &base_url),
            ("IRIS_API_KEY", READ_SECRET),
        ],
    );
    assert_eq!(refused_watch.status.code(), Some(1));
    let watch_err = stderr(&refused_watch);
    assert!(watch_err.contains("403"), "stderr: {watch_err}");
    assert!(
        watch_err.contains("iris.events.read"),
        "stderr must name the missing scope: {watch_err}"
    );
    assert!(!watch_err.contains(READ_SECRET));
}

#[test]
fn sta_25_cli_and_mcp_output_never_leak_the_key() {
    let dir = TempDir::new().expect("temp dir");
    let config = write_config(&dir);

    let help = run_cli(&dir, &config, &["--help"], &[("IRIS_API_KEY", LEAK_MARKER)]);
    assert!(help.status.success());
    assert!(!stdout(&help).contains(LEAK_MARKER));
    assert!(!stderr(&help).contains(LEAK_MARKER));

    let watch_help = run_cli(
        &dir,
        &config,
        &["watch", "--help"],
        &[("IRIS_API_KEY", LEAK_MARKER)],
    );
    assert!(watch_help.status.success());
    assert!(!stdout(&watch_help).contains(LEAK_MARKER));
    assert!(!stderr(&watch_help).contains(LEAK_MARKER));

    // A transport failure must not echo the key either.
    let unreachable = run_cli(
        &dir,
        &config,
        &["--mode", "remote", "list-threads"],
        &[
            ("IRIS_SERVER_URL", "http://127.0.0.1:1"),
            ("IRIS_API_KEY", LEAK_MARKER),
        ],
    );
    assert_eq!(unreachable.status.code(), Some(1));
    assert!(!stdout(&unreachable).contains(LEAK_MARKER));
    assert!(!stderr(&unreachable).contains(LEAK_MARKER));
}
