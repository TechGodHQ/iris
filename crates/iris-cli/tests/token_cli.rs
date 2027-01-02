//! Acceptance for the operator-local `iris token` surface (ISSUE-139 / T9).
//!
//! Every test spawns the compiled binary, so the process boundary is real: a
//! mint in one process is observed by a listing in another with no server
//! restart, and stdout/stderr/the authority file/the audit trail are captured as
//! bytes rather than inferred from in-process state.

use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

use serde_json::Value;
use tempfile::TempDir;

const SECRET_PREFIX: &str = "iris_sk_";

struct Fixture {
    directory: TempDir,
    authority: PathBuf,
    audit: PathBuf,
    config: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("temp dir");
        let authority = directory.path().join("token-authority.sqlite3");
        let audit = directory.path().join("audit");
        let config = directory.path().join("iris.toml");
        std::fs::write(&config, "[providers.mock]\nenabled = true\n").expect("write config");
        Self {
            directory,
            authority,
            audit,
            config,
        }
    }

    fn directory(&self) -> &Path {
        self.directory.path()
    }

    fn command() -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_iris"));
        // The fixture is explicit: no ambient authority path, audit directory or
        // provider enablement may leak in from the calling environment.
        command
            .env_remove("IRIS_ENABLED_PROVIDERS")
            .env_remove("IRIS_TOKEN_AUTHORITY_PATH")
            .env_remove("IRIS_TOKEN_AUTHORITY_GENERATION_FLOOR")
            .env_remove("IRIS_AUDIT_DIR")
            .env_remove("IRIS_CONFIG");
        command
    }

    fn token(&self, args: &[&str]) -> Output {
        let mut command = Self::command();
        command
            .arg("token")
            .args(args)
            .arg("--authority")
            .arg(&self.authority)
            .arg("--audit-dir")
            .arg(&self.audit)
            .arg("--config")
            .arg(&self.config);
        command.output().expect("run the iris binary")
    }

    fn mint(&self, extra: &[&str]) -> Output {
        let mut args = vec![
            "mint",
            "--principal",
            "P-ONE",
            "--client",
            "C-ONE",
            "--scope",
            "iris.messages.read",
            "--source",
            "mock",
            "--issuer",
            "ops",
        ];
        args.extend_from_slice(extra);
        self.token(&args)
    }

    fn list_json(&self, extra: &[&str]) -> Vec<Value> {
        let mut args = vec!["list", "--json"];
        args.extend_from_slice(extra);
        let output = self.token(&args);
        assert!(output.status.success(), "list failed: {}", stderr(&output));
        serde_json::from_slice(&output.stdout).expect("list --json is a JSON array")
    }

    fn audit_text(&self) -> String {
        let mut text = String::new();
        collect_files(&self.audit, &mut text);
        text
    }
}

fn collect_files(path: &Path, text: &mut String) {
    let Ok(entries) = std::fs::read_dir(path) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_files(&path, text);
        } else if let Ok(body) = std::fs::read_to_string(&path) {
            text.push_str(&body);
        }
    }
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn authority_bytes(fixture: &Fixture) -> String {
    let bytes = std::fs::read(&fixture.authority).expect("read the authority file");
    String::from_utf8_lossy(&bytes).into_owned()
}

fn token_id(record: &Value) -> String {
    record["token_id"].as_str().expect("token id").to_owned()
}

#[test]
fn mint_prints_the_secret_once_on_stdout_and_a_second_process_sees_it() {
    let fixture = Fixture::new();
    let minted = fixture.mint(&[]);
    assert!(minted.status.success(), "mint failed: {}", stderr(&minted));

    let secret = stdout(&minted);
    let secret = secret.trim_end_matches('\n');
    assert!(
        secret.starts_with(SECRET_PREFIX),
        "the secret carries the documented prefix: {secret:?}"
    );
    let body = secret.trim_start_matches(SECRET_PREFIX);
    assert_eq!(body.len(), 64, "two independent UUIDv4 draws, hex encoded");
    assert!(
        body.chars().all(|c| c.is_ascii_hexdigit()),
        "the secret body is hexadecimal"
    );

    let diagnostics = stderr(&minted);
    assert!(
        diagnostics.contains("minted token"),
        "the summary goes to stderr: {diagnostics}"
    );
    assert!(
        !diagnostics.contains(secret),
        "the secret never reaches stderr or the tracing log"
    );

    // The authority store holds only the digest.
    let authority = authority_bytes(&fixture);
    assert!(
        !authority.contains(secret),
        "the authority file must never contain the secret"
    );

    // The audit record is content-free and present.
    let audit = fixture.audit_text();
    assert!(!audit.is_empty(), "a mint writes an audit record");
    assert!(
        !audit.contains(secret),
        "the audit record must never contain the secret"
    );
    assert!(
        audit.contains("\"mint_token\""),
        "the audit action is the token-lifecycle action: {audit}"
    );
    assert!(
        audit.contains("P-ONE") && audit.contains("mock"),
        "the audit record names principal and source grants"
    );

    // A genuinely separate process reads the durable record.
    let listed = fixture.list_json(&[]);
    assert_eq!(
        listed.len(),
        1,
        "one minted token is visible to a second process"
    );
    assert_eq!(listed[0]["principal"], "P-ONE");
    assert_eq!(listed[0]["client"], "C-ONE");
    assert_eq!(
        listed[0]["scopes"],
        serde_json::json!(["iris.messages.read"])
    );
    assert_eq!(listed[0]["source_grants"], serde_json::json!(["mock"]));
    assert_eq!(listed[0]["status"], "active");
    assert!(
        !serde_json::to_string(&listed[0])
            .expect("json")
            .contains(SECRET_PREFIX),
        "the listing never renders secret material"
    );
    assert!(
        diagnostics.contains(&token_id(&listed[0])),
        "the mint summary names the same token id the listing reports"
    );
}

#[test]
fn revoke_in_a_second_process_is_durable_and_idempotent() {
    let fixture = Fixture::new();
    assert!(fixture.mint(&[]).status.success());
    let listed = fixture.list_json(&[]);
    let id = token_id(&listed[0]);

    let revoked = fixture.token(&["revoke", "--token-id", &id, "--issuer", "ops"]);
    assert!(
        revoked.status.success(),
        "revoke failed: {}",
        stderr(&revoked)
    );
    assert!(
        stdout(&revoked).contains(&format!("revoked {id}")),
        "revoke reports the token id"
    );

    // A third process sees the durable revocation.
    let listed = fixture.list_json(&[]);
    assert_eq!(listed[0]["token_id"], id.as_str());
    assert_eq!(listed[0]["status"], "revoked");

    // Revocation is terminal and idempotent: a repeat is still success and does
    // not fabricate a second state change.
    let repeated = fixture.token(&["revoke", "--token-id", &id, "--issuer", "ops"]);
    assert!(
        repeated.status.success(),
        "a repeated revoke is durable success: {}",
        stderr(&repeated)
    );
    assert!(
        stderr(&repeated).contains("state revoked"),
        "the repeat reports the terminal state: {}",
        stderr(&repeated)
    );

    let audit = fixture.audit_text();
    assert_eq!(
        audit.matches("\"revoke_token\"").count(),
        2,
        "each durable revoke attempt is audited"
    );
}

#[test]
fn revoke_by_principal_returns_the_revoked_ids() {
    let fixture = Fixture::new();
    assert!(fixture.mint(&[]).status.success());
    assert!(fixture.mint(&["--label", "second"]).status.success());

    let revoked = fixture.token(&[
        "revoke",
        "--principal",
        "P-ONE",
        "--issuer",
        "ops",
        "--json",
    ]);
    assert!(
        revoked.status.success(),
        "revoke by principal failed: {}",
        stderr(&revoked)
    );
    let value: Value = serde_json::from_slice(&revoked.stdout).expect("revoked ids json");
    assert_eq!(
        value["revoked_token_ids"].as_array().expect("array").len(),
        2,
        "both active tokens of the principal are revoked"
    );

    let listed = fixture.list_json(&[]);
    assert!(
        listed.iter().all(|record| record["status"] == "revoked"),
        "every token of the principal is revoked: {listed:?}"
    );

    // A principal with nothing active is a durable no-op, not an error.
    let empty = fixture.token(&["revoke", "--principal", "P-NONE", "--issuer", "ops"]);
    assert!(empty.status.success(), "no-op revoke: {}", stderr(&empty));
    assert!(
        stderr(&empty).contains("nothing to revoke"),
        "the no-op is reported honestly"
    );
}

#[test]
fn set_grants_replaces_scopes_and_grants_with_an_audit_record() {
    let fixture = Fixture::new();
    assert!(fixture.mint(&[]).status.success());
    let id = token_id(&fixture.list_json(&[])[0]);

    let changed = fixture.token(&[
        "set-grants",
        "--token-id",
        &id,
        "--scope",
        "iris.messages.send",
        "--source",
        "all",
        "--issuer",
        "ops",
    ]);
    assert!(
        changed.status.success(),
        "set-grants failed: {}",
        stderr(&changed)
    );
    assert_eq!(stdout(&changed).trim(), id);

    let listed = fixture.list_json(&[]);
    assert_eq!(
        listed[0]["scopes"],
        serde_json::json!(["iris.messages.send"])
    );
    assert_eq!(listed[0]["source_grants"], serde_json::json!("all"));
    assert!(
        fixture.audit_text().contains("\"update_token_grants\""),
        "the grant change is audited"
    );
}

#[test]
fn expiry_window_returns_exactly_the_keys_inside_it() {
    let fixture = Fixture::new();
    assert!(
        fixture
            .mint(&["--label", "short", "--days", "3"])
            .status
            .success()
    );
    assert!(
        fixture
            .mint(&["--label", "long", "--days", "30"])
            .status
            .success()
    );

    let week = fixture.list_json(&["--expires-within-days", "7"]);
    assert_eq!(week.len(), 1, "only the 3-day key expires within a week");
    assert_eq!(week[0]["label"], "short");

    let quarter = fixture.list_json(&["--expires-within-days", "60"]);
    assert_eq!(
        quarter.len(),
        2,
        "a 60-day window contains both keys: {quarter:?}"
    );
}

#[test]
fn invalid_input_names_the_value_and_exits_2() {
    let fixture = Fixture::new();

    let unknown_scope = fixture.mint(&["--scope", "iris.bogus"]);
    assert_eq!(unknown_scope.status.code(), Some(2));
    assert!(
        stderr(&unknown_scope).contains("iris.bogus"),
        "the unknown scope is named: {}",
        stderr(&unknown_scope)
    );

    let unknown_source = fixture.mint(&["--source", "email.unknown-mailbox"]);
    assert_eq!(unknown_source.status.code(), Some(2));
    assert!(
        stderr(&unknown_source).contains("email.unknown-mailbox"),
        "the unknown source is named: {}",
        stderr(&unknown_source)
    );

    let too_long = fixture.mint(&["--days", "400"]);
    assert_eq!(too_long.status.code(), Some(2));
    assert!(
        stderr(&too_long).contains("400"),
        "the over-long lifetime is named: {}",
        stderr(&too_long)
    );

    // A rejected mint writes nothing.
    let listed = fixture.list_json(&[]);
    assert!(listed.is_empty(), "invalid input creates no record");
    assert!(
        fixture.audit_text().is_empty(),
        "invalid input writes no audit record"
    );
}

#[test]
fn refusing_operations_use_the_documented_denied_exit_code() {
    let fixture = Fixture::new();
    let missing = fixture.token(&["revoke", "--token-id", "no-such-token", "--issuer", "ops"]);
    assert_eq!(missing.status.code(), Some(4));
    assert!(
        stderr(&missing).contains("no-such-token"),
        "the unknown token id is named: {}",
        stderr(&missing)
    );

    let both = fixture.token(&[
        "revoke",
        "--token-id",
        "one",
        "--principal",
        "two",
        "--issuer",
        "ops",
    ]);
    assert_eq!(both.status.code(), Some(2));
}

#[test]
fn secret_fd_writes_the_secret_to_the_inherited_descriptor_only() {
    let fixture = Fixture::new();
    let secret_file = fixture.directory().join("secret.txt");
    let script = format!(
        "exec 3>{}; exec \"$IRIS_BIN\" token mint --principal P-ONE --client C-ONE \
         --scope iris.messages.read --issuer ops --secret-fd 3 \
         --authority {} --audit-dir {} --config {}",
        secret_file.display(),
        fixture.authority.display(),
        fixture.audit.display(),
        fixture.config.display()
    );
    let output = Command::new("/bin/sh")
        .arg("-c")
        .arg(script)
        .env("IRIS_BIN", env!("CARGO_BIN_EXE_iris"))
        .env_remove("IRIS_ENABLED_PROVIDERS")
        .env_remove("IRIS_TOKEN_AUTHORITY_PATH")
        .env_remove("IRIS_AUDIT_DIR")
        .env_remove("IRIS_CONFIG")
        .output()
        .expect("run the shell-wrapped mint");
    assert!(
        output.status.success(),
        "secret-fd mint failed: {}",
        stderr(&output)
    );
    assert!(
        stdout(&output).is_empty(),
        "the secret does not also go to stdout"
    );
    let secret = std::fs::read_to_string(&secret_file).expect("read the secret file");
    let secret = secret.trim_end_matches('\n');
    assert!(secret.starts_with(SECRET_PREFIX));
    assert!(
        !stderr(&output).contains(secret),
        "the secret does not reach stderr"
    );
    assert!(
        !authority_bytes(&fixture).contains(secret),
        "the authority stores only the digest"
    );
}

/// The acceptance sentence in the ticket: the compiled binary mints a key while
/// the server runs, the server admits it with no restart, and a revoke through
/// the same binary takes effect on the next request.
#[test]
fn the_compiled_binary_mints_and_revokes_against_a_running_server() {
    let fixture = Fixture::new();
    // Reserve a loopback port, then let `serve` bind it.
    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve a loopback port");
    let port = listener.local_addr().expect("reserved address").port();
    drop(listener);

    let mut server = Command::new(env!("CARGO_BIN_EXE_iris"))
        .arg("serve")
        .arg("--addr")
        .arg(format!("127.0.0.1:{port}"))
        .env("IRIS_CONFIG", &fixture.config)
        .env("IRIS_AUTH_MODE", "scoped_tokens")
        .env("IRIS_TOKEN_AUTHORITY_PATH", &fixture.authority)
        .env(
            "IRIS_ATTACHMENT_DIR",
            fixture.directory().join("attachments"),
        )
        .env("IRIS_AUDIT_DIR", &fixture.audit)
        .env_remove("IRIS_ENABLED_PROVIDERS")
        .env_remove("IRIS_API_TOKEN")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("start iris serve");

    let health_deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < health_deadline {
        if http_status(port, "/health", None) == Some(200) {
            break;
        }
        sleep(Duration::from_millis(50));
    }
    assert_eq!(
        http_status(port, "/health", None),
        Some(200),
        "the server must be serving before the mint runs"
    );

    let minted = fixture.mint(&["--days", "30"]);
    assert!(minted.status.success(), "mint failed: {}", stderr(&minted));
    let secret = stdout(&minted);
    let secret = secret.trim_end_matches('\n');

    // The running server admits the newly minted key without a restart.
    assert_eq!(
        http_status(port, "/threads", Some(secret)),
        Some(200),
        "the running server must admit the freshly minted key"
    );

    let id = token_id(&fixture.list_json(&[])[0]);
    let revoked = fixture.token(&["revoke", "--token-id", &id, "--issuer", "ops"]);
    assert!(
        revoked.status.success(),
        "revoke failed: {}",
        stderr(&revoked)
    );

    // The same running server refuses it on the next request, and the refusal is
    // the scoped 401 shape rather than an auth-mode fallback.
    let refused = http_get(port, "/threads", Some(secret)).expect("second request");
    let status = refused
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok());
    assert_eq!(status, Some(401), "response: {refused}");
    assert!(
        refused.contains("invalid_token"),
        "the refusal is secret-free and names the credential class: {refused}"
    );

    let _ = server.kill();
    let _ = server.wait();
}

fn http_get(port: u16, path: &str, bearer: Option<&str>) -> Option<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    let authorization = bearer.map_or_else(String::new, |secret| {
        format!("Authorization: Bearer {secret}\r\n")
    });
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n{authorization}\r\n"
    );
    stream.write_all(request.as_bytes()).ok()?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).ok()?;
    Some(String::from_utf8_lossy(&response).into_owned())
}

fn http_status(port: u16, path: &str, bearer: Option<&str>) -> Option<u16> {
    http_get(port, path, bearer)?
        .lines()
        .next()?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}
