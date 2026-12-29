//! Compiled-CLI acceptance for the generated describe contract surface.
//!
//! `iris describe` reads only the contract compiled into the binary from
//! `generated/contract.json`: no config file, no provider credentials and no
//! network. The generated argument surface takes the operation name as a
//! positional argument (`iris describe --json <operation>`); there is no
//! `--operation` flag in Hydra v0.4.2's emitted `DescribeArgs`.

use std::path::PathBuf;

use serde_json::Value;

fn contract() -> Value {
    serde_json::from_str(include_str!("../../../generated/contract.json"))
        .expect("committed contract.json is valid JSON")
}

/// A directory with no Iris config, spool or credential files, proving
/// `describe` reads only the compiled-in contract.
fn empty_dir() -> PathBuf {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("iris-describe-empty-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("empty describe directory");
    dir
}

fn run(args: &[&str]) -> std::process::Output {
    let dir = empty_dir();
    std::process::Command::new(env!("CARGO_BIN_EXE_iris"))
        .args(args)
        .current_dir(&dir)
        .env("IRIS_CONFIG", dir.join("missing-config.toml"))
        .env_remove("IRIS_API_TOKEN")
        .env_remove("IRIS_INGEST_DIR")
        .env_remove("IRIS_AUDIT_DIR")
        .env_remove("IRIS_ATTACHMENT_DIR")
        .output()
        .expect("iris CLI process starts")
}

#[test]
fn describe_json_operation_needs_no_config_or_provider() {
    let output = run(&["describe", "--json", "list_threads"]);
    assert!(
        output.status.success(),
        "describe failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let printed: Value =
        serde_json::from_slice(&output.stdout).expect("describe --json emits JSON");
    let expected = contract()["operations"]
        .as_array()
        .expect("operations array")
        .iter()
        .find(|operation| operation["name"] == "list_threads")
        .expect("list_threads is in the contract")
        .clone();
    assert_eq!(printed, expected);
    assert_eq!(printed["method"], "GET");
    assert_eq!(printed["path"], "/threads");
    let locations: Vec<&str> = printed["parameters"]
        .as_array()
        .expect("parameters array")
        .iter()
        .map(|parameter| parameter["location"].as_str().expect("parameter location"))
        .collect();
    assert!(locations.contains(&"query"), "locations: {locations:?}");
}

#[test]
fn describe_json_without_an_operation_prints_the_whole_contract() {
    let output = run(&["describe", "--json"]);
    assert!(
        output.status.success(),
        "describe failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let printed: Value =
        serde_json::from_slice(&output.stdout).expect("describe --json emits JSON");
    assert_eq!(printed, contract());
}

#[test]
fn describe_rejects_unknown_operation_names_with_exit_two() {
    let output = run(&["describe", "does_not_exist"]);
    assert!(!output.status.success());
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(output.stdout.len(), 0);
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("unknown operation: does_not_exist"),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
