//! Compiled-CLI acceptance for durable retained-history pages.
//!
//! The writer and every reader invocation are separate OS processes sharing
//! one configured durable ingest directory, so this exercises the real
//! cross-process cursor and restart boundary rather than an in-process store.

use std::process::{Command, Output};

const THREAD_ID: &str = "c2d20ef5-f2a2-5ea2-a2af-ca58c62e50a3";
const CONTACT_ID: &str = "135f5dda-5074-5bc8-8def-31c6519e214e";
const MESSAGE_ONE: &str = "f28c235d-ab0f-5074-8742-ffb2ebbd5be6";
const MESSAGE_TWO: &str = "04ce79a8-1892-5511-86e2-a942c0a97ed2";
const THREAD_SOURCE_ID: &str = "ingest/v1/thread/MjI6aXJpcy5pbmdlc3RlZC1pbmJveC92MTY6dGhyZWFkNTphbHBoYTIwOmluc3RhbGwtY2xpLXJldGFpbmVkNjpjaGF0LTc";
const CONTACT_SOURCE_ID: &str = "ingest/v1/contact/MjI6aXJpcy5pbmdlc3RlZC1pbmJveC92MTc6Y29udGFjdDU6YWxwaGEyMDppbnN0YWxsLWNsaS1yZXRhaW5lZDg6YWN0b3ItNDI";
const MESSAGE_ONE_SOURCE_ID: &str = "ingest/v1/message/MjI6aXJpcy5pbmdlc3RlZC1pbmJveC92MTc6bWVzc2FnZTU6YWxwaGEyMDppbnN0YWxsLWNsaS1yZXRhaW5lZDY6Y2hhdC03MzptLTE";
const MESSAGE_TWO_SOURCE_ID: &str = "ingest/v1/message/MjI6aXJpcy5pbmdlc3RlZC1pbmJveC92MTc6bWVzc2FnZTU6YWxwaGEyMDppbnN0YWxsLWNsaS1yZXRhaW5lZDY6Y2hhdC03MzptLTI";
const PROVIDER_INSTANCE: &str = "ingest/v1/MjI6aXJpcy5pbmdlc3RlZC1pbmJveC92MTE3OnByb3ZpZGVyLWluc3RhbmNlNTphbHBoYTIwOmluc3RhbGwtY2xpLXJldGFpbmVk";

fn iris(temp: &std::path::Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_iris"))
        .env("IRIS_CONFIG", temp.join("iris.toml"))
        .env("IRIS_INGEST_DIR", temp.join("ingest"))
        .env("IRIS_AUDIT_DIR", temp.join("audit"))
        .env("IRIS_ATTACHMENT_DIR", temp.join("attachments"))
        .args(args)
        .output()
        .expect("iris CLI process starts")
}

#[allow(clippy::too_many_lines)]
fn batch_json() -> String {
    serde_json::json!({
        "source": "alpha",
        "installation_id": "install-cli-retained",
        "replay_key": "event-1",
        "mutations": [
            {
                "kind": "upsert_thread",
                "id": THREAD_ID,
                "source": "alpha",
                "provider_instance": PROVIDER_INSTANCE,
                "source_id": THREAD_SOURCE_ID,
                "title": "chat-7",
                "participants": [],
                "last_message_at": "2026-09-29T00:00:02Z",
                "unread_count": null,
                "metadata": {
                    "schema_version": 1,
                    "source": "alpha",
                    "installation_id": "install-cli-retained",
                    "session_id": "chat-7"
                }
            },
            {
                "kind": "append_message",
                "message": {
                    "id": MESSAGE_ONE,
                    "thread_id": THREAD_ID,
                    "source": "alpha",
                    "source_id": MESSAGE_ONE_SOURCE_ID,
                    "sender": {
                        "id": CONTACT_ID,
                        "source": "alpha",
                        "provider_instance": PROVIDER_INSTANCE,
                        "source_id": CONTACT_SOURCE_ID,
                        "display_name": "Actor",
                        "avatar_url": null,
                        "metadata": {
                            "schema_version": 1,
                            "source": "alpha",
                            "installation_id": "install-cli-retained",
                            "actor_id": "actor-42"
                        }
                    },
                    "kind": "text",
                    "body": "same body",
                    "attachments": [],
                    "timestamp": "2026-09-29T00:00:01Z",
                    "is_outbound": false,
                    "metadata": {
                        "schema_version": 1,
                        "source": "alpha",
                        "installation_id": "install-cli-retained",
                        "session_id": "chat-7",
                        "occurrence_id": "m-1",
                        "direction": "inbound"
                    }
                }
            },
            {
                "kind": "append_message",
                "message": {
                    "id": MESSAGE_TWO,
                    "thread_id": THREAD_ID,
                    "source": "alpha",
                    "source_id": MESSAGE_TWO_SOURCE_ID,
                    "sender": {
                        "id": CONTACT_ID,
                        "source": "alpha",
                        "provider_instance": PROVIDER_INSTANCE,
                        "source_id": CONTACT_SOURCE_ID,
                        "display_name": "Actor",
                        "avatar_url": null,
                        "metadata": {
                            "schema_version": 1,
                            "source": "alpha",
                            "installation_id": "install-cli-retained",
                            "actor_id": "actor-42"
                        }
                    },
                    "kind": "text",
                    "body": "second",
                    "attachments": [{
                        "id": "12345678-1234-5678-1234-567812345678",
                        "mime_type": "text/plain",
                        "url": "iris://attachment/12345678-1234-5678-1234-567812345678",
                        "filename": "note.txt",
                        "size": 4
                    }],
                    "timestamp": "2026-09-29T00:00:02Z",
                    "is_outbound": false,
                    "metadata": {
                        "schema_version": 1,
                        "source": "alpha",
                        "installation_id": "install-cli-retained",
                        "session_id": "chat-7",
                        "occurrence_id": "m-2",
                        "direction": "inbound"
                    }
                }
            }
        ],
        "cursor": null,
        "audit": null
    })
    .to_string()
}

#[test]
fn retained_v2_pages_survive_independent_cli_processes_and_restart() {
    let temp = tempfile::tempdir().expect("temporary test directory");
    std::fs::write(
        temp.path().join("iris.toml"),
        "[ingest]\nsources = [\"alpha\"]\n\n[ingest.secrets]\nalpha = \"alpha-secret\"\n\n[[ingest.scopes]]\nsource = \"alpha\"\ninstallation_id = \"install-cli-retained\"\nregistration_id = \"reg-cli-retained\"\n",
    )
    .expect("write ingest config");

    let batch = batch_json();
    let written = iris(temp.path(), &["ingest-batch", "--batch", &batch]);
    assert!(
        written.status.success(),
        "ingest failed: {}",
        String::from_utf8_lossy(&written.stderr)
    );

    let first = iris(
        temp.path(),
        &["list-messages-v2", THREAD_ID, "--limit", "1"],
    );
    assert!(
        first.status.success(),
        "first page failed: {}",
        String::from_utf8_lossy(&first.stderr)
    );
    let first: serde_json::Value = serde_json::from_slice(&first.stdout).expect("first page JSON");
    assert_eq!(first["items"].as_array().unwrap().len(), 1);
    assert_eq!(first["items"][0]["id"], MESSAGE_ONE);
    assert_eq!(first["items"][0]["body"], "same body");
    assert_eq!(first["snapshot"]["commit_generation"], 1);
    let cursor = first["next_cursor"]
        .as_str()
        .expect("first page cursor")
        .to_owned();

    // A fresh process, not a process-heap cursor, resumes the snapshot.
    let second = iris(
        temp.path(),
        &[
            "list-messages-v2",
            THREAD_ID,
            "--limit",
            "1",
            "--cursor",
            &cursor,
        ],
    );
    assert!(
        second.status.success(),
        "second page failed: {}",
        String::from_utf8_lossy(&second.stderr)
    );
    let second: serde_json::Value =
        serde_json::from_slice(&second.stdout).expect("second page JSON");
    assert_eq!(second["items"].as_array().unwrap().len(), 1);
    assert_eq!(second["items"][0]["id"], MESSAGE_TWO);
    assert_eq!(second["snapshot"]["commit_generation"], 1);
    assert_eq!(second["coverage"]["attachment_content"], "complete");
    assert!(second["next_cursor"].is_null());

    let malformed = iris(
        temp.path(),
        &[
            "list-messages-v2",
            THREAD_ID,
            "--limit",
            "1",
            "--cursor",
            "not-a-token",
        ],
    );
    assert!(!malformed.status.success());
    assert!(
        String::from_utf8_lossy(&malformed.stderr).contains("retained_cursor_invalid"),
        "stderr: {}",
        String::from_utf8_lossy(&malformed.stderr)
    );
}

#[test]
fn retained_v2_cli_reports_unacquired_history_honestly() {
    let temp = tempfile::tempdir().expect("temporary test directory");
    std::fs::write(
        temp.path().join("iris.toml"),
        "[ingest]\nsources = [\"alpha\"]\n\n[ingest.secrets]\nalpha = \"alpha-secret\"\n\n[[ingest.scopes]]\nsource = \"alpha\"\ninstallation_id = \"install-cli-retained\"\nregistration_id = \"reg-cli-retained\"\n",
    )
    .expect("write ingest config");

    let threads = iris(temp.path(), &["list-threads-v2"]);
    assert!(
        threads.status.success(),
        "threads page failed: {}",
        String::from_utf8_lossy(&threads.stderr)
    );
    let threads: serde_json::Value =
        serde_json::from_slice(&threads.stdout).expect("threads page JSON");
    assert_eq!(threads["items"].as_array().unwrap().len(), 0);
    assert_eq!(threads["coverage"]["status"], "not_acquired");
    assert_eq!(threads["coverage"]["reason"], "not_yet_synchronized");
}
