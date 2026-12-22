//! Compiled-CLI acceptance for durable retained-history pages.
//!
//! The writer and every reader invocation are separate OS processes sharing
//! one configured durable ingest directory, so this exercises the real
//! cross-process cursor and restart boundary rather than an in-process store.

use std::process::{Command, Output};

const THREAD_ID: &str = "e19600b3-8000-570d-96c2-ee3759283b99";
const MESSAGE_ONE: &str = "864b5d78-0657-5421-b7d7-562625c5b63a";
const MESSAGE_TWO: &str = "8821a977-06d5-55dc-aa44-a7688c515f4f";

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

fn batch_json() -> String {
    serde_json::json!({
        "source": "alpha",
        "replay_key": "event-1",
        "mutations": [
            {
                "kind": "upsert_thread",
                "id": THREAD_ID,
                "source": "alpha",
                "provider_instance": "alpha.primary",
                "source_id": "chat-7",
                "title": "chat-7",
                "participants": [],
                "last_message_at": "2026-09-29T00:00:02Z",
                "unread_count": null,
                "metadata": null
            },
            {
                "kind": "append_message",
                "message": {
                    "id": MESSAGE_ONE,
                    "thread_id": THREAD_ID,
                    "source": "alpha",
                    "source_id": "m-1",
                    "sender": {
                        "id": "57bf99da-9912-556e-9da8-042d8a8eb276",
                        "source": "alpha",
                        "provider_instance": "alpha.primary",
                        "source_id": "actor-42",
                        "display_name": "Actor",
                        "avatar_url": null,
                        "metadata": {}
                    },
                    "kind": "text",
                    "body": "same body",
                    "attachments": [],
                    "timestamp": "2026-09-29T00:00:01Z",
                    "is_outbound": false,
                    "metadata": {}
                }
            },
            {
                "kind": "append_message",
                "message": {
                    "id": MESSAGE_TWO,
                    "thread_id": THREAD_ID,
                    "source": "alpha",
                    "source_id": "m-2",
                    "sender": {
                        "id": "57bf99da-9912-556e-9da8-042d8a8eb276",
                        "source": "alpha",
                        "provider_instance": "alpha.primary",
                        "source_id": "actor-42",
                        "display_name": "Actor",
                        "avatar_url": null,
                        "metadata": {}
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
                    "metadata": {}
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
        "[ingest]\nsources = [\"alpha\"]\n\n[ingest.secrets]\nalpha = \"alpha-secret\"\n",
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
        "[ingest]\nsources = [\"alpha\"]\n\n[ingest.secrets]\nalpha = \"alpha-secret\"\n",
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
