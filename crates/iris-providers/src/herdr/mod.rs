//! Pure Herdr protocol-19 event mapping.
//!
//! Herdr is the system of record for terminal workspaces. This module turns its
//! push-event payloads into deterministic Iris write intents; the HTTP ingest
//! seam owns authentication, persistence, audit, and delivery.

use chrono::{DateTime, Utc};
use iris_core::{
    AuditAction, AuditEvent, Contact, IngestBatch, IngestMutation, IngestScope, IrisError, Message,
    MessageKind, Result, Thread, ingested_contact, ingested_message, ingested_thread,
    ingested_thread_id,
};
use serde_json::{Map, Value, json};

const SOURCE: &str = "herdr";

/// A Herdr event paired with bridge-owned replay identity and receipt time.
///
/// Protocol 19 event payloads do not contain an event ID or timestamp. The
/// bridge must attach both before submitting an event so persistence can dedupe
/// replayed spool entries without treating a later identical status update as a
/// duplicate. It must also attach the source-installation identifier that names
/// this bridge; no installation is ever inferred from the payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HerdrEvent<'a> {
    /// Stable bridge event ID used as the idempotency key.
    pub event_id: &'a str,
    /// Stable configured source-installation identifier for this bridge.
    pub installation_id: &'a str,
    /// Protocol-19 `{ event, data }` JSON payload.
    pub payload: &'a Value,
    /// Time the bridge received the event.
    pub received_at: DateTime<Utc>,
}

/// A deterministic Iris persistence intent produced from a Herdr event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HerdrIntent {
    /// Create or update a workspace-backed Iris thread.
    UpsertThread(Thread),
    /// Mark a workspace-backed thread as archived.
    ArchiveThread {
        thread_id: uuid::Uuid,
        session_id: String,
    },
    /// Create or update a detected agent contact.
    UpsertContact(Contact),
    /// Append an agent-status system message.
    AppendMessage(Message),
    /// Explicitly ignored protocol event, retained for structured logging.
    Dropped { kind: String, reason: &'static str },
}

/// Result of mapping one event, including its persistence dedupe key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HerdrMapping {
    /// Stable key for deduplicating the bridge's replayed event.
    pub dedupe_key: String,
    /// Ordered writes: contacts and threads precede messages that refer to them.
    pub intents: Vec<HerdrIntent>,
}

/// Maps one schema-tolerant protocol-19 event into ordered Iris write intents.
///
/// Unknown future event kinds and malformed payloads are deliberately dropped,
/// never panicked. Known event kinds with the fields required by their mapping
/// are converted into v1 installation-scoped Iris models.
#[allow(clippy::map_unwrap_or, clippy::too_many_lines)]
pub fn map_event(event: &HerdrEvent<'_>) -> HerdrMapping {
    if event.event_id.trim().is_empty() {
        return HerdrMapping {
            dedupe_key: "herdr:invalid-event-id".to_owned(),
            intents: dropped("unknown", "missing bridge event_id"),
        };
    }
    let Ok(scope) = event_scope(event) else {
        return HerdrMapping {
            dedupe_key: format!("herdr:{}", event.event_id),
            intents: dropped("unknown", "missing installation_id"),
        };
    };
    let data = event.payload.get("data").and_then(Value::as_object);
    let kind = event
        .payload
        .get("event")
        .and_then(Value::as_str)
        .or_else(|| {
            data.and_then(|value| value.get("type"))
                .and_then(Value::as_str)
        })
        .unwrap_or("unknown")
        .replace('.', "_");
    let dedupe_key = format!("herdr:{}", event.event_id);

    let intents = match (kind.as_str(), data) {
        ("workspace_created" | "workspace_updated" | "workspace_metadata_updated", Some(data)) => {
            data.get("workspace")
                .and_then(|workspace| workspace_thread(&scope, workspace, event.received_at))
                .map(|thread| vec![HerdrIntent::UpsertThread(thread)])
                .unwrap_or_else(|| dropped(&kind, "missing workspace identity"))
        }
        ("workspace_renamed", Some(data)) => workspace_id(data)
            .and_then(|id| {
                thread_with_metadata(
                    &scope,
                    id,
                    data.get("label").and_then(Value::as_str),
                    event.received_at,
                    json!({"event": kind}),
                )
            })
            .map(|thread| vec![HerdrIntent::UpsertThread(thread)])
            .unwrap_or_else(|| dropped(&kind, "missing workspace_id")),
        ("workspace_closed", Some(data)) => workspace_id(data)
            .map(|id| {
                vec![HerdrIntent::ArchiveThread {
                    thread_id: ingested_thread_id(&scope, id),
                    session_id: id.to_owned(),
                }]
            })
            .unwrap_or_else(|| dropped(&kind, "missing workspace_id")),
        ("workspace_moved" | "workspace_reordered", Some(data)) => {
            let ids = workspace_ids(data);
            if ids.is_empty() {
                dropped(&kind, "missing workspace identity")
            } else {
                ids.into_iter()
                    .filter_map(|id| {
                        thread_with_metadata(
                            &scope,
                            id,
                            workspace_label_for(data, id),
                            event.received_at,
                            json!({"event": kind}),
                        )
                        .map(HerdrIntent::UpsertThread)
                    })
                    .collect()
            }
        }
        ("workspace_focused", Some(data)) => focus_reconciliation_intents(
            &scope,
            &kind,
            data,
            event.payload,
            event.received_at,
            "missing workspace identity",
        ),
        ("tab_created" | "tab_closed" | "tab_renamed" | "tab_moved", Some(data)) => {
            workspace_id_from_tab_event(data)
                .and_then(|id| {
                    thread_with_metadata(
                        &scope,
                        id,
                        workspace_label(data),
                        event.received_at,
                        json!({"event": kind}),
                    )
                })
                .map(|thread| vec![HerdrIntent::UpsertThread(thread)])
                .unwrap_or_else(|| dropped(&kind, "missing workspace_id"))
        }
        ("pane_moved", Some(data)) => map_pane_moved(&scope, &kind, data, event.received_at),
        ("pane_created" | "pane_updated" | "pane_exited" | "pane_agent_detected", Some(data)) => {
            workspace_id_from_pane_event(data)
                .and_then(|id| {
                    thread_with_metadata(
                        &scope,
                        id,
                        workspace_label(data),
                        event.received_at,
                        json!({"event": kind}),
                    )
                })
                .map(|thread| vec![HerdrIntent::UpsertThread(thread)])
                .unwrap_or_else(|| dropped(&kind, "missing workspace_id"))
        }
        // Identical reconciliation bodies share one arm; the helper derives
        // the named-workspace extraction from the event kind itself.
        ("tab_focused" | "pane_focused", Some(data)) => focus_reconciliation_intents(
            &scope,
            &kind,
            data,
            event.payload,
            event.received_at,
            "missing workspace_id",
        ),
        ("pane_agent_status_changed", Some(data)) => map_agent_status(&scope, &kind, data, event),
        (
            "worktree_created"
            | "worktree_opened"
            | "worktree_removed"
            | "layout_updated"
            | "pane_output_changed"
            | "pane_output_matched"
            | "pane_scroll_changed"
            | "pane_closed",
            _,
        ) => dropped(&kind, "out of scope for v1"),
        _ => dropped(&kind, "unknown or malformed protocol event"),
    };

    HerdrMapping {
        dedupe_key,
        intents,
    }
}

/// Maps one Herdr event into the source-agnostic transactional ingest batch.
///
/// The batch contains only normalized Iris mutations. Raw Herdr payloads stay
/// at the bridge boundary and are not copied into Iris audit metadata.
pub fn map_ingest_batch(event: &HerdrEvent<'_>) -> Result<IngestBatch> {
    if event.event_id.trim().is_empty() {
        return Err(IrisError::Config(
            "Herdr ingest event requires a non-empty bridge event_id".into(),
        ));
    }
    let scope = event_scope(event)?;
    let mapping = map_event(event);
    let dropped_count = mapping
        .intents
        .iter()
        .filter(|intent| matches!(intent, HerdrIntent::Dropped { .. }))
        .count();
    let mutations = mapping
        .intents
        .into_iter()
        .filter_map(|intent| match intent {
            HerdrIntent::UpsertContact(contact) => Some(IngestMutation::UpsertContact(contact)),
            HerdrIntent::UpsertThread(thread) => Some(IngestMutation::UpsertThread(thread)),
            HerdrIntent::ArchiveThread { session_id, .. } => Some(IngestMutation::ArchiveThread {
                source: scope.source.clone(),
                installation_id: scope.installation_id.clone(),
                session_id,
            }),
            HerdrIntent::AppendMessage(message) => Some(IngestMutation::AppendMessage(message)),
            HerdrIntent::Dropped { .. } => None,
        })
        .collect::<Vec<_>>();
    let mutation_count = mutations.len();

    Ok(IngestBatch {
        source: scope.source,
        installation_id: scope.installation_id,
        replay_key: mapping.dedupe_key.clone(),
        mutations,
        cursor: None,
        audit: Some(AuditEvent {
            action: AuditAction::Normalize,
            provider: SOURCE.to_owned(),
            source_id: Some(mapping.dedupe_key),
            timestamp: event.received_at,
            metadata: json!({"mutation_count": mutation_count, "dropped_count": dropped_count}),
            caller: None,
        }),
    })
}

fn event_scope(event: &HerdrEvent<'_>) -> Result<IngestScope> {
    IngestScope::new(SOURCE, event.installation_id)
}

fn map_agent_status(
    scope: &IngestScope,
    kind: &str,
    data: &Map<String, Value>,
    event: &HerdrEvent<'_>,
) -> Vec<HerdrIntent> {
    let Some(workspace_id) = workspace_id(data) else {
        return dropped(kind, "missing workspace_id");
    };
    let Some(pane_id) = pane_id(data).filter(|id| !id.trim().is_empty()) else {
        return dropped(kind, "missing pane_id");
    };
    let status = data
        .get("agent_status")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let agent = data
        .get("agent")
        .and_then(Value::as_str)
        .or_else(|| data.get("display_agent").and_then(Value::as_str))
        .unwrap_or("unknown");
    let host = data
        .get("host")
        .and_then(Value::as_str)
        .unwrap_or("unknown-host");
    let Ok(contact) = agent_contact(scope, agent, host) else {
        return dropped(kind, "missing agent identity");
    };
    let labels = sorted_object(data.get("state_labels").and_then(Value::as_object));
    let body = format!("{agent}: {status}{}", labels_suffix(&labels));
    let Ok(message) = ingested_message(
        scope,
        workspace_id,
        event.event_id,
        contact.clone(),
        MessageKind::System,
        body,
        Vec::new(),
        event.received_at,
        false,
        json!({
            "event": kind,
            "pane_id": pane_id,
            "agent_status": status,
            "state_labels": labels,
        }),
    ) else {
        return dropped(kind, "missing message identity");
    };
    let Some(thread) = thread_with_metadata(
        scope,
        workspace_id,
        workspace_label(data),
        event.received_at,
        json!({"event": kind}),
    ) else {
        return dropped(kind, "missing workspace identity");
    };
    vec![
        HerdrIntent::UpsertContact(contact),
        HerdrIntent::UpsertThread(thread),
        HerdrIntent::AppendMessage(message),
    ]
}

fn map_pane_moved(
    scope: &IngestScope,
    kind: &str,
    data: &Map<String, Value>,
    received_at: DateTime<Utc>,
) -> Vec<HerdrIntent> {
    let mut intents = Vec::new();
    if let Some(workspace) = data.get("created_workspace")
        && let Some(thread) = workspace_thread(scope, workspace, received_at)
    {
        intents.push(HerdrIntent::UpsertThread(thread));
    }
    if let Some(closed_workspace_id) = data.get("closed_workspace_id").and_then(Value::as_str) {
        intents.push(HerdrIntent::ArchiveThread {
            thread_id: ingested_thread_id(scope, closed_workspace_id),
            session_id: closed_workspace_id.to_owned(),
        });
    }
    let current_workspace_id = workspace_id_from_pane_event(data);
    let closed_workspace_id = data.get("closed_workspace_id").and_then(Value::as_str);
    if let Some(previous_workspace_id) = data.get("previous_workspace_id").and_then(Value::as_str)
        && Some(previous_workspace_id) != current_workspace_id
        && Some(previous_workspace_id) != closed_workspace_id
        && let Some(thread) = thread_with_metadata(
            scope,
            previous_workspace_id,
            None,
            received_at,
            json!({"event": kind}),
        )
    {
        intents.push(HerdrIntent::UpsertThread(thread));
    }
    if let Some(workspace_id) = current_workspace_id
        && let Some(thread) = thread_with_metadata(
            scope,
            workspace_id,
            workspace_label(data),
            received_at,
            json!({"event": kind}),
        )
    {
        intents.push(HerdrIntent::UpsertThread(thread));
    }
    if intents.is_empty() {
        dropped(kind, "missing workspace identity")
    } else {
        intents
    }
}

/// Reconciles every workspace whose persisted focus attributes a focus event
/// can change, not just the workspace the event names.
///
/// Herdr derives both focus flags from the globally active workspace (pinned
/// v0.8.0 api.rs:814-871, creation.rs:439-505): a cross-workspace switch emits
/// workspace/tab/pane .focused events naming only the new workspace, so the
/// previously focused workspace silently loses its workspace- and pane-level
/// focus flags without an event of its own. Upsert replacement threads rebuilt
/// from `bridge.workspace_snapshots` carry the corrected flags, and unchanged
/// pane IDs/statuses make those upserts pure focus repairs. Workspaces named
/// by the event but absent from the snapshot set keep the event-derived
/// fallback thread.
fn focus_reconciliation_intents(
    scope: &IngestScope,
    kind: &str,
    data: &Map<String, Value>,
    payload: &Value,
    received_at: DateTime<Utc>,
    missing_reason: &'static str,
) -> Vec<HerdrIntent> {
    let snapshots = payload
        .pointer("/bridge/workspace_snapshots")
        .and_then(Value::as_object);
    let named: Vec<String> = match kind {
        "pane_focused" => workspace_id_from_pane_event(data)
            .into_iter()
            .map(ToOwned::to_owned)
            .collect(),
        "tab_focused" => workspace_id_from_tab_event(data)
            .into_iter()
            .map(ToOwned::to_owned)
            .collect(),
        _ => workspace_ids(data)
            .into_iter()
            .map(ToOwned::to_owned)
            .collect(),
    };
    let mut ids = named;
    if let Some(snapshots) = snapshots {
        for id in snapshots.keys() {
            if !ids.contains(id) {
                ids.push(id.clone());
            }
        }
    }
    if ids.is_empty() {
        return dropped(kind, missing_reason);
    }
    let intents = ids
        .into_iter()
        .filter_map(|id| {
            snapshots
                .and_then(|items| items.get(&id))
                .and_then(|snapshot| map_workspace_snapshot(scope, snapshot, received_at))
                .or_else(|| {
                    thread_with_metadata(
                        scope,
                        &id,
                        workspace_label_for(data, &id),
                        received_at,
                        json!({"event": kind}),
                    )
                })
                .map(HerdrIntent::UpsertThread)
        })
        .collect::<Vec<_>>();
    if intents.is_empty() {
        dropped(kind, missing_reason)
    } else {
        intents
    }
}

fn workspace_thread(
    scope: &IngestScope,
    value: &Value,
    received_at: DateTime<Utc>,
) -> Option<Thread> {
    let workspace = value.as_object()?;
    let id = workspace_id(workspace)?;
    thread_with_metadata(
        scope,
        id,
        workspace.get("label").and_then(Value::as_str),
        received_at,
        normalized_workspace_metadata(workspace),
    )
}

fn normalized_workspace_metadata(workspace: &Map<String, Value>) -> Value {
    let mut metadata = Map::new();
    for field in ["workspace_id", "label", "active_tab_id", "agent_status"] {
        if let Some(value) = workspace.get(field).filter(|value| value.is_string()) {
            metadata.insert(field.to_owned(), value.clone());
        }
    }
    for field in ["number", "pane_count", "tab_count"] {
        if let Some(value) = workspace.get(field).filter(|value| value.is_number()) {
            metadata.insert(field.to_owned(), value.clone());
        }
    }
    if let Some(value) = workspace.get("focused").filter(|value| value.is_boolean()) {
        metadata.insert("focused".to_owned(), value.clone());
    }
    if let Some(panes) = workspace.get("panes").and_then(Value::as_array) {
        let panes = panes
            .iter()
            .filter_map(normalized_pane_metadata)
            .collect::<Vec<_>>();
        metadata.insert("panes".to_owned(), Value::Array(panes));
    }
    Value::Object(metadata)
}

fn normalized_pane_metadata(value: &Value) -> Option<Value> {
    let pane = value.as_object()?;
    let mut metadata = Map::new();
    for field in [
        "pane_id",
        "workspace_id",
        "tab_id",
        "agent",
        "display_agent",
        "agent_status",
    ] {
        if let Some(value) = pane.get(field).filter(|value| value.is_string()) {
            metadata.insert(field.to_owned(), value.clone());
        }
    }
    if let Some(value) = pane.get("focused").filter(|value| value.is_boolean()) {
        metadata.insert("focused".to_owned(), value.clone());
    }
    if let Some(labels) = pane.get("state_labels").and_then(Value::as_object) {
        metadata.insert(
            "state_labels".to_owned(),
            Value::Object(
                labels
                    .iter()
                    .filter(|(_, value)| value.is_string())
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            ),
        );
    }
    Some(Value::Object(metadata))
}

/// Maps an authoritative workspace snapshot to a complete Iris thread record.
///
/// The bridge uses this when replacing partial event-derived thread updates so
/// storage's replace-on-upsert semantics cannot erase workspace metadata.
pub fn map_workspace_snapshot(
    scope: &IngestScope,
    value: &Value,
    received_at: DateTime<Utc>,
) -> Option<Thread> {
    workspace_thread(scope, value, received_at)
}

fn workspace_label(data: &Map<String, Value>) -> Option<&str> {
    data.get("workspace_label").and_then(Value::as_str)
}

fn workspace_label_for<'a>(data: &'a Map<String, Value>, workspace_id: &str) -> Option<&'a str> {
    data.get("workspace_labels")
        .and_then(|labels| labels.get(workspace_id))
        .and_then(Value::as_str)
        .or_else(|| workspace_label(data))
}

fn thread_with_metadata(
    scope: &IngestScope,
    id: &str,
    title: Option<&str>,
    at: DateTime<Utc>,
    metadata: Value,
) -> Option<Thread> {
    ingested_thread(
        scope,
        id,
        title.map(ToOwned::to_owned),
        Vec::new(),
        at,
        metadata,
    )
    .ok()
}

fn agent_contact(scope: &IngestScope, agent: &str, host: &str) -> Result<Contact> {
    let actor_id = format!("{host}:{agent}");
    ingested_contact(
        scope,
        &actor_id,
        Some(agent.to_owned()),
        None,
        json!({"host": host, "agent": agent}),
    )
}

fn workspace_id(data: &Map<String, Value>) -> Option<&str> {
    data.get("workspace_id")
        .and_then(Value::as_str)
        .or_else(|| {
            data.get("workspace")
                .and_then(|v| v.get("workspace_id"))
                .and_then(Value::as_str)
        })
}

fn workspace_ids(data: &Map<String, Value>) -> Vec<&str> {
    let mut ids = Vec::new();
    if let Some(id) = workspace_id(data) {
        ids.push(id);
    }
    if let Some(workspace_ids) = data.get("workspace_ids").and_then(Value::as_array) {
        for id in workspace_ids.iter().filter_map(Value::as_str) {
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
    }
    ids
}

fn workspace_id_from_tab_event(data: &Map<String, Value>) -> Option<&str> {
    workspace_id(data).or_else(|| {
        data.get("tab")
            .and_then(|v| v.get("workspace_id"))
            .and_then(Value::as_str)
    })
}

fn workspace_id_from_pane_event(data: &Map<String, Value>) -> Option<&str> {
    workspace_id(data).or_else(|| {
        data.get("pane")
            .and_then(|v| v.get("workspace_id"))
            .and_then(Value::as_str)
    })
}

fn pane_id(data: &Map<String, Value>) -> Option<&str> {
    data.get("pane_id").and_then(Value::as_str).or_else(|| {
        data.get("pane")
            .and_then(|v| v.get("pane_id"))
            .and_then(Value::as_str)
    })
}

fn sorted_object(object: Option<&Map<String, Value>>) -> Map<String, Value> {
    let mut entries: Vec<_> = object
        .into_iter()
        .flat_map(|object| object.iter())
        .collect();
    entries.sort_unstable_by_key(|(left, _)| *left);
    entries
        .into_iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

fn labels_suffix(labels: &Map<String, Value>) -> String {
    if labels.is_empty() {
        String::new()
    } else {
        let rendered = labels
            .iter()
            .filter_map(|(key, value)| value.as_str().map(|value| format!("{key}={value}")))
            .collect::<Vec<_>>()
            .join(", ");
        format!(" ({rendered})")
    }
}

fn dropped(kind: &str, reason: &'static str) -> Vec<HerdrIntent> {
    vec![HerdrIntent::Dropped {
        kind: kind.to_owned(),
        reason,
    }]
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;

    fn test_scope() -> IngestScope {
        IngestScope::new(SOURCE, "install-test").unwrap()
    }

    #[allow(clippy::needless_pass_by_value)]
    fn map(id: &str, event: &str, data: Value) -> HerdrMapping {
        map_event(&HerdrEvent {
            event_id: id,
            installation_id: "install-test",
            payload: &json!({"event": event, "data": data}),
            received_at: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
        })
    }

    #[test]
    fn cross_workspace_focus_reconciles_the_previous_workspace() {
        let payload = json!({
            "event": "workspace.focused",
            "data": {"workspace_id": "workspace-new", "pane_id": "pane-2"},
            "bridge": {"workspace_snapshots": {
                "workspace-old": {"workspace_id": "workspace-old", "label": "Old", "focused": false, "panes": [
                    {"pane_id": "pane-1", "workspace_id": "workspace-old", "agent_status": "working", "focused": false}
                ]},
                "workspace-new": {"workspace_id": "workspace-new", "label": "New", "focused": true, "panes": [
                    {"pane_id": "pane-2", "workspace_id": "workspace-new", "agent_status": "working", "focused": true}
                ]}
            }}
        });
        let mapping = map_event(&HerdrEvent {
            event_id: "bridge-event-focus",
            installation_id: "install-test",
            payload: &payload,
            received_at: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
        });

        let upserts: Vec<&Thread> = mapping
            .intents
            .iter()
            .filter_map(|intent| match intent {
                HerdrIntent::UpsertThread(thread) => Some(thread),
                _ => None,
            })
            .collect();
        assert_eq!(
            upserts.len(),
            2,
            "focus events must reconcile every snapshot workspace"
        );

        let previous = upserts
            .iter()
            .find(|thread| {
                thread.id == iris_core::ingested_thread_id(&test_scope(), "workspace-old")
            })
            .expect("the previously focused workspace must lose focus");
        assert_eq!(
            previous.metadata["focused"],
            json!(false),
            "workspace-level focus loss must be persisted"
        );
        let panes = previous.metadata["panes"].as_array().unwrap();
        assert_eq!(panes.len(), 1);
        assert_eq!(panes[0]["pane_id"], json!("pane-1"));
        assert_eq!(
            panes[0]["focused"],
            json!(false),
            "pane-level focus loss must be persisted"
        );
        assert_eq!(panes[0]["agent_status"], json!("working"));

        let current = upserts
            .iter()
            .find(|thread| {
                thread.id == iris_core::ingested_thread_id(&test_scope(), "workspace-new")
            })
            .expect("the newly focused workspace must be reconciled");
        assert_eq!(current.metadata["focused"], json!(true));
        let panes = current.metadata["panes"].as_array().unwrap();
        assert_eq!(panes[0]["pane_id"], json!("pane-2"));
        assert_eq!(panes[0]["focused"], json!(true));
    }

    #[test]
    fn focus_event_without_snapshots_keeps_named_fallback_thread() {
        let mapping = map(
            "bridge-event-focus",
            "workspace.focused",
            json!({"workspace_id": "workspace-new"}),
        );
        let upserts: Vec<&Thread> = mapping
            .intents
            .iter()
            .filter_map(|intent| match intent {
                HerdrIntent::UpsertThread(thread) => Some(thread),
                _ => None,
            })
            .collect();
        assert_eq!(
            upserts.len(),
            1,
            "without bridge snapshots only the named workspace is mapped"
        );
        assert_eq!(
            upserts[0].id,
            iris_core::ingested_thread_id(&test_scope(), "workspace-new")
        );
        assert_eq!(upserts[0].metadata["event"], json!("workspace_focused"));
    }

    #[test]
    fn ingest_batch_converts_status_intents_and_uses_bridge_key_for_audit() {
        let payload = json!({
            "event": "pane_agent_status_changed",
            "data": {
                "workspace_id": "workspace-1",
                "pane_id": "pane-1",
                "agent": "codex",
                "host": "endver",
                "agent_status": "working"
            }
        });
        let batch = map_ingest_batch(&HerdrEvent {
            event_id: "bridge-event-1",
            installation_id: "install-test",
            payload: &payload,
            received_at: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
        })
        .unwrap();

        assert_eq!(batch.source, "herdr");
        assert_eq!(batch.installation_id, "install-test");
        assert_eq!(batch.replay_key, "herdr:bridge-event-1");
        assert_eq!(
            batch
                .audit
                .as_ref()
                .and_then(|audit| audit.source_id.as_deref()),
            Some("herdr:bridge-event-1")
        );
        assert_eq!(batch.mutations.len(), 3);
        assert!(matches!(
            batch.mutations[0],
            IngestMutation::UpsertContact(_)
        ));
        assert!(matches!(
            batch.mutations[1],
            IngestMutation::UpsertThread(_)
        ));
        assert!(matches!(
            batch.mutations[2],
            IngestMutation::AppendMessage(_)
        ));
        batch.validate_scope().unwrap();
    }

    #[test]
    fn ingest_batch_audits_dropped_events_without_persisting_mutations() {
        let payload = json!({"event": "pane_output_changed", "data": {}});
        let batch = map_ingest_batch(&HerdrEvent {
            event_id: "bridge-event-2",
            installation_id: "install-test",
            payload: &payload,
            received_at: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
        })
        .unwrap();

        assert_eq!(batch.mutations, [] as [iris_core::IngestMutation; 0]);
        let audit = batch
            .audit
            .as_ref()
            .expect("Herdr mapper emits audit metadata");
        assert_eq!(audit.metadata["mutation_count"], 0);
        assert_eq!(audit.metadata["dropped_count"], 1);
    }

    #[test]
    fn ingest_batch_rejects_missing_bridge_identity() {
        let payload = json!({"event": "pane_output_changed", "data": {}});
        assert!(matches!(
            map_ingest_batch(&HerdrEvent {
                event_id: " ",
                installation_id: "install-test",
                payload: &payload,
                received_at: Utc::now(),
            }),
            Err(IrisError::Config(_))
        ));
    }

    #[test]
    fn ingest_batch_rejects_missing_installation_identity() {
        let payload = json!({"event": "pane_output_changed", "data": {}});
        assert!(matches!(
            map_ingest_batch(&HerdrEvent {
                event_id: "evt-1",
                installation_id: " ",
                payload: &payload,
                received_at: Utc::now(),
            }),
            Err(IrisError::Config(_))
        ));
    }

    #[test]
    fn maps_agent_status_without_copying_the_source_payload_into_metadata() {
        let mapping = map(
            "evt-1",
            "pane_agent_status_changed",
            json!({
                "workspace_id": "workspace-1", "pane_id": "pane-2", "agent": "codex",
                "agent_status": "working", "state_labels": {"branch": "main", "task": "COD-438"},
                "title": "private pane title", "private_payload": "fixture-only-do-not-forward"
            }),
        );
        assert_eq!(mapping.dedupe_key, "herdr:evt-1");
        assert_eq!(mapping.intents.len(), 3);
        let HerdrIntent::AppendMessage(message) = &mapping.intents[2] else {
            panic!("message intent")
        };
        assert_eq!(message.body, "codex: working (branch=main, task=COD-438)");
        assert_eq!(message.sender.metadata["actor_id"], "unknown-host:codex");
        assert_eq!(
            message.source_id,
            iris_core::ingested_message_source_id(&test_scope(), "workspace-1", "evt-1")
        );
        assert_eq!(
            message.thread_id,
            ingested_thread_id(&test_scope(), "workspace-1")
        );
        assert!(message.metadata.get("data").is_none());
        assert!(!message.metadata.to_string().contains("private pane title"));
        assert!(
            !message
                .metadata
                .to_string()
                .contains("fixture-only-do-not-forward")
        );
    }

    #[test]
    fn enriched_workspace_label_survives_partial_agent_status_update() {
        let mapping = map(
            "evt-labeled",
            "pane_agent_status_changed",
            json!({
                "workspace_id": "workspace-1", "workspace_label": "Iris Pilot",
                "pane_id": "pane-2", "agent": "codex", "agent_status": "working"
            }),
        );
        let HerdrIntent::UpsertThread(thread) = &mapping.intents[1] else {
            panic!("thread intent")
        };
        assert_eq!(thread.title.as_deref(), Some("Iris Pilot"));
    }

    #[test]
    fn workspace_thread_metadata_contains_only_normalized_summary_fields() {
        let mapping = map(
            "evt-workspace",
            "workspace_created",
            json!({
                "workspace": {
                    "workspace_id": "workspace-1",
                    "label": "Iris Pilot",
                    "tokens": {"access": "fixture-only-do-not-forward"},
                    "worktree": {"repo_root": "/private/repo"},
                    "private_payload": "fixture-only-do-not-forward"
                }
            }),
        );
        let HerdrIntent::UpsertThread(thread) = &mapping.intents[0] else {
            panic!("thread intent")
        };
        assert_eq!(thread.title.as_deref(), Some("Iris Pilot"));
        assert!(
            !thread
                .metadata
                .to_string()
                .contains("fixture-only-do-not-forward")
        );
        assert!(thread.metadata.get("tokens").is_none());
        assert!(thread.metadata.get("worktree").is_none());
        assert_eq!(thread.metadata["workspace_id"], "workspace-1");
        assert_eq!(thread.metadata["label"], "Iris Pilot");
    }

    #[test]
    fn workspace_snapshot_keeps_safe_pane_summary_but_drops_raw_details() {
        let snapshot = json!({
            "workspace_id": "workspace-1",
            "label": "Iris Pilot",
            "number": 1,
            "focused": true,
            "pane_count": 1,
            "tab_count": 1,
            "active_tab_id": "tab-1",
            "agent_status": "working",
            "worktree": {"repo_root": "/private/repo"},
            "tokens": {"access": "fixture-only-do-not-forward"},
            "panes": [{
                "pane_id": "pane-1",
                "workspace_id": "workspace-1",
                "tab_id": "tab-1",
                "agent": "codex",
                "agent_status": "working",
                "state_labels": {"phase": "test"},
                "title": "private pane title",
                "cwd": "/private/repo",
                "tokens": {"access": "fixture-only-do-not-forward"}
            }]
        });
        let thread = map_workspace_snapshot(
            &test_scope(),
            &snapshot,
            Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
        )
        .unwrap();
        assert_eq!(thread.metadata["panes"][0]["pane_id"], "pane-1");
        assert_eq!(thread.metadata["panes"][0]["tab_id"], "tab-1");
        assert_eq!(thread.metadata["panes"][0]["agent_status"], "working");
        assert!(!thread.metadata.to_string().contains("private pane title"));
        assert!(!thread.metadata.to_string().contains("/private/repo"));
        assert!(
            !thread
                .metadata
                .to_string()
                .contains("fixture-only-do-not-forward")
        );
    }

    #[test]
    fn accepts_dotted_kind_and_data_type_fallback_and_rejects_invalid_bridge_identity() {
        let dotted = map(
            "evt-dotted",
            "pane.agent_status_changed",
            json!({
                "workspace_id":"w", "pane_id":"p", "agent_status":"idle"
            }),
        );
        assert!(matches!(
            dotted.intents.last(),
            Some(HerdrIntent::AppendMessage(_))
        ));
        let fallback_payload = json!({"data":{"type":"pane_agent_status_changed","workspace_id":"w","pane_id":"p","agent_status":"idle"}});
        let fallback = map_event(&HerdrEvent {
            event_id: "evt-fallback",
            installation_id: "install-test",
            payload: &fallback_payload,
            received_at: Utc::now(),
        });
        assert!(matches!(
            fallback.intents.last(),
            Some(HerdrIntent::AppendMessage(_))
        ));
        let empty = map_event(&HerdrEvent {
            event_id: " ",
            installation_id: "install-test",
            payload: &fallback_payload,
            received_at: Utc::now(),
        });
        assert!(matches!(
            empty.intents.as_slice(),
            [HerdrIntent::Dropped {
                reason: "missing bridge event_id",
                ..
            }]
        ));
    }

    #[test]
    fn pane_moved_preserves_embedded_workspace_lifecycle() {
        let mapping = map(
            "move-1",
            "pane_moved",
            json!({
                "previous_workspace_id":"old", "closed_workspace_id":"old", "created_workspace":{"workspace_id":"new","label":"New"},
                "pane":{"workspace_id":"current","pane_id":"p"}
            }),
        );
        assert!(
            matches!(&mapping.intents[0], HerdrIntent::UpsertThread(thread) if thread.metadata["session_id"] == "new")
        );
        assert!(
            matches!(&mapping.intents[1], HerdrIntent::ArchiveThread { session_id, .. } if session_id == "old")
        );
        assert!(
            matches!(&mapping.intents[2], HerdrIntent::UpsertThread(thread) if thread.metadata["session_id"] == "current")
        );
    }

    #[test]
    fn pane_moved_upserts_previous_and_current_open_workspaces() {
        let mapping = map(
            "move-active-1",
            "pane_moved",
            json!({
                "previous_workspace_id": "old",
                "pane": {"workspace_id": "current", "pane_id": "p"}
            }),
        );

        let upserted_workspaces = mapping
            .intents
            .iter()
            .filter_map(|intent| match intent {
                HerdrIntent::UpsertThread(thread) => Some(thread.id),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            upserted_workspaces,
            [
                iris_core::ingested_thread_id(&test_scope(), "old"),
                iris_core::ingested_thread_id(&test_scope(), "current"),
            ]
        );
    }

    #[test]
    fn status_without_pane_identity_is_dropped() {
        let mapping = map(
            "missing-pane",
            "pane_agent_status_changed",
            json!({"workspace_id":"w","agent_status":"idle"}),
        );
        assert!(matches!(
            mapping.intents.as_slice(),
            [HerdrIntent::Dropped {
                reason: "missing pane_id",
                ..
            }]
        ));
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn maps_every_protocol_19_kind_or_explicitly_drops_it() {
        let cases = [
            (
                "workspace_created",
                json!({"workspace":{"workspace_id":"w","label":"W"}}),
                false,
            ),
            (
                "workspace_updated",
                json!({"workspace":{"workspace_id":"w"}}),
                false,
            ),
            (
                "workspace_metadata_updated",
                json!({"workspace":{"workspace_id":"w"}}),
                false,
            ),
            ("workspace_closed", json!({"workspace_id":"w"}), false),
            (
                "workspace_renamed",
                json!({"workspace_id":"w","label":"W"}),
                false,
            ),
            ("workspace_moved", json!({"workspace_id":"w"}), false),
            ("workspace_reordered", json!({"workspace_ids":["w"]}), false),
            ("workspace_focused", json!({"workspace_id":"w"}), false),
            ("worktree_created", json!({}), true),
            ("worktree_opened", json!({}), true),
            ("worktree_removed", json!({}), true),
            (
                "tab_created",
                json!({"tab":{"workspace_id":"w","tab_id":"t"}}),
                false,
            ),
            (
                "tab_closed",
                json!({"workspace_id":"w","tab_id":"t"}),
                false,
            ),
            (
                "tab_renamed",
                json!({"workspace_id":"w","tab_id":"t","label":"T"}),
                false,
            ),
            ("tab_moved", json!({"workspace_id":"w","tab_id":"t"}), false),
            (
                "tab_focused",
                json!({"workspace_id":"w","tab_id":"t"}),
                false,
            ),
            (
                "pane_created",
                json!({"pane":{"workspace_id":"w","pane_id":"p"}}),
                false,
            ),
            (
                "pane_closed",
                json!({"workspace_id":"w","pane_id":"p"}),
                true,
            ),
            (
                "pane_updated",
                json!({"pane":{"workspace_id":"w","pane_id":"p"}}),
                false,
            ),
            (
                "pane_focused",
                json!({"workspace_id":"w","pane_id":"p"}),
                false,
            ),
            (
                "pane_moved",
                json!({"pane":{"workspace_id":"w","pane_id":"p"}}),
                false,
            ),
            (
                "pane_output_changed",
                json!({"workspace_id":"w","pane_id":"p"}),
                true,
            ),
            ("pane.output_matched", json!({"pane_id":"p"}), true),
            (
                "pane.scroll_changed",
                json!({"workspace_id":"w","pane_id":"p"}),
                true,
            ),
            (
                "pane_exited",
                json!({"workspace_id":"w","pane_id":"p"}),
                false,
            ),
            (
                "pane_agent_detected",
                json!({"workspace_id":"w","pane_id":"p"}),
                false,
            ),
            (
                "pane_agent_status_changed",
                json!({"workspace_id":"w","pane_id":"p","agent_status":"idle"}),
                false,
            ),
            ("layout_updated", json!({}), true),
        ];
        for (index, (kind, data, should_drop)) in cases.into_iter().enumerate() {
            let mapping = map(&format!("event-{index}"), kind, data);
            assert!(!mapping.intents.is_empty(), "{kind}");
            assert_eq!(
                matches!(mapping.intents[0], HerdrIntent::Dropped { .. }),
                should_drop,
                "{kind}"
            );
        }
    }

    #[test]
    fn unknown_and_malformed_events_drop_without_panicking() {
        for payload in [
            json!({"event":"future_event","data":{}}),
            json!({"event":"workspace_created","data":{}}),
            json!({}),
        ] {
            let mapping = map_event(&HerdrEvent {
                event_id: "evt",
                installation_id: "install-test",
                payload: &payload,
                received_at: Utc::now(),
            });
            assert!(matches!(
                mapping.intents.as_slice(),
                [HerdrIntent::Dropped { .. }]
            ));
        }
    }

    #[test]
    fn identical_replays_keep_the_same_ids_and_dedupe_key() {
        let first = map(
            "spool-42",
            "pane_agent_status_changed",
            json!({"workspace_id":"w","pane_id":"p","agent_status":"done","agent":"hermes"}),
        );
        let second = map(
            "spool-42",
            "pane_agent_status_changed",
            json!({"workspace_id":"w","pane_id":"p","agent_status":"done","agent":"hermes"}),
        );
        assert_eq!(first, second);
    }
}
