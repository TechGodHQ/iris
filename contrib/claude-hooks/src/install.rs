//! Explicit, idempotent Claude Code settings management for the bridge hooks.
//!
//! The installer edits only the two hook arrays the bridge needs (`Stop` and
//! `Notification`), adds exactly one bridge-owned matcher group per event and
//! marks every group it creates with a stable command flag. Uninstall removes
//! only groups carrying that marker; user hooks, matchers and unrelated
//! settings are preserved. No credential is ever written into settings: the
//! managed command only runs the local `enqueue` adapter.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

use serde_json::{Map, Value, json};
use thiserror::Error;

/// The hidden flag that marks a hook group as bridge-owned.
pub const MANAGED_FLAG: &str = "--managed-by=iris-claude-hooks";

/// The hook events the bridge owns.
pub const MANAGED_EVENTS: [&str; 2] = ["Stop", "Notification"];

/// Bounded hook command timeout in seconds.
///
/// `enqueue` is a local durable write, so ten seconds is a generous outer
/// bound that still prevents a damaged state directory from stalling the
/// Claude turn indefinitely.
pub const HOOK_TIMEOUT_SECS: u64 = 10;

/// A settings file loaded from disk with its previous mode.
#[derive(Debug)]
pub struct LoadedSettings {
    /// Parsed settings document.
    pub value: Value,
    /// Whether the file existed.
    pub existed: bool,
    /// Previous Unix mode, when the file existed.
    pub mode: Option<u32>,
}

/// How one event's hook array changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventAction {
    /// The bridge-owned group already matched; nothing changed.
    Unchanged,
    /// A bridge-owned group was added.
    Added,
    /// An existing bridge-owned group was replaced or de-duplicated.
    Replaced,
    /// One or more bridge-owned groups were removed.
    Removed(usize),
}

/// The change applied to one hook event.
#[derive(Debug, Clone)]
pub struct EventChange {
    /// Event name (`Stop` or `Notification`).
    pub event: &'static str,
    /// What changed.
    pub action: EventAction,
    /// Hook array before the change, when the event was present.
    pub before: Option<Value>,
    /// Hook array after the change, when the event remains present.
    pub after: Option<Value>,
}

impl EventChange {
    /// Whether this event changed at all.
    #[must_use]
    pub const fn changed(&self) -> bool {
        !matches!(self.action, EventAction::Unchanged)
    }
}

/// The complete outcome of an install or uninstall pass.
#[derive(Debug, Clone)]
pub struct SettingsReport {
    /// Settings file that was inspected.
    pub settings_path: PathBuf,
    /// Per-event changes in [`MANAGED_EVENTS`] order.
    pub changes: Vec<EventChange>,
}

impl SettingsReport {
    /// Whether any event changed.
    #[must_use]
    pub fn changed(&self) -> bool {
        self.changes.iter().any(EventChange::changed)
    }
}

/// A settings read, shape or write failure. Diagnostics are content-free.
#[derive(Debug, Error)]
pub enum InstallError {
    /// The settings file could not be read.
    #[error("settings file could not be read: {path}: {source}")]
    Read {
        /// Settings path.
        path: PathBuf,
        /// Underlying read failure.
        #[source]
        source: io::Error,
    },
    /// The settings file is not valid JSON.
    #[error("settings file is not valid JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// The settings root is not a JSON object.
    #[error("settings file root must be a JSON object")]
    RootNotObject,
    /// The hooks value is not a JSON object.
    #[error("settings `hooks` value must be a JSON object")]
    HooksNotObject,
    /// One hook event is not a JSON array.
    #[error("settings `hooks.{event}` value must be a JSON array")]
    EventNotArray {
        /// Event name.
        event: &'static str,
    },
    /// The settings file could not be written.
    #[error("settings file could not be written: {path}: {source}")]
    Write {
        /// Settings path.
        path: PathBuf,
        /// Underlying write failure.
        #[source]
        source: io::Error,
    },
}

/// Build the exact managed hook command for an installed bridge binary.
///
/// The command only invokes the local enqueue adapter and carries the ownership
/// marker. It contains no endpoint, token, installation identity or payload.
#[must_use]
pub fn managed_command(binary: &Path) -> String {
    format!(
        "{} enqueue {MANAGED_FLAG}",
        shell_quote(&binary.to_string_lossy())
    )
}

/// Whether a hook group is owned by this bridge.
///
/// Ownership requires exactly one `command` hook whose final argument is the
/// stable marker. A group that also carries user hooks, or whose command has
/// been replaced, is left untouched.
#[must_use]
pub fn is_managed_group(group: &Value) -> bool {
    let Some(object) = group.as_object() else {
        return false;
    };
    let Some(hooks) = object.get("hooks").and_then(Value::as_array) else {
        return false;
    };
    if hooks.len() != 1 {
        return false;
    }
    let Some(hook) = hooks[0].as_object() else {
        return false;
    };
    hook.get("type").and_then(Value::as_str) == Some("command")
        && hook
            .get("command")
            .and_then(Value::as_str)
            .is_some_and(command_is_managed)
}

fn command_is_managed(command: &str) -> bool {
    command.split_whitespace().last() == Some(MANAGED_FLAG)
}

/// Load a settings document, treating an absent file as an empty object.
///
/// # Errors
/// Returns [`InstallError`] when the file cannot be read or is not valid JSON.
pub fn load_settings(path: &Path) -> Result<LoadedSettings, InstallError> {
    let read_path = resolve_existing(path);
    match fs::read_to_string(&read_path) {
        Ok(text) => {
            let value: Value = serde_json::from_str(&text).map_err(InstallError::Json)?;
            if !value.is_object() {
                return Err(InstallError::RootNotObject);
            }
            let mode = file_mode(&read_path);
            Ok(LoadedSettings {
                value,
                existed: true,
                mode,
            })
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(LoadedSettings {
            value: Value::Object(Map::new()),
            existed: false,
            mode: None,
        }),
        Err(source) => Err(InstallError::Read {
            path: read_path,
            source,
        }),
    }
}

/// Install one bridge-owned group into `Stop` and `Notification`.
///
/// The operation is idempotent: a second pass over the same command reports no
/// changes. Existing non-bridge groups and all unrelated settings are kept.
///
/// # Errors
/// Returns [`InstallError`] when the settings shape is not editable.
pub fn install_hooks(
    settings: &mut Value,
    command: &str,
) -> Result<Vec<EventChange>, InstallError> {
    let root = settings
        .as_object_mut()
        .ok_or(InstallError::RootNotObject)?;
    let hooks_value = root
        .entry("hooks")
        .or_insert_with(|| Value::Object(Map::new()));
    let hooks = hooks_value
        .as_object_mut()
        .ok_or(InstallError::HooksNotObject)?;
    let mut changes = Vec::with_capacity(MANAGED_EVENTS.len());
    for event in MANAGED_EVENTS {
        let entry = hooks
            .entry(event)
            .or_insert_with(|| Value::Array(Vec::new()));
        let array = entry
            .as_array_mut()
            .ok_or(InstallError::EventNotArray { event })?;
        let before = Some(Value::Array(array.clone()));
        let new_group = managed_group(command);
        let owned: Vec<usize> = array
            .iter()
            .enumerate()
            .filter_map(|(index, group)| is_managed_group(group).then_some(index))
            .collect();
        let action = if owned.is_empty() {
            array.push(new_group);
            EventAction::Added
        } else if owned.len() == 1 && array[owned[0]] == new_group {
            EventAction::Unchanged
        } else {
            let first = owned[0];
            for index in owned.into_iter().rev() {
                array.remove(index);
            }
            array.insert(first, new_group);
            EventAction::Replaced
        };
        let after = Some(Value::Array(array.clone()));
        changes.push(EventChange {
            event,
            action,
            before,
            after,
        });
    }
    Ok(changes)
}

/// Remove every bridge-owned group from `Stop` and `Notification`.
///
/// Only groups carrying the exact ownership marker are removed. Emptied event
/// arrays and an emptied `hooks` object are removed so an uninstall can restore
/// the previous document shape; all other settings are preserved.
///
/// # Errors
/// Returns [`InstallError`] when the settings shape is not editable.
pub fn uninstall_hooks(settings: &mut Value) -> Result<Vec<EventChange>, InstallError> {
    let Some(root) = settings.as_object_mut() else {
        return Err(InstallError::RootNotObject);
    };
    let Some(hooks_value) = root.get_mut("hooks") else {
        return Ok(unmanaged_report());
    };
    let hooks = hooks_value
        .as_object_mut()
        .ok_or(InstallError::HooksNotObject)?;
    let mut changes = Vec::with_capacity(MANAGED_EVENTS.len());
    for event in MANAGED_EVENTS {
        let Some(entry) = hooks.get_mut(event) else {
            changes.push(EventChange {
                event,
                action: EventAction::Unchanged,
                before: None,
                after: None,
            });
            continue;
        };
        let (before, removed, remaining) = {
            let array = entry
                .as_array_mut()
                .ok_or(InstallError::EventNotArray { event })?;
            let before = Value::Array(array.clone());
            let original_len = array.len();
            array.retain(|group| !is_managed_group(group));
            (before, original_len - array.len(), array.clone())
        };
        let action = if removed == 0 {
            EventAction::Unchanged
        } else {
            EventAction::Removed(removed)
        };
        let after = if remaining.is_empty() {
            hooks.remove(event);
            None
        } else {
            Some(Value::Array(remaining))
        };
        changes.push(EventChange {
            event,
            action,
            before: Some(before),
            after,
        });
    }
    if hooks.is_empty() {
        root.remove("hooks");
    }
    Ok(changes)
}

/// Count bridge-owned groups per event without editing anything.
///
/// # Errors
/// Returns [`InstallError`] when the settings shape is not readable.
pub fn count_managed_hooks(settings: &Value) -> Result<Vec<(&'static str, usize)>, InstallError> {
    let Some(root) = settings.as_object() else {
        return Err(InstallError::RootNotObject);
    };
    let Some(hooks_value) = root.get("hooks") else {
        return Ok(MANAGED_EVENTS.iter().map(|event| (*event, 0)).collect());
    };
    let hooks = hooks_value
        .as_object()
        .ok_or(InstallError::HooksNotObject)?;
    let mut counts = Vec::with_capacity(MANAGED_EVENTS.len());
    for event in MANAGED_EVENTS {
        let count = match hooks.get(event) {
            None => 0,
            Some(Value::Array(array)) => {
                array.iter().filter(|group| is_managed_group(group)).count()
            }
            Some(_) => return Err(InstallError::EventNotArray { event }),
        };
        counts.push((event, count));
    }
    Ok(counts)
}

/// Atomically write a settings document, preserving the previous mode.
///
/// # Errors
/// Returns [`InstallError::Write`] when the file cannot be written.
pub fn write_settings(
    path: &Path,
    settings: &Value,
    previous_mode: Option<u32>,
) -> Result<(), InstallError> {
    let write_path = resolve_existing(path);
    let parent = write_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf);
    fs::create_dir_all(&parent).map_err(|source| InstallError::Write {
        path: write_path.clone(),
        source,
    })?;
    let text = format!(
        "{}\n",
        serde_json::to_string_pretty(settings).map_err(InstallError::Json)?
    );
    let tmp = parent.join(format!(
        ".{}.tmp-{}",
        write_path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("settings"),
        std::process::id()
    ));
    let result = (|| -> io::Result<()> {
        let mut options = OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(previous_mode.unwrap_or(0o600));
        }
        let mut file = options.open(&tmp)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        drop(file);
        #[cfg(unix)]
        if let Some(mode) = previous_mode {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&tmp, fs::Permissions::from_mode(mode))?;
        }
        fs::rename(&tmp, &write_path)?;
        #[cfg(unix)]
        File::open(&parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result.map_err(|source| InstallError::Write {
        path: write_path,
        source,
    })
}

fn managed_group(command: &str) -> Value {
    json!({
        "hooks": [{
            "type": "command",
            "command": command,
            "timeout": HOOK_TIMEOUT_SECS,
        }]
    })
}

fn unmanaged_report() -> Vec<EventChange> {
    MANAGED_EVENTS
        .iter()
        .map(|event| EventChange {
            event,
            action: EventAction::Unchanged,
            before: None,
            after: None,
        })
        .collect()
}

fn resolve_existing(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

#[cfg(unix)]
fn file_mode(path: &Path) -> Option<u32> {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(path)
        .ok()
        .map(|metadata| metadata.permissions().mode() & 0o7777)
}

#[cfg(not(unix))]
fn file_mode(_path: &Path) -> Option<u32> {
    None
}

/// Quote one shell word for the managed command.
fn shell_quote(value: &str) -> String {
    let safe = value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || b"_./:@%+=,-".contains(&byte));
    if safe {
        value.to_owned()
    } else {
        format!("'{}'", value.replace('\'', "'\\''"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_command_contains_only_the_local_adapter() {
        let command = managed_command(Path::new("/opt/iris/bin/iris-claude-hooks"));
        assert_eq!(
            command,
            "/opt/iris/bin/iris-claude-hooks enqueue --managed-by=iris-claude-hooks"
        );
        assert!(!command.contains("token"));
        assert!(!command.contains("http"));
    }

    #[test]
    fn install_is_idempotent_and_preserves_user_hooks() {
        let mut settings = json!({
            "model": "opus",
            "hooks": {
                "Stop": [{"hooks": [{"type": "command", "command": "user-stop"}]}],
                "PreToolUse": [{"matcher": "Bash", "hooks": [{"type": "command", "command": "audit"}]}]
            }
        });
        let command = managed_command(Path::new("/bin/iris-claude-hooks"));
        let first = install_hooks(&mut settings, &command).expect("install");
        assert!(first.iter().all(EventChange::changed));
        let after_first = settings.clone();
        let second = install_hooks(&mut settings, &command).expect("second install");
        assert!(second.iter().all(|change| !change.changed()));
        assert_eq!(settings, after_first);
        assert_eq!(settings["model"], "opus");
        assert_eq!(settings["hooks"]["PreToolUse"][0]["matcher"], "Bash");
        assert_eq!(
            settings["hooks"]["Stop"][0]["hooks"][0]["command"],
            "user-stop"
        );
    }

    #[test]
    fn uninstall_removes_only_managed_groups() {
        let mut settings = json!({
            "hooks": {
                "Stop": [{"hooks": [{"type": "command", "command": "user-stop"}]}],
                "PreToolUse": [{"matcher": "Bash", "hooks": [{"type": "command", "command": "audit"}]}]
            }
        });
        let command = managed_command(Path::new("/bin/iris-claude-hooks"));
        install_hooks(&mut settings, &command).expect("install");
        let report = uninstall_hooks(&mut settings).expect("uninstall");
        assert_eq!(report[0].action, EventAction::Removed(1));
        assert_eq!(report[1].action, EventAction::Removed(1));
        assert_eq!(
            settings,
            json!({
                "hooks": {
                    "Stop": [{"hooks": [{"type": "command", "command": "user-stop"}]}],
                    "PreToolUse": [{"matcher": "Bash", "hooks": [{"type": "command", "command": "audit"}]}]
                }
            })
        );
        let again = uninstall_hooks(&mut settings).expect("second uninstall");
        assert!(again.iter().all(|change| !change.changed()));
    }

    #[test]
    fn install_replaces_a_stale_managed_command() {
        let mut settings = json!({
            "hooks": {"Stop": [{"hooks": [{"type": "command", "command": "/old/path enqueue --managed-by=iris-claude-hooks"}]}]}
        });
        let command = managed_command(Path::new("/new path/iris-claude-hooks"));
        let report = install_hooks(&mut settings, &command).expect("install");
        assert_eq!(report[0].action, EventAction::Replaced);
        assert_eq!(
            settings["hooks"]["Stop"][0]["hooks"][0]["command"],
            "'/new path/iris-claude-hooks' enqueue --managed-by=iris-claude-hooks"
        );
    }

    #[test]
    fn settings_with_foreign_shapes_fail_closed() {
        let mut settings = json!({"hooks": {"Stop": "not-an-array"}});
        assert!(install_hooks(&mut settings, "x enqueue --managed-by=iris-claude-hooks").is_err());
        let mut settings = json!({"hooks": []});
        assert!(install_hooks(&mut settings, "x y").is_err());
    }

    #[test]
    fn shell_quote_handles_spaces() {
        assert_eq!(shell_quote("/simple/path"), "/simple/path");
        assert_eq!(shell_quote("/path with space/x"), "'/path with space/x'");
    }
}
