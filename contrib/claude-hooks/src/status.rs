//! Content-free queue, installation and probe status for operators.

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::{
    config::{CONTRACT_VERSION, HookEnvConfig},
    entry::{EntryState, TerminalCause},
    install::count_managed_hooks,
    policy::{DEFAULT_ACKNOWLEDGED_RETENTION_DAYS, SpoolLimits},
    probe::VersionProbe,
    spool::Spool,
};

/// Maximum per-entry diagnostics returned by one status report.
const MAX_STATUS_ENTRIES: usize = 200;

/// Counts and bounds of the local spool.
#[derive(Debug, Clone, Serialize)]
pub struct QueueStatus {
    /// Live entry files.
    pub entries: usize,
    /// Total on-disk bytes of records, entries and quarantine files.
    pub bytes: u64,
    /// Entries waiting for a delivery attempt.
    pub pending: usize,
    /// Entries with an attempt in progress or recoverable after interruption.
    pub in_flight: usize,
    /// Entries acknowledged by Iris and awaiting retention pruning.
    pub acknowledged: usize,
    /// Entries in an explicit terminal state.
    pub terminal: usize,
    /// Earliest pending `next_attempt_at`, when one exists.
    pub oldest_due_at: Option<DateTime<Utc>>,
    /// Terminal entry counts keyed by content-free cause code.
    pub terminal_causes: BTreeMap<String, usize>,
}

/// Settled capacity and retention bounds.
#[derive(Debug, Clone, Serialize)]
pub struct LimitsStatus {
    /// Largest accepted normalized batch, in bytes.
    pub max_event_bytes: u64,
    /// Largest number of live spool entries.
    pub max_entries: usize,
    /// Largest total on-disk footprint.
    pub max_bytes: u64,
    /// Acknowledged-entry retention in days.
    pub acknowledged_retention_days: i64,
}

/// One content-free spool entry summary.
#[derive(Debug, Clone, Serialize)]
pub struct EntryStatus {
    /// Stable bridge-owned receipt key (an opaque hash, not payload content).
    pub receipt_key: String,
    /// Delivery state code.
    pub state: String,
    /// Delivery attempts started.
    pub attempts: u32,
    /// Most recent HTTP status observed.
    pub last_status: Option<u16>,
    /// Most recent content-free failure class.
    pub last_failure: Option<String>,
    /// When the entry was durably enqueued.
    pub enqueued_at: DateTime<Utc>,
    /// Next scheduled attempt for pending entries.
    pub next_attempt_at: Option<DateTime<Utc>>,
    /// Terminal cause code, when terminal.
    pub terminal_cause: Option<String>,
}

/// Bridge-owned hook counts in one settings file.
#[derive(Debug, Clone, Serialize)]
pub struct SettingsStatus {
    /// Settings file inspected.
    pub path: PathBuf,
    /// Bridge-owned group counts by event.
    pub managed_groups: BTreeMap<String, usize>,
}

/// The complete status report.
#[derive(Debug, Clone, Serialize)]
pub struct StatusReport {
    /// Hook contract implemented by this package.
    pub contract: &'static str,
    /// Bridge package version.
    pub bridge_version: &'static str,
    /// Durable state root.
    pub state_root: PathBuf,
    /// Configured ingest source, when the identity environment is present.
    pub source: Option<String>,
    /// Configured installation identity, when present.
    pub installation_id: Option<String>,
    /// Explicit content-opt-in value, when configured.
    pub content_opt_in: Option<bool>,
    /// Local queue state.
    pub queue: QueueStatus,
    /// Settled queue bounds.
    pub limits: LimitsStatus,
    /// Last recorded version probe, when one exists.
    pub probe: Option<VersionProbe>,
    /// Settings inspection, when a settings path was requested.
    pub settings: Option<SettingsStatus>,
    /// Bounded per-entry diagnostics, when requested.
    pub entries: Vec<EntryStatus>,
}

/// Build a status report without creating a missing state directory.
///
/// # Errors
/// Returns an error when an existing spool or the requested settings file
/// cannot be read.
pub fn build_status(
    state_root: &Path,
    hook: Option<&HookEnvConfig>,
    settings_path: Option<&Path>,
    include_entries: bool,
) -> anyhow::Result<StatusReport> {
    let (queue, entries) = if state_root.exists() {
        let spool = Spool::open(
            state_root,
            SpoolLimits::default(),
            crate::policy::RetryPolicy::default(),
        )?;
        let (queue, mut entries) = queue_status(&spool)?;
        if !include_entries {
            entries.clear();
        }
        entries.truncate(MAX_STATUS_ENTRIES);
        (queue, entries)
    } else {
        (empty_queue(), Vec::new())
    };
    let limits = SpoolLimits::default();
    let probe = read_probe(state_root);
    let settings = match settings_path {
        None => None,
        Some(path) => {
            let loaded = crate::install::load_settings(path)?;
            let counts = count_managed_hooks(&loaded.value)?;
            Some(SettingsStatus {
                path: path.to_path_buf(),
                managed_groups: counts
                    .into_iter()
                    .map(|(event, count)| (event.to_owned(), count))
                    .collect(),
            })
        }
    };
    Ok(StatusReport {
        contract: CONTRACT_VERSION,
        bridge_version: env!("CARGO_PKG_VERSION"),
        state_root: state_root.to_path_buf(),
        source: hook.map(|config| config.source.clone()),
        installation_id: hook.map(|config| config.installation_id.clone()),
        content_opt_in: hook.map(|config| config.content_opt_in),
        queue,
        limits: LimitsStatus {
            max_event_bytes: limits.max_event_bytes,
            max_entries: limits.max_entries,
            max_bytes: limits.max_bytes,
            acknowledged_retention_days: DEFAULT_ACKNOWLEDGED_RETENTION_DAYS,
        },
        probe,
        settings,
        entries,
    })
}

fn queue_status(spool: &Spool) -> anyhow::Result<(QueueStatus, Vec<EntryStatus>)> {
    let usage = spool.usage()?;
    let mut status = empty_queue();
    status.entries = usage.entries;
    status.bytes = usage.bytes;
    let mut entry_statuses = Vec::new();
    for entry in spool.entries()? {
        let (state, next_attempt_at, terminal_cause) = match &entry.state {
            EntryState::Pending { next_attempt_at } => {
                status.pending += 1;
                status.oldest_due_at = Some(
                    status
                        .oldest_due_at
                        .map_or(*next_attempt_at, |oldest| oldest.min(*next_attempt_at)),
                );
                ("pending", Some(*next_attempt_at), None)
            }
            EntryState::InFlight { .. } => {
                status.in_flight += 1;
                ("in_flight", None, None)
            }
            EntryState::Acknowledged { .. } => {
                status.acknowledged += 1;
                ("acknowledged", None, None)
            }
            EntryState::Terminal { cause, .. } => {
                status.terminal += 1;
                let cause = terminal_cause_code(*cause);
                *status.terminal_causes.entry(cause.clone()).or_insert(0) += 1;
                ("terminal", None, Some(cause))
            }
        };
        entry_statuses.push(EntryStatus {
            receipt_key: entry.receipt_key.clone(),
            state: state.to_owned(),
            attempts: entry.attempts,
            last_status: entry.last_status,
            last_failure: entry.last_failure.clone(),
            enqueued_at: entry.enqueued_at,
            next_attempt_at,
            terminal_cause,
        });
    }
    Ok((status, entry_statuses))
}

const fn empty_queue() -> QueueStatus {
    QueueStatus {
        entries: 0,
        bytes: 0,
        pending: 0,
        in_flight: 0,
        acknowledged: 0,
        terminal: 0,
        oldest_due_at: None,
        terminal_causes: BTreeMap::new(),
    }
}

fn terminal_cause_code(cause: TerminalCause) -> String {
    match cause {
        TerminalCause::EventTooLarge => "event_too_large".to_owned(),
        TerminalCause::AuthFailed { .. } => "auth_failed".to_owned(),
        TerminalCause::ReplayConflict => "replay_conflict".to_owned(),
        TerminalCause::InvalidRequest { .. } => "invalid_request".to_owned(),
        TerminalCause::RetryExhausted => "retry_exhausted".to_owned(),
        TerminalCause::RecordMissing => "record_missing".to_owned(),
        TerminalCause::RecordCorrupt => "record_corrupt".to_owned(),
    }
}

fn read_probe(state_root: &Path) -> Option<VersionProbe> {
    let path = state_root.join("probe.json");
    let text = fs::read_to_string(path).ok()?;
    serde_json::from_str(&text).ok()
}

/// Persist a version probe for later status reports.
///
/// # Errors
/// Returns an error when the state directory or probe file cannot be written.
pub fn save_probe(state_root: &Path, probe: &VersionProbe) -> anyhow::Result<()> {
    fs::create_dir_all(state_root)?;
    let text = serde_json::to_string_pretty(probe)?;
    fs::write(state_root.join("probe.json"), format!("{text}\n"))?;
    Ok(())
}
