//! Packaged `iris-claude-hooks` adapter.
//!
//! `enqueue` is the local-only Claude Code hook entrypoint: it accepts hook
//! stdin, maps it through the provider library and persists it durably in the
//! local spool without any network I/O. `send` is a separately supervised
//! process that delivers due spool entries to the configured generic Iris
//! `/ingest` operation. `install`/`uninstall` edit only bridge-owned Claude Code
//! hook groups in an explicitly named settings file.

use std::{io::Read, path::PathBuf};

use anyhow::{Context, bail};
use clap::{Args, Parser, Subcommand};
use iris_claude_hooks::{
    DeliveryReport, EntryState, IngestSubmitter, RetryPolicy, Spool, SpoolLimits, SpoolOutcome,
    TerminalCause, config,
    install::{self, EventAction, EventChange},
    probe, status,
};

/// Upper bound on raw hook stdin accepted by the local adapter. The settled
/// normalized event bound is 1 MiB; this only protects the local process from
/// unbounded reads before the mapper sees the payload.
const MAX_STDIN_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Debug, Parser)]
#[command(
    name = "iris-claude-hooks",
    version,
    about = "Local Claude Code hook bridge for the Iris generic ingest boundary"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Accept one hook payload from stdin into the local durable spool.
    Enqueue(EnqueueArgs),
    /// Run the supervised sender loop (or one pass with --once).
    Send(SendArgs),
    /// Print content-free queue, install and probe status.
    Status(StatusArgs),
    /// Requeue one operator-actionable terminal entry by receipt key.
    Requeue(RequeueArgs),
    /// Purge terminal entries and/or quarantined diagnostics.
    Purge(PurgeArgs),
    /// Install bridge-owned Stop/Notification hooks into a settings file.
    Install(InstallArgs),
    /// Remove only bridge-owned hooks from a settings file.
    Uninstall(UninstallArgs),
    /// Probe the installed Claude Code version for diagnostics only.
    #[command(name = "probe-version")]
    ProbeVersion(ProbeVersionArgs),
}

#[derive(Debug, Args)]
struct EnqueueArgs {
    /// Print one content-free outcome line on stderr.
    #[arg(long)]
    verbose: bool,
    /// Exit non-zero on local configuration or state failures. Never use this
    /// mode in a Claude Code hook entry: the adapter must not block the turn.
    #[arg(long)]
    strict: bool,
    /// Hidden ownership marker written by `install` as the final token of the
    /// managed hook command. Accepted here so the exact installed command
    /// parses; the only recognized value is the bridge's own marker.
    #[arg(long = "managed-by", value_name = "MARKER", hide = true)]
    managed_by: Option<String>,
}

#[derive(Debug, Args)]
struct SendArgs {
    /// Run exactly one delivery pass, print its report and exit.
    #[arg(long)]
    once: bool,
    /// Poll interval in seconds for the supervised loop.
    #[arg(long, value_name = "SECONDS")]
    interval_secs: Option<u64>,
}

#[derive(Debug, Args)]
struct StatusArgs {
    /// Print the machine-readable JSON report.
    #[arg(long)]
    json: bool,
    /// Also report bridge-owned groups in this settings file.
    #[arg(long, value_name = "PATH")]
    settings: Option<PathBuf>,
    /// Include up to 200 per-entry diagnostics.
    #[arg(long)]
    entries: bool,
}

#[derive(Debug, Args)]
struct RequeueArgs {
    /// Stable receipt key of one terminal entry (see `status --json --entries`).
    receipt_key: String,
}

#[derive(Debug, Args)]
struct PurgeArgs {
    /// Purge every terminal entry and its receipt record.
    #[arg(long)]
    terminal: bool,
    /// Purge content-free quarantine diagnostics.
    #[arg(long)]
    quarantine: bool,
    /// Write the purge. Without this flag only the candidate count is printed.
    #[arg(long)]
    apply: bool,
}

#[derive(Debug, Args)]
struct InstallArgs {
    /// Settings file to edit. Required so no global or repository edit is
    /// implicit.
    #[arg(long, value_name = "PATH")]
    settings: PathBuf,
    /// Write the change. Without this flag the exact planned change is printed.
    #[arg(long)]
    apply: bool,
    /// Bridge executable to reference (defaults to the running binary).
    #[arg(long, value_name = "PATH")]
    binary: Option<PathBuf>,
    /// Skip the best-effort Claude Code version probe.
    #[arg(long)]
    no_probe: bool,
    /// Claude Code binary used for the diagnostic version probe.
    #[arg(long, value_name = "BINARY", env = config::CLAUDE_BIN_ENV, default_value = "claude")]
    claude_bin: String,
}

#[derive(Debug, Args)]
struct UninstallArgs {
    /// Settings file to edit. Required so no global or repository edit is
    /// implicit.
    #[arg(long, value_name = "PATH")]
    settings: PathBuf,
    /// Write the change. Without this flag the exact planned change is printed.
    #[arg(long)]
    apply: bool,
}

#[derive(Debug, Args)]
struct ProbeVersionArgs {
    /// Claude Code binary to probe.
    #[arg(long, value_name = "BINARY", env = config::CLAUDE_BIN_ENV, default_value = "claude")]
    claude_bin: String,
    /// Print the machine-readable JSON result.
    #[arg(long)]
    json: bool,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let result: anyhow::Result<i32> = match cli.command {
        Command::Enqueue(args) => Ok(run_enqueue(&args)),
        Command::Send(args) => run_send(&args).await.map(|()| 0),
        Command::Status(args) => run_status(&args).map(|()| 0),
        Command::Requeue(args) => run_requeue(&args).map(|()| 0),
        Command::Purge(args) => run_purge(&args).map(|()| 0),
        Command::Install(args) => run_install(&args).map(|()| 0),
        Command::Uninstall(args) => run_uninstall(&args).map(|()| 0),
        Command::ProbeVersion(args) => run_probe_version(&args).map(|()| 0),
    };
    match result {
        Ok(code) => std::process::exit(code),
        Err(error) => {
            eprintln!("iris-claude-hooks: {error:#}");
            std::process::exit(1);
        }
    }
}

fn run_enqueue(args: &EnqueueArgs) -> i32 {
    match enqueue(args) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("iris-claude-hooks: enqueue skipped: {error:#}");
            i32::from(u8::from(args.strict))
        }
    }
}

fn enqueue(args: &EnqueueArgs) -> anyhow::Result<()> {
    if let Some(marker) = args.managed_by.as_deref() {
        let expected = install::MANAGED_FLAG
            .split_once('=')
            .map_or(install::MANAGED_FLAG, |(_, value)| value);
        anyhow::ensure!(
            marker == expected,
            "unrecognized --managed-by marker; expected the bridge ownership marker"
        );
    }
    let raw = read_stdin_bounded()?;
    let hook_config = config::load_hook_config().context("load bridge identity")?;
    let spool = Spool::open(
        &hook_config.state_root,
        SpoolLimits::default(),
        RetryPolicy::default(),
    )
    .context("open durable spool")?;
    let outcome = spool
        .accept_raw(&hook_config.mapper_config(), &raw)
        .context("accept hook payload")?;
    if args.verbose {
        eprintln!("{}", outcome_line(&outcome));
    }
    Ok(())
}

fn read_stdin_bounded() -> anyhow::Result<Vec<u8>> {
    let mut buffer = Vec::new();
    std::io::stdin()
        .lock()
        .take(MAX_STDIN_BYTES + 1)
        .read_to_end(&mut buffer)
        .context("read hook stdin")?;
    if u64::try_from(buffer.len()).unwrap_or(u64::MAX) > MAX_STDIN_BYTES {
        bail!("hook stdin exceeds the {MAX_STDIN_BYTES}-byte local safety bound");
    }
    Ok(buffer)
}

fn outcome_line(outcome: &SpoolOutcome) -> serde_json::Value {
    match outcome {
        SpoolOutcome::Enqueued(entry) => serde_json::json!({
            "outcome": "enqueued",
            "state": state_code(&entry.state),
        }),
        SpoolOutcome::AlreadyEnqueued(entry) => serde_json::json!({
            "outcome": "already_enqueued",
            "state": state_code(&entry.state),
        }),
        SpoolOutcome::Rejected { cause, .. } => serde_json::json!({
            "outcome": "rejected",
            "cause": terminal_cause_code(*cause),
        }),
        SpoolOutcome::Ignored { reason } => serde_json::json!({
            "outcome": "ignored",
            "reason": reason.code(),
        }),
        SpoolOutcome::MapperRejected { reason, field } => serde_json::json!({
            "outcome": "rejected",
            "reason": reason.code(),
            "field": field,
        }),
        SpoolOutcome::Unsupported { reason, hook_kind } => serde_json::json!({
            "outcome": "unsupported",
            "reason": reason.code(),
            "hook_kind": hook_kind,
        }),
    }
}

const fn state_code(state: &EntryState) -> &'static str {
    match state {
        EntryState::Pending { .. } => "pending",
        EntryState::InFlight { .. } => "in_flight",
        EntryState::Acknowledged { .. } => "acknowledged",
        EntryState::Terminal { .. } => "terminal",
    }
}

const fn terminal_cause_code(cause: TerminalCause) -> &'static str {
    match cause {
        TerminalCause::EventTooLarge => "event_too_large",
        TerminalCause::AuthFailed { .. } => "auth_failed",
        TerminalCause::ReplayConflict => "replay_conflict",
        TerminalCause::InvalidRequest { .. } => "invalid_request",
        TerminalCause::RetryExhausted => "retry_exhausted",
        TerminalCause::RecordMissing => "record_missing",
        TerminalCause::RecordCorrupt => "record_corrupt",
    }
}

async fn run_send(args: &SendArgs) -> anyhow::Result<()> {
    let send_config = config::load_send_config(args.interval_secs)?;
    let token = config::resolve_token(&send_config.token_env)?;
    let submitter = IngestSubmitter::new(send_config.endpoint.clone(), Some(token))
        .context("construct ingest submitter")?;
    let spool = Spool::open(
        &send_config.state_root,
        SpoolLimits::default(),
        RetryPolicy::default(),
    )
    .context("open durable spool")?;
    if args.once {
        let report = spool.deliver_due(&submitter).await?;
        println!("{}", delivery_report_json(&report));
        return Ok(());
    }
    let mut interval = tokio::time::interval(send_config.interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            _ = interval.tick() => {
                match spool.deliver_due(&submitter).await {
                    Ok(report) => {
                        if report.attempted > 0 {
                            eprintln!(
                                "iris-claude-hooks: delivery pass attempted={} acknowledged={} retried={} terminal={}",
                                report.attempted, report.acknowledged, report.retried, report.terminal
                            );
                        }
                    }
                    Err(error) => eprintln!("iris-claude-hooks: delivery pass failed: {error}"),
                }
                if let Err(error) = spool.prune_acknowledged(chrono::Utc::now()) {
                    eprintln!("iris-claude-hooks: acknowledged pruning failed: {error}");
                }
            }
        }
    }
    Ok(())
}

fn delivery_report_json(report: &DeliveryReport) -> serde_json::Value {
    serde_json::json!({
        "attempted": report.attempted,
        "acknowledged": report.acknowledged,
        "retried": report.retried,
        "terminal": report.terminal,
    })
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    {
        let terminate = async {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(mut signal) => {
                    signal.recv().await;
                }
                Err(_) => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            () = ctrl_c => {}
            () = terminate => {}
        }
    }
    #[cfg(not(unix))]
    ctrl_c.await;
}

fn run_status(args: &StatusArgs) -> anyhow::Result<()> {
    let state_root = config::state_root()?;
    let hook = config::load_hook_config().ok();
    let report = status::build_status(
        &state_root,
        hook.as_ref(),
        args.settings.as_deref(),
        args.entries,
    )?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!(
            "contract: {} (bridge {})",
            report.contract, report.bridge_version
        );
        println!("state_root: {}", report.state_root.display());
        println!(
            "source: {}",
            report.source.as_deref().unwrap_or("(not configured)")
        );
        println!(
            "installation_id: {}",
            report
                .installation_id
                .as_deref()
                .unwrap_or("(not configured)")
        );
        println!(
            "content_opt_in: {}",
            report
                .content_opt_in
                .map_or_else(|| "(not configured)".to_owned(), |value| value.to_string())
        );
        println!(
            "queue: {} entries / {} bytes; pending={} in_flight={} acknowledged={} terminal={}",
            report.queue.entries,
            report.queue.bytes,
            report.queue.pending,
            report.queue.in_flight,
            report.queue.acknowledged,
            report.queue.terminal
        );
        if !report.queue.terminal_causes.is_empty() {
            println!("terminal: {:?}", report.queue.terminal_causes);
        }
        println!(
            "limits: {} entries / {} bytes / {} bytes per event / {} day ack retention",
            report.limits.max_entries,
            report.limits.max_bytes,
            report.limits.max_event_bytes,
            report.limits.acknowledged_retention_days
        );
        match &report.probe {
            Some(probe) => println!(
                "probe: {} {} at {}",
                probe.claude_version.as_deref().unwrap_or("(no version)"),
                probe.probe_status,
                probe.probed_at.to_rfc3339()
            ),
            None => println!("probe: none recorded"),
        }
        if let Some(settings) = &report.settings {
            println!(
                "settings: {} {:?}",
                settings.path.display(),
                settings.managed_groups
            );
        }
        for entry in &report.entries {
            println!(
                "entry: {} state={} attempts={} last_failure={}",
                entry.receipt_key,
                entry.state,
                entry.attempts,
                entry.last_failure.as_deref().unwrap_or("-")
            );
        }
    }
    Ok(())
}

fn run_requeue(args: &RequeueArgs) -> anyhow::Result<()> {
    let state_root = config::state_root()?;
    let spool = Spool::open(&state_root, SpoolLimits::default(), RetryPolicy::default())?;
    let entry = spool.requeue_terminal(&args.receipt_key, chrono::Utc::now())?;
    println!(
        "{}",
        serde_json::json!({
            "outcome": "requeued",
            "receipt_key": entry.receipt_key,
            "state": state_code(&entry.state),
        })
    );
    Ok(())
}

fn run_purge(args: &PurgeArgs) -> anyhow::Result<()> {
    if !args.terminal && !args.quarantine {
        bail!("choose --terminal and/or --quarantine");
    }
    let state_root = config::state_root()?;
    let spool = Spool::open(&state_root, SpoolLimits::default(), RetryPolicy::default())?;
    let terminal: Vec<_> = spool
        .entries()?
        .into_iter()
        .filter(|entry| entry.state.is_terminal())
        .collect();
    let mut purged_terminal = 0_usize;
    let mut purged_quarantine = 0_u64;
    if args.apply {
        if args.terminal {
            for entry in &terminal {
                if spool.purge_terminal(&entry.receipt_key)? {
                    purged_terminal += 1;
                }
            }
        }
        if args.quarantine {
            purged_quarantine = spool.purge_quarantine()?;
        }
    }
    println!(
        "{}",
        serde_json::json!({
            "apply": args.apply,
            "terminal_candidates": terminal.len(),
            "terminal_purged": purged_terminal,
            "quarantine_purged": purged_quarantine,
        })
    );
    Ok(())
}

fn run_install(args: &InstallArgs) -> anyhow::Result<()> {
    let binary = match &args.binary {
        Some(path) => path.clone(),
        None => std::env::current_exe().context("resolve running bridge binary")?,
    };
    let command = install::managed_command(&binary);
    let loaded = install::load_settings(&args.settings)?;
    let mut settings = loaded.value.clone();
    let changes = install::install_hooks(&mut settings, &command)?;
    let has_changes = changes.iter().any(EventChange::changed);
    println!(
        "settings: {} ({})",
        args.settings.display(),
        if args.apply {
            "apply"
        } else {
            "dry run; pass --apply to write"
        }
    );
    print_changes(&changes);
    if !has_changes {
        println!("result: no changes (bridge hooks already installed)");
    } else if args.apply {
        install::write_settings(&args.settings, &settings, loaded.mode)?;
        println!("result: bridge hook groups installed");
    } else {
        println!("result: changes pending; rerun with --apply to write");
    }
    if !args.no_probe {
        let version_probe = probe::probe_version(&args.claude_bin);
        if let Ok(state_root) = config::state_root() {
            let _ = status::save_probe(&state_root, &version_probe);
        }
        print_probe(&version_probe);
    }
    Ok(())
}

fn run_uninstall(args: &UninstallArgs) -> anyhow::Result<()> {
    let loaded = install::load_settings(&args.settings)?;
    let mut settings = loaded.value.clone();
    let changes = install::uninstall_hooks(&mut settings)?;
    let has_changes = changes.iter().any(EventChange::changed);
    println!(
        "settings: {} ({})",
        args.settings.display(),
        if args.apply {
            "apply"
        } else {
            "dry run; pass --apply to write"
        }
    );
    print_changes(&changes);
    if !has_changes {
        println!("result: no changes (no bridge-owned hooks present)");
    } else if args.apply {
        install::write_settings(&args.settings, &settings, loaded.mode)?;
        println!("result: bridge-owned hook groups removed");
    } else {
        println!("result: changes pending; rerun with --apply to write");
    }
    Ok(())
}

fn run_probe_version(args: &ProbeVersionArgs) -> anyhow::Result<()> {
    let version_probe = probe::probe_version(&args.claude_bin);
    if let Ok(state_root) = config::state_root() {
        let _ = status::save_probe(&state_root, &version_probe);
    }
    if args.json {
        println!("{}", serde_json::to_string_pretty(&version_probe)?);
    } else {
        print_probe(&version_probe);
    }
    Ok(())
}

fn print_probe(probe_value: &probe::VersionProbe) {
    println!(
        "version probe: {} status={} binary={} (contract {}; no installed version is claimed verified)",
        probe_value.claude_version.as_deref().unwrap_or("(none)"),
        probe_value.probe_status,
        probe_value.binary,
        probe_value.contract
    );
}

fn print_changes(changes: &[EventChange]) {
    for change in changes {
        let label = match change.action {
            EventAction::Unchanged => "unchanged",
            EventAction::Added => "added",
            EventAction::Replaced => "replaced",
            EventAction::Removed(count) => {
                println!(
                    "hooks.{}: removed {count} bridge-owned group(s)",
                    change.event
                );
                continue;
            }
        };
        println!("hooks.{}: {label}", change.event);
        if change.changed() {
            if let Some(before) = &change.before {
                println!(
                    "  before: {}",
                    serde_json::to_string(before).unwrap_or_default()
                );
            }
            if let Some(after) = &change.after {
                println!(
                    "  after:  {}",
                    serde_json::to_string(after).unwrap_or_default()
                );
            }
        }
    }
}
