//! CLI subcommands.

use clap::Args;
use iris_core::{
    AuditAction, AuditFilter, AuditLog, DirectInvocationProof, ForwardCursorCipher, IngestBatch,
    IngestOutcome, IrisError, MessageProvider, OutboundAttachment, OutboundMessage,
    OwnerCoverageCertificate, OwnerInstanceRef, OwnerProvenance, ProviderDescriptor,
    ProviderInstanceId, RetainedError, SystemClock, ThreadFilter, TrustedOwnerObservation,
    UnixClock,
};
use iris_providers::config::{
    IrisConfig, load_default_config, providers_from_config, providers_from_default_config,
};
use iris_providers::forward_poll::{ForwardPollError, ForwardPollService};
use iris_providers::live::LiveQueryService;
use iris_providers::retained::{RetainedQueryService, retained_error_json};
use iris_storage::OwnerAcquisition;

use crate::generated;
use crate::invocation::{InvocationMode, resolve_remote_target};
use crate::{remote, watch};

/// Default bind address for `iris serve`.
pub const DEFAULT_SERVE_BIND: &str = "127.0.0.1:9876";

/// Serve arguments.
#[derive(Args)]
pub struct ServeArgs {
    /// Path to Iris TOML config. Defaults to `IRIS_CONFIG`, `./iris.toml`, or `~/.config/iris/config.toml`.
    #[arg(short, long)]
    pub config: Option<std::path::PathBuf>,
    /// Address to bind.
    #[arg(short, long, default_value = DEFAULT_SERVE_BIND)]
    pub addr: String,
}

fn get_providers(
    store: &std::sync::Arc<dyn iris_core::AttachmentStore>,
) -> anyhow::Result<Vec<std::sync::Arc<dyn MessageProvider>>> {
    providers_from_default_config(store, &audit_log())
}

fn get_providers_from_path(
    config_path: Option<&std::path::Path>,
    store: &std::sync::Arc<dyn iris_core::AttachmentStore>,
    audit: &std::sync::Arc<dyn AuditLog>,
) -> anyhow::Result<Vec<std::sync::Arc<dyn MessageProvider>>> {
    match config_path {
        None => providers_from_default_config(store, audit),
        Some(path) => {
            let mut config = IrisConfig::from_path(path)?;
            config.apply_env_overrides()?;
            providers_from_config(&config, store, audit)
        }
    }
}

/// Execute a generated API operation command in the declared invocation mode.
///
/// `local` runs in-process with local configuration and local-process
/// authority. `remote` sends the operation to the explicitly configured HTTP
/// server with a key; it never falls back to local execution when the address
/// or key is missing. `watch` has no local implementation and is rejected in
/// local mode instead of quietly calling a server.
pub async fn execute_generated(
    command: generated::GeneratedCommand,
    launch_channel: Option<&std::path::Path>,
    mode: InvocationMode,
) -> anyhow::Result<std::process::ExitCode> {
    // `describe` never reaches a provider or the runtime: the generated
    // helper prints the compiled-in contract and returns the process exit
    // code (0 on success, 2 for an unknown operation name). Contract metadata
    // is local in every invocation mode.
    if let Some(exit_code) = command.describe() {
        return Ok(std::process::ExitCode::from(
            u8::try_from(exit_code).unwrap_or(2),
        ));
    }
    match mode {
        InvocationMode::Local => match command {
            generated::GeneratedCommand::Watch(_) => {
                eprintln!(
                    "iris: subscribe_events is a remote operation; run with --mode remote \
                     (IRIS_SERVER_URL and a key are required)"
                );
                Ok(std::process::ExitCode::from(2))
            }
            command => {
                // `include_cursor` is intentionally CLI-only and therefore
                // omitted by `parameters_json()`; watch never reaches here.
                execute_generated_operation(
                    command.operation_name(),
                    command.parameters_json(),
                    launch_channel,
                )
                .await?;
                Ok(std::process::ExitCode::SUCCESS)
            }
        },
        InvocationMode::Remote => {
            let target = match resolve_remote_target() {
                Ok(target) => target,
                Err(error) => {
                    eprintln!("iris: {error}");
                    return Ok(std::process::ExitCode::from(2));
                }
            };
            match command {
                generated::GeneratedCommand::Watch(args) => {
                    Ok(watch::watch_target(args, target.base_url(), target.api_key()).await?)
                }
                generated::GeneratedCommand::SendMessage(args) => {
                    match remote::execute_send_message(&args, &target).await {
                        Ok(()) => Ok(std::process::ExitCode::SUCCESS),
                        Err(error) => {
                            eprintln!("iris: {error}");
                            Ok(error.exit_code())
                        }
                    }
                }
                command => {
                    match remote::execute_operation(
                        command.operation_name(),
                        &command.parameters_json(),
                        &target,
                    )
                    .await
                    {
                        Ok(()) => Ok(std::process::ExitCode::SUCCESS),
                        Err(error) => {
                            eprintln!("iris: {error}");
                            Ok(error.exit_code())
                        }
                    }
                }
            }
        }
    }
}

async fn execute_generated_operation(
    operation_name: &str,
    parameters: serde_json::Value,
    launch_channel: Option<&std::path::Path>,
) -> anyhow::Result<()> {
    match operation_name {
        "list_messages" => list_messages(serde_json::from_value(parameters)?).await,
        "list_threads" => list_threads(serde_json::from_value(parameters)?).await,
        "list_contacts" => list_contacts(serde_json::from_value(parameters)?).await,
        "list_providers" => list_providers(),
        "list_messages_v2" => list_messages_v2(serde_json::from_value(parameters)?).await,
        "list_threads_v2" => list_threads_v2(serde_json::from_value(parameters)?).await,
        "list_contacts_v2" => list_contacts_v2(serde_json::from_value(parameters)?).await,
        "poll_messages" => poll_messages(serde_json::from_value(parameters)?, launch_channel).await,
        "poll_threads" => poll_threads(serde_json::from_value(parameters)?, launch_channel).await,
        "send_message" => send_message(serde_json::from_value(parameters)?).await,
        "audit_query" => audit_query(serde_json::from_value(parameters)?).await,
        "ingest_batch" => ingest_batch(serde_json::from_value(parameters)?).await,
        other => {
            anyhow::bail!("generated operation is not implemented by the CLI runtime: {other}")
        }
    }
}

/// Create the attachment store from `IRIS_ATTACHMENT_DIR` (or the default
/// platform-local data directory).
fn attachment_store() -> std::sync::Arc<dyn iris_core::AttachmentStore> {
    let attachment_dir = std::env::var("IRIS_ATTACHMENT_DIR").unwrap_or_else(|_| {
        let mut path =
            dirs::data_local_dir().unwrap_or_else(|| std::path::PathBuf::from("./.iris"));
        path.push("iris");
        path.push("attachments");
        path.to_string_lossy().into_owned()
    });
    std::sync::Arc::new(iris_storage::LocalFsStore::new(std::path::PathBuf::from(
        attachment_dir,
    )))
}

fn audit_log() -> std::sync::Arc<dyn AuditLog> {
    let audit_dir = std::env::var("IRIS_AUDIT_DIR").unwrap_or_else(|_| {
        let mut path =
            dirs::data_local_dir().unwrap_or_else(|| std::path::PathBuf::from("./.iris"));
        path.push("iris");
        path.push("audit");
        path.to_string_lossy().into_owned()
    });
    std::sync::Arc::new(iris_audit::LocalFsAuditLog::new(audit_dir))
}

type IngestConfiguration = (
    Option<std::sync::Arc<dyn iris_core::IngestStore>>,
    Vec<String>,
    std::collections::BTreeMap<String, String>,
);

fn ingest_configuration(config: &IrisConfig) -> anyhow::Result<IngestConfiguration> {
    let sources = config.ingest.sources.clone();
    let secrets = config.resolved_ingest_secrets();
    if sources.is_empty() {
        return Ok((None, sources, secrets));
    }
    let registry = config.resolved_ingest_scopes()?;
    let ingest_dir = std::env::var("IRIS_INGEST_DIR").unwrap_or_else(|_| {
        let mut path =
            dirs::data_local_dir().unwrap_or_else(|| std::path::PathBuf::from("./.iris"));
        path.push("iris");
        path.push("ingest");
        path.to_string_lossy().into_owned()
    });
    Ok((
        Some(std::sync::Arc::new(iris_storage::LocalFsIngestStore::new(
            ingest_dir, registry,
        ))),
        sources,
        secrets,
    ))
}

async fn list_threads(args: generated::ListThreadsArgs) -> anyhow::Result<()> {
    let service = LiveQueryService::new(get_providers(&attachment_store())?);
    let filter = ThreadFilter {
        from: args.from,
        to: args.to,
        query: args.query,
    };
    let threads = service
        .list_threads(
            args.limit,
            args.cursor.as_deref(),
            args.provider_instance.as_deref(),
            &filter,
            None,
        )
        .await?;
    print_json(&threads)
}

async fn list_messages(args: generated::ListMessagesArgs) -> anyhow::Result<()> {
    let before = args
        .before
        .as_deref()
        .map(chrono::DateTime::parse_from_rfc3339)
        .transpose()?
        .map(|timestamp| timestamp.with_timezone(&chrono::Utc));
    let service = LiveQueryService::new(get_providers(&attachment_store())?);
    let messages = service
        .list_messages(
            &args.thread_id,
            before,
            args.limit,
            args.provider_instance.as_deref(),
            None,
        )
        .await?;
    print_json(&messages)
}

async fn list_contacts(args: generated::ListContactsArgs) -> anyhow::Result<()> {
    let service = LiveQueryService::new(get_providers(&attachment_store())?);
    let contacts = service
        .list_contacts(args.limit, args.cursor.as_deref())
        .await?;
    print_json(&contacts)
}

fn owner_index_dir() -> std::path::PathBuf {
    let mut path = std::env::var("IRIS_OWNER_INDEX_DIR").map_or_else(
        |_| {
            let mut path =
                dirs::data_local_dir().unwrap_or_else(|| std::path::PathBuf::from("./.iris"));
            path.push("iris");
            path.push("owner-index");
            path
        },
        std::path::PathBuf::from,
    );
    path.push("");
    path
}

fn forward_poll_service(
    config: &IrisConfig,
    providers: Vec<std::sync::Arc<dyn MessageProvider>>,
) -> anyhow::Result<ForwardPollService> {
    let Some(keys) = config.resolved_forward_cursor_keys()? else {
        anyhow::bail!("forward_cursor_auth_unavailable");
    };
    let owners = std::sync::Arc::new(iris_storage::AuthoritativeOwnerIndex::new(
        iris_storage::LocalFsOwnerIndexStore::new(owner_index_dir()),
    ));
    let incarnations = config.resolved_instance_incarnations()?;
    Ok(ForwardPollService::new(
        providers,
        Some(owners),
        Some(std::sync::Arc::new(ForwardCursorCipher::new(keys))),
        incarnations,
    ))
}

fn forward_poll_settings(
    config: &IrisConfig,
    providers: Vec<std::sync::Arc<dyn MessageProvider>>,
    owners: std::sync::Arc<iris_storage::AuthoritativeOwnerIndex>,
) -> anyhow::Result<Option<iris_server::ForwardPollSettings>> {
    let Some(keys) = config.resolved_forward_cursor_keys()? else {
        return Ok(None);
    };
    let policy = config.resolved_credential_policy()?;
    let incarnations = config.resolved_instance_incarnations()?;
    let service = ForwardPollService::new(
        providers,
        Some(owners),
        Some(std::sync::Arc::new(ForwardCursorCipher::new(keys))),
        incarnations,
    );
    Ok(Some(iris_server::ForwardPollSettings {
        trusted_context: std::sync::Arc::new(iris_server::TrustedContextConfig::new(policy)),
        service: std::sync::Arc::new(service),
    }))
}

/// Populate the durable owner index from one complete startup acquisition.
///
/// This is server acquisition (a trusted provenance), not validation-time
/// discovery: continuation validation never performs provider I/O, and a
/// failed acquisition leaves the index untouched so polls fail closed.
async fn acquire_owner_index(
    config: &IrisConfig,
    providers: &[std::sync::Arc<dyn MessageProvider>],
    owners: &iris_storage::AuthoritativeOwnerIndex,
) -> anyhow::Result<()> {
    let incarnations = config.resolved_instance_incarnations()?;
    let epoch = {
        let snapshot = owners.store().read_snapshot()?;
        let now = SystemClock.now_unix();
        snapshot
            .coverage_epoch()
            .map_or(now, |existing| existing.saturating_add(1).max(now))
    };
    let mut acquisition = OwnerAcquisition::new(epoch);
    let mut enabled = Vec::new();
    for provider in providers {
        let instance = ProviderInstanceId::new(provider.id())
            .map_err(|error| anyhow::anyhow!("invalid provider instance id: {error}"))?;
        let incarnation = *incarnations.get(provider.id()).ok_or_else(|| {
            anyhow::anyhow!(
                "provider instance '{}' has no configuration incarnation",
                provider.id()
            )
        })?;
        enabled.push(OwnerInstanceRef::new(provider.id(), incarnation));
        // A bounded display listing is never a coverage certificate: only an
        // exhaustive acquisition may back the closed-world certificate, and
        // providers that cannot attest completeness fail the whole
        // acquisition closed with `owner_index_incomplete`.
        let threads = provider.acquisition_threads().await.map_err(|error| {
            anyhow::anyhow!("owner acquisition for '{}' failed: {error}", provider.id())
        })?;
        for thread in threads {
            acquisition = acquisition.with_observation(TrustedOwnerObservation::new(
                thread.id,
                instance.clone(),
                incarnation,
                OwnerProvenance::ServerAcquisition,
            ));
        }
    }
    let certificate = OwnerCoverageCertificate::new(epoch, enabled.clone(), enabled);
    acquisition = acquisition.complete().with_certificate(certificate);
    owners.store().apply_acquisition(&acquisition)?;
    Ok(())
}

fn direct_invocation_proof(
    config: &IrisConfig,
    launch_channel: Option<&std::path::Path>,
) -> anyhow::Result<DirectInvocationProof> {
    let Some(root) = launch_channel else {
        anyhow::bail!("forward_cursor_auth_unavailable");
    };
    let policy = config.resolved_credential_policy()?;
    DirectInvocationProof::adopt(root, &policy, SystemClock.now_unix())
        .map_err(|error| anyhow::anyhow!(error.code()))
}

fn forward_poll_cli_error(error: &ForwardPollError) -> anyhow::Error {
    anyhow::anyhow!(error.code())
}

async fn poll_messages(
    args: generated::PollMessagesArgs,
    launch_channel: Option<&std::path::Path>,
) -> anyhow::Result<()> {
    let config = load_default_config()?;
    let proof = direct_invocation_proof(&config, launch_channel)?;
    let providers = providers_from_config(&config, &attachment_store(), &audit_log())?;
    let service = forward_poll_service(&config, providers)?;
    match service
        .poll_messages(
            proof.context(),
            &args.thread_id,
            args.since.as_deref(),
            args.limit,
        )
        .await
    {
        Ok(page) => print_json(&page),
        Err(error) => Err(forward_poll_cli_error(&error)),
    }
}

async fn poll_threads(
    args: generated::PollThreadsArgs,
    launch_channel: Option<&std::path::Path>,
) -> anyhow::Result<()> {
    let config = load_default_config()?;
    let proof = direct_invocation_proof(&config, launch_channel)?;
    let providers = providers_from_config(&config, &attachment_store(), &audit_log())?;
    let service = forward_poll_service(&config, providers)?;
    match service
        .poll_threads(
            proof.context(),
            &args.provider_instance,
            args.since.as_deref(),
            args.limit,
        )
        .await
    {
        Ok(page) => print_json(&page),
        Err(error) => Err(forward_poll_cli_error(&error)),
    }
}

fn retained_service() -> anyhow::Result<RetainedQueryService> {
    let config = load_default_config()?;
    let (store, _, _) = ingest_configuration(&config)?;
    let Some(store) = store else {
        return Err(
            iris_core::IrisError::Retained(RetainedError::StoreUnavailable(
                "ingest service is not configured".to_owned(),
            ))
            .into(),
        );
    };
    Ok(RetainedQueryService::new(store))
}

async fn list_messages_v2(args: generated::ListMessagesV2Args) -> anyhow::Result<()> {
    let service = retained_service()?;
    match service
        .list_messages(&args.thread_id, args.limit, args.cursor)
        .await
    {
        Ok(page) => print_json(&page),
        Err(error) => Err(retained_cli_error(&error)),
    }
}

async fn list_threads_v2(args: generated::ListThreadsV2Args) -> anyhow::Result<()> {
    let service = retained_service()?;
    match service.list_threads(args.limit, args.cursor).await {
        Ok(page) => print_json(&page),
        Err(error) => Err(retained_cli_error(&error)),
    }
}

async fn list_contacts_v2(args: generated::ListContactsV2Args) -> anyhow::Result<()> {
    let service = retained_service()?;
    match service.list_contacts(args.limit, args.cursor).await {
        Ok(page) => print_json(&page),
        Err(error) => Err(retained_cli_error(&error)),
    }
}

fn retained_cli_error(error: &IrisError) -> anyhow::Error {
    anyhow::anyhow!(retained_error_json(error).to_string())
}

async fn send_message(args: generated::SendMessageArgs) -> anyhow::Result<()> {
    let providers = get_providers(&attachment_store())?;
    let config = load_default_config()?;
    let (ingest, _, _) = ingest_configuration(&config)?;
    let attachments = cli_attachments(args.attachments.as_deref(), args.attach_mime.as_deref())?;
    let outbound = OutboundMessage {
        body: args.body.clone(),
        subject: args.subject.clone(),
        html: args.html.clone(),
        attachments,
    };
    let matching_providers: Vec<_> = args.provider.as_deref().map_or_else(
        || providers.iter().collect(),
        |provider_id| {
            providers
                .iter()
                .filter(|provider| provider.id() == provider_id)
                .collect()
        },
    );

    if matching_providers.is_empty() {
        anyhow::bail!(
            "provider not available: {}",
            args.provider.unwrap_or_default()
        );
    }

    for provider in matching_providers {
        match iris_providers::capture::send_message_and_capture(
            provider.as_ref(),
            ingest.as_deref(),
            &args.thread_id,
            &outbound,
        )
        .await
        {
            Ok(message) => return print_json(&message),
            Err(error) => {
                // A pre-acceptance provider rejection keeps the historical
                // try-each-provider behavior. A post-acceptance outcome stops
                // here: retrying another provider could resend an accepted
                // message. It is printed as the same `OutboundSendFailure`
                // JSON the generated HTTP and MCP surfaces emit.
                if error.rejection().is_some() {
                    continue;
                }
                if let Some(failure) = error.wire_failure() {
                    return Err(anyhow::anyhow!(failure.to_string()));
                }
                return Err(anyhow::anyhow!(error.to_string()));
            }
        }
    }
    anyhow::bail!("no provider accepted send_message")
}

/// Turn repeatable `--attach` / `--attach-mime` values into outbound
/// attachments, reading local files at the CLI boundary.
///
/// Planning and validation (stored-reference parsing, `--attach-mime`
/// cardinality and ordering, MIME inference) happen in
/// [`iris_core::plan_attachments`]; this helper only reads the planned
/// local files.
fn cli_attachments(
    attach: Option<&[String]>,
    attach_mime: Option<&[String]>,
) -> anyhow::Result<Vec<OutboundAttachment>> {
    let attach = attach.unwrap_or_default();
    let attach_mime = attach_mime.unwrap_or_default();
    let planned = iris_core::plan_attachments(attach, attach_mime)?;
    let mut attachments = Vec::with_capacity(planned.len());
    for item in planned {
        let attachment = match item {
            iris_core::PlannedAttachment::LocalFile {
                path,
                mime_type,
                filename,
            } => {
                let bytes = std::fs::read(&path).map_err(|error| {
                    anyhow::anyhow!("cannot read attachment {}: {error}", path.display())
                })?;
                if bytes.is_empty() {
                    anyhow::bail!("attachment file is empty: {}", path.display());
                }
                OutboundAttachment::Bytes {
                    mime_type,
                    filename,
                    bytes,
                }
            }
            iris_core::PlannedAttachment::Stored(id) => OutboundAttachment::Stored(id),
        };
        attachments.push(attachment);
    }
    Ok(attachments)
}

async fn audit_query(args: generated::AuditQueryArgs) -> anyhow::Result<()> {
    print_json(&query_audit_entries(&audit_log(), args).await?)
}

async fn ingest_batch(args: generated::IngestBatchArgs) -> anyhow::Result<()> {
    let config = load_default_config()?;
    let (store, sources, secrets) = ingest_configuration(&config)?;
    let Some(store) = store else {
        anyhow::bail!("ingest service is not configured");
    };
    let batch: IngestBatch = match args.batch {
        serde_json::Value::String(encoded) => serde_json::from_str(&encoded)?,
        value => serde_json::from_value(value)?,
    };
    if !sources.contains(&batch.source) {
        anyhow::bail!("ingest source is not configured: {}", batch.source);
    }
    if !secrets.contains_key(&batch.source) {
        anyhow::bail!("ingest source secret is not configured: {}", batch.source);
    }
    store.scope_registration(&batch.scope())?;
    let outcome = match store.apply_batch(batch).await? {
        IngestOutcome::Applied { committed_at } => {
            serde_json::json!({"outcome": "applied", "committed_at": committed_at})
        }
        IngestOutcome::AlreadyApplied { committed_at } => {
            serde_json::json!({"outcome": "already_applied", "committed_at": committed_at})
        }
        IngestOutcome::ReplayConflict => {
            anyhow::bail!("replay key conflicts with an existing batch")
        }
        IngestOutcome::AlreadyPresent => {
            serde_json::json!({"outcome": "already_present"})
        }
        IngestOutcome::ArchivedThread => {
            anyhow::bail!("batch would change an archived thread")
        }
        IngestOutcome::MessageConflict => {
            anyhow::bail!("message identity conflicts with an existing stored payload")
        }
    };
    println!("{}", serde_json::to_string(&outcome)?);
    Ok(())
}

async fn query_audit_entries(
    audit: &std::sync::Arc<dyn AuditLog>,
    args: generated::AuditQueryArgs,
) -> anyhow::Result<Vec<iris_core::AuditEntry>> {
    let action = args
        .action
        .map(|action| serde_json::from_value::<AuditAction>(serde_json::Value::String(action)))
        .transpose()?;
    let since = args
        .since
        .as_deref()
        .map(chrono::DateTime::parse_from_rfc3339)
        .transpose()?
        .map(|timestamp| timestamp.with_timezone(&chrono::Utc));
    let until = args
        .until
        .as_deref()
        .map(chrono::DateTime::parse_from_rfc3339)
        .transpose()?
        .map(|timestamp| timestamp.with_timezone(&chrono::Utc));
    if since.is_some_and(|since| until.is_some_and(|until| since > until)) {
        anyhow::bail!("since must be before or equal to until");
    }
    audit
        .query(&AuditFilter {
            provider: args.provider,
            action,
            since,
            until,
            limit: args.limit.map(|limit| limit as usize),
            source_id: args.source_id,
            principal_id: args.principal_id,
            token_id: args.token_id,
        })
        .await
        .map_err(Into::into)
}

/// List registered configured provider instances, including their static type.
fn list_providers() -> anyhow::Result<()> {
    for provider in get_providers(&attachment_store())? {
        let descriptor = ProviderDescriptor::from_provider(provider.as_ref());
        println!(
            "  {} ({}) — {}",
            descriptor.id, descriptor.provider_type, descriptor.name
        );
    }
    Ok(())
}

/// Read and validate the exact-origin browser allowlist for `iris serve`.
///
/// Unset means no CORS layer (today's behavior). A set value is a
/// comma-separated list of exact origins; `*`, invalid header values and
/// non-unicode values are startup errors rather than silent fallbacks.
fn cors_allowed_origins_from_env() -> anyhow::Result<Vec<axum::http::HeaderValue>> {
    match std::env::var("IRIS_CORS_ALLOWED_ORIGINS") {
        Ok(raw) => iris_server::parse_allowed_origins(&raw).map_err(anyhow::Error::msg),
        Err(std::env::VarError::NotPresent) => Ok(Vec::new()),
        Err(error) => Err(anyhow::anyhow!(
            "IRIS_CORS_ALLOWED_ORIGINS is not valid unicode: {error}"
        )),
    }
}

/// Resolve the explicit authorization mode and durable authority settings.
///
/// The default is `static_bearer`, so an unset environment keeps today's
/// behavior exactly. Every scoped-capable mode requires an authority path; a
/// missing or unreadable authority is a startup error, never a silent
/// fallback to the static token.
fn auth_settings_from_env() -> anyhow::Result<iris_server::AuthSettings> {
    let mode_name = match std::env::var("IRIS_AUTH_MODE") {
        Ok(raw) => raw,
        Err(std::env::VarError::NotPresent) => "static_bearer".to_owned(),
        Err(error) => {
            return Err(anyhow::anyhow!(
                "IRIS_AUTH_MODE is not valid unicode: {error}"
            ));
        }
    };
    let mode = iris_server::AuthModeSetting::from_name(&mode_name).ok_or_else(|| {
        anyhow::anyhow!(
            "IRIS_AUTH_MODE must be one of static_bearer, static_bearer_plus_scoped or scoped_tokens (got {mode_name:?})"
        )
    })?;
    if !mode.accepts_scoped() {
        return Ok(iris_server::AuthSettings { mode, scoped: None });
    }
    let path = match std::env::var("IRIS_TOKEN_AUTHORITY_PATH") {
        Ok(path) => path,
        Err(std::env::VarError::NotPresent) => {
            anyhow::bail!("IRIS_TOKEN_AUTHORITY_PATH is required when IRIS_AUTH_MODE={mode_name}")
        }
        Err(error) => {
            return Err(anyhow::anyhow!(
                "IRIS_TOKEN_AUTHORITY_PATH is not valid unicode: {error}"
            ));
        }
    };
    if path.trim().is_empty() {
        anyhow::bail!("IRIS_TOKEN_AUTHORITY_PATH must not be blank");
    }
    let floor = match std::env::var("IRIS_TOKEN_AUTHORITY_GENERATION_FLOOR") {
        Ok(raw) => raw.trim().parse::<u64>().map_err(|error| {
            anyhow::anyhow!("IRIS_TOKEN_AUTHORITY_GENERATION_FLOOR is not a u64: {error}")
        })?,
        Err(std::env::VarError::NotPresent) => 0,
        Err(error) => {
            return Err(anyhow::anyhow!(
                "IRIS_TOKEN_AUTHORITY_GENERATION_FLOOR is not valid unicode: {error}"
            ));
        }
    };
    let generation_floor = iris_core::AuthorityGeneration::new(floor);
    let authority =
        iris_storage::SqliteTokenAuthority::open(&path, generation_floor).map_err(|error| {
            anyhow::anyhow!("cannot open the scoped-token authority at {path}: {error}")
        })?;
    Ok(iris_server::AuthSettings {
        mode,
        scoped: Some(iris_server::ScopedAuthSettings {
            authority: std::sync::Arc::new(authority),
            generation_floor,
            clock_skew: iris_core::ClockSkew::ZERO,
        }),
    })
}

/// Reject public listening addresses when no HTTP credential is configured.
///
/// This intentionally names no overlay network: loopback, RFC1918, carrier-grade
/// NAT, and IPv6 unique-local addresses are safe deployment classes regardless of
/// which network product provides them.
fn validate_unauthenticated_bind(addr: &str, auth_configured: bool) -> anyhow::Result<()> {
    if auth_configured {
        return Ok(());
    }
    let address: std::net::SocketAddr = addr.parse().map_err(|_| {
        anyhow::anyhow!("--addr must be a numeric socket address when IRIS_API_TOKEN is unset")
    })?;
    let private = match address.ip() {
        std::net::IpAddr::V4(ip) => {
            ip.is_loopback()
                || ip.is_private()
                || (ip.octets()[0] == 100 && (64..=127).contains(&ip.octets()[1]))
        }
        std::net::IpAddr::V6(ip) => ip.is_loopback() || (ip.segments()[0] & 0xfe00) == 0xfc00,
    };
    anyhow::ensure!(
        private,
        "IRIS_API_TOKEN is required when binding Iris to a public address"
    );
    Ok(())
}

pub async fn serve(args: ServeArgs) -> anyhow::Result<()> {
    let api_token = std::env::var("IRIS_API_TOKEN")
        .ok()
        .filter(|token| !token.trim().is_empty());
    let auth = auth_settings_from_env()?;
    let cors_allowed_origins = cors_allowed_origins_from_env()?;
    validate_unauthenticated_bind(
        &args.addr,
        api_token.is_some() || auth.mode.accepts_scoped(),
    )?;
    if api_token.is_none() && auth.mode == iris_server::AuthModeSetting::StaticBearer {
        tracing::warn!(
            "IRIS_API_TOKEN is unset: HTTP API authentication is disabled; binding is restricted to a non-public address"
        );
    }
    let store = attachment_store();
    let audit = audit_log();
    let providers = get_providers_from_path(args.config.as_deref(), &store, &audit)?;
    let config = match args.config.as_deref() {
        Some(path) => {
            let mut config = IrisConfig::from_path(path)?;
            config.apply_env_overrides()?;
            config
        }
        None => load_default_config()?,
    };
    let (ingest, ingest_sources, ingest_secrets) = ingest_configuration(&config)?;
    let owners = std::sync::Arc::new(iris_storage::AuthoritativeOwnerIndex::new(
        iris_storage::LocalFsOwnerIndexStore::new(owner_index_dir()),
    ));
    let forward_poll = forward_poll_settings(&config, providers.clone(), owners.clone())?;
    if forward_poll.is_some()
        && let Err(error) = acquire_owner_index(&config, &providers, &owners).await
    {
        tracing::warn!(
            %error,
            "owner-index acquisition failed; forward polling stays unavailable until a complete acquisition publishes"
        );
    }
    let app = iris_server::create_app_with_auth_settings(
        providers.clone(),
        store,
        audit,
        ingest,
        ingest_sources,
        ingest_secrets,
        iris_server::sse::SseSettings::default(),
        api_token,
        iris_server::IngestPublicationSettings::default(),
        cors_allowed_origins,
        forward_poll,
        auth,
    );

    let listener = tokio::net::TcpListener::bind(&args.addr).await?;
    tracing::info!("Iris server listening on {}", args.addr);
    // Graceful shutdown: SIGINT/SIGTERM stops accepting, then every
    // provider's realtime infrastructure is shut down and awaited (the
    // frozen realtime design's lifecycle requirement).
    axum::serve(listener, app)
        .with_graceful_shutdown(realtime_aware_shutdown(providers))
        .await?;
    Ok(())
}

/// Wait for the OS shutdown signal (Ctrl-C or SIGTERM).
async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                tracing::warn!(%error, "cannot listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}

/// Wait for shutdown, then stop and await every provider's realtime
/// infrastructure.
async fn realtime_aware_shutdown(providers: Vec<std::sync::Arc<dyn iris_core::MessageProvider>>) {
    wait_for_shutdown_signal().await;
    for provider in &providers {
        if let Err(error) = provider.shutdown_realtime().await {
            tracing::warn!(
                provider = provider.id(),
                %error,
                "realtime shutdown reported an error"
            );
        }
    }
}

fn print_json<T: serde::Serialize>(value: &T) -> anyhow::Result<()> {
    let json = serde_json::to_string_pretty(value)?;
    println!("{json}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use iris_core::{AuditAction, AuditEvent};

    #[tokio::test]
    async fn audit_query_returns_filtered_entries_from_the_cli_runtime() {
        let temp = tempfile::tempdir().unwrap();
        let audit: std::sync::Arc<dyn AuditLog> =
            std::sync::Arc::new(iris_audit::LocalFsAuditLog::new(temp.path()));
        audit
            .record(AuditEvent {
                action: AuditAction::Normalize,
                provider: "telegram".into(),
                source_id: Some("incoming-1".into()),
                timestamp: Utc.with_ymd_and_hms(2026, 8, 14, 12, 0, 0).unwrap(),
                metadata: serde_json::json!({}),
                caller: None,
            })
            .await
            .unwrap();
        let expected = audit
            .record(AuditEvent {
                action: AuditAction::Send,
                provider: "telegram".into(),
                source_id: Some("outgoing-1".into()),
                timestamp: Utc.with_ymd_and_hms(2026, 8, 14, 12, 1, 0).unwrap(),
                metadata: serde_json::json!({}),
                caller: None,
            })
            .await
            .unwrap();

        let entries = query_audit_entries(
            &audit,
            generated::AuditQueryArgs {
                provider: Some("telegram".into()),
                action: Some("send".into()),
                since: None,
                until: None,
                source_id: None,
                principal_id: None,
                token_id: None,
                limit: Some(1),
            },
        )
        .await
        .unwrap();

        assert_eq!(entries, vec![expected]);
    }

    #[test]
    fn generated_cli_parses_repeatable_attach_flags_into_wire_shape() {
        use clap::Parser;

        #[derive(Parser)]
        struct Cli {
            #[command(subcommand)]
            command: crate::generated::GeneratedCommand,
        }

        let cli = Cli::try_parse_from([
            "iris",
            "send-message",
            "--body",
            "see attachments",
            "--subject",
            "Nightly fleet digest failed",
            "--html",
            "<p>Nightly fleet digest failed</p>",
            "--attach",
            "/tmp/a.png",
            "--attach",
            "iris://attachment/22222222-2222-2222-2222-222222222222",
            "--attach-mime",
            "image/png",
            "11111111-1111-1111-1111-111111111111",
        ])
        .expect("repeatable flags parse");
        let crate::generated::GeneratedCommand::SendMessage(args) = cli.command else {
            panic!("expected send-message subcommand");
        };
        assert_eq!(args.subject.as_deref(), Some("Nightly fleet digest failed"));
        assert_eq!(
            args.html.as_deref(),
            Some("<p>Nightly fleet digest failed</p>")
        );
        assert_eq!(
            args.attachments,
            Some(vec![
                "/tmp/a.png".to_string(),
                "iris://attachment/22222222-2222-2222-2222-222222222222".to_string(),
            ])
        );
        assert_eq!(args.attach_mime, Some(vec!["image/png".to_string()]));
        // parameters_json maps CLI shape back to the wire shape
        let params = crate::generated::GeneratedCommand::SendMessage(args).parameters_json();
        assert_eq!(
            params["subject"],
            serde_json::json!("Nightly fleet digest failed")
        );
        assert_eq!(
            params["html"],
            serde_json::json!("<p>Nightly fleet digest failed</p>")
        );
        assert_eq!(
            params["attachments"],
            serde_json::json!([
                "/tmp/a.png",
                "iris://attachment/22222222-2222-2222-2222-222222222222"
            ])
        );
        assert_eq!(params["attach_mime"], serde_json::json!(["image/png"]));
    }

    #[test]
    fn cli_attachments_reads_local_files_and_infers_mime() {
        let dir = tempfile::tempdir().unwrap();
        let png = dir.path().join("photo.png");
        std::fs::write(&png, b"png-bytes").unwrap();
        let id = uuid::Uuid::new_v4();

        let attachments = cli_attachments(
            Some(&[
                png.to_string_lossy().into_owned(),
                format!("iris://attachment/{id}"),
            ]),
            None,
        )
        .unwrap();

        assert_eq!(
            attachments,
            vec![
                OutboundAttachment::Bytes {
                    mime_type: "image/png".to_owned(),
                    filename: Some("photo.png".to_owned()),
                    bytes: b"png-bytes".to_vec(),
                },
                OutboundAttachment::Stored(id),
            ]
        );
    }

    #[test]
    fn cli_attachments_applies_explicit_mime_overrides_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("a.dat");
        let second = dir.path().join("b.png");
        std::fs::write(&first, b"one").unwrap();
        std::fs::write(&second, b"two").unwrap();
        let id = uuid::Uuid::new_v4();

        let attachments = cli_attachments(
            Some(&[
                first.to_string_lossy().into_owned(),
                format!("iris://attachment/{id}"),
                second.to_string_lossy().into_owned(),
            ]),
            Some(&["application/x-first".to_owned(), "image/tiff".to_owned()]),
        )
        .unwrap();

        let mimes: Vec<_> = attachments
            .iter()
            .filter_map(|attachment| match attachment {
                OutboundAttachment::Bytes { mime_type, .. } => Some(mime_type.clone()),
                OutboundAttachment::Stored(_) => None,
            })
            .collect();
        // The stored ref consumed no --attach-mime value: both overrides
        // landed on the local files in order, the second overriding its
        // .png inference.
        assert_eq!(
            mimes,
            vec!["application/x-first".to_owned(), "image/tiff".to_owned(),]
        );
    }

    #[test]
    fn cli_attachments_rejects_mime_cardinality_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.png");
        std::fs::write(&a, b"x").unwrap();
        let stored = format!("iris://attachment/{}", uuid::Uuid::new_v4());

        // Two --attach-mime values for one local path + one stored ref.
        let error = cli_attachments(
            Some(&[a.to_string_lossy().into_owned(), stored]),
            Some(&["image/png".to_owned(), "image/png".to_owned()]),
        )
        .unwrap_err();
        assert!(error.to_string().contains("must match"), "{error}");
    }

    #[test]
    fn cli_attachments_rejects_missing_and_empty_files() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.png");
        let error =
            cli_attachments(Some(&[missing.to_string_lossy().into_owned()]), None).unwrap_err();
        assert!(error.to_string().contains("cannot read"), "{error}");

        let empty = dir.path().join("empty.png");
        std::fs::write(&empty, b"").unwrap();
        let error =
            cli_attachments(Some(&[empty.to_string_lossy().into_owned()]), None).unwrap_err();
        assert!(error.to_string().contains("empty"), "{error}");
    }

    #[tokio::test]
    async fn audit_query_filters_by_principal_and_token_from_the_cli_runtime() {
        use iris_core::AuditCaller;

        let temp = tempfile::tempdir().unwrap();
        let audit: std::sync::Arc<dyn AuditLog> =
            std::sync::Arc::new(iris_audit::LocalFsAuditLog::new(temp.path()));
        let recorded = |action, source: &'static str| AuditEvent {
            action,
            provider: "mock".into(),
            source_id: Some(source.into()),
            timestamp: Utc.with_ymd_and_hms(2026, 8, 14, 12, 0, 0).unwrap(),
            metadata: serde_json::json!({}),
            caller: None,
        };
        let first = iris_audit::with_audit_caller(
            AuditCaller::scoped("TA-A", "P-A", "C-A"),
            audit.record(recorded(AuditAction::Send, "send-a")),
        )
        .await
        .unwrap();
        let second = iris_audit::with_audit_caller(
            AuditCaller::scoped("TA-B", "P-B", "C-B"),
            audit.record(recorded(AuditAction::Send, "send-b")),
        )
        .await
        .unwrap();

        let by_principal = query_audit_entries(
            &audit,
            generated::AuditQueryArgs {
                provider: None,
                action: None,
                since: None,
                until: None,
                source_id: None,
                principal_id: Some("P-A".into()),
                token_id: None,
                limit: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(by_principal, vec![first]);
        let by_token = query_audit_entries(
            &audit,
            generated::AuditQueryArgs {
                provider: None,
                action: None,
                since: None,
                until: None,
                source_id: None,
                principal_id: None,
                token_id: Some("TA-B".into()),
                limit: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(by_token, vec![second]);
        assert_eq!(
            by_token[0]
                .event
                .caller
                .as_ref()
                .unwrap()
                .principal_id
                .as_deref(),
            Some("P-B")
        );
    }
}
