//! Iris MCP stdio server binary.

use std::sync::Arc;

use iris_core::{
    AttachmentStore, AuditLog, ForwardCursorCipher, SessionAdmission, SessionProof, SurfaceKind,
    SystemClock, UnixClock,
};
use iris_mcp::{McpServer, run_jsonrpc};
use iris_providers::config::{IrisConfig, load_default_config, providers_from_default_config};
use iris_providers::forward_poll::ForwardPollService;
use tokio::io::BufReader;

fn owner_index_dir() -> std::path::PathBuf {
    std::env::var("IRIS_OWNER_INDEX_DIR").map_or_else(
        |_| {
            let mut path =
                dirs::data_local_dir().unwrap_or_else(|| std::path::PathBuf::from("./.iris"));
            path.push("iris");
            path.push("owner-index");
            path
        },
        std::path::PathBuf::from,
    )
}

fn forward_poll_service(
    config: &IrisConfig,
    providers: Vec<Arc<dyn iris_core::MessageProvider>>,
) -> anyhow::Result<Option<ForwardPollService>> {
    let Some(keys) = config.resolved_forward_cursor_keys()? else {
        return Ok(None);
    };
    let owners = Arc::new(iris_storage::AuthoritativeOwnerIndex::new(
        iris_storage::LocalFsOwnerIndexStore::new(owner_index_dir()),
    ));
    let incarnations = config.resolved_instance_incarnations()?;
    Ok(Some(ForwardPollService::new(
        providers,
        Some(owners),
        Some(Arc::new(ForwardCursorCipher::new(keys))),
        incarnations,
    )))
}

/// Mode selector for this stdio host. Local is the only implemented mode.
const MODE_ENV: &str = "IRIS_MCP_MODE";

/// Refuse an unimplemented remote MCP transport instead of fabricating or
/// silently falling back to local execution.
fn validate_mode() -> anyhow::Result<()> {
    let mode = match std::env::var(MODE_ENV) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(()),
        Err(error) => anyhow::bail!("{MODE_ENV} is not valid unicode: {error}"),
    };
    match mode.trim() {
        "" | "local" => Ok(()),
        "remote-http" | "remote_http" | "remote" => anyhow::bail!(
            "unavailable: remote MCP HTTP mode is not implemented in this stdio host; \
             run `iris serve` and use POST /mcp, or set {MODE_ENV}=local"
        ),
        other => anyhow::bail!(
            "{MODE_ENV} must be 'local' (got {other:?}); remote MCP HTTP mode is unavailable"
        ),
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    validate_mode()?;
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let attachment_dir = std::env::var("IRIS_ATTACHMENT_DIR").unwrap_or_else(|_| {
        let mut path =
            dirs::data_local_dir().unwrap_or_else(|| std::path::PathBuf::from("./.iris"));
        path.push("iris");
        path.push("attachments");
        path.to_string_lossy().into_owned()
    });
    let store: Arc<dyn AttachmentStore> = Arc::new(iris_storage::LocalFsStore::new(
        std::path::PathBuf::from(attachment_dir),
    ));

    let audit_dir = std::env::var("IRIS_AUDIT_DIR").unwrap_or_else(|_| {
        let mut path =
            dirs::data_local_dir().unwrap_or_else(|| std::path::PathBuf::from("./.iris"));
        path.push("iris");
        path.push("audit");
        path.to_string_lossy().into_owned()
    });
    let audit: Arc<dyn AuditLog> = Arc::new(iris_audit::LocalFsAuditLog::new(audit_dir));
    let providers = providers_from_default_config(&store, &audit)?;
    let server = McpServer::new(providers.clone(), audit);
    let config = load_default_config()?;
    let server = if config.ingest.sources.is_empty() {
        server
    } else {
        let ingest_dir = std::env::var("IRIS_INGEST_DIR").unwrap_or_else(|_| {
            let mut path =
                dirs::data_local_dir().unwrap_or_else(|| std::path::PathBuf::from("./.iris"));
            path.push("iris");
            path.push("ingest");
            path.to_string_lossy().into_owned()
        });
        let ingest_secrets = config.resolved_ingest_secrets();
        let registry = config.resolved_ingest_scopes()?;
        server.with_ingest(
            Arc::new(iris_storage::LocalFsIngestStore::new(ingest_dir, registry)),
            config.ingest.sources.clone(),
            ingest_secrets.into_keys(),
        )
    };
    let server = match forward_poll_service(&config, providers)? {
        Some(service) => server.with_forward_poll(Arc::new(service)),
        None => server,
    };
    let server = match std::env::var("IRIS_LAUNCH_CHANNEL") {
        Ok(root) if !root.trim().is_empty() => {
            let policy = config.resolved_credential_policy()?;
            let proof = SessionProof::adopt(
                std::path::Path::new(&root),
                &policy,
                SystemClock.now_unix(),
                SurfaceKind::LocalMcp,
            )?;
            server.with_session_admission(Arc::new(SessionAdmission::new(
                proof,
                policy,
                Arc::new(SystemClock),
            )))
        }
        _ => server,
    };
    let stdin = BufReader::new(tokio::io::stdin());
    let stdout = tokio::io::stdout();
    run_jsonrpc(server, stdin, stdout).await
}
