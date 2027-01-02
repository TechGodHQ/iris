//! `iris token` — operator-local scoped service-token lifecycle commands.
//!
//! This is the reviewed R2 interface: a command on the server, run by the OS
//! account that owns the configured authority store. Nothing here listens on a
//! socket, authenticates a remote caller or requires `iris.admin`, so no HTTP
//! route or MCP tool can mint, list or revoke a token.
//!
//! The secret is printed exactly once — on stdout by default, or on an inherited
//! file descriptor — and every other message goes to stderr, so a caller can pipe
//! the secret safely. The authority stores only its SHA-256 digest, and the audit
//! record written for each mint, grant change and revoke is content-free.

use std::{
    fmt,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

use clap::{Args, Subcommand};
use iris_core::{
    AuditAction, AuditCaller, AuditEvent, AuditLog, AuthorityGeneration, ClientId,
    DEFAULT_TOKEN_LIFETIME_DAYS, MAX_TOKEN_LIFETIME_DAYS, MintTokenRequest, PrincipalId,
    SECONDS_PER_DAY, Scope, ScopeSet, ScopedTokenAuthority, SourceGrantSet, SourceId,
    StoredTokenRecord, SystemClock, TokenAuthorityError, TokenGrants, TokenId, TokenLifetime,
    TokenSubject, UnixClock,
};
use iris_providers::config::{IrisConfig, load_default_config};
use iris_storage::SqliteTokenAuthority;
use uuid::Uuid;

/// Exit code for invalid input or configuration.
const EXIT_INVALID_INPUT: i32 = 2;
/// Exit code for an unavailable authority or a conflicting authority write.
const EXIT_AUTHORITY_UNAVAILABLE: i32 = 3;
/// Exit code for an operation the authority refused.
const EXIT_DENIED: i32 = 4;
/// Audit `provider` label for token-lifecycle events; the audit log has no
/// provider for these operations, and this fixed label keeps them findable.
const AUDIT_PROVIDER: &str = "token-authority";
/// Prefix on every minted secret, so an operator can tell a scoped token from
/// other Iris credentials without reading the authority.
const SECRET_PREFIX: &str = "iris_sk_";

/// One failed `iris token` invocation, carrying the documented exit code.
#[derive(Debug)]
pub struct TokenCliError {
    code: i32,
    message: String,
}

impl TokenCliError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: EXIT_INVALID_INPUT,
            message: message.into(),
        }
    }

    fn authority(message: impl Into<String>) -> Self {
        Self {
            code: EXIT_AUTHORITY_UNAVAILABLE,
            message: message.into(),
        }
    }

    fn denied(message: impl Into<String>) -> Self {
        Self {
            code: EXIT_DENIED,
            message: message.into(),
        }
    }

    /// The documented process exit code for this failure.
    #[must_use]
    pub const fn exit_code(&self) -> i32 {
        self.code
    }
}

impl fmt::Display for TokenCliError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

/// `iris token` arguments.
#[derive(Args)]
pub struct TokenArgs {
    #[command(subcommand)]
    command: TokenCommand,
}

#[derive(Subcommand)]
enum TokenCommand {
    /// Mint one scoped service token and print its secret exactly once.
    Mint(MintArgs),
    /// List tokens with their identity, grants, lifetime and status.
    List(ListArgs),
    /// Revoke one token, or every active token of one principal.
    Revoke(RevokeArgs),
    /// Replace one token's scopes and source grants.
    SetGrants(SetGrantsArgs),
}

/// Settings every token subcommand shares.
#[derive(Args, Clone, Debug)]
struct SettingsArgs {
    /// Authority file. Defaults to `IRIS_TOKEN_AUTHORITY_PATH`.
    #[arg(
        long,
        env = "IRIS_TOKEN_AUTHORITY_PATH",
        hide_env_values = true,
        value_name = "PATH"
    )]
    authority: Option<PathBuf>,
    /// Minimum durable authority generation to accept.
    ///
    /// Defaults to `IRIS_TOKEN_AUTHORITY_GENERATION_FLOOR` (0). A store below the
    /// floor is refused, which is the restore guard.
    #[arg(
        long,
        env = "IRIS_TOKEN_AUTHORITY_GENERATION_FLOOR",
        hide_env_values = true,
        value_name = "N"
    )]
    generation_floor: Option<u64>,
    /// Iris TOML config used to resolve configured source instances.
    ///
    /// Defaults to `IRIS_CONFIG`, `./iris.toml`, or `~/.config/iris/config.toml`.
    #[arg(long, value_name = "PATH")]
    config: Option<PathBuf>,
    /// Audit directory. Defaults to `IRIS_AUDIT_DIR` or the platform data directory.
    #[arg(
        long,
        env = "IRIS_AUDIT_DIR",
        hide_env_values = true,
        value_name = "PATH"
    )]
    audit_dir: Option<PathBuf>,
}

/// Scope and source-grant arguments shared by `mint` and `set-grants`.
#[derive(Args, Clone, Debug)]
struct GrantsArgs {
    /// Scope name, repeatable. Exact names only, for example `iris.messages.read`.
    #[arg(long = "scope", value_name = "SCOPE", required = true)]
    scopes: Vec<String>,
    /// Grant one configured provider-instance id, repeatable.
    ///
    /// `all` grants every source; omitting the flag grants none.
    #[arg(long = "source", value_name = "INSTANCE")]
    sources: Vec<String>,
}

/// `iris token mint` arguments.
#[derive(Args)]
struct MintArgs {
    #[command(flatten)]
    settings: SettingsArgs,
    #[command(flatten)]
    grants: GrantsArgs,
    /// Principal the token is issued to.
    #[arg(long, value_name = "ID")]
    principal: String,
    /// Registered client the token is issued to.
    #[arg(long, value_name = "ID")]
    client: String,
    /// Operator display label; never used for authorization.
    #[arg(long, value_name = "TEXT")]
    label: Option<String>,
    /// Lifetime in days (default 90, maximum 365).
    #[arg(long, value_name = "DAYS")]
    days: Option<u64>,
    /// Issuer principal recorded on the token and its audit event.
    ///
    /// Defaults to the `USER` environment value; pass it when the operator
    /// identity is not the local account name.
    #[arg(long, value_name = "ID")]
    issuer: Option<String>,
    /// Write the secret to this inherited file descriptor instead of stdout.
    #[arg(long, value_name = "FD")]
    secret_fd: Option<i32>,
}

/// `iris token list` arguments.
#[derive(Args)]
struct ListArgs {
    #[command(flatten)]
    settings: SettingsArgs,
    /// Print the records as JSON.
    #[arg(long)]
    json: bool,
    /// Only keys whose expiry falls within this many days (inclusive).
    #[arg(long, value_name = "DAYS")]
    expires_within_days: Option<u64>,
}

/// `iris token revoke` arguments.
#[derive(Args)]
struct RevokeArgs {
    #[command(flatten)]
    settings: SettingsArgs,
    /// Revoke exactly this token id.
    #[arg(long, value_name = "ID")]
    token_id: Option<String>,
    /// Revoke every active token of this principal.
    #[arg(long, value_name = "ID")]
    principal: Option<String>,
    /// Issuer principal recorded on the audit event. Defaults to `USER`.
    #[arg(long, value_name = "ID")]
    issuer: Option<String>,
    /// Print the revoked token ids as JSON.
    #[arg(long)]
    json: bool,
}

/// `iris token set-grants` arguments.
#[derive(Args)]
struct SetGrantsArgs {
    #[command(flatten)]
    settings: SettingsArgs,
    #[command(flatten)]
    grants: GrantsArgs,
    /// Token id whose grants are replaced.
    #[arg(long, value_name = "ID")]
    token_id: String,
    /// Issuer principal recorded on the audit event. Defaults to `USER`.
    #[arg(long, value_name = "ID")]
    issuer: Option<String>,
}

/// One row of `iris token list` output.
#[derive(serde::Serialize)]
struct TokenRow {
    token_id: String,
    principal: String,
    client: String,
    label: Option<String>,
    scopes: Vec<&'static str>,
    source_grants: serde_json::Value,
    issued_at: String,
    expires_at: String,
    status: &'static str,
}

impl TokenRow {
    fn new(record: &StoredTokenRecord, now_unix: u64) -> Self {
        Self {
            token_id: record.token_id.as_str().to_owned(),
            principal: record.principal_id.as_str().to_owned(),
            client: record.client_id.as_str().to_owned(),
            label: record.label.clone(),
            scopes: scope_names(record.scopes),
            source_grants: source_grants_json(&record.source_grants),
            issued_at: render_instant(record.issued_at_unix),
            expires_at: render_instant(record.expires_at_unix),
            status: status_name(record, now_unix),
        }
    }
}

/// Execute one `iris token` subcommand.
pub async fn execute(args: TokenArgs) -> Result<(), TokenCliError> {
    match args.command {
        TokenCommand::Mint(args) => mint(args).await,
        TokenCommand::List(args) => list(&args),
        TokenCommand::Revoke(args) => revoke(args).await,
        TokenCommand::SetGrants(args) => set_grants(args).await,
    }
}

async fn mint(args: MintArgs) -> Result<(), TokenCliError> {
    let now_unix = SystemClock.now_unix();
    let lifetime = parse_lifetime(args.days, now_unix)?;
    let scopes = parse_scopes(&args.grants.scopes)?;
    let source_grants = parse_source_grants(&args.grants.sources, &args.settings)?;
    let principal = parse_principal(&args.principal, "--principal")?;
    let client = ClientId::new(args.client.clone()).map_err(|error| {
        TokenCliError::invalid(format!("invalid --client {:?}: {error}", args.client))
    })?;
    let issuer = resolve_issuer(args.issuer.as_deref())?;
    let token_id = TokenId::new(Uuid::new_v4().to_string())
        .map_err(|error| TokenCliError::invalid(format!("cannot allocate a token id: {error}")))?;
    let secret = generate_secret();
    let audit_correlation_id = Uuid::new_v4();
    let request = MintTokenRequest {
        token_id: token_id.clone(),
        presented_secret: secret.clone(),
        subject: TokenSubject::new(principal, client),
        label: args.label.clone(),
        grants: TokenGrants::new(scopes, source_grants),
        issued_at_unix: lifetime.issued_at_unix(),
        expires_at_unix: lifetime.expires_at_unix(),
        created_by: issuer.clone(),
        audit_correlation_id,
    };
    let authority = open_authority(&args.settings)?;
    let record = authority.mint(request).map_err(authority_error)?;
    // The secret is the one value that cannot be recovered from the store, so it
    // is written before the audit append: a failed append must not destroy it.
    write_secret(&secret, args.secret_fd)?;
    eprintln!(
        "minted token {} for principal {} / client {}; scopes [{}]; sources {}; issued {}; expires {}; authority generation {}; audit correlation {audit_correlation_id}",
        record.token_id.as_str(),
        record.principal_id.as_str(),
        record.client_id.as_str(),
        scope_names(record.scopes).join(","),
        describe_source_grants(&record.source_grants),
        render_instant(record.issued_at_unix),
        render_instant(record.expires_at_unix),
        record.authority_generation.get(),
    );
    let event = AuditEvent {
        action: AuditAction::MintToken,
        provider: AUDIT_PROVIDER.to_owned(),
        source_id: Some(record.token_id.as_str().to_owned()),
        timestamp: chrono::Utc::now(),
        metadata: serde_json::json!({
            "token_id": record.token_id.as_str(),
            "principal_id": record.principal_id.as_str(),
            "client_id": record.client_id.as_str(),
            "scopes": scope_names(record.scopes),
            "source_grants": source_grants_json(&record.source_grants),
            "issuer": issuer.as_str(),
            "authority_generation": record.authority_generation.get(),
            "audit_correlation_id": audit_correlation_id,
        }),
        caller: Some(AuditCaller::local()),
    };
    record_audit(&args.settings, event).await
}

fn list(args: &ListArgs) -> Result<(), TokenCliError> {
    let authority = open_authority(&args.settings)?;
    let records = authority.list_records().map_err(authority_error)?;
    let now_unix = SystemClock.now_unix();
    let window_end = args
        .expires_within_days
        .map(|days| now_unix.saturating_add(days.saturating_mul(SECONDS_PER_DAY)));
    // The window keeps every key whose expiry falls in `[now, now + days]`; a
    // key that already expired is not "expiring within" the window and is only
    // listed without the filter.
    let rows: Vec<TokenRow> = records
        .iter()
        .filter(|record| {
            window_end.is_none_or(|end| {
                record.expires_at_unix >= now_unix && record.expires_at_unix <= end
            })
        })
        .map(|record| TokenRow::new(record, now_unix))
        .collect();
    if args.json {
        print_json(&rows)?;
        return Ok(());
    }
    for row in &rows {
        println!(
            "{}  {}  principal={}  client={}  scopes=[{}]  sources={}  issued={}  expires={}{}",
            row.token_id,
            row.status,
            row.principal,
            row.client,
            row.scopes.join(","),
            describe_json_sources(&row.source_grants),
            row.issued_at,
            row.expires_at,
            row.label
                .as_ref()
                .map_or_else(String::new, |label| format!("  label={label:?}")),
        );
    }
    Ok(())
}

async fn revoke(args: RevokeArgs) -> Result<(), TokenCliError> {
    let now_unix = SystemClock.now_unix();
    let issuer = resolve_issuer(args.issuer.as_deref())?;
    let authority = open_authority(&args.settings)?;
    match (args.token_id.as_deref(), args.principal.as_deref()) {
        (Some(token_id), None) => {
            let token_id = TokenId::new(token_id.to_owned()).map_err(|error| {
                TokenCliError::invalid(format!("invalid --token-id {token_id:?}: {error}"))
            })?;
            let record = authority
                .revoke_token(&token_id, now_unix)
                .map_err(authority_error)?;
            let revoked_ids = vec![record.token_id.as_str().to_owned()];
            eprintln!(
                "revocation durable for {}; state {}; revoked at {}; authority generation {}",
                record.token_id.as_str(),
                record.state.as_str(),
                record
                    .revoked_at_unix
                    .map_or_else(|| "unknown".to_owned(), render_instant),
                record.authority_generation.get(),
            );
            let event = revoke_audit_event(
                AuditAction::RevokeToken,
                &revoked_ids,
                None,
                &issuer,
                now_unix,
                &record,
            );
            record_audit(&args.settings, event).await?;
            print_revoked(&revoked_ids, args.json)
        }
        (None, Some(principal_id)) => {
            let principal_id = parse_principal(principal_id, "--principal")?;
            let revocation = authority
                .revoke_principal(&principal_id, now_unix)
                .map_err(authority_error)?;
            let revoked_ids: Vec<String> = revocation
                .revoked
                .iter()
                .map(|token_id| token_id.as_str().to_owned())
                .collect();
            if revoked_ids.is_empty() {
                eprintln!(
                    "no active tokens for principal {}; nothing to revoke",
                    principal_id.as_str()
                );
            } else {
                eprintln!(
                    "revocation durable for {} token(s) of principal {}; authority generation {}",
                    revoked_ids.len(),
                    principal_id.as_str(),
                    revocation.authority_generation.get(),
                );
            }
            let event = AuditEvent {
                action: AuditAction::RevokeToken,
                provider: AUDIT_PROVIDER.to_owned(),
                source_id: Some(principal_id.as_str().to_owned()),
                timestamp: chrono::Utc::now(),
                metadata: serde_json::json!({
                    "principal_id": principal_id.as_str(),
                    "revoked_token_ids": revoked_ids,
                    "issuer": issuer.as_str(),
                    "authority_generation": revocation.authority_generation.get(),
                    "revoked_at_unix": now_unix,
                }),
                caller: Some(AuditCaller::local()),
            };
            record_audit(&args.settings, event).await?;
            print_revoked(&revoked_ids, args.json)
        }
        (Some(_), Some(_)) => Err(TokenCliError::invalid(
            "pass exactly one of --token-id or --principal, not both",
        )),
        (None, None) => Err(TokenCliError::invalid(
            "pass exactly one of --token-id or --principal",
        )),
    }
}

async fn set_grants(args: SetGrantsArgs) -> Result<(), TokenCliError> {
    let scopes = parse_scopes(&args.grants.scopes)?;
    let source_grants = parse_source_grants(&args.grants.sources, &args.settings)?;
    let issuer = resolve_issuer(args.issuer.as_deref())?;
    let token_id = TokenId::new(args.token_id.clone()).map_err(|error| {
        TokenCliError::invalid(format!("invalid --token-id {:?}: {error}", args.token_id))
    })?;
    let authority = open_authority(&args.settings)?;
    let record = authority
        .update_grants(&token_id, TokenGrants::new(scopes, source_grants))
        .map_err(authority_error)?;
    eprintln!(
        "grants replaced for {}; scopes [{}]; sources {}; authority generation {}",
        record.token_id.as_str(),
        scope_names(record.scopes).join(","),
        describe_source_grants(&record.source_grants),
        record.authority_generation.get(),
    );
    let event = AuditEvent {
        action: AuditAction::UpdateTokenGrants,
        provider: AUDIT_PROVIDER.to_owned(),
        source_id: Some(record.token_id.as_str().to_owned()),
        timestamp: chrono::Utc::now(),
        metadata: serde_json::json!({
            "token_id": record.token_id.as_str(),
            "principal_id": record.principal_id.as_str(),
            "client_id": record.client_id.as_str(),
            "scopes": scope_names(record.scopes),
            "source_grants": source_grants_json(&record.source_grants),
            "issuer": issuer.as_str(),
            "authority_generation": record.authority_generation.get(),
        }),
        caller: Some(AuditCaller::local()),
    };
    record_audit(&args.settings, event).await?;
    println!("{}", record.token_id.as_str());
    Ok(())
}

fn open_authority(settings: &SettingsArgs) -> Result<SqliteTokenAuthority, TokenCliError> {
    let path = settings.authority.clone().ok_or_else(|| {
        TokenCliError::invalid(
            "an authority file is required: pass --authority or set IRIS_TOKEN_AUTHORITY_PATH",
        )
    })?;
    let generation_floor = AuthorityGeneration::new(settings.generation_floor.unwrap_or(0));
    SqliteTokenAuthority::open(&path, generation_floor).map_err(authority_error)
}

/// Map one authority failure to its documented exit code.
fn authority_error(error: TokenAuthorityError) -> TokenCliError {
    match error {
        TokenAuthorityError::UnknownToken { token_id } => {
            TokenCliError::denied(format!("no token record {:?} exists", token_id.as_str()))
        }
        TokenAuthorityError::RevokedToken { token_id } => TokenCliError::denied(format!(
            "token record {:?} is revoked; revocation is terminal",
            token_id.as_str()
        )),
        TokenAuthorityError::InvalidLifetime(inner) => {
            TokenCliError::invalid(format!("token lifetime is invalid: {inner}"))
        }
        TokenAuthorityError::MalformedRecord { reason } => {
            TokenCliError::authority(format!("the authority holds a malformed record: {reason}"))
        }
        TokenAuthorityError::DuplicateToken { token_id } => TokenCliError::authority(format!(
            "token record {:?} already exists",
            token_id.as_str()
        )),
        TokenAuthorityError::DuplicateDigest => TokenCliError::authority(
            "the minted secret collides with an existing digest".to_owned(),
        ),
        other => TokenCliError::authority(format!("token authority failure: {other}")),
    }
}

fn parse_scopes(names: &[String]) -> Result<ScopeSet, TokenCliError> {
    let mut scopes = Vec::with_capacity(names.len());
    for name in names {
        let scope = Scope::from_name(name).map_err(|_| {
            let known: Vec<&str> = Scope::ALL.iter().copied().map(Scope::as_str).collect();
            TokenCliError::invalid(format!(
                "unknown scope {name:?}; expected one of [{}]",
                known.join(", ")
            ))
        })?;
        scopes.push(scope);
    }
    Ok(ScopeSet::from_scopes(scopes))
}

fn parse_source_grants(
    sources: &[String],
    settings: &SettingsArgs,
) -> Result<SourceGrantSet, TokenCliError> {
    if sources.is_empty() {
        return Ok(SourceGrantSet::none());
    }
    if sources.iter().any(|source| source == "all") {
        if sources.len() > 1 {
            return Err(TokenCliError::invalid(
                "`--source all` cannot be combined with named sources",
            ));
        }
        return Ok(SourceGrantSet::all());
    }
    let known = known_instance_ids(settings)?;
    let mut ids = Vec::with_capacity(sources.len());
    for source in sources {
        if !known.iter().any(|known_id| known_id == source) {
            let configured = if known.is_empty() {
                "none configured".to_owned()
            } else {
                known.join(", ")
            };
            return Err(TokenCliError::invalid(format!(
                "unknown source {source:?}; configured provider instances: {configured}"
            )));
        }
        ids.push(SourceId::new(source.clone()).map_err(|error| {
            TokenCliError::invalid(format!("invalid source {source:?}: {error}"))
        })?);
    }
    Ok(SourceGrantSet::explicit(ids))
}

/// Configured provider-instance ids, resolved without touching any credential.
fn known_instance_ids(settings: &SettingsArgs) -> Result<Vec<String>, TokenCliError> {
    let config = match settings.config.as_deref() {
        Some(path) => load_config_path(path)?,
        None => load_default_config().map_err(|error| {
            TokenCliError::invalid(format!("cannot load the default Iris config: {error}"))
        })?,
    };
    config
        .enabled_provider_instance_ids()
        .map_err(|error| TokenCliError::invalid(format!("invalid provider identifiers: {error}")))
}

fn load_config_path(path: &Path) -> Result<IrisConfig, TokenCliError> {
    let mut config = IrisConfig::from_path(path).map_err(|error| {
        TokenCliError::invalid(format!("cannot read config {}: {error}", path.display()))
    })?;
    config.apply_env_overrides().map_err(|error| {
        TokenCliError::invalid(format!(
            "cannot apply environment overrides to {}: {error}",
            path.display()
        ))
    })?;
    Ok(config)
}

fn parse_lifetime(days: Option<u64>, now_unix: u64) -> Result<TokenLifetime, TokenCliError> {
    let days = days.unwrap_or(DEFAULT_TOKEN_LIFETIME_DAYS);
    if days == 0 || days > MAX_TOKEN_LIFETIME_DAYS {
        return Err(TokenCliError::invalid(format!(
            "--days {days} is outside the 1..={MAX_TOKEN_LIFETIME_DAYS} day range"
        )));
    }
    let expires_at_unix = now_unix.saturating_add(days.saturating_mul(SECONDS_PER_DAY));
    TokenLifetime::new(now_unix, Some(expires_at_unix))
        .map_err(|error| TokenCliError::invalid(format!("invalid token lifetime: {error}")))
}

fn parse_principal(value: &str, flag: &str) -> Result<PrincipalId, TokenCliError> {
    PrincipalId::new(value.to_owned())
        .map_err(|error| TokenCliError::invalid(format!("invalid {flag} {value:?}: {error}")))
}

/// The issuer recorded on a token and its audit event.
///
/// An explicit `--issuer` always wins; otherwise the local OS account name is
/// used, because the interface is operator-local by design.
fn resolve_issuer(explicit: Option<&str>) -> Result<PrincipalId, TokenCliError> {
    if let Some(value) = explicit {
        return parse_principal(value, "--issuer");
    }
    let account = std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            TokenCliError::invalid(
                "the issuer is unknown: pass --issuer or set USER in the environment",
            )
        })?;
    parse_principal(&account, "--issuer (from USER)")
}

/// Mint a 256-bit secret from two independent `UUIDv4` draws (122 random bits each).
fn generate_secret() -> String {
    format!(
        "{SECRET_PREFIX}{}{}",
        Uuid::new_v4().simple(),
        Uuid::new_v4().simple()
    )
}

fn write_secret(secret: &str, secret_fd: Option<i32>) -> Result<(), TokenCliError> {
    match secret_fd {
        None => {
            let mut stdout = std::io::stdout().lock();
            stdout
                .write_all(secret.as_bytes())
                .and_then(|()| stdout.write_all(b"\n"))
                .and_then(|()| stdout.flush())
                .map_err(|error| {
                    TokenCliError::authority(format!("cannot write the secret to stdout: {error}"))
                })
        }
        Some(fd) => {
            // An inherited descriptor is opened through `/dev/fd` so no unsafe
            // code is needed to rebuild a `File` from a raw descriptor. This is
            // the reviewed Linux/POSIX form; an unavailable procfs is a hard
            // error, never a silent fallback to stdout.
            let path = format!("/dev/fd/{fd}");
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .map_err(|error| {
                    TokenCliError::authority(format!(
                        "cannot open --secret-fd {fd} ({path}): {error}"
                    ))
                })?;
            file.write_all(secret.as_bytes())
                .and_then(|()| file.write_all(b"\n"))
                .and_then(|()| file.flush())
                .map_err(|error| {
                    TokenCliError::authority(format!(
                        "cannot write the secret to --secret-fd {fd}: {error}"
                    ))
                })
        }
    }
}

fn audit_log(settings: &SettingsArgs) -> Arc<dyn AuditLog> {
    let dir = settings.audit_dir.clone().unwrap_or_else(default_audit_dir);
    Arc::new(iris_audit::LocalFsAuditLog::new(dir))
}

fn default_audit_dir() -> PathBuf {
    let mut path = dirs::data_local_dir().unwrap_or_else(|| PathBuf::from("./.iris"));
    path.push("iris");
    path.push("audit");
    path
}

async fn record_audit(settings: &SettingsArgs, event: AuditEvent) -> Result<(), TokenCliError> {
    audit_log(settings)
        .record(event)
        .await
        .map(|_| ())
        .map_err(|error| {
            TokenCliError::authority(format!(
                "the authority change is durable but its audit record failed: {error}"
            ))
        })
}

fn revoke_audit_event(
    action: AuditAction,
    revoked_ids: &[String],
    principal_id: Option<&PrincipalId>,
    issuer: &PrincipalId,
    revoked_at_unix: u64,
    record: &StoredTokenRecord,
) -> AuditEvent {
    AuditEvent {
        action,
        provider: AUDIT_PROVIDER.to_owned(),
        source_id: Some(record.token_id.as_str().to_owned()),
        timestamp: chrono::Utc::now(),
        metadata: serde_json::json!({
            "token_id": record.token_id.as_str(),
            "principal_id": record.principal_id.as_str(),
            "revoked_token_ids": revoked_ids,
            "principal": principal_id.map(PrincipalId::as_str),
            "issuer": issuer.as_str(),
            "authority_generation": record.authority_generation.get(),
            "revoked_at_unix": revoked_at_unix,
            "state": record.state.as_str(),
        }),
        caller: Some(AuditCaller::local()),
    }
}

fn print_revoked(revoked_ids: &[String], json: bool) -> Result<(), TokenCliError> {
    if json {
        return print_json(&serde_json::json!({ "revoked_token_ids": revoked_ids }));
    }
    for token_id in revoked_ids {
        println!("revoked {token_id}");
    }
    Ok(())
}

fn print_json<T: serde::Serialize>(value: &T) -> Result<(), TokenCliError> {
    let text = serde_json::to_string_pretty(value)
        .map_err(|error| TokenCliError::authority(format!("cannot render JSON output: {error}")))?;
    println!("{text}");
    Ok(())
}

fn scope_names(scopes: ScopeSet) -> Vec<&'static str> {
    Scope::ALL
        .iter()
        .copied()
        .filter(|scope| scopes.contains(*scope))
        .map(Scope::as_str)
        .collect()
}

fn source_grants_json(grants: &SourceGrantSet) -> serde_json::Value {
    match grants {
        SourceGrantSet::None => serde_json::json!("none"),
        SourceGrantSet::All => serde_json::json!("all"),
        SourceGrantSet::Explicit(sources) => {
            serde_json::json!(sources.iter().map(SourceId::as_str).collect::<Vec<&str>>())
        }
    }
}

fn describe_source_grants(grants: &SourceGrantSet) -> String {
    describe_json_sources(&source_grants_json(grants))
}

fn describe_json_sources(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(label) => label.clone(),
        serde_json::Value::Array(sources) => sources
            .iter()
            .filter_map(serde_json::Value::as_str)
            .collect::<Vec<&str>>()
            .join(","),
        other => other.to_string(),
    }
}

const fn status_name(record: &StoredTokenRecord, now_unix: u64) -> &'static str {
    if record.is_revoked() {
        "revoked"
    } else if record.is_expired(now_unix) {
        "expired"
    } else {
        "active"
    }
}

/// Render a Unix instant as RFC3339, falling back to raw seconds when the value
/// is outside the representable calendar range.
fn render_instant(unix: u64) -> String {
    i64::try_from(unix)
        .ok()
        .and_then(|seconds| chrono::DateTime::<chrono::Utc>::from_timestamp(seconds, 0))
        .map_or_else(|| format!("{unix}"), |instant| instant.to_rfc3339())
}
