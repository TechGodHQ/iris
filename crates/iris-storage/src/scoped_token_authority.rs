//! Durable SQLite authority for scoped service tokens.
//!
//! One database file in Iris's configured data directory implements
//! [`ScopedTokenAuthority`] with the properties the reviewed design requires:
//!
//! * every write runs in one `BEGIN IMMEDIATE` transaction that commits with
//!   `synchronous = FULL`, so a returned success is already durable;
//! * the authority-wide generation lives in the same file and is advanced in the
//!   same transaction that stamps the record, so concurrent writers serialize on
//!   the database write lock and can never fork the generation;
//! * reads are single statements, so a server process and a separate CLI process
//!   sharing the file observe complete records, never a half-applied grant set;
//! * the file is created (or tightened) to owner-only `0600` and runs the
//!   single-file rollback journal, so the authority is one file at rest.
//!
//! Revocation is terminal here: no write path moves a record back to active. That
//! is what makes a restored older copy of the file something to refuse on a
//! generation floor rather than something to trust.

use std::{
    fmt,
    fs::{self, OpenOptions},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard},
    time::Duration,
};

use iris_core::{
    AuthorityGeneration, ClientId, MintTokenRequest, PrincipalId, PrincipalRevocation, Scope,
    ScopeSet, ScopedTokenAuthority, SourceGrantSet, SourceId, StoredTokenRecord,
    TOKEN_AUTHORITY_SCHEMA_VERSION, TokenAuthorityError, TokenDigest, TokenGrants, TokenId,
    TokenState, TokenSubject,
};
#[cfg(test)]
use iris_core::{BearerCredential, ClockSkew};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use uuid::Uuid;

/// Key holding the store's schema version in the meta table.
const SCHEMA_VERSION_KEY: &str = "schema_version";
/// Key holding the authority-wide generation in the meta table.
const GENERATION_KEY: &str = "authority_generation";
/// Stored source-grant kind: no source is granted.
const GRANT_NONE: &str = "none";
/// Stored source-grant kind: every source is granted.
const GRANT_ALL: &str = "all";
/// Stored source-grant kind: exactly the listed sources are granted.
const GRANT_EXPLICIT: &str = "explicit";
/// Owner-only file mode for the authority file.
const OWNER_ONLY_MODE: u32 = 0o600;
/// How long a writer waits for the file lock before reporting unavailability.
const BUSY_TIMEOUT: Duration = Duration::from_secs(15);

/// Columns of one stored record, in the order [`RawRecord::from_row`] reads them.
const SELECT_COLUMNS: &str = "token_id, token_digest, principal_id, client_id, label, scopes, \
     grant_kind, grant_sources, issued_at_unix, expires_at_unix, revoked_at_unix, status, \
     authority_generation, created_by, audit_correlation_id";

/// Schema of the authority file.
///
/// `token_digest` is `UNIQUE`, which is the unique digest index the design
/// requires: a second record can never share a digest, so a presented secret
/// resolves to at most one authority record.
const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS authority_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS token_records (
    token_id             TEXT PRIMARY KEY,
    token_digest         TEXT NOT NULL UNIQUE,
    principal_id         TEXT NOT NULL,
    client_id            TEXT NOT NULL,
    label                TEXT,
    scopes               TEXT NOT NULL,
    grant_kind           TEXT NOT NULL,
    grant_sources        TEXT NOT NULL,
    issued_at_unix       INTEGER NOT NULL,
    expires_at_unix      INTEGER NOT NULL,
    revoked_at_unix      INTEGER,
    status               TEXT NOT NULL,
    authority_generation INTEGER NOT NULL,
    created_by           TEXT NOT NULL,
    audit_correlation_id TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS token_records_principal_id ON token_records (principal_id);
";

/// One SQLite-backed durable authority.
///
/// The handle owns one connection and is safe to share; every operation takes
/// the connection for the length of one transaction or one statement.
pub struct SqliteTokenAuthority {
    path: PathBuf,
    connection: Mutex<Connection>,
    generation_floor: AuthorityGeneration,
}

impl fmt::Debug for SqliteTokenAuthority {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SqliteTokenAuthority")
            .field("path", &self.path)
            .field("generation_floor", &self.generation_floor)
            .finish_non_exhaustive()
    }
}

impl SqliteTokenAuthority {
    /// Open (or create) the authority file at `path`.
    ///
    /// `generation_floor` is the minimum durable generation this process will
    /// serve. A store whose generation is below the floor is refused with
    /// [`TokenAuthorityError::StaleGeneration`], which is the restore guard: an
    /// older snapshot cannot be served as authoritative.
    pub fn open(
        path: impl AsRef<Path>,
        generation_floor: AuthorityGeneration,
    ) -> Result<Self, TokenAuthorityError> {
        let path = path.as_ref().to_path_buf();
        prepare_authority_file(&path)?;
        let connection =
            Connection::open(&path).map_err(|error| TokenAuthorityError::Unavailable {
                reason: format!("cannot open the authority file: {error}"),
            })?;
        configure_connection(&connection)?;
        let authority = Self {
            path,
            connection: Mutex::new(connection),
            generation_floor,
        };
        authority.initialize_schema()?;
        authority.enforce_generation_floor()?;
        Ok(authority)
    }

    /// The file this authority owns.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The generation floor this handle enforces.
    #[must_use]
    pub const fn generation_floor(&self) -> AuthorityGeneration {
        self.generation_floor
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>, TokenAuthorityError> {
        self.connection
            .lock()
            .map_err(|_| TokenAuthorityError::Unavailable {
                reason: "the authority connection lock was poisoned by an earlier failure"
                    .to_owned(),
            })
    }

    /// Create the schema, or refuse a store written by another schema version.
    fn initialize_schema(&self) -> Result<(), TokenAuthorityError> {
        let mut guard = self.lock()?;
        let transaction = guard
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| unreadable(&error))?;
        transaction
            .execute_batch(SCHEMA_SQL)
            .map_err(|error| unreadable(&error))?;
        let found: Option<String> = transaction
            .query_row(
                "SELECT value FROM authority_meta WHERE key = ?1",
                [SCHEMA_VERSION_KEY],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| unreadable(&error))?;
        match found {
            Some(found) if found == TOKEN_AUTHORITY_SCHEMA_VERSION => {}
            Some(found) => {
                return Err(TokenAuthorityError::UnsupportedSchemaVersion {
                    found,
                    required: TOKEN_AUTHORITY_SCHEMA_VERSION,
                });
            }
            None => {
                transaction
                    .execute(
                        "INSERT INTO authority_meta (key, value) VALUES (?1, ?2)",
                        params![SCHEMA_VERSION_KEY, TOKEN_AUTHORITY_SCHEMA_VERSION],
                    )
                    .map_err(|error| unreadable(&error))?;
                transaction
                    .execute(
                        "INSERT OR IGNORE INTO authority_meta (key, value) VALUES (?1, ?2)",
                        params![GENERATION_KEY, "0"],
                    )
                    .map_err(|error| unreadable(&error))?;
            }
        }
        let committed = transaction.commit().map_err(|error| unavailable(&error));
        drop(guard);
        committed
    }

    fn enforce_generation_floor(&self) -> Result<(), TokenAuthorityError> {
        let store_generation = self.authority_generation()?;
        if !store_generation.meets_floor(self.generation_floor) {
            return Err(TokenAuthorityError::StaleGeneration {
                store_generation,
                floor: self.generation_floor,
            });
        }
        Ok(())
    }

    /// Run one immediate transaction and advance the generation only if it wrote.
    fn write<T>(
        &self,
        operation: impl FnOnce(
            &Transaction<'_>,
            AuthorityGeneration,
        ) -> Result<(T, WriteOutcome), TokenAuthorityError>,
    ) -> Result<T, TokenAuthorityError> {
        let mut guard = self.lock()?;
        let transaction = guard
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| unavailable(&error))?;
        let current = read_generation(&transaction)?;
        let next = AuthorityGeneration::new(
            current
                .get()
                .checked_add(1)
                .ok_or(TokenAuthorityError::Conflict)?,
        );
        let (value, outcome) = operation(&transaction, next)?;
        if matches!(outcome, WriteOutcome::Written) {
            transaction
                .execute(
                    "UPDATE authority_meta SET value = ?1 WHERE key = ?2",
                    params![next.get().to_string(), GENERATION_KEY],
                )
                .map_err(|error| unavailable(&error))?;
        }
        transaction.commit().map_err(|error| unavailable(&error))?;
        drop(guard);
        Ok(value)
    }
}

/// Whether one authority transaction actually wrote anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteOutcome {
    /// The transaction wrote; the generation must advance.
    Written,
    /// The requested change was already durable; nothing was written.
    Unchanged,
}

impl ScopedTokenAuthority for SqliteTokenAuthority {
    fn mint(&self, request: MintTokenRequest) -> Result<StoredTokenRecord, TokenAuthorityError> {
        let lifetime = request.lifetime()?;
        let digest = request.digest();
        let expires_at_unix =
            lifetime
                .expires_at_unix()
                .ok_or_else(|| TokenAuthorityError::MalformedRecord {
                    reason: "a scoped token lifetime must carry an expiry".to_owned(),
                })?;
        let TokenSubject {
            principal_id,
            client_id,
        } = request.subject;
        let TokenGrants {
            scopes,
            source_grants,
        } = request.grants;
        let record = StoredTokenRecord {
            token_id: request.token_id,
            digest,
            principal_id,
            client_id,
            label: request.label,
            scopes,
            source_grants,
            issued_at_unix: lifetime.issued_at_unix(),
            expires_at_unix,
            revoked_at_unix: None,
            state: TokenState::Active,
            authority_generation: AuthorityGeneration::new(0),
            created_by: request.created_by,
            audit_correlation_id: request.audit_correlation_id,
        };
        self.write(move |transaction, generation| {
            let mut record = record;
            record.authority_generation = generation;
            insert_record(transaction, &record)?;
            Ok((record, WriteOutcome::Written))
        })
    }

    fn update_grants(
        &self,
        token_id: &TokenId,
        grants: TokenGrants,
    ) -> Result<StoredTokenRecord, TokenAuthorityError> {
        let token_id = token_id.clone();
        self.write(move |transaction, generation| {
            let Some(mut record) = find_in(transaction, &token_id)? else {
                return Err(TokenAuthorityError::UnknownToken { token_id });
            };
            if record.is_revoked() {
                return Err(TokenAuthorityError::RevokedToken { token_id });
            }
            let (grant_kind, grant_sources) = encode_source_grants(&grants.source_grants);
            transaction
                .execute(
                    "UPDATE token_records SET scopes = ?1, grant_kind = ?2, grant_sources = ?3, \
                     authority_generation = ?4 WHERE token_id = ?5",
                    params![
                        encode_scopes(grants.scopes),
                        grant_kind,
                        grant_sources,
                        i64_from(generation.get())?,
                        token_id.as_str(),
                    ],
                )
                .map_err(|error| map_write_error(&error))?;
            record.scopes = grants.scopes;
            record.source_grants = grants.source_grants;
            record.authority_generation = generation;
            Ok((record, WriteOutcome::Written))
        })
    }

    fn revoke_token(
        &self,
        token_id: &TokenId,
        revoked_at_unix: u64,
    ) -> Result<StoredTokenRecord, TokenAuthorityError> {
        let token_id = token_id.clone();
        self.write(move |transaction, generation| {
            let Some(mut record) = find_in(transaction, &token_id)? else {
                return Err(TokenAuthorityError::UnknownToken { token_id });
            };
            if record.is_revoked() {
                // Already durable: a repeated revoke changes nothing and must not
                // advance the generation.
                return Ok((record, WriteOutcome::Unchanged));
            }
            transaction
                .execute(
                    "UPDATE token_records SET status = ?1, revoked_at_unix = ?2, \
                     authority_generation = ?3 WHERE token_id = ?4",
                    params![
                        TokenState::Revoked.as_str(),
                        i64_from(revoked_at_unix)?,
                        i64_from(generation.get())?,
                        token_id.as_str(),
                    ],
                )
                .map_err(|error| map_write_error(&error))?;
            record.state = TokenState::Revoked;
            record.revoked_at_unix = Some(revoked_at_unix);
            record.authority_generation = generation;
            Ok((record, WriteOutcome::Written))
        })
    }

    fn revoke_principal(
        &self,
        principal_id: &PrincipalId,
        revoked_at_unix: u64,
    ) -> Result<PrincipalRevocation, TokenAuthorityError> {
        let principal_id = principal_id.clone();
        self.write(move |transaction, generation| {
            let token_ids = active_token_ids(transaction, &principal_id)?;
            if token_ids.is_empty() {
                return Ok((
                    PrincipalRevocation {
                        revoked: Vec::new(),
                        authority_generation: read_generation(transaction)?,
                    },
                    WriteOutcome::Unchanged,
                ));
            }
            transaction
                .execute(
                    "UPDATE token_records SET status = ?1, revoked_at_unix = ?2, \
                     authority_generation = ?3 WHERE principal_id = ?4 AND status = ?5",
                    params![
                        TokenState::Revoked.as_str(),
                        i64_from(revoked_at_unix)?,
                        i64_from(generation.get())?,
                        principal_id.as_str(),
                        TokenState::Active.as_str(),
                    ],
                )
                .map_err(|error| map_write_error(&error))?;
            Ok((
                PrincipalRevocation {
                    revoked: token_ids,
                    authority_generation: generation,
                },
                WriteOutcome::Written,
            ))
        })
    }

    fn find_by_digest(
        &self,
        digest: TokenDigest,
    ) -> Result<Option<StoredTokenRecord>, TokenAuthorityError> {
        let guard = self.lock()?;
        let sql = format!("SELECT {SELECT_COLUMNS} FROM token_records WHERE token_digest = ?1");
        let raw = guard
            .query_row(&sql, [digest.to_hex()], RawRecord::from_row)
            .optional()
            .map_err(|error| unreadable(&error))?;
        let record = raw.map(RawRecord::into_record).transpose();
        drop(guard);
        record
    }

    fn find(&self, token_id: &TokenId) -> Result<Option<StoredTokenRecord>, TokenAuthorityError> {
        let guard = self.lock()?;
        find_in(&guard, token_id)
    }

    fn list_records(&self) -> Result<Vec<StoredTokenRecord>, TokenAuthorityError> {
        let guard = self.lock()?;
        let sql =
            format!("SELECT {SELECT_COLUMNS} FROM token_records ORDER BY issued_at_unix, token_id");
        let mut statement = guard.prepare(&sql).map_err(|error| unreadable(&error))?;
        let rows = statement
            .query_map([], RawRecord::from_row)
            .map_err(|error| unreadable(&error))?;
        let mut records = Vec::new();
        for row in rows {
            let raw = row.map_err(|error| unreadable(&error))?;
            records.push(raw.into_record()?);
        }
        drop(statement);
        drop(guard);
        Ok(records)
    }

    fn authority_generation(&self) -> Result<AuthorityGeneration, TokenAuthorityError> {
        let guard = self.lock()?;
        read_generation(&guard)
    }
}

/// Create the authority file with owner-only permissions, tightening an existing one.
fn prepare_authority_file(path: &Path) -> Result<(), TokenAuthorityError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|error| TokenAuthorityError::Unavailable {
            reason: format!("cannot create the authority data directory: {error}"),
        })?;
    }
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(OWNER_ONLY_MODE)
        .open(path)
        .map_err(|error| TokenAuthorityError::Unavailable {
            reason: format!("cannot create the authority file: {error}"),
        })?;
    file.set_permissions(fs::Permissions::from_mode(OWNER_ONLY_MODE))
        .map_err(|error| TokenAuthorityError::Unavailable {
            reason: format!("cannot restrict the authority file to owner-only access: {error}"),
        })?;
    Ok(())
}

/// Pin the connection to the single-file, durable configuration.
fn configure_connection(connection: &Connection) -> Result<(), TokenAuthorityError> {
    connection
        .busy_timeout(BUSY_TIMEOUT)
        .map_err(|error| unavailable(&error))?;
    let journal_mode: String = connection
        .query_row("PRAGMA journal_mode = DELETE", [], |row| row.get(0))
        .map_err(|error| unreadable(&error))?;
    if !journal_mode.eq_ignore_ascii_case("delete") {
        return Err(TokenAuthorityError::Unavailable {
            reason: format!(
                "the authority file refused the single-file rollback journal (reported {journal_mode})"
            ),
        });
    }
    connection
        .pragma_update(None, "synchronous", "FULL")
        .map_err(|error| unavailable(&error))?;
    Ok(())
}

fn read_generation(connection: &Connection) -> Result<AuthorityGeneration, TokenAuthorityError> {
    let raw: Option<String> = connection
        .query_row(
            "SELECT value FROM authority_meta WHERE key = ?1",
            [GENERATION_KEY],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| unreadable(&error))?;
    let raw = raw.ok_or_else(|| TokenAuthorityError::MalformedRecord {
        reason: "the authority file has no generation row".to_owned(),
    })?;
    raw.parse::<u64>()
        .map(AuthorityGeneration::new)
        .map_err(|_| TokenAuthorityError::MalformedRecord {
            reason: "the authority generation is not a non-negative integer".to_owned(),
        })
}

fn find_in(
    connection: &Connection,
    token_id: &TokenId,
) -> Result<Option<StoredTokenRecord>, TokenAuthorityError> {
    let sql = format!("SELECT {SELECT_COLUMNS} FROM token_records WHERE token_id = ?1");
    let raw = connection
        .query_row(&sql, [token_id.as_str()], RawRecord::from_row)
        .optional()
        .map_err(|error| unreadable(&error))?;
    raw.map(RawRecord::into_record).transpose()
}

fn active_token_ids(
    transaction: &Transaction<'_>,
    principal_id: &PrincipalId,
) -> Result<Vec<TokenId>, TokenAuthorityError> {
    let mut statement = transaction
        .prepare(
            "SELECT token_id FROM token_records WHERE principal_id = ?1 AND status = ?2 \
             ORDER BY token_id",
        )
        .map_err(|error| unreadable(&error))?;
    let rows = statement
        .query_map(
            params![principal_id.as_str(), TokenState::Active.as_str()],
            |row| row.get::<_, String>(0),
        )
        .map_err(|error| unreadable(&error))?;
    let mut token_ids = Vec::new();
    for row in rows {
        let raw = row.map_err(|error| unreadable(&error))?;
        token_ids.push(
            TokenId::new(raw)
                .map_err(|_| malformed("a stored token id is not a valid token identity"))?,
        );
    }
    Ok(token_ids)
}

fn insert_record(
    transaction: &Transaction<'_>,
    record: &StoredTokenRecord,
) -> Result<(), TokenAuthorityError> {
    if find_in(transaction, &record.token_id)?.is_some() {
        return Err(TokenAuthorityError::DuplicateToken {
            token_id: record.token_id.clone(),
        });
    }
    let digest_hex = record.digest.to_hex();
    let existing_digest: Option<String> = transaction
        .query_row(
            "SELECT token_id FROM token_records WHERE token_digest = ?1",
            [digest_hex.as_str()],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| unreadable(&error))?;
    if existing_digest.is_some() {
        return Err(TokenAuthorityError::DuplicateDigest);
    }
    let (grant_kind, grant_sources) = encode_source_grants(&record.source_grants);
    transaction
        .execute(
            "INSERT INTO token_records (token_id, token_digest, principal_id, client_id, label, \
             scopes, grant_kind, grant_sources, issued_at_unix, expires_at_unix, revoked_at_unix, \
             status, authority_generation, created_by, audit_correlation_id) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
            params![
                record.token_id.as_str(),
                digest_hex,
                record.principal_id.as_str(),
                record.client_id.as_str(),
                record.label,
                encode_scopes(record.scopes),
                grant_kind,
                grant_sources,
                i64_from(record.issued_at_unix)?,
                i64_from(record.expires_at_unix)?,
                record.revoked_at_unix.map(i64_from).transpose()?,
                record.state.as_str(),
                i64_from(record.authority_generation.get())?,
                record.created_by.as_str(),
                record.audit_correlation_id.to_string(),
            ],
        )
        .map_err(|error| map_write_error(&error))?;
    Ok(())
}

/// Encode the canonical scope set as a JSON array in declaration order.
fn encode_scopes(scopes: ScopeSet) -> String {
    let names: Vec<&str> = Scope::ALL
        .iter()
        .copied()
        .filter(|scope| scopes.contains(*scope))
        .map(Scope::as_str)
        .collect();
    serde_json::to_string(&names).expect("a vector of scope names always serializes")
}

fn decode_scopes(encoded: &str) -> Result<ScopeSet, TokenAuthorityError> {
    let names: Vec<String> = serde_json::from_str(encoded).map_err(|error| {
        malformed(format!(
            "stored scope list is not a JSON name array: {error}"
        ))
    })?;
    ScopeSet::try_from_names(names.iter().map(String::as_str))
        .map_err(|_| malformed("stored scope list contains a name outside the eight-scope matrix"))
}

/// Encode the canonical source-grant set as a kind plus a JSON name array.
fn encode_source_grants(grants: &SourceGrantSet) -> (String, String) {
    match grants {
        SourceGrantSet::All => (GRANT_ALL.to_owned(), "[]".to_owned()),
        SourceGrantSet::None => (GRANT_NONE.to_owned(), "[]".to_owned()),
        SourceGrantSet::Explicit(sources) if sources.is_empty() => {
            (GRANT_NONE.to_owned(), "[]".to_owned())
        }
        SourceGrantSet::Explicit(sources) => {
            let names: Vec<&str> = sources.iter().map(SourceId::as_str).collect();
            (
                GRANT_EXPLICIT.to_owned(),
                serde_json::to_string(&names).expect("a vector of source names always serializes"),
            )
        }
    }
}

fn decode_source_grants(kind: &str, encoded: &str) -> Result<SourceGrantSet, TokenAuthorityError> {
    match kind {
        GRANT_NONE => Ok(SourceGrantSet::None),
        GRANT_ALL => Ok(SourceGrantSet::All),
        GRANT_EXPLICIT => {
            let names: Vec<String> = serde_json::from_str(encoded).map_err(|error| {
                malformed(format!(
                    "stored source-grant list is not a JSON name array: {error}"
                ))
            })?;
            let mut sources = Vec::with_capacity(names.len());
            for name in names {
                sources.push(
                    SourceId::new(name)
                        .map_err(|_| malformed("stored source grant is not a valid identity"))?,
                );
            }
            Ok(SourceGrantSet::explicit(sources))
        }
        other => Err(malformed(format!(
            "unknown stored source-grant kind {other:?}"
        ))),
    }
}

fn i64_from(value: u64) -> Result<i64, TokenAuthorityError> {
    i64::try_from(value)
        .map_err(|_| malformed("a stored instant or generation exceeds the representable range"))
}

fn malformed(reason: impl Into<String>) -> TokenAuthorityError {
    TokenAuthorityError::MalformedRecord {
        reason: reason.into(),
    }
}

fn unavailable(error: &rusqlite::Error) -> TokenAuthorityError {
    TokenAuthorityError::Unavailable {
        reason: format!("authority operation failed: {error}"),
    }
}

fn unreadable(error: &rusqlite::Error) -> TokenAuthorityError {
    TokenAuthorityError::Unreadable {
        reason: format!("authority content cannot be trusted: {error}"),
    }
}

fn map_write_error(error: &rusqlite::Error) -> TokenAuthorityError {
    if let rusqlite::Error::SqliteFailure(failure, _) = &error {
        if failure.code == rusqlite::ErrorCode::ConstraintViolation {
            return TokenAuthorityError::Conflict;
        }
        if failure.code == rusqlite::ErrorCode::DatabaseBusy
            || failure.code == rusqlite::ErrorCode::DatabaseLocked
        {
            return TokenAuthorityError::Unavailable {
                reason: "the authority file stayed locked by another writer for the whole timeout"
                    .to_owned(),
            };
        }
    }
    unavailable(error)
}

/// One stored row before it is validated into a [`StoredTokenRecord`].
struct RawRecord {
    token_id: String,
    digest: String,
    principal_id: String,
    client_id: String,
    label: Option<String>,
    scopes: String,
    grant_kind: String,
    grant_sources: String,
    issued_at_unix: i64,
    expires_at_unix: i64,
    revoked_at_unix: Option<i64>,
    status: String,
    authority_generation: i64,
    created_by: String,
    audit_correlation_id: String,
}

impl RawRecord {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            token_id: row.get(0)?,
            digest: row.get(1)?,
            principal_id: row.get(2)?,
            client_id: row.get(3)?,
            label: row.get(4)?,
            scopes: row.get(5)?,
            grant_kind: row.get(6)?,
            grant_sources: row.get(7)?,
            issued_at_unix: row.get(8)?,
            expires_at_unix: row.get(9)?,
            revoked_at_unix: row.get(10)?,
            status: row.get(11)?,
            authority_generation: row.get(12)?,
            created_by: row.get(13)?,
            audit_correlation_id: row.get(14)?,
        })
    }

    fn into_record(self) -> Result<StoredTokenRecord, TokenAuthorityError> {
        let state = match self.status.as_str() {
            "active" => TokenState::Active,
            "revoked" => TokenState::Revoked,
            other => return Err(malformed(format!("unknown stored token status {other:?}"))),
        };
        Ok(StoredTokenRecord {
            token_id: TokenId::new(self.token_id)
                .map_err(|_| malformed("stored token id is not a valid identity"))?,
            digest: TokenDigest::from_hex(&self.digest)
                .ok_or_else(|| malformed("stored token digest is not 64 hex digits"))?,
            principal_id: PrincipalId::new(self.principal_id)
                .map_err(|_| malformed("stored principal id is not a valid identity"))?,
            client_id: ClientId::new(self.client_id)
                .map_err(|_| malformed("stored client id is not a valid identity"))?,
            label: self.label,
            scopes: decode_scopes(&self.scopes)?,
            source_grants: decode_source_grants(&self.grant_kind, &self.grant_sources)?,
            issued_at_unix: u64_from(self.issued_at_unix)?,
            expires_at_unix: u64_from(self.expires_at_unix)?,
            revoked_at_unix: self.revoked_at_unix.map(u64_from).transpose()?,
            state,
            authority_generation: AuthorityGeneration::new(u64_from(self.authority_generation)?),
            created_by: PrincipalId::new(self.created_by)
                .map_err(|_| malformed("stored creator id is not a valid identity"))?,
            audit_correlation_id: Uuid::parse_str(&self.audit_correlation_id)
                .map_err(|_| malformed("stored audit correlation id is not a uuid"))?,
        })
    }
}

fn u64_from(value: i64) -> Result<u64, TokenAuthorityError> {
    u64::try_from(value).map_err(|_| malformed("a stored instant or generation is negative"))
}

#[cfg(test)]
mod fixture {
    use super::*;
    use iris_core::{MAX_TOKEN_LIFETIME_DAYS, SECONDS_PER_DAY, parse_bearer_header};
    use std::path::PathBuf;

    pub fn subject(principal: &str, client: &str) -> TokenSubject {
        TokenSubject::new(
            PrincipalId::new(principal).expect("valid principal"),
            ClientId::new(client).expect("valid client"),
        )
    }

    pub fn grants(scopes: &[Scope], sources: &[&str]) -> TokenGrants {
        TokenGrants::new(
            ScopeSet::from_scopes(scopes.iter().copied()),
            SourceGrantSet::explicit(
                sources
                    .iter()
                    .map(|source| SourceId::new(*source).expect("valid source")),
            ),
        )
    }

    pub fn mint_request(token_id: &str, secret: &str, issued_at_unix: u64) -> MintTokenRequest {
        MintTokenRequest {
            token_id: TokenId::new(token_id).expect("valid token id"),
            presented_secret: secret.to_owned(),
            subject: subject("P-A", "C-A"),
            label: Some(format!("fixture {token_id}")),
            grants: grants(&[Scope::MessagesRead], &["S-A"]),
            issued_at_unix,
            expires_at_unix: Some(issued_at_unix + MAX_TOKEN_LIFETIME_DAYS * SECONDS_PER_DAY),
            created_by: PrincipalId::new("OPS").expect("valid issuer"),
            audit_correlation_id: Uuid::nil(),
        }
    }

    pub fn store_path(directory: &tempfile::TempDir) -> PathBuf {
        directory.path().join("token-authority.sqlite3")
    }

    pub fn credential(secret: &str) -> BearerCredential {
        parse_bearer_header([format!("Bearer {secret}").as_str()]).expect("valid bearer header")
    }
}

#[cfg(test)]
#[test]
fn sta_20_restart_shared() {
    use fixture::{credential, mint_request, store_path};

    let directory = tempfile::tempdir().expect("temp dir");
    let path = store_path(&directory);
    let secret = "synthetic-store-secret";
    let issued_at_unix = 1_700_000_000u64;

    {
        let authority =
            SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("open");
        let record = authority
            .mint(mint_request("TA-1", secret, issued_at_unix))
            .expect("mint");
        assert_eq!(record.state, TokenState::Active);
        assert_eq!(
            record.authority_generation,
            AuthorityGeneration::new(1),
            "the first write commits generation 1"
        );
    }

    // Restart: the record, its grants and its authority survive the process.
    let authority = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("reopen");
    let token_id = TokenId::new("TA-1").expect("id");
    let stored = authority
        .find(&token_id)
        .expect("read")
        .expect("a minted key survives reopening");
    assert_eq!(stored.principal_id.as_str(), "P-A");
    assert_eq!(stored.client_id.as_str(), "C-A");
    assert_eq!(stored.scopes, ScopeSet::from_scopes([Scope::MessagesRead]));
    assert_eq!(
        stored.source_grants,
        SourceGrantSet::explicit([SourceId::new("S-A").expect("source")])
    );
    assert_eq!(stored.label.as_deref(), Some("fixture TA-1"));
    assert_eq!(stored.created_by.as_str(), "OPS");
    assert!(
        stored
            .authority_generation
            .meets_floor(AuthorityGeneration::new(1))
    );

    let credential = credential(secret);
    let context = authority
        .admit(
            &credential,
            issued_at_unix + 60,
            ClockSkew::ZERO,
            AuthorityGeneration::new(1),
        )
        .expect("the minted key admits after a restart");
    assert_eq!(context.principal_id().as_str(), "P-A");
    assert_eq!(context.token_id().as_str(), "TA-1");

    // A genuine second OS process, sharing the same file, revokes the token.
    let helper = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .env("IRIS_STA20_AUTHORITY", &path)
        .env("IRIS_STA20_TOKEN_ID", "TA-1")
        .args([
            "--ignored",
            "--exact",
            "--nocapture",
            "scoped_token_authority::sta_20_second_process_helper",
        ])
        .output()
        .expect("spawn the second process");
    assert!(
        helper.status.success(),
        "the second process failed: {}",
        String::from_utf8_lossy(&helper.stderr)
    );
    let stdout = String::from_utf8_lossy(&helper.stdout);
    assert!(
        stdout.contains("STA20_HELPER_REVOKED"),
        "the second process did not report its revoke: {stdout}"
    );

    // This process observes the revoke the other process committed.
    let revoked = authority
        .find(&token_id)
        .expect("read")
        .expect("a revoked record is retained, not deleted");
    assert_eq!(revoked.state, TokenState::Revoked);
    assert_eq!(revoked.revoked_at_unix, Some(1_700_000_900));
    assert!(revoked.authority_generation.get() > stored.authority_generation.get());

    let rejection = authority
        .admit(
            &credential,
            issued_at_unix + 120,
            ClockSkew::ZERO,
            AuthorityGeneration::new(1),
        )
        .expect_err("a revoked token must be refused");
    assert_eq!(
        rejection,
        iris_core::AuthorityAdmissionError::Rejected(iris_core::TokenRejection::Revoked)
    );
}

#[cfg(test)]
#[test]
#[ignore = "spawned as a real second process by sta_20_restart_shared"]
fn sta_20_second_process_helper() {
    let path = std::env::var("IRIS_STA20_AUTHORITY")
        .expect("this helper is only meaningful when spawned by sta_20_restart_shared");
    let token_id = std::env::var("IRIS_STA20_TOKEN_ID").expect("token id");
    let authority = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0))
        .expect("open the shared authority");
    let record = authority
        .revoke_token(&TokenId::new(token_id).expect("valid id"), 1_700_000_900)
        .expect("revoke in the second process");
    assert_eq!(record.state, TokenState::Revoked);
    println!(
        "STA20_HELPER_REVOKED generation={}",
        record.authority_generation.get()
    );
}

#[cfg(test)]
#[test]
fn sta_21_unreadable_store_fails_closed() {
    use fixture::{mint_request, store_path};

    let directory = tempfile::tempdir().expect("temp dir");

    let garbage = directory.path().join("garbage.sqlite3");
    fs::write(&garbage, b"this file is not a sqlite authority").expect("write garbage");
    let error = SqliteTokenAuthority::open(&garbage, AuthorityGeneration::new(0))
        .expect_err("a non-store must never open");
    assert!(
        error.is_authority_failure(),
        "a garbage file must be an authority failure, got {error:?}"
    );

    let truncated = store_path(&directory);
    {
        let authority =
            SqliteTokenAuthority::open(&truncated, AuthorityGeneration::new(0)).expect("open");
        authority
            .mint(mint_request("TA-1", "sta21-secret", 1_700_000_000))
            .expect("mint");
    }
    let bytes = fs::read(&truncated).expect("read the authority file");
    fs::write(&truncated, &bytes[..bytes.len() / 2]).expect("truncate the authority file");
    let error = SqliteTokenAuthority::open(&truncated, AuthorityGeneration::new(0))
        .expect_err("a truncated store must never open");
    assert!(
        error.is_authority_failure(),
        "a truncated file must be an authority failure, got {error:?}"
    );

    let error = SqliteTokenAuthority::open(directory.path(), AuthorityGeneration::new(0))
        .expect_err("a directory is not an authority file");
    assert!(
        error.is_authority_failure(),
        "a directory path must be an authority failure, got {error:?}"
    );
}

#[cfg(test)]
#[test]
fn sta_22_restore_generation() {
    use fixture::{mint_request, store_path};

    let directory = tempfile::tempdir().expect("temp dir");
    let path = store_path(&directory);
    let snapshot = directory.path().join("token-authority.snapshot");
    let token_id = TokenId::new("TA-1").expect("id");

    // Generation 1: one active token. This file is what an operator would restore.
    {
        let authority =
            SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("open");
        authority
            .mint(mint_request(
                "TA-1",
                "restore-fixture-secret",
                1_700_000_000,
            ))
            .expect("mint");
        assert_eq!(
            authority.authority_generation().expect("generation"),
            AuthorityGeneration::new(1)
        );
    }
    fs::copy(&path, &snapshot).expect("snapshot the authority file");

    // Generation 2: the token is revoked, durably.
    {
        let authority =
            SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("reopen");
        let revoked = authority
            .revoke_token(&token_id, 1_700_000_500)
            .expect("revoke");
        assert_eq!(revoked.state, TokenState::Revoked);
        assert_eq!(
            authority.authority_generation().expect("generation"),
            AuthorityGeneration::new(2)
        );
    }

    // Restore the older copy, which still says "active" at generation 1.
    fs::copy(&snapshot, &path).expect("restore the older copy");

    let refused = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(2))
        .expect_err("a store below the generation floor must not open");
    assert_eq!(
        refused,
        TokenAuthorityError::StaleGeneration {
            store_generation: AuthorityGeneration::new(1),
            floor: AuthorityGeneration::new(2),
        }
    );
    assert!(refused.is_authority_failure());

    // Control: the same bytes at the older floor do open and do carry the
    // pre-revocation state, so the refusal above is the generation floor and not
    // a broken file.
    let control = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(1))
        .expect("the older copy is a valid store");
    let resurrectable = control
        .find(&token_id)
        .expect("read")
        .expect("the snapshot really does contain the token");
    assert_eq!(
        resurrectable.state,
        TokenState::Active,
        "the restored bytes really do carry the pre-revocation state"
    );
}

#[cfg(test)]
#[test]
fn concurrent_writers_never_fork_the_generation() {
    use fixture::{mint_request, store_path};

    const WRITES_PER_WRITER: u64 = 10;

    let directory = tempfile::tempdir().expect("temp dir");
    let path = store_path(&directory);
    let authority = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("open");
    let generations = Mutex::new(Vec::new());

    std::thread::scope(|scope| {
        for writer in 0..2u64 {
            let path = path.clone();
            let generations = &generations;
            scope.spawn(move || {
                let authority = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0))
                    .expect("open a second writer");
                for index in 0..WRITES_PER_WRITER {
                    let record = authority
                        .mint(mint_request(
                            &format!("TA-{writer}-{index}"),
                            &format!("secret-{writer}-{index}"),
                            1_700_000_000,
                        ))
                        .expect("concurrent mint");
                    generations
                        .lock()
                        .expect("generation log")
                        .push(record.authority_generation.get());
                }
            });
        }
    });

    let mut observed = generations.lock().expect("generation log").clone();
    observed.sort_unstable();
    observed.dedup();
    assert_eq!(
        observed.len() as u64,
        2 * WRITES_PER_WRITER,
        "every write committed at its own generation, so no update was lost and no generation was forked"
    );
    assert_eq!(observed.first().copied(), Some(1));
    assert_eq!(observed.last().copied(), Some(2 * WRITES_PER_WRITER));
    assert_eq!(
        authority.authority_generation().expect("generation"),
        AuthorityGeneration::new(2 * WRITES_PER_WRITER)
    );

    for writer in 0..2u64 {
        for index in 0..WRITES_PER_WRITER {
            let token_id = TokenId::new(format!("TA-{writer}-{index}")).expect("id");
            assert!(
                authority.find(&token_id).expect("read").is_some(),
                "no concurrent mint was lost"
            );
        }
    }
}

#[cfg(test)]
#[test]
fn raw_file_never_contains_the_secret() {
    use fixture::{mint_request, store_path};

    let directory = tempfile::tempdir().expect("temp dir");
    let path = store_path(&directory);
    let secret = "store-secret-fixture";

    let authority = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("open");
    authority
        .mint(mint_request("TA-1", secret, 1_700_000_000))
        .expect("mint");

    let bytes = fs::read(&path).expect("read the raw authority file");
    let haystack = String::from_utf8_lossy(&bytes).into_owned();
    assert!(
        !haystack.contains(secret),
        "the authority file must never contain the presented secret"
    );
    assert!(
        !haystack.contains("Bearer"),
        "the authority file must not record a scheme or header"
    );
    assert!(
        haystack.contains(&TokenDigest::of_secret(secret).to_hex()),
        "the digest is the only stored form of the secret"
    );
}

#[cfg(test)]
#[test]
fn grant_change_is_durable_and_refused_after_revocation() {
    use fixture::{credential, grants, mint_request, store_path};

    let directory = tempfile::tempdir().expect("temp dir");
    let path = store_path(&directory);
    let token_id = TokenId::new("TA-1").expect("id");

    let authority = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("open");
    let minted = authority
        .mint(mint_request("TA-1", "grant-secret", 1_700_000_000))
        .expect("mint");

    let widened = grants(&[Scope::MessagesRead, Scope::MessagesSend], &["S-A", "S-B"]);
    let updated = authority
        .update_grants(&token_id, widened.clone())
        .expect("grant change");
    assert!(updated.scopes.contains(Scope::MessagesSend));
    assert!(updated.authority_generation.get() > minted.authority_generation.get());

    // Another open of the same file sees the new grant state.
    let observer = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("reopen");
    let read_back = observer
        .find(&token_id)
        .expect("read")
        .expect("record is present");
    assert_eq!(read_back.scopes, widened.scopes);
    assert_eq!(read_back.source_grants, widened.source_grants);
    let context = observer
        .admit(
            &credential("grant-secret"),
            1_700_000_060,
            ClockSkew::ZERO,
            AuthorityGeneration::new(1),
        )
        .expect("the widened scope admits");
    assert!(context.authorize(Scope::MessagesSend).is_ok());
    drop(observer);

    authority
        .revoke_token(&token_id, 1_700_000_500)
        .expect("revoke");
    let before = authority.authority_generation().expect("generation");
    let refused = authority
        .update_grants(&token_id, grants(&[Scope::Admin], &[]))
        .expect_err("a revoked record cannot gain grants");
    assert_eq!(
        refused,
        TokenAuthorityError::RevokedToken {
            token_id: token_id.clone()
        }
    );
    assert_eq!(
        authority.authority_generation().expect("generation"),
        before,
        "a refused write must not advance the authority generation"
    );
    let still_revoked = authority.find(&token_id).expect("read").expect("record");
    assert_eq!(still_revoked.state, TokenState::Revoked);
    assert!(!still_revoked.scopes.contains(Scope::Admin));
}

#[cfg(test)]
#[test]
fn revoke_principal_retains_revoked_and_expired_records() {
    use fixture::{grants, mint_request, store_path};

    let directory = tempfile::tempdir().expect("temp dir");
    let path = store_path(&directory);
    let authority = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("open");

    let first = authority
        .mint(mint_request("TA-1", "principal-secret-1", 1_700_000_000))
        .expect("mint");
    let mut second_request = mint_request("TA-2", "principal-secret-2", 1_700_000_000);
    second_request.grants = grants(&[Scope::EventsRead], &["S-B"]);
    authority.mint(second_request).expect("mint second");
    let mut other_principal = mint_request("TB-1", "other-secret", 1_700_000_000);
    other_principal.subject = fixture::subject("P-B", "C-B");
    authority
        .mint(other_principal)
        .expect("mint other principal");

    // An already expired record: minted with a one-day lifetime at a past instant.
    let mut expired_request = mint_request("TA-3", "expired-secret", 1_600_000_000);
    expired_request.expires_at_unix = Some(1_600_000_000 + iris_core::SECONDS_PER_DAY);
    authority.mint(expired_request).expect("mint expired");

    let revocation = authority
        .revoke_principal(&first.principal_id, 1_700_000_900)
        .expect("revoke every key of the principal");
    assert_eq!(
        revocation
            .revoked
            .iter()
            .map(TokenId::as_str)
            .collect::<Vec<_>>(),
        vec!["TA-1", "TA-2", "TA-3"]
    );
    assert_eq!(revocation.authority_generation, AuthorityGeneration::new(5));

    for token_id in ["TA-1", "TA-2", "TA-3"] {
        let record = authority
            .find(&TokenId::new(token_id).expect("id"))
            .expect("read")
            .expect("a revoked record is retained, not deleted");
        assert_eq!(record.state, TokenState::Revoked);
    }
    let expired = authority
        .find(&TokenId::new("TA-3").expect("id"))
        .expect("read")
        .expect("record");
    assert!(expired.is_expired(1_700_000_900));

    let unaffected = authority
        .find(&TokenId::new("TB-1").expect("id"))
        .expect("read")
        .expect("the other principal's record");
    assert_eq!(unaffected.state, TokenState::Active);

    // A second revoke of the same principal writes nothing.
    let before = authority.authority_generation().expect("generation");
    let repeat = authority
        .revoke_principal(&first.principal_id, 1_700_001_000)
        .expect("repeat revoke");
    assert_eq!(repeat.revoked.len(), 0, "a repeated revoke writes nothing");
    assert_eq!(
        authority.authority_generation().expect("generation"),
        before
    );
}

#[cfg(test)]
#[test]
fn duplicate_secret_is_refused_by_the_unique_digest_index() {
    use fixture::{mint_request, store_path};

    let directory = tempfile::tempdir().expect("temp dir");
    let path = store_path(&directory);
    let authority = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("open");

    authority
        .mint(mint_request("TA-1", "shared-secret", 1_700_000_000))
        .expect("mint");
    let before = authority.authority_generation().expect("generation");
    let refused = authority
        .mint(mint_request("TA-2", "shared-secret", 1_700_000_000))
        .expect_err("a second record with the same digest is refused");
    assert_eq!(refused, TokenAuthorityError::DuplicateDigest);
    assert_eq!(
        authority.authority_generation().expect("generation"),
        before,
        "a refused mint must not advance the authority generation"
    );
    let refused_id = authority
        .mint(mint_request("TA-1", "different-secret", 1_700_000_000))
        .expect_err("a duplicate token id is refused");
    assert_eq!(
        refused_id,
        TokenAuthorityError::DuplicateToken {
            token_id: TokenId::new("TA-1").expect("id")
        }
    );
}

#[cfg(test)]
#[test]
fn unknown_schema_version_is_refused() {
    use fixture::{mint_request, store_path};

    let directory = tempfile::tempdir().expect("temp dir");
    let path = store_path(&directory);
    {
        let authority =
            SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("open");
        authority
            .mint(mint_request("TA-1", "version-secret", 1_700_000_000))
            .expect("mint");
    }

    let connection = Connection::open(&path).expect("raw open");
    connection
        .execute(
            "UPDATE authority_meta SET value = ?1 WHERE key = ?2",
            params!["scoped-token-authority/v9", SCHEMA_VERSION_KEY],
        )
        .expect("write an unknown schema version");
    drop(connection);

    let error = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0))
        .expect_err("an unknown schema version must be refused");
    assert_eq!(
        error,
        TokenAuthorityError::UnsupportedSchemaVersion {
            found: "scoped-token-authority/v9".to_owned(),
            required: TOKEN_AUTHORITY_SCHEMA_VERSION,
        }
    );
}

#[cfg(test)]
#[test]
fn authority_file_is_owner_only() {
    use fixture::store_path;

    let directory = tempfile::tempdir().expect("temp dir");
    let path = store_path(&directory);
    fs::write(&path, b"").expect("pre-create a world-readable file");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("loosen the mode");

    let authority = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("open");
    assert_eq!(authority.generation_floor(), AuthorityGeneration::new(0));
    assert_eq!(authority.path(), path.as_path());

    let mode = fs::metadata(&path).expect("metadata").permissions().mode() & 0o777;
    assert_eq!(
        mode, 0o600,
        "the authority file must be owner-only after open"
    );
}

#[cfg(test)]
#[test]
fn list_records_returns_every_record_in_issue_order_and_never_a_secret() {
    use fixture::{mint_request, store_path};

    let directory = tempfile::tempdir().expect("temp dir");
    let path = store_path(&directory);
    let authority = SqliteTokenAuthority::open(&path, AuthorityGeneration::new(0)).expect("open");
    assert!(
        authority.list_records().expect("empty listing").is_empty(),
        "a fresh authority lists no records"
    );

    // Mint out of timestamp order so the listing has to sort, not just follow
    // insertion order.
    let newer = authority
        .mint(mint_request(
            "TB-2",
            "synthetic-list-secret-two",
            1_700_003_600,
        ))
        .expect("mint newer");
    let older = authority
        .mint(mint_request(
            "TB-1",
            "synthetic-list-secret-one",
            1_700_000_000,
        ))
        .expect("mint older");
    authority
        .revoke_token(&newer.token_id, 1_700_010_000)
        .expect("revoke the newer record");

    let listed = authority.list_records().expect("listing");
    let ids: Vec<&str> = listed
        .iter()
        .map(|record| record.token_id.as_str())
        .collect();
    assert_eq!(ids, vec!["TB-1", "TB-2"], "oldest issue instant first");
    assert_eq!(listed[0], older, "a listed record is the stored record");
    assert!(
        listed[1].is_revoked(),
        "the listing carries lifecycle state, so a revoke is visible to a reader"
    );

    // The listing must be content-free: no secret material, and the durable file
    // keeps the digest the listing is built from rather than the secret.
    let rendered = format!("{listed:?}");
    assert!(!rendered.contains("synthetic-list-secret"));
    let raw = fs::read(&path).expect("read the authority file");
    let raw = String::from_utf8_lossy(&raw);
    assert!(!raw.contains("synthetic-list-secret"));
    assert!(
        raw.contains(&older.digest.to_hex()),
        "the store persists the digest, which is the only form the secret takes"
    );
}
