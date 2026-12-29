# Design: Scoped Service-Token Authentication Contract

## Status and frozen-artifact rule

Status: PROPOSED specification gate for COD-493. This document is part of
the four-artifact `add-scoped-token-authentication` change and authorizes
no runtime authentication, credential action, migration, generated-surface
change, release, deployment or consumer repin. It does not modify or widen
the frozen `add-http-oauth` (COD-462) proposal, the frozen
`add-forward-poll-cursors` (COD-463) contract, the frozen
`add-ingested-inbox` contract, or any approved proposal.

Every concrete name, key, path, scope string, error code, schema field and
lifetime below is a PROPOSED placeholder unless explicitly marked
reserved. The existing deployment-wide static bearer and per-source ingest
secret remain the current behavior until a separately authorized runtime
ticket implements and validates a successor.

## Verified baseline

Read at the promotion gate's baseline `b5dac2e645d58bfee1463b64d4a6dd1e3cd30749`
and re-checked at this worktree's `HEAD` `3f3cc073a058d08b0c83e72d73b891fee7c423d8`
(the IRIS-95 merge, which changed `api/operations.yaml`,
`crates/iris-server/src/routes.rs` and generated/provider surfaces but not
the authorization logic):

- `crates/iris-server/src/app.rs:15-36` defines `AppState` with
  `ingest: Option<Arc<dyn IngestStore>>`, `ingest_sources: BTreeSet<String>`,
  `ingest_secrets: BTreeMap<String, Arc<str>>` and one optional
  `api_token: Option<Arc<str>>`. There is no principal, client, scope,
  grant or revocation model.
- `crates/iris-server/src/routes.rs` applies `ingest_auth` to the
  generated router, then `api_auth` to the whole router. `api_auth` (HEAD
  lines 100-125) exempts `/health` and the no-token case, then compares
  one static bearer in constant time. `ingest_auth` (HEAD lines 136-177)
  short-circuits every non-`/ingest` path, reads the bounded body, checks
  that the named source is configured, and compares the same
  `Authorization` header to the per-source secret.
- The generated operation set in `api/operations.yaml` is
  `list_messages` (`GET /messages/{thread_id}`), `list_threads`
  (`GET /threads`), `list_contacts` (`GET /contacts`), `send_message`
  (`POST /messages/{thread_id}`), `audit_query` (`GET /audit`),
  `ingest_batch` (`POST /ingest`) and `subscribe_events`
  (`GET /v1/events`). `GET /health`, `GET /status`, `GET /providers` and
  `GET /v1/attachments/{id}/content` are mounted manually.
- `.creed/config/workflow.md:3-15,19-29` requires provider-library
  boundaries, noun-named operations, small dependency-ordered changes and
  frozen approved proposals. `.creed/config/development.md:5-10` requires
  zero-I/O core contracts, typed contracts, real behavioral acceptance and
  deterministic ordering.
- `openspec/changes/add-http-oauth/` (COD-462) and
  `openspec/changes/add-forward-poll-cursors/` (COD-463) exist at the
  baseline. `openspec/changes/add-scoped-token-authentication/` is absent,
  so this change pre-empts no reviewed artifact.

The IRIS-95 merge is a benign base shift for this specification: the auth
functions and `AppState` fields cited above are byte-identical between the
gate baseline and this worktree HEAD; only line numbers shifted.

## Actors and authority classes

### Actors

| Actor | Responsibility | Must not become |
| --- | --- | --- |
| Iris service/resource server | Authenticates requests, constructs trusted context, enforces scopes and resource/source grants before handler effects. | An identity provider, tenant system or policy authority it is not configured to be. |
| Credential issuer/administrator | Mints, lists and revokes service tokens for a named principal and consumer, within an allowlisted scope/grant set. | A general end-user account administrator or a consumer-facing signup surface. |
| Independent consumer | A CLI process, MCP host, automation agent or future first-party client that presents one token for its own principal and client identity. | Another principal, a source, or an implicit human user. |
| Ingest source | A registered source/installation that submits normalized batches under a source grant. | A privileged bypass around the common authorization gate. |
| Operator/owner (Shiv) | Chooses reserved authority policy, approves migration and rollout; owns the deployment host and credential custody. | A runtime component or a token claim. |

### Identity classes

The contract keeps these identities distinct and never derives one from
another:

1. **Token identity** — an opaque `token_id` bound to one credential
   instance, its digest record and revocation state. A token is not a
   principal and not a human.
2. **Principal identity** — a stable deployment service identity
   (`principal_id`) to which grants are issued. It is not a provider user,
   contact, OS account, channel identity, display name or caller-supplied
   header.
3. **Client/consumer identity** — the registered consumer (`client_id`)
   that obtained the token. One principal may have several consumers.
4. **Grants** — the canonical set of operation scopes and source/resource
   grants attached to the token or principal.
5. **Source registration** — whether a named ingest source is configured
   and permitted to submit. Registration is not authorization by itself.
6. **Resource ownership** — which source/installation or provider instance
   owns a thread, contact, message or attachment. Ownership is resolved
   from Iris-managed state and grants, not from request body text.

### Assets

- Service tokens and their stored digests; per-source ingest secrets;
  any future signing or introspection credentials.
- Provider and source configuration, including instance identities and
  secret references (never their values in diagnostics).
- Message bodies, thread/contact metadata, attachment bytes and audit
  entries admitted through protected routes.
- The authorization decision itself: scopes, source/resource grants,
  revocation state and authority generation.
- Token lifecycle records needed for audit and non-repudiation.

### Trust boundaries

1. **Consumer to Iris HTTP** — untrusted network boundary. Every request
   crosses it with one credential form and is authenticated before any
   handler, provider or store effect.
2. **Iris authorization layer to domain handlers** — in-process, typed
   boundary. Only the authorization layer constructs the private trusted
   context; handlers consume it and never re-authenticate or trust a
   caller-supplied principal.
3. **Iris to durable authority** — the token-authority store is the source
   of truth for token state; reads and writes are transactional and fail
   closed.
4. **Iris to providers/messaging upstreams** — outside the authorization
   boundary. Denials occur before any upstream I/O; authorization never
   depends on a provider's response.
5. **Operator host to admin interface** — local administrative boundary
   for mint/revoke. It is not exposed to consumers by default.

### Supported topology and assumptions

- One Iris deployment serves one owner/operator and several trusted local
  processes (HTTP server, compiled CLI, MCP stdio host, background jobs).
- The deployment host and its operator account are trusted; local process
  execution is an explicit local-authority mode, not a remote principal.
- Consumers may run on other hosts and present tokens over HTTP.
- One durable authority store is shared by all Iris processes that accept
  the same token set.
- HTTPS is required for any non-loopback remote consumption; loopback may
  be plaintext only under the existing deployment assumption.
- Clocks are reasonably synchronized; a bounded skew allowance is a
  reserved implementation detail.

### Explicitly unsupported cases and evidence gaps

- Per-end-user accounts, tenant isolation, delegated administration,
  social login, OIDC identity and human authentication are unsupported and
  require a separate approved change.
- Token exchange between deployments, cross-deployment federation,
  multi-region authority replication and active-active authority writes are
  unsupported by this proposal.
- A public consumer self-service mint/revoke portal is unsupported.
- Remote MCP-over-HTTP is not implemented by Iris today; its row in the
  authorization matrix is a future-compatible contract, not evidence that
  the transport exists.
- Whether the selected durable backend can provide the required atomic
  compare-and-swap and monotonic generation without a separate metadata
  store is an evidence gap for the implementation gate. It must be proven,
  not assumed.
- No runtime test, credential probe or production read was executed for
  this artifact. The matrix below is planned future evidence.

## Token representation and authority storage

### Feasible representations

| Representation | Strengths | Limits | Disposition |
| --- | --- | --- | --- |
| Opaque random token with a durable authority record | High entropy; store only a digest; per-token revocation is exact; scopes and grants are authoritative server-side; no client-visible claims to forge. | Requires an authority read per request or a bounded cache; authority availability matters. | Recommended baseline (PROPOSED). |
| Signed JWT access token validated statelessly (RFC 9068 profile) | No per-request authority lookup; interoperates with the COD-462 OAuth verifier if that path is selected. | Key custody/rotation, clock skew, audience/issuer rules, revocation denylist or short lifetime; a stolen token remains valid until expiry without state. | Feasible only if COD-462 selects JWT; revocation then needs an authority denylist or epoch. Reserved R3. |
| Sender-constrained token (mTLS or DPoP) | Stolen bearer alone is insufficient; stronger for public clients. | Client key lifecycle, proof validation and bootstrap complexity; not supported by all consumers. | Optional future layer; not baseline. |
| Static shared bearer (`IRIS_API_TOKEN`) | Simple; current compatibility path. | Cannot scope or revoke per consumer; one compromise affects every caller. | Compatibility only, never the target model. |
| Per-source ingest secret | Binds one source; current ingest compatibility. | Authenticates a source, not a principal; cannot express read/send scopes. | Compatibility path inside the common gate; not a service-token substitute. |

### Recommendation

Adopt the opaque-token-with-durable-authority-record baseline for the
first implementation because it gives exact revocation, server-side
scopes/grants and no claim-forgery surface, while keeping the credential
itself free of policy. If COD-462's reviewed implementation selects JWT,
the same authority record can carry a `jti` denylist and generation; the
token representation then changes without changing the authorization
composition or trusted-context semantics. The final representation is
reserved to Shiv (R3) and must be fixed at the implementation gate.

### Authority storage comparison

| Design | Restart / independent process | Concurrency | Revocation | Dependencies | Disposition |
| --- | --- | --- | --- | --- | --- |
| Durable relational table in the configured Iris storage backend | Survives restart; shared by processes using the same backend. | Transactions and unique digest index. | Exact row update; monotonic epoch. | Existing storage deployment; migration review if schema changes. | Recommended if the backend supports atomic compare-and-swap (PROPOSED). |
| Dedicated local metadata store (for example SQLite file) | Survives restart; shared on one host. | File locking/transactions. | Exact row update. | A second durable store and backup/restore policy. | Feasible alternative; reserved R1. |
| In-memory authority | Does not survive restart; not shared. | Process-local only. | Lost on restart. | None. | Rejected for the target model. |
| External authorization server introspection | Survives if the external service does; shared. | Delegated. | Depends on the external service. | Network dependency; fail-closed and caching policy required. | Feasible only with a separately reviewed external-authority decision; reserved R1. |
| File-backed JSON with atomic rename | Survives restart on one host. | Awkward for concurrent writers; whole-file rewrite. | Possible but race-prone. | Filesystem locking discipline. | Not baseline; only a small single-process fallback if reviewed. |

The authority record must never store a raw token. At minimum it stores a
stable token identifier, a digest of the presented secret, principal and
client identities, canonical scopes, source grants, lifecycle timestamps,
revocation state, authority generation and an audit correlation id. Exact
column names and storage engine are implementation details for the
reviewed gate.

## Proposed token lifecycle

### Issuance

- Only the credential issuer/administrator may mint. A consumer may never
  mint its own token, extend its own scopes or grant itself a source.
- Mint input: `principal_id`, `client_id`, a label, the requested scope set
  and source/resource grants. The issuer validates that the request is a
  subset of what the administrator is allowed to issue; an unknown scope
  or source is rejected, never silently dropped.
- The raw token is returned exactly once to the issuer over the local
  administrative channel, never logged and never stored. The authority
  record stores only its digest.
- Every mint is an atomic authority write and increments the authority
  generation. A content-free audit record is written with token id,
  principal, client, scopes, source grants and issuer, never the secret.
- Default proposed token lifetime is 30 days; maximum 90 days. The exact
  lifetime and whether rotation/refresh exists are reserved (R4). Expired
  tokens are not silently renewed by validation.

### Validation and admission

Validation order, all before any handler effect or provider/store I/O:

1. Require exactly one `Authorization: Bearer` header. Reject missing,
   duplicate, malformed, non-Bearer or over-length values with a single
   401 shape that does not reveal which check failed.
2. Compute the token digest in constant time and look up the authority
   record. Do not parse scopes or principals from the token itself unless a
   reviewed JWT representation is selected.
3. Reject unknown, revoked, expired or not-yet-valid records. Reject a
   record whose authority generation is below the configured minimum
   generation.
4. Evaluate the requested operation's scope and source/resource grant.
5. Construct the private trusted context from the authoritative record.
6. Dispatch the handler. A denied request performs no write, no provider
   call, no attachment read and no partial side effect.
7. Record a content-free authorization outcome (allow/deny, operation,
   principal and token id, reason code); never record the credential,
   message body or attachment content.

The **admission point** is the successful completion of steps 1-5
immediately before dispatch. An operation admitted before a revocation is
allowed to finish; it is not retroactively aborted. No new operation may
be admitted after the revocation becomes visible under the bound in R5.
This distinction is part of the contract, not an implementation accident:
an already-accepted send cannot be un-sent, so failure semantics must be
defined honestly.

### Expiry

- Expired tokens are denied at step 3 with the same 401 `invalid_token`
  shape used for an unknown token.
- Expiry is evaluated against an authoritative clock with a bounded skew
  allowance. An implementation may not extend a token's effective lifetime
  because a cache is stale.
- Re-minting is the proposed renewal path; a refresh-token grant is not
  introduced by this contract and remains under COD-462 if OAuth is
  selected.

### Revocation and grant changes

- Revocation is an explicit authority write: set `revoked_at`, mark the
  record `revoked`, increment the authority generation, and optionally
  revoke a token family or all tokens of a principal as a single atomic
  operation. Revoking a token must not revoke unrelated consumers.
- Grant changes are atomic authority writes that replace the canonical
  scope/source sets and increment the generation. New operations see the
  new grants; admitted operations keep the context they were admitted
  with.
- Revocation is effective for new admissions within the configured bound
  (PROPOSED maximum 5 seconds when an in-process positive cache exists; the
  baseline recommendation is no positive cache, making the bound the next
  authority read).
- Revocation must be durable before the revoke command returns success. A
  failed authority write returns a structured error and must not claim
  success.
- Revocation of a principal's last token does not delete the principal,
  its audit history, its source registrations or its token records.

### Cache, invalidation and unavailable authority

- Baseline: no in-process positive token cache. Every admission reads the
  authority (single-flight reads allowed); this makes revocation exact at
  the next request.
- If an implementation adds a positive cache, the only permitted proposal
  is a maximum 5-second TTL keyed by token digest and authority generation,
  invalidated on generation change and never used past the token's
  `expires_at`. The cache is disabled by default until R5 approves it.
- If the authority is unavailable and no permitted cached decision exists,
  return 503 `authorization_authority_unavailable` with `Retry-After`.
  Never fall back to the static bearer, a previous process's memory, a
  configuration-only token, or an unsigned/default principal.
- If the authority generation is older than the configured floor (for
  example after restoring an old backup), return 503
  `authority_generation_stale`; do not serve tokens that may have been
  revoked after the snapshot.
- A negative result (unknown/revoked/expired) must not be cached as a
  positive; a re-minted token with a new digest is evaluated independently.

## Durable authority, restart and restore

### Proposed record shape (PROPOSED, names illustrative)

```json
{
  "token_id": "uuid",
  "token_digest": "sha256-hex",
  "principal_id": "stable-service-identity",
  "client_id": "registered-consumer-id",
  "label": "operator description, untrusted display text",
  "scopes": ["iris.messages.read", "iris.events.read"],
  "source_grants": ["email.ops-codefold"],
  "issued_at": "RFC3339",
  "expires_at": "RFC3339",
  "revoked_at": null,
  "status": "active",
  "authority_generation": 42,
  "created_by": "issuer-principal-id",
  "audit_correlation_id": "uuid"
}
```

`token_digest` is the only representation of the secret. `label` is
display-only and must never be used for authorization. `scopes` and
`source_grants` are canonical sorted sets so a grant change is byte-stable
and testable.

### Atomicity and concurrency

- Mint, grant change and revoke are serialized per token id; a
  compare-and-swap on `(token_id, authority_generation)` prevents lost
  updates.
- The generation is monotonically increasing for the authority as a whole
  and persisted with every write. Concurrent writers either succeed with a
  strictly newer generation or fail with a conflict; they never fork the
  state.
- A reader sees either the complete old record or the complete new record,
  never a partially updated scope/grant set.
- If the chosen backend cannot atomically provide these guarantees, the
  implementation must stop and request a reviewed storage decision; it may
  not emulate atomicity with a best-effort sequence.

### Restart and independent processes

- A token minted and acknowledged before a process restart remains valid
  after restart if it is unexpired and unrevoked.
- An independent process sharing the same configured authority sees
  committed tokens and revocations, not process-local state.
- Process restart does not regenerate, extend or invalidate tokens
  implicitly. The authority generation continues from durable state.
- Two processes must agree on the configured authority identity and
  generation floor; a mismatched configuration fails closed rather than
  serving a divergent token set.

### Restore and generation

- Restoring an older authority snapshot must not resurrect tokens revoked
  after that snapshot. The safe procedure is to restore a snapshot whose
  generation is at least the configured floor, or to re-apply revocations
  and bump the generation before serving.
- The server records an `authority_generation` and refuses to serve when
  the durable generation is older than the configured minimum. This is a
  fail-closed safety check, not a claim that backup restore is
  automatically safe.
- Audit records and revocation records are retained across restore; no
  cleanup may delete revocation evidence while a token could still be
  presented.

## Private trusted-context interface

### Proposed type and construction rule

The authorization layer constructs one private, typed context after a
successful decision. A proposed Rust shape (names illustrative):

```rust
pub(crate) struct AuthenticatedContext {
    pub auth_mode: AuthMode,                 // StaticBearer | ScopedToken
    pub principal_id: PrincipalId,           // stable deployment service identity
    pub client_id: ClientId,                 // registered consumer
    pub token_id: TokenId,                   // token instance, not the secret
    pub scopes: BTreeSet<Scope>,
    pub source_grants: BTreeSet<SourceId>,
    pub authority_generation: u64,
    pub authenticated_at: Timestamp,
}
```

Rules:

- Only the server authorization layer may construct `AuthenticatedContext`.
  Handlers receive it by value/reference and may not construct, deserialize
  or override it. No request body, header, query parameter or provider
  field may supply a principal, client, scope or grant.
- The token secret and source secret never enter the trusted context.
- The context is operation-agnostic; operation-specific scope checks happen
  before dispatch. A handler that needs a narrower resource owner check
  receives the grant set and must call the shared ownership resolver, not
  invent its own rule.
- If a local embedded CLI/MCP mode is used, it must carry an explicit
  `AuthMode::LocalProcess` provenance distinct from remote tokens; it must
  not fabricate a `ScopedToken` context or claim remote authentication.
- The type belongs in the zero-I/O core contract layer if a shared type is
  needed; it performs no network, filesystem, provider or logging I/O.

### Token-to-context seam with COD-463 (PROPOSED)

The reviewed `openspec/changes/add-forward-poll-cursors/design.md:7,21`
contract binds a forward-poll cursor's authenticated associated data to
the authenticated principal. This specification supplies a candidate seam
only:

- The principal value bound into a COD-463 cursor is
  `AuthenticatedContext.principal_id`, never a token id, client label,
  display name, OS user, provider contact id or caller-supplied string.
- One token may be re-minted for the same principal without changing the
  principal identity; a cursor binding must decide whether re-minted tokens
  with the same principal remain acceptable (COD-463's contract owns that
  detail, not this one).
- COD-463's final integrated design is not landed (Backlog / IRIS-89
  Todo). This seam is therefore PROPOSED and must be reconciled with the
  actual reviewed contract before any integrated design acceptance. It is
  not evidence that COD-463 is Done, implemented or accepted.
- Retained-history v2 cursor access binding (COD-492) likewise consumes a
  scope/identity admission from this contract but does not reuse this
  token as a cursor and does not authorize provider I/O.

## Authorization composition

### Single gate order

Every protected HTTP request passes through one composed authorization
decision:

1. Credential extraction and syntax check.
2. Token authority validation (or the explicitly configured static-bearer
   compatibility check in a mode that accepts it).
3. Principal, scope and grant resolution.
4. Operation scope check.
5. Source/resource ownership check, before any provider or store I/O.
6. Trusted-context construction and handler dispatch.

The existing split middleware order (`ingest_auth` inside the generated
router, then `api_auth` around the whole router) must become one
composition in the implementation. In particular, the implementation must
not leave a path where a malformed ingest body is parsed before the
credential is authenticated, and must not run `api_auth` after a body
read that a denial should have prevented. Authentication precedes the
bounded body read for ingest; the source grant check follows authentication
and applies to the parsed `source` value before any store write.

### Operation and scope matrix (PROPOSED)

| Surface | Operation | Proposed scope | Resource/source grant | Notes |
| --- | --- | --- | --- | --- |
| `GET /health` | liveness probe | none | none | Unauthenticated in every mode; must expose no message, credential, provider or configuration data beyond a static liveness result. |
| `GET /status` | status read | `iris.status.read` | none | Protected under scoped/dual modes; no secret disclosure. |
| `GET /providers` | provider discovery | `iris.status.read` | source grants | Only providers/sources within the principal's grants; no secret values or connection strings. |
| `GET /messages/{thread_id}` | `list_messages` | `iris.messages.read` | thread/source grant | Denial before provider I/O; no fallback to an unowned provider. |
| `GET /threads` | `list_threads` | `iris.messages.read` | source grants | Filtered to granted sources/provider instances. |
| `GET /contacts` | `list_contacts` | `iris.messages.read` | source grants | Same ownership boundary. |
| `POST /messages/{thread_id}` | `send_message` | `iris.messages.send` | thread/source grant plus attachment ownership | Denial before provider send or attachment read; explicit provider selection cannot widen grants. |
| `GET /audit` | `audit_query` | `iris.audit.read` | provider/source grants | Audit records filtered to granted providers; no content leak from wider history. |
| `GET /v1/attachments/{id}/content` | attachment content | `iris.attachments.read` | attachment ownership under a granted message/thread/source | Resolve ownership before reading bytes; a guessed id from another source is denied without existence leak where feasible. |
| `POST /ingest` | `ingest_batch` | `iris.ingest.write` | registered source grant | Per-source secret compatibility only in a mode that accepts it; no exemption, no second-header bypass, no global-token-only admission. |
| `GET /v1/events` | `subscribe_events` | `iris.events.read` | source grants for filters | Header credential only; stream admission before events; revocation termination per R5. |
| Generated CLI embedded/local | same operation, local execution | local-process authority; no remote bearer | local configuration/source ownership | Explicit `LocalProcess` provenance; not a remote token and not a fabricated remote success. |
| Generated CLI remote HTTP | same operation as HTTP | same scope as the HTTP row | same grant as the HTTP row | Token required; base URL/transport must be explicit; no silent fallback to local mode. |
| MCP stdio local host | same operation, local execution | local-process authority | local configuration/source ownership | Host process trust boundary; token never injected into prompts/tool descriptions/transcripts. |
| MCP HTTP remote (future, unsupported today) | same operation as HTTP | same scope as the HTTP row | same grant as the HTTP row | Must be declared once if implemented; unavailable today, never faked. |

`iris.admin` is reserved and no consumer operation grants it in v1. No
scope is inferred from an HTTP method, route, provider type, client label
or token `sub` alone.

### Resource and source grants

- A token carries a canonical `source_grants` set. A request that targets
  a thread, contact, message, attachment or provider instance first
  resolves the owning source from Iris-managed ownership state and checks
  membership. If ownership cannot be resolved, the request fails closed
  with a structured error before provider I/O; it does not try every
  provider to see which one answers.
- Explicit `provider` selection narrows, never widens, the grant set. A
  principal granted one source cannot use a provider argument to reach
  another.
- Nested references (attachments in sends, archived/expired objects,
  future nested resources) inherit the same ownership check at the
  boundary where the reference is resolved. A caller may not smuggle a
  reference to an unowned object through a body field.
- Audit and status surfaces expose only the caller's granted scope; global
  counts or provider names outside the grant set are not returned.

### Ingest composition (no carve-out)

The formerly proposed source-scoped `POST /ingest` authentication carve-out
is permanently declined and is not an implementation alternative. The
composed decision is:

1. Extract and authenticate the credential (scoped token or, only in a
   compatibility mode, the configured per-source secret).
2. Read the bounded body and parse the `source` value.
3. In scoped mode, require the token's `iris.ingest.write` scope and the
   exact `source` in `source_grants`; require the source to be registered.
4. In a compatibility mode, a per-source secret may admit only its own
   registered source and only under an explicit configuration; it never
   becomes a general bearer.
5. Only then pass the batch to the durable store. Any denial produces zero
   store writes and zero provider calls.

No interim second header, shared global credential, query-parameter
credential, endpoint exemption or "trusted localhost" bypass is part of
this contract. A scoped token without the source grant is denied even if
it has `iris.ingest.write`; a per-source secret is never accepted in
scoped-token-only mode.

### SSE

- The handshake requires a valid `Authorization` header and
  `iris.events.read`; a query-string or cookie credential is rejected.
- Filters (provider/thread) are checked against grants before the stream
  starts.
- Once admitted, the stream sends only records within its grant scope.
  Revocation checking during the stream is a bounded policy (R5); the
  proposed baseline rechecks at each outbound batch, at least every 30
  seconds, and on reconnect. A revoked stream terminates with a structured
  terminal event rather than continuing to deliver data.
- A current token is required on reconnect; an expired token cannot
  authenticate a new connection. The stream lifetime policy remains
  reserved R5 and must be reconciled with COD-462 R7; this contract does
  not silently choose it.
- The bounded process-local SSE broker remains a delivery optimization, not
  an authority or history store.

## Proposed wire and error shapes

These are PROPOSED shapes for review. The current server only emits
`{"error": "..."}` for auth failures; adding `error_description`,
`WWW-Authenticate` fields or structured reasons is a future generated/error
contract change to be declared once in `api/operations.yaml` and projected
through Hydra. No new public error schema is claimed as existing.

- 401 invalid or absent credential:

```http
HTTP/1.1 401 Unauthorized
WWW-Authenticate: Bearer realm="iris", error="invalid_token"
Content-Type: application/json

{"error": "invalid_token", "error_description": "valid service credential required"}
```

- 403 missing operation scope:

```http
HTTP/1.1 403 Forbidden
WWW-Authenticate: Bearer realm="iris", error="insufficient_scope", scope="<required>"
Content-Type: application/json

{"error": "insufficient_scope", "error_description": "required scope: <required>"}
```

- 403 resource/source grant denial (proposed; may be folded into
  `insufficient_scope` if review prefers one code): `resource_not_granted`
  with no existence detail beyond the requested operation.
- 503 authority unavailable: `authorization_authority_unavailable` with
  `Retry-After: 30`; no static fallback and no unverified cached token.
- 503 stale generation: `authority_generation_stale`; operator action is
  required before serving.
- 400 malformed admin request: `invalid_request`; never echoes a secret.
- Local admin CLI exit codes (PROPOSED): `0` success, `2` invalid input,
  `3` authority unavailable/conflict, `4` denied by operator policy. Exact
  codes are implementation details and must be documented with the CLI.

Issuance and revocation interfaces:

- Preferred: an operator-local CLI (`iris token mint`, `iris token
  revoke`, `iris token list`) executed by the OS account that owns the
  configured authority store. It reads no network listener and prints the
  raw token exactly once to stdout or a caller-provided file descriptor,
  never to logs.
- If a remote admin API is required, the PROPOSED operations are
  `mint_service_token` (`POST /v1/tokens`), `list_service_tokens`
  (`GET /v1/tokens`) and `revoke_service_token`
  (`DELETE /v1/tokens/{token_id}`), with the reserved `iris.admin` scope,
  disabled by default, loopback-only by default, declared once in
  `api/operations.yaml` and projected through Hydra as the noun-named
  operations above. They are not consumer-facing operations. Any generic
  admin projection capability must be separately negotiated with Hydra;
  this contract does not assume an unbuilt generator hook.
- The final interface choice is reserved R2. Neither option authorizes a
  credential action in this milestone.

## Compatibility and migration

- Proposed modes: `static_bearer` (today's behavior when `IRIS_API_TOKEN`
  is set), `scoped_tokens` (opaque/selected scoped tokens only), and
  `static_bearer_plus_scoped` (bounded transition). Each request is
  evaluated under exactly one declared mode; a failed scoped token never
  silently falls back to static, and static mode never accepts a scoped
  token as an exception.
- Default remains `static_bearer` and current behavior is unchanged until
  an operator config change. This specification makes no migration.
- Safe enablement proposal: inventory consumers; mint tokens for named
  principals/clients; enable dual mode; verify the synthetic matrix in an
  isolated environment; monitor denies; then switch to `scoped_tokens`
  only with a separate operator decision. Keep `IRIS_API_TOKEN` available
  for rollback until the operator retires it.
- Per-source secrets: keep the current per-source check as a compatibility
  form in `static_bearer`/dual modes; in `scoped_tokens` mode, require the
  `iris.ingest.write` scope plus the exact source grant. Retiring
  per-source secrets is a separate operator decision (R7), not implied by
  this contract.
- Consumer failure behavior: 401 on invalid/expired/revoked tokens with a
  secret-safe message; 403 on missing scope/grant; 503 on unavailable
  authority with bounded retry/backoff. A client must not retry a 401
  indefinitely or print the token; it re-mints through the operator
  process. CLI/MCP report the error and exit non-zero; no fabricated
  success.
- Rollback limits: reverting configuration to `static_bearer` does not
  delete token records. Minted tokens become unusable while the mode does
  not accept them and become usable again if scoped mode is re-enabled,
  unless expired or revoked. Rollback does not roll back audit records,
  revocation evidence or authority generation. A restore from a snapshot
  older than the generation floor is refused as above.
- No downgrade path: a denied v2 retained-history request must not retry
  the v1 provider-only operation under a weaker assumption; a denied
  scoped request must not use an unauthenticated local shortcut to reach
  the same data. Operations remain distinct and separately authorized.

## Reserved decisions for Shiv

Each question is intentionally unanswered by this PROPOSED contract. An
unanswered question blocks only the dependent implementation slice, not
this documentation review.

| ID | Question reserved to Shiv | Consequence if unresolved or wrong |
| --- | --- | --- |
| R1 | Which durable authority backend/product is authoritative: the existing Iris durable store, a dedicated local metadata store, or an external authorization service? | The atomicity, backup/restore, independent-process and availability claims differ by backend; no implementation can pick one safely without this. |
| R2 | Is issuance/revocation operator-local CLI only, or is a private loopback admin API required? | A network admin surface widens the attack surface; a CLI-only interface limits remote administration. |
| R3 | Which token representation is approved: opaque digest record (recommended), signed JWT under the COD-462 profile, or a sender-constrained variant? | Revocation, key custody, clock/issuer rules and dependencies change; selecting by drafting is not allowed. |
| R4 | What maximum token lifetime, renewal/rotation and re-mint policy apply? | Long-lived service tokens simplify operations but widen theft windows; automatic renewal changes revocation semantics. |
| R5 | What revocation bound and stream-termination policy apply, and is a positive authorization cache permitted? | Exact revocation versus per-request authority load; SSE lifetime and reconnect behavior depend on this. |
| R6 | What is the final scope taxonomy, including attachment scope granularity and whether status/providers share one scope? | Scope strings become a public authorization contract once projected; renaming later is a breaking change. |
| R7 | What is the source-grant model and when are per-source ingest secrets retired? | Ingest compatibility and migration risk depend on whether source secrets remain an accepted form. |
| R8 | What local-execution trust policy is approved for compiled CLI and MCP stdio: single-owner host only, or multi-user host isolation? | A local-process mode that assumes one trusted host is unsafe if the host becomes multi-user; no token-based fix may be invented. |
| R9 | Who may mint/revoke (one operator identity or a quorum), and what approval/audit is required? | A single admin token can mint credentials for every principal; compromised admin authority is deployment-wide. |
| R10 | What migration timeline and static-bearer retirement policy apply, including consumer-enrollment order? | A premature retirement breaks consumers; permanent dual acceptance retains the shared-secret risk. |

## Synthetic acceptance matrix

Every case is synthetic and deterministic: no live sends, no production
credentials, no live inbox, no real message or attachment content, and no
production network. Commands are planned for the future implementation
ticket; none of these test targets exists at this specification milestone.
The matrix is not evidence of runtime behavior.

| Case | Class | Contract clause | Expected result | Future owner | Planned validation command or procedure |
| --- | --- | --- | --- | --- | --- |
| STA-01 | Positive | Authority roles and identity classes | `GET /threads` with a valid service token returns 200; `handler_calls=1`; no human identity is inferred | `iris-server` auth layer plus generated route | `cargo test -p iris-server --test scoped_token_boundary sta_01_valid_service_principal` |
| STA-02 | Negative | Validation: missing credential | 401 `invalid_token`; `handler_calls=0`; `provider_calls=0`; `write_effects=0` | `iris-server` auth layer | `cargo test -p iris-server --test scoped_token_boundary sta_02_missing_credential` |
| STA-03 | Negative | Validation: malformed or duplicate scheme | 401; zero handler, provider and write effects | `iris-server` auth layer | `cargo test -p iris-server --test scoped_token_boundary sta_03_bad_or_duplicate_scheme` |
| STA-04 | Negative | Validation: expiry | 401 `invalid_token`; zero effects; no cache extension | `iris-core` authority helper plus server | `cargo test -p iris-core scoped_token::sta_04_expired` |
| STA-05 | Negative | Validation: future `iat`/`nbf` | 401; zero effects | `iris-core` authority helper | `cargo test -p iris-core scoped_token::sta_05_not_yet_valid` |
| STA-06 | Negative | Validation: revoked token | 401; zero effects; other tokens unaffected | `iris-server` auth layer plus authority store | `cargo test -p iris-server --test scoped_token_boundary sta_06_revoked_token` |
| STA-07 | Negative | Admission point and revocation race | An admitted operation completes once; a new operation after revocation is denied; `extra_writes=0` | `iris-server` composition plus provider mock | `cargo test -p iris-server --test scoped_token_boundary sta_07_admission_race` |
| STA-08 | Negative | Cache staleness after revocation bound | After the bound, a previously cached positive decision is not accepted; 401; no stale data | `iris-server` auth cache plus synthetic clock | `cargo test -p iris-server --test scoped_token_cache sta_08_revocation_cache_bound` |
| STA-09 | Positive | Per-consumer scopes and grants | Consumer A with `iris.messages.read` reads its granted source; 200; no other source returned | `iris-server` plus provider fixtures | `cargo test -p iris-server --test scoped_token_boundary sta_09_consumer_scoped_read` |
| STA-10 | Negative | Least-privilege scope enforcement | Consumer B without `iris.messages.send` gets 403 `insufficient_scope`; `provider_calls=0`; `send_effects=0` | `iris-server` operation guard | `cargo test -p iris-server --test scoped_token_boundary sta_10_send_scope_denied` |
| STA-11 | Negative | Resource ownership before provider I/O | Cross-principal thread read is denied before provider discovery; `provider_calls=0`; no body returned | `iris-server` ownership resolver | `cargo test -p iris-server --test scoped_token_ownership sta_11_cross_principal_thread` |
| STA-12 | Negative | Nested attachment reference ownership | A send referencing another source's stored attachment is denied before content read/store/send; all effect counters zero | `iris-server` and attachment-store fixture | `cargo test -p iris-server --test scoped_token_ownership sta_12_nested_attachment` |
| STA-13 | Negative | Archive/expired attachment reference | Structured `attachment_not_available`; no bytes; no send; no orphan write | Attachment ownership resolver | `cargo test -p iris-server --test scoped_token_ownership sta_13_archived_attachment` |
| STA-14 | Positive | Ingest inside the composed gate | Scoped token with `iris.ingest.write` plus exact source grant writes the batch once; `store_writes=1` | `iris-server` ingest composition plus store fixture | `cargo test -p iris-server --test scoped_token_ingest sta_14_ingest_allowed` |
| STA-15 | Negative | No global-token ingest exemption | A global/static token without the source grant is denied in scoped mode; `store_writes=0`; no carve-out | `iris-server` ingest composition | `cargo test -p iris-server --test scoped_token_ingest sta_15_no_global_exemption` |
| STA-16 | Negative | Unregistered source denial | A token for source X submitting source Y is denied; `store_writes=0`; `provider_calls=0` | `iris-server` ingest composition | `cargo test -p iris-server --test scoped_token_ingest sta_16_unregistered_source` |
| STA-17 | Negative | Unauthorized mint | A consumer cannot mint; request denied; `authority_writes=0`; no token record created | Admin interface plus authority store | `cargo test -p iris-server --test scoped_token_admin sta_17_unauthorized_mint` |
| STA-18 | Negative | Unauthorized revoke | Consumer A cannot revoke consumer B's token; B remains valid; `authority_writes=0` | Admin interface plus authority store | `cargo test -p iris-server --test scoped_token_admin sta_18_unauthorized_revoke` |
| STA-19 | Positive | Authorized revocation bound | Administrator revokes one token; affected token gets 401 within the bound; unrelated tokens still return 200 | Authority store plus server | `cargo test -p iris-server --test scoped_token_admin sta_19_revoke_effective` |
| STA-20 | Positive | Durable restart and independent process | Token minted before restart remains valid after restart; a second process sharing the store sees the same grant state | `iris-storage` authority store plus two synthetic processes | `cargo test -p iris-storage scoped_token_authority::sta_20_restart_shared` |
| STA-21 | Negative | Authority unavailable | 503 `authorization_authority_unavailable`; no static fallback; `handler_calls=0`; bounded retry only | `iris-server` auth layer plus fault injection | `cargo test -p iris-server --test scoped_token_authority sta_21_unavailable_fail_closed` |
| STA-22 | Negative | Restore/generation safety | Restoring an older snapshot cannot resurrect a revoked token; stale generation returns 503 `authority_generation_stale` | Authority store plus restore fixture | `cargo test -p iris-storage scoped_token_authority::sta_22_restore_generation` |
| STA-23 | Negative | SSE unauthenticated handshake | 401 before the stream starts; no event emitted; no provider subscription | `iris-server` SSE route | `cargo test -p iris-server --test scoped_token_sse sta_23_handshake_denied` |
| STA-24 | Negative | SSE revocation termination | An admitted stream terminates within the bound after revocation; no further message data; structured terminal error | `iris-server` SSE route plus synthetic clock | `cargo test -p iris-server --test scoped_token_sse sta_24_revocation_termination` |
| STA-25 | Negative | Secret- and content-safe diagnostics | Synthetic token/source/body markers never appear in logs, errors, audit or panics; `leaked_markers=0` | `iris-server` logging plus CLI/MCP wrappers | `cargo test -p iris-server --test scoped_token_redaction sta_25_no_secret_markers` |
| STA-26 | Negative | Compatibility modes and rollback | Static bearer works only in a mode that accepts it; scoped-only rejects it; rollback restores configured static behavior; no data deletion | Config/deployment fixture | `cargo test -p iris-server --test scoped_token_compat sta_26_modes_and_rollback` |
| STA-27 | Negative | No retained-to-legacy downgrade | A denied v2 retained read does not retry the v1 provider-only path; `provider_calls=0`; structured denial | Generated retained reader plus auth composition | `cargo test -p iris-server --test scoped_token_compat sta_27_no_legacy_downgrade` |
| STA-28 | Negative | Local versus remote invocation modes | Local CLI/MCP uses explicit local authority without a remote token; remote HTTP requires a token; remote MCP HTTP reports unavailable; no fabricated success | Generated CLI/MCP boundary | `cargo test --test scoped_token_modes sta_28_local_remote_matrix` |
| STA-29 | Negative | Caller-supplied principal rejected | A request supplying `principal_id`, client or scope fields cannot override the authority record; denied or ignored; `handler_calls=0` for a forged claim | `iris-server` auth layer | `cargo test -p iris-server --test scoped_token_boundary sta_29_caller_supplied_principal` |

### Matrix fixture conventions

Each future execution uses one isolated fixture set so cases are
comparable and deterministic:

- principals `P-A` and `P-B`; registered clients `C-A` and `C-B`; tokens
  `TA-1`, `TA-2` (same principal) and `TB-1`; an operator identity `OPS`;
- registered sources `S-A` and `S-B`; provider instances `email.S-A` and
  `email.S-B`; threads `TH-A` and `TH-B`; message `M-A-1`; attachments
  `ATT-A-1` and `ATT-B-1` owned by the matching source;
- a temporary authority store and synthetic clock under an isolated
  fixture HOME; no live host provides, inbox, SMTP/IMAP connection,
  credential or personal record is used;
- effect counters recorded per case: `handler_calls`, `provider_calls`,
  `store_writes`, `attachment_reads`, `send_effects`, `authority_writes`
  and `leaked_markers`. Every expected zero is asserted, not inferred.

Positive controls are mandatory in the implementation ticket: at minimum a
valid token allow, a valid scope allow, a valid ingest allow and an
authorized SSE handshake must pass before the negative suite is trusted.
The future ticket records exact positive fixtures alongside these
identifiers. `STA-07` intentionally defines the admission-point semantics
instead of promising a transactional rollback that cannot exist.

## Structural validation fallback

`openspec validate add-scoped-token-authentication --strict` is expected to
be unavailable in the hosted runner; at drafting time `command -v openspec`
returns nothing. The following command is the recorded, repeatable
structural fallback. It checks that the four required artifacts exist and
are nonempty, that the spec declares enough requirements and scenarios,
that every requirement has at least one scenario, that every matrix case
has a dedicated scenario and a well-formed matrix row with owner and
validation cells, and that tasks are contiguously numbered with a
predecessor named. Run it from the repository root; exit 0 and the printed
counts are the required evidence.

```sh
python3 - <<'PY'
import pathlib, re, sys

root = pathlib.Path('.')
files = [
    'openspec/changes/add-scoped-token-authentication/proposal.md',
    'openspec/changes/add-scoped-token-authentication/design.md',
    'openspec/changes/add-scoped-token-authentication/tasks.md',
    'openspec/changes/add-scoped-token-authentication/specs/scoped-token-authentication/spec.md',
]
errors = []
for rel in files:
    p = root / rel
    if not p.is_file() or p.stat().st_size == 0:
        errors.append('missing or empty: ' + rel)

spec = (root / files[3]).read_text()
design = (root / files[1]).read_text()
tasks = (root / files[2]).read_text()

if '## ADDED Requirements' not in spec:
    errors.append('spec missing ## ADDED Requirements section')
reqs = re.findall(r'^### Requirement: .+$', spec, re.M)
scens = re.findall(r'^#### Scenario: .+$', spec, re.M)
if len(reqs) < 12:
    errors.append('requirements below minimum: %d' % len(reqs))
if len(scens) < 24:
    errors.append('scenarios below minimum: %d' % len(scens))

blocks = re.split(r'^### Requirement: ', spec, flags=re.M)[1:]
for block in blocks:
    title = block.splitlines()[0] if block.splitlines() else '(empty)'
    if not re.search(r'^#### Scenario: ', block, re.M):
        errors.append('requirement without scenario: ' + title[:70])

matrix_ids = sorted(set(re.findall(r'\bSTA-\d{2}\b', design)))
spec_ids = set(re.findall(r'\bSTA-\d{2}\b', spec))
if len(matrix_ids) < 26:
    errors.append('matrix case count below minimum: %d' % len(matrix_ids))
for case in matrix_ids:
    if case not in spec_ids:
        errors.append('matrix case absent from spec: ' + case)
rows = [line for line in design.splitlines()
        if re.match(r'^\|\s*STA-\d{2}\s*\|', line)]
if len(rows) != len(matrix_ids):
    errors.append('matrix rows %d != unique cases %d' % (len(rows), len(matrix_ids)))
for row in rows:
    cells = [cell.strip() for cell in row.strip('|').split('|')]
    if len(cells) != 6 or any(not cell for cell in cells):
        errors.append('matrix row not 6 nonempty cells: ' + row[:90])

scenario_ids = set(re.findall(r'^#### Scenario: (STA-\d{2})\b', spec, re.M))
for case in matrix_ids:
    if case not in scenario_ids:
        errors.append('matrix case without dedicated scenario: ' + case)

task_blocks = re.split(r'(?m)^(?=- \[ \] T\d+ )', tasks)
task_blocks = [block for block in task_blocks if block.startswith('- [ ] T')]
numbers = [int(re.match(r'- \[ \] T(\d+)', block).group(1)) for block in task_blocks]
if not numbers:
    errors.append('no unchecked tasks found')
elif sorted(numbers) != list(range(1, max(numbers) + 1)):
    errors.append('task numbering not contiguous: %s' % numbers)
for block in task_blocks:
    if 'predecessor' not in block:
        errors.append('task without predecessor: ' + block.splitlines()[0][:70])

print('ok: files=4 requirements=%d scenarios=%d matrix=%d tasks=%d'
      % (len(reqs), len(scens), len(matrix_ids), len(numbers)))
if errors:
    for error in errors:
        print('FAIL: ' + error)
    sys.exit(1)
PY
```

This fallback verifies structure only. At drafting time (2026-12-16 UTC)
the `openspec` CLI was unavailable; the committed fallback was executed
from the repository root and returned
`ok: files=4 requirements=14 scenarios=31 matrix=29 tasks=14` with exit 0.
It is not strict OpenSpec, not a runtime test, and not evidence that any
acceptance case passes.

## Implementation, dependency and rollout gates

Future work is dependency-ordered:

1. **G1 Specification review** — this COD-493 change. Approval freezes the
   artifacts and records that no runtime behavior, credential or policy
   changed.
2. **G2 Reserved policy disposition** — Shiv answers R1-R10 where the
   implementation depends on them. Unanswered questions block only their
   dependent slices.
3. **G3 Core authority/context types** — zero-I/O principal, token,
   scope, grant, revoke and trusted-context values with deterministic
   validation helpers. No network, filesystem, provider or logging I/O in
   core.
4. **G4 Durable authority/lifecycle** — reviewed storage decision, atomic
   mint/grant/revoke, digest-only records, generation, restart and restore
   evidence. A schema migration requires its own reviewed gate.
5. **G5 Server authorization composition** — one composed gate, static
   compatibility modes, ingest source composition, resource ownership
   checks, SSE admission/termination and the proposed error shapes.
6. **G6 Generated contracts** — any public admin operation, error schema
   or scope declaration is added once in `api/operations.yaml` and
   projected through Hydra; a missing generator capability is a compliant
   handoff, not a handwritten parallel surface.
7. **G7 CLI/MCP modes** — explicit local-process versus remote HTTP modes,
   token reference handling, redacted diagnostics and unsupported-mode
   reporting.
8. **G8 Isolated public-boundary verification** — execute every STA case
   with synthetic fixtures, recorded commands, outputs, exit codes and
   effect counters. Missing or skipped evidence is reported unverified.
9. **G9 Restart/revocation/restore evidence** — independent-process,
   restart, revocation-race, cache-bound and restore-generation checks at
   the exact implemented authority.
10. **G10 Separately authorized rollout** — Shiv's explicit decision for
    credential creation, environment enablement and any consumer enrollment.
    No deployment, credential action, release, publication or repin follows
    from G1-G9.

Dependency notes:

- **COD-462** owns the HTTP OAuth wire/verifier contract. This design
  reuses its reviewed 401/403/503 shapes, scope vocabulary and
  authorization-code/JWKS decisions where applicable; it does not
  duplicate or widen them.
- **COD-463** owns provider forward-poll cursor binding and the reviewed
  trusted-principal seam. This design supplies a PROPOSED
  `principal_id` binding and records that COD-463 is Backlog/IRIS-89 Todo;
  it does not claim that seam landed or accepted.
- **COD-492** consumes this contract's approved scope/identity admission
  for retained-history v2 work; it does not receive runtime authorization
  from this specification.
- **COD-491 / COD-544 / COD-475 / COD-494 / COD-543** retain their
  existing specifications and ownership. This contract adds no retention,
  publication, encryption, acquisition or outbound-capture behavior.
- **COD-495–497** remain separate hook-source and acquisition scopes.
- **COD-518** native clients remain deferred; **IRIS-29** native auth and
  **IRIS-92** CLI bearer are unchanged; **Iris Clients** adoption remains
  its own review.
- **Hydra** owns generic projection; any new public operation or error
  schema requires a separately negotiated generator capability. A missing
  capability is an honest interface gap, not a reason to add a bespoke
  route.

## Public reference provenance

Read or consulted at drafting time (2026-12-16 UTC):

- RFC 6750, "The OAuth 2.0 Authorization Framework: Bearer Token Usage",
  October 2012.
- RFC 7009, "OAuth 2.0 Token Revocation", August 2013.
- RFC 7519, "JSON Web Token (JWT)", May 2015.
- RFC 8725, "JSON Web Token Best Current Practices", February 2020.
- RFC 9068, "JWT Profile for OAuth 2.0 Access Tokens", October 2021.
- RFC 9449, "OAuth 2.0 Demonstrating Proof of Possession (DPoP)",
  September 2023.
- RFC 9700, "Best Current Practice for OAuth 2.0 Security", BCP 240,
  January 2025.

The COD-462 `add-http-oauth` artifacts were read as the reviewed sibling
contract; the COD-463 `add-forward-poll-cursors` design was read for the
principal-binding seam. Section-level behavior not restated here remains
unverified until the implementation ticket's security review.
