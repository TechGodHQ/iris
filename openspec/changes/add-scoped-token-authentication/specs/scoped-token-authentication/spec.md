# Scoped Service-Token Authentication Specification

Status: PROPOSED specification gate for COD-493. If approved, these
requirements bound a future, separately reviewed implementation. No runtime
authentication, credential action, migration, generated-surface change,
release, deployment or consumer repin is authorized or claimed by this
change. Matrix case identifiers `STA-01` through `STA-29` map to the
synthetic acceptance matrix in `design.md`. OAuth wire/verifier behavior
remains owned by the frozen `add-http-oauth` (COD-462) proposal, and
provider forward-poll cursor binding remains owned by the reviewed
`add-forward-poll-cursors` (COD-463) contract.

## ADDED Requirements

### Requirement: Authority roles, identity classes, assets and trust boundaries are explicit and do not invent human identity

The contract SHALL name the resource server, credential issuer/administrator,
independent consumers, ingest sources and the operator as distinct
authority roles, and SHALL distinguish token identity, principal identity,
client identity, grants, source registration and resource ownership. It
SHALL state assets, trust boundaries, supported topology, assumptions,
unsupported cases and evidence gaps. Iris remains a single-owner
deployment; the contract SHALL NOT infer a human account, tenant,
per-end-user identity or administrative role from a transport channel,
token digest, OS user, provider contact, caller-supplied header or request
body. Adding such capabilities requires a separate approved change.

#### Scenario: STA-01 valid service principal has no inferred human identity

- **GIVEN** one Iris deployment with a synthetic service token minted for a
  named deployment principal and client
- **WHEN** the token is presented to `GET /threads` with a granted scope
- **THEN** the request is admitted and the handler runs once
- **AND** the trusted context carries the service `principal_id` and
  `client_id` only
- **AND** no human user, provider contact or OS account is inferred or
  claimed

#### Scenario: STA-28 local and remote invocation modes stay distinct

- **GIVEN** a generated CLI or MCP stdio host running embedded against
  local configuration, and a separate remote HTTP caller
- **WHEN** each invokes the same operation
- **THEN** local execution is identified as an explicit local-process
  authority and does not fabricate a remote token context
- **AND** remote HTTP execution requires a valid token and the operation
  scope, and fails closed when it is absent
- **AND** a remote MCP HTTP mode that is not implemented reports unavailable
  instead of claiming success or falling back silently

### Requirement: Tokens are minted only by an authorized issuer and are principal- and consumer-scoped

A token SHALL be minted only by the credential issuer/administrator for a
declared principal and client, with a scope set and source/resource grants
that are a reviewed subset of what the issuer may grant. Minting SHALL be
an atomic authority write that stores only a digest of the credential and
increments the authority generation. A consumer MUST NOT mint for itself,
extend its own scopes or grant itself a source. Unknown scopes, sources or
principals SHALL be rejected explicitly, never silently dropped or widened.

#### Scenario: STA-09 independent consumer reads only its granted source

- **GIVEN** consumer A was minted a token with `iris.messages.read` and
  exactly one source grant, and another source exists
- **WHEN** consumer A reads threads and messages
- **THEN** only records belonging to its granted source are returned
- **AND** no record, count or provider name from the ungranted source is
  exposed
- **AND** the decision path performs no provider I/O for an ungranted
  source

#### Scenario: STA-17 unauthorized mint is refused

- **GIVEN** an ordinary consumer holds a valid scoped token
- **WHEN** it attempts to mint another token or extend its own grants
- **THEN** the request is denied with a structured authorization error
- **AND** no authority record is created or modified
- **AND** no raw credential is generated or returned

### Requirement: Every credential is validated before any handler, provider or store effect

The authorization layer SHALL require exactly one `Authorization: Bearer`
value, reject missing, duplicate, malformed, non-Bearer and over-length
credentials, look up authoritative token state, and reject unknown,
revoked, expired or not-yet-valid tokens and records below the configured
generation floor. All validation SHALL complete before any handler
dispatch, provider I/O, attachment read or durable write. Failures SHALL
use one secret-safe 401 shape that does not disclose which check failed.
The token secret and source secret SHALL never be stored in the trusted
context, logs, audit payloads or error bodies.

#### Scenario: STA-02 missing credential is rejected before effects

- **GIVEN** a protected operation with no `Authorization` header
- **WHEN** the request is evaluated
- **THEN** the server returns 401 `invalid_token`
- **AND** `handler_calls=0`, `provider_calls=0` and `write_effects=0`

#### Scenario: STA-03 malformed or duplicate scheme is rejected

- **GIVEN** a request with a non-Bearer scheme, a malformed value, a
  duplicate Authorization header or an over-length credential
- **WHEN** the request is evaluated
- **THEN** the server returns 401 before any handler runs
- **AND** no partial body read, store write or provider call occurs

#### Scenario: STA-04 expired token is rejected

- **GIVEN** a token whose authoritative `expires_at` is in the past
- **WHEN** it is presented to a protected operation
- **THEN** the server returns 401 `invalid_token`
- **AND** no cache, clock skew or fallback path extends its effective
  lifetime

#### Scenario: STA-05 not-yet-valid token is rejected

- **GIVEN** a token with a future `iat` or `nbf` beyond the permitted skew
- **WHEN** it is presented
- **THEN** the server returns 401 before handler dispatch

#### Scenario: STA-06 revoked token is rejected without affecting others

- **GIVEN** one token has been revoked and a second token for another
  consumer remains active
- **WHEN** both are presented to protected operations
- **THEN** the revoked token receives 401 and produces zero effects
- **AND** the unrelated active token is still admitted under its own grants

### Requirement: Admission and revocation semantics are explicit, bounded and fail-closed

The admission point SHALL be the successful completion of authorization
immediately before dispatch. An operation admitted before a revocation MAY
finish and is not retroactively aborted; no new operation may be admitted
after revocation becomes visible within the configured bound. Revocation
SHALL be a durable authority write that returns success only after the
state is committed and SHALL increment the authority generation. If a
positive authorization cache is permitted, it SHALL have a maximum
5-second TTL, be keyed by token digest and generation, be invalidated on
generation change, never outlive `expires_at`, and be disabled by default
until the reserved revocation/cache decision approves it. Absent a
permitted cache, an unavailable authority SHALL fail closed with 503 and
no static-bearer fallback.

#### Scenario: STA-07 revocation race respects the admission point

- **GIVEN** an operation has passed authorization and begun executing when
  its token is revoked
- **WHEN** the revocation commits and a second operation is submitted
- **THEN** the admitted operation may finish exactly once
- **AND** the second operation is denied with 401 and performs no extra
  write, provider call or attachment read
- **AND** the contract does not claim a transactional rollback that cannot
  exist

#### Scenario: STA-08 stale cached authorization is not accepted past the bound

- **GIVEN** a positive authorization decision was cached and the token is
  then revoked
- **WHEN** the configured revocation bound elapses
- **THEN** the next admission reads authority state or its generation and
  denies the token
- **AND** no stale positive decision serves a protected effect past the
  bound or past `expires_at`

### Requirement: Scopes and resource/source grants enforce least privilege before provider or store I/O

The contract SHALL assign each protected operation an explicit scope and
SHALL require the caller's source/resource grants to cover the targeted
thread, contact, message, attachment, provider instance or ingest source.
Ownership SHALL be resolved from Iris-managed state before provider I/O.
An explicit `provider` selection SHALL narrow, never widen, the grant set.
Nested references, attachments, archives and future nested resources SHALL
inherit the same ownership check at the boundary where the reference is
resolved. A denial SHALL produce no provider call, no content read, no
write and no existence leak beyond the requested operation. A denied
retained-history operation MUST NOT retry a weaker legacy or provider-only
path.

#### Scenario: STA-10 missing send scope is denied before provider I/O

- **GIVEN** a token with read scopes but no `iris.messages.send`
- **WHEN** it attempts `POST /messages/{thread_id}`
- **THEN** the server returns 403 `insufficient_scope`
- **AND** `provider_calls=0` and `send_effects=0`

#### Scenario: STA-11 cross-principal thread read is denied before discovery

- **GIVEN** a token whose source grant does not own the requested thread
- **WHEN** it attempts to read messages from that thread
- **THEN** the request is denied before provider discovery or I/O
- **AND** no message body, metadata or thread-owner detail is returned
- **AND** `provider_calls=0`

#### Scenario: STA-12 nested attachment reference cannot escape ownership

- **GIVEN** a send request that references a stored attachment owned by a
  different source or principal
- **WHEN** the send is evaluated
- **THEN** it is denied before attachment content is read, stored or sent
- **AND** `attachment_reads=0`, `provider_calls=0`, `send_effects=0` and
  `orphan_writes=0`

#### Scenario: STA-13 archived or expired attachment reference is explicit

- **GIVEN** a reference to an archived, expired or otherwise unavailable
  attachment within the caller's source
- **WHEN** the reference is resolved
- **THEN** the server returns a structured `attachment_not_available` result
- **AND** no bytes are returned, no send occurs and no partial write remains
- **AND** the error does not reveal another source's attachment existence

### Requirement: Ingest remains inside a real authentication gate with source-grant composition and no bypass

`POST /ingest` SHALL remain inside the common authentication gate. It
SHALL require a valid credential, then a bounded body read, then an
`iris.ingest.write` scope, an exact registered source grant and a
registered source before any durable store write. A per-source secret MAY
admit only its own registered source in an explicitly configured
compatibility mode and SHALL never become a general bearer. A scoped
token without the source grant SHALL be denied even when it has the ingest
scope. No interim second header, shared global credential, query-string
credential, endpoint exemption, localhost bypass or source-scoped carve-out
is permitted; the previously proposed carve-out is permanently declined.

#### Scenario: STA-14 scoped token with source grant admits one ingest

- **GIVEN** a token with `iris.ingest.write` and an exact registered source
  grant
- **WHEN** it submits a synthetic normalized batch for that source
- **THEN** the batch is admitted and committed exactly once
- **AND** `store_writes=1` and the authentication outcome records the token
  identity and source grant without content
- **AND** no provider I/O occurs

#### Scenario: STA-15 global credential without a source grant is not exempt

- **GIVEN** a global static bearer or a scoped token lacking the exact
  source grant
- **WHEN** it submits to `POST /ingest` in scoped-token mode
- **THEN** the request is denied before the durable store
- **AND** `store_writes=0` and no alternative ingest route is attempted

#### Scenario: STA-16 unregistered or mismatched source is denied

- **GIVEN** a credential valid for source X
- **WHEN** it submits a batch naming unregistered or different source Y
- **THEN** the request is denied before parsing reaches the store
- **AND** `store_writes=0` and `provider_calls=0`
- **AND** the error does not reveal another source's registration detail

### Requirement: Issuance and revocation interfaces are private, explicit and never consumer-facing

Minting, listing and revoking credentials SHALL occur through an operator-
owned interface: a local admin CLI by default, or a private loopback admin
API only if the reserved interface decision selects one. Either interface
SHALL be defined explicitly, SHALL require the reserved `iris.admin`
authority, SHALL be disabled or absent by default for remote consumers,
and SHALL never be granted to an ordinary consumer. A public operation or
error schema SHALL be declared once in `api/operations.yaml` and projected
through Hydra; no handwritten parallel admin surface is permitted.
Unauthorized mint and revoke attempts SHALL produce no authority write and
SHALL not disclose whether another token exists.

#### Scenario: STA-18 unauthorized revoke leaves the target valid

- **GIVEN** consumer A holds a valid token and consumer B holds a
  different token
- **WHEN** consumer A attempts to revoke B's token
- **THEN** the request is denied with no authority write
- **AND** B's token remains valid for its own grants
- **AND** the response does not confirm or deny B's token existence beyond
  the attempted operation

#### Scenario: STA-19 authorized revocation is effective within the bound

- **GIVEN** an administrator revokes one token through the approved
  interface
- **WHEN** the affected consumer next presents that token
- **THEN** it receives 401 within the configured bound
- **AND** an unrelated token for another consumer continues to be admitted
- **AND** the revocation is durable before the admin command returns success

### Requirement: The trusted context is private, authoritative and never caller-supplied

The server authorization layer SHALL construct exactly one private
`AuthenticatedContext` from validated authority state and existing
configuration. Handlers SHALL consume it and MUST NOT construct,
deserialize, mutate or override it from request bodies, headers, query
parameters, provider fields or client-supplied scope/principal values.
Local-process execution SHALL carry an explicit local provenance distinct
from a remote token and MUST NOT fabricate a scoped-token context. The
principal value used for provider forward-poll cursor binding SHALL be the
stable deployment `principal_id` from this context, never a token id,
client label, display name, OS user or provider contact. Because COD-463's
integrated trusted-context design is not landed, that seam is PROPOSED and
must be reconciled with the actual reviewed contract before integrated
design acceptance.

#### Scenario: STA-29 caller-supplied principal or scope cannot escalate

- **GIVEN** a request body, query parameter, header or client field that
  supplies a different `principal_id`, client, scope or source grant
- **WHEN** the request is authenticated with a valid token
- **THEN** the caller-supplied values are ignored or rejected and the
  authoritative context wins
- **AND** no authority record is modified and no escalation occurs
- **AND** `handler_calls=0` for a forged claim that cannot be safely
  ignored

### Requirement: Token authority survives restart, is shared by independent processes, and fails closed on unavailability or stale restore

The token authority SHALL be durable and transactional. Minting, grant
changes and revocation SHALL be atomic and serialized with a monotonic
authority generation; concurrent writers SHALL either commit a strictly
newer generation or fail with a conflict, never fork state. A token minted
and acknowledged before restart SHALL remain valid after restart if
unexpired and unrevoked. An independent process sharing the configured
authority SHALL see committed tokens and revocations. Process restart
SHALL NOT regenerate, extend or implicitly invalidate tokens. If the
authority is unavailable and no permitted cached decision exists, the
server SHALL return 503 `authorization_authority_unavailable` and MUST NOT
fall back to a static bearer, another process's memory or an unverified
default. Restoring an older authority snapshot MUST NOT resurrect tokens
revoked after that snapshot; a generation older than the configured floor
SHALL fail closed with `authority_generation_stale`.

#### Scenario: STA-20 restart and independent process see the same authority

- **GIVEN** a token minted and acknowledged through the durable authority
- **WHEN** the issuing process restarts and a second synthetic process
  sharing the same authority reads the token state
- **THEN** the token remains valid if unexpired and unrevoked
- **AND** the second process sees the same scopes, grants and revocation
  state
- **AND** no process-local memory is required for the decision

#### Scenario: STA-21 unavailable authority fails closed

- **GIVEN** the durable authority is unavailable and no permitted cached
  positive decision exists
- **WHEN** a protected request is presented
- **THEN** the server returns 503 `authorization_authority_unavailable`
  with a bounded retry hint
- **AND** it does not accept a static bearer, unsigned token or prior
  process memory as a fallback
- **AND** `handler_calls=0`

#### Scenario: STA-22 restore cannot resurrect revoked tokens

- **GIVEN** a token was revoked and an older authority snapshot that
  predates the revocation is restored
- **WHEN** the token is presented and the authority generation is below the
  configured floor
- **THEN** the server fails closed with `authority_generation_stale`
- **AND** the revoked token is not accepted
- **AND** revocation evidence is retained for the operator

### Requirement: SSE authorization and termination are explicit and do not leak data after revocation

An SSE connection SHALL require a valid header credential and
`iris.events.read` before the stream starts; a query-string or cookie
credential SHALL be rejected. Stream filters SHALL be checked against
grants before admission. Once admitted, a stream SHALL send only records
within its grant scope. Revocation during a stream SHALL terminate delivery
within the configured bound with a structured terminal outcome, not
silently continue. A reconnect SHALL require a current valid token. The
stream lifetime policy remains reserved and must be reconciled with
COD-462 R7; this contract does not silently choose it.

#### Scenario: STA-23 unauthenticated SSE handshake is denied

- **GIVEN** a client connects to `GET /v1/events` without a valid header
  credential, or supplies the credential in the query string
- **WHEN** the handshake is evaluated
- **THEN** the server returns 401 before any event is emitted
- **AND** no provider subscription, replay state or filter resolution occurs
- **AND** no query-string credential is logged

#### Scenario: STA-24 revocation terminates an admitted stream

- **GIVEN** an SSE stream was admitted and its token is then revoked
- **WHEN** the revocation bound is reached
- **THEN** the stream terminates with a structured terminal outcome
- **AND** no message content is emitted after the termination point
- **AND** a reconnect requires a current valid token

### Requirement: Diagnostics and audit records are secret- and content-safe

Logs, errors, panic messages, audit records and CLI/MCP output SHALL NOT
contain token values, source secrets, authorization header values, encoded
credentials, message bodies or attachment content. Authorization outcomes
MAY record operation, principal id, client id, token id, reason code and
effect counters. Synthetic markers used in tests SHALL be asserted absent
from every diagnostic sink; redaction MUST NOT be assumed from a logging
framework's defaults.

#### Scenario: STA-25 synthetic secrets and content never leak

- **GIVEN** synthetic token, source-secret and message-content markers are
  used in a request that is allowed and in requests that are denied
- **WHEN** logs, errors, audit records and CLI/MCP output are inspected
- **THEN** no marker appears in any sink
- **AND** the authorization outcome still records the non-secret token id,
  principal, operation and reason code
- **AND** `leaked_markers=0`

### Requirement: Compatibility modes preserve current protection, forbid silent fallback and bound rollback

The contract SHALL define explicit modes: current `static_bearer`,
`scoped_tokens` and a bounded `static_bearer_plus_scoped` transition.
Each request SHALL be evaluated under exactly one declared mode; a failed
scoped token MUST NOT silently fall back to static, and static mode MUST
NOT accept a scoped token as an exception. The default SHALL remain
`static_bearer` and no production behavior changes until an operator
decision. Mode changes SHALL be configuration-only; reverting to
`static_bearer` SHALL NOT delete token records, audit evidence or
revocation state. Retiring `IRIS_API_TOKEN` or per-source secrets requires
a separate operator decision; no silent downgrade of a denied retained
operation to a legacy provider path is permitted.

#### Scenario: STA-26 mode separation and rollback are explicit

- **GIVEN** a deployment configured for each supported mode
- **WHEN** static and scoped credentials are presented
- **THEN** each mode accepts only its declared credential classes
- **AND** scoped-only mode rejects the static bearer and dual mode does not
  relax either validator
- **AND** configuration rollback restores static behavior without deleting
  token or revocation records
- **AND** no production migration or credential action is performed by this
  specification

#### Scenario: STA-27 denied retained operation does not downgrade to legacy provider I/O

- **GIVEN** a caller lacks access to a retained-history v2 operation
- **WHEN** the request is denied
- **THEN** the implementation does not retry the v1 provider-only
  operation under a weaker authorization assumption
- **AND** `provider_calls=0` and no alternate data path is attempted
- **AND** the structured denial is returned unchanged

### Requirement: Acceptance evidence is named, synthetic and mandatory before any rollout

Every matrix case `STA-01` through `STA-29` SHALL have a dedicated
synthetic scenario, a mapped contract clause, a future owner, a fixture
procedure or command, and expected status/effect counters. The future
implementation ticket SHALL execute every case with deterministic
fixtures, no production credentials, no live sends, no real inbox or
attachment data and no production network, and SHALL record each command,
expected result, actual output and exit status. Positive controls SHALL
prove at least a valid token allow, a valid scope allow, a valid ingest
allow and an authorized SSE handshake before the negative suite is
trusted. Missing, skipped or unexecuted evidence SHALL be reported
unverified and SHALL block rollout.

#### Scenario: Matrix completeness governs rollout

- **GIVEN** the implementation ticket reports acceptance evidence
- **WHEN** any `STA-` case lacks a dedicated scenario, fixture, command or
  recorded outcome
- **THEN** the change is reported unverified and rollout is blocked
- **AND** a partially green subset is never presented as complete

### Requirement: This change remains a proposal and claims no runtime behavior

These artifacts SHALL remain PROPOSED until an independent review accepts
them. Completing the four artifacts SHALL NOT be claimed as implemented
authentication, credential issuance, revocation, migration,
security-policy adoption, generated-surface change, release, deployment or
consumer repin. Reserved decisions R1-R10 SHALL remain with Shiv; an
unanswered question blocks only its dependent slice, not this review.

#### Scenario: Nothing in the change claims runtime completion

- **GIVEN** the four artifacts are reviewed
- **WHEN** their status and non-claims are checked
- **THEN** every runtime, credential, migration and rollout statement is
  labeled PROPOSED or future work
- **AND** no test, provider probe, live credential or production behavior is
  claimed as executed
