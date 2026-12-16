# Forward Poll Trusted Context Specification

Status: PROPOSED specification gate for IRIS-89. If approved, these requirements
bound a future, separately reviewed implementation. No runtime behavior is changed
or claimed by this change. Matrix case identifiers `TC-01` through `TC-28` map to
the synthetic acceptance matrix in `design.md`.

The frozen sibling change `openspec/changes/add-forward-poll-cursors/` remains the
authority for the polling operations, page shapes, cursor encoding and its two
cursor error outcomes (`invalid_forward_cursor`, `forward_cursor_auth_unavailable`).
This change supplies the principal binding and the trusted owner index that the
frozen change presumes. It does not restate cursor cryptography, token format,
issuance, revocation or scope composition, which belong to the frozen change and
to COD-493 respectively.

## ADDED Requirements

### Requirement: (a) Poll continuations bind one authenticated principal resolved per surface

Decision (a). Every forward-poll continuation SHALL bind the stable
`PrincipalId` resolved from the authenticated credential for the invoking
surface, and the implementation SHALL derive that identity from the verified
credential subject on HTTP, on direct CLI invocations, and on local MCP. The
bound identity SHALL NOT be inferred from a compile-time or configuration
constant, a transport channel, a credential digest, an OS user identity, or any
request parameter. The resolution interface SHALL accept a credential and return
either one stable principal identity with its grants, or an explicit rejection;
it SHALL NOT return a default principal when a credential is absent. In-process
credential resolution belongs to the later implementation; provisioned
credentials, their format, issuance and revocation remain COD-493's contract.

#### Scenario: TC-03 One credential resolves to one stable principal across surfaces

- **GIVEN** an operator provisions one reader credential for all three surfaces
- **WHEN** the same credential authenticates a direct CLI poll, a local MCP poll,
  and an HTTP poll
- **THEN** each surface resolves the same stable `PrincipalId`
- **AND** a cursor minted on one surface is accepted on another surface only
  because that principal and every other bound field match

#### Scenario: TC-04 Request parameters cannot substitute for the principal

- **GIVEN** an authenticated caller
- **WHEN** the caller supplies any parameter that names or implies an identity
  (including an instance, thread, owner or principal-shaped value)
- **THEN** the bound principal remains the credential's verified principal
- **AND** parameters affect only the query binding fields they legitimately
  describe

#### Scenario: TC-05 A revoked credential is rejected before cursor parsing

- **GIVEN** a credential whose reader grant has been revoked
- **WHEN** any poll operation is invoked with that credential
- **THEN** authentication rejects the request with the revoked-credential error
- **AND** no cursor is parsed, no owner is resolved, and no provider call occurs

#### Scenario: TC-06 An attenuated grant is rejected before continuation validation

- **GIVEN** a credential whose grant omits the invoked poll operation
- **WHEN** that poll operation is invoked
- **THEN** authorization rejects the request with the attenuated-grant error
- **AND** no cursor is parsed, no owner is resolved, and no provider call occurs

### Requirement: (b) Continuation validation performs no provider I/O

Decision (b). Every continuation validation step — principal resolution, cursor
authentication and binding comparison, owner-index lookup, and rejection mapping
— SHALL complete without contacting any provider. A cache miss, an empty cache, an
incomplete index, or an ambiguous index entry SHALL NOT be repaired by listing
provider threads or by any other provider call. Provider calls are permitted only
after a continuation has been fully validated, and only for the operation's
intended page read.

#### Scenario: TC-10 A cold owner cache never triggers a discovery listing

- **GIVEN** an empty or cold owner index and a valid continuation cursor
- **WHEN** `poll_messages` validates the continuation
- **THEN** validation performs zero provider calls
- **AND** the request is rejected with the incomplete-index error rather than
  discovering ownership from a provider

#### Scenario: TC-11 An invalid cursor is rejected with a cold index and zero provider calls

- **GIVEN** an empty owner index
- **WHEN** `poll_messages` receives a malformed or wrong-bound cursor
- **THEN** the cursor is rejected before any owner lookup
- **AND** zero provider calls occur

#### Scenario: TC-21 An unknown thread is rejected without provider I/O

- **GIVEN** a fully acquired owner index that does not contain the requested
  thread id
- **WHEN** `poll_messages` validates a continuation for that thread
- **THEN** the request is rejected with the unknown-thread error
- **AND** zero provider calls occur

### Requirement: (c) The reader principal holds exactly five enumerated read grants

Decision (c). The reader principal's grant set SHALL contain exactly five read
operations and no others: `list_providers`, `list_threads`, `list_messages`,
`poll_threads`, and `poll_messages`. Any other operation, including write,
ingest, audit, configuration or administrative operations, SHALL be rejected by
the authorization layer before a handler runs. `list_providers` is static
discovery: it reads in-process configured provider metadata and SHALL perform no
provider call. This specification SHALL NOT assert that `list_providers` is a
generated operation; at the verified baseline it is a handwritten HTTP route and a
handwritten CLI command absent from `api/operations.yaml`, and any later admission
to the generated surface is separate, separately gated work.

#### Scenario: TC-22 A non-reader operation grant is rejected before the handler

- **GIVEN** a caller whose credential carries the five reader grants
- **WHEN** the caller invokes any operation outside those five
- **THEN** authorization rejects the request before the handler runs
- **AND** no provider call or state mutation occurs

#### Scenario: TC-23 list_providers is static discovery with no provider call

- **GIVEN** an authenticated reader
- **WHEN** `list_providers` is invoked
- **THEN** the response is built from in-process configured provider metadata
- **AND** zero provider calls occur
- **AND** the other four read grants remain available independently

### Requirement: Missing or unknown credentials are rejected before cursor parsing

A request without a credential SHALL be rejected by the surface's authentication
step with the missing-credential error. A credential that does not resolve to any
known principal SHALL be rejected with the unknown-principal error. Authentication
admission SHALL precede cursor parsing on every surface, and neither rejection
SHALL disclose whether a credential, cursor or thread exists.

#### Scenario: TC-01 A missing credential is rejected before cursor parsing

- **GIVEN** no credential is presented
- **WHEN** a poll operation is invoked
- **THEN** the request is rejected with the missing-credential error
- **AND** no cursor is parsed, no owner is resolved, and no provider call occurs

#### Scenario: TC-02 An unknown principal is rejected before cursor parsing

- **GIVEN** a presented credential that resolves to no known principal
- **WHEN** a poll operation is invoked
- **THEN** the request is rejected with the unknown-principal error
- **AND** no cursor is parsed, no owner is resolved, and no provider call occurs

### Requirement: Cursor associated data binds operation, principal, instance, and query

The cursor associated data SHALL contain, in canonical form, the contract version,
the operation name, the resolved principal identity, the configured provider
instance identity together with its incarnation, and the canonical query binding
(the exact thread identity for `poll_messages`, no query field for
`poll_threads`). The page-size limit SHALL NOT be bound. Any mismatch in any bound
field, any malformed or truncated value, and any unsupported contract version
SHALL be rejected with the frozen change's cursor error before any provider call.
The cursor SHALL NOT carry plaintext principal, instance, thread or credential
data.

#### Scenario: TC-07 A cursor minted under another principal is rejected

- **GIVEN** a cursor minted for principal A on `poll_threads`
- **WHEN** principal B presents that cursor
- **THEN** the request is rejected with the frozen change's invalid-cursor error
- **AND** no provider call occurs
- **AND** the rejection does not reveal principal A's identity

#### Scenario: TC-08 A cursor bound to another instance is rejected

- **GIVEN** a cursor minted for a configured instance
- **WHEN** that cursor is presented for a different configured instance
- **THEN** the request is rejected with the invalid-cursor error before any
  provider call

#### Scenario: TC-09 A cursor bound to another thread is rejected

- **GIVEN** a `poll_messages` cursor minted for one exact thread
- **WHEN** that cursor is presented for a different thread
- **THEN** the request is rejected with the invalid-cursor error before any
  provider call

#### Scenario: TC-12 A cursor bound to another operation is rejected

- **GIVEN** a `poll_threads` cursor
- **WHEN** it is presented to `poll_messages`, or the reverse
- **THEN** the request is rejected with the invalid-cursor error before any
  provider call

### Requirement: The owner index is a trusted local projection with explicit provenance

The owner index SHALL map each observed thread identity to exactly one configured
instance identity plus its incarnation, a provenance value, and a monotonic
observation sequence. Provenance SHALL be limited to trusted Iris-controlled
observations: provider listing results returned to the server's own acquisition
path, normalized ingest batches that name an instance, and explicit
operator-configured instance enumeration. The index SHALL NOT take provenance from
cursor contents, thread or message identifiers, request parameters, or a provider
call performed during continuation validation. Creation SHALL be idempotent; an
observation that changes an owner SHALL replace the record and advance its
sequence; removal of a configured instance SHALL retire that instance's records in
the same acquisition epoch.

#### Scenario: TC-13 A thread is recorded on first trusted observation

- **GIVEN** an empty index and a server listing that returns a thread from one
  configured instance
- **WHEN** the observation is applied
- **THEN** exactly one record exists for that thread with that instance,
  its incarnation, the observation provenance and a monotonic sequence
- **AND** applying the same observation again does not create a second record

#### Scenario: TC-14 A trusted owner change replaces the record

- **GIVEN** an existing record for a thread
- **WHEN** a later trusted observation reports the same thread under a different
  configured instance
- **THEN** the record is replaced with the new instance and incarnation
- **AND** the sequence advances
- **AND** continuations bound to the previous instance are rejected before any
  provider call

#### Scenario: TC-15 Removing an instance retires its records

- **GIVEN** records owned by a configured instance
- **WHEN** that instance is disabled or removed from configuration
- **THEN** its records are retired in the same acquisition epoch
- **AND** continuations bound to that instance are rejected before any provider
  call with the retired-instance error

### Requirement: Cold start, restart, and incomplete acquisition fail closed

When the index is empty, uninitialized, or not yet covering the requested thread
space, continuations SHALL be rejected with the incomplete-index error and no
provider call SHALL occur; bootstrap (a request without a cursor) SHALL remain
available and SHALL NOT invent ownership. A restart SHALL resume from the retained
durable index and its coverage epoch when that state survives, and SHALL behave as
a cold start when it does not. The implementation SHALL NOT silently rebuild the
index from provider I/O while validating a continuation.

#### Scenario: TC-16 A cold start rejects continuations until acquisition completes

- **GIVEN** a freshly started process with no retained index
- **WHEN** a continuation is validated before the first acquisition completes
- **THEN** the request is rejected with the incomplete-index error
- **AND** zero provider calls occur
- **AND** a bootstrap request still returns the frozen change's checkpoint

#### Scenario: TC-17 A restart with a retained index resumes validation

- **GIVEN** a durable index with a recorded coverage epoch
- **WHEN** the process restarts and a continuation is validated at that epoch
- **THEN** validation uses the retained records without any discovery call
- **AND** the page read proceeds normally after validation

#### Scenario: TC-18 A restart with incomplete acquisition fails closed

- **GIVEN** a restart whose acquisition is partial or whose coverage epoch cannot
  be established
- **WHEN** a continuation is validated
- **THEN** the request is rejected with the incomplete-index error
- **AND** no provider call is used to complete the acquisition during validation

### Requirement: Shared-process surfaces read one authoritative owner view

All surfaces hosted in one process, and all local processes sharing one data root,
SHALL read one authoritative owner index through a shared, locking-backed view.
Process-local caching SHALL be permitted only when it is validated against the
authoritative coverage epoch; a stale or divergent cache SHALL fail closed with
the incomplete-index error and SHALL NOT fall back to provider I/O.

#### Scenario: TC-19 Concurrent surfaces agree on one owner view

- **GIVEN** HTTP, direct CLI, and local MCP activity against one data root
- **WHEN** the index is updated by acquisition
- **THEN** every surface observes the update at the same coverage epoch
- **AND** a surface whose cache predates the epoch fails closed rather than
  performing provider discovery

### Requirement: Ambiguous or colliding owners are never resolved by provider I/O

When two configured instances report the same thread identity, or when trusted
observations disagree without a superseding observation, the index SHALL record
the ambiguity and `poll_messages` SHALL reject continuations for that thread with
the ambiguous-owner error before any provider call. Distinct thread identities
SHALL remain collision-isolated regardless of identifier construction. Resolving
an ambiguity requires an explicit operator provenance recorded in the index; this
change does not grant that action, and an unresolved ambiguity never permits a
provider call.

#### Scenario: TC-20 An ambiguous owner is rejected before any provider call

- **GIVEN** two configured instances reporting the same thread identity
- **WHEN** `poll_messages` validates a continuation for that thread
- **THEN** the request is rejected with the ambiguous-owner error
- **AND** zero provider calls occur
- **AND** neither instance is chosen by fallback

#### Scenario: TC-24 Colliding identifiers remain collision-isolated

- **GIVEN** two threads whose provider-specific identifiers collide as text but
  whose Iris thread identities differ
- **WHEN** continuations are validated for each
- **THEN** each continuation resolves only its own record
- **AND** no cross-thread owner leak or provider call occurs

### Requirement: Rejections map to explicit, secret-free errors

Every rejection in this change SHALL map to one named error with a fixed
surface mapping: HTTP status and stable error code, a non-zero CLI exit with the
same code, and a JSON-RPC error with the same code on local MCP. Error text,
logs, audit records and cursor values SHALL NOT contain credential material,
principal secrets, cursor plaintext, or provider-specific identifiers. The
authorization-related errors specified here are PROPOSED surface mappings and
SHALL be reconciled with COD-493's authorization matrix during the later
implementation without changing this change's rejection ordering.

#### Scenario: TC-25 Each rejection has an explicit error mapping

- **GIVEN** the rejection set: missing credential, unknown principal, revoked
  credential, attenuated grant, invalid cursor, missing cursor key, unknown
  thread, ambiguous owner, incomplete index, and retired instance
- **WHEN** each rejection is exercised
- **THEN** each produces its named error through HTTP, CLI, and MCP with the same
  stable code
- **AND** each rejection is distinct and documented in the mapping table

#### Scenario: TC-26 Errors and audit records stay secret-free

- **GIVEN** any rejection path
- **WHEN** its error text, log line, and audit record are inspected
- **THEN** no credential value, principal secret, cursor plaintext, or
  provider-specific identifier appears
- **AND** no marker string used by the synthetic tests appears in production text

### Requirement: Empty pages and continuations preserve bindings

An empty page SHALL return the frozen change's `next_since` value derived from the
validated continuation, without changing any bound field and without provider
discovery. A continuation page SHALL be accepted only with identical principal,
operation, instance, incarnations and query bindings as the page that produced it,
and shall advance or hold the position exactly as the frozen change specifies.

#### Scenario: TC-27 An empty page retains the continuation

- **GIVEN** a fully validated continuation whose next page is empty
- **WHEN** the empty page is returned
- **THEN** the returned checkpoint remains valid for the same bindings
- **AND** the caller can continue without re-bootstrapping
- **AND** zero provider discovery calls occur beyond the page read

#### Scenario: TC-28 A continuation preserves every bound field

- **GIVEN** a page produced under one principal, operation, instance and query
- **WHEN** that page's checkpoint is presented for the next page
- **THEN** every bound field matches and validation passes
- **AND** altering any single bound field causes the invalid-cursor rejection
