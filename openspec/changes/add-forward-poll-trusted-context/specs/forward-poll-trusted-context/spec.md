# Forward Poll Trusted Context Specification

Status: PROPOSED specification gate for IRIS-89. If approved, these requirements
bound a future, separately reviewed implementation. No runtime behavior is changed
or claimed by this change. Matrix case identifiers `TC-01` through `TC-39` map to
the synthetic acceptance matrix in `design.md`; the ratified R1-R8 and F01-F18
trace tables also live in `design.md`.

The frozen sibling change `openspec/changes/add-forward-poll-cursors/` remains the
authority for the polling operations, page shapes, cursor encoding and its four
stable cursor/capability outcomes (`invalid_forward_cursor`,
`forward_cursor_auth_unavailable`, `forward_cursor_epoch_changed`,
`forward_poll_unsupported`). This change supplies the principal binding and the
trusted owner index that the frozen change presumes. It does not restate cursor
cryptography, token format, issuance, revocation or scope composition, which
belong to the frozen change and to COD-493 respectively.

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
it SHALL NOT return a default principal when a credential is absent. Direct CLI
and local MCP supply the presented credential through the protected launcher and
session contract; resolution itself SHALL NOT read ambient environment variables or
shared process state. In-process credential resolution belongs to the later
implementation; provisioned credentials, their format, issuance and revocation
remain COD-493's contract.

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
incomplete index, an uncovered candidate, or an ambiguous index entry SHALL NOT be
repaired by listing provider threads or by any other provider call. Provider calls
are permitted only after a continuation has been fully validated, and only for the
operation's intended page read. The frozen sibling's permitted post-validation
minimal mailbox metadata read to compare UIDVALIDITY
(`add-forward-poll-cursors/specs/forward-poll-cursors/spec.md:35`,
`add-forward-poll-cursors/design.md:23`) is permitted, sits outside this change's
zero-I/O validation path, and may return `forward_cursor_epoch_changed` before any
source listing.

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

The owner index SHALL map each observed thread identity to one record carrying an
ordered candidate set, a monotonic record sequence, a coverage epoch and a state of
candidate, resolved, ambiguous or retired. Each candidate SHALL carry the configured
instance identity, its incarnation, a provenance value, the observation sequence and
the acquisition epoch that produced or last confirmed it. Provenance SHALL be
limited to trusted Iris-controlled observations: provider listing results returned
to the server's own acquisition path, normalized ingest batches that name an
instance, and explicit operator-configured instance enumeration. The index SHALL NOT
take provenance from cursor contents, thread or message identifiers, request
parameters, or a provider call performed during continuation validation. Creation
SHALL be idempotent; a later trusted observation for a different instance SHALL be
merged into the candidate set and advance the sequence, and the earlier candidate
SHALL be preserved rather than silently replaced. Removal of a configured instance
SHALL retire that instance's records in the same acquisition epoch.

#### Scenario: TC-13 A thread is recorded as a candidate on first trusted observation

- **GIVEN** an empty index and a server listing that returns a thread from one
  configured instance
- **WHEN** the observation is applied
- **THEN** exactly one candidate record exists for that thread with that instance,
  its incarnation, the observation provenance and a monotonic sequence
- **AND** the record state is candidate, not resolved, until a closed-world
  coverage certificate covers the enabled-instance universe at its coverage epoch
- **AND** applying the same observation again does not create a second candidate

#### Scenario: TC-14 A trusted owner change merges the candidate set

- **GIVEN** an existing record for a thread
- **WHEN** a later trusted observation reports the same thread under a different
  configured instance
- **THEN** a second candidate is merged into the record and the sequence advances
- **AND** the previous candidate is preserved, and the record remains candidate or
  ambiguous unless a certificate-backed resolution in TC-29 applies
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
space at a known acquisition epoch, continuations SHALL be rejected with the
incomplete-index error and no provider call SHALL occur; bootstrap (a request
without a cursor) SHALL remain available and SHALL NOT invent ownership. A restart
SHALL resume from the retained durable index and its coverage epoch when that state
survives, and SHALL behave as a cold start when it does not. The implementation
SHALL NOT silently rebuild the index from provider I/O while validating a
continuation.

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
SHALL read one authoritative owner index through a shared, locking-backed view, with
one generation-checked publication of policy, keyring, instance and registry state.
Process-local caching SHALL be permitted only when it is validated against the
authoritative coverage epoch and generation; a stale or divergent cache SHALL fail
closed with the incomplete-index error and SHALL NOT fall back to provider I/O.

#### Scenario: TC-19 Concurrent surfaces agree on one owner view

- **GIVEN** HTTP, direct CLI, and local MCP activity against one data root
- **WHEN** the index is updated by acquisition
- **THEN** every surface observes the update at the same coverage epoch
- **AND** a surface whose cache predates the epoch fails closed rather than
  performing provider discovery

### Requirement: Ambiguous or colliding owners are never resolved by provider I/O

When two configured instances report the same thread identity, or when trusted
observations disagree without a superseding closed-world certificate, the index
SHALL record the ambiguity and `poll_messages` SHALL reject continuations for that
thread with the ambiguous-owner error before any provider call. Distinct thread
identities SHALL remain collision-isolated regardless of identifier construction.
Resolving an ambiguity requires an explicit operator provenance recorded in the
index or a later certificate that covers the enabled-instance universe and shows
exactly one reporting instance; a certificate SHALL fence resolution without
erasing the conflicting candidates. This change does not grant the operator action,
and an unresolved ambiguity never permits a provider call.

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

Every rejection in this change SHALL map to one named error with a fixed surface
mapping: an HTTP status and stable error code, a non-zero CLI exit with the same
code, and — on local MCP for an admitted call — a failed tool result
(`isError: true`) carrying the stable `{"error":"<code>"}` JSON as its text
content. Known-tool domain, cursor, capability and context failures SHALL use that
failed-tool-result shape; protocol errors (malformed JSON-RPC, unknown tool, invalid
call envelope) SHALL remain distinct protocol-level failures and SHALL NOT carry a
domain stable code. A session or startup admission failure SHALL be reported as a
separate documented startup failure, never as a successful tool result. Error text,
logs, audit records and cursor values SHALL NOT contain credential material,
principal secrets, cursor plaintext, or provider-specific identifiers. The
authorization-related errors specified here are PROPOSED surface mappings and
SHALL be reconciled with COD-493's authorization matrix during the later
implementation without changing this change's rejection ordering.

#### Scenario: TC-25 Each rejection has an explicit error mapping

- **GIVEN** the rejection set: missing credential, unknown principal, revoked
  credential, attenuated grant, invalid cursor, missing cursor key, unknown
  thread, ambiguous owner, insufficient owner coverage, incomplete index, retired
  instance, cursor epoch changed, and unsupported polling capability
- **WHEN** each rejection is exercised
- **THEN** each produces its named error through HTTP, CLI, and MCP with the same
  stable code
- **AND** each MCP failure for an admitted known-tool call is a failed tool result
  with the stable code as JSON text, and protocol errors never carry that code
- **AND** each rejection is distinct and documented in the mapping table

#### Scenario: TC-26 Errors and audit records stay secret-free

- **GIVEN** any rejection path
- **WHEN** its error text, log line, and audit record are inspected
- **THEN** no credential value, principal secret, cursor plaintext, or
  provider-specific identifier appears
- **AND** no marker string used by the synthetic tests appears in production text
- **AND** protocol errors and session admission failures carry no domain stable
  code, principal identity or cursor material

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

### Requirement: Generated HTTP surfaces admit the resolved principal through an explicit opt-in request context

The Hydra-generated HTTP surface SHALL admit the resolved principal to a handler
only through an explicit opt-in, consumer-owned request-context seam consisting of
a typed separate dispatch argument and a typed rejection path mapped by the
consumer. The extractor SHALL take the context from request parts before any
body-consuming extractor or provider work. No principal or identity SHALL be
deserialized from public JSON, inferred from operation names, read hints or paths,
or read from shared process state such as application state, task-local or global
storage, or tool manifests. The opt-in SHALL declare its scope (project-wide or an
explicit operation set) and its mixed legacy/new coexistence: non-opted-in
operations and legacy requests SHALL keep byte-identical outputs, a missing context
for a protected new operation SHALL take the unavailable rejection path without
dispatch, and a legacy context SHALL NOT authorize new polling. The Hydra-side
capability SHALL be delivered as a separate bounded dependency in TechGodHQ/hydra
with its own ticket, current-scope five-check gate and independent countersign,
ordered before the per-surface authentication adapters and generated poll wiring;
this change authorizes no change, release or repin in that repository.

#### Scenario: TC-31 Two simultaneous requests keep distinct request contexts

- **GIVEN** two simultaneous generated HTTP requests authenticated as different principals
- **WHEN** both handlers dispatch through the opt-in request-context seam
- **THEN** each handler receives only its own typed request context
- **AND** neither request observes the other's principal or bound query values
- **AND** each request dispatches the generated operation exactly once

#### Scenario: TC-32 Missing or rejected context extraction dispatches nothing

- **GIVEN** a protected generated operation whose context extractor is absent,
  rejects the request, or receives identity-shaped values in public JSON, a path,
  or an operation name
- **WHEN** the request is processed
- **THEN** the seam returns the consumer-mapped typed rejection before any
  body-consuming extractor or provider work
- **AND** zero handler dispatches and zero provider calls occur
- **AND** no identity is accepted from those public or inferred sources

#### Scenario: TC-33 Mixed legacy and opt-in coexistence stays byte-identical

- **GIVEN** legacy consumers and new opt-in consumers of the same generated surface
- **WHEN** non-opted-in operations and legacy requests are served alongside
  protected new operations
- **THEN** non-opted-in outputs remain byte-identical to the pre-seam outputs
- **AND** a protected new operation without trusted context takes the unavailable
  path without dispatch
- **AND** a legacy context never authorizes new polling

### Requirement: A protected launcher authenticates the launched service and its session

A protected launcher SHALL authorize a specific service invocation, explicitly
supply its presented credential, verify that credential against independently
protected deployment policy, and bind exclusively controlled input/output
descriptors to the service. Direct CLI proof SHALL be per invocation. Stdio proof
SHALL be per launched session, with active-record checks on every admitted
`tools/call`. The launcher SHALL NOT expose a credentialed session or auto-open an
ambient reader credential for arbitrary untrusted controllers; bare principal
configuration SHALL remain ineligible. Shared controllers deliberately share the
launched service authority; the session principal SHALL NOT be switchable through a
tool payload, and the launcher SHALL NOT claim to distinguish the controllers'
end-user identities. Credential expiry and revocation SHALL be re-checked between
calls, and relocation or relaunch SHALL be treated as an identity change. A
reader-bound launcher or session SHALL NOT omit or corrupt its credential to obtain
legacy local authority; protected new polling SHALL always require trusted context
even when the deployment-wide legacy token is unset; a legacy credential SHALL
never become a principal; and a recognized new credential denied at one route
SHALL NOT be retried as a legacy, global or ingest credential. Existing
trusted-user local commands remain outside this service boundary, not a reader
escape hatch.

#### Scenario: TC-34 The launcher supplies and verifies the presented credential

- **GIVEN** a protected launcher and a service invocation
- **WHEN** the direct CLI or stdio service starts
- **THEN** the launcher supplies the presented credential and verifies it against
  independently protected deployment policy
- **AND** CLI proof is per invocation, while stdio proof is per launched session
  with active-record checks on every admitted call
- **AND** exclusively controlled descriptors are bound and bare principal
  configuration is rejected

#### Scenario: TC-35 Expiry, revocation, and relaunch between calls fail closed

- **GIVEN** a launched session whose credential expires or is revoked, or which is
  relocated and relaunched
- **WHEN** a later admitted call is made
- **THEN** the call is rejected on the failed credential or identity change before
  cursor parsing or provider work
- **AND** the session does not continue under the previous identity
- **AND** no legacy or ambient credential is substituted

#### Scenario: TC-36 Two controllers of one session cannot switch the principal

- **GIVEN** two controllers of one launched stdio session
- **WHEN** they issue admitted calls, including a call carrying an
  identity-shaped tool payload
- **THEN** both calls operate under the session's launched service authority
- **AND** the principal cannot be switched or attenuated through the tool payload
- **AND** no claim is made to distinguish the controllers' end-user identities

#### Scenario: TC-37 No downgrade from reader authority to legacy authority

- **GIVEN** a reader-bound launcher or session and the legacy local modes
- **WHEN** the reader credential is omitted, corrupted, denied at one route, or
  a legacy credential is presented
- **THEN** the reader cannot obtain legacy local authority, global authority or
  ingest authority
- **AND** the legacy credential never becomes a principal for new polling
- **AND** a denied new credential is never retried as a legacy, global or ingest
  credential

### Requirement: Unique ownership resolves only from a closed-world coverage certificate

The owner index SHALL treat a record created from one trusted observation as a
candidate, not as uniquely resolved ownership. Unique resolution SHALL require a
closed-world coverage certificate published for the record's coverage epoch that
attests every enabled configured instance at that epoch was completely covered by
the acquisition. One observation, a bounded list, one authorized instance or an
ingest row SHALL NOT constitute a certificate. A record whose candidate set has
exactly one instance but whose coverage is not certified SHALL remain a candidate,
and `poll_messages` SHALL reject its continuations with the coverage-insufficient
error, distinct from the ambiguous-owner error used for two or more conflicting
candidates. A certificate that covers the enabled-instance universe and shows
exactly one instance reporting the thread SHALL promote the record to resolved at
the certifying epoch; a certificate SHALL fence resolution without erasing
conflicting candidates, and registry loss or rebind SHALL invalidate previous
authority. An operator exclusive-owner assertion is labelled trust, not exhaustive
upstream observation, and unavailable remains the honest answer when uniqueness
cannot be established.

#### Scenario: TC-29 A closed-world certificate resolves a unique owner

- **GIVEN** a candidate record for a thread and a closed-world coverage certificate
  for its coverage epoch that shows exactly one instance reporting that thread
- **WHEN** the certificate is applied and a continuation is validated
- **THEN** the record becomes resolved to that instance and the certifying epoch
- **AND** the continuation passes the owner stage without any provider call
- **AND** the page read proceeds only after full validation

#### Scenario: TC-30 Insufficient coverage is rejected distinctly from ambiguity

- **GIVEN** a single-candidate record whose coverage epoch has no closed-world
  certificate over the enabled-instance universe
- **WHEN** `poll_messages` validates a continuation for that thread
- **THEN** the request is rejected with the coverage-insufficient error before any
  provider call
- **AND** the rejection is distinct from the ambiguous-owner error
- **AND** no instance is chosen by fallback or by provider discovery

### Requirement: Reader grants carry an acquisition and effects contract

Reader grants SHALL authorize only explicitly scoped normalized reads and SHALL
NOT authorize send, ingest, flag or mark-read mutation, delete, subscription,
attachment-content acquisition/fetch/storage, or administration. Provider adapters
used by a reader SHALL avoid those effects; current hydration implementations are
not automatically eligible, and until a compliant adapter exists the affected
reader operation SHALL be unavailable rather than falling back to legacy
acquisition. An operation, instance or thread grant SHALL be enforced before broader
content acquisition; post-fetch filtering of a mailbox-wide body window is not an
exact-thread acquisition boundary. If a provider cannot honor a requested
attenuation without fetching outside it, that operation/scope combination SHALL
remain unavailable and SHALL NOT be widened or downgraded silently. A normal
successful-read operational audit, if required, SHALL be separately bounded
service-owned metadata, never caller ingest authority or a license to persist
attachment or message content. Rejected calls SHALL perform no provider or
domain-store work; protected control-plane reads needed to authenticate and resolve
authority are not counted as forbidden provider I/O. Acquisition spies, not only
public-return-value assertions, SHALL prove no fetch, attachment persistence or
upstream mutation for denied resources and no mutation or attachment acquisition on
allowed reader calls.

#### Scenario: TC-38 Denied reader resources produce no acquisition effects

- **GIVEN** acquisition spies around every provider adapter and a reader credential
- **WHEN** the reader attempts send, ingest, mutation, subscription, administration
  or attachment-content access, including a thread-restricted read a provider
  cannot honor exactly
- **THEN** each attempt is rejected before broader content acquisition
- **AND** the spies record no fetch, no attachment persistence and no upstream
  mutation for the denied resources
- **AND** the affected operation remains unavailable rather than widening scope

#### Scenario: TC-39 Allowed reader calls perform no mutation or attachment acquisition

- **GIVEN** acquisition spies around every provider adapter and an allowed reader
  operation
- **WHEN** the allowed list, poll or discovery call completes
- **THEN** the spies record no upstream mutation and no attachment-content
  acquisition or storage
- **AND** current hydration is not automatically used as the reader adapter
- **AND** a missing compliant adapter makes the operation unavailable rather than
  falling back to legacy acquisition
