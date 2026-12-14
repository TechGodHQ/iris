# HTTP OAuth Authorization Specification

Status: PROPOSED specification gate for COD-462. If approved, these
requirements bound a future, separately reviewed implementation. No runtime
behavior is changed or claimed by this change. Matrix case identifiers
`OA-01` through `OA-21` map to the synthetic acceptance matrix in
`design.md`.

## ADDED Requirements

### Requirement: Roles, assets, and trust boundaries are explicit and preserve the single-deployment ownership model

An OAuth implementation SHALL document the resource server, authorization
server, browser/public client, local CLI/MCP, and headless caller as
distinct roles with explicit assets, trust boundaries, and failure modes.
It SHALL state its assumptions and unsupported cases. Iris today is a
single-owner deployment; the contract SHALL NOT silently invent a general
multi-user account system, tenant isolation, per-end-user authorization, or
an administrative role model. Such a model requires its own approved scope.

#### Scenario: Unsupported multi-user identity stays unsupported

- **GIVEN** one Iris deployment serves one operator and several trusted
  local processes
- **WHEN** the proposed contract is implemented
- **THEN** the role and trust-boundary document names that assumption
- **AND** it does not claim per-end-user accounts, tenant isolation, or
  delegated administration
- **AND** adding those capabilities requires a separate approved change

### Requirement: The interactive browser client uses authorization code with PKCE S256 and nothing weaker

The proposed browser flow SHALL use `response_type=code` with PKCE
`code_challenge_method=S256`. Public clients SHALL send a transaction-
specific `code_challenge`; the authorization server SHALL require and
verify the matching `code_verifier` before issuing tokens. Authorization
codes SHALL be single-use, bound to the client, redirect URI, and PKCE
verifier, and SHALL expire within 600 seconds. The implicit grant,
response types that place access tokens in the authorization response, and
the resource-owner-password grant SHALL NOT be supported.

#### Scenario: OA-11 public client without PKCE is rejected

- **GIVEN** a registered public browser client
- **WHEN** its authorization request omits `code_challenge`
- **THEN** the authorization endpoint rejects the request with
  `invalid_request`
- **AND** no authorization code is issued

#### Scenario: OA-12 PKCE verifier mismatch and code replay are rejected

- **GIVEN** an authorization code was issued for a PKCE challenge
- **WHEN** a token request presents a wrong verifier, or the same code is
  redeemed twice
- **THEN** the token endpoint rejects it with `invalid_grant`
- **AND** no access token or refresh token is issued

### Requirement: Headless and local callers use a separately reviewed flow without public client secrets

A headless service or local caller SHALL obtain credentials through a
separately reviewed mechanism: the device authorization grant or
authorization code with loopback redirect for user-driven local tools, and
client credentials for a confidential service whose secret lives in a
deployment secret store. A public binary, browser bundle, or MCP tool
manifest SHALL NOT embed a client secret. The exact flow selection and
client registration SHALL be recorded in the future implementation ticket;
this specification does not select an authorization server product.

#### Scenario: No secret ships in a public artifact

- **GIVEN** the compiled CLI or the browser bundle is distributed to a
  user
- **WHEN** the caller authenticates
- **THEN** its credential path uses a public-client or user-interactive
  flow that carries no embedded client secret
- **AND** any confidential client secret is supplied from deployment
  secret storage outside the artifact

### Requirement: Access tokens are validated against exact issuer, audience, signature, and time before any operation runs

The resource server SHALL accept only access tokens that pass local
validation before the operation handler executes: an asymmetric signature
from an allowlisted algorithm, a `typ` of `at+jwt` where the JWT profile is
used, an exact `iss` match to the configured authorization server, an
`aud` value that contains the exact Iris resource identifier, a present and
unexpired `exp`, and valid `nbf`/`iat` within a bounded clock-skew allowance
of no more than 60 seconds. It SHALL reject `none` and HMAC algorithms
unless a separately reviewed confidential deployment explicitly allows an
HMAC profile, and it SHALL not accept an identity or scope claim that the
validated token does not carry.

#### Scenario: OA-01 issuer mismatch is rejected

- **GIVEN** a structurally valid token whose `iss` is not the configured
  authorization server
- **WHEN** it is presented to the Iris HTTP API
- **THEN** authentication fails with `invalid_token`
- **AND** no operation handler runs

#### Scenario: OA-02 audience mismatch is rejected

- **GIVEN** a structurally valid token whose `aud` does not contain the
  Iris resource identifier
- **WHEN** it is presented to the Iris HTTP API
- **THEN** authentication fails with `invalid_token`
- **AND** no operation handler runs

#### Scenario: OA-03 invalid signature is rejected

- **GIVEN** a token signed by a key not present in the trusted key set, or
  a token whose signature fails verification
- **WHEN** it is presented to the Iris HTTP API
- **THEN** authentication fails with `invalid_token`
- **AND** the failure is recorded without leaking token material

#### Scenario: OA-04 expired token is rejected

- **GIVEN** a correctly signed token whose `exp` is earlier than the
  server clock minus the allowed skew
- **WHEN** it is presented to the Iris HTTP API
- **THEN** authentication fails with `invalid_token`
- **AND** no operation handler runs

#### Scenario: OA-05 not-yet-valid token is rejected

- **GIVEN** a correctly signed token whose `nbf` or `iat` is later than
  the server clock plus the allowed skew
- **WHEN** it is presented to the Iris HTTP API
- **THEN** authentication fails with `invalid_token`
- **AND** no operation handler runs

### Requirement: Missing, malformed, or URL-borne credentials never authenticate and never silently fall back

The resource server SHALL return HTTP 401 with an RFC 6750
`WWW-Authenticate` challenge when credentials are absent, malformed, use an
unsupported scheme, or fail validation. It SHALL NOT read an access token
from a query string, fragment, path segment, cookie, or body field and
treat it as authenticated. When an explicit OAuth-only mode is configured,
it SHALL NOT fall back to the static bearer. Error bodies and challenges
SHALL use stable machine-readable codes without echoing credential
material.

#### Scenario: OA-06 missing credentials are challenged

- **GIVEN** an OAuth-enabled deployment
- **WHEN** a protected request has no `Authorization` header
- **THEN** the response is 401 with a Bearer challenge and
  `error="invalid_token"`
- **AND** no operation handler runs

#### Scenario: OA-07 malformed or non-Bearer scheme is rejected

- **GIVEN** an OAuth-enabled deployment
- **WHEN** a protected request carries a malformed header or an
  unsupported authorization scheme
- **THEN** the response is 401 with a Bearer challenge
- **AND** no operation handler runs

#### Scenario: OA-21 query-string credentials never authenticate

- **GIVEN** a protected request has no valid `Authorization` header but
  carries `access_token` in the query string
- **WHEN** the request reaches the resource server
- **THEN** the response is 401 or a structured `invalid_request` rejection
- **AND** the query value is never treated as a credential or logged in
  clear text

### Requirement: Scopes are least-privilege and authorization boundaries are enforced per operation

The access token SHALL carry a space-delimited `scope` claim. The resource
server SHALL enforce an explicit, reviewed mapping from scopes to generated
operations and mounted routes; a token without the required scope SHALL be
denied with HTTP 403 and `error="insufficient_scope"` before side effects.
The `iris.admin` scope SHALL grant no operation while no reviewed
administrative operation exists. A scope SHALL NOT be inferred from the
client name, route, query, or provider type.

#### Scenario: OA-08 insufficient scope is denied without operation execution

- **GIVEN** a valid token with `iris.messages.read` only
- **WHEN** it calls `send_message`
- **THEN** the response is 403 with `error="insufficient_scope"` naming the
  required scope
- **AND** no provider send, audit write, or durable mutation occurs

### Requirement: Authorization requests enforce redirect, state, and issuer integrity

The authorization endpoint SHALL compare redirect URIs using exact string
matching, permitting a dynamic loopback port only for native clients as
RFC 8252 permits. It SHALL require a single-use `state` value, SHALL bind
authorization codes to the client and redirect URI, and SHALL include the
authorization server identity (`iss`) in the response as RFC 9207
describes. It SHALL reject open redirectors, unregistered redirect URIs,
and fragmented response modes that would place credentials in a URL
fragment.

#### Scenario: OA-09 redirect URI mismatch is rejected without redirect

- **GIVEN** a registered client sends an unregistered or non-exact
  `redirect_uri`
- **WHEN** the authorization endpoint evaluates the request
- **THEN** it returns an error response without redirecting to the
  supplied URI
- **AND** no authorization code is issued

#### Scenario: OA-10 state mismatch or replay is rejected

- **GIVEN** the client started an authorization transaction with a
  one-time state value
- **WHEN** the response carries a different state, or the same response is
  replayed
- **THEN** the client rejects the transaction and does not redeem the code
- **AND** no token is accepted into the client session

### Requirement: Refresh, rotation, and revocation have bounded, fail-closed semantics

A refresh token issued to a public client SHALL be rotated on every use or
sender-constrained; reuse of a rotated token SHALL be treated as a family
compromise and SHALL revoke the family. A revocation endpoint SHALL accept
the RFC 7009 request shape and SHALL make revocation effective at the
resource server within a documented bound. Where a revocation denylist is
deployed, its maximum staleness SHALL be no more than 60 seconds; where it
is not deployed, the bound SHALL be the access-token lifetime. An
unavailable revocation dependency SHALL fail closed for refresh use and
SHALL not extend token validity.

#### Scenario: OA-13 refresh rotation reuse revokes the family

- **GIVEN** a public client redeemed refresh token R1 and received R2
- **WHEN** R1 is replayed against the token endpoint
- **THEN** the endpoint rejects the request with `invalid_grant`
- **AND** the whole refresh family, including R2, is revoked
- **AND** no new access token is issued

#### Scenario: OA-14 revocation takes effect within the stated bound

- **GIVEN** an access token and its refresh token are revoked
- **WHEN** the revocation bound has elapsed
- **THEN** the access token is rejected at the resource server
- **AND** the refresh token can no longer mint a new access token

### Requirement: Metadata and signing-key retrieval is bounded, cached, and fail-closed

An implementation SHALL obtain authorization-server metadata from RFC 8414
`/.well-known/oauth-authorization-server` over HTTPS and SHALL require the
returned `issuer` to exactly equal the configured issuer. Signing keys
SHALL be fetched only from the metadata `jwks_uri` over HTTPS. Metadata and
key caches SHALL have a maximum TTL of 300 seconds, SHALL coalesce
concurrent refreshes, and SHALL limit an unknown-key refetch to one attempt
per 30 seconds. A stale cached key MAY be used only within a 60-second
grace window for a key that was previously validated. When discovery or
key retrieval is unavailable and no valid cached key applies, protected
requests SHALL fail closed with HTTP 503 and a stable
`authorization_service_unavailable` code; they SHALL NOT degrade to the
static bearer.

#### Scenario: OA-15 signing-key rotation accepts the new key and rejects the retired key

- **GIVEN** the authorization server rotates its signing key and publishes
  the new key at the same JWKS URI
- **WHEN** a token signed by the new key is presented after a bounded
  refetch
- **THEN** validation succeeds with the new key
- **AND** a token signed by the retired key is rejected once the cache
  grace has elapsed

#### Scenario: OA-16 discovery or JWKS outage fails closed

- **GIVEN** the configured metadata or JWKS endpoint is unavailable and no
  valid cached key exists
- **WHEN** a protected request arrives
- **THEN** the response is 503 with `authorization_service_unavailable`
- **AND** it does not authenticate through the static bearer or an
  unverified token

### Requirement: Client token storage and diagnostics exclude secret leakage

A browser/public client SHALL keep access and refresh tokens in memory by
default and SHALL NOT persist them in `localStorage`, `sessionStorage`,
IndexedDB, cookies, or URL state unless a separately reviewed persistence
policy is approved. A CLI or MCP caller SHALL reference tokens from an OS
keyring or a permission-restricted file, not a command-line argument or
shell history. Logout SHALL revoke where supported and clear local state.
Logs, traces, error bodies, crash diagnostics, and referrers SHALL NOT
contain authorization codes, verifiers, access tokens, refresh tokens,
`Authorization` headers, or `DPoP` proofs; redaction SHALL be tested, not
assumed.

#### Scenario: OA-17 diagnostics never expose secrets

- **GIVEN** a synthetic token, code, and verifier with recognizable marker
  strings
- **WHEN** validation fails and a structured error, audit record, and
  debug log are produced
- **THEN** none of the marker strings appears in any output
- **AND** the client-visible error identifies only the stable error code
  and a secret-safe description

### Requirement: OAuth is additive, explicitly enabled, and compatible with the static-bearer transition

OAuth SHALL be disabled by default and SHALL require explicit deployment
configuration to enable. The existing `IRIS_API_TOKEN` path SHALL remain
available until a separate migration decision retires it; an explicit
dual-accept mode MAY exist during migration, but a single request SHALL be
evaluated under exactly one declared mode and an OAuth-only mode SHALL NOT
silently fall back to the static bearer. `/health` SHALL remain
unauthenticated. The `/ingest` source-secret boundary SHALL remain separate
and SHALL NOT be treated as exempt or satisfied merely because OAuth is
enabled; its composition with the general gate is COD-493's scope.
Rollback SHALL be configuration-only: disabling OAuth restores the prior
static-bearer behavior without deleting data.

#### Scenario: OA-18 static bearer and OAuth coexistence and rollback are explicit

- **GIVEN** a deployment enables the transition mode or OAuth-only mode
  by explicit configuration
- **WHEN** synthetic requests are evaluated under each declared mode and
  the mode is then rolled back by configuration
- **THEN** each mode accepts or rejects exactly its declared credential
  class
- **AND** `/health` remains unauthenticated in every mode
- **AND** `/ingest` still requires its configured source secret
- **AND** rollback restores static-bearer behavior without data loss

### Requirement: Generated surfaces share one authorization decision path and no bespoke surface is added

HTTP, the compiled CLI, and MCP SHALL obtain and present credentials
through reviewed shared logic and SHALL enforce the same authorization
decision for the same operation. Any new public operation or error schema
SHALL be declared once in `api/operations.yaml` and projected through
Hydra; a provider name SHALL NOT appear in a generated operation, route, or
authorization type. Browser SSE SHALL use a header-capable streaming path
(for example fetch with `Accept: text/event-stream`) and SHALL NOT depend
on `EventSource` URL credentials; reconnects SHALL present a current
access token. A missing generator capability SHALL be resolved through a
compliant Linear handoff, not a handwritten parallel surface.

#### Scenario: OA-19 HTTP, CLI, and MCP report the same authorization decision

- **GIVEN** the same synthetic token, scope set, and operation
- **WHEN** the operation is invoked through generated HTTP, the compiled
  CLI, and MCP
- **THEN** each surface produces the same allow or deny decision and the
  same stable error code on denial
- **AND** no surface bypasses the shared principal check

#### Scenario: OA-20 SSE reconnect carries a current header credential

- **GIVEN** an authenticated SSE stream whose client access token rotates
  or expires
- **WHEN** the browser client reconnects
- **THEN** it presents the current access token in an `Authorization`
  header over the streaming request
- **AND** no access token appears in the stream URL or query string
- **AND** an expired or revoked token causes a documented reconnect
  failure rather than an invisible unauthenticated stream

### Requirement: Acceptance evidence is named, synthetic, and mandatory before any rollout

The implementation SHALL execute the synthetic acceptance matrix named in
`design.md` (`OA-01` through `OA-21`) with deterministic fixtures and
without production credentials, live sends, live browser probes, or
production network access. Each case SHALL record its command or
procedure, expected outcome, actual output, and exit status. A missing,
skipped, or unavailable case SHALL be reported as unverified and SHALL
block rollout; it SHALL NOT be replaced by a fabricated pass.

#### Scenario: Matrix completeness governs rollout

- **GIVEN** the future implementation ticket prepares a rollout
- **WHEN** any matrix case is missing, unexecuted, or failing
- **THEN** the rollout gate records the exact missing evidence
- **AND** the rollout does not proceed

### Requirement: This change remains a proposal and claims no runtime behavior

This specification change SHALL be reviewed as a PROPOSED contract only.
Merging or approving it SHALL NOT implement OAuth, select an authorization
server product, choose a credential or key policy, alter runtime
configuration, or authorize deployment. Implementation SHALL remain gated
by the dependency-ordered tasks in `tasks.md` and by a separate,
explicitly authorized implementation and rollout decision.

#### Scenario: Nothing in the change claims runtime completion

- **GIVEN** this specification-only change is reviewed and merged
- **WHEN** its status is read
- **THEN** it states that OAuth is not implemented and the static bearer
  remains the current behavior
- **AND** implementation and rollout still require separate authorization
