# Design: HTTP OAuth Authorization Contract

## Status and frozen-artifact rule

This document is a PROPOSED specification gate for COD-462. It changes no
runtime behavior, generated artifact, public route, CLI command, MCP tool,
storage state, dependency, workflow, or deployment. The four files in this
directory are the only intended diff for this documentation-only slice.

The following artifacts remain frozen and authoritative for their own
scopes:

- `add-ingested-inbox/*` for the existing ingest foundation;
- `add-forward-poll-cursors/*` for provider forward-poll security;
- `add-retained-history/*` and `add-outbound-history/*` for the retained
  reader/producer contracts;
- `add-sse-replay-cursors/*` for bounded live replay.

This change does not rewrite or reopen them. It adds a PROPOSED HTTP
authorization contract that a future implementation ticket may consume
only after review.

## Verified baseline

Read-only inspection at `origin/main`
`bf8d58e6676f0b8be0c02fc32791cf0d9c49ea00`:

- `crates/iris-server/src/app.rs` holds an optional
  `api_token: Option<Arc<str>>` static general-API bearer.
- `crates/iris-server/src/routes.rs` binds generated routes and SSE before
  applying the global gate; the gate exempts `/health`, compares the
  configured bearer, and otherwise passes requests when no general token is
  configured.
- The same file checks a separate per-source ingest secret on `/ingest`
  before JSON extraction reaches the generated handler.
- `openspec/changes` has no `add-http-oauth` directory. This change is the
  first OAuth-authorization artifact for Iris.
- `crates/iris-server/src/routes.rs` currently emits
  `{"error": "<description>"}` for the general gate. Any richer OAuth
  error schema is a future generated-contract change; this design marks it
  PROPOSED rather than assuming it exists.

The strongest claim this document can make is that the above source and
absence were read at the stated commit. Runtime behavior, deployed
configuration, and consumer versions are not independently verified here.

## Actors, assets, and trust boundaries

### Actors

- **Resource owner / operator (Shiv):** the single deployment owner who
  configures providers, holds deployment secrets, and authorizes clients.
  This contract does not create additional resource owners.
- **Resource server:** the Iris HTTP process, including generated HTTP
  operations, `/providers`, `/status`, attachment content, `/ingest`, and
  the SSE stream. It enforces authorization and owns message data.
- **Authorization server (AS):** the OAuth authority that authenticates
  the resource owner or a confidential client and issues tokens. Its
  product, hosting model, key custody, and registration process are
  reserved decisions (R1, R5); this design assumes only standards-based
  metadata and JWKS endpoints.
- **Browser/public client:** the browser-first Iris consumer (for example
  the separately reviewed `@techgod/iris-client` package) executed in a
  browser without a confidential secret.
- **Local CLI:** the compiled Iris CLI running on an operator machine.
- **MCP host:** a stdio or HTTP MCP integration exposing Iris operations
  to an agent runtime.
- **Headless caller:** a service or script (for example an operations
  bridge or scheduled agent) that calls Iris without a human present.
- **Network attacker:** any party on the path between client, AS, and
  resource server, including attackers who can read authorization
  requests/responses as in RFC 9700's attacker model.

### Assets

- message bodies, thread/contact metadata, attachment bytes, and audit
  records;
- the capability to send messages through configured providers;
- the capability to ingest normalized batches;
- provider secrets and deployment configuration (never exposed to
  clients);
- availability of the HTTP API and stream.

### Trust boundaries

1. Browser origin ↔ Iris HTTP over TLS, potentially through a reverse
   proxy.
2. Iris HTTP loopback ↔ local reverse proxy or same-host caller.
3. CLI/MCP process ↔ OS keyring or permission-restricted token file.
4. AS metadata/JWKS ↔ Iris resource server over HTTPS.
5. Ingest producers ↔ `/ingest` source-secret boundary (COD-493), which is
   separate from the general API gate.
6. Operator deployment configuration ↔ process environment/secret store.

## Threat model and failure modes

The contract is evaluated against RFC 9700's web/network attacker model.
Unsupported attackers or deployment assumptions are named rather than
silently ignored.

| ID | Threat or failure | Required disposition in this contract |
| --- | --- | --- |
| TH-01 | Stolen bearer replayed by another party | Short expiry, optional sender-constraining (DPoP), bounded revocation; no eternal shared token. |
| TH-02 | Token leaked through URLs, logs, traces, or referrers | Credentials only in headers; strict redaction; no query-string or fragment credentials. |
| TH-03 | Authorization-code interception for a public client | Authorization code plus PKCE S256; single-use codes bound to client and redirect. |
| TH-04 | Redirect manipulation or open redirect | Exact registered redirect matching (loopback port exception per RFC 8252); no forwarding to supplied URIs. |
| TH-05 | CSRF or state fixation on the redirect | One-time, high-entropy `state`; PKCE or state protects the transaction. |
| TH-06 | Mix-up attack against multiple authorization servers | Exact `iss` response parameter (RFC 9207) and exact issuer configuration. |
| TH-07 | Token from another resource server treated as valid | Exact `aud` check against the Iris resource identifier. |
| TH-08 | Scope escalation or operation bypass | Least-privilege scopes, explicit operation mapping, deny before side effects. |
| TH-09 | Refresh token theft or replay | Rotation or sender-constraining for public clients; reuse revokes the family. |
| TH-10 | Stale signing keys after rotation | Bounded JWKS cache, single-flight refresh, bounded unknown-key refetch. |
| TH-11 | Discovery/JWKS poisoning or outage | HTTPS-only, exact issuer validation, fail closed rather than fallback to static bearer. |
| TH-12 | Credential in query string observed by proxies/history | Never accept URL credentials; server rejects rather than authenticates. |
| TH-13 | Browser SSE workaround leaking a token in a URL | Header-capable stream path; EventSource URL credentials unsupported. |
| TH-14 | Expiry/skew bypass | Validate `exp`, `nbf`, and `iat` with a bounded skew allowance. |
| TH-15 | Misconfiguration leaves a shared bearer open | Explicit mode selection; OAuth-only mode cannot fall back; static bearer retirement is a separate decision. |
| TH-16 | Diagnostics leak codes, verifiers, or tokens | Tested redaction of all credential-bearing fields. |
| TH-17 | AS unavailable blocks all API use | Fail closed with a documented 503 and `Retry-After`; do not silently downgrade. |
| TH-18 | Single-owner deployment mistaken for multi-user IAM | Explicitly unsupported; new identity model needs its own scope. |

### Assumptions

- The resource server trusts its configured issuer and fetched TLS
  endpoints; TLS verification is not disabled.
- Typical deployments terminate TLS before Iris; a plain-HTTP remote
  deployment is not an accepted production configuration for OAuth.
- The operator remains the only resource owner in this contract.
- Browser clients are public; no confidential secret can be hidden in a
  bundle.
- Exact authorization-server product and key policy are external decisions
  (R1, R5).

### Explicitly unsupported cases

- general multi-user accounts, tenant isolation, delegated administration,
  or per-end-user data separation;
- third-party client registration or an open developer ecosystem;
- OIDC login/session management, social login, or identity federation;
- native mobile/desktop app flows beyond a future separately reviewed
  loopback/device proposal (COD-518 native clients remain deferred);
- token exchange (RFC 8693), mTLS client authentication (RFC 8705), and
  request-object/JARM extensions;
- encryption at rest (COD-543 owns that design direction);
- production credential installation, live probes, or rollout.

## Flow applicability and alternatives

All rows are PROPOSED; no product or flow is selected by this change.

| Consumer | Proposed primary flow | Alternatives considered | Why not the alternative |
| --- | --- | --- | --- |
| Browser-first `iris-clients` | Authorization code + PKCE S256 via the system browser; tokens held in memory | Implicit grant; token in query; backend-for-frontend cookie session | Implicit/query leak tokens to URLs; a BFF is a larger deployment decision beyond this contract. |
| Compiled CLI | Device authorization grant (RFC 8628) or authorization code with loopback redirect (RFC 8252) | Embedded browser; resource-owner-password; static bearer forever | Embedded browser is discouraged; ROPC exposes the owner password; static bearer is the shared secret this contract replaces. |
| MCP stdio host | Reuse a CLI-established token reference or run the device flow through the host | Client secret in a checked-in config | A checked-in secret is a public-artifact leak; the host should mediate a user-interactive or confidential deployment flow. |
| Headless sibling service | Confidential client credentials with a secret held in deployment secret storage | Static bearer; device flow | Static bearer is deployment-wide; device flow assumes a human. Client credentials are appropriate only where the secret can be kept confidential. |
| Operator script | CLI/device flow or a confidential service identity | Copying a static bearer | Scripts should not become another long-lived shared secret. |

## Proposed wire and state contract

All paths, parameter names, claims, and codes below are PROPOSED
placeholders. A future implementation gate must align them with the
selected authorization server, declare generated operations/errors once in
`api/operations.yaml`, and project them through Hydra where applicable.

### Authorization request

```http
GET /oauth/authorize?response_type=code
    &client_id=<registered-public-client>
    &redirect_uri=<exact-registered-uri>
    &scope=iris.messages.read%20iris.events.read
    &state=<one-time-high-entropy>
    &code_challenge=<BASE64URL-SHA256(verifier)>
    &code_challenge_method=S256
    &resource=https%3A%2F%2Firis.example
```

Requirements:

- `response_type` MUST be exactly `code`.
- `client_id` MUST be a registered public or confidential client.
- `redirect_uri` MUST exactly match a registered value; the only permitted
  variable component is the port of a loopback redirect for a native/local
  client, as RFC 8252 section 7.3 allows.
- `scope` MUST contain only supported scopes; an unknown scope is
  `invalid_scope`.
- `state` MUST be required, one-time, and bound to the client session.
- `code_challenge` and `S256` MUST be present for every public client.
  `plain` is not supported.
- `resource` MAY carry the exact Iris resource identifier (RFC 8707); if
  present it MUST match the configured audience.

Success response (302 to the exact redirect URI):

```
?code=<single-use-code>&state=<echoed-state>&iss=<exact-issuer>
```

Authorization error response (302 to an exact registered redirect URI):

```
?error=invalid_request|invalid_scope|unauthorized_client|access_denied
&error_description=<secret-safe-text>&state=<echoed-state>&iss=<exact-issuer>
```

For an invalid or missing redirect URI, or an unregistered client, the
authorization endpoint MUST return a direct 400 error and MUST NOT redirect
to the supplied URI. Codes expire within 600 seconds and are single-use.

### Token request and response

Authorization-code grant:

```http
POST /oauth/token
Content-Type: application/x-www-form-urlencoded
Cache-Control: no-store
```

```
grant_type=authorization_code
&code=<single-use-code>
&redirect_uri=<same-exact-uri>
&client_id=<registered-client>
&code_verifier=<43-128-char-verifier>
```

Refresh grant:

```
grant_type=refresh_token
&refresh_token=<rotating-refresh-token>
&client_id=<registered-client>
```

Success response:

```json
{
  "access_token": "<opaque-to-client>",
  "token_type": "Bearer",
  "expires_in": 600,
  "refresh_token": "<rotated-refresh-token>",
  "scope": "iris.messages.read iris.events.read"
}
```

- `token_type` is `Bearer` for the baseline proposal and `DPoP` only if
  R6 selects sender-constraining.
- `Cache-Control: no-store` and `Pragma: no-cache` are required on token
  responses.
- No token response may include an ID token; OIDC is not part of this
  contract.
- Refresh tokens for public clients are rotated on every successful use or
  are sender-constrained.
- Token endpoint error response (HTTP 400 unless client authentication
  fails, then 401):

```json
{
  "error": "invalid_request|invalid_client|invalid_grant|unauthorized_client|unsupported_grant_type|invalid_scope",
  "error_description": "<secret-safe-text>"
}
```

### Revocation

```http
POST /oauth/revoke
Content-Type: application/x-www-form-urlencoded

token=<access-or-refresh-token>&token_type_hint=access_token|refresh_token
```

The endpoint returns 200 for an unknown token as RFC 7009 requires and MUST
not reveal whether the token existed. Revocation of a refresh token applies
to its family. The resource server observes revocation within the bound
declared in the requirement and reserved decision R4.

### Protected-resource request and error shapes

```
Authorization: Bearer <validated-access-token>
```

```
Authorization: DPoP <validated-access-token>
DPoP: <proof-jwt>            # only if R6 selects DPoP
```

- The resource server MUST NOT read `access_token`, `refresh_token`, or a
  token from any other query parameter, path segment, fragment, cookie, or
  body field.
- HTTP 401 challenge (any invalid or absent credential):

```http
HTTP/1.1 401 Unauthorized
WWW-Authenticate: Bearer realm="iris", error="invalid_token",
    error_description="<secret-safe-text>"
Content-Type: application/json

{"error": "invalid_token", "error_description": "<secret-safe-text>"}
```

- HTTP 403 insufficient scope:

```http
HTTP/1.1 403 Forbidden
WWW-Authenticate: Bearer realm="iris", error="insufficient_scope",
    scope="<required-scope>"
Content-Type: application/json

{"error": "insufficient_scope", "error_description": "required scope: <scope>"}
```

- HTTP 503 authorization dependency unavailable:

```http
HTTP/1.1 503 Service Unavailable
Retry-After: 30
Content-Type: application/json

{"error": "authorization_service_unavailable",
 "error_description": "<secret-safe-text>"}
```

The current static gate emits only `{"error": "..."}`. Adding
`error_description` and the `WWW-Authenticate` fields is a future
generated/error-contract change to be declared in `api/operations.yaml`
and Hydra-projected; this design does not assume the richer shape already
exists.

### Access-token profile and validation order

Where a JWT access token is used, it SHOULD follow RFC 9068:
`typ: at+jwt`, asymmetric signature, and these claims:

| Claim | Proposed rule |
| --- | --- |
| `iss` | Exact configured issuer URL; mismatch rejected. |
| `aud` | Contains the exact Iris resource identifier; missing or mismatched audience rejected. |
| `sub` | Stable deployment principal identifier (single owner or service identity); not a display name or provider ID. |
| `client_id` | Registered client that obtained the token. |
| `scope` | Space-delimited granted scopes; least privilege. |
| `iat` | Issued-at time; future value beyond skew rejected. |
| `nbf` | Optional not-before; future value beyond skew rejected. |
| `exp` | Required; maximum proposed access-token lifetime 600 seconds. |
| `jti` | Unique token identifier for revocation/denylist use where deployed. |

Validation order, all before the operation handler:

1. Parse the single `Authorization` header; reject missing, duplicate, or
   unsupported-scheme values.
2. If DPoP is enabled, verify the proof binding before accepting the token.
3. Verify the signature against the cached key set for the allowlisted
   algorithm and `typ`.
4. Verify `iss` exactly, then `aud` exactly, then `exp`, `nbf`, `iat`
   within the 60-second skew allowance.
5. Verify the required scope for the operation and the revocation bound.
6. Construct a typed principal only from validated claims; never from a
   request body or provider type.
7. Execute the operation or return the stable error; no partial side
   effect on denial.

Algorithms: asymmetric only in the baseline proposal. `none` is always
rejected. HMAC is rejected for public clients and for any deployment where
the verifying key would be distributed to clients. `kid` selection is
exact; an unknown `kid` triggers one bounded JWKS refetch, then rejection.

### Proposed scope map

The exact mapping is fixed once in `api/operations.yaml` and server
configuration in the implementation gate; the table records the PROPOSED
boundary.

| Proposed scope | Surface | Current operations at baseline | Notes |
| --- | --- | --- | --- |
| `iris.messages.read` | Reads | `list_messages`, `list_threads`, `list_contacts` | Thread, contact, and message metadata. |
| `iris.messages.poll` | Reads | `poll_messages`, `poll_threads` | Forward-poll cursors; may later fold into read if review agrees. |
| `iris.messages.send` | Writes | `send_message` | Provider send capability; strongest least-privilege boundary. |
| `iris.ingest.write` | Writes | `ingest_batch` | Composes with COD-493 source-secret policy; not silently exempt. |
| `iris.events.read` | Stream | `subscribe_events` | HTTP-only SSE; MCP exclusion unchanged. |
| `iris.audit.read` | Reads | `audit_query` | Sensitive audit history. |
| `iris.status.read` | Manual routes | `GET /status`, `GET /providers` | Non-generated discovery/status; no credential disclosure. |
| `iris.admin` | Reserved | none | No operation grants it in v1. |

No scope is inferred from a client name, HTTP method, route, provider
type, or token `sub`.

## Discovery, key fetch, and bounded caching

Proposed cache behavior for the resource server:

- Metadata URL: `<issuer>/.well-known/oauth-authorization-server` per
  RFC 8414, HTTPS only, returned `issuer` MUST equal the configured
  issuer exactly.
- Required metadata fields: `issuer`, `authorization_endpoint`,
  `token_endpoint`, `jwks_uri`, `scopes_supported`,
  `code_challenge_methods_supported` containing `S256`.
- Metadata cache TTL: at most 300 seconds. JWKS cache TTL: at most 300
  seconds.
- Refreshes are single-flight; concurrent requests wait on one fetch.
- Unknown `kid`: at most one refetch per 30 seconds, then reject the token.
- A previously validated key MAY be used for at most 60 seconds past cache
  expiry while a refresh is failing; no other stale key is trusted.
- Discovery or JWKS failure with no valid cached key: HTTP 503
  `authorization_service_unavailable`, `Retry-After: 30`; no static-bearer
  fallback and no unverified token.
- A redirect from the metadata/JWKS URL is not followed across origins
  without a separately reviewed redirect policy; TLS verification is never
  disabled.

## Client storage and secret boundary

- **Browser/public client:** access and refresh tokens in memory only by
  default; no `localStorage`, `sessionStorage`, IndexedDB, cookie, URL
  state, or service-worker cache persistence. A page reload requires
  reauthorization until R2 approves a persistence policy. Logout revokes
  where available, then clears memory. The contract does not read, create,
  or install credentials.
- **CLI:** after a user-interactive flow, the refresh token may live in the
  OS keyring, or in a token file referenced by an environment variable with
  owner-only permissions (0600). The token is never accepted from a
  command-line argument, echoed to stdout, or written to shell history.
- **MCP stdio host:** receives a token reference from the host process
  environment or keyring integration; never places tokens in tool
  descriptions, prompts, or transcript logs. MCP HTTP uses the same
  `Authorization` header contract as HTTP.
- **Resource server:** redacts `Authorization`, `DPoP`, `access_token`,
  `refresh_token`, `code`, `code_verifier`, `state`, and `client_secret`
  from logs, panics, traces, and error bodies. Redaction tests use
  recognizable synthetic markers (matrix OA-17) rather than assuming a
  logging framework behaves.
- **No credential policy selection:** this design does not choose key
  custody, secret managers, token lifetimes, or whether browser
  persistence is allowed. Those are reserved decisions R1-R8.

## Deployment and compatibility

- OAuth is OFF by default. Illustrative PROPOSED configuration values:
  `IRIS_AUTH_MODE=static_bearer` (current behavior when `IRIS_API_TOKEN`
  is configured), `oauth`, or `static_bearer_plus_oauth` for a bounded
  transition. The implementation ticket may rename these after review; the
  semantics, not the spelling, are the contract.
- Each request is evaluated under exactly one declared mode. OAuth-only
  mode never falls back to the static bearer. Dual-accept mode accepts
  either a valid OAuth token or the configured static bearer; it does not
  relax either validator.
- `/health` remains unauthenticated in every mode.
- `/status` and `/providers` are protected under OAuth unless a future
  reviewed exception is approved; this design proposes no exception.
- `/ingest` keeps its own per-source source-secret check. OAuth enablement
  does not exempt, weaken, or replace that check; composition is COD-493's
  scope and must be reviewed before any `/ingest` runtime change.
- Migration: enable OAuth in dual-accept mode, enroll clients, verify the
  matrix, then move to OAuth-only only with a separate operator decision;
  keep static-bearer rollback available until then.
- Rollback: change configuration back to `static_bearer`. No data
  migration, schema migration, or credential deletion is part of this
  contract.
- SSE: authorize the initial streaming request with the standard header;
  browser clients use a fetch-based stream rather than `EventSource`, whose
  API cannot set an `Authorization` header. Reconnects present the current
  token. A token expiring mid-stream does not retroactively authenticate a
  reconnect; the stream lifetime policy is reserved decision R7.
- No backend restart, live browser probe, production network call, or
  deployment is performed or claimed by this specification.

## Reserved decisions for the operator

Each question below is intentionally unanswered by this PROPOSED contract.
A future implementation gate records the disposition; an unanswered
question blocks the dependent task, not this documentation review.

| ID | Question reserved to Shiv | Consequence if unresolved or wrong |
| --- | --- | --- |
| R1 | Which authorization server is authoritative: an external self-hosted IdP or a future Iris-native AS? | Deployment topology, trust anchors, and key custody change; no implementation can pick endpoints safely. |
| R2 | May the browser client persist refresh tokens beyond page memory, and under which storage protection? | Persistence increases XSS/theft impact but avoids repeated login; memory-only is the proposed safe default. |
| R3 | What are the maximum refresh-token lifetime and rotation grace window? | Longer lifetimes improve UX but widen theft windows; a grace window trades replay detection against race failures. |
| R4 | What revocation bound and mechanism are required: short token TTL only, or a denylist/introspection dependency? | Immediate revocation requires an extra runtime dependency; TTL-only is simpler but revocation is delayed. |
| R5 | Which signing algorithms and key custody/rotation cadence are approved? | Algorithm agility and custody drive JWKS design, operations, and incident response. |
| R6 | Is DPoP mandatory, optional, or out of scope for public clients? | DPoP improves stolen-token resistance but adds proof-key lifecycle and client complexity. |
| R7 | How long may an authenticated SSE stream outlive its access token, and how is reconnect authorized? | Long streams reduce reconnects but extend credential exposure; short streams increase load and UX friction. |
| R8 | Does `IRIS_API_TOKEN` remain a long-term fallback or is it retired after migration? | Keeping it preserves compatibility but retains the shared-secret risk this contract addresses. |

## Synthetic acceptance matrix

Every case is synthetic and deterministic: no live sends, no production
credentials, no live browser probe, no production network, and no real
inbox or personal data. Commands below are planned for the future
implementation ticket; none of these test targets exists at this
specification milestone. The matrix is not evidence of runtime behavior.

| Case | Class | Contract clause | Expected result | Future owner | Planned validation command or procedure |
| --- | --- | --- | --- | --- | --- |
| OA-01 | Negative | Access-token validation: issuer | 401 `invalid_token`; no handler | `iris-core` pure validation helper exercised by `iris-server` | `cargo test -p iris-server --test oauth_boundary oa_01_issuer_mismatch` |
| OA-02 | Negative | Access-token validation: audience | 401 `invalid_token`; no handler | `iris-core` pure validation helper exercised by `iris-server` | `cargo test -p iris-server --test oauth_boundary oa_02_audience_mismatch` |
| OA-03 | Negative | Access-token validation: signature | 401 `invalid_token`; no key leak | `iris-server` auth module | `cargo test -p iris-server --test oauth_boundary oa_03_signature_invalid` |
| OA-04 | Negative | Access-token validation: expiry | 401 `invalid_token`; no handler | `iris-core` pure validation helper | `cargo test -p iris-core oauth::validation::oa_04_expired` |
| OA-05 | Negative | Access-token validation: nbf/iat | 401 `invalid_token`; no handler | `iris-core` pure validation helper | `cargo test -p iris-core oauth::validation::oa_05_not_yet_valid` |
| OA-06 | Negative | Missing credential | 401 Bearer challenge; no handler | `iris-server` auth middleware | `cargo test -p iris-server --test oauth_boundary oa_06_missing_credentials` |
| OA-07 | Negative | Malformed or wrong scheme | 401; no handler | `iris-server` auth middleware | `cargo test -p iris-server --test oauth_boundary oa_07_bad_scheme` |
| OA-08 | Negative | Scope enforcement | 403 `insufficient_scope`; no side effect | `iris-server` operation guard | `cargo test -p iris-server --test oauth_boundary oa_08_insufficient_scope` |
| OA-09 | Negative | Redirect URI integrity | Direct 400; no redirect to supplied URI | Authorization-server integration task | `cargo test -p iris-server --test oauth_authorize oa_09_redirect_mismatch` |
| OA-10 | Negative | State/CSRF integrity | Client rejects; code not redeemed | Browser client task in `iris-clients` (separate ticket) | `npm test -- --grep "OA-10 state"` in the separately reviewed client repository |
| OA-11 | Negative | PKCE required | `invalid_request`; no code | Authorization-server integration task | `cargo test -p iris-server --test oauth_authorize oa_11_pkce_required` |
| OA-12 | Negative | PKCE verifier / code replay | `invalid_grant`; no tokens | Authorization-server integration task | `cargo test -p iris-server --test oauth_token oa_12_verifier_replay` |
| OA-13 | Negative | Refresh rotation/reuse | Reuse rejected; family revoked | Authorization-server integration task | `cargo test -p iris-server --test oauth_token oa_13_refresh_reuse` |
| OA-14 | Negative | Revocation bound | Token rejected after bound; no refresh | `iris-server` auth module with synthetic clock | `cargo test -p iris-server --test oauth_revocation oa_14_revocation_bound` |
| OA-15 | Negative | Key rotation / unknown kid | New key accepted; retired key rejected after grace | `iris-server` discovery cache | `cargo test -p iris-server --test oauth_discovery oa_15_key_rotation` |
| OA-16 | Negative | Discovery/JWKS outage | 503 `authorization_service_unavailable`; no fallback | `iris-server` discovery cache | `cargo test -p iris-server --test oauth_discovery oa_16_outage_fail_closed` |
| OA-17 | Negative | Secret-safe diagnostics | No marker string in logs/errors/audit | `iris-server` logging plus CLI/MCP wrappers | `cargo test -p iris-server --test oauth_redaction oa_17_no_secret_markers` |
| OA-18 | Positive | Mode coexistence/rollback | Each mode accepts only its class; policy unchanged; no data loss | Deployment/config task | `cargo test -p iris-server --test oauth_migration oa_18_modes_and_rollback` |
| OA-19 | Positive | Generated-surface parity | Same allow/deny across HTTP, CLI, MCP | Generated-boundary task using Hydra | `cargo test --test oauth_parity oa_19_http_cli_mcp_parity` |
| OA-20 | Negative | SSE reconnect auth | Current header required; no URL token | `iris-server` SSE route and browser client task | `cargo test -p iris-server --test oauth_sse oa_20_reconnect_header` plus client stream test |
| OA-21 | Negative | Query-string credential rejected | Never authenticates; no clear-text log | `iris-server` auth middleware | `cargo test -p iris-server --test oauth_boundary oa_21_query_credential_rejected` |

Positive controls are required in the implementation ticket even though
this matrix is dominated by negative cases: at minimum a valid token
allow case, a valid scope allow case, and an authorized SSE handshake
must be proven before a negative-case suite can be trusted. The future
ticket records the exact positive fixtures alongside these identifiers.

## Structural validation fallback

`openspec validate add-http-oauth --strict` is expected to be unavailable
in the hosted runner; at drafting time `command -v openspec` returned
nothing. The following command is the recorded, repeatable structural
fallback. It checks that the four required artifacts exist and are
nonempty, that the spec declares enough requirements and scenarios, that
every requirement has at least one scenario, that every matrix case has a
dedicated scenario and a well-formed matrix row with owner and validation
cells, and that tasks are contiguously numbered with a predecessor named.
Run it from the repository root; exit 0 and the printed counts are the
required evidence.

```sh
python3 - <<'PY'
import pathlib, re, sys

root = pathlib.Path('.')
files = [
    'openspec/changes/add-http-oauth/proposal.md',
    'openspec/changes/add-http-oauth/design.md',
    'openspec/changes/add-http-oauth/tasks.md',
    'openspec/changes/add-http-oauth/specs/http-oauth/spec.md',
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
if len(reqs) < 10:
    errors.append('requirements below minimum: %d' % len(reqs))
if len(scens) < 20:
    errors.append('scenarios below minimum: %d' % len(scens))

blocks = re.split(r'^### Requirement: ', spec, flags=re.M)[1:]
for block in blocks:
    title = block.splitlines()[0] if block.splitlines() else '(empty)'
    if not re.search(r'^#### Scenario: ', block, re.M):
        errors.append('requirement without scenario: ' + title[:70])

matrix_ids = sorted(set(re.findall(r'\bOA-\d{2}\b', design)))
spec_ids = set(re.findall(r'\bOA-\d{2}\b', spec))
if len(matrix_ids) < 21:
    errors.append('matrix case count below minimum: %d' % len(matrix_ids))
for case in matrix_ids:
    if case not in spec_ids:
        errors.append('matrix case absent from spec: ' + case)
rows = [line for line in design.splitlines()
        if re.match(r'^\|\s*OA-\d{2}\s*\|', line)]
if len(rows) != len(matrix_ids):
    errors.append('matrix rows %d != unique cases %d' % (len(rows), len(matrix_ids)))
for row in rows:
    cells = [cell.strip() for cell in row.strip('|').split('|')]
    if len(cells) != 6 or any(not cell for cell in cells):
        errors.append('matrix row not 6 nonempty cells: ' + row[:90])

scenario_ids = set(re.findall(r'^#### Scenario: (OA-\d{2})\b', spec, re.M))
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

This fallback verifies structure only. It is not strict OpenSpec, not a
runtime test, and not evidence that any acceptance case passes.

## Implementation, dependency, and rollout gates

Future work is dependency-ordered:

1. **G1 specification review** — this COD-462 change. Approval freezes the
   artifacts and records that no runtime behavior changed.
2. **G2 reserved policy disposition** — Shiv answers R1-R8 where the
   implementation depends on them; unanswered questions block only the
   dependent implementation slice.
3. **G3 bounded runtime implementation** — separate ticket(s), in this
   order: pure validation/principal types; resource-server middleware and
   error shapes; discovery/JWKS cache; selected AS integration; browser
   client flow; CLI/MCP token providers; SSE header streaming; scope
   declaration and Hydra projection; configuration/migration/rollback.
4. **G4 deterministic boundary validation** — execute the full synthetic
   matrix with recorded commands, outputs, and exit codes; missing cases
   block rollout.
5. **G5 environment rollout** — separately authorized by Shiv; no
   deployment, credential installation, provider enablement, or consumer
   repin follows from G1-G4.

Dependency notes:

- **COD-493** owns source-ingest/global-gate composition. This design does
  not implement, override, or silently resolve its policy; any `/ingest`
  change waits for that interface.
- **COD-463** owns cross-surface authenticated-principal/cursor binding.
  This HTTP-only proposal documents the dependency but is not its approval.
- **COD-518 and native clients** remain deferred. Browser-first Iris
  Clients adoption is a separate review; the current active pilot remains
  operator-owned and is not duplicated here.
- **COD-543** owns encryption-at-rest design; this contract claims no
  ciphertext.
- **Hydra**: any new public operation or error schema must be declared
  once in `api/operations.yaml` and projected through Hydra. A missing
  generator capability is a compliant Linear handoff, not a handwritten
  parallel surface.

## Public reference provenance

Read at drafting time (2026-12-13 UTC):

- RFC 6749, "The OAuth 2.0 Authorization Framework", October 2012.
- RFC 6750, "The OAuth 2.0 Authorization Framework: Bearer Token Usage",
  October 2012.
- RFC 7009, "OAuth 2.0 Token Revocation", August 2013.
- RFC 7636, "Proof Key for Code Exchange by OAuth Public Clients",
  September 2015.
- RFC 8252, "OAuth 2.0 for Native Apps", BCP 212, October 2017.
- RFC 8414, "OAuth 2.0 Authorization Server Metadata", June 2018.
- RFC 8628, "OAuth 2.0 Device Authorization Grant", August 2019.
- RFC 8707, "Resource Indicators for OAuth 2.0", February 2020.
- RFC 9068, "JSON Web Token (JWT) Profile for OAuth 2.0 Access Tokens",
  October 2021.
- RFC 9207, "OAuth 2.0 Authorization Server Issuer Identification",
  March 2022.
- RFC 9449, "OAuth 2.0 Demonstrating Proof of Possession (DPoP)",
  September 2023.
- RFC 9700, "Best Current Practice for OAuth 2.0 Security", BCP 240,
  January 2025.

Metadata pages for RFC 8414, 7636, 8252, 9068, 9449, and 9700 were read
during this drafting run; the remaining citations are standard RFC
identifiers. Exact section-level behavior that is not restated here remains
unverified and must be checked by the implementation ticket's security
review.
