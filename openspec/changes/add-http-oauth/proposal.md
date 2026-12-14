# Proposal: HTTP OAuth Authorization Contract

## Problem

Iris exposes its HTTP API through generated routes plus manually mounted
provider, attachment, status, and SSE routes. The only implemented
authorization boundary is an optional deployment-wide static bearer
(`IRIS_API_TOKEN`) compared by the server, with `/health` exempt and a
separate per-source ingest secret on `/ingest`. That is one shared secret
held by every caller. It cannot express which operation a caller may use,
cannot be revoked for one client without rotating every deployment
credential, and gives a browser-first client the same credential class as
a headless agent.

The browser-first Iris client, the compiled CLI, MCP hosts, and headless
callers therefore have no reviewed contract for obtaining, validating,
scoping, storing, rotating, or revoking credentials. Without one, each
consumer would invent its own token handling and the generated HTTP
surface would drift from CLI and MCP behavior.

## Proposal

Define, as reviewed specification artifacts only, a PROPOSED OAuth
authorization contract for the Iris HTTP API:

1. Name the resource server, authorization server, browser/public client,
   local CLI/MCP, and headless caller roles. Record assets, trust
   boundaries, threats, failure modes, assumptions, and explicitly
   unsupported cases. Do not invent a general multi-user identity model.
2. Recommend authorization-code plus PKCE (S256) for the interactive
   browser client, and compare the alternatives needed by headless
   callers (device authorization or confidential client credentials).
   Reject implicit, resource-owner-password, and URL-borne credentials.
3. Specify PROPOSED request, response, and error shapes for authorization,
   token, refresh, revocation, discovery, and protected-resource access;
   exact issuer, audience, signature, expiry, scope, and key-fetch rules;
   bounded metadata/JWKS caching and fail-closed behavior.
4. Draw the client token storage and secret boundary: memory-first browser
   handling, reference-based CLI/MCP handling, redaction, logout, refresh,
   recovery, and revocation. Keep operational key policy and unresolved
   policy questions reserved to Shiv.
5. Specify deployment compatibility: explicit OAuth enablement,
   `IRIS_API_TOKEN` coexistence, migration, and rollback, unchanged
   `/health`, separate `/ingest` source-secret composition (COD-493),
   generated HTTP/CLI/MCP parity, and SSE reconnect behavior without
   query-string credentials.
6. Provide a named synthetic acceptance matrix mapped to clauses, future
   owners, and planned validation commands, plus dependency-ordered
   implementation tasks. Implementation, runtime validation, credential
   action, and rollout are separate future gates and are not authorized
   by this specification.

## Status

PROPOSED. Nothing in this change is an approved runtime default or
implemented behavior. Names, paths, configuration keys, and scope strings
shown in `design.md` are contract placeholders for review; a future
implementation gate must declare any new public operation or error schema
once in `api/operations.yaml` and project it through Hydra rather than
adding a handwritten parallel surface.

## Scope

In scope:

- `openspec/changes/add-http-oauth/proposal.md`, `design.md`, `tasks.md`,
  and `specs/http-oauth/spec.md`;
- a source-only threat model, proposed contract, storage boundary,
  compatibility plan, and synthetic acceptance matrix.

Out of scope:

- Rust, dependency/lock, generated artifact, workflow, runtime
  configuration, credential, migration, deployment, release, publication,
  consumer repin, or production probe changes;
- selecting an authorization server product, credential policy, signing
  key custody or rotation policy, browser persistence, or revocation
  latency (reserved decisions R1-R8 in `design.md`);
- COD-493 source-ingest/global-gate composition and COD-463 cross-surface
  principal/cursor binding, which remain separate scopes;
- native clients (deferred; COD-518) and any Iris Clients adoption, which
  remains its own review.

## Provenance

Baseline read at `origin/main` `bf8d58e6676f0b8be0c02fc32791cf0d9c49ea00`:
`crates/iris-server/src/app.rs` exposes an optional static general-API
bearer; `crates/iris-server/src/routes.rs` binds generated routes and SSE
before the global gate, exempts `/health`, and checks the separate ingest
secret. `openspec/changes` contains no `add-http-oauth` directory.

Public references used for this contract, read at drafting time: RFC 6749
(OAuth 2.0), RFC 6750 (Bearer Token Usage), RFC 7636 (PKCE), RFC 8252
(OAuth 2.0 for Native Apps, BCP 212), RFC 8414 (Authorization Server
Metadata), RFC 9068 (JWT Profile for OAuth 2.0 Access Tokens), RFC 9449
(DPoP), and RFC 9700 (BCP 240, OAuth 2.0 Security Best Current Practice,
January 2025). Claims not supported by those references or by the verified
baseline remain marked unverified.

## Risks and non-claims

- This proposal does not claim that OAuth is implemented, that the static
  bearer has been removed, or that any consumer uses OAuth.
- A specification cannot prove runtime behavior; the acceptance matrix is
  a plan until a separate implementation ticket executes it.
- The strongest unresolved security decisions are listed as reserved
  policy questions. Silence in this document is not selection.
