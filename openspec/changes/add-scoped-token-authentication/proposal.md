# Proposal: Scoped Service-Token Authentication Contract

## Problem

Iris currently protects its HTTP API with one optional deployment-wide
static bearer (`IRIS_API_TOKEN`) and protects `POST /ingest` with one
per-source shared secret read from configuration. That composition has
three structural limits:

1. A single general bearer is held by every caller and cannot be scoped,
   revoked or reissued for one consumer without rotating every deployment
   credential.
2. The ingest source secret authenticates a source, not a principal, and
   does not compose with a common authorization decision. The proposed
   source-scoped `/ingest` carve-out was permanently declined; the endpoint
   must stay inside a real authentication gate.
3. There is no reviewed contract for minting, storing, validating, scoping,
   expiring, or revoking service tokens, nor for the private trusted
   context that generated HTTP, compiled CLI, MCP stdio and future remote
   MCP consumers receive after authentication.

COD-462 defines a PROPOSED OAuth HTTP wire/verifier contract for
browser-oriented and headless callers. It deliberately leaves token-store
choice, issuance/revocation interface, concrete scope taxonomy, identity
composition, migration and local-execution boundaries to this separate
scope. COD-463 defines the reviewed provider forward-poll cursor contract
whose cursor binding requires an authenticated principal, but its
trusted-context seam is not landed. Without this specification, any
implementation would invent an authority model per surface.

## Proposal

Define, as reviewed specification artifacts only, a PROPOSED fundamental
service-token authentication contract:

1. Name the authority actors and identity classes: service/resource
   server, credential issuer/administrator, independent consumers, the
   authenticated principal, token identity, grants, source registration
   and resource ownership. State trust boundaries, assets, supported
   topology, assumptions, unsupported cases and evidence gaps. Never infer
   a human account from a transport channel, token digest, OS user,
   caller-supplied header or provider identity.
2. Specify a PROPOSED token lifecycle: minting, validation, expiry,
   revocation, grant changes, admission semantics for already-running
   operations, revocation bounds and cache/invalidation rules. Compare
   feasible token representations and authority-storage designs, recommend
   one without selecting reserved policy, and state restart,
   independent-process, concurrent-update, unavailable-authority, restore
   and generation behavior precisely.
3. Specify one private trusted-context interface constructed only by the
   server authorization layer, and reconcile its principal binding with
   the reviewed COD-463 forward-poll cursor contract as PROPOSED rather
   than as a landed interface.
4. Provide an exhaustive PROPOSED authorization matrix for the existing
   protected HTTP operations, ingest, attachment content, SSE, health, and
   generated CLI/MCP invocation modes. Keep `/ingest` inside a real gate
   with source-grant composition; permit no special bypass, global-credential
   exemption, privileged fallback or retained-to-legacy downgrade.
5. Specify exact proposed request/response/error shapes and private
   interfaces. Any public operation must be declared once in
   `api/operations.yaml` and projected through Hydra; no handwritten
   parallel surface and no assumption that an unimplemented generator hook
   exists.
6. Specify compatibility and migration proposals from `IRIS_API_TOKEN` and
   per-source secrets: explicit modes, safe enablement, rollback limits and
   consumer failure behavior. A migration proposal is not authority to
   migrate, and current production behavior remains unchanged.
7. Supply a named synthetic acceptance matrix with one dedicated scenario
   per case, mapped to a contract clause, future owner, fixture procedure,
   planned command and expected status/effect counters. The matrix is a
   future acceptance plan, not executed runtime evidence.
8. Decompose future work into small dependency-ordered, unchecked slices:
   review, reserved policy dispositions, core context, durable
   authority/lifecycle, server composition, generated contracts, isolated
   public-boundary verification and a separately authorized rollout.

## Status

PROPOSED. Nothing in this change is an approved runtime default, a
credential policy, an implemented authentication path, or authorization
to mint, revoke, migrate or deploy anything. Names, configuration keys,
paths, scope strings, error codes and schema fields in `design.md` are
contract placeholders for review. The existing static bearer and
per-source secret checks remain the current behavior.

## Scope

In scope:

- `openspec/changes/add-scoped-token-authentication/proposal.md`,
  `design.md`, `tasks.md` and
  `specs/scoped-token-authentication/spec.md`;
- a source-only actor/authority model, token-lifecycle contract, private
  trusted-context seam, authorization matrix, compatibility proposal,
  reserved-decision register and synthetic acceptance matrix.

Out of scope:

- Rust, dependency or lockfile changes, `api/operations.yaml`, generated
  artifacts, workflows, runtime configuration, credentials, token or
  source-secret migration, deployment, release, publication or consumer
  repin;
- selecting the token store or authority product, the issuance/revocation
  interface, the token representation, concrete scope strings, token
  lifetime, revocation bound, key custody or the local-execution trust
  policy (reserved decisions R1-R10 in `design.md`);
- OAuth wire, browser flow, discovery/JWKS and refresh semantics already
  owned by the frozen COD-462 `add-http-oauth` proposal;
- provider forward-poll cursor binding, retained-history v2 cursor access
  binding and event publication, owned by COD-463, COD-492 and COD-494
  respectively;
- native clients (deferred under COD-518) and any Iris Clients adoption,
  which remains its own review.

## Provenance

Verified at `origin/main` `b5dac2e645d58bfee1463b64d4a6dd1e3cd30749`
(the promotion gate's cited baseline) and re-checked at this drafting
worktree's `HEAD` `3f3cc073a058d08b0c83e72d73b891fee7c423d8`:

- `crates/iris-server/src/app.rs:15-36` carries `ingest`,
  `ingest_sources`, `ingest_secrets` and one optional `api_token`, with no
  principal model;
- `crates/iris-server/src/routes.rs` layers the generated router and SSE
  with `ingest_auth` and then the whole router with `api_auth`; `api_auth`
  exempts `/health` and the no-token case, and `ingest_auth` short-circuits
  every non-`/ingest` path and compares the same `Authorization` header to
  a per-source secret (`api_auth` at HEAD lines 100-133, `ingest_auth` at
  136-179; the IRIS-95 merge shifted line numbers by three without
  changing the auth logic);
- `api/operations.yaml` declares `list_messages`, `list_threads`,
  `list_contacts`, `send_message`, `audit_query`, `ingest_batch` and
  `subscribe_events`; `/health`, `/status`, `/providers` and
  `/v1/attachments/{id}/content` are mounted manually;
- `.creed/config/workflow.md:3-15,19-29` requires provider-library
  boundaries, noun-named operations, small dependency-ordered changes and
  frozen approved proposals; `.creed/config/development.md:5-10`
  requires zero-I/O core contracts and deterministic ordering;
- `openspec/changes/add-http-oauth/` and
  `openspec/changes/add-forward-poll-cursors/` exist on the baseline;
  `openspec/changes/add-scoped-token-authentication/` is absent.

Public references read or consulted at drafting time: RFC 6750 (Bearer
Token Usage), RFC 7009 (Token Revocation), RFC 7519 (JWT), RFC 8725 (JWT
Best Current Practices), RFC 9068 (JWT Profile for Access Tokens), RFC
9449 (DPoP) and RFC 9700 (OAuth 2.0 Security Best Current Practice).
Section-level behavior not restated here remains unverified until the
implementation ticket's security review.

## Risks and non-claims

- A specification cannot prove runtime authentication behavior or that
  any token is safe to issue. The synthetic matrix is a plan until a
  separately authorized implementation ticket executes it.
- Recommending an opaque-token baseline does not select the authority
  product, storage engine, lifetime, revocation bound or operational key
  policy. Those decisions remain reserved and an unanswered question
  blocks only the dependent slice.
- Completing the four artifacts does not authorize runtime authentication,
  credential minting or revocation, security-policy adoption, migration of
  `IRIS_API_TOKEN` or per-source secrets, a generated-surface change,
  release, deployment or consumer repin.
- The current single-owner deployment assumption is preserved. This
  contract does not invent per-end-user accounts, tenant isolation,
  delegated administration or a human identity provider.
