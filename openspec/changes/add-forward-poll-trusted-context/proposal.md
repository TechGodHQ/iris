# Proposal: Forward Poll Trusted Context

## Problem

The frozen forward-polling contract (`openspec/changes/add-forward-poll-cursors`,
merged design) requires every continuation cursor to be bound to an authenticated
principal and to the configured provider instance, and it requires a wrong-bound
continuation to be rejected **before any provider I/O**. The repository does not
carry either mechanism today:

- HTTP authentication is one optional deployment-wide static bearer comparison with
  no operation principal (`crates/iris-server/src/app.rs:40`,
  `crates/iris-server/src/routes.rs:150-176`).
- Thread ownership is a best-effort process-local cache that falls back to provider
  listing I/O on a miss (`crates/iris-server/src/app.rs:24`,
  `crates/iris-providers/src/live.rs:240-274`).
- Local MCP resolves the sending provider by provider I/O
  (`crates/iris-mcp/src/lib.rs:292-306`), and its list tools share the same
  cache-then-scan read service.
- The direct CLI has no per-operation principal and, without an explicit
  `provider_instance`, fans reads out over every configured provider through the
  shared live-query service (`crates/iris-cli/src/commands.rs:140-172`).
- The string `principal` appears nowhere in `crates/` or `api/` at the verified
  baseline; there is no trusted owner index anywhere.

Consequently COD-463 cannot pass its gate: its frozen change depends on three
implementation-defining decisions that no adopted repository artifact pins, and the
ratified R1-R8 corrections plus the unexecuted F01-F18 extensions are not carried
by any adopted artifact either. This ticket is the bounded, docs-only lane that
pins them.

## Proposal

Adopt one successor OpenSpec change,
`openspec/changes/add-forward-poll-trusted-context/`, that specifies:

1. **Principal binding.** Every forward-poll continuation is bound to one stable
   `PrincipalId` resolved from the authenticated credential on each of the three
   surfaces (HTTP, direct CLI, local MCP). The principal is never inferred from a
   constant, a transport channel, a credential digest, an OS user, or a request
   parameter.
2. **Cursor associated data.** The cursor AEAD associated data binds the contract
   version, operation, resolved principal, configured provider instance (plus its
   incarnation), and the canonical query binding, so a cursor minted under one
   identity or instance cannot be replayed under another.
3. **Trusted owner index.** A generic, provider-free, local thread-to-instance
   owner index with explicit provenance, candidate-set merging, creation/update/
   removal lifecycle, cold start, restart, shared-process, incomplete-acquisition
   and ambiguity rules, all fail-closed. A record created from one observation is a
   candidate, not resolved ownership; unique resolution requires a closed-world
   coverage certificate over the enabled-instance universe at the record's coverage
   epoch. Continuation validation never performs provider I/O, including on a cache
   miss.
4. **Explicit rejection mapping.** Each rejection (missing/unknown/revoked
   principal, attenuated grant, wrong-bound cursor, cursor epoch change,
   unsupported polling, unknown thread, ambiguous or uncovered owner state,
   incomplete owner state, retired instance) has a named, secret-free error mapping;
   local MCP domain failures are failed tool results carrying the stable code as
   JSON text, while protocol errors remain distinct.
5. **Grant enumeration and effects.** The reader principal holds exactly five
   enumerated read operations: `list_providers`, `list_threads`, `list_messages`,
   `poll_threads`, and `poll_messages`; every other operation is rejected.
   `list_providers` is static discovery of in-process configured metadata and
   performs no provider call. Reader grants carry an acquisition/effects contract:
   no send, ingest, mutation, subscription, attachment-content acquisition or
   administration, with current hydration not automatically eligible.
6. **Launched-service authentication.** A protected launcher supplies and verifies
   the presented credential (per invocation for the direct CLI, per launched
   session for stdio with active-record checks on every admitted call), and closes
   every downgrade path between reader credentials and legacy local authority.
7. **Opt-in request-context seam.** Hydra-generated HTTP handlers receive the
   resolved principal only through an explicit opt-in, consumer-owned request
   context: a typed separate dispatch argument, typed consumer-mapped rejection, and
   extraction from request parts before any body-consuming or provider work. The
   Hydra-side capability is a separate, separately gated bounded dependency.
8. **Traceability.** `design.md` carries the mandatory trace table mapping ratified
   R1-R8 to carrying requirements/scenarios and F01-F18 to a scenario or an explicit
   carried-by disposition; `tasks.md` uses the separate TR-1 through TR-15 namespace
   so it cannot be confused with the ratified R1-R8.

The change is documentation only. It adds no crate, generated surface, dependency,
configuration, credential, migration, release, deployment or consumer repin.

## Scope

In scope: the four OpenSpec artifacts under
`openspec/changes/add-forward-poll-trusted-context/` and the recorded structural
acceptance evidence.

Out of scope: runtime code, cursor key provisioning or rotation mechanics, token
format/issuance/revocation (owned by COD-493), authorization-server selection
(owned by COD-462), the Hydra request-context implementation (a separate bounded
dependency in TechGodHQ/hydra with its own scope, gate and countersign), provider
sync cadence, durable server-side consumer checkpoints, a live deployment, a
release, a repin, and any change to the frozen
`openspec/changes/add-forward-poll-cursors/` artifacts.

## Motivation

COD-463 carries a settled promotion ruling and an execution approval but cannot be
implemented honestly: inventing a principal source or an ownership lookup inside
that implementation would decide identity and I/O-order questions in code that no
reviewed contract has answered. Pinning them in a reviewed specification first
keeps the later implementation bounded, reviewable and testable against a frozen
matrix.

## Impact

- **Consumer:** COD-463 consumes this change and stays Backlog until it is merged
  and reviewed.
- **Related, not superseded:** COD-462 owns the HTTP wire/authorization contract
  (`openspec/changes/add-http-oauth/`, merged as docs); COD-493 owns scoped-token
  lifecycle and authorization composition. This change references both and
  restates neither.
- **Hydra seam:** the generated HTTP surface needs a separately authorized
  request-context capability in TechGodHQ/hydra before the per-surface adapters and
  poll wiring can be implemented. This change records that dependency but
  authorizes no Hydra edit or release.
- **Frozen artifacts:** `openspec/changes/add-forward-poll-cursors/*` is referenced
  only; it is not edited, and its `forward_cursor_epoch_changed` and
  `forward_poll_unsupported` codes are carried unchanged.
- **Repository doctrine:** no provider name appears in any core-surface
  requirement; operations stay noun-named; core stays pure; generated surfaces stay
  Hydra-generated.
