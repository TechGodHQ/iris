# Tasks: Forward Poll Trusted Context

Status: PROPOSED. This file records ordered, unchecked task nodes for the **later,
separately authorized implementation change**. No task in this list is executed by
IRIS-89, which is documentation only.

Requirement identifiers used below use the separate TR namespace and map to
`specs/forward-poll-trusted-context/spec.md` in declaration order. The ratified
R1-R8 corrections are a different set and are traced in `design.md`; they are never
referred to by the TR identifiers.

| ID | Requirement |
| --- | --- |
| TR-1 | (a) Poll continuations bind one authenticated principal resolved per surface |
| TR-2 | (b) Continuation validation performs no provider I/O (except the frozen change's permitted post-validation epoch metadata read) |
| TR-3 | (c) The reader principal holds exactly five enumerated read grants |
| TR-4 | Missing or unknown credentials are rejected before cursor parsing |
| TR-5 | Cursor associated data binds operation, principal, instance, and query |
| TR-6 | The owner index is a trusted local projection with explicit provenance and candidate sets |
| TR-7 | Cold start, restart, and incomplete acquisition fail closed |
| TR-8 | Shared-process surfaces read one authoritative owner view |
| TR-9 | Ambiguous or colliding owners are never resolved by provider I/O |
| TR-10 | Rejections map to explicit, secret-free errors with MCP failed tool results |
| TR-11 | Empty pages and continuations preserve bindings |
| TR-12 | Generated HTTP surfaces admit the resolved principal through an explicit opt-in request context |
| TR-13 | A protected launcher authenticates the launched service and its session |
| TR-14 | Unique ownership resolves only from a closed-world coverage certificate |
| TR-15 | Reader grants carry an acquisition and effects contract |

## Implementation tasks

- [ ] T1 Freeze this specification through independent review; record that approval
  changes no runtime behavior and that the frozen forward-poll artifacts are
  untouched.
  predecessor: none (specification gate G1).
  satisfies: TR-1..TR-15 (review gate).

- [x] T2 Add provider-free principal types to the core crate: a principal context
  carrying a stable principal identity and grants, plus grant validation for exactly
  the five reader operations. No I/O, no clocks, no provider access.
  predecessor: T1.
  satisfies: TR-1, TR-3, TR-4.

- [x] T3 Add the pure cursor binding encoder and comparator for contract version,
  operation, principal identity, instance identity, instance incarnation and
  canonical query binding, with the fixed rejection ordering and no I/O.
  predecessor: T2.
  satisfies: TR-2, TR-5, TR-10.

- [ ] T4 Deliver the opt-in Hydra request-context seam as a separate bounded
  dependency in TechGodHQ/hydra with its own ticket, current-scope five-check gate
  and independent countersign: a typed separate dispatch argument, a typed
  consumer-mapped rejection path, extraction from request parts before any
  body-consuming or provider work, declared opt-in scope, mixed legacy/new
  coexistence, and byte-identical output for non-opted-in consumers. This change
  authorizes no Hydra edit, release or repin; the capability must land before T5
  and T8.
  predecessor: T3.
  satisfies: TR-12.

- [ ] T5 Implement the per-surface authentication adapters for HTTP, direct CLI and
  local MCP that resolve a presented credential to the principal context under
  COD-493's contract, rejecting absent, unknown, expired and revoked credentials
  before cursor parsing, with no default principal. Wire the protected launcher:
  per-invocation proof for the CLI, per-launch stdio proof with active-record checks
  on every admitted call, exclusively controlled descriptors, and the R4
  no-downgrade matrix.
  predecessor: T4.
  satisfies: TR-1, TR-3, TR-4, TR-13.

- [ ] T6 Add pure owner-index types and lifecycle transitions: record shape,
  restricted provenance, candidate-set merge, idempotent creation, sequence
  advance, ambiguity state, retirement, collision isolation, and closed-world
  coverage-certificate evaluation.
  predecessor: T5.
  satisfies: TR-6, TR-9, TR-14.

- [ ] T7 Add durable owner-index acquisition and locking-backed shared storage for
  the server and local surfaces, with coverage epochs, published closed-world
  certificates, cold-start and restart behavior, and zero provider I/O on the
  validation path.
  predecessor: T6.
  satisfies: TR-2, TR-6, TR-7, TR-8, TR-14.

- [ ] T8 Add `poll_messages` and `poll_threads` to `api/operations.yaml` and wire the
  generated surfaces through the opt-in request-context seam so continuation
  validation, including certificate-backed owner resolution, precedes any provider
  page read, with bootstrap behavior unchanged from the frozen change.
  predecessor: T7.
  satisfies: TR-2, TR-5, TR-7, TR-11, TR-12.

- [ ] T9 Implement the reader acquisition and effects contract in provider adapters:
  no send, ingest, flag/mark-read mutation, delete, subscription, attachment-content
  acquisition/fetch/storage or administration, current hydration not automatically
  eligible, unavailable rather than legacy fallback, and acquisition-spy test hooks
  proving no fetch, attachment persistence or upstream mutation for denied resources.
  predecessor: T8.
  satisfies: TR-3, TR-15.

- [ ] T10 Implement the direct CLI and local MCP invocation paths for both poll
  operations through the protected launcher, the same principal resolution and the
  authoritative owner index, with no surface-private ownership lookup and no
  principal switch through tool payloads.
  predecessor: T9.
  satisfies: TR-1, TR-5, TR-8, TR-13.

- [ ] T11 Implement the error mapping table end to end: HTTP status and stable code,
  CLI exit code, MCP failed tool result (`isError: true`) carrying
  `{"error":"<code>"}` text, the protocol-error boundary, and secret-free text and
  audit records; carry `forward_cursor_epoch_changed` and
  `forward_poll_unsupported` unchanged from the frozen change.
  predecessor: T10.
  satisfies: TR-4, TR-10.

- [ ] T12 Execute the full TC-01 through TC-39 synthetic matrix, including the
  acquisition-spy rows, in an isolated environment and record every command, output
  and exit code; missing cases block the change.
  predecessor: T11.
  satisfies: TR-1..TR-15 (acceptance evidence).

- [ ] T13 Re-run the repository gates (format, locked build, tests, strict lint,
  generated-freshness and diff checks), refresh the owning project documentation, and
  record every command with its exit code.
  predecessor: T12.
  satisfies: TR-1..TR-15 (delivery gate).

- [ ] T14 Stop at the non-draft pull-request handoff for independent review and the
  standing merge gate; perform no release, deployment, credential, cursor-key or
  consumer-repin action.
  predecessor: T13.
  satisfies: TR-1..TR-15 (rollout boundary).
