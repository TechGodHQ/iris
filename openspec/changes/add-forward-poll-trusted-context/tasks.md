# Tasks: Forward Poll Trusted Context

Status: PROPOSED. This file records ordered, unchecked task nodes for the **later,
separately authorized implementation change**. No task in this list is executed by
IRIS-89, which is documentation only.

Requirement identifiers used below map to
`specs/forward-poll-trusted-context/spec.md` in declaration order:

| ID | Requirement |
| --- | --- |
| R1 | (a) Poll continuations bind one authenticated principal resolved per surface |
| R2 | (b) Continuation validation performs no provider I/O |
| R3 | (c) The reader principal holds exactly five enumerated read grants |
| R4 | Missing or unknown credentials are rejected before cursor parsing |
| R5 | Cursor associated data binds operation, principal, instance, and query |
| R6 | The owner index is a trusted local projection with explicit provenance |
| R7 | Cold start, restart, and incomplete acquisition fail closed |
| R8 | Shared-process surfaces read one authoritative owner view |
| R9 | Ambiguous or colliding owners are never resolved by provider I/O |
| R10 | Rejections map to explicit, secret-free errors |
| R11 | Empty pages and continuations preserve bindings |

## Implementation tasks

- [ ] T1 Freeze this specification through independent review; record that approval
  changes no runtime behavior and that the frozen forward-poll artifacts are
  untouched.
  predecessor: none (specification gate G1).
  satisfies: R1-R11 (review gate).

- [ ] T2 Add provider-free principal types to the core crate: a principal context
  carrying a stable principal identity and grants, plus grant validation for exactly
  the five reader operations. No I/O, no clocks, no provider access.
  predecessor: T1.
  satisfies: R1, R3, R4.

- [ ] T3 Add the pure cursor binding encoder and comparator for contract version,
  operation, principal identity, instance identity, instance incarnation and
  canonical query binding, with the fixed rejection ordering and no I/O.
  predecessor: T2.
  satisfies: R2, R5, R10.

- [ ] T4 Implement the per-surface authentication adapters for HTTP, direct CLI and
  local MCP that resolve a presented credential to the principal context under
  COD-493's contract, rejecting absent, unknown and revoked credentials before cursor
  parsing, with no default principal.
  predecessor: T3.
  satisfies: R1, R3, R4.

- [ ] T5 Add pure owner-index types and lifecycle transitions: record shape,
  restricted provenance, idempotent creation, owner replacement with sequence
  advance, retirement, ambiguity state and collision isolation.
  predecessor: T4.
  satisfies: R6, R9.

- [ ] T6 Add durable owner-index acquisition and locking-backed shared storage for
  the server and local surfaces, with coverage epochs, cold-start and restart
  behavior, and zero provider I/O on the validation path.
  predecessor: T5.
  satisfies: R2, R6, R7, R8.

- [ ] T7 Add `poll_messages` and `poll_threads` to `api/operations.yaml` and wire the
  generated surfaces so continuation validation precedes any provider page read, with
  bootstrap behavior unchanged from the frozen change.
  predecessor: T6.
  satisfies: R2, R5, R7, R11.

- [ ] T8 Implement the direct CLI and local MCP invocation paths for both poll
  operations through the same principal resolution and authoritative owner index, with
  no surface-private ownership lookup.
  predecessor: T7.
  satisfies: R1, R5, R8.

- [ ] T9 Implement the error mapping table end to end: HTTP status and stable code,
  CLI exit code, MCP JSON-RPC error, with secret-free text and audit records.
  predecessor: T8.
  satisfies: R10.

- [ ] T10 Execute the full TC-01 through TC-28 synthetic matrix in an isolated
  environment and record every command, output and exit code; missing cases block the
  change.
  predecessor: T9.
  satisfies: R1-R11 (acceptance evidence).

- [ ] T11 Re-run the repository gates (format, locked build, tests, strict lint,
  generated-freshness and diff checks), refresh the owning project documentation, and
  record every command with its exit code.
  predecessor: T10.
  satisfies: R1-R11 (delivery gate).

- [ ] T12 Stop at the non-draft pull-request handoff for independent review and the
  standing merge gate; perform no release, deployment, credential, cursor-key or
  consumer-repin action.
  predecessor: T11.
  satisfies: R1-R11 (rollout boundary).
