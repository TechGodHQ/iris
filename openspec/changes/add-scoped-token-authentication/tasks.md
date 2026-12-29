# Tasks: Scoped Service-Token Authentication Contract

This file is the living execution plan for the COD-493 scoped-token
specification. Every task is unchecked because this PR is
specification-only. Owners and predecessors are planning boundaries; they
do not authorize runtime authentication, credential actions, migration,
release, deployment or live-probe work from this PR.

## Specification and policy gates

- [ ] T1 — **Owner: Iris PM / COD-493 review; predecessor: none — this
  specification gate.** Review `proposal.md`, `design.md`,
  `specs/scoped-token-authentication/spec.md` and this task plan. Confirm
  the authority model, trust boundaries, unsupported cases, token
  lifecycle, private trusted-context seam, authorization matrix,
  compatibility proposal, reserved decisions and acceptance matrix. Keep
  frozen sibling changes byte-unchanged. This task is the review of the
  four artifacts only; it grants no runtime authority.

- [ ] T2 — **Owner: Shiv; predecessor: T1.** Record dispositions for the
  reserved decisions R1-R10 that the dependent implementation slices
  require: authority backend, issuance/revocation interface, token
  representation, lifetime/renewal, revocation and cache bound, scope
  taxonomy, source-grant and per-source-secret retirement, local-execution
  trust policy, admin ownership/quorum, and migration timeline. Unanswered
  questions block only their dependent slices; no drafting choice becomes
  policy by silence.

## Core authority and context

- [ ] T3 — **Owner: future implementation ticket (iris-core);
  predecessor: T1/T2.** Add zero-I/O typed values for token identity,
  principal/client identity, scopes, source/resource grants, token state,
  authority generation and the private trusted context. Implement
  deterministic validation helpers for header shape, digest comparison,
  expiry/skew, generation floor and scope/grant decisions. No network,
  filesystem, provider, credential or logging I/O in core. Cover every
  pure case with synthetic vectors derived from the STA matrix.

- [ ] T4 — **Owner: future implementation ticket (durable authority);
  predecessor: T2/T3 and an approved storage decision.** Implement the
  selected authority store: digest-only token records, atomic mint, grant
  change and revocation, monotonic authority generation, unique digest
  index, transactional reads, restart durability and independent-process
  visibility. If a schema migration is required, create a separate reviewed
  migration gate before writing migration code. Demonstrate that concurrent
  writers cannot fork state and that restore below the generation floor
  fails closed.

## Server authorization composition

- [ ] T5 — **Owner: future implementation ticket (iris-server);
  predecessor: T3/T4.** Replace the split static middleware with one
  composed authorization decision: credential extraction, authority
  validation, scope check, resource/source ownership resolution, trusted-
  context construction and handler dispatch. Preserve the `/health`
  liveness exemption only; return the reviewed secret-safe 401/403/503
  shapes before any handler, provider or store effect. Add no global
  credential, second header, query-string credential or localhost bypass.

- [ ] T6 — **Owner: future implementation ticket (iris-server ingest);
  predecessor: T3/T5 and the authoritative source-registration model.**
  Compose `POST /ingest` inside the common gate: authenticate first, read
  the bounded body second, require `iris.ingest.write` plus the exact
  registered source grant (or the explicitly configured per-source-secret
  compatibility form), and only then write the batch. Prove that no
  global-token-only, unregistered-source, mismatched-source or
  carve-out path reaches the store, and that authentication precedes body
  parsing.

- [ ] T7 — **Owner: future implementation ticket (ownership boundary);
  predecessor: T3/T5.** Implement the shared source/resource ownership
  resolver for threads, contacts, messages, attachments, provider
  instances, SSE filters and ingest sources. An explicit provider argument
  narrows but never widens grants. Resolve nested attachment and archive
  references before content read or send. Denials must perform zero
  provider calls, content reads, writes or orphan creation, and must not
  leak another source's existence.

- [ ] T8 — **Owner: future implementation ticket (SSE);
  predecessor: T3/T5/T7 and the R5 disposition.** Authorize
  `GET /v1/events` by header credential and `iris.events.read` before the
  stream starts, filter by source grants, reject query-string/cookie
  credentials, and terminate an admitted stream within the approved bound
  after revocation. A reconnect requires a current token. Keep the
  bounded process-local SSE broker separate from durable authority and
  history.

## Interfaces and modes

- [ ] T9 — **Owner: future implementation ticket (generated/admin
  boundary); predecessor: T2/T5 and an approved interface decision.**
  Implement mint/list/revoke through the selected operator interface, or
  declare a private loopback admin API once in `api/operations.yaml` and
  project it through Hydra. Require the reserved `iris.admin` authority,
  keep the interface disabled to ordinary consumers, return the raw token
  exactly once and never log or store it. A missing generator capability
  becomes a compliant interface handoff, not a handwritten parallel
  surface.

- [ ] T10 — **Owner: future implementation ticket (CLI/MCP);
  predecessor: T2/T5/T9.** Implement explicit local-process and remote
  HTTP invocation modes for the compiled CLI and MCP host. Local execution
  carries `LocalProcess` provenance and no remote token; remote execution
  requires a token and the operation scope; unsupported remote modes report
  unavailable. Tokens must not appear in argv, prompts, tool descriptions,
  transcripts or logs. Diagnostics are secret-safe and exit behavior is
  deterministic.

- [ ] T11 — **Owner: future implementation ticket (acceptance);
  predecessor: T3-T10.** Execute every `STA-01` through `STA-29` case with
  deterministic synthetic fixtures, no live sends, no production
  credentials, no real inbox/attachment data and no production network.
  Record each command or procedure, expected result, actual output, exit
  status and effect counters. Add the mandatory positive controls (valid
  token allow, valid scope allow, valid ingest allow, authorized SSE
  handshake). Missing or skipped evidence is unverified and blocks
  rollout.

- [ ] T12 — **Owner: future implementation ticket (restart and
  revocation evidence); predecessor: T4/T5/T11.** Prove the authority
  across process restart, an independent process sharing the store,
  admission/revocation races, the approved cache bound, unavailable
  authority, restore generation safety and SSE termination at the exact
  implemented commit. No process-local memory or static bearer may
  substitute for authority state.

- [ ] T13 — **Owner: future implementation ticket (compatibility and
  migration); predecessor: T2/T5/T10/T12 and a fresh operator migration
  decision.** Implement explicit mode configuration, safe dual-mode
  enrollment, static-bearer rollback, per-source-secret compatibility and
  retirement, and consumer failure behavior. Mode changes are
  configuration-only and must not delete token records, audit evidence or
  revocation state. No migration, credential action or retirement is
  performed without separate authority.

- [ ] T14 — **Owner: Shiv / separately authorized rollout;
  predecessor: T11-T13 and a fresh explicit authorization.** If and only
  then perform environment enablement, credential creation and any consumer
  enrollment. This task remains unchecked and unauthorized by this
  specification PR; no deployment, release, publication, consumer repin or
  security-policy adoption is implied by completing any earlier task.
