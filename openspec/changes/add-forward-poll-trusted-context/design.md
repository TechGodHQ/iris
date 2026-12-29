# Design: Forward Poll Trusted Context

Status: PROPOSED. This is a documentation-only specification gate for IRIS-89. If
approved, it freezes the principal-binding and trusted-owner-index decisions that a
future, separately reviewed implementation change will consume. No runtime
behavior, credential, key, migration, release, deployment or consumer repin is
changed or claimed by this document.

This revision incorporates the D1-review corrections F-A through F-G on the same
four documentation files: the ratified R1-R8 and the unexecuted F01-F18 are traced
in §Traceability; owner records are candidates until a closed-world coverage
certificate resolves them; local MCP domain failures are failed tool results; the
two remaining frozen cursor codes are carried unchanged; and the Hydra
request-context seam, launched-service authentication and reader
acquisition/effects contracts are explicit requirements. The scope remains
documentation only.

## Baselines

- Repository baseline for every source citation below:
  `origin/main` `95d3487f23f3cf1008f19aa3c83a346b76c3e007` (clean isolated
  worktree). The PR branch was updated from `017a50e622d1ed8011a81cef2ccad50b6278e5f7`
  to this head; the twenty intervening commits (IRIS-88 through the COD-493 docs
  merge) changed the shared live-query service, the instance-scoped list paths and
  the retained v2 reads, so every citation below was re-read at this head. Line
  numbers are from this head; the implementation change must re-verify them rather
  than trusting this document.
- Frozen sibling: `openspec/changes/add-forward-poll-cursors/` remains the
  authority for the polling operations, page shapes, cursor representation,
  size/lifetime limits, key rotation and all four stable outcomes
  (`invalid_forward_cursor`, `forward_cursor_auth_unavailable`,
  `forward_cursor_epoch_changed`, `forward_poll_unsupported`). It is referenced
  only and is not edited here.
- Related contracts, referenced and not superseded:
  `openspec/changes/add-http-oauth/` (HTTP wire and authorization contract, merged
  as docs) and COD-493 (scoped service-token lifecycle and authorization
  composition, merge `95d3487` as its own specification change). Where a
  credential resolves to a principal, COD-493 is the authority; this change
  specifies what the resolved principal is bound into and when it must be present.

## Verified current shape

Every claim below was re-verified at the baseline head; the implementation change
must re-verify at its own base.

- `crates/iris-core/src/provider.rs:58` declares `MessageProvider`; its read
  methods are provider I/O only: `list_threads` (`:71`), `list_messages` (`:79`),
  `list_contacts` (`:87`). No principal, grant or owner-lookup surface exists on
  the trait.
- `crates/iris-core/src/model.rs:114-122` gives `Thread` an optional
  `provider_instance` (`:121-122`); `:12-20` gives `Contact` the same (`:19-20`);
  `Message` (`:64-81`) carries `source` (`:70`) but no `provider_instance`, so
  message instance identity cannot be read from the message payload.
- `crates/iris-server/src/app.rs:20-41` holds a process-local best-effort
  `thread_owners` map (`:24`) and one optional deployment-wide `api_token`
  (`:40`).
- `crates/iris-server/src/routes.rs:150-176`: `api_auth` is a single static bearer
  comparison with no operation principal, and it admits every route when no token
  is configured (`:155`).
- `crates/iris-server/src/routes.rs:807-844`: `provider_for_thread` consults the
  process-local cache, then falls back to provider `list_threads` I/O on a miss,
  returning not-found only after every provider was listed; `cache_thread_owners`
  writes with no provenance, incarnation, epoch or lifecycle.
- `crates/iris-providers/src/live.rs:16-27,190-274`: the shared live read service
  resolves an unscoped `list_messages` provider through the same best-effort cache
  and provider `list_threads` scan (`provider_for_thread`, `:240-274`); the HTTP
  list handlers instantiate it (`routes.rs:522,540,554`), so HTTP, CLI and MCP
  share that read path.
- `crates/iris-mcp/src/lib.rs:292-306`: local MCP resolves the sending provider by
  provider `list_threads` I/O on every lookup; its list tools call the shared live
  service (`:128-166`).
- `crates/iris-cli/src/commands.rs:140-172`: the direct CLI list paths use the
  shared live service with only an optional `provider_instance`; without it, reads
  fan out over every configured provider and no per-operation principal exists.
- `api/operations.yaml:3,30,69,91,125,211,248,279`: the generated operations today
  are the v1 and retained v2 list operations, send, audit, ingest and subscribe.
  No `poll_*` operation exists yet, so the frozen change's implementation task
  remains unchecked. That matches the ticket premise and is why this change must
  not claim a poll surface already exists.
- `crates/iris-providers/src/config.rs:110-113`: named configured instances are a
  keyed map whose keys form the stable instance id, distinct from the static
  provider type.
- `crates/iris-server/src/routes.rs:104,294-310`: `list_providers` is a handwritten
  HTTP route built from in-process provider metadata;
  `crates/iris-cli/src/main.rs:45` and `crates/iris-cli/src/commands.rs:395` expose
  the CLI equivalent. It is absent from `api/operations.yaml`, and local MCP has no
  equivalent, so this change must not assert that a generated `list_providers`
  operation exists.
- No occurrence of `principal` exists in `crates/` or `api/` at this baseline.

## Principal binding

### Resolved identity

A surface authentication adapter accepts a presented credential and returns either
one `PrincipalContext` or an explicit rejection. `PrincipalContext` carries:

- `principal_id` — the credential's stable opaque principal subject;
- `grants` — the enumerated operation grants, in the reader case exactly the five
  in decision (c);
- `credential_epoch` — an opaque, non-reversible reference used only to detect a
  revoked or superseded credential, never included in any cursor or error text.

Resolution is per surface: HTTP resolves from the verified credential at the
request boundary; direct CLI resolves from the credential the protected launcher
supplies for that invocation; local MCP resolves from the credential the protected
launcher supplied at session start. In all three, the identity is the credential
subject — never a constant, a transport channel, a credential digest, an OS user,
or a request parameter — and resolution never reads ambient environment variables
or shared process state. §Launched-service authentication defines how the local
surfaces prove that credential.

### Decision (a) — identity bound into the cursor per surface

| Surface | Bound identity | Prohibited sources |
| --- | --- | --- |
| HTTP | `PrincipalContext.principal_id` from the verified credential | constant, channel, token digest, OS user, query/body parameter |
| Direct CLI | `PrincipalContext.principal_id` from the invocation's launcher-supplied credential | constant, channel, token digest, OS user, command flag |
| Local MCP | `PrincipalContext.principal_id` from the launch-verified session credential | constant, channel, token digest, OS user, tool argument |

The bound value is the same stable `principal_id` for the same credential on every
surface. There is no default principal: absence is a rejection, not an anonymous
identity. Absent, unknown, expired and revoked credentials are rejected during
authentication, before any cursor parse.

### Associated data derivation

The cursor AEAD associated data (the representation and key handling remain the
frozen change's) is a canonical, length-prefixed, UTF-8 encoding of:

1. `contract_version` — the frozen change's version tag;
2. `operation` — `poll_messages` or `poll_threads`;
3. `principal_id` — the resolved principal from decision (a);
4. `instance_id` — the stable configured instance id;
5. `instance_incarnation` — a server-owned generation value for that instance's
   configuration lifetime, so a cursor cannot survive an instance replacement
   unnoticed;
6. `query_binding` — for `poll_messages` the exact Iris thread identity; for
   `poll_threads` the empty canonical value. The page-size limit is not bound.

Canonicalisation is: field order fixed, each value encoded as its byte length then
its bytes, no provider-specific or human-readable text. Any mismatch, malformed or
truncated value, or unsupported version is the frozen change's invalid-cursor
rejection, before any provider call. The cursor plaintext carries only the frozen
change's provider position; it never carries principal, instance, thread or
credential material. The cursor-binding interpretation is versioned by the frozen
change's `contract_version`; the auth-policy interpretation is versioned by
COD-493's own generation. Neither is the Iris package version, and no software,
protocol or release bump is inferred from this change. A cursor is never an
authorization capability: every
admission revalidates credential status, principal status, current grants and
every binding, so a leaked same-principal checkpoint cannot widen authority.

## Launched-service authentication (R1/F06/F07)

The local surfaces do not have an imaginary per-message caller. A protected
launcher authorizes a specific service invocation, explicitly supplies its
presented credential, verifies the credential against independently protected
deployment policy, and binds exclusively controlled input/output descriptors to the
service. Validation of files and descriptors is against substitution and
inheritance races, not merely a path's ownership before opening; no arbitrary
current working directory or caller-chosen configuration root is a trust root.

- **Direct CLI.** Proof is per invocation. The invocation's credential is the one
  the bound descriptor supplies; a command flag, environment variable, or ambient
  file cannot substitute for it.
- **Stdio MCP.** Proof is per launched session. The launcher records the active
  session and checks the active record on every admitted `tools/call`, so a stale,
  replaced or revoked session is rejected between calls. Expiry is re-checked
  between calls; a credential revoked while a session is open takes effect for
  subsequent admissions after the declared update commit.
- **Controllers.** Shared controllers deliberately share the launched service
  authority. The launcher does not independently authenticate pipe writers,
  terminal users or forwarded human subjects, and the session principal cannot be
  switched through a tool payload. Relocation or relaunch is an identity change,
  never a silent continuation.
- **No downgrade matrix.** A reader-bound launcher or session cannot omit or
  corrupt its credential to obtain legacy local authority; protected new polling
  always requires trusted context even when the deployment-wide legacy token is
  unset; a legacy credential can never become a principal for new polling; and a
  recognized new credential denied at one route is never retried as a legacy,
  global or ingest credential. Existing trusted-user local commands remain outside
  this service boundary, not a reader escape hatch.

Bare principal configuration remains ineligible. The later implementation proves
these rules with TC-34 through TC-37; file-descriptor substitution, argv/stdout
secrecy and cross-process concurrency acceptance execute in gate G4.

## Trusted owner index

### Decision (b) — no provider I/O before continuation validation

The validation path is: trusted verifier and policy availability, credential and
session authentication, operation grant, bounded syntax, cursor key availability,
cursor authentication and binding comparison, owner resolution including coverage
certificate evaluation, and rejection mapping. It performs zero provider calls. A
miss, an empty index, a stale epoch, an uncovered candidate or an ambiguous entry
is rejected — never repaired by listing provider threads or by any other provider
call. Provider I/O is permitted only after validation passes, and only for the
operation's page read.

The frozen sibling's permitted post-validation minimal mailbox metadata read to
compare UIDVALIDITY (`add-forward-poll-cursors/specs/forward-poll-cursors/spec.md:35`,
`add-forward-poll-cursors/design.md:23`) sits outside this change's zero-I/O
validation path and may return `forward_cursor_epoch_changed` before any source
listing. It is not a validation-time discovery call and must not be widened into a
listing.

### Record, candidate set, and provenance

One authoritative index maps `thread_id` to a record:

- `candidates` — an ordered set, each entry carrying `instance_id`,
  `instance_incarnation`, `provenance`, the observation sequence that produced or
  last confirmed it, and `coverage_epoch`;
- `sequence` — monotonic per-index observation counter;
- `coverage_epoch` — the latest acquisition epoch that produced or last confirmed
  any candidate;
- `state` — candidate, resolved, ambiguous, or retired;
- `resolution` — for a resolved record, the instance and the certificate epoch
  that established uniqueness.

Provenance is restricted to trusted Iris-controlled observations: server
acquisition listing, normalized ingest batch naming an instance, or explicit
operator-configured enumeration. Cursor contents, thread or message identifiers,
request parameters and any provider call made during continuation validation
contribute no provenance. An operator exclusive-owner assertion is labelled trust,
not exhaustive upstream observation; when uniqueness cannot be established,
unavailable is the honest answer.

### Lifecycle

- **Creation.** The first trusted observation inserts one record keyed by the exact
  thread identity with one candidate. The record state is candidate, not resolved;
  re-applying the same observation is idempotent.
- **Merge.** A later trusted observation that reports a different instance for the
  same thread merges a second candidate, advances `sequence` and `coverage_epoch`,
  and preserves the earlier candidate. The record remains candidate or becomes
  ambiguous unless a certificate-backed resolution applies. Continuations bound to
  a superseded candidate instance or incarnation fail the bound comparison before
  any provider call.
- **Removal.** When a configured instance is disabled or removed, its candidates
  are retired in the same acquisition epoch; continuations bound to that instance
  are rejected before any provider call with the retired-instance error.
- **Ambiguity.** Two instances reporting the same thread identity, or disagreeing
  observations without a superseding closed-world certificate, set the record state
  to ambiguous. `poll_messages` then rejects with the ambiguous-owner error and no
  instance is chosen by fallback. Only an explicit operator provenance or a later
  certificate showing exactly one reporting instance can resolve ambiguity; this
  change does not grant the operator action, and a certificate never erases the
  conflicting candidates.
- **Collision isolation.** Records are keyed by the exact Iris thread identity.
  Provider-specific identifier text is never used as a key, so colliding text from
  two instances cannot merge or leak records.
- **Restart and namespace.** Registry loss or rebind invalidates previous
  authority. Unrelated thread inserts do not invalidate other records' epochs.
  Principal, credential and namespace identifiers are not silently recycled; a
  restored stale snapshot cannot resurrect retired authority.

### Closed-world coverage certificates (R5/F11)

A record is uniquely resolved only from a closed-world coverage certificate
published for its coverage epoch. The certificate attests that every enabled
configured instance at that epoch was completely covered by the acquisition (a
single protected manifest may declare the instance universe). One observation, a
bounded list, one authorized instance or an ingest row is not a certificate.

- A single-candidate record without a certificate remains candidate; a continuation
  for it is rejected with the coverage-insufficient error, distinct from the
  ambiguous-owner error.
- A certificate that covers the universe and shows exactly one reporting instance
  promotes the record to resolved at the certifying epoch; the continuation then
  passes the owner stage without any provider call.
- A pending conflict must be committed or admissions fenced before another
  unique-owner admission; stale compare-and-swap writes preserve the conflicting
  candidate. A conflict never produces a first-writer or last-writer choice.

### Decision (c) — reader grants are exactly five read operations

The reader principal holds exactly: `list_providers`, `list_threads`,
`list_messages`, `poll_threads`, `poll_messages`. Everything else is rejected by the
authorization guard before a handler runs, including manual discovery, status,
attachment, SSE, generated write and ingest entrypoints. Grants are enumerated per
operation and exact instance/incarnation, with any enforceable explicit thread set.
`read:true` and capability flags are never grants, and unknown operations deny.
`list_providers` is static discovery built from in-process configured metadata
(`routes.rs:294-310`) and performs no provider call; it is not a generated
operation at this baseline and this change does not assert otherwise.

### Cold start, restart, shared process

- **Cold start.** Empty or uninitialized index: continuations are rejected with the
  incomplete-index error; bootstrap (no cursor) still returns the frozen change's
  checkpoint without inventing ownership.
- **Restart.** A durable index with a coverage epoch resumes validation. Without
  one, the process behaves as a cold start. Validation never rebuilds the index from
  provider I/O.
- **Shared process.** All surfaces in one process, and all local processes sharing
  a data root, read one authoritative index through a locking-backed view, with one
  generation-checked publication protocol for auth policy, keyring, instance and
  registry state. A process-local cache is allowed only when checked against the
  authoritative coverage epoch and generation; a stale cache fails closed and never
  falls back to provider I/O. Old in-flight admissions may finish only within the
  declared bound; revocation takes effect for subsequent admissions after commit.

## Reader acquisition and effects (R2/R3/F04)

Reader grants authorize only explicitly scoped normalized reads. They authorize no
send, ingest, flag or mark-read mutation, delete, subscription, attachment-content
acquisition/fetch/storage, or administration. Provider adapters used by the reader
must avoid those effects; current hydration implementations are not automatically
eligible, and until a compliant adapter exists the affected reader operation is
unavailable rather than falling back to legacy acquisition. Post-fetch filtering of
a mailbox-wide body window is not an exact-thread acquisition boundary: an
operation, instance or thread grant is enforced before broader content acquisition,
and a provider that cannot honor a requested attenuation without fetching outside
it leaves that operation/scope combination unavailable, never widened.

A normal successful-read operational audit, if required, is separately bounded
service-owned metadata, never caller ingest authority or a license to persist
attachment or message content. Rejected calls perform no provider or domain-store
work; protected control-plane reads needed to authenticate and resolve authority
are not counted as forbidden provider I/O. The later implementation adds
acquisition spies around provider adapters and proves, beyond public return values,
that denied resources produce no fetch, attachment persistence or upstream
mutation and that allowed reader calls produce no mutation or attachment
acquisition (TC-38, TC-39).

## Opt-in generated-surface request context (R7/F-E)

Decision (a) is not implementable on the generated HTTP surface today: the
generated unary and raw handlers accept only state, query and JSON extractors, and
`GenerateConfig` has no request-context hook. The local read-only Hydra clone at
HEAD `b36ac5f3` confirms `GenerateConfig` still carries only dispatch target, state
type, SSE prefix and raw targets (`crates/hydra-codegen/src/lib.rs:27-46`); the D1
review verified the generated handler signatures at Hydra main `ba8e8b4`.

The required seam is an explicit opt-in, consumer-owned request-context extractor
plus a typed **separate** dispatch argument and a typed rejection path mapped by
the consumer. The extractor takes context from request parts before any
body-consuming extractor or provider work. No principal or identity is deserialized
from public JSON, inferred from operation names, read hints or paths, or read from
shared application state, task-local/global storage or tool manifests.

- **Opt-in scope.** The opt-in declares whether it applies project-wide or to an
  explicitly declared operation set; route/operation metadata is generated from the
  single operation definition, not a second hand-maintained poll route table.
- **Mixed legacy/new coexistence.** Non-opted-in operations and legacy requests
  keep byte-identical outputs. Missing context for a protected new operation takes
  the unavailable rejection path without dispatch, and a legacy context never
  authorizes new polling.
- **Dependency.** The Hydra-side capability is a separate bounded dependency in
  TechGodHQ/hydra with its own ticket, current-scope five-check gate and independent
  countersign, ordered before the per-surface adapters (T5) and the generated poll
  wiring (T8). This change authorizes no Hydra edit, release or repin. A raw-request
  escape hatch is not a substitute for these unary operations, and no handwritten
  parallel poll route or generated-file edit is authorized.

Acceptance for the seam (TC-31 through TC-33): two simultaneous requests with
distinct contexts, missing or rejected extraction with zero dispatch, forged
identity fields ignored, mixed legacy/new routing, extraction before body/provider
work, and unchanged example outputs for non-opted-in consumers.

## Error mapping

These are PROPOSED surface mappings. The authorization-related codes are
reconciled with COD-493's matrix during implementation; the cursor codes belong to
the frozen change and are not renamed.

| Rejection | HTTP | Stable code | CLI | Local MCP |
| --- | --- | --- | --- | --- |
| Missing credential | 401 | `authorization_required` | non-zero exit, same code | failed tool result, same code |
| Unknown principal | 401 | `unknown_principal` | non-zero exit, same code | failed tool result, same code |
| Revoked or expired credential | 401 | `credential_revoked` | non-zero exit, same code | failed tool result, same code |
| Attenuated grant | 403 | `insufficient_scope` | non-zero exit, same code | failed tool result, same code |
| Invalid or wrong-bound cursor (frozen change) | 400 | `invalid_forward_cursor` | non-zero exit, same code | failed tool result, same code |
| Missing cursor key (frozen change: unavailable cursor-key configuration only) | 503 | `forward_cursor_auth_unavailable` | non-zero exit, same code | failed tool result, same code |
| Unknown thread, no owner | 404 | `thread_not_found` | non-zero exit, same code | failed tool result, same code |
| Ambiguous owner | 409 | `owner_ambiguous` | non-zero exit, same code | failed tool result, same code |
| Insufficient coverage for unique ownership | 409 | `owner_coverage_insufficient` | non-zero exit, same code | failed tool result, same code |
| Incomplete index or stale epoch | 409 | `owner_index_incomplete` | non-zero exit, same code | failed tool result, same code |
| Retired instance | 409 | `owner_instance_retired` | non-zero exit, same code | failed tool result, same code |
| Cursor epoch changed (frozen change) | 409 | `forward_cursor_epoch_changed` | non-zero exit, same code | failed tool result, same code |
| Polling unsupported by provider (frozen change) | 422 | `forward_poll_unsupported` | non-zero exit, same code | failed tool result, same code |
| Protocol error: malformed JSON-RPC, unknown tool, invalid call envelope | transport-level, no domain status | none — never a domain stable code | not applicable | JSON-RPC protocol error, never a tool result with a domain code |

On local MCP, every known-tool domain, cursor, capability and context failure for
an admitted call is a failed tool result (`isError: true`) whose text content is
exactly the stable `{"error":"<code>"}` JSON; the stable code is identical across
surfaces. Protocol errors keep their reviewed protocol shape and never carry a
domain code. A startup or session admission failure is a separate documented
failure, never a successful tool result and never a generic `-32000` domain
substitute.

Error text, logs, audit records and cursor values never contain credential
material, principal secrets, cursor plaintext, or provider-specific identifiers.
Rejection ordering is fixed: trusted verifier/policy availability, then credential
and session authentication, then authorization, then bounded syntax, then cursor
key availability, then cursor authentication and binding, then owner resolution
including coverage certification, then provider capability/metadata/page read.
Missing context wins where required context is not evaluable; wrong-bound
continuation returns `invalid_forward_cursor` when sufficient trusted context
exists, and no claim of authentication is made when decryption could not be
evaluated.

## Dependencies and seams

- **COD-462** owns the HTTP wire and authorization contract. This change references
  it and does not restate its scheme, discovery, validation order or migration
  rules.
- **COD-493** owns the credential-to-principal lifecycle and authorization
  composition. This change consumes a `PrincipalContext` interface and defines only
  what is bound into cursors and what must be present at validation. It does not
  restate token format, issuance, revocation or scope composition.
- **Hydra request-context seam** is a separate bounded dependency in
  TechGodHQ/hydra with its own ticket, current-scope five-check gate and independent
  countersign. It must land before the Iris per-surface adapters (T5) and generated
  poll wiring (T8). This change authorizes no Hydra change, release or repin.
- **COD-463** consumes this change. It stays Backlog until this change is merged and
  reviewed; no implementation slice starts from this document.
- **Frozen change** `add-forward-poll-cursors` supplies the operation, page, cursor
  and error vocabulary, including `forward_cursor_epoch_changed` and
  `forward_poll_unsupported`. If this change and the frozen change ever disagree,
  the frozen change wins for its own fields and the conflict is recorded rather
  than absorbed silently.

## Reserved decisions and stop-and-ask

Decisions (a)–(c) are fully specifiable inside the approved design target, so this
change does not open a ruling request. No decision in this document is reserved to
the operator for the specification itself: release, deployment, credential
provisioning, cursor-key provisioning and rotation, consumer repin, the Hydra
capability's implementation and any authorization-policy change remain outside
this change and require their own authority. If the later implementation discovers
that (a), (b) or (c) cannot hold without a new operator decision, it must stop and
file one bounded ruling request rather than choosing. Rollback disables new
policy/polling rather than reinterpreting new credentials or cursors as legacy
ones; no automatic resend, rebootstrap or dropped checkpoint follows.

## Traceability of ratified corrections (R1-R8, F01-F18)

The ratified corrections are R1-R8 of `comment:51eca493-cd11-4b53-b557-6d25b7a7a4dd`
and the threat matrix F01-F18 of `comment:68d71af0-a26c-4004-97a1-dae2679b09a6`.
This table is the only place those identifiers are used; `tasks.md` uses TR-1
through TR-15 for the requirements of this specification.

| Ratified | Carrying requirement | Carrying scenarios and disposition |
| --- | --- | --- |
| R1 | TR-13 | TC-34, TC-35, TC-36; decision (a) local MCP row |
| R2 | TR-15 | TC-38, TC-39 |
| R3 | TR-15 | TC-38, TC-39; scope-before-acquisition in the requirement text |
| R4 | TR-13 | TC-37; TR-3 via TC-22 |
| R5 | TR-6, TR-14 | TC-13, TC-29, TC-30; cold start/restart/shared process TC-16 through TC-19 |
| R6 | TR-10 | TC-25, TC-26; rejection-order table in §Error mapping |
| R7 | TR-12 | TC-31, TC-32, TC-33 |
| R8 | Scope boundary | proposal.md §Scope; §Reserved decisions; TC-33 legacy coexistence |

| Threat | Carried by | Disposition |
| --- | --- | --- |
| F01 | TC-01, TC-02, TC-05, TC-35; verifier, audience and policy-ancestry acceptance | Carried by COD-493 (unexecuted here) |
| F02 | TC-03; credential rotation/revocation | Carried by COD-493 (unexecuted here); no digest binding in TR-1 |
| F03 | TC-04, TC-06, TC-07 | Carried here |
| F04 | TC-22, TC-23, TC-38, TC-39 | Carried here |
| F05 | TC-04, TC-32, TC-33, TC-36 | Carried here |
| F06 | TC-34, TC-26; file-descriptor substitution and argv secrecy | In gate G4 (unexecuted here) |
| F07 | TC-34, TC-35, TC-36 | Carried here |
| F08 | TC-07 through TC-12, TC-28; frozen key-lifecycle cases | Carried by add-forward-poll-cursors (unexecuted here) |
| F09 | Error row `forward_cursor_auth_unavailable`; key lifecycle | Carried by add-forward-poll-cursors (unexecuted here) |
| F10 | TC-10, TC-16, TC-18 | Carried here |
| F11 | TC-13, TC-29, TC-30 | Carried here |
| F12 | TC-20, TC-24 | Carried here |
| F13 | TC-17, TC-18, TC-19; upstream credential rotation to one PrincipalId | TC-03 plus COD-493 (unexecuted here) |
| F14 | TC-19; cross-process CAS, barrier and mixed-generation concurrency | In gate G4 (unexecuted here) |
| F15 | TC-10, TC-11, TC-21; epoch-read ordering | TR-2 and §Error mapping |
| F16 | TC-27, TC-28; poll page semantics | Carried by add-forward-poll-cursors (unexecuted here) |
| F17 | TC-25, TC-26, TC-33; legacy list compatibility | Carried by add-forward-poll-cursors (unexecuted here) |
| F18 | TC-26, TC-37; composition and ingest acceptance | Carried by COD-493 (unexecuted here) |

## Synthetic acceptance matrix

The matrix is executed by the later implementation change, with recorded commands,
outputs and exit codes. Cases are negative-dominated by necessity; positive cases
TC-03, TC-13, TC-14, TC-17, TC-19, TC-23, TC-24, TC-27, TC-28, TC-29, TC-31,
TC-33, TC-34 and TC-39 must pass before any negative suite is trusted. Test-file
names and commands below are the intended implementation targets, not executed
evidence in this change.

| ID | Kind | Scenario | Expected | Owner | Validation |
| --- | --- | --- | --- | --- | --- |
| TC-01 | Negative | Missing credential | 401 missing credential; zero provider calls | Surface auth adapter | `cargo test -p iris-server --test trusted_context tc_01_missing_credential` |
| TC-02 | Negative | Unknown principal | 401 unknown principal; zero provider calls | Surface auth adapter | `cargo test -p iris-server --test trusted_context tc_02_unknown_principal` |
| TC-03 | Positive | One credential on three surfaces | Same principal identity; cross-surface cursor matches | Principal resolver | `cargo test -p iris-server --test trusted_context tc_03_principal_stable` |
| TC-04 | Negative | Parameter cannot substitute identity | Bound principal unchanged; foreign cursor rejected | Principal resolver | `cargo test -p iris-server --test trusted_context tc_04_parameter_not_principal` |
| TC-05 | Negative | Revoked or expired credential | 401 revoked/expired; zero provider calls | Principal resolver | `cargo test -p iris-server --test trusted_context tc_05_revoked_credential` |
| TC-06 | Negative | Attenuated grant | 403 insufficient scope; zero provider calls | Authorization guard | `cargo test -p iris-server --test trusted_context tc_06_attenuated_grant` |
| TC-07 | Negative | Cursor minted by another principal | Invalid cursor pre-I/O; no identity leak | Cursor binding | `cargo test -p iris-server --test trusted_context tc_07_wrong_principal` |
| TC-08 | Negative | Cursor bound to another instance | Invalid cursor pre-I/O | Cursor binding | `cargo test -p iris-server --test trusted_context tc_08_wrong_instance` |
| TC-09 | Negative | Cursor bound to another thread | Invalid cursor pre-I/O | Cursor binding | `cargo test -p iris-server --test trusted_context tc_09_wrong_thread` |
| TC-10 | Negative | Cold cache with valid cursor | Incomplete index; zero provider calls | Owner index | `cargo test -p iris-server --test trusted_context tc_10_cold_cache_no_discovery` |
| TC-11 | Negative | Invalid cursor with cold index | Invalid cursor; zero provider calls | Cursor binding | `cargo test -p iris-server --test trusted_context tc_11_invalid_cursor_cold_index` |
| TC-12 | Negative | Cursor bound to another operation | Invalid cursor pre-I/O | Cursor binding | `cargo test -p iris-server --test trusted_context tc_12_wrong_operation` |
| TC-13 | Positive | First observation records a candidate | One idempotent candidate with provenance and sequence; not resolved without a certificate | Owner index | `cargo test -p iris-core owner_index tc_13_create_idempotent` |
| TC-14 | Positive | Owner change merges the candidate set | Candidate joined, sequence advanced, earlier candidate preserved; old binding rejected | Owner index | `cargo test -p iris-core owner_index tc_14_update_merges` |
| TC-15 | Negative | Instance removal retires records | Retired instance error pre-I/O | Owner index | `cargo test -p iris-server --test trusted_context tc_15_instance_removed` |
| TC-16 | Negative | Cold start rejects continuations | Incomplete index; bootstrap still returns checkpoint | Owner index | `cargo test -p iris-server --test trusted_context tc_16_cold_start` |
| TC-17 | Positive | Restart with retained index | Validation resumes without discovery | Owner index | `cargo test -p iris-server --test trusted_context tc_17_restart_resumes` |
| TC-18 | Negative | Restart with incomplete acquisition | Incomplete index; no discovery during validation | Owner index | `cargo test -p iris-server --test trusted_context tc_18_restart_incomplete` |
| TC-19 | Positive | Shared-process authoritative view | Same epoch across surfaces; stale cache fails closed | Owner index | `cargo test -p iris-server --test trusted_context tc_19_shared_process_view` |
| TC-20 | Negative | Ambiguous owner | Ambiguous owner error; no fallback instance | Owner index | `cargo test -p iris-server --test trusted_context tc_20_ambiguous_owner` |
| TC-21 | Negative | Unknown thread with no owner | Unknown thread error; zero provider calls | Owner index | `cargo test -p iris-server --test trusted_context tc_21_unknown_thread_no_io` |
| TC-22 | Negative | Non-reader operation grant | 403 before handler; no mutation | Authorization guard | `cargo test -p iris-server --test trusted_context tc_22_non_reader_grant` |
| TC-23 | Positive | Static provider discovery | In-process metadata only; zero provider calls | Generated boundary | `cargo test -p iris-server --test trusted_context tc_23_static_discovery` |
| TC-24 | Positive | Colliding identifier isolation | Separate records; no cross-thread leak | Owner index | `cargo test -p iris-core owner_index tc_24_collision_isolation` |
| TC-25 | Negative | Error mapping completeness | Same stable code on HTTP, CLI, MCP; MCP failures are failed tool results; protocol errors distinct | Error mapper | `cargo test -p iris-server --test trusted_context tc_25_error_mapping` |
| TC-26 | Negative | Secret-free errors and audit | No credential, plaintext or marker strings; no domain code on protocol or admission failures | Error mapper | `cargo test -p iris-server --test trusted_context tc_26_secret_free` |
| TC-27 | Positive | Empty page retains continuation | Checkpoint valid for same bindings; no discovery | Generated boundary | `cargo test -p iris-server --test trusted_context tc_27_empty_page` |
| TC-28 | Positive | Continuation preserves bindings | All fields match; single-field change rejected | Cursor binding | `cargo test -p iris-server --test trusted_context tc_28_continuation_binding` |
| TC-29 | Positive | Closed-world certificate resolves owner | Candidate promoted to resolved at certified epoch; no provider call | Owner index | `cargo test -p iris-core owner_index tc_29_certificate_resolution` |
| TC-30 | Negative | Insufficient coverage rejected distinctly | Coverage-insufficient error pre-I/O; not ambiguous-owner | Owner index | `cargo test -p iris-server --test trusted_context tc_30_coverage_insufficient` |
| TC-31 | Positive | Two simultaneous request contexts | Each handler sees only its own typed context; no cross-request bleed | Generated boundary | `cargo test -p iris-server --test trusted_context tc_31_context_isolation` |
| TC-32 | Negative | Missing or rejected context extraction | Typed rejection before body/provider work; zero dispatch; forged identity ignored | Generated boundary | `cargo test -p iris-server --test trusted_context tc_32_context_rejection` |
| TC-33 | Positive | Mixed legacy and opt-in coexistence | Non-opted-in outputs byte-identical; protected call unavailable without context | Generated boundary | `cargo test -p iris-server --test trusted_context tc_33_legacy_parity` |
| TC-34 | Positive | Launcher supplies and verifies credential | Per-invocation CLI proof; per-launch stdio proof with per-call active checks; bare principal rejected | Launcher | `cargo test -p iris-server --test trusted_context tc_34_launcher_proof` |
| TC-35 | Negative | Expiry, revocation, relaunch between calls | Later call fails closed; no identity continuation; no legacy substitute | Launcher | `cargo test -p iris-server --test trusted_context tc_35_expiry_revocation` |
| TC-36 | Negative | Two controllers of one session | Shared launched authority; no principal switch via payload | Launcher | `cargo test -p iris-server --test trusted_context tc_36_two_controllers` |
| TC-37 | Negative | No downgrade to legacy authority | Reader cannot obtain legacy/global/ingest authority; legacy never becomes principal | Launcher | `cargo test -p iris-server --test trusted_context tc_37_no_downgrade` |
| TC-38 | Negative | Denied resources produce no acquisition effects | Acquisition spies show no fetch, attachment persistence or upstream mutation | Provider adapters | `cargo test -p iris-server --test trusted_context tc_38_acquisition_spies_denied` |
| TC-39 | Positive | Allowed reader calls stay effect-free | Spies show no mutation or attachment acquisition; unavailable rather than legacy fallback | Provider adapters | `cargo test -p iris-server --test trusted_context tc_39_acquisition_spies_allowed` |

## Structural validation fallback

`openspec validate add-forward-poll-trusted-context --strict` is expected to be
unavailable in the hosted runner; at drafting time `command -v openspec` returned
nothing. The following command is the recorded, repeatable structural fallback. It
checks that the four required artifacts exist and are nonempty, that the spec
declares the required requirement and scenario counts, that every requirement has
at least one scenario, that every scenario carries a WHEN and a THEN, that every
matrix case has a dedicated scenario and a well-formed six-cell matrix row, that
each of the three separable decisions is carried by exactly one identifiable
requirement, that the R1-R8 and F01-F18 trace tables are present, that tasks use
the TR namespace and are contiguously numbered with a predecessor and requirement
mapping. Run it from the repository root; exit 0 and the printed counts are the
required evidence.

```sh
python3 - <<'PY'
import pathlib, re, sys

root = pathlib.Path('.')
files = [
    'openspec/changes/add-forward-poll-trusted-context/proposal.md',
    'openspec/changes/add-forward-poll-trusted-context/design.md',
    'openspec/changes/add-forward-poll-trusted-context/tasks.md',
    'openspec/changes/add-forward-poll-trusted-context/specs/forward-poll-trusted-context/spec.md',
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
if len(reqs) < 15:
    errors.append('requirements below minimum: %d' % len(reqs))
if len(scens) < 39:
    errors.append('scenarios below minimum: %d' % len(scens))

blocks = re.split(r'^### Requirement: ', spec, flags=re.M)[1:]
for block in blocks:
    title = block.splitlines()[0] if block.splitlines() else '(empty)'
    if not re.search(r'^#### Scenario: ', block, re.M):
        errors.append('requirement without scenario: ' + title[:70])

scen_blocks = re.split(r'^#### Scenario: ', spec, flags=re.M)[1:]
for block in scen_blocks:
    title = block.splitlines()[0] if block.splitlines() else '(empty)'
    if '- **WHEN**' not in block or '- **THEN**' not in block:
        errors.append('scenario without WHEN/THEN: ' + title[:70])

for marker, label in (('(a)', 'a'), ('(b)', 'b'), ('(c)', 'c')):
    hits = [r for r in reqs if r.startswith('### Requirement: %s ' % marker)]
    if len(hits) != 1:
        errors.append('decision %s requirements: %d' % (label, len(hits)))

matrix_ids = sorted(set(re.findall(r'\bTC-\d{2}\b', design)))
spec_ids = set(re.findall(r'\bTC-\d{2}\b', spec))
if len(matrix_ids) < 39:
    errors.append('matrix case count below minimum: %d' % len(matrix_ids))
for case in matrix_ids:
    if case not in spec_ids:
        errors.append('matrix case absent from spec: ' + case)
rows = [line for line in design.splitlines()
        if re.match(r'^\|\s*TC-\d{2}\s*\|', line)]
if len(rows) != len(matrix_ids):
    errors.append('matrix rows %d != unique cases %d' % (len(rows), len(matrix_ids)))
for row in rows:
    cells = [cell.strip() for cell in row.strip('|').split('|')]
    if len(cells) != 6 or any(not cell for cell in cells):
        errors.append('matrix row not 6 nonempty cells: ' + row[:90])

scenario_ids = set(re.findall(r'^#### Scenario: (TC-\d{2})\b', spec, re.M))
for case in matrix_ids:
    if case not in scenario_ids:
        errors.append('matrix case without dedicated scenario: ' + case)

if '## Traceability' not in design:
    errors.append('design missing traceability section')
for number in range(1, 9):
    marker = '| R%d |' % number
    if marker not in design:
        errors.append('trace table missing ratified R%d row' % number)
for number in range(1, 19):
    marker = '| F%02d |' % number
    if marker not in design:
        errors.append('trace table missing F%02d row' % number)
if re.search(r'^\|\s*R\d+\s*\|', tasks, re.M):
    errors.append('tasks.md reuses the ratified R namespace')

task_blocks = re.split(r'(?m)^(?=- \[ \] T\d+ )', tasks)
task_blocks = [block for block in task_blocks if block.startswith('- [ ] T')]
numbers = [int(re.match(r'- \[ \] T(\d+)', block).group(1)) for block in task_blocks]
if not numbers:
    errors.append('no unchecked tasks found')
elif sorted(numbers) != list(range(1, max(numbers) + 1)):
    errors.append('task numbering not contiguous: %s' % numbers)
if numbers and max(numbers) < 14:
    errors.append('task count below minimum: %d' % max(numbers))
for block in task_blocks:
    if 'predecessor' not in block:
        errors.append('task without predecessor: ' + block.splitlines()[0][:70])
    if 'satisfies:' not in block:
        errors.append('task without requirement mapping: ' + block.splitlines()[0][:70])

placeholder = re.compile('TO' + 'DO|TB' + 'D|FIX' + 'ME|' + re.escape(chr(123) * 2))
for rel in files:
    text = (root / rel).read_text()
    match = placeholder.search(text)
    if match:
        errors.append('placeholder token in %s: %s' % (rel, match.group(0)))

print('ok: files=4 requirements=%d scenarios=%d matrix=%d tasks=%d decisions=3'
      % (len(reqs), len(scens), len(matrix_ids), len(numbers)))
if errors:
    for error in errors:
        print('FAIL: ' + error)
    sys.exit(1)
PY
```

This fallback verifies structure only. It is not strict OpenSpec, not a runtime
test, and not evidence that any acceptance case passes.

## Implementation, dependency, and rollout gates

1. **G1 specification review** — this change. Approval freezes the artifacts and
   records that no runtime behavior changed.
2. **G2 implementation authorization** — a separate ticket with its own current
   scope revision, five-check evidence, owning-PM gate and independent countersign.
   Nothing in this change authorizes code.
3. **G3 dependency-ordered implementation** — the separately gated Hydra
   request-context capability first; pure principal and cursor-binding types;
   owner-index types, candidate sets and certificates; durable index acquisition in
   the server; generated poll-operation wiring with validation before provider I/O;
   CLI and MCP surfaces; reader adapter effects and acquisition spies; error
   mapping.
4. **G4 deterministic boundary validation** — execute the full synthetic matrix with
   recorded commands, outputs and exit codes; missing cases block rollout. Includes
   the acquisition-spy rows, the closed-world certificate rows and the
   no-downgrade rows.
5. **G5 environment rollout** — separately authorized. No deployment, credential
   installation, cursor-key provisioning, provider enablement or consumer repin
   follows from G1-G4.

Dependency notes: COD-493's contract must define how a credential resolves to a
principal before G3's authentication adapters can be finalized; COD-462's HTTP
contract governs the wire behavior of the reworked bearer path; the Hydra
request-context capability is a separate bounded dependency ordered before the
Iris adapters and poll wiring; the frozen forward-poll change must remain unedited
while G3 implements against it.
