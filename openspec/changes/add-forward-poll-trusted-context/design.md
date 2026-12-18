# Design: Forward Poll Trusted Context

Status: PROPOSED. This is a documentation-only specification gate for IRIS-89. If
approved, it freezes the principal-binding and trusted-owner-index decisions that a
future, separately reviewed implementation change will consume. No runtime
behavior, credential, key, migration, release, deployment or consumer repin is
changed or claimed by this document.

## Baselines

- Repository baseline for every source citation below:
  `origin/main` `017a50e622d1ed8011a81cef2ccad50b6278e5f7` (clean isolated
  worktree). Line numbers are from that head; the implementation change must
  re-verify them rather than trusting this document.
- Frozen sibling: `openspec/changes/add-forward-poll-cursors/` remains the
  authority for the polling operations, page shapes, cursor representation,
  size/lifetime limits, key rotation and the `invalid_forward_cursor` /
  `forward_cursor_auth_unavailable` outcomes. It is referenced only and is not
  edited here.
- Related contracts, referenced and not superseded:
  `openspec/changes/add-http-oauth/` (HTTP wire and authorization contract, merged
  as docs) and COD-493 (scoped service-token lifecycle and authorization
  composition, in review as its own specification change). Where a credential
  resolves to a principal, COD-493 is the authority; this change specifies what the
  resolved principal is bound into and when it must be present.

## Verified current shape

Every claim below was re-verified at the baseline head; the implementation change
must re-verify at its own base.

- `crates/iris-core/src/provider.rs:58` declares `MessageProvider`; its read
  methods are provider I/O only: `list_threads` (`:71`), `list_messages` (`:79`),
  `list_contacts` (`:87`). No principal, grant or owner-lookup surface exists on
  the trait.
- `crates/iris-core/src/model.rs:114-122` gives `Thread` an optional
  `provider_instance`; `:12-20` gives `Contact` the same; `Message` (`:64-81`)
  carries `source` but no `provider_instance`, so message instance identity cannot
  be read from the message payload.
- `crates/iris-server/src/app.rs:15-36` holds one optional deployment-wide
  `api_token` (`:35`) and a process-local best-effort `thread_owners` map (`:19`).
- `crates/iris-server/src/routes.rs:100-124`: `api_auth` is a single static bearer
  comparison with no operation principal, and it admits every route when no token
  is configured (`:105`).
- `crates/iris-server/src/routes.rs:544-572`: `provider_for_thread` consults the
  process-local cache, then falls back to provider `list_threads` I/O on a miss
  (`:553-565`), returning not-found only after every provider was listed.
- `crates/iris-server/src/routes.rs:574-588`: owner cache write/read helpers with
  no provenance, incarnation, epoch or lifecycle.
- `crates/iris-mcp/src/lib.rs:247-258`: local MCP resolves thread ownership by
  provider `list_threads` I/O on every lookup.
- `crates/iris-cli/src/commands.rs:144-163`: the direct CLI `list_messages` path
  fans out over every configured provider with no principal and no instance
  selector; `:133-142` does the same for threads.
- `api/operations.yaml:3,25,42,59,131,168,199`: the generated operations today are
  the list, send, audit, ingest and subscribe operations. No `poll_*` operation
  exists yet, so the frozen change's implementation task remains unchecked. That
  matches the ticket premise and is why this change must not claim a poll surface
  already exists.
- `crates/iris-providers/src/config.rs:105-112`: a configured instance carries a
  stable instance id, distinct from its static provider type.
- `crates/iris-server/src/routes.rs:81,244-252`: `list_providers` is a handwritten
  HTTP route built from in-process provider metadata; `crates/iris-cli/src/main.rs:45`
  and `crates/iris-cli/src/commands.rs:334` expose the CLI equivalent. It is absent
  from `api/operations.yaml`, and local MCP has no equivalent, so this change must
  not assert that a generated `list_providers` operation exists.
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
request boundary; direct CLI resolves from the operator-provisioned credential
bound to the invocation; local MCP resolves from the credential the local server
process was launched with. In all three, the identity is the credential subject —
never a constant, a transport channel, a credential digest, an OS user, or a
request parameter.

### Decision (a) — identity bound into the cursor per surface

| Surface | Bound identity | Prohibited sources |
| --- | --- | --- |
| HTTP | `PrincipalContext.principal_id` from the verified credential | constant, channel, token digest, OS user, query/body parameter |
| Direct CLI | `PrincipalContext.principal_id` from the invocation's provisioned credential | constant, channel, token digest, OS user, command flag |
| Local MCP | `PrincipalContext.principal_id` from the server process credential | constant, channel, token digest, OS user, tool argument |

The bound value is the same stable `principal_id` for the same credential on every
surface. There is no default principal: absence is a rejection, not an anonymous
identity. Absent, unknown and revoked credentials are rejected during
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
credential material.

## Trusted owner index

### Decision (b) — no provider I/O before continuation validation

The validation path is: authenticate, authorize, parse and authenticate the
cursor, compare every bound field, look up the owner, map a rejection. It performs
zero provider calls. A miss, an empty index, a stale epoch or an ambiguous entry is
rejected — never repaired by listing provider threads or by any other provider
call. Provider I/O is permitted only after validation passes, and only for the
operation's page read.

### Record and provenance

One authoritative index maps `thread_id` to a record:

- `instance_id` — the stable configured instance id;
- `instance_incarnation` — the instance's configuration generation;
- `provenance` — one of: server acquisition listing, normalized ingest batch, or
  operator-configured enumeration;
- `sequence` — monotonic per-index observation counter;
- `coverage_epoch` — the acquisition epoch that produced or last confirmed the
  record;
- `state` — resolved, ambiguous, or retired.

Provenance is restricted to trusted Iris-controlled observations. Cursor contents,
thread or message identifiers, request parameters and any provider call made during
continuation validation contribute no provenance.

### Lifecycle

- **Creation.** The first trusted observation inserts one record keyed by the exact
  thread identity; re-applying the same observation is idempotent.
- **Update.** A later trusted observation that reports a different instance for the
  same thread replaces the record, advances `sequence` and `coverage_epoch`.
  Continuations bound to the previous instance or incarnation then fail the bound
  comparison before any provider call.
- **Removal.** When a configured instance is disabled or removed, its records are
  retired in the same acquisition epoch; continuations bound to that instance are
  rejected before any provider call with the retired-instance error.
- **Ambiguity.** Two instances reporting the same thread identity, or disagreeing
  observations without a superseding one, set the record state to ambiguous.
  `poll_messages` then rejects with the ambiguous-owner error and no instance is
  chosen by fallback. Only an explicit operator provenance can resolve ambiguity;
  this change does not grant that action.
- **Collision isolation.** Records are keyed by the exact Iris thread identity.
  Provider-specific identifier text is never used as a key, so colliding text from
  two instances cannot merge or leak records.

### Decision (c) — reader grants are exactly five read operations

The reader principal holds exactly: `list_providers`, `list_threads`,
`list_messages`, `poll_threads`, `poll_messages`. Everything else is rejected by the
authorization guard before a handler runs. `list_providers` is static discovery
built from in-process configured metadata (`routes.rs:244-252`) and performs no
provider call; it is not a generated operation at this baseline and this change
does not assert otherwise.

### Cold start, restart, shared process

- **Cold start.** Empty or uninitialized index: continuations are rejected with the
  incomplete-index error; bootstrap (no cursor) still returns the frozen change's
  checkpoint without inventing ownership.
- **Restart.** A durable index with a coverage epoch resumes validation. Without one,
  the process behaves as a cold start. Validation never rebuilds the index from
  provider I/O.
- **Shared process.** All surfaces in one process, and all local processes sharing a
  data root, read one authoritative index through a locking-backed view. A
  process-local cache is allowed only when checked against the authoritative
  coverage epoch; a stale cache fails closed and never falls back to provider I/O.

## Error mapping

These are PROPOSED surface mappings. The authorization-related codes are
reconciled with COD-493's matrix during implementation; the cursor codes are the
frozen change's and are not renamed.

| Rejection | HTTP | Stable code | CLI | Local MCP |
| --- | --- | --- | --- | --- |
| Missing credential | 401 | `authorization_required` | non-zero exit, same code | JSON-RPC error, same code |
| Unknown principal | 401 | `unknown_principal` | non-zero exit, same code | JSON-RPC error, same code |
| Revoked credential | 401 | `credential_revoked` | non-zero exit, same code | JSON-RPC error, same code |
| Attenuated grant | 403 | `insufficient_scope` | non-zero exit, same code | JSON-RPC error, same code |
| Invalid or wrong-bound cursor | 400 | `invalid_forward_cursor` | non-zero exit, same code | JSON-RPC error, same code |
| Missing cursor key | 503 | `forward_cursor_auth_unavailable` | non-zero exit, same code | JSON-RPC error, same code |
| Unknown thread, no owner | 404 | `thread_not_found` | non-zero exit, same code | JSON-RPC error, same code |
| Ambiguous owner | 409 | `owner_ambiguous` | non-zero exit, same code | JSON-RPC error, same code |
| Incomplete index or stale epoch | 409 | `owner_index_incomplete` | non-zero exit, same code | JSON-RPC error, same code |
| Retired instance | 409 | `owner_instance_retired` | non-zero exit, same code | JSON-RPC error, same code |

Error text, logs, audit records and cursor values never contain credential
material, principal secrets, cursor plaintext, or provider-specific identifiers.
Rejection ordering is fixed: authentication, then authorization, then cursor, then
owner, then page read.

## Dependencies and seams

- **COD-462** owns the HTTP wire and authorization contract. This change references
  it and does not restate its scheme, discovery, validation order or migration
  rules.
- **COD-493** owns the credential-to-principal lifecycle and authorization
  composition. This change consumes a `PrincipalContext` interface and defines only
  what is bound into cursors and what must be present at validation. It does not
  restate token format, issuance, revocation or scope composition.
- **COD-463** consumes this change. It stays Backlog until this change is merged and
  reviewed; no implementation slice starts from this document.
- **Frozen change** `add-forward-poll-cursors` supplies the operation, page, cursor
  and error vocabulary. If this change and the frozen change ever disagree, the
  frozen change wins for its own fields and the conflict is recorded rather than
  absorbed silently.

## Reserved decisions and stop-and-ask

Decisions (a)–(c) are fully specifiable inside the approved design target, so this
change does not open a ruling request. No decision in this document is reserved to
the operator for the specification itself: release, deployment, credential
provisioning, cursor-key provisioning and rotation, consumer repin and any
authorization-policy change remain outside this change and require their own
authority. If the later implementation discovers that (a), (b) or (c) cannot hold
without a new operator decision, it must stop and file one bounded ruling request
rather than choosing.

## Synthetic acceptance matrix

The matrix is executed by the later implementation change, with recorded commands,
outputs and exit codes. Cases are negative-dominated by necessity; positive cases
TC-03, TC-13, TC-14, TC-17, TC-19, TC-23, TC-24, TC-27 and TC-28 must pass before
any negative suite is trusted. Test-file names and commands below are the intended
implementation targets, not executed evidence in this change.

| ID | Kind | Scenario | Expected | Owner | Validation |
| --- | --- | --- | --- | --- | --- |
| TC-01 | Negative | Missing credential | 401 missing credential; zero provider calls | Surface auth adapter | `cargo test -p iris-server --test trusted_context tc_01_missing_credential` |
| TC-02 | Negative | Unknown principal | 401 unknown principal; zero provider calls | Surface auth adapter | `cargo test -p iris-server --test trusted_context tc_02_unknown_principal` |
| TC-03 | Positive | One credential on three surfaces | Same principal identity; cross-surface cursor matches | Principal resolver | `cargo test -p iris-server --test trusted_context tc_03_principal_stable` |
| TC-04 | Negative | Parameter cannot substitute identity | Bound principal unchanged; foreign cursor rejected | Principal resolver | `cargo test -p iris-server --test trusted_context tc_04_parameter_not_principal` |
| TC-05 | Negative | Revoked credential | 401 revoked credential; zero provider calls | Principal resolver | `cargo test -p iris-server --test trusted_context tc_05_revoked_credential` |
| TC-06 | Negative | Attenuated grant | 403 insufficient scope; zero provider calls | Authorization guard | `cargo test -p iris-server --test trusted_context tc_06_attenuated_grant` |
| TC-07 | Negative | Cursor minted by another principal | Invalid cursor pre-I/O; no identity leak | Cursor binding | `cargo test -p iris-server --test trusted_context tc_07_wrong_principal` |
| TC-08 | Negative | Cursor bound to another instance | Invalid cursor pre-I/O | Cursor binding | `cargo test -p iris-server --test trusted_context tc_08_wrong_instance` |
| TC-09 | Negative | Cursor bound to another thread | Invalid cursor pre-I/O | Cursor binding | `cargo test -p iris-server --test trusted_context tc_09_wrong_thread` |
| TC-10 | Negative | Cold cache with valid cursor | Incomplete index; zero provider calls | Owner index | `cargo test -p iris-server --test trusted_context tc_10_cold_cache_no_discovery` |
| TC-11 | Negative | Invalid cursor with cold index | Invalid cursor; zero provider calls | Cursor binding | `cargo test -p iris-server --test trusted_context tc_11_invalid_cursor_cold_index` |
| TC-12 | Negative | Cursor bound to another operation | Invalid cursor pre-I/O | Cursor binding | `cargo test -p iris-server --test trusted_context tc_12_wrong_operation` |
| TC-13 | Positive | Owner record creation | One idempotent record with provenance and sequence | Owner index | `cargo test -p iris-core owner_index tc_13_create_idempotent` |
| TC-14 | Positive | Owner record update | Record replaced, sequence advanced, old binding rejected | Owner index | `cargo test -p iris-core owner_index tc_14_update_replaces` |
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
| TC-25 | Negative | Error mapping completeness | Same stable code on HTTP, CLI, MCP | Error mapper | `cargo test -p iris-server --test trusted_context tc_25_error_mapping` |
| TC-26 | Negative | Secret-free errors and audit | No credential, plaintext or marker strings | Error mapper | `cargo test -p iris-server --test trusted_context tc_26_secret_free` |
| TC-27 | Positive | Empty page retains continuation | Checkpoint valid for same bindings; no discovery | Generated boundary | `cargo test -p iris-server --test trusted_context tc_27_empty_page` |
| TC-28 | Positive | Continuation preserves bindings | All fields match; single-field change rejected | Cursor binding | `cargo test -p iris-server --test trusted_context tc_28_continuation_binding` |

## Structural validation fallback

`openspec validate add-forward-poll-trusted-context --strict` is expected to be
unavailable in the hosted runner; at drafting time `command -v openspec` returned
nothing. The following command is the recorded, repeatable structural fallback. It
checks that the four required artifacts exist and are nonempty, that the spec
declares the required requirement and scenario counts, that every requirement has
at least one scenario, that every scenario carries a WHEN and a THEN, that every
matrix case has a dedicated scenario and a well-formed six-cell matrix row, that
each of the three separable decisions is carried by exactly one identifiable
requirement, and that task nodes are contiguously numbered with a predecessor and
requirement mapping. Run it from the repository root; exit 0 and the printed counts
are the required evidence.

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
if len(reqs) < 11:
    errors.append('requirements below minimum: %d' % len(reqs))
if len(scens) < 28:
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
if len(matrix_ids) < 28:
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
    if 'satisfies:' not in block:
        errors.append('task without requirement mapping: ' + block.splitlines()[0][:70])

placeholder = re.compile('TO' + 'DO|TB' + 'D|FIX' + 'ME|\\{\\{[^}]*\\}\\}')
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
3. **G3 dependency-ordered implementation** — pure principal and cursor-binding
   types; owner-index types and lifecycle; durable index acquisition in the server;
   generated poll-operation wiring with validation before provider I/O; CLI and MCP
   surfaces; error mapping.
4. **G4 deterministic boundary validation** — execute the full synthetic matrix with
   recorded commands, outputs and exit codes; missing cases block rollout.
5. **G5 environment rollout** — separately authorized. No deployment, credential
   installation, cursor-key provisioning, provider enablement or consumer repin
   follows from G1–G4.

Dependency notes: COD-493's contract must define how a credential resolves to a
principal before G3's authentication adapters can be finalized; COD-462's HTTP
contract governs the wire behavior of the reworked bearer path; the frozen
forward-poll change must remain unedited while G3 implements against it.
