# Design: Agent Hook Source (Phase 1)

## Context and authority

COD-495 Phase 1 specifies normalization of opted-in Claude Code hook output
into Iris records. The gate record at scope revision
`4ecc4bd374d7d83434b88a331cd75fce8534abdf840f4cc358a125cf0b3a2fff` and
hydra-PM countersign `comment:ad122ede-8f7a-49b7-9c5e-80cddc1e9318` authorize
only this source specification and sanitized versioned fixture definitions.
The completion boundary in the ticket is explicit: no mapper, module
registration, queue, bridge executable, hook installation, installed-version
proof, executable fixture tests, generated surface, operation, dependency,
credential, release, deployment, or live-source acceptance in Phase 1.

This design consumes, and does not amend, two merged contracts:

- `openspec/changes/add-ingested-inbox/design.md:170-258` (COD-491) — canonical
  identity inputs, stable IDs, the embedded anonymous-sender fallback, and the
  direction rule.
- Rite `docs/design/inbox-notifications.md:40-99,164-166` (COD-498) — literal
  metadata selector paths, the direction/consent selection rule, the
  content/destination policy, and the retained capacity/credential gates.

The official hook reference `https://code.claude.com/docs/en/hooks` is the
declared reference surface for the version-support plan below. It is recorded
as an evidence plan only: every claimed event and field is `unverified` in
Phase 1, and no tested minimum installed version is claimed.

## Phase 1 boundary

In scope:

- the pure mapper's proposed inputs, outputs, identity rules, direction rules,
  content/redaction rules, and ignored/rejected/unsupported taxonomy;
- a version-support evidence plan and matrix;
- the future packaging/interface shape, named but not implemented;
- sanitized, versioned JSON contract examples for the required semantic matrix;
- the structural validation fallback committed in this document.

Out of scope: any Rust module, registration, hook installation, bridge
executable, spool, queue, transport, CLI, generated surface, operation,
dependency, migration, credential, private-data access, release, publication,
deployment, or consumer repin. The diff for this change contains only the four
OpenSpec artifact classes and the fixture definitions.

Deferred beyond Phase 1: mapper implementation and module registration,
installed-version proof, executable fixture tests, runtime acceptance,
Full MessageDisplay streaming, subagent transcript capture, Channels, Remote
Control, session control, permission approval, LLM summarization, and any
transcript scraper.

## Proposed pure mapper interface

The future mapper lives at `crates/iris-providers/src/claude_hooks/` and is a
library, not a route. It performs no filesystem, network, environment, or
logging I/O. It reads no transcript and does not inspect tool payloads.

### Input

```text
HookReceiptEnvelope {
  config: HookSourceConfig {
    source: String,                 // configured ingest namespace, never a provider type
    installation_id: String,        // stable installed-bridge identity
    actor_id: Option<String>,       // installation-global source actor identity, when one exists
    content_opt_in: bool,           // explicit operator consent for reply/alert text
    project_label: Option<String>,  // explicit configuration only; never derived from cwd
    owner_originated: bool,         // explicit source-authoritative direction fact
    owner_origination_evidence: Option<String>, // source-authoritative provenance for owner_originated
  },
  receipt: HookReceipt {
    occurrence_id: String,          // fixed once at first durable receipt; opaque to the mapper
    received_at: DateTime<Utc>,     // fixed once at first durable receipt
  },
  payload: serde_json::Value,       // parsed hook stdin; schema is version-gated
}
```

`actor_id` is the COD-491 installation-global actor identity supplied by the
source mapping (`openspec/changes/add-ingested-inbox/design.md:176-193`). It
must already be installation-global; the mapper must not canonicalize a
session-local participant ID itself. When `actor_id` is `None`, the mapper
emits the COD-491 embedded anonymous sender instead of a contact upsert, as
specified below. `owner_origination_evidence` records the source-authoritative
fact identifier (or an equivalent short provenance string) for a mirrored
occurrence; it is non-null only when `owner_originated` is `true` and is
provenance, never the direction decision itself; fixture configs carry the key
explicitly, with `null` when unused.

`occurrence_id` and `received_at` are assigned by the bridge/spool receipt
boundary before normalization and persisted with the receipt record. They are
never recomputed on network retry. The mapper treats both as opaque values; it
does not mint occurrence identities and does not read the clock.

### Output

```text
HookMappingResult =
  Normalized { contact: Contact, thread: Thread, message: Message }
  | Ignored   { reason: IgnoredReason }
  | Rejected  { reason: RejectedReason, field: Option<String> }
  | Unsupported { reason: UnsupportedReason, hook_kind: Option<String> }
```

The mapper returns exactly one result for one receipt. It never returns a
"best-effort success" for a malformed, unsupported, or unverified input, and it
never emits an `execution_error` message from an unverified event.

## Input field mapping

The v1 semantic cases are `Stop` and `Notification` only. `StopFailure` is a
known event in the official reference but stays disabled until installed-version
support is verified; it maps only to `Unsupported`.

| Payload field | Use in v1 mapping |
| --- | --- |
| `session_id` | Required thread identity input. Nonblank string. |
| `hook_event_name` | Selects the semantic case (`Stop`, `Notification`). |
| `transcript_path` | Never read, never persisted, never copied into metadata. |
| `cwd` | Never persisted raw. A project label appears only from explicit `project_label` configuration. |
| `permission_mode` | Not used in v1. |
| `prompt_id` | Optional; copied to `metadata.prompt_id` only when supplied and nonblank. |
| `turn_id` | Optional; accepted only when the source supplies it; copied to `metadata.turn_id` when present and nonblank. |
| `stop_hook_active` | `Stop` only. When `true`, the receipt is ignored with `stop_hook_active` to prevent a continuation-loop duplicate. |
| `last_assistant_message` | `Stop` only. The only `Stop` text eligible for the body, and only with `content_opt_in = true`. Optional: absent or blank normalizes with `body = ""`. |
| `notification_type` | `Notification` only. Selects attention-required or not-attention semantics. |
| `message` | `Notification` only. The only notification text eligible for the body, and only with `content_opt_in = true`. Optional: absent or blank normalizes with `body = ""`. |
| `background_tasks`, `session_crons`, `agent_id`, `agent_type`, `agent_transcript_path`, `error`, `details` | Not used in v1. Unknown or unsupported fields are not copied into the body or root metadata. |

A `StopFailure` payload is never mapped to `execution_error`. The only v1
outcome for `StopFailure` is:

```text
Unsupported { reason: stop_failure_unverified, hook_kind: Some("stop_failure") }
```

`hook_kind` is `Some` only when the unsupported receipt maps to a known
semantic kind; in v1 that is `stop_failure` for `StopFailure`. For unsupported
hook events outside the semantic case set (`SubagentStop`, unknown events) it
is `None`, and the raw `hook_event_name` is never stored as `hook_kind` or
root metadata. Fixtures record the field explicitly, with `null` for `None`.

The later implementation must replace this with a mapped `execution_error`
case only after the installed-version matrix verifies the exact event and field
set. No `StopFailure` fixture in Phase 1 asserts a normalized result.

## Normalized projection

### Message

| Field | Value |
| --- | --- |
| `id` | UUIDv5 over `INGESTED_INBOX_V1_NAMESPACE` and the canonical message tuple `(source, installation_id, session_id, occurrence_id)` with domain `iris.ingested-inbox/v1` and kind `message`. Never derived from body text. |
| `thread_id` | UUIDv5 over the canonical thread tuple `(source, installation_id, session_id)`. |
| `source` | The configured ingest namespace, e.g. `agent_hook`. |
| `source_id` | Opaque v1 canonical tuple for the message record kind (COD-491 design.md:219-223). Not a human-readable concatenation. |
| `sender` | The contact projected below, or the embedded anonymous sender when no installation-global actor identity exists. |
| `kind` | Always `text` in v1. Semantic notification kind is carried in metadata, never inferred from `kind`. |
| `body` | Exactly the opted-in `last_assistant_message` (Stop) or `message` (Notification) text. Empty string when `content_opt_in = false`, when the eligible text container is absent or blank, or when no eligible text was supplied. No transcript, tool payload, raw `cwd`, destination, credential, or raw permission-prompt/tool-approval details. For a `permission_prompt` notification, the source's own opted-in notification `message` alert text is permitted; that alert is notification text, not the raw permission prompt. |
| `attachments` | Empty in v1. No attachment acquisition or dereference. |
| `timestamp` | The fixed `receipt.received_at`. The hook payload is not a trusted provider timestamp in v1. |
| `is_outbound` | `false` for every received occurrence; `true` only from the explicit `owner_originated` source fact. |
| `metadata` | The v1 metadata contract below. |

Required `metadata` fields for every normalized message:

- `schema_version`: `1`
- `event_kind`: `turn_ended` \| `attention_required` \| `execution_error`
- `installation_id`: the configured installation identity
- `session_id`: the source session identity
- `occurrence_id`: the fixed receipt occurrence identity
- `hook_kind`: the semantic kind from the frozen Rite paired fixtures — `turn_ended` or `attention_required` in v1 normalized results; `execution_error` once a verified execution-error source exists; `stop_failure` appears only on the unsupported outcome and is never normalized.
- `direction`: `inbound` or `owner_originated`
- `content_opt_in`: the configuration boolean

Optional metadata:

- `turn_id`, `prompt_id`: only when actually supplied by the source and nonblank
- `anonymous_sender: true`: only for the embedded anonymous sender
- `project_label`: only from explicit configuration
- `source_metadata`: a source-owned nested object for non-contract fields that
  are safe to retain; it must not include `transcript_path`, `cwd`, tool
  payloads, credentials, or private message content

Metadata is a selector and provenance record, not an authorization boundary.

### Rite paired-fixture reconciliation

The frozen COD-498 Rite fixtures
(`tests/fixtures/inbox-notifications/v1/fixtures.json`) record `hook_kind`
with semantic values (`turn_ended`, `attention_required`, `execution_error`,
`stop_failure`), not raw Claude Code hook names. This specification consumes
that contract unchanged, so every normalized v1 record sets `hook_kind` to the
same semantic value as `event_kind`; the two fields agree by construction.
The raw hook event name (`Stop`, `Notification`, `StopFailure`) selects the
semantic case and is not stored in `hook_kind` or root metadata.
`stop_failure` appears only on the unsupported outcome, never in normalized
metadata. Producer (Iris) and consumer (Rite) fixtures therefore use the same
literal field-value contract.

### Thread and contact

The thread carries the canonical thread identity, `source`, the deterministic
`provider_instance` (`ingest/v1/<base64url(canonical(source,
installation_id))>`), an opaque `source_id` for the thread record kind, a
synthetic title for fixture purposes, the projected contact as its only
participant, `last_message_at` equal to the accepted message timestamp (with
the COD-491 message-ID tie-break), and no unread count.

The contact carries the canonical contact identity `(source,
installation_id, actor_id)`. `actor_id` is the configured
`HookSourceConfig.actor_id`, an installation-global actor identity supplied by
the source mapping; a display name, body-derived value, or session-local
participant ID is not an actor ID. When `HookSourceConfig.actor_id` is absent
(`None`), the message uses the COD-491 embedded anonymous sender: a contact whose
ID is UUIDv5 over `source`, `installation_id`, `session_id`, `occurrence_id`,
and the literal `anonymous-sender`; the contact is not inserted into the
contacts index or a reusable participant set, and `metadata.anonymous_sender`
is `true`.

### Identity worked rules

- Distinct occurrences with identical body text have distinct message IDs
  because `occurrence_id` differs.
- Two installations may reuse one `session_id` without collision because
  `installation_id` is part of every tuple.
- Two sessions within one installation may reuse one `occurrence_id` without
  collision because `session_id` is part of the message tuple.
- A retry with the same tuple and same canonical payload uses the existing
  identity and replay record; it does not allocate a new message or commit.

## Direction and loop suppression

`Message.is_outbound` is direction relative to the configured Iris owner, never
the apparent role or authorship of the sender. Every received agent reply,
attention, or error occurrence is inbound:

```text
is_outbound = false
metadata.direction = "inbound"
```

A mirrored owner-originated occurrence is outbound only from the explicit,
source-authoritative `owner_originated` fact:

```text
is_outbound = true
metadata.direction = "owner_originated"
```

Sender identity, assistant authorship, a `Stop` event, notification text, and
the destination name must never infer `true`. Rite selection uses the explicit
direction and provenance plus `content_opt_in = true`; it never infers
direction from sender, body, or a provider-name heuristic.

A `Stop` receipt with `stop_hook_active = true` is a continuation-loop signal,
not a new turn end. It is ignored with reason `stop_hook_active`, so the same
hook installation does not emit duplicate `turn_ended` records while a stop
hook is already continuing the session.

Notification semantics are deliberately narrow:

- `Notification` means the source emitted a notification, not that the
  assistant answered a question.
- `notification_type` determines whether the event is attention-required. The
  proposed v1 attention set is `permission_prompt`, `idle_prompt`,
  `agent_needs_input`, `elicitation_dialog`, `elicitation_url_dialog`, and
  `elicitation_response`; other notification types are ignored with
  `notification_type_not_attention`.
- A `permission_prompt` notification is attention-required, but its only
  eligible body text is the notification's own opted-in `message` alert text.
  Raw permission-prompt details, dialog content, or tool-approval payloads are
  never read, copied, or retained; the merged Rite contract's default excludes
  the raw prompt, not the source's own alert text.
- An attention notification never sets `is_outbound` and never becomes an
  `execution_error`.
- A `Stop` means turn ended, not task success. The mapper records
  `event_kind = turn_ended`; it never records success or failure from the fact
  that a turn stopped.
- Failure never becomes success. An unsupported failure event remains
  unsupported; it is never rewritten as a successful turn.

## Content, consent, and redaction

Only explicitly opted-in reply/alert text may populate the body:

- `content_opt_in = true`: Stop uses `last_assistant_message`; Notification
  uses `message`.
- `content_opt_in = false`: the occurrence is still normalized for provenance
  with `body = ""` and `metadata.content_opt_in = false`; Rite will not select
  it because selection requires consent.
- Missing or blank eligible text: normalized with `body = ""`, not fabricated
  from a transcript or tool output and not rejected. The eligible text
  containers (`last_assistant_message`, `message`) are optional in v1; they are
  never required fields.
- `permission_prompt` alert text: only the notification's own opted-in
  `message` alert is eligible. Raw permission-prompt details, dialog content,
  and tool-approval payloads are never read, copied, or retained. This is the
  explicit reconciliation with the merged Rite contract's "no permission
  prompt by default" rule: the raw prompt is excluded; the source's own
  opted-in alert text is not.

The mapper must not read, copy, or retain:

- transcript files or transcript excerpts;
- tool payloads or tool results;
- raw working directories (`cwd`);
- private messages, contact lists, or attachments;
- credentials, tokens, environment values, or auth material;
- destination URLs, target identifiers, or handler configuration.

A sanitized fixture uses only synthetic strings. `transcript_path` and `cwd`
may appear in a fixture input to prove they are ignored; expected output marks
them as ignored fields, and no output value contains them.

Optional project labels require explicit `project_label` configuration. The
label is operator supplied, not derived from `cwd`, the transcript path, or the
session title.

## Outcome taxonomy

| Reason code | Class | Meaning |
| --- | --- | --- |
| `stop_hook_active` | Ignored | `Stop` receipt arrives with `stop_hook_active = true`; continuation-loop duplicate is not a new turn end. |
| `notification_type_not_attention` | Ignored | `Notification` type is outside the configured attention set. |
| `unsupported_hook_event` | Unsupported | Hook event is not a v1 semantic case (including `SubagentStop`, `PreToolUse`, and unknown events). |
| `stop_failure_unverified` | Unsupported | `StopFailure` is known but version support is unverified; never fabricate `execution_error`. |
| `missing_required_field` | Rejected | A required identity field (`session_id`, `hook_event_name`, or a required configured identity such as `source`/`installation_id`) is absent or blank. The eligible text containers are optional in v1 and never trigger this rejection. |
| `malformed_field` | Rejected | A present field has the wrong type or invalid shape. |
| `malformed_json` | Rejected | The bridge cannot parse the hook stdin as JSON; rejection happens before the pure mapper. |

Every ignored, rejected, or unsupported result carries one of these exact
codes. A later implementation must not add an unreviewed success fallback.
`Malformed JSON` is a bridge-stage rejection; the pure mapper receives parsed
JSON only.

## Version-support evidence plan

No installed version has been tested in Phase 1. The plan is:

1. Select a supported installed Claude Code version in the later
   implementation environment.
2. Capture sanitized stdin JSON from each claimed event (Stop, Notification,
   StopFailure candidate) with synthetic session text only.
3. Record the exact version, the field set actually present, and the reference
   version used by the official hook reference.
4. Compare the observed field set with the claimed matrix below; any missing,
   renamed, or extra field changes the mapper contract before code is written.
5. Do not read transcripts, tool payloads, private prompts, credentials, or
   real working directories during the test. Use a disposable synthetic
   project.
6. Record the result as `verified` for that exact installed version; no
   "latest-only" assumption is allowed.

| Claimed hook/field | Authoritative reference | Evidence provenance | Installed-version test | Status |
| --- | --- | --- | --- | --- |
| `Stop` event and common fields `session_id`, `transcript_path`, `cwd`, `hook_event_name` | `https://code.claude.com/docs/en/hooks` | Official reference, retrieved 2026-12-16 UTC for this plan | Not run in Phase 1 | `unverified` |
| `Stop.stop_hook_active` | same | Official reference | Not run | `unverified` |
| `Stop.last_assistant_message` | same | Official reference | Not run | `unverified` |
| Common `prompt_id` (optional) | same | Official reference | Not run | `unverified` |
| `Notification.notification_type` | same | Official reference | Not run | `unverified` |
| `Notification.message` | same | Official reference | Not run | `unverified` |
| `StopFailure` event and its failure fields | same | Official reference lists the event; version-specific field set not verified | Not run; v1 keeps it disabled | `unverified` |
| `transcript_path` / `cwd` / `permission_mode` content | same | Official reference describes paths/permission metadata; content access is explicitly out of policy | Not run | `unverified` (and never read) |

The official reference URL is not a guarantee that a particular installed
version exposes the claimed fields. The later implementation must record a
tested minimum version in its own evidence gate; Phase 1 neither requires nor
claims one.

## Future packaging and interface shape

Named now, implemented later:

- **Mapper library:** `crates/iris-providers/src/claude_hooks/` owns Claude
  Code hook parsing, normalization, and ignored/rejected/unsupported outcomes.
  It is provider-library code, not a route or transport.
- **Thin bridge:** `contrib/claude-hooks/` is the later separately packaged
  bridge home. It will receive hook stdin, assign the occurrence ID and receipt
  timestamp once, persist through COD-496's spool, and submit the receipt
  envelope to the mapper. It must not orchestrate Claude sessions, manage
  tool permissions, or become a second source of mapping truth.
- **Public local entrypoint:** if a local public operation is approved later,
  it is noun-based and Hydra-projected through the normal operation definition.
  No operation, generated surface, hand-written transport, or CLI command is
  added in Phase 1. Source names and hook field names do not enter
  `iris-core`, `iris-server`, `iris-mcp`, `iris-cli`, or `api/operations.yaml`.
- **Dependency order:** mapper contract → separate implementation ticket →
  COD-496 spool → COD-497 packaging. COD-492 retained reads and COD-493
  authorization remain separate ownership; this source spec does not fold
  either into the hook ticket.

## Security, capacity, retention, and reserved decisions

The following are deliberately unresolved in Phase 1 and must be decided by
their named owners before the dependent runtime slice:

- **R1 — Payload and text size limits.** The mapper must enforce finite bounds
  before accepting a body or metadata value. Owner: security/capacity decision;
  no default is invented here.
- **R2 — Retention and spool bounds.** Owner: COD-496 with security/capacity
  review. No TTL or eviction policy is chosen here.
- **R3 — Credential, destination, and handler policy.** Owner: security or
  operator decision. The mapper never reads or writes credentials and never
  interpolates destinations from message content.
- **R4 — Minimum tested hook version.** Owner: later implementation evidence
  gate. `StopFailure` remains disabled until this is verified.
- **R5 — Redaction profile beyond the fixed defaults.** Owner: security/privacy
  review. The fixed defaults are: no transcript, no tool payload, no raw
  `cwd`, no raw private message content, no credentials.
- **R6 — Packaging and installation ownership.** Owner: COD-497. No installer,
  package, or bridge executable is added here.
- **R7 — Optional project label configuration.** Owner: operator; explicit
  configuration only.
- **R8 — Public local entrypoint name and transport.** Owner: a future
  Hydra-projected design. No operation is created here.

The metadata selector is not an authorization boundary. An opted-in occurrence
still requires the normal configured source/installation allowlist and Rite's
static selection checks before any consumer acts on it.

## Compatibility and frozen artifacts

This specification does not modify `openspec/changes/add-ingested-inbox/*`,
`openspec/changes/add-retained-history/*`, or the Rite contract. It consumes:

- the COD-491 canonical tuple/domain and embedded anonymous-sender rules;
- the COD-491 direction rule (`is_outbound=false` and `direction=inbound` for
  received occurrences; explicit source-authoritative `owner_originated` only);
- the COD-498 literal selector paths and `content_opt_in = true` selection
  requirement.

The current generated `list_*` operations, `api/operations.yaml`, providers,
and all production code remain unchanged. A later mapper implementation must
declare its own small dependency-ordered slice and pass the normal five-check
gate and independent countersign.

## Fixture matrix

The contract examples live in
`crates/iris-providers/tests/fixtures/claude_hooks/v1/fixtures.json`. The
declared matrix tags and their cases are:

| Matrix tag | Covered by |
| --- | --- |
| `stop_turn_ended` | `stop-turn-ended-basic`, `stop-turn-ended-anonymous-no-optional` |
| `notification_attention` | `notification-attention-permission-prompt`, `notification-not-attention-auth-success` |
| `stop_hook_active_repeat` | `stop-hook-active-continuation` |
| `stop_failure_disabled` | `stop-failure-unverified` |
| `duplicate_occurrence_retry` | `duplicate-occurrence-retry` |
| `identical_text_distinct_occurrences` | `identical-text-distinct-occurrences` |
| `two_installations_share_session` | `installation-alpha-shares-session`, `installation-beta-shares-session` |
| `occurrence_id_repeats_across_sessions` | `occurrence-repeat-session-a`, `occurrence-repeat-session-b` |
| `unsupported_or_missing_metadata` | `stop-failure-unverified`, `subagent-stop-unsupported`, `missing-session-id`, `unknown-hook-event` |
| `unknown_or_malformed_input` | `malformed-json-input`, `malformed-session-id-type` |
| `missing_or_empty_optional_fields` | `stop-turn-ended-anonymous-no-optional`, `stop-turn-ended-missing-eligible-text` |
| `unicode_quoted_multiline_text` | `unicode-quoted-multiline` |
| `content_consent` | `stop-turn-ended-basic`, `notification-attention-permission-prompt`, `content-opt-out-empty-body` |
| `mirrored_outbound_event` | `owner-originated-mirror` |

Each case records its input/provenance, expected normalized or
ignored/rejected/unsupported outcome, and the source/version evidence status.
Expected identities are recorded as the exact COD-491 tuple inputs and
derivation, not as invented UUID literals: the `INGESTED_INBOX_V1_NAMESPACE`
value and the length-prefixed encoding are implementation-owned, so Phase 1
must not fabricate concrete UUIDs or derive any identity from body text.

Expected records mirror the receipt shape: a singular normalized case carries
one `expected.message` and one `expected.metadata`, while a multi-occurrence
case (`identical-text-distinct-occurrences`) carries `expected.messages[]`
with one `{receipt_occurrence_id, message, metadata}` record per receipt,
because `occurrence_id` and the fixed receipt timestamp are per-message
values. Every normalized expected record includes `metadata.occurrence_id`
and `message.timestamp`, and every anonymous-sender case includes
`metadata.anonymous_sender: true`.

## Structural validation fallback

The `openspec` CLI is not available in this hosted runner. The following
repeatable command is the committed fallback. It checks that all four artifact
classes exist and are nonempty, that the spec has requirement/scenario
structure, that the tasks are dependency-ordered and owned, and that the
fixture JSON is valid and covers every declared matrix tag. It is a structural
check only; it is not strict OpenSpec validation and it is not runtime testing.

```sh
python3 - <<'PY'
import json, os, re, sys

root = os.getcwd()
change = os.path.join(root, "openspec/changes/add-agent-hook-source")
required = [
    "proposal.md",
    "design.md",
    "tasks.md",
    "specs/agent-hook-source/spec.md",
]
errors = []

for rel in required:
    path = os.path.join(change, rel)
    if not os.path.isfile(path) or os.path.getsize(path) == 0:
        errors.append(f"missing or empty artifact: {rel}")

spec_path = os.path.join(change, "specs/agent-hook-source/spec.md")
spec_text = open(spec_path).read() if os.path.isfile(spec_path) else ""
requirement_blocks = re.split(r"(?m)^### Requirement:", spec_text)[1:]
scenario_count = len(re.findall(r"(?m)^#### Scenario:", spec_text))
if not requirement_blocks:
    errors.append("spec has no '### Requirement:' sections")
for index, block in enumerate(requirement_blocks, 1):
    scenarios = re.split(r"(?m)^#### Scenario:", block)[1:]
    if not scenarios:
        errors.append(f"requirement {index} has no scenario")
        continue
    for scenario in scenarios:
        if not all(marker in scenario for marker in ("**GIVEN**", "**WHEN**", "**THEN**")):
            errors.append(f"requirement {index} scenario missing GIVEN/WHEN/THEN")

tasks_path = os.path.join(change, "tasks.md")
tasks_text = open(tasks_path).read() if os.path.isfile(tasks_path) else ""
task_starts = [m.start() for m in re.finditer(r"(?m)^- \[ \] T\d+ — ", tasks_text)]
task_ids = []
for position, start in enumerate(task_starts):
    end = task_starts[position + 1] if position + 1 < len(task_starts) else len(tasks_text)
    block = tasks_text[start:end]
    task_id = re.match(r"- \[ \] (T\d+) — ", block).group(1)
    task_ids.append(task_id)
    if "**Owner:" not in block:
        errors.append(f"{task_id} has no Owner")
    if "predecessor:" not in block:
        errors.append(f"{task_id} has no predecessor")
numbers = [int(task_id[1:]) for task_id in task_ids]
if numbers != list(range(1, len(numbers) + 1)):
    errors.append("task ids are not a contiguous dependency-ordered T1..Tn sequence")

fixture_path = os.path.join(
    root, "crates/iris-providers/tests/fixtures/claude_hooks/v1/fixtures.json"
)
fixture = json.load(open(fixture_path))
if fixture.get("contract") != "claude-hooks/v1":
    errors.append("fixture contract is not claude-hooks/v1")
if fixture.get("schema_version") != 1:
    errors.append("fixture schema_version is not 1")

matrix = fixture.get("matrix") or {}
cases = fixture.get("cases") or []
if not cases:
    errors.append("fixture has no cases")
allowed_outcomes = {"normalized", "ignored", "rejected", "unsupported"}
used_tags = set()
names = set()
for case in cases:
    name = case.get("name")
    if not name or name in names:
        errors.append(f"fixture case has missing/duplicate name: {name}")
        continue
    names.add(name)
    tags = case.get("matrix") or []
    if not tags:
        errors.append(f"{name} has no matrix tags")
    used_tags.update(tags)
    provenance = case.get("provenance") or {}
    if provenance.get("evidence_status") != "unverified":
        errors.append(f"{name} does not record unverified evidence status")
    expected = case.get("expected") or {}
    outcome = expected.get("outcome")
    if outcome not in allowed_outcomes:
        errors.append(f"{name} has invalid outcome: {outcome}")
    if outcome == "normalized":
        if not expected.get("identity"):
            errors.append(f"{name} has no expected identity derivation")
        records = expected.get("messages") or [expected]
        for record in records:
            record_meta = record.get("metadata") or {}
            record_message = record.get("message") or {}
            if record_meta.get("schema_version") != 1:
                errors.append(f"{name} has no schema_version 1 metadata")
            if not record_meta.get("occurrence_id"):
                errors.append(f"{name} has no per-message occurrence_id metadata")
            if not record_message.get("timestamp"):
                errors.append(f"{name} has no per-message timestamp")
    else:
        if not expected.get("reason_code"):
            errors.append(f"{name} has no reason_code")

unknown_tags = used_tags - set(matrix)
missing_tags = set(matrix) - used_tags
if unknown_tags:
    errors.append(f"undeclared matrix tags: {sorted(unknown_tags)}")
if missing_tags:
    errors.append(f"matrix tags without cases: {sorted(missing_tags)}")

if errors:
    print("FAIL")
    for error in errors:
        print("-", error)
    sys.exit(1)

print(
    "ok: files=%d requirements=%d scenarios=%d matrix=%d cases=%d tasks=%d"
    % (
        len(required),
        len(requirement_blocks),
        scenario_count,
        len(matrix),
        len(cases),
        len(task_ids),
    )
)
PY
```

Recorded limitation (2026-12-16 UTC): `openspec validate add-agent-hook-source
--strict` was not run because the `openspec` CLI is unavailable in this hosted
runner (`command -v openspec` returns nothing). The structural fallback above
is a substitute check, not strict validation.

## Dependencies and next parties

Phase 1 completes only the specification/fixture milestone. Next parties:

- iris-PM owns the Phase 1 review and any later linked implementation ticket;
- a later implementation ticket owns the mapper, installed-version evidence,
  executable fixture tests, and runtime acceptance;
- COD-496 owns the durable local spool and its capacity/retention decisions;
- COD-497 owns packaging/delivery of the thin bridge;
- COD-492/COD-493/COD-494 remain separate owners for retained reads,
  authorization, and publication; none of that scope is folded in here.

No merge, release, publication, deployment, credential action, or consumer
repin is authorized by this document.
