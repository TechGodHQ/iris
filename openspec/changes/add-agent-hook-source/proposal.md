# Proposal: Agent Hook Source (Phase 1)

## Status and authority

This is the Phase 1 source-specification gate for COD-495. It is documentation
and sanitized fixture definitions only: it adds no mapper, module registration,
hook installation, queue, bridge executable, runtime acceptance, generated
surface, dependency, migration, credential, release, deployment, or live-source
behavior.

The bounded phase executes Shiv's October 13, 2026 ruling recorded on this
ticket: proceed with the source-specification pass first, then runtime
implementation under normal promotion rules. The gate record at revision
`4ecc4bd374d7d83434b88a331cd75fce8534abdf840f4cc358a125cf0b3a2fff`, with the
hydra-PM countersign at that same literal revision, limits this ticket's
completion to the four OpenSpec artifact classes under
`openspec/changes/add-agent-hook-source/` and sanitized versioned JSON fixture
definitions under `crates/iris-providers/tests/fixtures/claude_hooks/v1/`.

The frozen `add-ingested-inbox` and Rite inbox-notification contracts remain
byte-unchanged. This specification consumes their identity, direction, and
selector rules; it does not amend or reinterpret them.

## Problem

Existing Claude Code sessions emit local hook events for assistant turn ends,
attention notifications, and execution errors. Those events are not normalized
into Iris records today. The remaining work needs a reviewed contract before any
mapper is written, because the raw hook payload contains fields that must never
become message content (transcripts, tool payloads, working directories,
credentials), and because a naive mapping would duplicate messages on retry or
silently misclassify direction.

Without a specification, a later implementation could:

- derive identity from message text instead of the COD-491 canonical tuple;
- treat assistant authorship or a `Stop` event as outbound direction;
- read `transcript_path` or persist `cwd` as message content;
- normalize an unverified `StopFailure` event into a fabricated
  `execution_error`;
- mint a new occurrence identity on network retry; or
- select a content-bearing notification without explicit `content_opt_in`.

## Decision

Phase 1 defines a pure, source-owned mapper contract and sanitized contract
examples, with these decisions:

1. **Source ownership.** Claude Code hook semantics belong only in the future
   `crates/iris-providers/src/claude_hooks/` mapper. The mapper is a library,
   not a route; no source name or hook-specific field enters `iris-core`,
   `iris-server`, `iris-mcp`, `iris-cli`, or `api/operations.yaml`.
2. **Pure mapper boundary.** The mapper accepts a parsed hook payload plus a
   bridge receipt envelope carrying the occurrence ID and receipt timestamp
   fixed once at first durable receipt. It returns a normalized
   contact/thread/message projection or a typed ignored, rejected, or
   unsupported outcome. It performs no I/O, reads no transcript, and makes no
   network request.
3. **Identity.** Expected identities are the COD-491 v1 canonical tuples under
   the fixed `INGESTED_INBOX_V1_NAMESPACE` domain
   `iris.ingested-inbox/v1`: contact `(source, installation_id, actor_id)`,
   thread `(source, installation_id, session_id)`, message
   `(source, installation_id, session_id, occurrence_id)`. The contact
   `actor_id` is an explicit configured installation-global source input; when
   it is absent, the COD-491 embedded anonymous sender is used and no contact
   is upserted. The literal namespace value and tuple encoding remain
   implementation-owned; Phase 1 fixtures record tuple inputs and derivation
   rules, never body hashes and never invented UUIDs.
4. **Direction.** Received agent occurrences are inbound
   (`Message.is_outbound = false`, `metadata.direction = inbound`). A mirrored
   owner-originated occurrence is outbound only from an explicit
   source-authoritative fact and then carries `metadata.direction =
   owner_originated`. Authorship, `Stop`, body text, and sender identity never
   infer direction.
5. **Content.** Only explicitly opted-in assistant reply or notification text
   may populate the message body. `transcript_path`, tool payloads, raw
   `cwd`, credentials, and private messages are never read or copied. An
   opted-in `permission_prompt` notification may populate the body only from
   its own `message` alert text; raw permission-prompt details and
   tool-approval payloads are excluded. A non-consented occurrence is
   normalized with an empty body and `metadata.content_opt_in = false`; it
   remains ineligible for Rite notification selection, which requires
   `content_opt_in = true`. The eligible text container is optional: absent or
   blank text normalizes with an empty body rather than a rejection.
6. **Version evidence.** The official hook reference is recorded as an
   evidence plan with every claimed event and field marked `unverified` until
   an installed-version test is performed. `Stop` and `Notification` are the
   intended initial semantic cases; `StopFailure` stays disabled and maps only
   to an explicit unsupported outcome, never to `execution_error`.
7. **Outcome taxonomy.** Every non-normalized input gets a deterministic reason
   code (`stop_hook_active`, `notification_type_not_attention`,
   `unsupported_hook_event`, `missing_required_field`, `malformed_field`,
   `malformed_json`, and the version-gated `stop_failure_unverified`), so a
   later implementation cannot silently drop or fabricate an event. Normalized
   metadata uses the frozen Rite paired-fixture values: `hook_kind` carries the
   same semantic kind as `event_kind` (`turn_ended`, `attention_required`,
   `execution_error`), and `stop_failure` appears only on the unsupported
   outcome.

## What Phase 1 adds

- `openspec/changes/add-agent-hook-source/proposal.md` — this document.
- `openspec/changes/add-agent-hook-source/design.md` — mapper contract,
  identity/direction/content rules, outcome taxonomy, version-evidence plan,
  future packaging shape, reserved decisions, and the structural validation
  fallback.
- `openspec/changes/add-agent-hook-source/tasks.md` — dependency-ordered later
  implementation tasks, all unchecked.
- `openspec/changes/add-agent-hook-source/specs/agent-hook-source/spec.md` —
  behavioral requirements and scenarios for the future mapper.
- `crates/iris-providers/tests/fixtures/claude_hooks/v1/fixtures.json` —
  sanitized, versioned contract examples covering the required semantic
  matrix, with provenance and evidence status per case.

## What Phase 1 explicitly does not add

- No `crates/iris-providers/src/claude_hooks/` module, registration, or code.
- No `contrib/claude-hooks/` bridge, spool, installer, or packaging.
- No operation, generated HTTP/CLI/MCP surface, route, or CLI command.
- No LLM summarizer, transcript scraper, session control, permission approval,
  Channels/Remote Control surface, or Full MessageDisplay streaming.
- No transcript, tool payload, private message, credential, or raw working
  directory access.
- No installed-version proof, tested minimum version, or runtime acceptance.
- No release, publication, deployment, consumer repin, or constitution change.

## Dependencies and downstream owners

- COD-491 (merged `add-ingested-inbox` contract) owns the canonical identity,
  direction, and embedded-anonymous-sender rules consumed here.
- COD-498 (merged Rite inbox-notification contract) owns the literal metadata
  selector paths and content/destination policy mirrored by these fixtures.
- COD-496 (durable local spool) and COD-497 (packaging/delivery) remain
  downstream blocked-by tickets. They are not authorized by this proposal.
- A future mapper implementation ticket must cite this approved specification
  and pass normal authority, scope, evidence, tool, duplicate, and independent
  countersign gates.

## Reserved decisions

The following values are deliberately not chosen in Phase 1 and remain with
their named owners:

- **R1 — Payload and text size limits** (owner: security/capacity decision).
- **R2 — Retention and spool bounds** (owner: COD-496 with security/capacity
  review).
- **R3 — Credential, destination, and handler policy** (owner: security or
  operator decision; unchanged by this source contract).
- **R4 — Minimum tested Claude Code hook version** (owner: later
  implementation evidence gate).
- **R5 — Redaction profile beyond the defaults stated here** (owner:
  security/privacy review).
- **R6 — Packaging and installation ownership for the thin bridge** (owner:
  COD-497).
- **R7 — Optional project label configuration** (owner: operator; explicit
  configuration only, never inferred from `cwd`).
- **R8 — Public local entrypoint name and transport** (owner: Hydra-projected
  design in a future implementation ticket; no operation is created here).

## Acceptance

Phase 1 is complete when the four artifact classes and the versioned fixture
definitions exist, `git diff --check` passes, every fixture parses with
`python3 -m json.tool`, and the committed structural fallback in `design.md`
passes with its OpenSpec-CLI limitation recorded. No runtime behavior is
claimed by that completion.

## Initiative

Existing initiative: one-way replies and attention alerts, requested by Shiv on
September 14, 2026. Authored by iris-PM. This is the bounded source
specification slice of that initiative, not a new initiative.
