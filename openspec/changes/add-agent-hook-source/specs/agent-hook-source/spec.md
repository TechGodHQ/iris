# Agent Hook Source Specification (Phase 1)

## ADDED Requirements

### Requirement: Hook occurrences use a pure, source-owned mapper contract

The future Claude Code hook source SHALL map a parsed hook receipt through a
pure library in `crates/iris-providers/src/claude_hooks/`. The mapper SHALL
accept a `HookReceiptEnvelope` carrying the configured source namespace,
installation identity, the installation-global actor identity when the source
provides one, content-consent flag, optional project label, explicit
owner-originated fact, the occurrence identity and receipt timestamp fixed at
first durable receipt, and the parsed hook payload. It SHALL return exactly one
of a normalized contact/thread/message projection, an ignored result, a
rejected result, or an unsupported result.

The mapper SHALL perform no filesystem, network, environment, clock, or logging
I/O. It SHALL NOT read transcripts, tool payloads, private messages, raw
working directories, credentials, or destination configuration. It SHALL NOT
register a module, add an operation, generate a surface, or hand-write a
transport in Phase 1.

#### Scenario: Stop occurrence becomes a normalized turn-ended message

- **GIVEN** a synthetic `Stop` receipt with `session_id` `fixture-session-1`, occurrence `fixture-occurrence-001`, and `content_opt_in = true`
- **WHEN** the pure mapper evaluates the receipt
- **THEN** it returns a normalized message with `event_kind = turn_ended`, `hook_kind = turn_ended`, `kind = text`, and `is_outbound = false`
- **AND** the body is the supplied `last_assistant_message`
- **AND** `transcript_path`, `cwd`, and `permission_mode` are not read, copied, or persisted

#### Scenario: Notification occurrence becomes an attention-required message

- **GIVEN** a synthetic `Notification` receipt with `notification_type = permission_prompt`, occurrence `fixture-occurrence-003`, and `content_opt_in = true`
- **WHEN** the pure mapper evaluates the receipt
- **THEN** it returns a normalized message with `event_kind = attention_required` and `hook_kind = attention_required`
- **AND** `is_outbound = false`
- **AND** the notification is not treated as an assistant answer

### Requirement: Identity is deterministic, collision-isolated, and independent of body text

The mapper SHALL derive expected identities from the COD-491 v1 canonical
tuples under the fixed `INGESTED_INBOX_V1_NAMESPACE` and the literal domain
`iris.ingested-inbox/v1`:

- contact `(source, installation_id, actor_id)`;
- thread `(source, installation_id, session_id)`;
- message `(source, installation_id, session_id, occurrence_id)`.

Identity encoding SHALL use the length-prefixed canonical tuple and record
kind. The contact `actor_id` SHALL be the configured installation-global
`HookSourceConfig.actor_id`; the mapper SHALL NOT derive, invent, or locally
canonicalize one. The mapper SHALL NOT derive identity from body text, a
display name, a session-local participant ID, or a guessed sender identity.
When no installation-global actor identity exists, the message SHALL use the
COD-491 embedded anonymous-sender contact and SHALL mark
`metadata.anonymous_sender` as `true`.

#### Scenario: Two installations reuse one session ID

- **GIVEN** installation `fixture-installation-alpha` and installation `fixture-installation-beta` both use `session_id` `fixture-shared-session`
- **WHEN** each installation maps its own receipt
- **THEN** their thread and message identities are distinct because `installation_id` is part of both tuples
- **AND** neither installation overwrites the other's record

#### Scenario: Equal text in distinct occurrences stays distinct

- **GIVEN** two receipts carry the identical body `same synthetic body` but occurrence IDs `fixture-occurrence-009` and `fixture-occurrence-010`
- **WHEN** both are normalized
- **THEN** they have distinct message identities
- **AND** equal body text is never used as a deduplication key

#### Scenario: Retry preserves the fixed occurrence identity

- **GIVEN** a receipt is retried after a network failure with the same occurrence ID and the same canonical payload
- **WHEN** the ingest boundary applies the retry
- **THEN** the message identity is unchanged
- **AND** the ingest store reports the existing replay record instead of minting another message

#### Scenario: Absent actor identity uses the embedded anonymous sender

- **GIVEN** a receipt whose `HookSourceConfig.actor_id` is absent
- **WHEN** the mapper normalizes the receipt
- **THEN** the message carries the COD-491 embedded anonymous-sender contact
- **AND** no contact upsert or reusable participant identity is created
- **AND** `metadata.anonymous_sender` is `true`

### Requirement: Direction is explicit and never inferred

Every received agent reply, attention, or error occurrence SHALL be inbound:
`Message.is_outbound = false` and `metadata.direction = inbound`. A mirrored
owner-originated occurrence SHALL be outbound only from an explicit,
source-authoritative `owner_originated` fact, with
`metadata.direction = owner_originated`. Assistant authorship, a `Stop` event,
body text, sender identity, or a destination name SHALL NOT infer direction.

#### Scenario: Received assistant output is inbound

- **GIVEN** a `Stop` receipt whose text was written by the assistant
- **WHEN** the mapper normalizes the receipt
- **THEN** `is_outbound` is `false` and `metadata.direction` is `inbound`
- **AND** the mapper does not infer outbound direction from assistant authorship

#### Scenario: Mirrored owner-originated occurrence is explicitly outbound

- **GIVEN** the source supplies an explicit source-authoritative `owner_originated` fact for a mirrored occurrence
- **WHEN** the mapper normalizes that occurrence
- **THEN** `is_outbound` is `true` and `metadata.direction` is `owner_originated`
- **AND** the fact is not inferred from sender, body, or a provider name

### Requirement: Content is explicitly opted in and sanitized

Only explicitly opted-in assistant reply or notification text SHALL populate
the message body. With `content_opt_in = true`, a `Stop` uses
`last_assistant_message` and a `Notification` uses `message`. The eligible text
container is optional; a missing or blank container SHALL normalize with an
empty body and SHALL NOT be rejected as a missing required field. With
`content_opt_in = false`, the occurrence SHALL be normalized with an empty body
and `metadata.content_opt_in = false`, and Rite SHALL NOT select it because
selection requires consent. For a `permission_prompt` notification, only the
notification's own opted-in `message` alert text may populate the body; raw
permission-prompt details, dialog content, and tool-approval payloads SHALL NOT
be read, copied, or retained.

The mapper SHALL NOT read, copy, or persist transcripts, tool payloads, raw
`cwd`, private messages, attachments, credentials, destination URLs, or handler
configuration. A project label SHALL appear only from explicit configuration.

#### Scenario: Opted-in text populates the body exactly

- **GIVEN** a `Stop` receipt with `content_opt_in = true` and multiline synthetic text
- **WHEN** the mapper normalizes it
- **THEN** the body preserves the exact text, including Unicode, quotes, and line breaks
- **AND** no other source field is copied into the body

#### Scenario: Missing eligible text normalizes with an empty body

- **GIVEN** a `Stop` receipt with `content_opt_in = true` and no `last_assistant_message`
- **WHEN** the mapper normalizes the receipt
- **THEN** the body is the empty string
- **AND** the receipt is not rejected for a missing text container

#### Scenario: Missing consent retains provenance without content

- **GIVEN** a `Notification` receipt with `content_opt_in = false` and eligible notification text
- **WHEN** the mapper normalizes it
- **THEN** the body is the empty string
- **AND** `metadata.content_opt_in` is `false`
- **AND** the occurrence remains ineligible for Rite notification selection

#### Scenario: Paths and tool data never become content

- **GIVEN** a hook payload contains `transcript_path`, `cwd`, `permission_mode`, and tool-payload-like fields
- **WHEN** the mapper normalizes an otherwise eligible receipt
- **THEN** none of those values appear in the body or root metadata
- **AND** the mapper reads no file named by `transcript_path` or `cwd`

### Requirement: Ignored, rejected, unsupported, and malformed inputs have explicit outcomes

The mapper SHALL return an exact reason code for every non-normalized input and
SHALL NOT return a best-effort success for malformed, missing, unsupported, or
unverified input:

- `stop_hook_active` for a `Stop` receipt with `stop_hook_active = true`;
- `notification_type_not_attention` for a notification type outside the
  configured attention set;
- `unsupported_hook_event` for an unsupported or unknown hook event;
- `stop_failure_unverified` for `StopFailure` in v1;
- `missing_required_field` for a missing or blank required identity field
  (`session_id`, `hook_event_name`, or a required configured identity); the
  eligible text containers are optional in v1 and never trigger this rejection;
- `malformed_field` for a present field with the wrong type or shape;
- `malformed_json` for unparseable hook stdin, rejected before the pure mapper.

An `Unsupported` result SHALL carry a nullable `hook_kind`: `stop_failure`
for `StopFailure`, and `null` for hook events outside the semantic case set;
the raw `hook_event_name` is never stored as `hook_kind`.

`StopFailure` SHALL NOT fabricate `execution_error`. A `Stop` SHALL mean turn
ended, not task success. Failure SHALL never become success.

#### Scenario: Stop hook continuation is ignored

- **GIVEN** a `Stop` receipt with `stop_hook_active = true`
- **WHEN** the mapper evaluates it
- **THEN** the result is ignored with reason `stop_hook_active`
- **AND** no message is normalized for that receipt

#### Scenario: StopFailure stays unsupported

- **GIVEN** a `StopFailure` receipt with synthetic failure fields
- **WHEN** the mapper evaluates it
- **THEN** the result is unsupported with reason `stop_failure_unverified`
- **AND** no `execution_error` message is produced

#### Scenario: Malformed JSON is rejected before mapping

- **GIVEN** hook stdin that is not valid JSON
- **WHEN** the bridge receipt boundary parses it
- **THEN** the receipt is rejected with reason `malformed_json`
- **AND** the pure mapper is not invoked with a fabricated payload

#### Scenario: Missing required session identity is rejected

- **GIVEN** a `Stop` receipt without a nonblank `session_id`
- **WHEN** the mapper evaluates it
- **THEN** the result is rejected with reason `missing_required_field`
- **AND** no identity is derived from a missing value

### Requirement: Version support is an evidence gate

Every claimed hook event and field SHALL remain marked `unverified` until the
later implementation records a sanitized installed-version observation. The
version-support matrix SHALL record the claimed hook/field, authoritative
reference and version, evidence provenance, installed-version test procedure,
and status. Phase 1 SHALL NOT claim a tested minimum installed version.

`Stop` and `Notification` are the intended initial semantic cases.
`StopFailure` SHALL remain disabled until version support is verified, and
unsupported fields or hooks SHALL have explicit ignored, rejected, or
unsupported outcomes rather than fabricated success.

#### Scenario: No tested version is claimed in Phase 1

- **GIVEN** the Phase 1 specification and fixtures
- **WHEN** the version matrix is reviewed
- **THEN** every claimed event and field is marked `unverified`
- **AND** no installed-version test, minimum version, or runtime behavior is claimed

### Requirement: Phase 1 is specification and fixtures only

The Phase 1 deliverable SHALL consist only of the four OpenSpec artifact
classes under `openspec/changes/add-agent-hook-source/` and sanitized versioned
JSON fixture definitions under
`crates/iris-providers/tests/fixtures/claude_hooks/v1/`. It SHALL NOT add
production Rust, module registration, configuration, operations, generated
surfaces, dependencies, migrations, credentials, or runtime acceptance.

#### Scenario: The Phase 1 diff contains no runtime change

- **GIVEN** the completed Phase 1 change
- **WHEN** the diff is inspected
- **THEN** it contains only the specification artifacts and fixture definitions
- **AND** `git diff --check` passes
- **AND** no production behavior, operation, generated surface, or dependency changed
