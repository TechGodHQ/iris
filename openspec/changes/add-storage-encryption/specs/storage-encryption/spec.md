# Storage Encryption at Rest Specification

Status: PROPOSED specification gate for COD-543. If approved, these
requirements bound a future, separately reviewed implementation. No
runtime behavior, dependency, key, migration, or deployment is changed or
claimed by this change. Matrix case identifiers `SE-01` through `SE-18`
map one-to-one to the synthetic acceptance matrix in `design.md`;
scenarios not tied to a matrix case are explicitly marked `(non-matrix)`.

## ADDED Requirements

### Requirement: Storage encryption has an explicit threat model and explicit limits

The design SHALL name the assets, actors, trust boundaries, and failure
modes that storage encryption addresses: offline disk or volume theft,
stolen backups and snapshots, temporary-file exposure, and metadata
leakage. It SHALL state what is not protected — a running authenticated
process, root or operator access, process memory, swap/core dumps,
filesystem metadata, provider-side copies, transport encryption, and
end-to-end messaging encryption. It SHALL NOT claim that encrypting
message bodies alone protects conversation history or metadata.

#### Scenario: SE-18 limits are stated, not implied

- **GIVEN** the reviewed security documents
- **WHEN** a reader looks for the guarantees of storage encryption
- **THEN** the documents name offline-acquisition protection and list the
  excluded actors and channels
- **AND** they distinguish storage encryption from transport and
  end-to-end encryption
- **AND** they do not describe filesystem path names, sizes, counts,
  timestamps, or lock files as hidden

### Requirement: The first-party storage inventory is exact and coverage is explicit

The specification SHALL inventory every first-party content-bearing
store with its exact path pattern and fields: the normalized-history
`ingest-state.json` snapshot, attachment content and `*.meta.json`
metadata, audit JSONL entries, temporary files, locks, configuration,
logs, retained in-process replay, and deployment backups. Each item SHALL
be marked covered or excluded. The inventory SHALL state the initial
coverage boundary and SHALL NOT promise complete protection from
encrypting only part of the data root.

#### Scenario: Every durable store is classified (non-matrix)

- **GIVEN** the repository at the reviewed revision
- **WHEN** the inventory is compared with the durable write paths
- **THEN** each of `ingest-state.json`, attachment content, attachment
  metadata, and audit entries is marked covered
- **AND** configuration secrets, logs, filesystem metadata, swap/core
  dumps, provider copies, and pre-encryption backups are marked excluded
  or conditionally covered
- **AND** retained SSE replay is identified as in-process memory with no
  at-rest copy at this revision

### Requirement: Covered data uses authenticated encryption from established libraries

Covered stores SHALL be sealed with an AEAD construction from an
established library (XChaCha20-Poly1305 by default; AES-256-GCM only if
a recorded decision selects it). A versioned envelope SHALL carry the
algorithm id, key id, an independent random nonce and authentication tag
for the DEK wrap, and an independent random nonce and authentication tag
for the content seal, plus the wrapped data key, content length, and
ciphertext. It SHALL contain no plaintext and no key-encryption key. The
framing SHALL define every field length and SHALL reject truncation,
trailing bytes, unknown versions or algorithms, and non-canonical
lengths. The implementation SHALL NOT define a custom cryptographic
primitive, key schedule, or unauthenticated mode.

#### Scenario: SE-05 tampering is rejected

- **GIVEN** a sealed snapshot, attachment, or audit entry
- **WHEN** one ciphertext byte is modified
- **THEN** opening it fails with a tamper error
- **AND** no plaintext is returned and no state is overwritten

#### Scenario: SE-06 truncation is rejected

- **GIVEN** a sealed attachment, snapshot, or audit entry
- **WHEN** its ciphertext is truncated or a complete envelope boundary is
  removed
- **THEN** opening it fails with an explicit decrypt/format error
- **AND** no partial object is returned and no state is overwritten

#### Scenario: Unknown envelope versions fail closed (non-matrix)

- **GIVEN** a stored envelope whose version or algorithm id is not
  supported by the running implementation
- **WHEN** a read is attempted
- **THEN** the read fails with an explicit unsupported-version error
- **AND** it is not interpreted as plaintext or as an empty store

### Requirement: Attachment objects and audit entries are sealed independently

Attachment content bytes and their metadata sidecar SHALL each be sealed
in an envelope bound to a distinct role of the attachment identity
(`attachment/<uuid>/content` and `attachment/<uuid>/meta`), so the two
envelopes cannot be swapped between the content path and the metadata
path. Audit entries SHALL be sealed per JSONL line, with `prev_hash` and
`self_hash` still computed over the canonical plaintext entry. A commit
SHALL return a resolvable attachment reference only after both
attachment files are durably committed, and an interrupted pair SHALL be
reported as incomplete rather than silently served.

#### Scenario: SE-03 attachment round-trip across restart

- **GIVEN** an attachment stored through the encrypted attachment store
- **WHEN** the process restarts and fetches it by id
- **THEN** bytes, MIME type, filename, and size match the original
- **AND** the on-disk object is an envelope with no plaintext content

#### Scenario: SE-04 audit chain verifies after encryption

- **GIVEN** encrypted audit entries written by one or more processes
- **WHEN** `verify_chain` reads them after a restart
- **THEN** the plaintext chain hashes and ordering are identical to the
  plaintext-era entries
- **AND** a missing key or tampered entry fails verification rather than
  returning an empty valid chain

### Requirement: Encryption preserves pluggable backends, locks, atomic commit, and replay semantics

The existing `IngestStore`, `AttachmentStore`, and `AuditLog` contracts
SHALL retain their semantics. Encryption SHALL be optional at the
backend boundary so other backends can implement the same envelope
contract or be explicitly excluded. Writers SHALL keep the
cross-process lock and temp-file/fsync/rename commit discipline.
Replay hashes and canonical batch identity SHALL remain computed over
plaintext semantic content, so `AlreadyApplied` and `ReplayConflict`
outcomes are unchanged.

#### Scenario: SE-02 independent processes share one store

- **GIVEN** two independent Iris processes using the same encrypted
  store, key id, and key material
- **WHEN** both attempt a commit
- **THEN** the lock serializes the writers and one consistent committed
  state results
- **AND** neither process observes a partially written snapshot

#### Scenario: SE-14 concurrent commit does not fork state

- **GIVEN** a lock-protected ingest store
- **WHEN** two batches arrive concurrently from separate processes
- **THEN** the final snapshot is readable and contains the serialized
  effect of both commits
- **AND** no second snapshot or mixed-key file is left behind

#### Scenario: SE-15 replay identity survives encryption

- **GIVEN** the same `replay_key` and the same plaintext batch content
- **WHEN** the batch is applied a second time
- **THEN** the outcome is `AlreadyApplied`
- **AND** a same-key batch with different content yields
  `ReplayConflict`
- **AND** neither outcome depends on ciphertext bytes or a random nonce

#### Scenario: SE-16 interrupted write does not acknowledge

- **GIVEN** an ingest commit whose sealing or rename is interrupted
- **WHEN** the caller inspects the result
- **THEN** no successful outcome is reported
- **AND** the previous committed snapshot remains readable and unchanged

### Requirement: Key material is referenced externally and never stored beside ciphertext or logged

Configuration SHALL carry a key reference, not raw key material. The
default key reference SHALL resolve from an environment-referenced
secret, a permission-restricted file outside the data root, an OS
keyring, or a mounted secret, as selected by the reserved decision.
Envelopes SHALL NOT contain a KEK. Errors and logs SHALL NOT contain key
bytes, ciphertext, message bodies, or attachment filenames.

#### Scenario: SE-17 diagnostics are secret-safe

- **GIVEN** a sealing, opening, or key-resolution failure
- **WHEN** the error is displayed and logged
- **THEN** the message names the store and error category only
- **AND** it contains no key material, plaintext body, filename, or
  ciphertext
- **AND** the same holds for startup and migration diagnostics

#### Scenario: Keys are not committed with data (non-matrix)

- **GIVEN** a repository checkout and a data directory
- **WHEN** a reviewer inspects configuration and envelopes
- **THEN** no KEK or data key exists in tracked files or beside ciphertext
- **AND** only an external reference or key id appears in configuration

### Requirement: Key rotation, recovery, and key loss have explicit, fail-closed semantics

The contract SHALL define key ids, an active key, readable old keys, and
a re-wrap/re-encrypt path. Rotation SHALL keep old data readable until
re-encryption is verified. If every copy of a required key is lost, the
covered data SHALL be reported as unrecoverable; the implementation
SHALL NOT reset the store to empty, delete ciphertext, or retry with a
new key as if the data were corrupt.

#### Scenario: SE-12 rotation keeps old and new data readable

- **GIVEN** data sealed under key id A and a rotation to key id B
- **WHEN** the rotation completes and new writes occur
- **THEN** objects under A and B both decrypt
- **AND** new objects carry key id B
- **AND** A is not retired until every covered object is verified

#### Scenario: SE-13 total key loss is not corruption

- **GIVEN** an encrypted store and no remaining copy of its KEK
- **WHEN** a read or startup is attempted
- **THEN** the error states that the key is unavailable and the data is
  unrecoverable
- **AND** no file is deleted, overwritten, or silently replaced with an
  empty store

### Requirement: Wrong, missing, or mismatched keys fail closed without false acknowledgement

A present encrypted store with an unavailable, wrong, or mismatched key
SHALL produce a typed failure. It SHALL NOT be read as the empty default
state. A plaintext store in `required` mode SHALL produce a
`PlaintextStorePresent` failure until migration or explicit operator
action. Ingest SHALL NOT advance a cursor or acknowledge a batch on any
such failure.

#### Scenario: SE-07 wrong key is rejected

- **GIVEN** an encrypted store sealed under one key
- **WHEN** a process supplies a different valid key
- **THEN** the read fails with `KeyMismatch`
- **AND** the process does not write, overwrite, or truncate the store

#### Scenario: SE-08 missing key is not an empty store

- **GIVEN** an encrypted `ingest-state.json` exists
- **WHEN** the configured key is absent
- **THEN** the result is `KeyUnavailable`
- **AND** the process does not treat the store as new or empty
- **AND** it does not commit a fresh snapshot over the ciphertext

#### Scenario: SE-09 required mode refuses plaintext

- **GIVEN** `EncryptionMode::required`
- **WHEN** a covered store is present without an envelope
- **THEN** the read fails with `PlaintextStorePresent`
- **AND** no silent plaintext read, write, or delete occurs

### Requirement: Existing plaintext can be migrated without interruption, corruption, or retroactive rewrite

The design SHALL recognize plaintext by the absence of the envelope
magic and SHALL migrate each object independently: seal to a temporary
file, fsync, verify decryption and semantic equality, then rename over
the original. An interruption SHALL leave the original plaintext object
or a complete ciphertext object, never a partial mix. Old objects SHALL
NOT be deleted before verification. Migration SHALL NOT rewrite
historical records outside the covered stores and SHALL NOT block
existing history delivery.

#### Scenario: SE-10 interrupted migration preserves the original

- **GIVEN** a plaintext object being migrated
- **WHEN** the process is killed after the temporary envelope is written
  but before the rename
- **THEN** the original plaintext object remains readable
- **AND** the temporary file is ciphertext only and is not treated as the
  committed object

#### Scenario: SE-11 completed migration is verified

- **GIVEN** a plaintext fixture store
- **WHEN** migration completes successfully
- **THEN** every migrated object decrypts to its original semantic
  content
- **AND** the plaintext fixture is no longer present at the covered path
- **AND** an independent restart can read the migrated store

### Requirement: Existing LLM-friendly query surfaces keep working over encrypted stores

The design SHALL preserve the existing query model: message listing
remains provider-backed and unchanged; the durable ingest snapshot is
read-modify-written by `apply_batch` and must be decrypted in process
before any future reader filters it; attachments are addressed by id;
audit queries scan decrypted entries. Encryption SHALL NOT require a new
encrypted-search engine or change list/thread/message semantics. The
design SHALL NOT claim protection of memory while a query is executing.

#### Scenario: SE-01 restart query semantics are identical

- **GIVEN** a store sealed with the current envelope
- **WHEN** the process restarts and reopens it
- **THEN** contacts, threads, messages, cursors, and replay records are
  identical to the pre-restart plaintext semantics
- **AND** provider-backed listing and attachment/audit filtering behavior
  is unchanged
- **AND** plaintext exists only in process memory while a query runs

### Requirement: Future acceptance is deterministic, synthetic, and evidence-backed

The future implementation SHALL execute the matrix `SE-01` through
`SE-18` with synthetic fixtures and test-only keys, without production
credentials, live sends, production endpoints, or personal data. Each
case SHALL record its command, exit code, and actual output. Missing,
skipped, or unavailable cases SHALL be reported as unverified and SHALL
block rollout; they SHALL NOT be replaced by a fabricated pass.

#### Scenario: Secret-safe evidence (non-matrix)

- **GIVEN** the acceptance matrix is executed
- **WHEN** logs and captured outputs are reviewed
- **THEN** no test key, body, filename, or ciphertext appears in the
  evidence
- **AND** unavailable cases are explicitly listed rather than marked
  passed

### Requirement: Reserved security decisions stay human-owned and runtime work is not authorized here

The specification SHALL list the unresolved decisions — key ownership
and recovery, key provider, metadata coverage, deployment volume
encryption, backups, migration window, algorithm policy, rotation
cadence, memory hygiene, and availability threshold — and SHALL leave
them to explicit review. Merging this design SHALL NOT implement
encryption, select a key policy, generate or store keys, migrate data,
change dependencies, deploy, or authorize a release. A runtime
follow-up SHALL require its own reviewed contract and acceptance.

#### Scenario: No runtime completion claim (non-matrix)

- **GIVEN** this specification-only change is reviewed and merged
- **WHEN** its status and follow-up tasks are read
- **THEN** it states that storage encryption is not implemented and that
  plaintext remains the current behavior
- **AND** every implementation slice remains gated by the reserved
  decisions and a separate authorization

#### Scenario: Dependencies are not silently introduced (non-matrix)

- **GIVEN** the reviewed diff
- **WHEN** a reviewer inspects `Cargo.toml`, `Cargo.lock`, and generated
  artifacts
- **THEN** this change adds no dependency, lockfile entry, generated
  surface, or runtime configuration
- **AND** any future dependency appears only in its separately reviewed
  implementation PR with the established-library justification
