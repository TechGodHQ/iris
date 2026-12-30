# Tasks: Storage Encryption at Rest

This file is the living execution plan for the COD-543 design. Every task
is unchecked because this PR is design-only. Owners and predecessors are
planning boundaries; they do not authorize runtime, credential, migration,
release, deployment, or live-probe work from this PR. Each slice is sized
for one focused implementation session (≤2 hours) and has an independent,
deterministic test.

## Specification and policy gates

- [ ] T1 — **Owner: Iris PM / COD-543 review; predecessor: none —
  this specification gate.** Review `proposal.md`, `design.md`,
  `specs/storage-encryption/spec.md`, and this file. Confirm the threat
  model and limits, the inventory and exclusions, the options comparison,
  the envelope/key lifecycle, migration boundaries, reserved decisions
  R1–R10, and the future validation matrix. Keep frozen sibling changes
  byte-unchanged. **Test:** artifact inspection and `git diff --check`;
  no runtime test is meaningful at this gate.

- [ ] T2 — **Owner: Shiv; predecessor: T1.** Record dispositions for the
  reserved decisions R1–R10 (key ownership/recovery, key provider,
  metadata coverage, deployment volume encryption, backups, migration
  window, algorithm policy, rotation cadence, memory hygiene, and
  availability threshold). Unanswered decisions block only the dependent
  implementation slices. **Test:** a signed decision record in the
  implementation ticket naming each disposition; no code.

## Core contracts (zero I/O)

- [ ] T3 — **Owner: future implementation ticket (iris-core);
  predecessor: T2 and approved T1 artifacts.** Add
  `crates/iris-core/src/encryption.rs` with the versioned `Envelope`
  layout, `ContentCipher` and `KeyProvider` traits, `EncryptionMode`
  (`off`/`migrate`/`required`), `KeyId`/`KeyMaterial` handles, and the
  `KeyUnavailable`/`KeyMismatch`/`DecryptFailed`/`TamperDetected`/
  `UnsupportedEnvelopeVersion`/`PlaintextStorePresent` error taxonomy.
  No filesystem, network, keyring, or provider dependency in core.
  **Test:** deterministic serialization/round-trip and error-display
  tests; a compile check that core still has zero I/O dependencies.

- [ ] T4 — **Owner: future implementation ticket (new iris-crypto
  crate); predecessor: T3.** Implement the AEAD adapter over
  `chacha20poly1305` (XChaCha20-Poly1305; `aes-gcm` only if R7 selects
  it), per-object DEK generation, KEK wrapping with its own random
  `wrap_nonce`/tag, independent content `content_nonce`/tag, AAD binding
  to store kind and role-qualified object identity, and the exact
  parseable envelope framing from `design.md`. Use only established
  library APIs; no custom primitives. **Test:** known-answer vectors,
  unique nonces/data keys, tamper/truncation rejection, wrong-key and
  algorithm-id mismatch, envelope round-trip, and content/metadata
  envelope-swap rejection for an attachment id.

- [ ] T5 — **Owner: future implementation ticket (iris-crypto);
  predecessor: T3/T4.** Implement `KeyProvider` backends selected by R2
  (environment-referenced secret, 0600 file outside the data root, OS
  keyring, or mounted secret), plus an explicit in-memory test provider.
  Enforce reference-only configuration and redacted `Debug`. **Test:**
  missing reference, absent secret, wrong permissions, wrong key id, and
  secret-free error/log assertions.

## Storage backends

- [ ] T6 — **Owner: future implementation ticket (iris-storage);
  predecessor: T3/T4/T5.** Add optional cipher/key-provider support to
  `LocalFsIngestStore`: seal the whole `IngestState` snapshot before the
  temp write, keep `write_all`/`sync_all`/rename commit ordering, and
  unseal on read. In `required` mode refuse plaintext or missing keys;
  keep `canonical_hash`, replay records, cursors, and audit events
  unchanged semantically. **Test:** SE-01, SE-02, SE-05, SE-06, SE-08,
  SE-09, SE-14, SE-15, SE-16 and a restart with two independent
  processes.

- [ ] T7 — **Owner: future implementation ticket (iris-storage);
  predecessor: T3/T4/T5.** Seal attachment content and metadata in
  `LocalFsStore`; introduce temp-file/fsync/rename for both files; return
  `AttachmentRef` only after both renames succeed; report an incomplete
  object as a storage error rather than a resolvable reference.
  **Test:** SE-03, SE-05, SE-06, SE-07, SE-08, SE-10, SE-17 and an
  interrupted two-file commit fixture.

- [ ] T8 — **Owner: future implementation ticket (iris-audit);
  predecessor: T3/T4/T5.** Seal each audit JSONL line after computing
  `self_hash` over the canonical plaintext entry; decrypt before
  `read_entries`/`verify_chain`; keep `.iris-audit.lock` serialization
  and temp-file/rename appends. **Test:** SE-04, SE-05, SE-06, SE-08,
  SE-12, SE-17 and a chain verification after restart.

## Configuration, CLI, and maintenance

- [ ] T9 — **Owner: future implementation ticket (iris-cli / iris-mcp /
  iris-server; predecessor: T3–T8).** Wire `IRIS_STORAGE_KEY_REF`
  (placeholder), `EncryptionMode`, and the selected key-provider backend
  through the existing CLI/MCP/server configuration paths. Fail closed
  at startup in `required` mode when the key or provider is unavailable.
  If any public configuration surface changes, declare it through
  `api/operations.yaml` and Hydra, not a handwritten route or flag.
  **Test:** startup matrix for off/migrate/required, missing key,
  wrong key, and secret-safe diagnostics; generated-surface freshness if
  a public operation changes.

- [ ] T10 — **Owner: future implementation ticket (storage maintenance /
  CLI); predecessor: T6–T9 and an approved R6.** Implement the offline
  migration and rotation path: per-object plaintext detection, seal to
  temp, fsync, verify decryption and semantic equality, rename, and only
  then retire the old object. Support interruption recovery and key
  re-wrap/re-encrypt. **Test:** SE-10, SE-11, SE-12, SE-13, SE-18 and a
  resumable migration fixture; no deletion before verification.

- [ ] T11 — **Owner: future implementation ticket; predecessor:
  T6–T10.** Execute the full deterministic matrix SE-01–SE-18 in
  isolated fixture directories with synthetic messages, synthetic
  attachments, and test-only keys. Record command, exit code, and actual
  output per case. Missing, skipped, or unavailable cases block rollout
  and are reported as unverified. **Test:** matrix completeness and a
  no-production-credential check.

## Documentation and rollout (separate authorization)

- [ ] T12 — **Owner: future implementation ticket; predecessor:
  T11.** Document operator runbook: key reference setup, permissions,
  rotation, recovery, migration/rollback, backup handling, and the exact
  limits from `design.md`. Update `README.md` and deployment notes only
  after the runtime lands. **Test:** documentation review against the
  implemented behavior; no claim of deployed encryption.

Rollout, release, deployment, consumer repin, and any migration of real
data remain separate human-owned decisions. This task list authorizes
none of them.
