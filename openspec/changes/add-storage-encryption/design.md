# Design: Storage Encryption at Rest for First-Party Stores

## Status and frozen-artifact rule

This document is a PROPOSED design-only contract for COD-543. It changes
no runtime behavior, dependency or lockfile, generated artifact, public
route, CLI command, MCP tool, storage state, workflow, deployment, or
credential. The four files in this directory are the only intended diff.

The following merged artifacts remain frozen and authoritative for their
own scopes:

- `add-ingested-inbox/*` for the durable ingest foundation;
- `add-retained-history/*` and `add-outbound-history/*` for retained
  history and outbound producer contracts;
- `add-realtime-subscriptions/*` and `add-sse-replay-cursors/*` for live
  delivery and replay;
- `add-http-oauth/*` for the proposed HTTP authorization contract.

These are reviewed at their own revisions; this change neither reopens
nor amends them. It adds a PROPOSED encryption-at-rest contract that a
future implementation ticket may consume only after review and after the
reserved decisions below are answered.

## Verified baseline

Read-only inspection of `origin/main` at
`017a50e622d1ed8011a81cef2ccad50b6278e5f7` (the ticket's PM evidence cites
`b5dac2e645d58bfee1463b64d4a6dd1e3cd30749`; this section re-reads the
current head directly and restates only repository observations):

- `crates/iris-core/src/ingest.rs:1-6,101-108` defines the
  source-agnostic `IngestStore` contract: one `apply_batch` must make the
  normalized mutations, replay record, cursor, and audit event one
  transaction, and it must preserve durable all-or-nothing semantics.
- `crates/iris-storage/src/ingest.rs` implements that contract as
  `LocalFsIngestStore`. `state_path()` (line 37) names a single
  `ingest-state.json`; `lock_path()` (line 41) names
  `ingest-state.lock`. `apply_sync` (line 45) opens and exclusively locks
  the lock file, reads the whole snapshot, applies ordered mutations,
  records the batch's order-sensitive SHA-256 replay hash, and calls
  `write_state_atomically` (line 170): serialize with `serde_json`,
  create `ingest-state.json.tmp`, `write_all`, `sync_all`, open the
  parent directory, `fs::rename` the temp file, then best-effort
  directory sync. The persisted `IngestState` (line 137) holds
  `contacts`, `threads`, `messages`, `archived_threads`, `cursors`,
  `replays`, and `audit`. `read_state` (line 161) treats a missing file
  as an empty default state.
- `crates/iris-storage/src/lib.rs:9-15,76-83,89-145` implements
  `LocalFsStore` for attachments: raw bytes at
  `{root}/{shard}/{attachment-id}` and JSON metadata at
  `{root}/{shard}/{attachment-id}.meta.json`, with `mime_type`,
  optional `filename`, `size`, and `stored_at`. Both files are written
  with sequential `File::create` plus `write_all`/`flush`; there is no
  temporary-file/rename boundary for either file today.
- `crates/iris-audit/src/lib.rs` implements `LocalFsAuditLog`:
  append-only canonical JSON objects, one per line, grouped in
  `{root}/{YYYY-MM-DD}/{entry-id}.jsonl`; each `AuditEntry` carries
  `prev_hash` and `self_hash` (`crates/iris-core/src/audit.rs:38-49`).
  `append_with_key_check` (line 99) resolves the previous entry and
  computes the hash chain before calling `write_entry_atomically` (line
  210), which writes `.{id}.tmp`, syncs, and renames to `.jsonl` under
  `.iris-audit.lock` (line 80). `verify_chain` (line 196) rejects a
  broken `prev_hash` or a mismatched `self_hash`.
- `crates/iris-core/src/storage.rs:38-58` defines the interchangeable
  `AttachmentStore` trait; implementations live outside core. Iris core
  has zero external I/O dependencies (`.creed/config/development.md:5`).
- `crates/iris-core/src/audit.rs:100-108` defines the `AuditLog` trait,
  including `verify_chain`, without assuming a filesystem backend.
- `crates/iris-server/src/replay_broker.rs:17-36` retains normalized
  messages for SSE replay in a `VecDeque` in process memory; there is no
  durable file for retained replay on this revision.
- `deploy/docker-compose.yml` mounts the named volume `iris-data:/data`;
  `Dockerfile:29-34` sets `IRIS_ATTACHMENT_DIR=/data/attachments` and
  `IRIS_AUDIT_DIR=/data/audit`. `README.md:132-138` documents
  `IRIS_ATTACHMENT_DIR`, `IRIS_AUDIT_DIR`, `IRIS_INGEST_DIR`, and
  `IRIS_CONFIG`. `IRIS_INGEST_DIR` is consumed only when ingest sources
  are configured (`crates/iris-cli/src/commands.rs:112-140` and
  `crates/iris-mcp/src/main.rs:40-55`).
- `openspec/changes/` contains ten changes and no
  `add-storage-encryption` directory.

No encryption exists in the write paths above. This document does not
assert whether any particular deployment uses encrypted disks or
encrypted volumes; it treats that as deployment configuration outside
repository verification.

## Threat model

### Actors and assets

- **Offline storage attacker:** obtains a powered-off disk, a detached
  volume, a filesystem image, a stolen backup, or a hypervisor snapshot.
- **Backup/snapshot reader:** can read copied data without the running
  process, credentials, or the application.
- **Local unprivileged observer:** can read world-readable files or
  leftovers (this baseline expects service-user-only permissions).
- **Running-process attacker:** has code execution or memory access in
  the Iris process; storage encryption does not stop this actor.
- **Operator:** owns deployment configuration, keys, and recovery.
- **Provider:** an external source or sink (Telegram, SMS, WhatsApp,
  Email, Instagram, and future providers) that holds its own copy.

Assets: message bodies and subjects; contact and thread metadata;
attachment bytes, filenames, MIME types, and sizes; audit records;
cursors/replay records that reveal source activity; deployment provider
credentials; availability and integrity of the same data.

### Trust boundaries

1. Process memory ↔ storage adapter: plaintext exists in memory while a
   store is open and is never written to disk unencrypted in the target
   mode.
2. Storage adapter ↔ filesystem/volume: only envelopes and explicitly
   documented metadata cross this boundary.
3. Process ↔ key provider: the key reference and use-only key material
   are obtained out of band; key bytes never enter storage paths.
4. Iris host ↔ backup/snapshot system: copied bytes are ciphertext only
   if the backup is taken after encryption and is not a plaintext
   historical copy.
5. Iris ↔ provider upstream: provider-side copies are outside Iris and
   are not protected by storage encryption.
6. Deployment platform ↔ disk: volume encryption is platform-owned and
   is not verified by repository code.

### Threats and required dispositions

| ID | Threat or failure | Required disposition |
| --- | --- | --- |
| TH-01 | Stolen disk or detached volume read offline | Content stores at rest are AEAD ciphertext; no plaintext body in the data root. |
| TH-02 | Stolen backup or volume snapshot contains plaintext | Post-migration backups contain ciphertext; pre-migration backups stay an explicit, named exposure. |
| TH-03 | Temporary file or partial write leaves plaintext | Temp files are created only as ciphertext envelopes, with restrictive permissions and atomic rename; plaintext is never spooled. |
| TH-04 | Torn write produces corrupt or mixed state | Commit remains temp-file/fsync/rename; failed sealing aborts before any rename; no partial acknowledgement. |
| TH-05 | Ciphertext is truncated, reordered, or bit-flipped | AEAD tag and AAD binding reject it; no silent partial read. |
| TH-06 | Missing or wrong key is treated as an empty store | A present encrypted store with an unavailable/mismatched key fails closed; it never becomes the empty default state. |
| TH-07 | Key material sits beside ciphertext or in git | Default key reference is external to the data root; no key material in repo, config files, or envelopes. Reserved decision R1/R2. |
| TH-08 | Key or message content leaks through errors/logs | Stable error categories contain no key bytes, ciphertext, filename, or body; tracing logs identifiers and sizes only. |
| TH-09 | Rotation leaves data unreadable or silently unrecoverable | Key ids are versioned; old keys remain readable until re-encryption is verified; loss of all key copies is reported as unrecoverable, not corruption. |
| TH-10 | Interrupted migration leaves half-encrypted stores misread | Per-object envelopes are self-describing; a migration interruption leaves each object either plaintext or fully ciphertext, and the old object is not deleted until verification. |
| TH-11 | Two processes use different keys or versions | Cross-process lock files remain authoritative; startup refuses mixed key ids when the mode requires one active key; no dual-key write. |
| TH-12 | Filesystem metadata leaks content | Filenames, shard ids, sizes, counts, timestamps, and lock files are documented as visible; encrypting only bodies is never described as complete protection. |
| TH-13 | Deployment assumes volume encryption that is absent | The contract states that deployment encryption is optional/unverified; backend encryption is the independent control. Reserved decision R4. |
| TH-14 | Encryption changes replay/cursor semantics | Replay hashes and canonical batch identity remain computed over plaintext semantic content before sealing; commit ordering is unchanged. |
| TH-15 | Audit chain cannot be verified after encryption | Chain hashes remain over canonical plaintext entries; verification decrypts first and fails closed if a key is unavailable. |
| TH-16 | Encryption failure triggers plaintext fallback | No plaintext fallback in required mode; unavailability returns a storage error and leaves the previous committed state intact. |
| TH-17 | Nonce reuse or key confusion across objects | Per-object random data keys wrapped by a key-encryption key with a separate wrap nonce/tag per object; AAD binds store kind and role-qualified object identity; the envelope carries algorithm/key ids and independent wrap and content nonces and tags. |
| TH-18 | Key loss is mistaken for corruption and retries destroy data | Distinct `KeyUnavailable`/`KeyMismatch`/`DecryptFailed` errors; reads and writes stop; no overwrite, delete, or re-key on failure. |

### Explicit limits

Storage encryption protects data at rest against offline acquisition. It
does **not** protect against a running, authenticated Iris process, an
operator or root user, memory inspection, swap or core dumps, filesystem
journalling, deployment metadata, provider-side copies, or recipients of
sent messages. It is **not** transport encryption (TLS) and **not**
end-to-end messaging encryption. Encrypting message bodies alone does not
protect metadata such as thread membership, participant identifiers,
timestamps, attachment filenames, or access patterns; this design names
those leakages rather than claiming they are hidden.

## Storage inventory and initial coverage

| Store | Exact location and fields | Initial coverage | Notes |
| --- | --- | --- | --- |
| Normalized history snapshot | `$IRIS_INGEST_DIR/ingest-state.json`: `contacts`, `threads`, `messages`, `archived_threads`, `cursors`, `replays`, `audit` | Covered: entire serialized snapshot, including replay/cursor/audit records | `ingest-state.json.tmp` must be a ciphertext envelope; `ingest-state.lock` contains no content |
| Attachment content | `$IRIS_ATTACHMENT_DIR/<2-hex-shard>/<uuid>` raw bytes | Covered: raw bytes under AAD role `attachment/<uuid>/content` | Shard/id path remains visible |
| Attachment metadata | `$IRIS_ATTACHMENT_DIR/<2-hex-shard>/<uuid>.meta.json` (`mime_type`, `filename`, `size`, `stored_at`) | Covered: all sidecar fields under AAD role `attachment/<uuid>/meta`; size may also remain inferable from the envelope length | Filename is content-bearing and must not remain plaintext in the covered mode; the distinct role prevents swapping this envelope with the content envelope |
| Audit log | `$IRIS_AUDIT_DIR/<YYYY-MM-DD>/<uuid>.jsonl` (`action`, `provider`, `source_id`, `timestamp`, `metadata`) | Covered: full entry line; `self_hash`/`prev_hash` remain over canonical plaintext and are stored inside the envelope | Daily path and entry count remain visible; verification requires the key |
| Audit temp/lock | `$IRIS_AUDIT_DIR/<date>/.<uuid>.tmp`, `.iris-audit.lock` | Temp is covered (ciphertext only); lock is empty metadata | `verify_chain` must never read a temp file |
| Retained SSE replay | `crates/iris-server/src/replay_broker.rs` `VecDeque` in process memory | Excluded: no at-rest copy on this revision | If a durable retained-history store lands (for example the open retained-history slice), it must be added to this inventory before claiming coverage |
| Configuration | `IRIS_CONFIG` and environment (`IRIS_TELEGRAM_BOT_TOKEN`, email/IMAP secrets, ingest source secrets) | Excluded: separate credential-management scope; only a key *reference* may be configured here | Key material is not a config value in this design |
| Logs, tracing, diagnostics | stdout/stderr, platform logs | Excluded; must remain secret-safe (IDs and sizes only) | No body or key in logs; existing `tracing::debug!` attachment id/size is acceptable |
| Backups and volume snapshots | Deployment-managed copies of the data root | Conditional: ciphertext only when taken after encryption; pre-encryption copies remain plaintext | Iris cannot retroactively protect a backup it did not write |
| Filesystem metadata | inode names, sizes, mtimes, directory counts, free-space patterns | Excluded and documented | No claim of pattern hiding |
| Swap/core dumps | OS/host artifacts | Excluded; deployment hygiene (R9) | Process memory is plaintext while in use |

Initial coverage is therefore the three durable first-party stores —
normalized history, attachment bytes plus metadata, and audit entries.
It is **not** complete protection of the data root: path names, object
counts, sizes, timestamps, and lock files remain observable. The design
does not promise that encrypting message bodies alone is sufficient; a
store is either covered as a whole (snapshot or object) or listed as an
exclusion.

## Options compared

### A. Deployment-managed encryption only

Platform volume encryption (LUKS/dm-crypt, encrypted block volumes,
encrypted ZFS) or encrypted backups.

- Protects: offline disk theft and detached-volume theft when the key is
  not stored with the volume; often transparent to Iris.
- Does not protect: a mounted volume on a running host, copies taken to
  an unencrypted backup target, a hypervisor snapshot that includes the
  unlocked key, or an operator who can read the volume. It provides no
  per-object integrity signal and no application-level tamper evidence.
- Cost: zero Iris code; key custody and backup encryption are entirely
  deployment-owned and unverified by repository tests.

### B. Backend-managed authenticated encryption

Iris seals each covered object with an AEAD envelope under a key it
resolves through a key provider.

- Protects: offline disk/volume copies, backups and snapshots made from
  the ciphertext, and object-level tampering, independent of the storage
  platform; the key can live outside the data root.
- Does not protect: the running process, memory, operator access, or
  provider copies.
- Cost: key provisioning, rotation, recovery, migration, and startup
  dependency; a small per-read/write cost; envelope versioning.
- Query impact: none for current query surfaces. The durable ingest
  snapshot is only read-modify-written by `apply_batch` today; message
  listing remains provider-backed and unchanged. Attachments are
  addressed by id, and audit queries scan decrypted entries in process.
  Encryption therefore does not require encrypted search or a new query
  engine. A future durable history reader must decrypt in process before
  filtering and adopt the same envelope contract.

### Recommendation

Use **both**, with backend-managed envelope encryption as the primary
data control and deployment-managed encryption as defense in depth:

1. Iris seals the three covered stores with an AEAD envelope using an
   established library. No custom primitives.
2. Deployment volume encryption remains recommended for the whole data
   root, but it is never asserted or required by repository code and is
   not a substitute for the application control (R4).
3. Existing health/history delivery stays independent: encryption must
   not block the plaintext-era history path or COD-475/COD-492 work.

## Recommended architecture

```text
                 process memory (plaintext only while in use)
      ┌──────────────────────────────────────────────────────────┐
      │ iris-core contracts (zero external I/O)                  │
      │  Envelope, ContentCipher, KeyProvider, EncryptionMode,   │
      │  stable error taxonomy                                   │
      └───────────────▲──────────────────────▲───────────────────┘
                      │                      │
      ┌───────────────┴──────────┐  ┌────────┴──────────────────┐
      │ iris-storage ingest      │  │ iris-storage attachments  │
      │ whole-snapshot seal/unseal│ │ per-object seal/unseal    │
      └───────────────┬──────────┘  └────────┬──────────────────┘
                      │                      │
      ┌───────────────┴──────────┐  ┌────────┴──────────────────┐
      │ iris-audit line envelope │  │ iris-crypto adapter       │
      │ chain over plaintext     │  │ XChaCha20-Poly1305 + wrap │
      └───────────────┬──────────┘  └────────┬──────────────────┘
                      └──────────┬───────────┘
                                 ▼
             filesystem / volume: ciphertext + documented metadata
```

### Interfaces

Every interface below is a contract to be reviewed before implementation;
none exists at this revision.

- `Envelope` (iris-core, no I/O): versioned, byte-parseable layout:
  `magic "IRISENC" (7 bytes) | version u8 | algorithm u8 | key_id_len u8 |
  key_id (key_id_len bytes) | wrap_nonce (24 bytes) |
  wrapped_dek_len u16 | wrapped_dek (wrapped_dek_len bytes) |
  content_nonce (24 bytes) | content_len u64 | ciphertext
  (content_len bytes) | content_tag (16 bytes)`. All integers are
  big-endian. The per-object 32-byte DEK is sealed under the KEK with
  XChaCha20-Poly1305 using its own random `wrap_nonce`; `wrapped_dek` is
  that DEK ciphertext followed by its own 16-byte tag
  (`wrapped_dek_len = 48`; any other length is a format error). The
  content is sealed with the DEK under its own independent random
  `content_nonce` and trailing `content_tag`; the two operations never
  share a nonce or tag. The wrap AAD binds the ASCII domain
  `iris-wrap-v1`, `version`, `algorithm`, and `key_id`; the content AAD
  binds the ASCII domain `iris-content-v1`, the store kind, and the
  role-qualified object identity (below). The envelope carries no
  plaintext and no KEK, and decoding rejects truncation, trailing bytes,
  unknown versions or algorithms, and non-canonical lengths.
- Object identity for AAD is role-qualified whenever two envelopes can
  share the same logical id. Attachment content uses
  `attachment/<uuid>/content`; its metadata sidecar uses
  `attachment/<uuid>/meta`; swapping those two envelopes therefore fails
  AAD verification instead of opening as the wrong object. The ingest
  snapshot, including its pre-commit `.tmp` envelope, uses
  `ingest/snapshot`; an audit entry, including its pre-commit temp file,
  uses `audit/<entry-id>`. Temp files inherit the identity of the object
  they become, and locks are not envelopes. No pair shares an envelope
  identity without an explicit role component.
- `ContentCipher` (iris-core trait; implementation in `iris-crypto`):
  `seal(key_ref, aad, plaintext) -> Envelope` and
  `open(key_ref, aad, envelope) -> Plaintext`. Synchronous pure-crypto
  operations are acceptable at the storage boundary; the adapter may
  resolve keys asynchronously through `KeyProvider` before calling it.
- `KeyProvider` (iris-core trait; implementations in `iris-crypto`):
  `active_key_id() -> KeyId`, `resolve(KeyId) -> KeyMaterial` (use-only
  handle), and `list_readable_key_ids()`. Implementations may read an
  OS keyring, a permission-restricted file, an environment-referenced
  secret, or an external secret mount. No implementation logs key
  material or exposes it through `Debug`.
- `EncryptionMode` (iris-core value): `off`, `migrate`, `required`.
  `off` preserves today's behavior; `migrate` reads both formats and
  writes only envelopes; `required` refuses plaintext for covered
  stores and fails closed without a key. There is no implicit upgrade
  from `off`; mode is explicit deployment configuration.
- Existing backend contracts (`IngestStore`, `AttachmentStore`,
  `AuditLog`) do not change semantics. `LocalFs*` implementations accept
  an optional cipher/key provider; other backends may implement the same
  envelope contract or remain explicitly out of coverage. Pluggable
  backends are preserved because the core traits stay storage-agnostic.

### Dependencies (future implementation, not this change)

- `chacha20poly1305` (RustCrypto): established XChaCha20-Poly1305 AEAD
  with 192-bit nonces; used only through its public AEAD API. Chosen for
  nonce-misuse resistance and no hand-written primitives. Alternative
  `aes-gcm` (AES-256-GCM) is allowed only if R7 selects it for a
  deployment with hardware acceleration; the envelope algorithm id makes
  the choice explicit.
- `zeroize` (already present transitively in `Cargo.lock`): best-effort
  wiping of plaintext/key buffers after use; not a guarantee against
  memory inspection.
- `hkdf`/`sha2` only if key derivation is needed; `sha2` already backs
  the audit chain. Any new dependency is added only in the separately
  authorized implementation PR with lockfile review; this design adds
  none.
- No custom cryptographic primitive, key schedule, or format parser is
  permitted.

### Async, atomicity, and error handling

- Sealing happens before any filesystem write. The temp file contains
  only the envelope. `write_state_atomically` keeps its
  write/`sync_all`/rename ordering, so the commit point and the
  no-false-ack rule are unchanged; a sealing error occurs before the
  rename and leaves the previous snapshot intact.
- Ingest replay hashes and `IngestBatch::canonical_hash` remain computed
  over the plaintext semantic batch. Encryption never changes replay
  identity, cursor commits, or `AlreadyApplied`/`ReplayConflict`
  outcomes.
- Attachment writes are upgraded to the same discipline: content
  envelope to a temp file, fsync, rename; metadata envelope to a temp
  file, fsync, rename; only then return `AttachmentRef`. A crash between
  the two renames leaves an incomplete object that is reported as a
  storage error, never a resolvable reference with plaintext metadata.
- Audit entries are sealed after `self_hash` is computed over the
  canonical plaintext entry. `read_entries` decrypts each `.jsonl` line
  before chain reconstruction; `verify_chain` returns false or a
  typed error for tamper/missing key, never a silent empty chain.
- Cross-process locks (`ingest-state.lock`, `.iris-audit.lock`) continue
  to serialize writers. All processes must resolve the same active key
  id and envelope version; a mismatch is a startup error, not a dual
  write.
- Stable error categories: `KeyUnavailable`, `KeyMismatch`,
  `DecryptFailed`, `TamperDetected`, `UnsupportedEnvelopeVersion`,
  `PlaintextStorePresent`. Messages name the store and object class but
  never key bytes, ciphertext, body, filename, or source payload.
- `EncryptionMode::required` on a present plaintext store refuses to
  read it as empty and refuses writes until migration or explicit
  operator action. Missing key with an encrypted store is
  `KeyUnavailable`, never "empty".

## Key lifecycle

- **Reference, not material:** deployment configures `IRIS_STORAGE_KEY_REF`
  (placeholder) or an equivalent explicit reference. The reference may
  name an environment variable, a 0600 key file outside the data root, an
  OS keyring entry, or a mounted secret. Keys are never committed, never
  placed beside ciphertext by default, and never printed. R1/R2 reserve
  the actual custody choice.
- **Owner:** the deployment operator (Shiv) owns the KEK, recovery
  copies, and rotation authority. Iris receives use-only access for the
  lifetime of the process. No key escrow or backdoor exists by default.
- **Envelope:** per-object random DEK wrapped by the active KEK with
  XChaCha20-Poly1305 under its own `wrap_nonce` and tag; the envelope
  records `key_id` and algorithm, and the content is sealed under a
  separate independent `content_nonce` and tag. A new DEK, wrap nonce,
  and content nonce are generated for each snapshot write and each
  attachment object. Role-qualified AAD (`attachment/<uuid>/content`
  versus `attachment/<uuid>/meta`, plus the single roles in the Envelope
  contract) prevents cross-object and content/sidecar substitution.
- **Rotation:** add a new `key_id`, keep old keys readable, write new
  objects under the new key, and re-wrap/re-encrypt old objects with
  verification. Rotation is online only if both keys are available to
  every writer; otherwise it is an offline maintenance operation. Old
  key material is not deleted until every covered object is verified
  under a readable key.
- **Recovery and key loss:** if every copy of a KEK is lost, the covered
  data is unrecoverable by design. The error says so explicitly. There
  is no reset-to-empty, no automatic deletion, and no retry that
  overwrites ciphertext.
- **Wrong/missing key:** reads fail closed; writes fail closed; ingest
  does not advance a cursor or acknowledge a batch; audit verification
  reports unavailable rather than valid/empty; startup in `required`
  mode refuses to serve covered stores.
- **Versioning:** envelope `version` is explicit. Unknown versions fail
  closed. Migration may write a newer version while retaining read
  support for the previous one until verification completes.

## Migration of existing plaintext

- Covered stores recognize plaintext by the absence of the envelope
  magic; no heuristic guessing of file names is needed.
- `EncryptionMode::migrate` (or an explicit offline migration command)
  reads a plaintext object, seals it to a temp file, fsyncs, and renames
  over the original only after the envelope is complete. Each object is
  independent. An interruption leaves the original plaintext object or
  the complete ciphertext object, never a half-written mix.
- Before replacing an object, the migration verifies that the envelope
  decrypts and matches the plaintext semantic content (byte-for-byte for
  snapshot serialization, payload equality for attachments and audit
  lines). It does not delete or rewrite unrelated objects.
- Existing history delivery is independent: plaintext-era data remains
  readable during migration, and migration is not a precondition for
  COD-475/COD-492 or for serving already-retained history. There is no
  retroactive rewrite of historical records outside the covered stores.
- Failures do not produce false acknowledgements: an ingest batch is
  acknowledged only after the encrypted snapshot rename succeeds; a
  failed migration leaves the previous state usable and reports the
  exact object. Retrying is idempotent.
- Backups taken before migration remain plaintext and are documented as
  such; post-migration backups contain ciphertext. R5 reserves backup
  policy.

## Future implementation seams

| Area | File-level seam | Planned slice |
| --- | --- | --- |
| Core contract | `crates/iris-core/src/encryption.rs` (new), `crates/iris-core/src/lib.rs` exports | Envelope, traits, mode, errors; zero I/O |
| Crypto adapter | `crates/iris-crypto/src/lib.rs` (new crate), `Cargo.toml`, `Cargo.lock` | AEAD adapter, key provider implementations, known-answer and negative tests |
| Ingest store | `crates/iris-storage/src/ingest.rs` | Seal/unseal whole snapshot; ciphertext temp; fail-closed read |
| Attachments | `crates/iris-storage/src/lib.rs` | Per-object envelope, metadata sealing, atomic two-file commit |
| Audit | `crates/iris-audit/src/lib.rs` | Envelope per JSONL line; chain over plaintext; verify with key |
| Wiring | `crates/iris-cli/src/commands.rs`, `crates/iris-mcp/src/main.rs`, server startup/config | Key reference, mode, startup preflight, secret-safe errors |
| Migration/rotation | CLI/storage maintenance module | Offline migrate/rewrap, verification, interruption tests; public command must follow the generated-contract rule |
| Acceptance | test fixtures under the owning crates and `openspec` task evidence | Deterministic matrix SE-01…SE-18 |

Any public configuration or operation change (a new CLI command, HTTP
route, or MCP tool) must be declared once in `api/operations.yaml` and
projected through Hydra; a handwritten parallel surface is not
authorized by this design.

## Planned validation matrix (future, deterministic)

| ID | Case | Expectation |
| --- | --- | --- |
| SE-01 | Snapshot round-trip across restart | Encrypted snapshot reopens with identical contacts/threads/messages/cursors/replays/audit |
| SE-02 | Independent processes share one store | Second process reads and commits under the same key; lock serializes |
| SE-03 | Attachment content round-trip across restart | Bytes, MIME type, filename, and size match |
| SE-04 | Audit chain verifies after encryption | `verify_chain` true; entry order and hashes preserved |
| SE-05 | Ciphertext bit-flip | `TamperDetected`; no data returned |
| SE-06 | Ciphertext truncation | `DecryptFailed`; no partial object |
| SE-07 | Wrong key | `KeyMismatch`; no read, no write, no overwrite |
| SE-08 | Missing key with encrypted store | `KeyUnavailable`; store is not treated as empty |
| SE-09 | Required mode sees plaintext | `PlaintextStorePresent`; no silent read or write |
| SE-10 | Migration interrupted mid-object | Original plaintext object still usable; no half-envelope |
| SE-11 | Migration completes | Every object decrypts; plaintext fixture is absent |
| SE-12 | Key rotation | Old and new objects read; new writes use the new `key_id` |
| SE-13 | Total key loss | Explicit unrecoverable error; no delete or reset |
| SE-14 | Concurrent commit | Two writers produce one serialized committed state, no fork |
| SE-15 | Replay identity | Same `replay_key` + same content is `AlreadyApplied`; different content is `ReplayConflict` |
| SE-16 | Interrupted ingest write | Previous snapshot remains valid; no false acknowledgement |
| SE-17 | Secret-safe errors/logs | No key, body, filename, or ciphertext in messages; IDs/sizes only |
| SE-18 | Metadata leakage inventory | Path names, sizes, counts, timestamps documented; no claim of hidden metadata |

## Reserved decisions (explicit, not silently chosen)

- **R1 — Key ownership and recovery:** who holds the KEK, where the
  recovery copy lives, and whether escrow is allowed.
- **R2 — Key provider backend:** environment-referenced secret, 0600
  file, OS keyring, or external secret manager; and process permissions.
- **R3 — Metadata coverage:** confirm the recommended encrypted coverage
  for attachment filenames and audit metadata in the first implementation,
  or record an accepted, documented leakage that amends the inventory.
- **R4 — Deployment volume encryption:** whether the reference
  deployment must enable platform volume encryption, and how that is
  verified operationally (never claimed from repo code).
- **R5 — Backups and snapshots:** retention, encryption of backup
  targets, and how pre-migration plaintext backups are retired.
- **R6 — Migration execution:** window, operator approval, rollback, and
  whether migration runs offline or online.
- **R7 — Algorithm policy:** XChaCha20-Poly1305 default versus
  AES-256-GCM where hardware policy requires it.
- **R8 — Rotation cadence and key retirement:** schedule, overlap
  window, and deletion approval.
- **R9 — Memory hygiene:** swap/core-dump policy and whether OS-level
  protections are required for the service.
- **R10 — Performance/availability threshold:** acceptable latency and
  failure behavior when the key provider is temporarily unavailable.

## Non-claims

This change does not implement encryption, generate or store keys,
migrate data, change dependencies, or claim that any deployment is
encrypted. It does not assert protection from a running process, root,
memory inspection, swap/core dumps, provider copies, or end-to-end
messaging. Merging it authorizes none of the reserved decisions; each
future implementation slice needs its own reviewed contract and
acceptance.
