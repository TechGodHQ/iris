# Proposal: Storage Encryption at Rest for First-Party Stores

## Problem

Iris retains conversation history by default, and its first-party stores
keep that history in plaintext. `LocalFsIngestStore`
(`crates/iris-storage/src/ingest.rs`) writes contacts, threads, message
bodies, archived-thread flags, cursors, replay records, and audit events
into one `ingest-state.json` snapshot committed by synced temporary file
and rename. `LocalFsStore` (`crates/iris-storage/src/lib.rs`) writes raw
attachment bytes plus a `*.meta.json` sidecar containing MIME type,
filename, size, and stored-at time. `LocalFsAuditLog`
(`crates/iris-audit/src/lib.rs`) appends hash-chained JSONL entries with
provider, source identifier, timestamp, and operation metadata.

Those files live under `IRIS_INGEST_DIR`, `IRIS_ATTACHMENT_DIR`, and
`IRIS_AUDIT_DIR` — in the reference deployment, the Docker volume
`iris-data:/data`. Anyone who obtains the disk, a volume snapshot, a
backup, or a leftover temporary file can read every retained message,
attachment filename, and audit record without an Iris credential.
Deployment-managed volume encryption may exist, but repository code
neither requires nor verifies it.

The ticket authorizes a bounded design only: Shiv asked that encryption
be considered without blocking history persistence.
This change therefore specifies a reviewed contract; it does not add
runtime cryptography, dependencies, credentials, or migration.

## Proposal

Define a PROPOSED storage-encryption contract:

1. a threat model and explicit limits — offline disk theft, stolen
   backups and volume snapshots, temporary files, and metadata leakage,
   not protecting a running authenticated process, root, swap/core
   dumps, transport encryption, or end-to-end messaging encryption;
2. an exact inventory of first-party content-bearing stores: normalized
   history, attachment bytes and metadata, audit/state files, temporary
   writes, and deployment backups, marked covered or excluded;
3. a comparison of deployment-managed encryption against
   backend-managed authenticated encryption using established libraries,
   and a recommendation that preserves pluggable backends, cross-process
   locks, atomic commit/replay behavior, and in-process LLM queries;
4. key reference, permissions, rotation, recovery, key-loss semantics,
   and wrong/missing-key failure, with keys never alongside ciphertext by
   default and never logged;
5. recognition and interruption-safe migration/versioning of existing
   plaintext, with no false acknowledgements or corruption, while
   existing history delivery continues independently;
6. small future implementation tasks with file-level seams and a
   deterministic fixture plan: restart and independent-process
   round-trips, tamper/truncation rejection, wrong/missing key,
   interrupted migration, rotation/recovery, concurrent commit, and
   secret-safe errors.

## Non-goals

- No Rust, dependency/lockfile, generated surface, config-key, workflow,
  credential, migration, deployment, release, publication, consumer
  repin, or production probe change in this slice.
- No transport/TLS encryption and no end-to-end messaging encryption;
  those are separate concerns and must not be conflated with storage
  encryption.
- No claim about deployed disk, volume, or backup encryption; no
  assertion that existing plaintext has been migrated.
- No custom cryptographic primitive or home-grown key schedule.
- No runtime implementation, key generation, key custody decision, or
  migration execution; security policy and migration choices require
  explicit review.

## Status

PROPOSED. Every path, environment variable, and configuration key named
in `design.md` is a contract placeholder for review. Nothing in this
change is an approved runtime default or implemented behavior.

## Impact

Documentation-only: four files under
`openspec/changes/add-storage-encryption/`. No runtime behavior, stored
data, dependencies, or public surface changes. Related history work
(COD-475, COD-492) is not blocked and is not modified.
