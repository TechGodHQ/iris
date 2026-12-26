# Tasks: Agent Hook Source (Phase 1)

This file is the living execution plan for the COD-495 Phase 1 source
specification. Every task is unchecked because this change is
specification-and-fixtures only. Owners and predecessors are planning
boundaries; they do not authorize runtime, credential, installation, release,
deployment, or live-source work from this PR.

## Specification and evidence gates

- [ ] T1 — **Owner: Iris PM / COD-495; predecessor: none — this specification
  gate.** Review `proposal.md`, `design.md`, `specs/agent-hook-source/spec.md`,
  the fixture matrix, the reserved decisions R1-R8, and the structural
  validation fallback. Confirm the Phase 1 completion boundary: four artifact
  classes plus sanitized JSON definitions only.

- [ ] T2 — **Owner: future implementation ticket; predecessor: T1 and an
  operator-selected supported installed Claude Code version.** Execute the
  version-support evidence plan with synthetic payloads: record the exact
  installed version, observed field set, authoritative reference version,
  provenance, and `verified`/`unverified` status per claimed event and field.
  Do not claim a minimum version, read transcripts, tool payloads, private
  prompts, credentials, or real working directories.

- [ ] T3 — **Owner: future implementation ticket (iris-providers);
  predecessor: T2 and approved T1 artifacts.** Implement the pure mapper in
  `crates/iris-providers/src/claude_hooks/` for the verified `Stop` and
  `Notification` cases, the COD-491 canonical identities, explicit direction,
  consent/redaction, and the exact ignored/rejected/unsupported taxonomy. Add
  no operation, generated surface, transport, spool, or installation behavior.

- [ ] T4 — **Owner: future implementation ticket (iris-providers tests);
  predecessor: T3.** Turn the versioned contract examples into executable
  synthetic fixture tests covering the complete semantic matrix, including
  retry identity, collision isolation, direction, consent, malformed inputs,
  and the disabled `StopFailure` outcome. Fixtures remain synthetic; no
  transcript or private data is read.

## Bridge, spool, packaging, and public surface

- [ ] T5 — **Owner: future bridge ticket (`contrib/claude-hooks/`);
  predecessor: T3 and the COD-496 spool contract.** Implement the thin receipt
  boundary that assigns the occurrence ID and receipt timestamp exactly once,
  persists them durably before submission, and reuses them on retry. It must
  not orchestrate Claude sessions, manage tool permissions, or duplicate
  mapping semantics.

- [ ] T6 — **Owner: COD-496; predecessor: T5 interface and COD-491
  registration rules.** Implement the durable local spool with its own
  reviewed finite capacity, retention, recovery, and replay guarantees. No
  spool bound or TTL is chosen by this Phase 1 specification.

- [ ] T7 — **Owner: COD-497; predecessor: T4, T5, and T6.** Package and
  install the thin bridge for the supported host environment, including
  sanitized configuration, opt-in declaration, version pinning, and
  uninstall/rollback. No installation behavior is authorized by Phase 1.

- [ ] T8 — **Owner: future Hydra-projected implementation ticket;
  predecessor: T3 and an R8 disposition.** If a public local entrypoint is
  approved, declare it once as a noun-based operation in
  `api/operations.yaml` and project it through Hydra. Do not hand-write a
  transport, CLI, or source-named route; no operation is created here.

## Security, capacity, and end-to-end acceptance

- [ ] T9 — **Owner: Shiv / security review; predecessor: T1.** Record
  dispositions for R1 payload/text limits, R2 retention/spool bounds, R3
  credential/destination policy, R4 minimum tested version, R5 redaction
  profile, R6 packaging ownership, R7 project-label configuration, and R8
  public entrypoint. Unanswered items block only the dependent slices.

- [ ] T10 — **Owner: future end-to-end acceptance ticket; predecessor: T3-T8
  and COD-492/COD-493/COD-494 readiness.** Prove a synthetic opted-in hook
  occurrence reaches Iris through the normal ingest path, is readable through
  retained history, stays zero-provider-I/O on retained reads, and remains
  ineligible for Rite selection without `content_opt_in = true`. No release,
  deployment, or consumer repin follows from this task.
