# Tasks: HTTP OAuth Authorization Contract

This file is the living execution plan for the COD-462 HTTP OAuth
specification. Every task is unchecked because this PR is
specification-only. Owners and predecessors are planning boundaries; they
do not authorize runtime, credential, migration, release, deployment, or
live-probe work from this PR.

## Specification and policy gates

- [ ] T1 — **Owner: Iris PM / COD-462 review; predecessor: none — this
  specification gate.** Review `proposal.md`, `design.md`, and
  `specs/http-oauth/spec.md`. Confirm the threat model, actor assumptions,
  flow comparison, proposed wire/error shapes, scope boundaries, storage
  rules, compatibility plan, reserved decisions, and acceptance matrix.
  Keep frozen sibling changes byte-unchanged.

- [ ] T2 — **Owner: Shiv; predecessor: T1.** Record dispositions for the
  reserved decisions R1-R8 that the bounded implementation depends on:
  authorization server authority, browser persistence, refresh lifetime,
  revocation bound, key custody/rotation, DPoP posture, SSE stream lifetime,
  and long-term static-bearer status. Unanswered questions block only the
  dependent implementation slices.

## Bounded runtime implementation (future, separately authorized ticket)

- [ ] T3 — **Owner: future implementation ticket (iris-core);
  predecessor: T2 and approved T1 artifacts.** Add zero-I/O typed
  principal, token-claim, scope, and validation-result values for the
  approved token profile. No network, filesystem, provider, or logging I/O
  in core. Cover issuer, audience, signature, `exp`/`nbf`/`iat`, algorithm,
  and scope decisions with deterministic synthetic vectors.

- [ ] T4 — **Owner: future implementation ticket (iris-server);
  predecessor: T3.** Wire one auth middleware that extracts a single
  Authorization header, applies the core validation result, constructs a
  typed principal, and returns the reviewed 401/403/503 shapes before any
  generated or mounted operation handler runs. Preserve the current
  `/health` exemption and do not add a provider-specific route.

- [ ] T5 — **Owner: future implementation ticket (iris-server);
  predecessor: T3/T4.** Implement the RFC 8414 metadata and JWKS client
  with HTTPS-only fetch, exact issuer check, 300-second maximum cache TTL,
  single-flight refresh, one bounded unknown-`kid` refetch per 30 seconds,
  a 60-second stale-key grace, and fail-closed 503 behavior. Cover key
  rotation and outage cases without a static-bearer fallback.

- [ ] T6 — **Owner: future implementation ticket / authorization-server
  integration; predecessor: T2/T4/T5.** Integrate the selected
  authorization server for authorization-code plus PKCE S256, exact
  redirect matching, one-time state, `iss` response validation, token
  exchange, refresh rotation, and revocation. No implicit grant, ROPC,
  token-in-response, or URL credential path is added.

- [ ] T7 — **Owner: separate browser-client ticket in the reviewed client
  repository; predecessor: T2/T6.** Implement the browser authorization
  code plus PKCE flow, memory-only token storage, logout/revocation, and
  header-capable SSE streaming. This task does not duplicate the currently
  operator-owned Iris Clients pilot; its adoption remains its own review.

- [ ] T8 — **Owner: future implementation ticket (iris-cli/iris-mcp);
  predecessor: T6/T7.** Add a shared header credential provider for the
  compiled CLI and MCP host using the device authorization grant or a
  confidential deployment identity, OS keyring or 0600 token-file access,
  and redacted diagnostics. No token in argv, prompts, transcripts, or
  checked-in configuration.

- [ ] T9 — **Owner: future implementation ticket (generated boundary);
  predecessor: T4/T6 and an approved error-schema change.** Declare the
  proposed scope map and any new public error/result schema once in
  `api/operations.yaml`, regenerate committed HTTP/CLI/MCP projections
  through Hydra, and verify identical allow/deny decisions across the
  three surfaces. A missing generator capability becomes a compliant
  Linear handoff, never a handwritten parallel surface.

- [ ] T10 — **Owner: future implementation ticket (config/deployment);
  predecessor: T4/T5/T9.** Implement explicit static-bearer, OAuth, and
  bounded dual-accept modes; keep OAuth off by default; preserve
  `/health`; keep `/ingest` composition under COD-493; document and test
  configuration-only rollback without data migration. No deployment or
  credential installation is performed here.

- [ ] T11 — **Owner: future implementation ticket (acceptance);
  predecessor: T3-T10.** Execute every synthetic case `OA-01` through
  `OA-21` with deterministic fixtures, no production credentials, no live
  sends, no live browser probe, and no production network. Record each
  command or procedure, expected result, actual output, and exit status.
  Add at least valid-token, valid-scope, and authorized-SSE positive
  controls. Missing or skipped evidence is reported unverified and blocks
  rollout.

- [ ] T12 — **Owner: Shiv / separately authorized rollout;
  predecessor: T11 and a fresh explicit authorization.** If, and only
  then, perform the reviewed environment rollout. This task remains
  unchecked and unauthorized by this specification PR; no deployment,
  publication, consumer repin, credential action, or live integration is
  implied by completing any earlier task.
