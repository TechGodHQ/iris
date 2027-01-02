# Herdr provider

Herdr is a workstation runtime for terminal workspaces, tabs, panes and coding
agents. Iris receives a deliberately narrow projection of the approved Herdr
**0.8.0 / protocol 19** surface through [`iris-herdr-bridge`](herdr-bridge.md),
a separate hosted daemon. This page describes what that projection contains and
how to triage it; installation, spool internals and the systemd unit stay in the
[bridge runbook](herdr-bridge.md).

The bridge is not an Iris-internal provider adapter. Iris adds no Herdr-specific
route and no generated CLI, HTTP, MCP or TypeScript surface changes; the daemon
posts ordinary source-agnostic `IngestBatch` requests to Iris's existing
authenticated `POST /ingest`.

## What reaches Iris

A Herdr workspace is the only object that becomes an Iris thread. Tabs and
panes do not get their own threads; they are metadata and event sources on
their workspace's thread.

- **Thread.** One Iris thread per Herdr workspace, scoped to the operator-declared
  `(source = "herdr", installation_id)` pair. Thread/session identity is derived
  from `workspace_id`; the thread title is the workspace `label`. Thread metadata
  is a fixed allowlist: `workspace_id`, `label`, `active_tab_id`, `agent_status`,
  `number`, `pane_count`, `tab_count`, `focused`, and a `panes` array. Each pane
  entry carries only `pane_id`, `workspace_id`, `tab_id`, `agent`,
  `display_agent`, `agent_status`, `focused` and `state_labels`.
- **Messages.** Only `pane.agent_status_changed` becomes a message. It appends one
  `System` message to the pane's workspace thread with the body
  `<agent>: <status>` plus the sorted `state_labels` as ` (key=value, ...)` when
  present. The sender is a synthetic Iris contact named from
  `<host>:<agent>`, with `host` and `agent` metadata. The message metadata is
  limited to `event`, `pane_id`, `agent_status` and `state_labels`. A status
  event is dropped as a whole, with no orphan message, when the fresh workspace
  snapshot is unavailable.
- **Heartbeat.** After an hour without a Herdr event, the bridge enqueues a
  synthetic `bridge_heartbeat` as an ordinary authenticated ingest batch. It is
  not a Herdr event: it creates/upserts the `Herdr bridge health` thread, a
  `Herdr bridge` contact and one `System` message, `Herdr bridge heartbeat`.
- **Mutation-only events.** Workspace, tab and pane lifecycle events upsert or
  archive the owning workspace thread as described in the table below. They do
  not create messages.

### What is never forwarded

The bridge reduces every source frame to an explicit field allowlist before it
durably spools it and before it enters Iris metadata. The following are never
forwarded:

- terminal contents, pane output, scrollback or scroll state;
- pane and tab titles (only a workspace's own `label` becomes the thread title;
  see below);
- pane working directories, worktree paths, repository roots and other
  filesystem paths;
- Herdr token maps and bearer material;
- raw source event frames, unknown payload fields, and Herdr request/response
  bodies.

The one human-readable source string that is forwarded is a workspace's own
`label`; it becomes the thread title. Every other forwarded workspace or pane
field is an identifier, flag, count or status label from the fixed allowlists
above. Bridge and Iris logs contain aggregate counts, status classes and the
configured body limit only — never request/response bodies, bearer tokens,
workspace names, terminal contents or event IDs.

### Duplicates and bounded loss

Protocol 19 has no upstream event ID, global sequence or resume cursor, so the
bridge mints a UUID per captured event. Herdr may replay retained history after
a reconnect and may emit identical legitimate events, so the bridge deliberately
does not deduplicate by payload and does not claim exactly-once upstream
recovery. Delivery retries reuse the exact persisted `IngestBatch` body and
replay key, which makes an uncertain HTTP retry idempotent at Iris. Herdr keeps
at most 512 events; if the bridge is disconnected long enough for older events
to rotate out, that upstream loss is unrecoverable. The local spool is bounded to
10,000 queued events and drops oldest-first with an aggregate loss log on
overflow. The full contract lives in
[Delivery and recovery contract](herdr-bridge.md#delivery-and-recovery-contract).

## Push, not pull

The bridge runs on the Herdr host (`endver`) because the tailnet cannot initiate
connections to `endver`. There is no inbound Herdr route or poller in Iris: the
daemon reads Herdr's local newline-delimited JSON Unix socket, maps each event
with the pure Iris Herdr mapper, and pushes the normalized batch outbound to
Iris's existing authenticated `POST /ingest`.

The request body is the same source-agnostic `IngestBatch` used by other ingest
clients; no provider-specific route, generated surface or provider trait
implementation is involved. The bridge verifies Herdr `0.8.0` / protocol `19` on
every connection. Iris addresses durable ingest state by the operator-declared
`(source, installation_id)` pair and never infers an installation identity, so
the bridge's `IRIS_INGEST_INSTALLATION_ID` must match the server's declared
`[[ingest.scopes]]` entry with `source = "herdr"`.

## Event-to-model mapping

The table covers every protocol-19 event kind the bridge recognizes: the 24
subscription entries built by `protocol.rs` plus the per-pane
`pane.agent_status_changed` subscription, and the three names the mapper lists as
explicitly out of scope even though v1 does not subscribe to them. Wire names use
dots; `protocol.rs` normalizes them to underscores before mapping and the table
keeps the protocol spelling. Mapping is implemented in
`crates/iris-herdr-bridge/src/protocol.rs` and
`crates/iris-providers/src/herdr/mod.rs`; the checked-in fixtures under
`crates/iris-herdr-bridge/tests/fixtures/` cover the subscription acknowledgement,
workspace list, workspace rename, pane creation and pane agent status.

After a thread-affecting event, every thread upsert is replaced with the current
authoritative workspace snapshot before delivery, so a partial event payload
cannot erase workspace/tab/pane metadata. If no active snapshot exists, the
stale thread upsert is suppressed rather than written.

| Protocol-19 event | Iris effect |
| --- | --- |
| `workspace.created` | Upsert the workspace thread from the fresh workspace snapshot. |
| `workspace.updated` | Upsert the workspace thread from the fresh workspace snapshot. |
| `workspace.metadata_updated` | Upsert the workspace thread from the fresh workspace snapshot. |
| `workspace.renamed` | Upsert the workspace thread; the new `label` becomes its title and the fresh snapshot supplies the rest of the metadata. |
| `workspace.moved` | Upsert a thread for each affected workspace from the fresh snapshots. Ordering itself is not stored as Iris state. |
| `workspace.reordered` | Upsert a thread for each affected workspace from the fresh snapshots. Ordering itself is not stored as Iris state. |
| `workspace.closed` | Archive the workspace thread. A stale retained close whose workspace still exists in the fresh snapshot restores the thread instead. |
| `workspace.focused` | Upsert every attached snapshot workspace plus the named workspace, repairing the `focused` flags that a cross-workspace switch changes without its own event. |
| `worktree.created` | No Iris mutation. Explicitly dropped as out of scope for v1. |
| `worktree.opened` | No Iris mutation. Explicitly dropped as out of scope for v1. |
| `worktree.removed` | No Iris mutation. Explicitly dropped as out of scope for v1. |
| `tab.created` | Upsert the owning workspace thread from the fresh snapshot. |
| `tab.closed` | Upsert the owning workspace thread from the fresh snapshot. |
| `tab.focused` | Upsert every attached snapshot workspace plus the named workspace, repairing the `focused` flags that a cross-workspace switch changes without its own event. |
| `tab.renamed` | Upsert the owning workspace thread from the fresh snapshot. |
| `tab.moved` | Upsert the owning workspace thread from the fresh snapshot. |
| `pane.created` | Upsert the owning workspace thread from the fresh snapshot. |
| `pane.closed` | No direct Iris mutation; the bridge refreshes the pane set and resubscribes so a later snapshot reflects the removal. |
| `pane.updated` | Upsert the owning workspace thread from the fresh snapshot. |
| `pane.focused` | Upsert every attached snapshot workspace plus the named workspace, repairing the `focused` flags that a cross-workspace switch changes without its own event. |
| `pane.moved` | Upsert the destination and previous workspace threads from fresh snapshots; archive the named closed workspace when one is present. |
| `pane.exited` | Upsert the owning workspace thread from the fresh snapshot. |
| `pane.agent_detected` | Upsert the owning workspace thread from the fresh snapshot. |
| `pane.agent_status_changed` | Upsert the `<host>:<agent>` contact and the workspace thread, then append one `System` message with `<agent>: <status>` and its state labels. Dropped entirely without a fresh workspace snapshot. |
| `layout.updated` | No Iris mutation. Explicitly dropped as out of scope for v1. |
| `pane.output_changed` | No Iris mutation. Not subscribed in v1; dropped as out of scope if received. |
| `pane.output_matched` | No Iris mutation. Not subscribed in v1; dropped as out of scope if received. |
| `pane.scroll_changed` | No Iris mutation. Not subscribed in v1; dropped as out of scope if received. |
| unknown or malformed event | No Iris mutation; counted in the batch audit's `dropped_count`. |

The synthetic `bridge_heartbeat` is not a Herdr event and has no row above; it
produces the health thread, contact and message described under
[What reaches Iris](#what-reaches-iris).

## Credential separation

The ingest bearer credential is a scoped token minted with
`iris token mint --scope iris.ingest.write --source herdr`, provisioned locally
in `~/.config/herdr-iris-bridge/env` as `IRIS_INGEST_TOKEN` (a non-empty
single-line token). It is not stored in the repository, the systemd unit or the
spool, and it is never logged. **Never reuse Telegram, OpenAI or Instagram
credentials for the bridge.** The deployment-wide `IRIS_API_TOKEN`, when set,
keeps protecting the other routes and never opens `/ingest`; per-source ingest
secrets are retired.

`IRIS_INGEST_INSTALLATION_ID` is a non-secret identifier, not a credential. It
must match the installation identifier declared in the Iris server's
`[[ingest.scopes]]` table for `source = "herdr"`; an undeclared or mismatched
pair is rejected by Iris.

## Troubleshooting

Each entry links to the matching section of the
[bridge runbook](herdr-bridge.md).

- **The spool filled and events were lost.** When Iris is unreachable long
  enough to exceed the 10,000-event spool bound, the bridge drops the oldest
  queued event or batch and logs only the aggregate loss count. Search
  `journalctl --user -u herdr-iris-bridge` for loss lines, restore Iris
  connectivity, and treat the logged count as unrecoverable local loss. See
  [Delivery and recovery contract](herdr-bridge.md#delivery-and-recovery-contract).
- **Delivery keeps retrying with capped backoff.** After a transport error or
  non-2xx response the delivery loop retains the exact durable batch and retries
  it with exponential backoff from 1s up to 60s. Logs carry only the HTTP status
  class and event count; the same bytes and replay key are resubmitted until Iris
  accepts them. See
  [Delivery and recovery contract](herdr-bridge.md#delivery-and-recovery-contract).
- **Iris returns 401/403.** Either `IRIS_INGEST_TOKEN` is missing, empty,
  multi-line or not the token Iris expects, or the
  `(source = "herdr", installation_id)` pair is not declared in the server's
  `[[ingest.scopes]]` table (or the bridge's installation id does not match it).
  Correct the local env file or the server-side scope declaration; the retained
  batch is retried unchanged once authentication succeeds. See
  [User-unit installation](herdr-bridge.md#user-unit-installation-manual-local-acceptance-only)
  and
  [Delivery and recovery contract](herdr-bridge.md#delivery-and-recovery-contract).
- **One event is stuck at the head with an oversized-record warning.** Iris
  `/ingest` accepts bodies up to 1 MiB. A single normalized event that exceeds
  that bound is retained as the oldest spool record, blocks sealing later events,
  and emits one content-free warning per process; prolonged blockage can end in
  normal spool-bound eviction. Reduce the source event or change the Iris request
  limit only through a separately reviewed change. See
  [Delivery and recovery contract](herdr-bridge.md#delivery-and-recovery-contract).
- **Batches were quarantined after an upgrade.** Sealed batches from before the
  installation-scoped ingest contract, sealed for a different installation
  scope, or carrying an unsupported schema are moved with their index to
  `<state>/quarantined/`, excluded from pending counts and never submitted. The
  log records aggregate batch/event counts and the quarantine path. Inspect the
  quarantined bodies, then delete the directory once the recorded loss is
  accepted. Changing `IRIS_INGEST_INSTALLATION_ID` on an existing state
  directory quarantines the prior scope's sealed batches the same way. See
  [Delivery and recovery contract](herdr-bridge.md#delivery-and-recovery-contract)
  and
  [User-unit installation](herdr-bridge.md#user-unit-installation-manual-local-acceptance-only).

## See also

- [Herdr → Iris bridge](herdr-bridge.md) — protocol verification, spool, retry,
  quarantine and manual systemd installation contract.
- [README bridge paragraph](../../README.md) — the short orientation in the
  repository landing page.
