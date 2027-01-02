# Claude Code hook bridge

The `iris-claude-hooks` bridge is a one-way integration: an existing Claude
Code session can report turn-ended and attention events into Iris, where they
are readable through the retained-history API. It never answers, approves,
denies or drives a Claude session.

This page documents the packaged T7 slice (COD-497). The hook contract is
`claude-hooks/v1`; the provider mapper lives in
`crates/iris-providers/src/claude_hooks/` and the bridge lives in
`contrib/claude-hooks/`.

## What is delivered

- `Stop` -> `turn_ended`: the turn finished (not a success claim).
- `Notification` attention types (`permission_prompt`, `idle_prompt`,
  `agent_needs_input`, `elicitation_dialog`, `elicitation_url_dialog`,
  `elicitation_response`) -> `attention_required`.
- `StopFailure`: known but deliberately disabled in v1. It is reported as
  `stop_failure_unverified` and never fabricates an execution error.
- All other events are reported as `unsupported_hook_event`.

The bridge assigns one occurrence identity and receipt timestamp per event
locally, persists the normalized batch durably, and submits it through the
declared generic `ingest_batch` operation (`POST /ingest`). A retry reuses the
same receipt key and exact batch bytes, so Iris replay deduplication applies.

## Boundaries

- No session control, permission decisions, hook output that blocks
  continuation, transcript reads, tool payloads, raw working directories, or
  credential literals in tracked settings.
- Reply/alert text is included only when the operator sets
  `IRIS_HOOK_CONTENT_OPT_IN=true`; otherwise the message body is empty and only
  event metadata is carried.
- The bridge does not implement, weaken, mint, revoke or migrate
  authentication. It authenticates to the server's existing per-source ingest
  gate with the operator-supplied credential.
- No release, deployment, public exposure or consumer repin is implied by
  installing the bridge.

## Requirements

- Iris server with a configured ingest source and an installation scope (see
  [Server configuration](#server-configuration)).
- Claude Code installed for the user that will run the hooks. The exact
  installed version is not claimed as verified by this package; see
  [Version probing](#version-probing).
- A Linux or macOS user session for the sender service (systemd user unit
  example provided; any supervisor that restarts the process is equivalent).

Build from the repository:

```bash
cargo build --release -p iris-claude-hooks
install -m 0755 target/release/iris-claude-hooks ~/.local/bin/iris-claude-hooks
```

## Bridge environment

`enqueue` reads identity and consent from the environment of the hook process.
Claude Code inherits the environment of the session that started it.

| Variable | Required | Meaning |
| --- | --- | --- |
| `IRIS_HOOK_STATE_DIR` | no | Durable bridge state root. Defaults to `$XDG_STATE_HOME/iris/claude-hooks`, then `$HOME/.local/state/iris/claude-hooks`. |
| `IRIS_HOOK_SOURCE` | yes | Configured ingest source namespace. Must match the server's `[ingest] sources` entry. |
| `IRIS_HOOK_INSTALLATION_ID` | yes | Stable installed-bridge identity. Must match an `[[ingest.scopes]]` entry with this source. |
| `IRIS_HOOK_ACTOR_ID` | no | Installation-global actor identity. When absent the message carries the canonical anonymous sender. |
| `IRIS_HOOK_CONTENT_OPT_IN` | no | `true` includes reply/alert text subject to the mapper's fixed redaction defaults. Default `false`. |
| `IRIS_HOOK_PROJECT_LABEL` | no | Explicit project label. Never derived from `cwd`. |
| `IRIS_HOOK_OWNER_ORIGINATED` | no | Explicit source-authoritative direction fact. Default `false` (inbound). |
| `IRIS_HOOK_OWNER_ORIGINATION_EVIDENCE` | with the above | Required provenance when `IRIS_HOOK_OWNER_ORIGINATED=true`. |

Put these in the user session environment (for example a sourced profile
fragment), not in repository-tracked instructions.

`send` reads:

| Variable | Required | Meaning |
| --- | --- | --- |
| `IRIS_INGEST_URL` | yes | Generic ingest endpoint, for example `https://iris.example.com/ingest` or `http://127.0.0.1:9876/ingest`. If the URL has no path, `/ingest` is appended. |
| `IRIS_INGEST_TOKEN_ENV` | no | Name of the environment variable that holds the bearer credential: a scoped token minted with `iris token mint` carrying `iris.ingest.write` and an exact source grant. Default `IRIS_INGEST_TOKEN`. The credential value itself is never read from a file or tracked setting by the bridge. |
| `IRIS_HOOK_STATE_DIR` | no | Same state root used by `enqueue`. |

HTTPS is required for remote endpoints. Plain HTTP is accepted only for a
loopback host (`localhost`, `127.0.0.0/8`, `::1`) as the explicitly documented
trusted local transport. Userinfo, query strings and fragments are refused.

The sender credential is a scoped token minted with `iris token mint` that
carries `iris.ingest.write` and an exact source grant for the declared source.
The bridge never uses the deployment-wide `IRIS_API_TOKEN`, and the server never
accepts that static token on `/ingest`.

## Version probing

No installed Claude Code version has been exercised by this package's
committed tests; the fixture contract records every case as `unverified`.
Probe the local installation for diagnostics:

```bash
iris-claude-hooks probe-version --json
```

The probe runs `<claude> --version` only (binary overridable with
`IRIS_CLAUDE_BIN` or `--claude-bin`) and records `observed`, `unparseable` or
`unavailable`, the parsed version token and the probe time under
`$IRIS_HOOK_STATE_DIR/probe.json`. It never starts a session, reads a
transcript, or proves the version's field set. `install` runs the same probe
unless `--no-probe` is passed.

## Install the hooks

Installation is explicit, idempotent and confined to an operator-named settings
file. The command does not edit repositories, global instructions or any path
you did not pass.

```bash
# Show the exact planned change without writing.
iris-claude-hooks install --settings ~/.claude/settings.json

# Write it.
iris-claude-hooks install --settings ~/.claude/settings.json --apply
```

The installer adds one bridge-owned matcher group to `hooks.Stop` and one to
`hooks.Notification`, each with a single command and a 10-second timeout. The
managed command ends in `--managed-by=iris-claude-hooks`, the ownership marker
used by uninstall. Existing hook arrays, custom hooks, `PreToolUse` entries and
all unrelated settings are preserved. A second install reports `no changes` and
does not rewrite the file. A new settings file is written with mode `0600`; an
existing file keeps its mode.

The exact groups added to the settings look like this (the binary path is
quoted by the installer when needed):

```json
{
  "hooks": {
    "Stop": [
      {
        "hooks": [
          {
            "type": "command",
            "command": "/home/user/.local/bin/iris-claude-hooks enqueue --managed-by=iris-claude-hooks",
            "timeout": 10
          }
        ]
      }
    ],
    "Notification": [
      {
        "hooks": [
          {
            "type": "command",
            "command": "/home/user/.local/bin/iris-claude-hooks enqueue --managed-by=iris-claude-hooks",
            "timeout": 10
          }
        ]
      }
    ]
  }
}
```

No token, endpoint or installation identity appears in the settings. Hook
callback handling is local: `enqueue` reads stdin, maps and persists, and exits
without network I/O so a slow Iris server cannot stall the Claude turn. Even a
local configuration or state failure exits `0` by default and writes only a
content-free diagnostic to stderr; `--strict` exists for acceptance tests and
must not be used in hook entries.

Uninstall removes only groups carrying the ownership marker:

```bash
iris-claude-hooks uninstall --settings ~/.claude/settings.json          # dry run
iris-claude-hooks uninstall --settings ~/.claude/settings.json --apply  # write
```

## Server configuration

Declare the source and its installation scope. A representative TOML fragment
(also under `contrib/claude-hooks/examples/iris-ingest.toml.example`):

```toml
[ingest]
sources = ["agent_hook"]

[[ingest.scopes]]
source = "agent_hook"
installation_id = "claude-code-workstation-1"
registration_id = "reg-claude-code-workstation-1"
```

The sender's `IRIS_INGEST_TOKEN` (or the variable named by
`IRIS_INGEST_TOKEN_ENV`) must hold a scoped token minted with
`iris token mint --scope iris.ingest.write --source agent_hook` (plus any read or
send scopes the same caller needs). Per-source ingest secrets are retired; a
config that still declares `[ingest.secrets]` fails at startup. Generate the
token once in your secret store; never commit it. `registration_id` is an
opaque operator-generated binding for the logical installation.

## Run the sender

The sender is a separate supervised process. It polls the local spool, submits
due entries through the configured endpoint and applies the COD-496 retry
policy. Run one pass with `--once` (useful in acceptance or manually):

```bash
IRIS_INGEST_URL=https://iris.example.com/ingest \
IRIS_INGEST_TOKEN=... \
iris-claude-hooks send --once
```

For a user service, copy `contrib/claude-hooks/examples/iris-claude-hooks.service`
to `~/.config/systemd/user/`, create
`~/.config/iris/claude-hooks.env` with mode `0600` containing the endpoint and
the secret variable, then:

```bash
systemctl --user daemon-reload
systemctl --user enable --now iris-claude-hooks
journalctl --user -u iris-claude-hooks -f
```

Example environment file (the token value is supplied by the operator's secret
manager; the bridge package ships no credential):

```sh
IRIS_HOOK_STATE_DIR=%h/.local/state/iris/claude-hooks
IRIS_INGEST_URL=https://iris.example.com/ingest
IRIS_INGEST_TOKEN_ENV=IRIS_INGEST_TOKEN
IRIS_INGEST_TOKEN=
```

`%h` is expanded by systemd in `EnvironmentFile=` only in recent systemd
versions; if your systemd does not expand it, use an absolute path. The process
receives the token in its environment only; the bridge never prints it, writes
it to a receipt record or includes it in an error.

## Queue location, states and bounds

State lives under `IRIS_HOOK_STATE_DIR`:

- `records/` — one immutable receipt record per occurrence (exact batch bytes).
- `spool/entries/` — delivery state for each fixed receipt identity.
- `spool/locks/`, `locks/` — per-record and capacity locks.
- `quarantine/`, `spool/quarantine/` — content-free diagnostics for malformed
  or truncated files.
- `probe.json` — last version probe result.

Settled bounds (COD-496): 1 MiB per normalized event, 10,000 live entries,
256 MiB on-disk footprint, acknowledged entries retained 7 days and pruned
automatically. Terminal entries are retained until an operator purges them.
Queue-full refusals write nothing new; a new event is reported on stderr (not
to Claude) and the hook still exits `0`.

Delivery is at-least-once with replay-key deduplication on the server: a retry
after a lost response reuses the same receipt key and exact bytes, so Iris
commits the batch once. In-flight entries left by a killed sender are
recoverable after restart.

## Status and diagnostics

```bash
iris-claude-hooks status              # human-readable
iris-claude-hooks status --json       # queue and limits
iris-claude-hooks status --json --entries --settings ~/.claude/settings.json
```

The report is content-free: counts, byte usage, state codes, terminal cause
codes, receipt-key hashes, the probe result and bridge-owned group counts. It
never contains payload text, message bodies or credentials.

Operational commands:

```bash
# Requeue one operator-actionable terminal entry after fixing its cause
# (auth_failed, invalid_request, retry_exhausted, record_missing, record_corrupt).
iris-claude-hooks requeue <receipt-key>

# Purge terminal entries and/or quarantine diagnostics (dry run by default).
iris-claude-hooks purge --terminal
iris-claude-hooks purge --terminal --quarantine --apply
```

`event_too_large` and `replay_conflict` terminal entries are not requeueable;
neither condition is repaired by resending the same event. Inspect
`status --json --entries` for `receipt_key`, `state`, `attempts`, `last_status`,
`last_failure` and `terminal_cause`.

Sender logs are one content-free line per non-empty delivery pass and are safe
for journald.

## Rollback

1. `iris-claude-hooks uninstall --settings <path> --apply` removes only the
   bridge-owned hook groups.
2. `systemctl --user disable --now iris-claude-hooks` (or stop your
   supervisor).
3. Optionally remove `IRIS_HOOK_STATE_DIR`. This deletes undelivered events
   and local diagnostics; Iris-side messages already committed are unaffected
   and remain readable through retained history.
4. Remove the bridge env file and revoke/rotate the ingest-source secret in
   the server secret store if the installation is retired.

No server configuration, generated contract or authentication change is made
by rollback.

## Verification evidence

The committed acceptance script is
`contrib/claude-hooks/acceptance/run.sh`. It exercises the installed `enqueue`
executable with synthetic Stop, Notification, StopFailure, malformed and
oversized stdin, runs the real sender against a local Iris HTTP server with a
synthetic ingest scope, and verifies thread discovery plus exact message
retrieval through `GET /v2/threads` and `GET /v2/messages/{thread_id}`,
including stop/restart replay without duplicate messages. It also exercises
double install, uninstall, custom-settings preservation, unsupported events,
permission-safe files and secret-safe diagnostics.

A live isolated Claude Code session requires an approved installed version and
authentication. When that infrastructure is absent the script reports the live
step as skipped/blocked; it is never claimed as run. The fixture contract
remains `unverified` for every installed version.
