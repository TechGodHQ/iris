# Iris

> One API for your Telegram, SMS and email. Read and send from a CLI, an HTTP API or MCP. Self-hosted. MIT.

## Why

Every messaging service has its own API, its own data model and its own login. Iris puts them behind one interface, so you or your agents can read and send messages without learning each one.

## Sources

- **Telegram:** through a bot, so Iris sees the chats your bot is in.
- **Email:** over IMAP and SMTP, with as many mailboxes as you want.
- **SMS:** through Termux:API on an Android phone over SSH, reading and sending.
- **Herdr:** workspace and agent-status events from a local Herdr 0.8.0 daemon, bridged over Iris's authenticated ingest; see [the Herdr provider guide](docs/providers/herdr.md).

To add another source, you implement one Rust trait.

## Features

- **One shape:** every message comes back as the same `Message`, `Thread` and `Contact`, whatever the source.
- **One query:** list threads from every source at once, or filter them by sender, recipient or subject.
- **Built for agents:** MCP tools, structured JSON, and each source reports what it can do.
- **One definition:** the CLI, HTTP API, MCP tools and TypeScript client are generated from the same file.
- **Audit log:** sends are recorded in a hash-chained log, so you can tell if an entry was changed.
- **Self-hosted:** run it from the Docker image or build it with Cargo.

Herdr workstation events can be bridged to Iris's existing authenticated
`POST /ingest` contract by the separate `iris-herdr-bridge` daemon. See
[`docs/providers/herdr-bridge.md`](docs/providers/herdr-bridge.md) for its
protocol-19, bounded-spool, retry, and manual systemd installation contract.

## Quick Start

```bash
# Build the workspace
cargo build

# List threads
cargo run -p iris-cli --bin iris -- list-threads

# List messages in a thread
cargo run -p iris-cli --bin iris -- list-messages <thread-id>

# List contacts
cargo run -p iris-cli --bin iris -- list-contacts

# Serve the HTTP API (binds 127.0.0.1:9876 by default)
cargo run -p iris-cli --bin iris -- serve
```

### MCP server

`iris-mcp` exposes the same generated operations as MCP tools over stdio:

```bash
cargo run -p iris-mcp
```

It reads the same configuration and storage variables as the CLI
(`IRIS_CONFIG`, `IRIS_ENABLED_PROVIDERS`, `IRIS_ATTACHMENT_DIR`,
`IRIS_AUDIT_DIR`, `IRIS_INGEST_DIR`). The stdio host is local-process mode
only: `IRIS_MCP_MODE=local` (the default) runs Iris in-process, while a
`remote-http` request reports `unavailable` and exits non-zero instead of
falling back. See [docs/cli-mcp-modes.md](docs/cli-mcp-modes.md).

`iris serve` also serves the same generated tools over MCP Streamable HTTP at
`POST /mcp` on the REST listener. The mount sits behind the same
`IRIS_API_TOKEN` bearer check as the rest of the HTTP API and rejects requests
that present an `Origin` header. Clients send `MCP-Protocol-Version: 2026-07-28`,
`Mcp-Method`, and (for `tools/call`) `Mcp-Name`:

```bash
curl -X POST http://127.0.0.1:9876/mcp \
  -H 'Authorization: Bearer <token>' \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -H 'MCP-Protocol-Version: 2026-07-28' \
  -H 'Mcp-Method: tools/list' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}}}'
```

## TypeScript client

Iris also ships a generated, zero-runtime-dependency TypeScript fetch client
from the same `api/operations.yaml` contract. Release tags publish the package
with the matching Iris version:

```bash
npm install @techgod/iris-client
```

```ts
import { IrisClient } from "@techgod/iris-client";

const client = new IrisClient({
  baseUrl: process.env.IRIS_URL ?? "http://127.0.0.1:9876",
  token: process.env.IRIS_API_TOKEN,
});

const threads = await client.listThreads({ limit: 10 });
```

The generated client uses the platform `fetch` API, preserves explicit
path/query/body parameter locations, and throws `ApiError` for non-2xx
responses. The SSE operation is intentionally not included in this unary
client; streaming TypeScript support needs a separate contract.

## Self-hosting with Docker

Published images are available from GitHub Container Registry after a release tag:
`ghcr.io/techgodhq/iris:<version>` (or `:latest`). Set `IRIS_API_TOKEN` to a
high-entropy secret in every internet-reachable deployment; every HTTP endpoint
except `GET /health` then requires `Authorization: Bearer <token>`. Iris compares
tokens without early exit and does not encode assumptions about any particular
network product. Without a token, `iris serve` emits a conspicuous warning and
refuses public or wildcard bind addresses; it allows only numeric loopback,
private, carrier-grade-NAT, or IPv6 unique-local addresses.

Browser clients served from a different origin need an explicit allowlist. Set
`IRIS_CORS_ALLOWED_ORIGINS` to a comma-separated list of exact origins, for
example `https://app.example.com,https://admin.example.com`. When it is unset,
Iris emits no CORS headers and behaves exactly as before. When set, only those
origins are echoed (no wildcard, no credentials mode), methods are limited to
`GET`, `POST` and `OPTIONS`, and `OPTIONS` preflight is answered without a
bearer token so browser clients can call the API and its `GET /v1/events`
stream cross-origin.

```bash
curl -H "Authorization: Bearer ${IRIS_API_TOKEN}" http://127.0.0.1:9876/providers
```

```bash
docker run --rm \
  --name iris \
  --publish 127.0.0.1:9876:9876 \
  --volume iris-data:/data \
  --env IRIS_ENABLED_PROVIDERS=telegram \
  --env IRIS_TELEGRAM_BOT_TOKEN="${IRIS_TELEGRAM_BOT_TOKEN}" \
  ghcr.io/techgodhq/iris:latest
```

The image reads native environment configuration directly; it does not create
a TOML file at startup. Set `IRIS_ENABLED_PROVIDERS` to a comma-separated list
such as `telegram,email`, supplying canonical `IRIS_<PROVIDER>_<FIELD>`
variables. To keep the full-fidelity TOML path, mount a file and set
`IRIS_CONFIG` to its path; native environment values override that file.

For a reference Iris + Rite deployment, use
[`deploy/docker-compose.yml`](deploy/docker-compose.yml). Set
`IRIS_TELEGRAM_BOT_TOKEN` and `RITE_GITHUB_WEBHOOK_SECRET` in its environment before
running `docker compose -f deploy/docker-compose.yml up -d`.

## Configuration

Iris reads provider configuration from TOML, native environment variables, or
both. Set `IRIS_CONFIG` to an explicit file, place `iris.toml` in the working
directory, or use `~/.config/iris/config.toml`. The HTTP server also accepts
`--config <path>`. Environment values override TOML, which overrides defaults.

For file-free configuration, set `IRIS_ENABLED_PROVIDERS` and matching
`IRIS_<PROVIDER>_<FIELD>` variables (see the table below). Enabled providers
validate required credentials at startup. For upgrade compatibility, Telegram
also accepts the legacy `TELEGRAM_BOT_TOKEN` only when `IRIS_TELEGRAM_BOT_TOKEN`
is absent; migrate to the Iris-prefixed name because the canonical variable
always takes precedence and the legacy fallback is deprecated.

### Environment variables

| Variable | Purpose | Default |
|----------|---------|---------|
| `IRIS_CONFIG` | Path to the TOML config file | `./iris.toml`, then `~/.config/iris/config.toml` |
| `IRIS_ENABLED_PROVIDERS` | Comma-separated provider IDs for file-free configuration | unset |
| `IRIS_API_TOKEN` | Bearer token for the HTTP API; when unset, authentication is disabled and `serve` refuses public bind addresses. Also the legacy static key source for remote CLI mode | unset |
| `IRIS_AUTH_MODE` | HTTP authorization mode: `static_bearer` (deployment-wide bearer), `static_bearer_plus_scoped`, or `scoped_tokens` | `static_bearer` |
| `IRIS_TOKEN_AUTHORITY_PATH` | Durable scoped-token authority file; required by the scoped modes and by `iris token` | unset |
| `IRIS_TOKEN_AUTHORITY_GENERATION_FLOOR` | Minimum accepted authority generation; a restored older file is refused | `0` |
| `IRIS_CLI_MODE` | CLI invocation mode: `local` (in-process, no key) or `remote` (explicit server and key); `--mode` overrides it | `local` |
| `IRIS_API_KEY` | Scoped key presented by remote CLI mode and `iris watch`; never accepted as an argument | unset |
| `IRIS_API_KEY_FILE` | File whose contents are the remote-mode key; used when `IRIS_API_KEY` is unset | unset |
| `IRIS_MCP_MODE` | Stdio MCP host mode: `local`; `remote-http` reports unavailable instead of falling back | `local` |
| `IRIS_ATTACHMENT_DIR` | Attachment storage root | platform data directory + `iris/attachments` |
| `IRIS_AUDIT_DIR` | Tamper-evident audit log directory | platform data directory + `iris/audit` |
| `IRIS_INGEST_DIR` | Ingest spool directory used by `iris ingest-batch` and `iris-mcp` when ingest sources are configured | platform data directory + `iris/ingest` |
| `IRIS_SERVER_URL` | Server base URL used by remote CLI mode and `iris watch`; required (no default) in remote mode | unset |
| `IRIS_MOCK_MODE` | Mock provider mode label; the built-in mock returns canned data regardless, and the example below sets `development` | unset |
| `IRIS_TELEGRAM_BOT_TOKEN` | Telegram Bot API token | unset |
| `IRIS_EMAIL_IMAP_HOST` | IMAP host | unset |
| `IRIS_EMAIL_IMAP_PORT` | IMAP port | `993` |
| `IRIS_EMAIL_SMTP_HOST` | SMTP host | unset |
| `IRIS_EMAIL_SMTP_PORT` | SMTP port | `587` |
| `IRIS_EMAIL_USERNAME` | Email username | unset |
| `IRIS_EMAIL_PASSWORD` | Email password | unset |
| `IRIS_EMAIL_MAILBOX` | IMAP mailbox | `INBOX` |
| `IRIS_EMAIL_FROM` | From address for sent mail | `IRIS_EMAIL_USERNAME` |
| `IRIS_EMAIL_PAGE_SIZE` | Messages per IMAP page | `50` |
| `IRIS_EMAIL_MAX_MESSAGES` | Maximum messages per fetch | `500` |
| `IRIS_SMS_SSH_HOST` | SSH host for the SMS bridge | required for SMS |
| `IRIS_SMS_SSH_COMMAND` | SSH command for the SMS bridge | `ssh` |
| `IRIS_SMS_SELF_NUMBER` | Owner number identifying your own SMS messages | unset |
| `IRIS_INSTAGRAM_ACCESS_TOKEN` | Instagram Graph API long-lived access token | required for Instagram |
| `IRIS_INSTAGRAM_IG_USER_ID` | Instagram professional account id; when unset the token's account is resolved once via `GET /me` | `me` (auto-resolved) |
| `IRIS_INSTAGRAM_BASE_URL` | Graph API base URL (version pin or test proxy) | `https://graph.facebook.com/v23.0` |

Scoped service tokens are managed from the host with `iris token mint|list|revoke|set-grants`
against the durable authority file; see [docs/scoped-tokens.md](docs/scoped-tokens.md).

```toml
[providers.mock]
enabled = true

[providers.mock.credentials]
# Inline values are accepted for local-only development.
mode = "development"

# Secrets can come from environment variables so credentials stay out of files.
token = { env = "IRIS_MOCK_TOKEN" }

[providers.telegram]
enabled = true

[providers.telegram.credentials]
# Telegram Bot API token. `token` is also accepted as an alias.
# Prefer the canonical Iris-prefixed variable. Legacy `TELEGRAM_BOT_TOKEN`
# remains a deprecated fallback only when this variable is absent.
bot_token = { env = "IRIS_TELEGRAM_BOT_TOKEN" }

[providers.instagram]
enabled = true

[providers.instagram.credentials]
# Single long-lived Instagram Graph API token; no OAuth flow is used.
access_token = { env = "IRIS_INSTAGRAM_ACCESS_TOKEN" }
# Optional Instagram professional account id; when unset, the token's account
# id is resolved once via GET /me.
ig_user_id = { env = "IRIS_INSTAGRAM_IG_USER_ID" }
```

The Telegram provider uses the Bot API. It can list and normalize messages that
are visible to the bot through `getUpdates`, group/private chats as Iris threads,
Telegram users as Iris contacts, and outbound text messages through `sendMessage`.
Use the Telegram chat id (`thread.source_id`) when sending a message.

The Instagram provider is token-configured and uses the Meta Graph API: one
long-lived access token, no OAuth flow, and the token is sent in the
`Authorization` request header, never in a URL or query string. It lists
conversations as Iris threads,
conversation messages as normalized Iris messages, and conversation participants
as Iris contacts, and it sends outbound text direct messages. Use the Instagram
conversation id (`thread.source_id`) when sending a message. When `ig_user_id` is
unset, the authenticated account id is resolved once through `GET /me` and used
for outbound classification, contact filtering and sends, so a single long-lived
token is sufficient. Media attachments are surfaced with their Graph URLs without
downloading or persisting bytes, story replies are represented as text messages
carrying the original `reply_to` payload in `metadata`, and attachment kinds
without a core equivalent normalize to `unknown` with the raw Graph attachment
types retained in message `metadata` (`attachment_types`). Graph rate-limit
responses surface as ordinary provider errors; there is no retry loop, background
send queue, or unbounded backfill. Only mocked-HTTP tests are included in this
slice: live Meta DM send/receive validation was not performed and remains
follow-up work once the Meta app and token exist.

Provider declarations are keyed by provider id. Disabled providers are skipped:

```toml
[providers.mock]
enabled = false
```

When no config file exists, Iris registers the built-in `mock` provider so local
development keeps working. When a config file is present, only enabled providers
listed there are registered. Unknown provider ids fail startup until the matching
provider implementation is included in the build.

### Multiple instances of one provider type

A provider type may have a default instance plus named instances. The configured
instance ID is `type.instance` (for example `email.ops-codefold`); it is distinct
from the static provider type (`email`). Iris never infers a type from an
arbitrary instance string.

```toml
# The default instance remains compatible with existing deployments.
[providers.email.credentials]
imap_host = "imap.fastmail.com"
username = { env = "IRIS_EMAIL_USERNAME" }
password = { env = "IRIS_EMAIL_PASSWORD" }

# Named entries are independently configurable.
[providers.email.instances.ops-codefold.credentials]
imap_host = "imap.purelymail.com"
username = { env = "IRIS_EMAIL__OPS_CODEFOLD__USERNAME" }
password = { env = "IRIS_EMAIL__OPS_CODEFOLD__PASSWORD" }
```

For file-free configuration, select exact configured IDs with
`IRIS_ENABLED_PROVIDERS=email,email.ops-codefold`. Named values use
`IRIS_<TYPE>__<INSTANCE>__<FIELD>`: uppercase type/field, with hyphens in an
instance converted to underscores. Thus `email.ops-codefold` uses
`IRIS_EMAIL__OPS_CODEFOLD__USERNAME`. The legacy default variables such as
`IRIS_EMAIL_USERNAME` retain their existing meaning.

Agents can discover the configured IDs without source access: `GET /providers`
(or `iris providers`) returns every instance with its static `provider_type`.
For example, the HTTP response contains
`{"id":"email.ops-codefold","provider_type":"email",...}`. `list_threads`
and `list_contacts` return `provider_instance` for each item. To send where
source thread IDs collide, supply the discovered ID in the generated
`send_message` request's `provider` body field:

```json
{"body":"Reply from the ops mailbox", "provider":"email.ops-codefold"}
```

An explicit instance is authoritative.

### Starting a new email thread

For the email provider, a mailbox address can be used as the `thread_id` of
`send_message` to start a new email instead of replying in an existing thread.
Percent-encode the address in the HTTP path (`%40` for `@`): for example
`POST /messages/alerts%40example.com`. Supply the optional `subject` body
field to set the new email's subject; without it, the subject is `Iris
message`. When `thread_id` names an existing email thread, Iris replies as
before (`Re: ...`) and ignores `subject`. Other providers ignore `subject`
because they have no subject concept.

Supply the optional `html` body field to send an HTML alternative alongside
the plain-text `body`. The email provider then sends `multipart/alternative`
with the plain-text part first and the HTML part second; when attachments are
present, that alternative is nested as the first part of the outer
`multipart/mixed`. Omit `html` or send an empty value to keep the text-only
shape. Providers without an HTML body concept ignore `html`, and it is not
persisted in the returned message or the send audit.

For the history and send-receipt boundary that applies to the current provider
implementations, see [Message history and send receipts](#message-history-and-send-receipts).

### Message history and send receipts

Message history completeness is provider-specific. Iris does not promise one
durable, complete conversation archive across providers; a successful send
response and a later list result are separate pieces of evidence. The concrete
behavior below describes the current Telegram provider implementation and the
shared outbound-capture boundary.

For the current Telegram implementation, `list_messages` reads the bounded
process-memory update history retained by its single realtime `getUpdates`
owner. The buffer holds 512 retained events; older history rotates out. A
successful `send_message` returns the provider's normalized outbound
message and records a content-free send audit event, but the returned outbound
message is not inserted into that provider update history. A later
`list_messages` call can therefore omit a message that was successfully sent.
This is behavior of Iris's Telegram provider implementation, not a guarantee
about Telegram clients generally or other Iris providers.

Separately from the provider read history, the shared send/capture boundary
can commit an accepted outbound result to Iris-managed durable storage. Capture
is enabled per configured instance by an operator-declared ingest scope
(`source` = the provider type, `installation_id` = the configured instance id).
When that scope exists, every positively accepted occurrence is written through
the existing durable retained-record writer, and `list_messages_v2` /
`list_threads_v2` return it from durable storage without calling a messaging
provider. An instance without a declared scope keeps the legacy behavior: the
accepted `Message` is returned and no durable record is claimed. Captured
records are readable history only; they are not made sendable merely because
they were captured.

The successful `send_message` value remains the normalized first accepted
`Message`. Post-acceptance failures return the shared structured
`OutboundSendFailure` object on HTTP (error body), CLI (structured error
output) and MCP (tool-error content), with `automatic_retry=false` in every
case:

- `outbound_capture_failed` — the provider accepted the occurrence but the
  durable write failed; `accepted` identifies the external result, and no
  retained visibility is claimed.
- `outbound_audit_failed` — the record committed but the provider audit append
  failed; `accepted` and `commit_generation` identify the durable record that
  remains readable.
- `outbound_partial_failure` — an accepted prefix was retained and a later
  request failed; `accepted_prefixes` lists what is durable, `later_failure`
  describes the later failure.
- `outbound_ambiguous` — the external outcome is unknown; `reconciliation`
  carries the source-supported key only when the source supplied one.
- `outbound_identity_conflict` / `outbound_replay_conflict` — a typed conflict
  rejected the capture; no message, thread timestamp, audit or publication
  record was mutated by the rejected attempt.

None of these outcomes authorizes an automatic resend. A caller may perform a
separately designed source-authoritative reconciliation when the source
supports one; it is not a retained-read side effect, and Iris adds no retry
endpoint or new credential path here. A pre-acceptance provider rejection
keeps the original provider error and does not fabricate an outbound record.
Do not use list presence or absence as a retry or deduplication gate.

The provider's send audit is a system-level trace available through Iris's
`audit_query` surface. It includes only non-body metadata such as the
operation, source/thread identifier, provider message identifier, subject, and
attachment shape/counts. The audit is written only after Iris receives and
normalizes a provider response. If a success record exists—even if the caller
missed the response—it corroborates that Iris processed that response, not an
atomic provider state during a network timeout. A timeout or 5xx normally
produces no audit entry, and its absence cannot establish whether the provider
accepted a request before the response was lost. An audit query cannot resolve
that outcome in real time. The audit is not automatically a message-body
archive or a replacement for the returned `Message`.

The Telegram provider read history is process memory with a bounded 512-event
buffer; it is not durable outbound storage. Process termination or
provider/realtime hub recreation loses that buffer; restarting a poller within
the same hub does not make it durable. Durable outbound visibility exists only
through the declared-scope capture path above and the `v2` retained reader; it
does not add provider echo/replay, an exactly-once send guarantee, or a claim of
complete source history.

### Streaming with `iris watch`

`iris watch` is a **remote** operation: it consumes the existing SSE operation
from an explicitly configured server with a key. Set `IRIS_SERVER_URL` and a
key (`IRIS_API_KEY`, `IRIS_API_KEY_FILE`, or the legacy static
`IRIS_API_TOKEN`) and pass `--mode remote`; local mode rejects `watch` instead
of quietly calling a server. The server requires `iris.events.read` for the
stream (and source grants for any `--provider` filter). Its `--provider` and
`--thread-id` filters are exact matches, `--cursor` resumes from an opaque
server-issued replay cursor, and `--include-cursor` selects a
checkpoint-friendly output envelope:

```bash
export IRIS_SERVER_URL=http://127.0.0.1:9876
export IRIS_API_KEY_FILE="$HOME/.config/iris/events-key"

# Backwards-compatible message-only JSONL (the default)
iris --mode remote watch --provider telegram

# Save the cursor-bearing JSONL envelopes for caller-owned checkpoint storage
iris --mode remote watch --provider telegram --include-cursor

# Resume after the last cursor your consumer durably saved
iris --mode remote watch --provider telegram --cursor '<saved-cursor>' --include-cursor
```

Without `--include-cursor`, each stdout line is the unchanged normalized
message object. With it, each line is
`{"cursor":"<server-cursor>","message":<unchanged-message>}`. The CLI does
not persist checkpoints, invent a cursor, or retry a failed reconnect; the
consumer owns storage and must choose whether to resume, discard an expired
cursor, or perform another explicit recovery flow.

Replay is process-local and retained in a bounded 512-entry server buffer. A
malformed cursor returns HTTP 400 (`invalid_replay_cursor`); a cursor from a
restart or one that has aged out returns HTTP 409 (`replay_cursor_expired`).
Expiry is explicit: Iris does not silently downgrade a failed resume to a
future-only stream. Retention is not durable history and does not promise
exactly-once delivery across expiry, restart, or a consumer losing its saved
checkpoint. No event accepted while nobody is subscribed is promised as a
replayable event.

When the server has a configured ingest store, an unfiltered aggregate
subscription also carries committed-ingest records written by any process that
shares the durable store (HTTP, CLI or MCP). Such a subscription first receives
a control record:

```text
event: control
data: {"kind":"ready","registration_generation":N}
```

`registration_generation` is the durable commit generation observed while the
live registration became active. The consumer then opens a `/v2` snapshot whose
generation is at least `N`, drains buffered and later records, and deduplicates
overlap by stable message ID. Committed-ingest history is the recovery
authority; the broker remains bounded process memory. If the 256-record live
handoff queue is exhausted before the consumer completes its snapshot, the
server emits a terminal control record
`{"kind":"inbox_live_buffer_overflow"}` before closing that subscription. A
consumer that observes it, a stream close before snapshot reconciliation, or a
snapshot-token expiry must repeat the subscribe-then-snapshot protocol from a
new durable snapshot; it must not continue future-only. Durable commits are
written by CLI/MCP writers too, so the HTTP ingest handler is never the sole
publication path.

Durable ingest state is installation-scoped. Every accepted batch must name a
declared `source`/`installation_id` pair, and the operator must register each
pair with an opaque registration ID:

```toml
[ingest]
sources = ["herdr"]

[ingest.secrets]
herdr = { env = "IRIS_INGEST_HERDR_SECRET" }

[[ingest.scopes]]
source = "herdr"
installation_id = "codefold-hermes"
registration_id = "reg-codefold-hermes"

[[ingest.legacy]]
source = "herdr"
installation_id = "codefold-hermes"
```

A missing or undeclared scope, a registration ID reused by a different scope,
and an ambiguous legacy mapping are startup/ingest errors; Iris never infers an
installation ID. The `[[ingest.legacy]]` entry is used only once, to migrate a
pre-v1 source-scoped `ingest-state.json` in place; unmapped legacy state is
rejected without being exposed or rewritten.

## Architecture

```
         API Definition (single source of truth)
              │         │         │
         ┌────┘    ┌────┘    ┌────┘
         ▼         ▼         ▼
       CLI      HTTP       MCP
         │         │         │
         └────┬────┘─────────┘
              ▼
        iris-core (MessageProvider trait + models)
               │
        ┌──────┴──────┐
        ▼             ▼
    Telegram        Email    ...more providers
```

### Workspace Crates

| Crate | Purpose |
|-------|---------|
| `iris-core` | Domain model + `MessageProvider` trait (zero I/O deps) |
| `iris-audit` | Local filesystem hash-chained audit log |
| `iris-storage` | Local filesystem attachment and ingest storage |
| `iris-providers` | Provider implementations (Telegram, Email, ...) |
| `iris-server` | Axum HTTP server (REST API) |
| `iris-cli` | Command-line interface (clap) |
| `iris-mcp` | MCP server surface |
| `iris-codegen` | Code generation — keeps CLI/HTTP/MCP/TypeScript in sync |

## Adding a Provider

1. Create a module in `iris-providers/src/`.
2. Implement the `MessageProvider` trait.
3. Register it in the server/CLI startup.

```rust
use iris_core::{MessageProvider, ProviderMetadata, ProviderCapability};

const METADATA: ProviderMetadata = ProviderMetadata {
    id: "my-source",
    name: "My Source",
    capabilities: &[
        ProviderCapability::ListMessages,
        ProviderCapability::ListThreads,
    ],
};
```

## Development

```bash
cargo build --all-targets
cargo test --all-targets
cargo clippy --all-targets -- -D warnings
cargo fmt --all -- --check
```

Pre-commit hooks (gitleaks, fmt, test) are configured via [lefthook](https://github.com/evilmartians/lefthook). Install with:

```bash
lefthook install
```

## Specs

Iris uses [OpenSpec](https://github.com/Fission-AI/OpenSpec) for spec-driven development. See `openspec/` for capability specs and change proposals.

## License

MIT
