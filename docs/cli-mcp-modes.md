# CLI and MCP invocation modes

The compiled `iris` CLI and the stdio `iris-mcp` host each declare where an
Invocation runs. A local invocation runs Iris in-process with local
configuration and local-process authority. A remote invocation calls an
explicit HTTP server with a key and the same scopes as HTTP. The modes never
blend: a remote request never falls back to local execution, and a local
operation never becomes a remote call.

## CLI modes

Select the mode with `--mode local|remote` or the `IRIS_CLI_MODE` environment
variable. `local` is the default.

| Mode | Authority | Credential | Transport |
| --- | --- | --- | --- |
| `local` | explicit local-process authority, recorded as `local` in audit entries | none; no key is read | in-process, local configuration |
| `remote` | the server's authorization gate; the operation's HTTP scope and source grants apply | required; from an environment variable or a key file | HTTP to `IRIS_SERVER_URL` |

`iris watch` streams SSE and is a remote-only operation. Local mode rejects it
with a usage error instead of quietly contacting a server. `describe` prints
the compiled contract and stays local in both modes.

### Remote server address and key

Remote mode requires both values explicitly:

- `IRIS_SERVER_URL`: the server base URL. There is no default in remote mode.
- Key, in this order of precedence:
  1. `IRIS_API_KEY`: a scoped key.
  2. `IRIS_API_KEY_FILE`: a path whose file contents are the key.
  3. `IRIS_API_TOKEN`: the legacy static deployment bearer, while the server
     still accepts that mode.

The key is never accepted as a command-line argument. It is never printed in
help text, errors, logs or responses; `RemoteTarget`'s debug rendering redacts
it. An unreadable `IRIS_API_KEY_FILE` is an error, not a silent fall back to
`IRIS_API_TOKEN`.

`iris watch` presents the same key as a bearer credential and the server
requires `iris.events.read` (plus the source grants for any `--provider`
filter). A 401 or 403 prints one secret-free diagnostic: when the server names
the missing scope, the message names it, and the process exits 1. A single
request is made; a 401 is never retried in a loop.

### Exit codes

| Code | Meaning |
| --- | --- |
| 0 | success |
| 1 | remote request or stream failure, including 401/403 and other non-2xx responses |
| 2 | usage or configuration error: missing server address or key, `watch` in local mode, invalid arguments |

### Read-only agent example

```bash
# The key is minted once by the operator and kept outside argv.
export IRIS_SERVER_URL=http://127.0.0.1:9876
export IRIS_API_KEY_FILE="$HOME/.config/iris/read-key"   # file contents only

# Local mode: in-process, no key, no server.
iris list-threads --limit 5

# Remote mode: the server enforces iris.messages.read and the key's source
# grants. Sending with this read-only key exits 1 and names
# iris.messages.send.
iris --mode remote list-threads --limit 5

# Stream events with the same key model (requires iris.events.read).
iris --mode remote watch --provider telegram --include-cursor
```

## MCP modes

`iris-mcp` speaks newline-delimited JSON-RPC over stdio. `IRIS_MCP_MODE`
selects the mode; `local` is the default and the only implemented mode.

| Mode | Behavior |
| --- | --- |
| `local` | in-process Iris with local configuration and local-process authority; `initialize` declares that authority and the audit trail records `local` |
| `remote-http` | not implemented by this stdio host: startup fails with an `unavailable` diagnostic naming `iris serve` and `POST /mcp`; it never claims success and never falls back to local |

Remote MCP over Streamable HTTP is served by `iris serve` at `POST /mcp` and
is protected by the server's composed authorization gate. The stdio host does
not proxy that mode.

## Forward polling and launcher sessions

Forward polling (`poll-messages` / `poll-threads`) is local-process work. In a
launcher-started CLI or stdio MCP session it uses the same scoped-token
credential model as the rest of the trust boundary: a `CredentialEntry` built
from a digest-only `TokenRecord`, resolved against the deployment's protected
credential policy (expiry, revocation, generation and reader grants all
apply). There is one way to hold a session key: the launcher channel
credential; the remote CLI key above is only ever presented to a remote
server. See `docs/providers/claude-code.md` for the launch wrapper.
