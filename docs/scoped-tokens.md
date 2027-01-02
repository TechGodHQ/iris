# Scoped service tokens

Scoped service tokens are Iris's per-consumer credentials. They live in one
durable authority file that the server and the operator share; the server reads
that file on every request, so a mint or revoke takes effect without editing
config and without restarting Iris.

The token secret is stored only as a SHA-256 digest. The interface is the
operator-local CLI described here — there is no HTTP route and no MCP tool that
can mint, list or revoke.

## Settings

| Setting | Meaning |
|---------|---------|
| `--authority`, `IRIS_TOKEN_AUTHORITY_PATH` | The authority file (`0600`, one SQLite file). Required for every `iris token` command. |
| `--generation-floor`, `IRIS_TOKEN_AUTHORITY_GENERATION_FLOOR` | Minimum durable authority generation; a restored older file is refused. Default `0`. |
| `--config` | Iris TOML config, used only to resolve configured provider-instance ids for `--source`. Defaults to `IRIS_CONFIG`, `./iris.toml`, then `~/.config/iris/config.toml`. |
| `--audit-dir`, `IRIS_AUDIT_DIR` | Tamper-evident audit log root for the content-free mint/grant/revoke records. Defaults to the platform data directory + `iris/audit`. |
| `--issuer` | Principal recorded as the issuer on the token and its audit event. Defaults to `USER`. |

The server must run in `static_bearer_plus_scoped` or `scoped_tokens` mode
(`IRIS_AUTH_MODE`) with the same `IRIS_TOKEN_AUTHORITY_PATH` for the tokens to be
admitted. The default `static_bearer` mode ignores them.

Scopes are the eight names of the reviewed authorization matrix:

`iris.messages.read`, `iris.attachments.read`, `iris.messages.send`,
`iris.ingest.write`, `iris.events.read`, `iris.audit.read`, `iris.status.read`,
`iris.admin`.

## Mint

The secret is printed exactly once: on stdout by default, or on an inherited
file descriptor with `--secret-fd <fd>`. Every other message goes to stderr, so a
caller can pipe the secret safely.

A read-only key:

```sh
iris token mint \
  --principal hermes --client monitor \
  --label "read-only monitor" \
  --scope iris.messages.read --scope iris.status.read \
  --source all \
  --days 30 \
  | your-secret-store
```

A send-only key:

```sh
iris token mint \
  --principal hermes --client notifier \
  --label "send-only notifier" \
  --scope iris.messages.send \
  --source email.ops-codefold \
  | your-secret-store
```

A key for one mailbox (`--source` takes configured provider-instance ids, and
`all` grants every source; omitting `--source` grants none):

```sh
iris token mint \
  --principal hermes --client mailbox-reader \
  --label "ops-codefold mailbox" \
  --scope iris.messages.read --scope iris.attachments.read \
  --source email.ops-codefold \
  | your-secret-store
```

`--days` defaults to 90 and may not exceed 365. An unknown scope, an unknown
source or an out-of-range lifetime is rejected with the offending value named and
writes nothing.

The source grant names the configured provider instances a key is meant for. The
resource-level ownership enforcement that consumes that grant is the T7 ownership
slice; until it is merged, treat the grant as recorded intent rather than as a
served filter.

Writing the secret to a descriptor instead of stdout:

```sh
exec 3>./monitor.key
iris token mint --principal hermes --client monitor \
  --scope iris.messages.read --secret-fd 3
exec 3>&-
```

## List

```sh
iris token list
iris token list --json
iris token list --expires-within-days 14
```

Each row carries the token id, principal, client, label, scopes, source grants,
issued and expiry instants, and status (`active`, `expired` or `revoked`). The
secret and its digest are never rendered.

The expiry window keeps keys whose expiry falls between now and now plus the
given number of days; an already-expired key is not inside the window, so a
monitor written against `--expires-within-days` warns only about keys that are
still usable.

## Revoke

One token, or every active token of one principal:

```sh
iris token revoke --token-id 6f0c…
iris token revoke --principal hermes --json
```

Success is reported only after the revoke is durable. Revocation is terminal and
idempotent: a repeated revoke of the same token is still success, reports the
terminal state, and does not advance the authority generation. Revoking a
principal with no active tokens is a successful no-op.

## Change grants

```sh
iris token set-grants --token-id 6f0c… \
  --scope iris.messages.read --source email.ops-codefold
```

`set-grants` replaces the scope and source-grant sets atomically and advances the
authority generation, so an admitted key sees the new grants on its next request.
A revoked or unknown token is refused.

## Audit

Every mint, grant change and revoke appends one content-free record to the
tamper-evident audit log: the action, the issuer, the token id, principal,
client, scopes and source grants. The secret, its digest and message content are
never written. The authority record carries the same audit correlation id.

If the authority write succeeds but the audit append fails, the command exits `3`
and names the token id and correlation id on stderr; the secret is still printed
once so a durable key is never lost, and the operator can reconcile the missing
record.

## Exit codes

| Code | Meaning |
|------|---------|
| `0` | Success; the change is durable. |
| `2` | Invalid input or configuration (unknown scope or source, malformed identity, out-of-range lifetime, unreadable config, missing authority setting). The offending value is named. |
| `3` | The authority is unavailable, unreadable, stale, or the write conflicted; also a durable change whose audit record could not be appended. |
| `4` | The authority answered and refused: unknown token id, or a revoked token whose revocation is terminal. |

No command falls back to the static bearer token, to an unverified cache, or to a
weaker interface when the authority cannot answer.
