# Claude Code hook bridge examples

These files are starting points, not installed state. The bridge installer
edits only bridge-owned hook groups in a settings file you name explicitly and
marks them with `--managed-by=iris-claude-hooks`.

| File | Purpose |
| --- | --- |
| `claude-settings.example.json` | The hook groups `iris-claude-hooks install` adds to a Claude Code settings file. |
| `iris-claude-hooks.service` | systemd user unit for the supervised sender. |
| `iris-claude-hooks.env.example` | Environment file template for the sender. The token value is supplied from your secret store. |
| `iris-ingest.toml.example` | Iris server-side ingest source, secret reference and installation scope. |

Typical order:

1. Build and install the binary (`cargo build --release -p iris-claude-hooks`,
   then copy `target/release/iris-claude-hooks` to a directory on `PATH`).
2. Configure the server ingest source and scope from
   `iris-ingest.toml.example`, and place the generated secret in the server
   secret store.
3. Export the bridge identity variables (`IRIS_HOOK_SOURCE`,
   `IRIS_HOOK_INSTALLATION_ID`, consent and label) in the user session.
4. `iris-claude-hooks install --settings ~/.claude/settings.json` to review
   the exact groups, then rerun with `--apply`.
5. Create `~/.config/iris/claude-hooks.env` with mode `0600` from
   `iris-claude-hooks.env.example`, filling the secret from your secret store.
6. Install `iris-claude-hooks.service` and
   `systemctl --user enable --now iris-claude-hooks`.
7. Verify with `iris-claude-hooks status` and `journalctl --user -u
   iris-claude-hooks -f`.

See `docs/providers/claude-code.md` for the full contract, bounds, diagnostics
and rollback.
