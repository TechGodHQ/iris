#!/usr/bin/env bash
# Reproducible T7 acceptance for the packaged Claude Code hook bridge.
#
# Build first:
#   cargo build -p iris-cli --bin iris
#   cargo build -p iris-claude-hooks --bin iris-claude-hooks
#
# Run:
#   contrib/claude-hooks/acceptance/run.sh
#
# Optional overrides: HOOKS_BIN, IRIS_BIN, KEEP=1 (keep the scratch dir).
set -euo pipefail

REPO_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
HOOKS_BIN=${HOOKS_BIN:-$REPO_ROOT/target/debug/iris-claude-hooks}
IRIS_BIN=${IRIS_BIN:-$REPO_ROOT/target/debug/iris}
TMP_ROOT=${TMPDIR:-/opt/data/tmp}
WORK=$(mktemp -d "$TMP_ROOT/cod497-acceptance.XXXXXX")

for binary in "$HOOKS_BIN" "$IRIS_BIN"; do
    if [ ! -x "$binary" ]; then
        echo "missing executable: $binary" >&2
        echo "build with: cargo build -p iris-cli --bin iris && cargo build -p iris-claude-hooks --bin iris-claude-hooks" >&2
        exit 1
    fi
done

SERVER_PID=""
cleanup() {
    if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
        kill "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
    fi
    if [ "${KEEP:-0}" = "1" ]; then
        echo "scratch kept at $WORK"
    else
        rm -rf "$WORK"
    fi
}
trap cleanup EXIT

STATE=$WORK/state
SETTINGS=$WORK/settings.json
SECRET="synthetic-ingest-secret-$(date +%s)-$$"
PORT=$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)

cat > "$WORK/iris.toml" <<EOF
[ingest]
sources = ["agent_hook"]

[ingest.secrets]
agent_hook = { env = "IRIS_INGEST_AGENT_HOOK_SECRET" }

[[ingest.scopes]]
source = "agent_hook"
installation_id = "acceptance-installation"
registration_id = "reg-acceptance-installation"
EOF

export IRIS_HOOK_STATE_DIR="$STATE"
export IRIS_HOOK_SOURCE=agent_hook
export IRIS_HOOK_INSTALLATION_ID=acceptance-installation
export IRIS_HOOK_CONTENT_OPT_IN=true
export IRIS_HOOK_PROJECT_LABEL=acceptance-project

start_server() {
    IRIS_CONFIG="$WORK/iris.toml" \
    IRIS_INGEST_DIR="$WORK/ingest" \
    IRIS_INGEST_AGENT_HOOK_SECRET="$SECRET" \
        "$IRIS_BIN" serve --addr "127.0.0.1:$PORT" >>"$WORK/server.log" 2>&1 &
    SERVER_PID=$!
    for _ in $(seq 1 100); do
        if curl -fsS "http://127.0.0.1:$PORT/health" >/dev/null 2>&1; then
            return 0
        fi
        sleep 0.2
    done
    echo "server did not become healthy" >&2
    tail -20 "$WORK/server.log" >&2 || true
    return 1
}

stop_server() {
    if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
        kill "$SERVER_PID"
        wait "$SERVER_PID" 2>/dev/null || true
    fi
    SERVER_PID=""
}

enqueue() {
    "$HOOKS_BIN" enqueue --verbose
}

echo "== start server on 127.0.0.1:$PORT =="
start_server

echo "== enqueue synthetic Stop and Notification =="
printf '%s' '{"session_id":"acceptance-session-1","prompt_id":"p1","transcript_path":"/synthetic/transcripts/a.jsonl","cwd":"/synthetic/projects/a","permission_mode":"default","hook_event_name":"Stop","stop_hook_active":false,"last_assistant_message":"Synthetic acceptance turn finished."}' | enqueue
printf '%s' '{"session_id":"acceptance-session-1","hook_event_name":"Notification","notification_type":"permission_prompt","message":"Synthetic acceptance attention."}' | enqueue

echo "== non-events and oversized event do not become deliverable events =="
printf '%s' '{"session_id":"acceptance-session-1","hook_event_name":"StopFailure","error_type":"synthetic"}' | enqueue
printf '%s' '{not json' | enqueue
python3 - <<'PY' > "$WORK/large.json"
import json
print(json.dumps({
    "session_id": "acceptance-session-large",
    "hook_event_name": "Stop",
    "stop_hook_active": False,
    "last_assistant_message": "x" * 1_200_000,
}))
PY
enqueue < "$WORK/large.json"

"$HOOKS_BIN" status --json > "$WORK/status-pre.json"
python3 - "$WORK/status-pre.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
q = d["queue"]
assert q["pending"] == 2, q
assert q["terminal"] == 1, q
assert q["terminal_causes"] == {"event_too_large": 1}, q
assert q["entries"] == 3, q
print("pre-delivery queue verified", q)
PY

echo "== sender delivers exactly the due pending entries =="
IRIS_INGEST_URL="http://127.0.0.1:$PORT/ingest" IRIS_INGEST_TOKEN="$SECRET" \
    "$HOOKS_BIN" send --once > "$WORK/send-1.json"
python3 - "$WORK/send-1.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
assert d == {"attempted": 2, "acknowledged": 2, "retried": 0, "terminal": 0}, d
print("delivery report verified", d)
PY

echo "== thread discovery and exact message retrieval =="
curl -fsS "http://127.0.0.1:$PORT/v2/threads" > "$WORK/threads.json"
THREAD_ID=$(python3 - "$WORK/threads.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
matches = [t for t in d["items"] if t["source"] == "agent_hook" and "acceptance-session-1" in (t.get("title") or "")]
assert len(matches) == 1, d["items"]
print(matches[0]["id"])
PY
)
curl -fsS "http://127.0.0.1:$PORT/v2/messages/$THREAD_ID" > "$WORK/messages-1.json"
python3 - "$WORK/messages-1.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
bodies = [m["body"] for m in d["items"]]
assert bodies.count("Synthetic acceptance turn finished.") == 1, bodies
assert bodies.count("Synthetic acceptance attention.") == 1, bodies
kinds = {m["metadata"]["event_kind"] for m in d["items"]}
assert kinds == {"turn_ended", "attention_required"}, kinds
assert all(m["source"] == "agent_hook" for m in d["items"])
print("thread discovery and exact message retrieval verified:", len(bodies), "messages")
PY

echo "== stop server, enqueue while offline, prove replay without duplicates =="
stop_server
printf '%s' '{"session_id":"acceptance-session-1","hook_event_name":"Stop","stop_hook_active":false,"last_assistant_message":"Synthetic replay turn finished."}' | enqueue
IRIS_INGEST_URL="http://127.0.0.1:$PORT/ingest" IRIS_INGEST_TOKEN="$SECRET" \
    "$HOOKS_BIN" send --once > "$WORK/send-offline.json"
python3 - "$WORK/send-offline.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
assert d["attempted"] == 1 and d["retried"] == 1 and d["acknowledged"] == 0, d
print("offline retry recorded", d)
PY
sleep 2
start_server
IRIS_INGEST_URL="http://127.0.0.1:$PORT/ingest" IRIS_INGEST_TOKEN="$SECRET" \
    "$HOOKS_BIN" send --once > "$WORK/send-2.json"
python3 - "$WORK/send-2.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
assert d["attempted"] == 1 and d["acknowledged"] == 1, d
print("reconnect replay acknowledged", d)
PY
curl -fsS "http://127.0.0.1:$PORT/v2/messages/$THREAD_ID" > "$WORK/messages-2.json"
python3 - "$WORK/messages-2.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
bodies = [m["body"] for m in d["items"]]
assert len(bodies) == 3, bodies
assert bodies.count("Synthetic replay turn finished.") == 1, bodies
assert bodies.count("Synthetic acceptance turn finished.") == 1, bodies
assert bodies.count("Synthetic acceptance attention.") == 1, bodies
print("replay produced no duplicate messages:", len(bodies), "messages")
PY
IRIS_INGEST_URL="http://127.0.0.1:$PORT/ingest" IRIS_INGEST_TOKEN="$SECRET" \
    "$HOOKS_BIN" send --once > "$WORK/send-3.json"
python3 - "$WORK/send-3.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
assert d["attempted"] == 0, d
print("idle delivery pass verified", d)
PY

echo "== wrong ingest credential is refused, then requeue delivers after a token fix =="
printf '%s' '{"session_id":"acceptance-session-1","hook_event_name":"Stop","stop_hook_active":false,"last_assistant_message":"Synthetic auth-probe turn finished."}' | enqueue
IRIS_INGEST_URL="http://127.0.0.1:$PORT/ingest" IRIS_INGEST_TOKEN="wrong-secret" \
    "$HOOKS_BIN" send --once > "$WORK/send-wrong-token.json"
python3 - "$WORK/send-wrong-token.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
assert d["attempted"] == 1 and d["terminal"] == 1, d
print("wrong credential was refused by the existing ingest gate", d)
PY
"$HOOKS_BIN" status --json --entries > "$WORK/status-auth.json"
RECEIPT_KEY=$(python3 - "$WORK/status-auth.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
terminal = [e for e in d["entries"] if e["state"] == "terminal" and e["terminal_cause"] == "auth_failed"]
assert len(terminal) == 1, d["entries"]
print(terminal[0]["receipt_key"])
PY
)
"$HOOKS_BIN" requeue "$RECEIPT_KEY" > "$WORK/requeue.json"
grep -q '"outcome": "requeued"' "$WORK/requeue.json" || grep -q '"outcome":"requeued"' "$WORK/requeue.json"
IRIS_INGEST_URL="http://127.0.0.1:$PORT/ingest" IRIS_INGEST_TOKEN="$SECRET" \
    "$HOOKS_BIN" send --once > "$WORK/send-corrected.json"
python3 - "$WORK/send-corrected.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
assert d["attempted"] == 1 and d["acknowledged"] == 1, d
print("requeued entry delivered after the credential fix", d)
PY
curl -fsS "http://127.0.0.1:$PORT/v2/messages/$THREAD_ID" > "$WORK/messages-3.json"
python3 - "$WORK/messages-3.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
bodies = [m["body"] for m in d["items"]]
assert len(bodies) == 4, bodies
assert bodies.count("Synthetic auth-probe turn finished.") == 1, bodies
print("auth-probe message retrieved exactly once")
PY

echo "== install twice, dry-run, uninstall, preservation and file modes =="
cat > "$SETTINGS" <<'EOF'
{
  "model": "opus",
  "hooks": {
    "Stop": [{"hooks": [{"type": "command", "command": "keep-me"}]}],
    "PreToolUse": [{"matcher": "Bash", "hooks": [{"type": "command", "command": "audit-me"}]}]
  }
}
EOF
chmod 640 "$SETTINGS"
HASH_BEFORE=$(sha256sum "$SETTINGS" | cut -d' ' -f1)
"$HOOKS_BIN" install --settings "$SETTINGS" --no-probe > "$WORK/install-dry.log"
HASH_AFTER_DRY=$(sha256sum "$SETTINGS" | cut -d' ' -f1)
[ "$HASH_BEFORE" = "$HASH_AFTER_DRY" ] || { echo "dry run rewrote settings" >&2; exit 1; }
cat > "$WORK/fake-claude" <<'EOF'
#!/bin/sh
echo "9.9.9 (Claude Code synthetic)"
EOF
chmod 0755 "$WORK/fake-claude"
"$HOOKS_BIN" install --settings "$SETTINGS" --apply --claude-bin "$WORK/fake-claude" > "$WORK/install-1.log"
HASH_1=$(sha256sum "$SETTINGS" | cut -d' ' -f1)
"$HOOKS_BIN" install --settings "$SETTINGS" --apply --claude-bin "$WORK/fake-claude" > "$WORK/install-2.log"
HASH_2=$(sha256sum "$SETTINGS" | cut -d' ' -f1)
[ "$HASH_1" = "$HASH_2" ] || { echo "second install rewrote settings" >&2; exit 1; }
grep -q "no changes" "$WORK/install-2.log"
[ "$(stat -c '%a' "$SETTINGS")" = "640" ] || { echo "existing mode not preserved" >&2; exit 1; }
python3 - "$SETTINGS" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
assert d["model"] == "opus"
assert d["hooks"]["Stop"][0] == {"hooks": [{"type": "command", "command": "keep-me"}]}
assert d["hooks"]["PreToolUse"][0]["matcher"] == "Bash"
stop = d["hooks"]["Stop"]
assert len(stop) == 2, stop
managed = d["hooks"]["Notification"][0]["hooks"][0]["command"]
assert managed.endswith("--managed-by=iris-claude-hooks"), managed
assert "http" not in managed and "token" not in managed.lower(), managed
print("install/preservation structure verified")
PY
"$HOOKS_BIN" uninstall --settings "$SETTINGS" --apply > "$WORK/uninstall-1.log"
python3 - "$SETTINGS" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
assert d["model"] == "opus"
assert d["hooks"]["Stop"] == [{"hooks": [{"type": "command", "command": "keep-me"}]}]
assert d["hooks"]["PreToolUse"][0]["matcher"] == "Bash"
assert "Notification" not in d["hooks"]
print("uninstall removed only bridge-owned groups")
PY
"$HOOKS_BIN" uninstall --settings "$SETTINGS" --apply | grep -q "no changes"
NEW_SETTINGS=$WORK/new/settings.json
"$HOOKS_BIN" install --settings "$NEW_SETTINGS" --apply --no-probe > /dev/null
[ "$(stat -c '%a' "$NEW_SETTINGS")" = "600" ] || { echo "new settings not private" >&2; exit 1; }
[ "$(stat -c '%a' "$STATE")" = "700" ] || { echo "state directory not private" >&2; exit 1; }
RECORD=$(find "$STATE/records" -type f | head -1)
[ "$(stat -c '%a' "$RECORD")" = "600" ] || { echo "receipt record not private" >&2; exit 1; }

echo "== version probing (evidence only; nothing claimed verified) =="
"$HOOKS_BIN" probe-version --claude-bin "$WORK/fake-claude" --json > "$WORK/probe-observed.json"
"$HOOKS_BIN" probe-version --claude-bin "$WORK/does-not-exist" --json > "$WORK/probe-unavailable.json"
python3 - "$WORK/probe-observed.json" "$WORK/probe-unavailable.json" <<'PY'
import json, sys
observed = json.load(open(sys.argv[1]))
unavailable = json.load(open(sys.argv[2]))
assert observed["probe_status"] == "observed" and observed["claude_version"] == "9.9.9", observed
assert unavailable["probe_status"] == "unavailable", unavailable
assert observed["contract"] == "claude-hooks/v1"
print("version probe statuses verified; installed version remains unverified")
PY

echo "== secret-safe diagnostics =="
if grep -R --binary-files=without-match -q "$SECRET" "$WORK"/*.log "$WORK"/*.json "$SETTINGS" "$NEW_SETTINGS" 2>/dev/null; then
    echo "credential leaked into a diagnostic or settings file" >&2
    exit 1
fi
if grep -R --binary-files=without-match -q "$SECRET" "$STATE" 2>/dev/null; then
    echo "credential leaked into bridge state" >&2
    exit 1
fi
echo "no credential found in logs, settings or bridge state"

echo "== optional isolated live Claude Code session =="
if command -v claude > /dev/null 2>&1; then
    echo "SKIP live Claude Code session: CLI present but approved auth/version is not established for this acceptance; no version is claimed verified"
else
    echo "SKIP live Claude Code session: claude CLI absent; the blocked live step is not claimed as run"
fi

"$HOOKS_BIN" status --json > "$WORK/status-final.json"
python3 - "$WORK/status-final.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
q = d["queue"]
assert q["pending"] == 0 and q["in_flight"] == 0, q
assert q["acknowledged"] == 4, q
print("final queue verified", q)
PY

echo "ACCEPTANCE PASS"
