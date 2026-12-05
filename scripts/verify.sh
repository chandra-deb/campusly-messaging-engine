#!/usr/bin/env bash
# All DB faults are confined to this newly allocated Compose project.
set -euo pipefail
umask 077
COMPOSE_PROJECT_NAME="msg-f0-$(openssl rand -hex 8)"
export COMPOSE_PROJECT_NAME
export MESSAGING_PORT=0
export MESSAGING_WORKER_PORT=0
export MESSAGING_EDGE_WS_PORT=0
export MESSAGING_EDGE_OPS_PORT=0
compose=(docker compose --env-file .local/dev.env -p "$COMPOSE_PROJECT_NAME")
SENTINEL_TOKEN=$(openssl rand -hex 16)
MESSAGING_VERIFY_SENTINEL_FILE=$(mktemp)
cleanup() {
  local rc=$? log
  if [[ $rc -ne 0 ]]; then
    log=".local/verify-failure-${COMPOSE_PROJECT_NAME}.log"
    if mkdir -p .local && "${compose[@]}" logs --no-color > "$log" 2>&1; then
      printf 'Verification logs saved to %s\n' "$log" >&2
    else
      printf 'Could not save verification logs to %s\n' "$log" >&2
    fi
  fi
  "${compose[@]}" down -v --remove-orphans --rmi local || true
  rm -f -- "$MESSAGING_VERIFY_SENTINEL_FILE" || true
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
printf '%s:%s\n' "$COMPOSE_PROJECT_NAME" "$SENTINEL_TOKEN" > "$MESSAGING_VERIFY_SENTINEL_FILE"
export MESSAGING_VERIFY_SENTINEL_FILE
export MESSAGING_VERIFY_SENTINEL_TOKEN="$SENTINEL_TOKEN"
"${compose[@]}" up --build -d api worker edge
mapping=$("${compose[@]}" port api 8090)
MESSAGING_PORT=${mapping##*:}
[[ "$MESSAGING_PORT" =~ ^[1-9][0-9]{0,4}$ ]]
worker_mapping=$("${compose[@]}" port worker 8091)
MESSAGING_WORKER_PORT=${worker_mapping##*:}
[[ "$MESSAGING_WORKER_PORT" =~ ^[1-9][0-9]{0,4}$ ]]
edge_ws_mapping=$("${compose[@]}" port edge 8092)
MESSAGING_EDGE_WS_PORT=${edge_ws_mapping##*:}
[[ "$MESSAGING_EDGE_WS_PORT" =~ ^[1-9][0-9]{0,4}$ ]]
edge_ops_mapping=$("${compose[@]}" port edge 8093)
MESSAGING_EDGE_OPS_PORT=${edge_ops_mapping##*:}
[[ "$MESSAGING_EDGE_OPS_PORT" =~ ^[1-9][0-9]{0,4}$ ]]
export MESSAGING_PORT MESSAGING_WORKER_PORT MESSAGING_EDGE_WS_PORT MESSAGING_EDGE_OPS_PORT
python3 scripts/smoke.py
python3 -B -m unittest tests/test_sdk.py
python3 tests/integration.py
