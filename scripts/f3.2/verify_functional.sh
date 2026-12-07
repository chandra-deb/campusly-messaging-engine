#!/usr/bin/env bash
# Tiny functional trials on a new disposable loopback Compose stack.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
export COMPOSE_PROJECT_NAME="msg-f32-function-$(openssl rand -hex 5)"
export MESSAGING_PORT=0 MESSAGING_EDGE_WS_PORT=0 MESSAGING_WORKER_PORT=0 MESSAGING_EDGE_OPS_PORT=0
fixture=".local/f3.2/$COMPOSE_PROJECT_NAME"
mkdir -p .local/f3.2
mkdir -m 700 "$fixture"
mkdir -m 700 "$fixture/private" "$fixture/runs"
compose=(docker compose --env-file .local/dev.env -p "$COMPOSE_PROJECT_NAME")
cleanup() {
  local status=$?
  "${compose[@]}" down -v >"$fixture/cleanup.log" 2>&1 || status=1
  printf 'Evidence under %s\n' "$fixture"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
make f3load up >"$fixture/start.log" 2>&1
api=$("${compose[@]}" port api 8090)
edge=$("${compose[@]}" port edge 8092)
cat >"$fixture/plan.json" <<'EOF'
{
  "schema_version": 1,
  "architecture": "A2",
  "run_kind": "functional",
  "readers": 8,
  "workload": {
    "arrival": "fixed",
    "offered_rate_per_second": 2,
    "warmup_seconds": 1,
    "measure_seconds": 4,
    "drain_seconds": 4,
    "payload_sizes": [128],
    "payload_mix": [1],
    "max_in_flight": 4,
    "history_page_limit": 100,
    "fetch_retry_millis": 5,
    "fetch_timeout_millis": 2000
  }
}
EOF

for cell in C D; do
  name="f3.2-$COMPOSE_PROJECT_NAME-$cell"
  run="$fixture/runs/$name"
  config="$fixture/private/$cell.json"
  python3 -B scripts/f3.2/trial.py prepare --plan "$fixture/plan.json" --run-id "$name" \
    --cell "$cell" --seed 101 --rep 1 --run-dir "$run" --private-config "$config" \
    --issuer-dir .local/issuer --devissuer .local/devissuer --api "http://$api" --websocket "ws://$edge/v1/ws"
  status=0
  python3 -B scripts/f3.2/trial.py run --run-dir "$run" --private-config "$config" --f3load .local/f3load || status=$?
  python3 -B scripts/f3.2/trial.py seal --run-dir "$run"
  (cd "$run" && sha256sum -c checksums.sha256)
  test "$status" = 0
done
