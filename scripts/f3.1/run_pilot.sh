#!/usr/bin/env bash
# F3.1 measurement orchestration. This script starts the disposable Compose
# stack, provisions a fresh room, starts the readers and generator, collects
# counters, stops the stack, and runs the independent analysis.
#
# It refuses to run unless F3_MEASUREMENT_APPROVED=1, because starting the
# generator is a measured trial. Preserve every run directory.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

if [[ "${F3_MEASUREMENT_APPROVED:-}" != "1" ]]; then
  echo "Refusing to run an F3.1 measurement without F3_MEASUREMENT_APPROVED=1." >&2
  echo "This guard keeps pilots, headroom runs and baseline cells explicit." >&2
  exit 2
fi

RUN_ID="${RUN_ID:-f3.1-pilot-$(date -u +%Y%m%dT%H%M%SZ)}"
READERS="${READERS:-20}"
RATE="${RATE:-20}"
WARMUP="${WARMUP:-30}"
MEASURE="${MEASURE:-120}"
DRAIN="${DRAIN:-10}"
SEED="${SEED:-101}"
REP="${REP:-0}"
RUN_DIR="${RUN_DIR:-docs/experiments/f3.1/runs/$RUN_ID}"
PRIVATE_DIR="${PRIVATE_DIR:-.local/f3.1/$RUN_ID}"
HOST_REPORT="${HOST_REPORT:-.local/host-qualify-codespace.json}"

if [[ -e "$RUN_DIR" ]]; then
  echo "Run directory already exists: $RUN_DIR" >&2
  echo "Run IDs are immutable; choose a new RUN_ID." >&2
  exit 2
fi
if [[ ! -f "$HOST_REPORT" ]]; then
  echo "Host qualification report missing: $HOST_REPORT" >&2
  exit 2
fi
python3 - "$HOST_REPORT" <<'PY'
import json, sys
report = json.load(open(sys.argv[1]))
if report.get("status") != "PASS":
    raise SystemExit("host qualification is not PASS")
print("host qualification: PASS")
PY
if (( $(nproc) < 4 )); then
  echo "F3.1 core pinning needs at least 4 logical CPUs; found $(nproc)." >&2
  exit 2
fi

if [[ -n "$(git status --porcelain)" ]]; then
  echo "Working tree is dirty. Commit the harness before a measured run." >&2
  git status --short >&2
  exit 2
fi

mkdir -p "$RUN_DIR/raw" "$RUN_DIR/run" "$RUN_DIR/logs" "$PRIVATE_DIR"
COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-$(make project)}"
export COMPOSE_PROJECT_NAME
compose=(docker compose --env-file .local/dev.env -p "$COMPOSE_PROJECT_NAME")
printf '%s\n' "$0 $*" > "$RUN_DIR/run/command.txt"
{
  echo "utc_started=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "git_sha=$(git rev-parse HEAD)"
  echo "compose_project=$COMPOSE_PROJECT_NAME"
  echo "run_id=$RUN_ID"
  echo "readers=$READERS rate=$RATE warmup=$WARMUP measure=$MEASURE drain=$DRAIN seed=$SEED rep=$REP"
  echo "nproc=$(nproc)"
  free -h || true
  docker version --format '{{.Server.Version}}' || true
  docker compose version || true
} > "$RUN_DIR/run/environment.txt"

COLLECTOR_PID=""
READERS_PID=""
GENERATOR_PID=""
PARITY_PID=""
STATUS=0

cleanup() {
  local rc=$?
  if [[ -n "$COLLECTOR_PID" ]]; then kill "$COLLECTOR_PID" 2>/dev/null || true; fi
  if [[ -n "$READERS_PID" ]]; then kill "$READERS_PID" 2>/dev/null || true; fi
  if [[ -n "$GENERATOR_PID" ]]; then kill "$GENERATOR_PID" 2>/dev/null || true; fi
  if [[ -n "$PARITY_PID" ]]; then kill "$PARITY_PID" 2>/dev/null || true; fi
  "${compose[@]}" down > "$RUN_DIR/logs/compose-down.log" 2>&1 || true
  printf '{"status":%d,"utc_finished":"%s"}\n' "$rc" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    > "$RUN_DIR/run/exit_status.json"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "== prepare and start the disposable stack =="
make prepare 2>&1 | tee "$RUN_DIR/logs/prepare.log"
make f3load 2>&1 | tee "$RUN_DIR/logs/f3load-build.log"
make down >/dev/null 2>&1 || true
make up 2>&1 | tee "$RUN_DIR/logs/compose-up.log"
API_PORT="$("${compose[@]}" port api 8090 | awk -F: '{print $NF}')"
WORKER_PORT="$("${compose[@]}" port worker 8091 | awk -F: '{print $NF}')"
EDGE_WS_PORT="$("${compose[@]}" port edge 8092 | awk -F: '{print $NF}')"
EDGE_OPS_PORT="$("${compose[@]}" port edge 8093 | awk -F: '{print $NF}')"

wait_http() {
  local url="$1" name="$2" deadline=$((SECONDS + 60))
  until curl -fsS "$url" >/dev/null 2>&1; do
    if (( SECONDS >= deadline )); then
      echo "timeout waiting for $name: $url" >&2
      return 1
    fi
    sleep 0.25
  done
}
wait_http "http://127.0.0.1:$API_PORT/readyz" "api"
wait_http "http://127.0.0.1:$WORKER_PORT/readyz" "worker"
wait_http "http://127.0.0.1:$EDGE_OPS_PORT/readyz" "edge"

echo "== pin cores =="
for spec in db:0 api:1 edge:1 worker:2 redis:2; do
  service="${spec%%:*}"
  cpus="${spec##*:}"
  container="$("${compose[@]}" ps -q "$service")"
  if [[ -n "$container" ]]; then
    if ! docker update --cpuset-cpus "$cpus" "$container" >/dev/null; then
      echo "warning: could not pin $service to core $cpus" >&2
      STATUS=1
    fi
  fi
done

echo "== provision the run =="
python3 scripts/f3.1/prepare_run.py \
  --run-id "$RUN_ID" \
  --api-base "http://127.0.0.1:$API_PORT" \
  --edge-ws-url "ws://127.0.0.1:$EDGE_WS_PORT/v1/ws" \
  --run-dir "$RUN_DIR" \
  --private-dir "$PRIVATE_DIR" \
  --readers "$READERS" \
  --rate "$RATE" \
  --warmup "$WARMUP" \
  --measure "$MEASURE" \
  --drain "$DRAIN" \
  --seed "$SEED" \
  --rep "$REP" \
  --host-report "$HOST_REPORT" \
  --compose-project "$COMPOSE_PROJECT_NAME"

echo "== start the metrics collector =="
python3 scripts/f3.1/collect_metrics.py \
  --run-dir "$RUN_DIR" \
  --project "$COMPOSE_PROJECT_NAME" \
  --interval 1 \
  --stop-file "$RUN_DIR/run/collector.stop" \
  --api-base "http://127.0.0.1:$API_PORT" \
  --worker-base "http://127.0.0.1:$WORKER_PORT" \
  --edge-base "http://127.0.0.1:$EDGE_OPS_PORT" \
  > "$RUN_DIR/logs/collector.log" 2>&1 &
COLLECTOR_PID=$!

echo "== start readers (core 3) =="
taskset -c 3 .local/f3load read --config "$PRIVATE_DIR/run.json" --out "$RUN_DIR" \
  > "$RUN_DIR/logs/readers.log" 2>&1 &
READERS_PID=$!
for _ in $(seq 1 160); do
  [[ -f "$RUN_DIR/run/readers.ready" ]] && break
  if ! kill -0 "$READERS_PID" 2>/dev/null; then break; fi
  sleep 0.25
done
if [[ ! -f "$RUN_DIR/run/readers.ready" ]]; then
  echo "readers did not become ready; see $RUN_DIR/logs/readers.log" >&2
  exit 1
fi
echo "readers ready"

echo "== start Python parity syncers =="
python3 scripts/f3.1/parity_syncers.py \
  --config "$PRIVATE_DIR/run.json" \
  --run-dir "$RUN_DIR" \
  > "$RUN_DIR/logs/parity.log" 2>&1 &
PARITY_PID=$!
for _ in $(seq 1 120); do
  [[ -f "$RUN_DIR/run/python.ready" ]] && break
  if ! kill -0 "$PARITY_PID" 2>/dev/null; then break; fi
  sleep 0.25
done
if [[ ! -f "$RUN_DIR/run/python.ready" ]]; then
  echo "warning: Python parity syncers did not become ready" >&2
  STATUS=1
fi

echo "== start generator (core 2) =="
taskset -c 2 .local/f3load send --config "$PRIVATE_DIR/run.json" --out "$RUN_DIR" \
  > "$RUN_DIR/logs/generator.log" 2>&1 &
GENERATOR_PID=$!
deadline=$((SECONDS + WARMUP + MEASURE + 60))
while [[ ! -f "$RUN_DIR/run/send.done" ]]; do
  if ! kill -0 "$GENERATOR_PID" 2>/dev/null; then break; fi
  if (( SECONDS >= deadline )); then
    echo "generator timed out" >&2
    STATUS=1
    break
  fi
  sleep 0.5
done
wait "$GENERATOR_PID" || STATUS=1
GENERATOR_PID=""

deadline=$((SECONDS + DRAIN + 60))
while [[ ! -f "$RUN_DIR/run/readers.done" ]]; do
  if ! kill -0 "$READERS_PID" 2>/dev/null; then break; fi
  if (( SECONDS >= deadline )); then
    echo "readers did not finish the drain" >&2
    STATUS=1
    kill "$READERS_PID" 2>/dev/null || true
    break
  fi
  sleep 0.5
done
wait "$READERS_PID" || STATUS=1
READERS_PID=""

if [[ -n "$PARITY_PID" ]]; then
  touch "$RUN_DIR/run/python.stop"
  deadline=$((SECONDS + DRAIN + 60))
  while [[ ! -f "$RUN_DIR/run/python.done" ]]; do
    if ! kill -0 "$PARITY_PID" 2>/dev/null; then break; fi
    if (( SECONDS >= deadline )); then
      echo "Python parity syncers did not finish the drain" >&2
      STATUS=1
      kill "$PARITY_PID" 2>/dev/null || true
      break
    fi
    sleep 0.5
  done
  wait "$PARITY_PID" || STATUS=1
  PARITY_PID=""
fi

if [[ -n "$COLLECTOR_PID" ]]; then
  touch "$RUN_DIR/run/collector.stop"
  wait "$COLLECTOR_PID" || true
  COLLECTOR_PID=""
fi

echo "== analyze =="
python3 docs/experiments/f3.1/analysis/analyze.py \
  --run-dir "$RUN_DIR" \
  --out "$RUN_DIR/analysis" || STATUS=1

echo "== check Python parity =="
python3 scripts/f3.1/check_parity.py --run-dir "$RUN_DIR" || STATUS=1

if [[ -d "$RUN_DIR/run" ]]; then
  ( cd "$RUN_DIR" && find . -type f ! -name checksums.sha256 -print0 \
      | sort -z | xargs -0 sha256sum > checksums.sha256 )
fi

echo "== run complete =="
echo "run dir: $RUN_DIR"
echo "summary: $RUN_DIR/analysis/summary.json"
exit "$STATUS"
