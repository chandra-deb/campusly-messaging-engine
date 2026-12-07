#!/usr/bin/env bash
# Validate the split-role contract on one host, without provider quota.
#
# This runs the same four roles the cluster runs, with the same
# environment variables, on distinct loopback ports. It exercises the
# ingress proxy, the API, the worker, the edge, the broker ACLs and one
# functional trial with the real client. It is a wiring check: it makes
# no capacity claim and its artifacts are disposable.
#
# The cluster's Compose files are validated separately with
# `docker compose config`, because this host may already own the lab
# ports.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
root=$(pwd)
work=".local/f3.2/loopback-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -m 700 -p "$work" "$work/logs" "$work/runs"
chmod 700 "$work"
env_file="$work/env"
docker_pids=()
pids=()

cleanup() {
  local status=$?
  for pid in "${pids[@]:-}"; do kill "$pid" 2>/dev/null || true; done
  sleep 0.5
  for pid in "${pids[@]:-}"; do kill -9 "$pid" 2>/dev/null || true; done
  docker rm -f -v f32lb-db f32lb-redis >/dev/null 2>&1 || true
  printf 'Artifacts under %s\n' "$work"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cat >"$env_file" <<EOF
DB_ADMIN_PASSWORD=$(openssl rand -hex 24)
MESSAGING_PASSWORD=$(openssl rand -hex 24)
REDIS_PASSWORD=$(openssl rand -hex 24)
REDIS_TEST_PASSWORD=$(openssl rand -hex 24)
REDIS_EDGE_PASSWORD=$(openssl rand -hex 24)
REDIS_MONITOR_PASSWORD=$(openssl rand -hex 24)
EOF
chmod 600 "$env_file"
set -a; . "$env_file"; set +a

command -v docker >/dev/null || { echo 'docker is required' >&2; exit 1; }
[[ -x .local/image/messaging ]] || { echo 'build the engine first: bash scripts/prepare.sh' >&2; exit 1; }
[[ -x .local/f3load ]] || { echo 'build the client first: make f3load' >&2; exit 1; }

start_db() {
  docker run -d --name f32lb-db -p 127.0.0.1:15432:5432 \
    -e POSTGRES_DB=messaging -e POSTGRES_PASSWORD="$DB_ADMIN_PASSWORD" \
    -e MESSAGING_PASSWORD="$MESSAGING_PASSWORD" \
    -v "$root/deployments/init-db.sh:/docker-entrypoint-initdb.d/01-role.sh:ro" \
    postgres:15-alpine >/dev/null
}

wait_db() {
  # init-db.sh creates the application role after the entrypoint's
  # temporary init server is already accepting local connections, so
  # pg_isready alone can let the migration race the role creation.
  for _ in $(seq 1 90); do
    if docker exec f32lb-db sh -c \
      'PGPASSWORD="$MESSAGING_PASSWORD" psql -h 127.0.0.1 -U messaging -d messaging -tAc "select 1"' \
      2>/dev/null | grep -qx 1; then
      return 0
    fi
    sleep 1
  done
  echo 'database did not become ready for the application role' >&2
  return 1
}

migrate_db() {
  printf 'applying migrations\n'
  env "${env_common[@]}" .local/image/messaging migrate >"$work/logs/migrate.log" 2>&1
}

stop_roles() {
  for pid in "${pids[@]:-}"; do kill "$pid" 2>/dev/null || true; done
  wait "${pids[@]:-}" 2>/dev/null || true
  pids=()
}

start_roles() {
  printf 'starting api, worker, edge and ingress proxy\n'
  if ! command -v go >/dev/null; then
    export PATH="$HOME/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin:$PATH"
  fi
  ( cd deployments/cluster/proxy && go build -trimpath -o ../../../.local/f32proxy . )
  env "${env_common[@]}" LISTEN_ADDR=127.0.0.1:18090 \
    .local/image/messaging >"$work/logs/api.log" 2>&1 &
  pids+=("$!")
  env "${env_common[@]}" LISTEN_ADDR=127.0.0.1:18091 \
    REDIS_URL="redis://worker:$REDIS_PASSWORD@127.0.0.1:16379/0" \
    .local/image/messaging worker >"$work/logs/worker.log" 2>&1 &
  pids+=("$!")
  env "${env_common[@]}" WS_LISTEN_ADDR=127.0.0.1:18092 OPS_LISTEN_ADDR=127.0.0.1:18093 \
    REDIS_URL="redis://edge:$REDIS_EDGE_PASSWORD@127.0.0.1:16379/0" \
    .local/image/messaging edge >"$work/logs/edge.log" 2>&1 &
  pids+=("$!")
  env PROXY_LISTEN_ADDR=127.0.0.1:18080 PROXY_ADMIN_ADDR=127.0.0.1:18094 \
    API_UPSTREAM=http://127.0.0.1:18090 EDGE_UPSTREAM=http://127.0.0.1:18092 \
    .local/f32proxy >"$work/logs/proxy.log" 2>&1 &
  pids+=("$!")
}

wait_proxy() {
  local code=""
  for _ in $(seq 1 60); do
    code=$(python3 - <<'PY' 2>/dev/null || true
import urllib.error, urllib.request
try:
    urllib.request.urlopen("http://127.0.0.1:18080/v1/conversations", timeout=2)
    print(200)
except urllib.error.HTTPError as exc:
    print(exc.code)
except OSError:
    pass
PY
)
    # Any HTTP status proves the proxy reached the API; only an empty
    # answer means the path is down.
    [[ "$code" =~ ^[0-9]{3}$ ]] && break
    sleep 1
  done
  printf 'api via proxy: %s\n' "${code:-unreachable}"
  [[ "$code" =~ ^[0-9]{3}$ ]] || { echo 'proxy did not reach the API' >&2; return 1; }
}

verify_trial() {
  local run_dir=$1
  python3 - "$run_dir" <<'PY'
import json, pathlib, sys
run = pathlib.Path(sys.argv[1])
status = json.loads((run / "run" / "exit_status.json").read_text())
send = json.loads((run / "run" / "send.done").read_text())
canonical = [json.loads(line) for line in (run / "raw" / "canonical.jsonl").read_text().splitlines()]
manifest = json.loads((run / "manifest.json").read_text())
rooms = {room["room_id"] for room in manifest["rooms"]}
unknown = {row["room_id"] for row in canonical} - rooms
if unknown:
    raise SystemExit(f"canonical rows for unknown rooms: {sorted(unknown)}")
print(f"trial_exit={status['trial_exit']} audit={status['audit']} "
      f"offered={send['offered']} sent={send['sent']} failed={send['failed']} "
      f"canonical={len(canonical)}")
if status["trial_exit"] != 0 or status["audit"] != "complete":
    raise SystemExit("trial did not complete cleanly")
if send["failed"] or send["skipped"]:
    raise SystemExit("client reported failed or skipped offers")
if len(canonical) != send["sent"]:
    raise SystemExit("canonical history does not match accepted writes")
if len(canonical) != send["offered"]:
    raise SystemExit("offered writes did not all reach canonical history")
PY
}

run_functional_trial() {
  local label=$1
  local run_id="f3.2-loopback-${label}-$(date -u +%Y%m%dT%H%M%SZ)"
  local run_dir="$work/runs/$run_id"
  local config="$work/config-${run_id}.json"
  printf 'preparing trial %s\n' "$run_id"
  python3 -B scripts/f3.2/trial.py prepare --plan "$work/plan.json" --run-id "$run_id" \
    --cell C --rep 0 --seed 101 --run-dir "$run_dir" --private-config "$config" \
    --issuer-dir .local/issuer --devissuer .local/devissuer \
    --api http://127.0.0.1:18080 --websocket ws://127.0.0.1:18080/v1/ws
  python3 -B scripts/f3.2/trial.py run --run-dir "$run_dir" \
    --private-config "$config" --f3load .local/f3load
  python3 -B scripts/f3.2/trial.py seal --run-dir "$run_dir"
  (cd "$run_dir" && sha256sum -c --quiet checksums.sha256)
  verify_trial "$run_dir"
}

printf 'starting broker and database\n'
start_db
cat >"$work/redis.conf" <<CONF
bind 0.0.0.0
protected-mode yes
port 6379
save ""
appendonly no
user default off
user worker on >$REDIS_PASSWORD resetchannels &messaging:v1:app:demo:conv:* -@all +ping +publish
user testsub on >$REDIS_TEST_PASSWORD &messaging:v1:app:*:conv:* -@all +ping +publish +subscribe +unsubscribe
user edge on >$REDIS_EDGE_PASSWORD resetchannels &messaging:v1:app:demo:conv:* -@all +ping +subscribe +unsubscribe
user monitor on >$REDIS_MONITOR_PASSWORD -@all +ping +info +pubsub
CONF
# The image runs as its own user, so the mount has to be world-readable.
chmod 644 "$work/redis.conf"
docker run -d --name f32lb-redis -p 127.0.0.1:16379:6379 \
  -v "$work/redis.conf:/usr/local/etc/redis/redis.conf:ro" \
  redis:alpine redis-server /usr/local/etc/redis/redis.conf >/dev/null

wait_db
for _ in $(seq 1 30); do
  docker exec f32lb-redis redis-cli -u "redis://worker:$REDIS_PASSWORD@127.0.0.1:6379" ping 2>/dev/null | grep -q PONG && break
  sleep 1
done

db="postgres://messaging:$MESSAGING_PASSWORD@127.0.0.1:15432/messaging?sslmode=disable&connect_timeout=5"
env_common=(DATABASE_URL="$db" APP_ID=demo TOKEN_ISSUER=local-dev PUBLIC_KEYS_FILE="$root/.local/issuer/public.json")

migrate_db
start_roles
wait_proxy

cat >"$work/plan.json" <<'EOF'
{
  "schema_version": 1,
  "architecture": "A2",
  "run_kind": "functional",
  "readers": 4,
  "workload": {
    "arrival": "fixed",
    "offered_rate_per_second": 2,
    "warmup_seconds": 1,
    "measure_seconds": 6,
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
run_functional_trial initial

# Reset drill: the same sequence `cluster.py reset` uses on the lab --
# discard the database volume so init-db.sh runs again, migrate the empty
# database, and recreate every long-lived client before serving again.
printf 'resetting database for the reset drill\n'
stop_roles
docker rm -f -v f32lb-db >/dev/null
start_db
wait_db
migrate_db
start_roles
wait_proxy
run_functional_trial reset

printf 'loopback split-role check passed (including reset drill)\n'
