#!/usr/bin/env bash
# Quota-free Gate 5 rehearsal against real processes, DB, broker and cgroups.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
root=$PWD
mkdir -p .local/f3.2
work=$(mktemp -d "$root/.local/f3.2/loopback-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")
mkdir -m 700 "$work/logs" "$work/runs"
name="f32lb-$$"
db_name="$name-db"
redis_name="$name-redis"
pg_image=postgres:15-alpine@sha256:5fe8ca7fc662071188c30271cb870d1ce9a6ec4578c934b064697ae77a9241e1
redis_image=redis:alpine@sha256:2afba59292f25f5d1af200496db41bea2c6c816b059f57ae74703a50a03a27d0
observer_image=python:3.12-alpine@sha256:c5ba3deef00c7758561a0f03c26f44f10589263d40e732b8748e0d1f38f6dd89
roles=()
observers=()
observer_containers=()
stop_roles() {
  if (( ${#roles[@]} )); then
    kill "${roles[@]}" 2>/dev/null || true
    wait "${roles[@]}" 2>/dev/null || true
    roles=()
  fi
}
cleanup() {
  local status=$?
  set +e
  if (( ${#observers[@]} )); then
    touch "$work/stop"
    kill "${observers[@]}" 2>/dev/null
  fi
  if (( ${#observer_containers[@]} )); then
    docker rm -f "${observer_containers[@]}" >/dev/null 2>&1
  fi
  stop_roles
  docker rm -f -v "$db_name" "$redis_name" >/dev/null 2>&1
  echo "Artifacts under $work"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for key in DB_ADMIN_PASSWORD MESSAGING_PASSWORD TELEMETRY_PG_PASSWORD REDIS_PASSWORD REDIS_EDGE_PASSWORD REDIS_MONITOR_PASSWORD; do
  printf -v "$key" '%s' "$(openssl rand -hex 24)"
done
if ! command -v go >/dev/null; then
  export PATH="$HOME/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.0.linux-amd64/bin:$PATH"
fi
( cd deployments/cluster/proxy && CGO_ENABLED=0 go build -trimpath -o "$work/f32proxy" . )
[[ -x .local/image/messaging && -x .local/f3load && -x .local/devissuer ]]

start_db() {
  POSTGRES_PASSWORD="$DB_ADMIN_PASSWORD" MESSAGING_PASSWORD="$MESSAGING_PASSWORD" \
  TELEMETRY_PG_PASSWORD="$TELEMETRY_PG_PASSWORD" \
  docker run -d --name "$db_name" -p 127.0.0.1:15432:5432 \
    -e POSTGRES_DB=messaging -e POSTGRES_PASSWORD -e MESSAGING_PASSWORD -e TELEMETRY_PG_PASSWORD \
    -v "$root/deployments/init-db.sh:/docker-entrypoint-initdb.d/01-role.sh:ro" \
    -v "$root/deployments/cluster/init-telemetry.sh:/docker-entrypoint-initdb.d/02-telemetry.sh:ro" \
    "$pg_image" -c shared_preload_libraries=pg_stat_statements -c compute_query_id=on \
    -c pg_stat_statements.max=1000 -c pg_stat_statements.track=top -c track_io_timing=on >/dev/null
  for _ in {1..90}; do
    if docker exec "$db_name" sh -ec '
       PGPASSWORD="$MESSAGING_PASSWORD" psql -h 127.0.0.1 -U messaging -d messaging -Atqc "select 1" >/dev/null
       PGPASSWORD="$TELEMETRY_PG_PASSWORD" psql -h 127.0.0.1 -U f32_telemetry -d messaging -Atqc "select count(*) from pg_stat_statements" >/dev/null
    ' 2>/dev/null; then return 0; fi
    sleep 1
  done
  echo 'Database failed application or telemetry login/statement checks' >&2
  return 1
}

start_roles() {
  local db="postgres://messaging:$MESSAGING_PASSWORD@127.0.0.1:15432/messaging?sslmode=disable&connect_timeout=5"
  local common=(DATABASE_URL="$db" APP_ID=demo TOKEN_ISSUER=local-dev PUBLIC_KEYS_FILE="$root/.local/issuer/public.json")
  env "${common[@]}" .local/image/messaging migrate >"$work/logs/migrate-$1.log" 2>&1
  env "${common[@]}" LISTEN_ADDR=127.0.0.1:18090 .local/image/messaging >"$work/logs/api-$1.log" 2>&1 &
  roles+=("$!")
  env "${common[@]}" LISTEN_ADDR=127.0.0.1:18091 REDIS_URL="redis://worker:$REDIS_PASSWORD@127.0.0.1:16379/0" \
    .local/image/messaging worker >"$work/logs/worker-$1.log" 2>&1 &
  roles+=("$!")
  env "${common[@]}" WS_LISTEN_ADDR=127.0.0.1:18092 OPS_LISTEN_ADDR=127.0.0.1:18093 \
    REDIS_URL="redis://edge:$REDIS_EDGE_PASSWORD@127.0.0.1:16379/0" \
    .local/image/messaging edge >"$work/logs/edge-$1.log" 2>&1 &
  roles+=("$!")
  PROXY_LISTEN_ADDR=127.0.0.1:18080 PROXY_ADMIN_ADDR=127.0.0.1:18094 PROXY_LOG_REQUESTS=false \
    API_UPSTREAM=http://127.0.0.1:18090 EDGE_UPSTREAM=http://127.0.0.1:18092 \
    "$work/f32proxy" >"$work/logs/proxy-$1.log" 2>&1 &
  roles+=("$!")
  for port in 18090 18091 18093 18094; do
    curl --noproxy '*' -fsS --retry 30 --retry-connrefused --retry-delay 1 \
      "http://127.0.0.1:$port/readyz" >/dev/null
  done
}

start_observers() {
  local role run=$1 id=$2 cell=$3
  local script="$root/scripts/f3.2/telemetry/collector.py"
  local common=(--quiet --run-id "$id" --cell "$cell" --rep 0 --duration 120 --interval 0.4)
  mkdir -m 700 "$run/telemetry" "$run/probes"
  rm -f "$work/stop"
  python3 - "$run/manifest.json" > "$work/rooms" <<'PY'
import json, sys
for room in json.load(open(sys.argv[1]))["rooms"]:
    print("messaging:v1:app:demo:conv:" + room["room_id"])
PY
  local args=()
  for role in api edge postgres generator; do
    case "$role" in
      api) args=(--no-pg --no-redis --no-cgroup --ops api=http://127.0.0.1:18090/metrics
                 --ops worker=http://127.0.0.1:18091/metrics --ops proxy=http://127.0.0.1:18094/metrics) ;;
      edge) args=(--no-pg --no-redis --no-cgroup --ops edge=http://127.0.0.1:18093/metrics) ;;
      postgres)
        args=(--diskstats --no-redis --no-cgroup)
        if command -v psql >/dev/null; then
          install -m 600 /dev/null "$work/postgres.env"
          printf 'F3_PG_DSN=postgresql://f32_telemetry:%s@127.0.0.1:15432/messaging?sslmode=disable&connect_timeout=5\n' \
            "$TELEMETRY_PG_PASSWORD" > "$work/postgres.env"
          args+=(--service-env "$work/postgres.env")
        else
          echo 'Host psql unavailable. Container psql verified telemetry login and pg_stat_statements.'
          args+=(--no-pg)
        fi ;;
      generator) args=(--no-cgroup --no-pg --no-redis) ;;
    esac
    python3 -B "$script" "${common[@]}" --role "$role" --clock-domain "$id/$role" \
      --out "$run/telemetry/$role.jsonl" --stop-file "$work/stop" "${args[@]}" \
      >"$work/logs/$id-$role.log" 2>&1 &
    observers+=("$!")
  done

  # The local ingress uses cleartext HTTP. Probe TCP reachability on the
  # same listener; the distributed generator independently probes HTTPS.
  local label
  for role in generator api; do
    if [[ $role == generator ]]; then
      label=generator
      args=(--target ingress=tcp://127.0.0.1:18080)
    else
      label=internal
      args=(--target postgres=tcp://127.0.0.1:15432 --target redis=tcp://127.0.0.1:16379
            --target edge=tcp://127.0.0.1:18092)
    fi
    python3 -B scripts/f3.2/telemetry/probe.py --quiet --run-id "$id" --cell "$cell" --rep 0 \
      --role "$role" --clock-domain "$id/$role" --interval 2.0 --count 60 --stop-file "$work/stop" \
      --out "$run/probes/$label.jsonl" "${args[@]}" >"$work/logs/$id-probe-$label.log" 2>&1 &
    observers+=("$!")
  done

  # Docker Desktop runs the broker in a Linux VM. Sample the daemon's PID
  # and cgroup namespaces and use the broker's own loopback for NUMSUB.
  local pid
  pid=$(docker inspect -f '{{.State.Pid}}' "$redis_name")
  mkdir -m 700 "$work/redis-$cell"
  cp "$work/rooms" "$work/redis-$cell/rooms"
  F3_REDIS_URL="redis://monitor:$REDIS_MONITOR_PASSWORD@127.0.0.1:6379/0" \
    docker run --rm --name "$name-observer-$cell" --network "container:$redis_name" --pid=host \
      --cgroupns=host --read-only --cap-drop ALL --security-opt no-new-privileges \
      --user "$(id -u):$(id -g)" -e F3_REDIS_URL \
      -v "$root/scripts/f3.2/telemetry:/tool:ro" -v "$work/redis-$cell:/data" \
      "$observer_image" python3 -B /tool/collector.py "${common[@]}" --role redis \
      --clock-domain "$id/redis" --cgroup-target "redis=pid:$pid" --no-pg \
      --rooms-file /data/rooms --stop-file /data/stop --out /data/redis.jsonl \
      >"$work/logs/$id-redis.log" 2>&1 &
  observers+=("$!")
  observer_containers+=("$name-observer-$cell")
  for role in api edge postgres redis generator; do
    local output="$run/telemetry/$role.jsonl"
    [[ $role != redis ]] || output="$work/redis-$cell/redis.jsonl"
    for _ in {1..100}; do
      grep -Eq '"type" *: *"sample"' "$output" 2>/dev/null && break
      sleep .2
    done
    grep -Eq '"type" *: *"sample"' "$output"
  done
  sleep 1.5
}

run_trial() {
  local cell=$1 readers=$2 rate=$3 seconds=$4
  local id="f3.2-loopback-$cell-$(date -u +%Y%m%dT%H%M%SZ)"
  local run="$work/runs/$id"
  PYTHONPATH=scripts/f3.2 python3 -B -c 'import json, sys; from cluster import gate5_plan
print(json.dumps(gate5_plan(sys.argv[1])))' "$cell" > "$work/plan-$cell.json"
  local config="$work/config-$id.json"
  python3 -B scripts/f3.2/trial.py prepare --plan "$work/plan-$cell.json" --run-id "$id" \
    --cell "$cell" --rep 0 --seed 101 --run-dir "$run" --private-config "$config" \
    --issuer-dir .local/issuer --devissuer .local/devissuer \
    --api http://127.0.0.1:18080 --websocket ws://127.0.0.1:18080/v1/ws
  start_observers "$run" "$id" "$cell"
  local rc=0
  python3 -B scripts/f3.2/trial.py run --run-dir "$run" --private-config "$config" --f3load .local/f3load || rc=$?
  sleep 2
  touch "$work/stop" "$work/redis-$cell/stop"
  for pid in "${observers[@]}"; do wait "$pid"; done
  observers=()
  cp "$work/redis-$cell/redis.jsonl" "$run/telemetry/redis.jsonl"
  python3 -B scripts/f3.2/trial.py seal --run-dir "$run"
  (cd "$run" && sha256sum -c --quiet checksums.sha256)
  [[ $rc == 0 ]]
  python3 -B - "$run" "$work/analysis/$id" "$readers" "$((rate * seconds))" <<'PY'
import json, shutil, sys
from pathlib import Path
sys.path.insert(0, "scripts/f3.2")
from cluster import analyze_functional
run, out = map(Path, sys.argv[1:3])
readers, offers = map(int, sys.argv[3:])
rooms = json.loads((run / "manifest.json").read_bytes())["rooms"]
# This host only runs the database collector when its own psql exists; the
# live cluster always expects it.
verdict = analyze_functional(run, out, offers, readers, offers * readers // len(rooms),
                             pg_expected=shutil.which("psql") is not None)
for role in ("api", "edge", "postgres", "redis", "generator"):
    stream = [json.loads(line) for line in (run / "telemetry" / (role+".jsonl")).read_bytes().splitlines()]
    assert all(r["run_id"] == run.name and r["role"] == role for r in stream)
    assert stream[-1]["type"] == "sample_stop"
    sources = stream[0]["config"]["sources"]
    samples = [r for r in stream if r["type"] == "sample"]
    if role in ("api", "edge"):
        expected = {"ops:edge"} if role == "edge" else {"ops:api", "ops:worker", "ops:proxy"}
        for row in samples:
            assert not any(e["source"] in expected for e in row["errors"]), "ops scrape error"
            assert expected <= {m["source"] for m in row["metrics"]}, "missing 200 scrape"
    if role == "redis":
        assert sources["redis"]["enabled"]
        assert max(m["value"] for row in samples for m in row["metrics"]
                   if m["name"] == "redis_pubsub_numsub_total") == readers
    if role == "postgres":
        if shutil.which("psql"):
            assert sources["pg"]["enabled"] and sources["pg"]["statements"]
            assert not any(e["source"] == "pg" for row in samples for e in row["errors"])
print("Gate 5", json.dumps(verdict, sort_keys=True))
PY
}

REDIS_PASSWORD="$REDIS_PASSWORD" REDIS_EDGE_PASSWORD="$REDIS_EDGE_PASSWORD" \
REDIS_MONITOR_PASSWORD="$REDIS_MONITOR_PASSWORD" docker run -d --name "$redis_name" \
  --user 999:1000 --read-only --cap-drop ALL --security-opt no-new-privileges --tmpfs /data:rw,noexec,nosuid,size=16m \
  --cpus=1.0 --memory=2g --memory-swap=2g -p 127.0.0.1:16379:6379 \
  -e REDIS_PASSWORD -e REDIS_EDGE_PASSWORD -e REDIS_MONITOR_PASSWORD \
  "$redis_image" sh -ec 'exec redis-server - <<EOF
save ""
appendonly no
protected-mode yes
user default off
user worker on >$REDIS_PASSWORD resetchannels &messaging:v1:app:demo:conv:* -@all +ping +publish
user edge on >$REDIS_EDGE_PASSWORD resetchannels &messaging:v1:app:demo:conv:* -@all +ping +subscribe +unsubscribe
user monitor on >$REDIS_MONITOR_PASSWORD resetchannels -@all +ping +info +pubsub|numsub
EOF' >/dev/null

for _ in {1..60}; do
  if docker exec -e REDISCLI_AUTH="$REDIS_PASSWORD" "$redis_name" \
      redis-cli --user worker -h 127.0.0.1 ping 2>/dev/null | grep -qx PONG; then
    break
  fi
  sleep 1
done
docker exec -e REDISCLI_AUTH="$REDIS_PASSWORD" "$redis_name" \
  redis-cli --user worker -h 127.0.0.1 ping | grep -qx PONG

start_db
start_roles initial
run_trial C 3 1 2
echo 'Resetting disposable database and restarting split roles'
stop_roles
docker rm -f -v "$db_name" >/dev/null
start_db
start_roles reset
run_trial D 8 2 8
echo 'Both Gate 5 functional trials and the reset drill passed'
