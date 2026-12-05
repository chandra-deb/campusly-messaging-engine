#!/usr/bin/env python3
"""Sample F3.1 host and service counters into raw/metrics.jsonl.

The collector is read-only. It scrapes the API, worker and edge /metrics
endpoints, Docker container CPU/RSS/PIDs, PostgreSQL wait and transaction
statistics, and Redis INFO / PUBSUB counts. It never reads message bodies or
credentials, and it records sanitized sample failures rather than aborting the
run.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[2]
SIZE_RE = re.compile(r"^\s*([0-9.]+)\s*([A-Za-z]+)\s*$")
CPU_FIELDS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")


def cpu_times() -> dict[str, int]:
    fields = Path("/proc/stat").read_text(encoding="utf-8").splitlines()[0].split()
    return {name: int(value) for name, value in zip(CPU_FIELDS, fields[1:9])}


def swap_counters() -> dict[str, int]:
    counters = {}
    for line in Path("/proc/vmstat").read_text(encoding="utf-8").splitlines():
        name, value = line.split()
        if name in ("pswpin", "pswpout"):
            counters[name] = int(value)
    return counters


def parse_env(path: Path) -> dict[str, str]:
    values = {}
    if not path.is_file():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip()
    return values


def http_text(url: str, timeout: float = 2.0) -> str:
    with urlopen(url, timeout=timeout) as response:
        return response.read().decode("utf-8", "replace")


def prometheus_values(text: str):
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        try:
            yield parts[0], float(parts[-1])
        except ValueError:
            continue


def parse_size(text: str) -> int | None:
    match = SIZE_RE.match(text)
    if not match:
        return None
    amount = float(match.group(1))
    unit = match.group(2).lower()
    factors = {
        "b": 1,
        "kb": 1000,
        "mb": 1000**2,
        "gb": 1000**3,
        "kib": 1024,
        "mib": 1024**2,
        "gib": 1024**3,
    }
    factor = factors.get(unit)
    if factor is None:
        return None
    return int(amount * factor)


def resolve_containers(project: str) -> dict[str, str]:
    if not project:
        return {}
    try:
        listing = subprocess.check_output(
            [
                "docker",
                "ps",
                "--filter",
                f"label=com.docker.compose.project={project}",
                "--format",
                '{{.Names}}|{{.Label "com.docker.compose.service"}}',
            ],
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return {}
    containers = {}
    for line in listing.splitlines():
        if "|" in line:
            name, service = line.split("|", 1)
            containers[service] = name
    return containers


def container_stats(containers: dict[str, str]) -> list[dict]:
    names = list(containers.values())
    if not names:
        return []
    try:
        output = subprocess.check_output(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}", *names],
            text=True,
            timeout=15,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    by_name = {name: service for service, name in containers.items()}
    records = []
    for line in output.splitlines():
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        name = item.get("Name", "")
        service = by_name.get(name)
        if not service:
            continue
        cpu = item.get("CPUPerc", "").strip().rstrip("%")
        try:
            cpu_value = float(cpu)
        except ValueError:
            cpu_value = None
        memory = None
        if " / " in item.get("MemUsage", ""):
            memory = parse_size(item["MemUsage"].split(" / ")[0])
        pids = item.get("PIDs")
        try:
            pids_value = int(pids)
        except (TypeError, ValueError):
            pids_value = None
        if cpu_value is not None:
            records.append(("container_cpu_percent", cpu_value, service, ""))
        if memory is not None:
            records.append(("container_mem_bytes", memory, service, ""))
        if pids_value is not None:
            records.append(("container_pids", pids_value, service, ""))
    return records


def postgres_records(container: str) -> list[tuple[str, float, str, str]]:
    records: list[tuple[str, float, str, str]] = []
    sql = """
select 'xact_commit', coalesce(sum(xact_commit),0)::text from pg_stat_database where datname='messaging'
union all select 'xact_rollback', coalesce(sum(xact_rollback),0)::text from pg_stat_database where datname='messaging'
union all select 'blks_read', coalesce(sum(blks_read),0)::text from pg_stat_database where datname='messaging'
union all select 'blks_hit', coalesce(sum(blks_hit),0)::text from pg_stat_database where datname='messaging'
union all select 'temp_bytes', coalesce(sum(temp_bytes),0)::text from pg_stat_database where datname='messaging'
"""
    try:
        output = subprocess.check_output(
            [
                "docker",
                "exec",
                container,
                "psql",
                "-U",
                "postgres",
                "-d",
                "messaging",
                "-AtF",
                "|",
                "-c",
                sql,
            ],
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return [("sample_error", 1, "postgres", "database")]
    for line in output.splitlines():
        if "|" in line:
            name, value = line.split("|", 1)
            try:
                records.append((f"pg_{name}", float(value), "postgres", ""))
            except ValueError:
                continue
    wait_sql = """
select coalesce(wait_event_type,'none')||'|'||coalesce(wait_event,'none')||'|'||count(*)::text
from pg_stat_activity
where datname='messaging' and backend_type='client backend' and pid <> pg_backend_pid()
group by coalesce(wait_event_type,'none'), coalesce(wait_event,'none')
"""
    try:
        output = subprocess.check_output(
            [
                "docker",
                "exec",
                container,
                "psql",
                "-U",
                "postgres",
                "-d",
                "messaging",
                "-At",
                "-c",
                wait_sql,
            ],
            text=True,
            timeout=5,
        )
        for line in output.splitlines():
            parts = line.split("|")
            if len(parts) == 3:
                records.append(("pg_wait_event", float(parts[2]), "postgres", f"{parts[0]}|{parts[1]}"))
    except (OSError, subprocess.SubprocessError, ValueError):
        records.append(("sample_error", 1, "postgres", "wait_events"))
    return records


def redis_records(
    container: str, password: str, room_id: str
) -> list[tuple[str, float, str, str]]:
    if not password:
        return [("sample_error", 1, "redis", "missing_monitor_password")]
    env = dict(os.environ)
    env["REDISCLI_AUTH"] = password
    records: list[tuple[str, float, str, str]] = []
    selected = {
        "connected_clients",
        "used_memory",
        "used_memory_rss",
        "total_commands_processed",
        "instantaneous_ops_per_sec",
        "pubsub_channels",
        "pubsub_patterns",
        "keyspace_hits",
        "keyspace_misses",
        "rejected_connections",
        "total_net_input_bytes",
        "total_net_output_bytes",
    }
    try:
        output = subprocess.check_output(
            ["docker", "exec", "-e", "REDISCLI_AUTH", container, "redis-cli", "--user", "monitor", "info"],
            text=True,
            timeout=5,
            env=env,
        )
        for line in output.splitlines():
            if ":" not in line or line.startswith("#"):
                continue
            key, value = line.split(":", 1)
            if key in selected:
                try:
                    records.append((f"redis_{key}", float(value), "redis", ""))
                except ValueError:
                    continue
    except (OSError, subprocess.SubprocessError):
        records.append(("sample_error", 1, "redis", "info"))
    try:
        output = subprocess.check_output(
            [
                "docker",
                "exec",
                "-e",
                "REDISCLI_AUTH",
                container,
                "redis-cli",
                "--user",
                "monitor",
                "pubsub",
                "numsub",
                f"messaging:v1:app:demo:conv:{room_id}",
            ],
            text=True,
            timeout=5,
            env=env,
        )
        lines = [line.strip() for line in output.splitlines() if line.strip()]
        if len(lines) >= 2:
            records.append(("redis_pubsub_numsub", float(lines[-1]), "redis", room_id))
    except (OSError, subprocess.SubprocessError, ValueError):
        records.append(("sample_error", 1, "redis", "pubsub_numsub"))
    return records


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", required=True, type=Path)
    parser.add_argument("--project", default="")
    parser.add_argument("--env-file", default=".local/dev.env")
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--stop-file", required=True, type=Path)
    parser.add_argument("--api-base", default="http://127.0.0.1:18094")
    parser.add_argument("--worker-base", default="http://127.0.0.1:18095")
    parser.add_argument("--edge-base", default="http://127.0.0.1:18097")
    args = parser.parse_args()

    run_dir = args.run_dir
    manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
    run_id = manifest["run_id"]
    rep = manifest.get("rep", 0)
    room_id = manifest["rooms"][0]["id"]
    env = parse_env(ROOT / args.env_file)
    metrics_path = run_dir / "raw" / "metrics.jsonl"
    metrics_path.parent.mkdir(parents=True, exist_ok=True)
    metrics_file = metrics_path.open("a", encoding="utf-8")

    stop = False

    def handle_signal(_signum, _frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    def emit(source: str, name: str, value: float, container: str = "", detail: str = "") -> None:
        record = {
            "v": 1,
            "type": "metric",
            "run_id": run_id,
            "rep": rep,
            "t_ns": time.monotonic_ns(),
            "source": source,
            "name": name,
            "value": value,
            "container": container,
            "detail": detail,
        }
        metrics_file.write(json.dumps(record, separators=(",", ":")) + "\n")
        metrics_file.flush()

    containers = resolve_containers(args.project)
    previous_cpu = cpu_times()
    emit("collector", "collector_start", 1)
    emit("collector", "headroom_policy_v2", 1)
    while not stop and not args.stop_file.exists():
        started = time.monotonic()
        current_cpu = cpu_times()
        total = sum(current_cpu.values()) - sum(previous_cpu.values())
        if total > 0:
            idle = current_cpu["idle"] - previous_cpu["idle"]
            iowait = current_cpu["iowait"] - previous_cpu["iowait"]
            steal = current_cpu["steal"] - previous_cpu["steal"]
            busy = total - idle - iowait
            emit("host", "host_cpu_busy_percent", 100.0 * busy / total)
            emit("host", "host_cpu_steal_percent", 100.0 * steal / total)
        previous_cpu = current_cpu
        try:
            emit("host", "host_load1", float(os.getloadavg()[0]))
        except OSError:
            pass
        try:
            for name, value in swap_counters().items():
                emit("host", f"host_{name}", value)
        except (OSError, ValueError):
            emit("host", "sample_error", 1, "", "swap_counters")
        for source, base in (
            ("api", args.api_base),
            ("worker", args.worker_base),
            ("edge", args.edge_base),
        ):
            try:
                body = http_text(base + "/metrics")
            except (OSError, URLError):
                emit(source, "sample_error", 1, "", "metrics")
                continue
            for name, value in prometheus_values(body):
                emit(source, name, value)
        for name, value, container, detail in container_stats(containers):
            emit("container", name, value, container, detail)
        db_container = containers.get("db")
        if db_container:
            for name, value, source, detail in postgres_records(db_container):
                emit(source, name, value, "db", detail)
        redis_container = containers.get("redis")
        if redis_container:
            for name, value, source, detail in redis_records(
                redis_container, env.get("REDIS_MONITOR_PASSWORD", ""), room_id
            ):
                emit(source, name, value, "redis", detail)
        elapsed = time.monotonic() - started
        if elapsed < args.interval:
            time.sleep(args.interval - elapsed)
    emit("collector", "collector_stop", 1)
    metrics_file.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
