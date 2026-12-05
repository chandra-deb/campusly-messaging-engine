#!/usr/bin/env python3
"""F3.1 host qualification probe.

Run after stopping unrelated services and before any measured trial. The
probe records host, CPU, memory, disk, Docker and fsync facts plus a short
idle baseline, writes JSON, and exits nonzero when a timing gate fails.

Usage:
    python3 scripts/host_qualify.py --seconds 60
    python3 scripts/host_qualify.py --seconds 60 --output .local/host.json
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import platform
import resource
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

CPU_FIELDS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")


def _run(command: list[str], timeout: float = 10.0) -> dict:
    try:
        completed = subprocess.run(
            command, capture_output=True, text=True, timeout=timeout, check=False
        )
        return {
            "command": command,
            "returncode": completed.returncode,
            "stdout": completed.stdout.strip(),
            "stderr": completed.stderr.strip(),
        }
    except (OSError, subprocess.SubprocessError) as error:
        return {"command": command, "returncode": None, "stdout": "", "stderr": str(error)}


def _read(path: str) -> str | None:
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None


def _cpu_times() -> dict[str, int]:
    fields = Path("/proc/stat").read_text().splitlines()[0].split()
    return {name: int(value) for name, value in zip(CPU_FIELDS, fields[1:9])}


def _meminfo() -> dict[str, int]:
    result = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        key, value = line.split(":", 1)
        result[key] = int(value.split()[0]) * 1024
    return result


def _swap_pages() -> tuple[int, int]:
    values = {"pswpin": 0, "pswpout": 0}
    for line in Path("/proc/vmstat").read_text().splitlines():
        key, _, value = line.partition(" ")
        if key in values:
            values[key] = int(value)
    return values["pswpin"], values["pswpout"]


def _disk(path: str) -> dict | None:
    try:
        usage = shutil.disk_usage(path)
    except OSError:
        return None
    return {
        "path": path,
        "total_bytes": usage.total,
        "free_bytes": usage.free,
        "used_percent": round(100 * usage.used / usage.total, 2),
    }


def _fsync_probe(path: str, count: int) -> dict:
    target = Path(path) / f".host-qualify-{os.getpid()}.tmp"
    durations: list[float] = []
    try:
        with open(target, "wb", buffering=0) as handle:
            for _ in range(count):
                handle.write(b"\0" * 4096)
                started = time.monotonic_ns()
                os.fsync(handle.fileno())
                durations.append((time.monotonic_ns() - started) / 1e6)
    finally:
        target.unlink(missing_ok=True)
    durations.sort()
    return {
        "path": path,
        "count": count,
        "median_ms": round(statistics.median(durations), 3),
        "p95_ms": round(durations[int(0.95 * (len(durations) - 1))], 3),
        "max_ms": round(durations[-1], 3),
    }


def _idle_baseline(seconds: int) -> dict:
    before = _cpu_times()
    swap_before = _swap_pages()
    samples: list[dict] = []
    started = time.monotonic()
    while time.monotonic() - started < seconds:
        time.sleep(1.0)
        after = _cpu_times()
        total = sum(after.values()) - sum(before.values())
        idle = after["idle"] - before["idle"]
        iowait = after["iowait"] - before["iowait"]
        steal = after["steal"] - before["steal"]
        busy = total - idle - iowait
        samples.append(
            {
                "load1": round(os.getloadavg()[0], 3),
                "busy_percent": round(100 * busy / total, 3) if total else 0.0,
                "steal_percent": round(100 * steal / total, 3) if total else 0.0,
            }
        )
        before = after
    swap_after = _swap_pages()
    return {
        "seconds": seconds,
        "load1_mean": round(statistics.mean(s["load1"] for s in samples), 3),
        "load1_max": round(max(s["load1"] for s in samples), 3),
        "busy_percent_mean": round(statistics.mean(s["busy_percent"] for s in samples), 3),
        "steal_percent_mean": round(
            statistics.mean(s["steal_percent"] for s in samples), 3
        ),
        "steal_percent_max": round(max(s["steal_percent"] for s in samples), 3),
        "swap_in_pages": swap_after[0] - swap_before[0],
        "swap_out_pages": swap_after[1] - swap_before[1],
        "samples": samples,
    }


def _cpu_facts() -> dict:
    text = Path("/proc/cpuinfo").read_text()
    models: list[str] = []
    for line in text.splitlines():
        if line.lower().startswith("model name"):
            model = line.split(":", 1)[1].strip()
            if model not in models:
                models.append(model)
    governors = sorted(
        {
            _read(path) or ""
            for path in glob.glob("/sys/devices/system/cpu/cpu*/cpufreq/scaling_governor")
        }
    )
    thermal = []
    for path in glob.glob("/sys/class/thermal/thermal_zone*/temp"):
        value = _read(path)
        if value and value.lstrip("-").isdigit():
            thermal.append(int(value) / 1000)
    return {
        "model": models,
        "logical_cpus": os.cpu_count(),
        "hypervisor_flag": "hypervisor" in text.split(),
        "systemd_detect_virt": _run(["systemd-detect-virt"])["stdout"] or None,
        "governors": [governor for governor in governors if governor],
        "thermal_c_max": max(thermal) if thermal else None,
        "lscpu": _run(["lscpu"])["stdout"] or None,
    }


def _docker_facts() -> dict:
    docker = shutil.which("docker")
    facts = {"docker": docker, "compose": None, "server_version": None, "info": None}
    if not docker:
        return facts
    compose = _run([docker, "compose", "version", "--short"])
    if compose["returncode"] == 0:
        facts["compose"] = compose["stdout"]
    version = _run([docker, "version", "--format", "{{.Server.Version}}"])
    if version["returncode"] == 0:
        facts["server_version"] = version["stdout"]
    info = _run([docker, "info", "--format", "{{json .}}"])
    if info["returncode"] == 0:
        try:
            parsed = json.loads(info["stdout"])
        except json.JSONDecodeError:
            parsed = None
        if parsed:
            facts["info"] = {
                key: parsed.get(key)
                for key in (
                    "NCPU",
                    "MemTotal",
                    "DockerRootDir",
                    "Driver",
                    "OperatingSystem",
                    "KernelVersion",
                    "ServerVersion",
                )
            }
    return facts


def _checks(report: dict, min_mem_gib: float, min_disk_gib: float) -> list[dict]:
    checks = []

    def add(name: str, status: str, detail: str) -> None:
        checks.append({"name": name, "status": status, "detail": detail})

    docker = report["docker"]
    if not docker["docker"]:
        add("docker", "fail", "docker CLI not found")
    elif not docker["server_version"]:
        add("docker", "fail", "docker daemon is not reachable")
    elif not docker["compose"]:
        add("compose", "fail", "docker compose is not available")
    else:
        add("docker", "pass", f"server {docker['server_version']}, compose {docker['compose']}")

    mem_available_gib = report["memory"]["MemAvailable"] / 1024**3
    if mem_available_gib < min_mem_gib:
        add("memory", "fail", f"{mem_available_gib:.1f} GiB available < {min_mem_gib:.1f} GiB")
    elif mem_available_gib < min_mem_gib * 2:
        add("memory", "warn", f"{mem_available_gib:.1f} GiB available")
    else:
        add("memory", "pass", f"{mem_available_gib:.1f} GiB available")

    disk = report["disk"]
    if not disk:
        add("disk", "fail", "could not stat the working directory")
    else:
        free_gib = disk["free_bytes"] / 1024**3
        if free_gib < min_disk_gib:
            add("disk", "fail", f"{free_gib:.1f} GiB free < {min_disk_gib:.1f} GiB")
        elif free_gib < min_disk_gib * 2:
            add("disk", "warn", f"{free_gib:.1f} GiB free")
        else:
            add("disk", "pass", f"{free_gib:.1f} GiB free")

    baseline = report["idle_baseline"]
    if baseline["steal_percent_mean"] > 1.0:
        add("cpu_steal", "fail", f"mean steal {baseline['steal_percent_mean']:.2f}% > 1.00%")
    elif baseline["steal_percent_mean"] > 0.2:
        add("cpu_steal", "warn", f"mean steal {baseline['steal_percent_mean']:.2f}%")
    else:
        add("cpu_steal", "pass", f"mean steal {baseline['steal_percent_mean']:.2f}%")

    load_per_cpu = baseline["load1_mean"] / max(1, report["cpu"]["logical_cpus"] or 1)
    if load_per_cpu > 0.5:
        add("idle_load", "fail", f"load1/core {load_per_cpu:.2f} > 0.50")
    elif load_per_cpu > 0.25:
        add("idle_load", "warn", f"load1/core {load_per_cpu:.2f}")
    else:
        add("idle_load", "pass", f"load1/core {load_per_cpu:.2f}")

    if baseline["busy_percent_mean"] > 10.0:
        add("idle_cpu", "fail", f"mean busy {baseline['busy_percent_mean']:.1f}% > 10.0%")
    elif baseline["busy_percent_mean"] > 5.0:
        add("idle_cpu", "warn", f"mean busy {baseline['busy_percent_mean']:.1f}%")
    else:
        add("idle_cpu", "pass", f"mean busy {baseline['busy_percent_mean']:.1f}%")

    if baseline["swap_in_pages"] or baseline["swap_out_pages"]:
        add(
            "swap",
            "fail",
            f"swap activity in {baseline['seconds']}s: "
            f"in={baseline['swap_in_pages']} out={baseline['swap_out_pages']}",
        )
    else:
        add("swap", "pass", "no swap activity during the idle baseline")

    fsync = report["fsync"]
    if fsync["median_ms"] > 10.0:
        add("fsync", "fail", f"median {fsync['median_ms']:.2f} ms > 10.00 ms")
    elif fsync["median_ms"] > 2.0:
        add("fsync", "warn", f"median {fsync['median_ms']:.2f} ms")
    else:
        add("fsync", "pass", f"median {fsync['median_ms']:.2f} ms")

    return checks


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--seconds", type=int, default=60, help="idle baseline duration (default: 60)"
    )
    parser.add_argument(
        "--fsync-count", type=int, default=100, help="fsync samples (default: 100)"
    )
    parser.add_argument(
        "--fsync-path", default=os.getcwd(), help="directory for the fsync probe"
    )
    parser.add_argument(
        "--min-mem-gib", type=float, default=8.0, help="minimum MemAvailable (default: 8)"
    )
    parser.add_argument(
        "--min-disk-gib", type=float, default=8.0, help="minimum free disk (default: 8)"
    )
    parser.add_argument(
        "--output",
        default=None,
        help="JSON report path (default: .local/host-qualify-<time>.json)",
    )
    args = parser.parse_args()

    if args.seconds < 5:
        parser.error("--seconds must be at least 5")

    started = time.time()
    report = {
        "hostname": platform.node(),
        "platform": platform.platform(),
        "python": platform.python_version(),
        "utc_started": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started)),
        "cpu": _cpu_facts(),
        "memory": _meminfo(),
        "ulimit_nofile": list(resource.getrlimit(resource.RLIMIT_NOFILE)),
        "disk": _disk(os.getcwd()),
        "docker": _docker_facts(),
        "fsync": _fsync_probe(args.fsync_path, args.fsync_count),
        "clock": {
            "monotonic_ns": time.monotonic_ns(),
            "time_ns": time.time_ns(),
            "timezone": list(time.tzname),
        },
    }
    report["idle_baseline"] = _idle_baseline(args.seconds)
    report["checks"] = _checks(report, args.min_mem_gib, args.min_disk_gib)
    report["status"] = (
        "FAIL" if any(check["status"] == "fail" for check in report["checks"]) else "PASS"
    )
    report["utc_finished"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    output = Path(args.output) if args.output else (
        Path(".local")
        / f"host-qualify-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2) + "\n")

    cpus = report["cpu"]["logical_cpus"] or 1
    disk_free = report["disk"]["free_bytes"] / 1024**3 if report["disk"] else 0.0
    print(f"host: {report['hostname']} ({report['platform']})")
    print(f"cpu: {', '.join(report['cpu']['model']) or 'unknown'} x{cpus}")
    print(f"memory available: {report['memory']['MemAvailable'] / 1024**3:.1f} GiB")
    print(f"disk free: {disk_free:.1f} GiB")
    print(
        f"docker: {report['docker']['server_version'] or 'unavailable'}; "
        f"compose: {report['docker']['compose'] or 'unavailable'}"
    )
    print(
        f"idle {args.seconds}s: load1/core "
        f"{report['idle_baseline']['load1_mean'] / cpus:.2f}, "
        f"busy {report['idle_baseline']['busy_percent_mean']:.1f}%, "
        f"steal {report['idle_baseline']['steal_percent_mean']:.2f}%, "
        f"swap in/out {report['idle_baseline']['swap_in_pages']}/"
        f"{report['idle_baseline']['swap_out_pages']}"
    )
    print(
        f"fsync 4 KiB: median {report['fsync']['median_ms']:.2f} ms, "
        f"p95 {report['fsync']['p95_ms']:.2f} ms"
    )
    for check in report["checks"]:
        print(f"  [{check['status'].upper():4}] {check['name']}: {check['detail']}")
    print(f"status: {report['status']}")
    print(f"report: {output}")
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
