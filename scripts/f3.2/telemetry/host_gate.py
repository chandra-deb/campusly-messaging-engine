#!/usr/bin/env python3
"""Role-aware host qualification gate for F3.2 guests.

The gate reuses the frozen F3.1 fact collectors (CPU, memory, disk, fsync,
idle baseline, Docker) without editing them, then applies role-specific cgroup
and limit checks.  Docker is optional: a generator or a non-Compose role host
is never failed merely because the Docker CLI is absent.

Output contains no hostname, IP, cgroup path or credential.  Run it before a
trial and preserve the JSON with the run evidence.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import sys
import time
from pathlib import Path
from typing import Any

import cgroup
import compat
import procfs
import schema

ROLE_POLICIES: dict[str, dict[str, Any]] = {
    "generator": {
        "min_mem_gib": 1.0,
        "min_disk_gib": 2.0,
        "min_vcpus": 1.0,
        "min_nofile": 4096,
        "fsync": False,
        "docker": "auto",
    },
    "api": {
        "min_mem_gib": 1.5,
        "min_disk_gib": 4.0,
        "min_vcpus": 1.0,
        "min_nofile": 4096,
        "fsync": False,
        "docker": "auto",
    },
    "edge": {
        "min_mem_gib": 1.5,
        "min_disk_gib": 4.0,
        "min_vcpus": 1.0,
        "min_nofile": 4096,
        "fsync": False,
        "docker": "auto",
    },
    "postgres": {
        "min_mem_gib": 3.0,
        "min_disk_gib": 8.0,
        "min_vcpus": 2.0,
        "min_nofile": 4096,
        "fsync": True,
        "docker": "auto",
    },
    "redis": {
        "min_mem_gib": 0.75,
        "min_disk_gib": 2.0,
        "min_vcpus": 1.0,
        "min_nofile": 4096,
        "fsync": False,
        "docker": "auto",
    },
    "ingress": {
        "min_mem_gib": 0.5,
        "min_disk_gib": 1.0,
        "min_vcpus": 1.0,
        "min_nofile": 2048,
        "fsync": False,
        "docker": "auto",
    },
    "observer": {
        "min_mem_gib": 0.5,
        "min_disk_gib": 1.0,
        "min_vcpus": 1.0,
        "min_nofile": 2048,
        "fsync": False,
        "docker": "auto",
    },
}
GENERIC_POLICY = {
    "min_mem_gib": 1.0,
    "min_disk_gib": 2.0,
    "min_vcpus": 1.0,
    "min_nofile": 2048,
    "fsync": False,
    "docker": "auto",
}


def _status(checks: list[dict[str, str]]) -> str:
    if any(check["status"] == "fail" for check in checks):
        return "FAIL"
    if any(check["status"] == "warn" for check in checks):
        return "WARN"
    return "PASS"


def _add(checks: list[dict[str, str]], name: str, status: str, detail: str) -> None:
    checks.append({"name": name, "status": status, "detail": detail})


def _pressure_avg10(facts: dict[str, Any], resource: str) -> float | None:
    pressure = (facts.get("pressure") or {}).get(resource) or {}
    value = (pressure.get("some") or {}).get("avg10")
    return float(value) if value is not None else None


def _cgroup_avg10(state: dict[str, Any], resource: str) -> float | None:
    pressure = (state.get(f"{resource}_pressure") or {}).get("some") or {}
    value = pressure.get("avg10")
    return float(value) if value is not None else None


def evaluate(report: dict[str, Any], policy: dict[str, Any]) -> list[dict[str, str]]:
    checks: list[dict[str, str]] = []
    facts = report["facts"]
    baseline = report["idle_baseline"]
    if report.get("idle_error"):
        _add(checks, "idle_baseline", "fail", "idle baseline collection failed")
    else:
        _add(checks, "idle_baseline", "pass", f"{baseline['seconds']}s sampled")

    available_gib = facts.get("memory", {}).get("MemAvailable", 0) / 1024**3
    if available_gib < policy["min_mem_gib"]:
        _add(
            checks,
            "memory",
            "fail",
            f"{available_gib:.1f} GiB available < {policy['min_mem_gib']:.1f} GiB",
        )
    elif available_gib < 2 * policy["min_mem_gib"]:
        _add(checks, "memory", "warn", f"{available_gib:.1f} GiB available")
    else:
        _add(checks, "memory", "pass", f"{available_gib:.1f} GiB available")

    disk = facts.get("disk")
    if not disk:
        _add(checks, "disk", "fail", "could not stat the working/data path")
    else:
        free_gib = disk["free_bytes"] / 1024**3
        if free_gib < policy["min_disk_gib"]:
            _add(
                checks,
                "disk",
                "fail",
                f"{free_gib:.1f} GiB free < {policy['min_disk_gib']:.1f} GiB",
            )
        elif free_gib < 2 * policy["min_disk_gib"]:
            _add(checks, "disk", "warn", f"{free_gib:.1f} GiB free")
        else:
            _add(checks, "disk", "pass", f"{free_gib:.1f} GiB free")

    steal = baseline["steal_percent_mean"]
    if steal > 1.0:
        _add(checks, "cpu_steal", "fail", f"mean steal {steal:.2f}% > 1.00%")
    elif steal > 0.2:
        _add(checks, "cpu_steal", "warn", f"mean steal {steal:.2f}%")
    else:
        _add(checks, "cpu_steal", "pass", f"mean steal {steal:.2f}%")

    logical = max(1, facts.get("logical_cpus") or 1)
    load_per_cpu = baseline["load1_mean"] / logical
    if load_per_cpu > 0.5:
        _add(checks, "idle_load", "fail", f"load1/core {load_per_cpu:.2f} > 0.50")
    elif load_per_cpu > 0.25:
        _add(checks, "idle_load", "warn", f"load1/core {load_per_cpu:.2f}")
    else:
        _add(checks, "idle_load", "pass", f"load1/core {load_per_cpu:.2f}")

    busy = baseline["busy_percent_mean"]
    if busy > 10.0:
        _add(checks, "idle_cpu", "fail", f"mean busy {busy:.1f}% > 10.0%")
    elif busy > 5.0:
        _add(checks, "idle_cpu", "warn", f"mean busy {busy:.1f}%")
    else:
        _add(checks, "idle_cpu", "pass", f"mean busy {busy:.1f}%")

    if baseline["swap_in_pages"] or baseline["swap_out_pages"]:
        _add(
            checks,
            "swap",
            "fail",
            f"swap activity in {baseline['seconds']}s: "
            f"in={baseline['swap_in_pages']} out={baseline['swap_out_pages']}",
        )
    else:
        _add(checks, "swap", "pass", "no swap activity during the idle baseline")

    if policy["fsync"]:
        fsync = facts.get("fsync")
        if not fsync:
            _add(checks, "fsync", "fail", "fsync probe did not run")
        elif fsync["median_ms"] > 10.0:
            _add(checks, "fsync", "fail", f"median {fsync['median_ms']:.2f} ms > 10.00 ms")
        elif fsync["median_ms"] > 2.0:
            _add(checks, "fsync", "warn", f"median {fsync['median_ms']:.2f} ms")
        else:
            _add(checks, "fsync", "pass", f"median {fsync['median_ms']:.2f} ms")
    else:
        _add(checks, "fsync", "skip", "not requested for this role")

    cgroup_start = facts.get("cgroup_start") or {}
    cgroup_end = facts.get("cgroup_end") or {}
    cgroup_errors = (cgroup_start.get("errors") or []) + (cgroup_end.get("errors") or [])
    if policy.get("no_cgroup"):
        _add(checks, "cgroup_v2", "skip", "cgroup collection disabled")
    elif not cgroup_start.get("v2"):
        _add(
            checks,
            "cgroup_v2",
            "fail" if policy.get("require_cgroup") else "warn",
            "cgroup v2 controllers not found",
        )
    elif cgroup_errors:
        _add(checks, "cgroup_v2", "warn", f"{len(cgroup_errors)} cgroup read/parse errors")
    else:
        _add(checks, "cgroup_v2", "pass", "cgroup v2 readable")

    quota = None
    if cgroup_start.get("cpu_max"):
        quota = cgroup_start["cpu_max"].get("quota_usec")
        period = cgroup_start["cpu_max"].get("period_usec") or 100000
        quota_vcpus = None if quota is None else quota / period
    else:
        quota_vcpus = None
    allocated = quota_vcpus if quota_vcpus is not None else float(
        facts.get("affinity_cpus") or facts.get("logical_cpus") or 1
    )
    if allocated < policy["min_vcpus"]:
        _add(
            checks,
            "allocated_cpu",
            "fail",
            f"{allocated:.2f} vCPU < {policy['min_vcpus']:.2f} vCPU",
        )
    elif allocated < 2 * policy["min_vcpus"]:
        _add(checks, "allocated_cpu", "warn", f"{allocated:.2f} vCPU allocated")
    else:
        _add(checks, "allocated_cpu", "pass", f"{allocated:.2f} vCPU allocated")

    memory_max = cgroup_end.get("memory_max")
    if cgroup_end.get("memory_max_present") and memory_max is not None:
        max_gib = memory_max / 1024**3
        if max_gib < policy["min_mem_gib"]:
            _add(
                checks,
                "memory_limit",
                "fail",
                f"{max_gib:.2f} GiB cgroup limit < {policy['min_mem_gib']:.2f} GiB",
            )
        else:
            _add(checks, "memory_limit", "pass", f"{max_gib:.2f} GiB cgroup limit")
        current = cgroup_end.get("memory_current")
        if current is not None and memory_max > 0:
            ratio = current / memory_max
            if ratio >= 0.95:
                _add(checks, "memory_headroom", "fail", f"cgroup memory {100 * ratio:.1f}% used")
            elif ratio >= 0.85:
                _add(checks, "memory_headroom", "warn", f"cgroup memory {100 * ratio:.1f}% used")
            else:
                _add(checks, "memory_headroom", "pass", f"cgroup memory {100 * ratio:.1f}% used")
    elif cgroup_end.get("memory_max_present"):
        _add(checks, "memory_limit", "pass", "cgroup memory limit is unlimited")
    else:
        _add(checks, "memory_limit", "skip", "no cgroup memory limit")

    start_events = cgroup_start.get("memory_events") or {}
    end_events = cgroup_end.get("memory_events") or {}
    oom_kill = max(int(start_events.get("oom_kill", 0)), int(end_events.get("oom_kill", 0)))
    oom = max(int(start_events.get("oom", 0)), int(end_events.get("oom", 0)))
    if oom_kill:
        _add(checks, "cgroup_oom", "fail", f"oom_kill={oom_kill}")
    elif oom:
        _add(checks, "cgroup_oom", "warn", f"oom={oom}")
    elif cgroup_end.get("v2"):
        _add(checks, "cgroup_oom", "pass", "no cgroup OOM events")
    else:
        _add(checks, "cgroup_oom", "skip", "cgroup v2 not available")

    start_cpu = cgroup_start.get("cpu_stat") or {}
    end_cpu = cgroup_end.get("cpu_stat") or {}
    period_delta = int(end_cpu.get("nr_periods", 0)) - int(start_cpu.get("nr_periods", 0))
    throttled_delta = int(end_cpu.get("nr_throttled", 0)) - int(start_cpu.get("nr_throttled", 0))
    if period_delta > 0 and throttled_delta > 0:
        ratio = throttled_delta / period_delta
        if ratio > 0.05:
            _add(
                checks,
                "cpu_throttle",
                "fail",
                f"{100 * ratio:.2f}% periods throttled",
            )
        elif ratio > 0.005:
            _add(checks, "cpu_throttle", "warn", f"{100 * ratio:.2f}% periods throttled")
        else:
            _add(checks, "cpu_throttle", "pass", f"{100 * ratio:.2f}% periods throttled")
    elif period_delta > 0:
        _add(checks, "cpu_throttle", "pass", "no CPU throttling in the idle window")
    else:
        _add(checks, "cpu_throttle", "skip", "no cgroup CPU periods observed")

    pressure_sources = (
        ("cpu", 5.0, 1.0),
        ("memory", 2.0, 0.5),
        ("io", 5.0, 1.0),
    )
    for resource, fail_at, warn_at in pressure_sources:
        value = _pressure_avg10(facts, resource)
        if value is None:
            value = _cgroup_avg10(cgroup_end, resource)
        if value is None:
            _add(checks, f"pressure_{resource}", "skip", "pressure data unavailable")
        elif value > fail_at:
            _add(
                checks,
                f"pressure_{resource}",
                "fail",
                f"some avg10 {value:.2f}% > {fail_at:.2f}%",
            )
        elif value > warn_at:
            _add(checks, f"pressure_{resource}", "warn", f"some avg10 {value:.2f}%")
        else:
            _add(checks, f"pressure_{resource}", "pass", f"some avg10 {value:.2f}%")

    pids_current = cgroup_end.get("pids_current")
    pids_max = cgroup_end.get("pids_max")
    if cgroup_end.get("pids_max_present") and pids_max is not None and pids_current is not None:
        ratio = pids_current / pids_max if pids_max else 0
        if ratio >= 0.95:
            _add(checks, "pids", "fail", f"{pids_current}/{pids_max} pids")
        elif ratio >= 0.85:
            _add(checks, "pids", "warn", f"{pids_current}/{pids_max} pids")
        else:
            _add(checks, "pids", "pass", f"{pids_current}/{pids_max} pids")
    else:
        _add(checks, "pids", "skip", "no finite cgroup pids limit")

    ulimit_soft = facts.get("ulimit_nofile", [-1, -1])[0]
    if ulimit_soft != -1 and ulimit_soft < policy["min_nofile"]:
        _add(checks, "fd_limit", "fail", f"nofile {ulimit_soft} < {policy['min_nofile']}")
    else:
        _add(checks, "fd_limit", "pass", f"nofile {ulimit_soft}")
    file_nr = facts.get("file_nr") or {}
    if file_nr.get("max"):
        available_fds = max(0, file_nr["max"] - file_nr.get("allocated", 0))
        free_ratio = available_fds / file_nr["max"]
        if free_ratio < 0.05:
            _add(checks, "system_fds", "fail", f"{100 * free_ratio:.1f}% system FDs free")
        elif free_ratio < 0.10:
            _add(checks, "system_fds", "warn", f"{100 * free_ratio:.1f}% system FDs free")
        else:
            _add(checks, "system_fds", "pass", f"{100 * free_ratio:.1f}% system FDs free")
    else:
        _add(checks, "system_fds", "skip", "file-nr unavailable")

    drift = report.get("clock", {}).get("wall_mono_offset_drift_ns")
    if drift is None:
        _add(checks, "clock", "fail", "clock anchors are missing")
    elif abs(drift) > 1_000_000_000:
        _add(checks, "clock", "fail", f"wall-minus-mono drift {drift / 1e6:.1f} ms")
    elif abs(drift) > 100_000_000:
        _add(checks, "clock", "warn", f"wall-minus-mono drift {drift / 1e6:.1f} ms")
    else:
        _add(checks, "clock", "pass", f"wall-minus-mono drift {drift / 1e6:.3f} ms")

    docker = facts.get("docker")
    mode = policy.get("docker", "auto")
    if mode == "skip":
        _add(checks, "docker", "skip", "Docker checks disabled")
    elif not docker or not docker.get("docker"):
        if mode == "require":
            _add(checks, "docker", "fail", "Docker CLI not found")
        else:
            _add(checks, "docker", "skip", "Docker CLI not found (optional for this role)")
    elif not docker.get("server_version"):
        if mode == "require":
            _add(checks, "docker", "fail", "Docker daemon is not reachable")
        else:
            _add(checks, "docker", "warn", "Docker CLI found but daemon is not reachable")
    else:
        _add(
            checks,
            "docker",
            "pass",
            f"server {docker['server_version']}, compose {docker.get('compose') or 'unavailable'}",
        )
    return checks


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--role", required=True)
    parser.add_argument("--clock-domain", required=True)
    parser.add_argument("--host-alias")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--fsync-count", type=int, default=100)
    parser.add_argument("--fsync-path", type=Path)
    parser.add_argument("--data-path", type=Path)
    parser.add_argument("--cgroup-root", type=Path, default=Path("/sys/fs/cgroup"))
    parser.add_argument("--cgroup-path")
    parser.add_argument("--cgroup-pid", type=int)
    parser.add_argument("--no-cgroup", action="store_true")
    parser.add_argument("--require-cgroup", action="store_true")
    parser.add_argument("--docker", choices=("auto", "require", "skip"), default="auto")
    parser.add_argument("--fsync", dest="fsync", action="store_true", default=None)
    parser.add_argument("--no-fsync", dest="fsync", action="store_false")
    parser.add_argument("--min-mem-gib", type=float)
    parser.add_argument("--min-disk-gib", type=float)
    parser.add_argument("--min-vcpus", type=float)
    parser.add_argument("--min-nofile", type=int)
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--quiet", action="store_true")
    return parser


def policy_for(args: argparse.Namespace) -> dict[str, Any]:
    policy = dict(ROLE_POLICIES.get(args.role, GENERIC_POLICY))
    if args.min_mem_gib is not None:
        policy["min_mem_gib"] = args.min_mem_gib
    if args.min_disk_gib is not None:
        policy["min_disk_gib"] = args.min_disk_gib
    if args.min_vcpus is not None:
        policy["min_vcpus"] = args.min_vcpus
    if args.min_nofile is not None:
        policy["min_nofile"] = args.min_nofile
    if args.fsync is not None:
        policy["fsync"] = args.fsync
    policy["docker"] = args.docker
    policy["no_cgroup"] = args.no_cgroup
    policy["require_cgroup"] = args.require_cgroup
    return policy


def _strip_path(value: dict[str, Any] | None, label: str) -> dict[str, Any] | None:
    if value is None:
        return None
    cleaned = {key: item for key, item in value.items() if key != "path"}
    cleaned["scope"] = label
    return cleaned


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not schema.SAFE_SOURCE.fullmatch(args.role):
        parser.error("--role must be a short safe token")
    try:
        schema.validate_clock_domain(args.clock_domain)
        if args.host_alias:
            schema.validate_alias(args.host_alias, "host alias")
    except ValueError as exc:
        parser.error(str(exc))
    if not 1 <= args.seconds <= 600:
        parser.error("--seconds must be in 1..600")
    if not 10 <= args.fsync_count <= 1000:
        parser.error("--fsync-count must be in 10..1000")
    if args.cgroup_path and args.cgroup_pid:
        parser.error("choose --cgroup-path or --cgroup-pid, not both")
    if args.no_cgroup and (args.cgroup_path or args.cgroup_pid):
        parser.error("--no-cgroup cannot be combined with a cgroup selector")
    if args.no_cgroup and args.require_cgroup:
        parser.error("--require-cgroup cannot be combined with --no-cgroup")
    policy = policy_for(args)
    if policy["min_mem_gib"] <= 0 or policy["min_disk_gib"] <= 0 or policy["min_vcpus"] <= 0:
        parser.error("resource floors must be positive")
    if policy["min_nofile"] < 1:
        parser.error("--min-nofile must be positive")

    hostq = compat.host_qualify()
    started = time.time()
    bracket = schema.Bracket.open(args.clock_domain)
    facts: dict[str, Any] = {
        "logical_cpus": os.cpu_count(),
        "affinity_cpus": len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count(),
        "ulimit_nofile": list(hostq.resource.getrlimit(hostq.resource.RLIMIT_NOFILE)),
        "pressure": {},
        "cgroup_start": {},
        "cgroup_end": {},
        "docker": None,
        "fsync": None,
        "disk": None,
    }
    try:
        facts["cpu"] = hostq._cpu_facts()
    except (OSError, ValueError):
        facts["cpu"] = {"model": [], "logical_cpus": os.cpu_count()}
    try:
        facts["memory"] = hostq._meminfo()
    except (OSError, ValueError):
        facts["memory"] = {}
    data_path = args.data_path or Path.cwd()
    facts["disk"] = _strip_path(hostq._disk(str(data_path)), "data")
    for resource_name in ("cpu", "memory", "io"):
        try:
            facts["pressure"][resource_name] = procfs.read_pressure(resource_name=resource_name)
        except (OSError, ValueError):
            facts["pressure"][resource_name] = {}
    try:
        facts["file_nr"] = procfs.read_file_nr()
    except (OSError, ValueError):
        facts["file_nr"] = {}
    cgroup_reader: cgroup.Cgroup | None = None
    if not args.no_cgroup:
        try:
            cgroup_reader = cgroup.Cgroup(
                root=args.cgroup_root, path=args.cgroup_path, pid=args.cgroup_pid
            )
            facts["cgroup_start"] = cgroup_reader.read_state()
        except cgroup.CgroupError as exc:
            facts["cgroup_start"] = {"v2": False, "errors": [schema.error("cgroup", exc.category)]}
    if args.docker != "skip":
        try:
            facts["docker"] = hostq._docker_facts()
            if facts["docker"] and facts["docker"].get("info"):
                facts["docker"]["info"].pop("DockerRootDir", None)
        except (OSError, ValueError):
            facts["docker"] = None
    if policy["fsync"]:
        fsync_path = args.fsync_path or args.data_path or Path.cwd()
        try:
            facts["fsync"] = hostq._fsync_probe(str(fsync_path), args.fsync_count)
            facts["fsync"] = _strip_path(facts["fsync"], "fsync")
        except OSError:
            facts["fsync"] = None
    try:
        idle = hostq._idle_baseline(args.seconds)
        idle_error = False
    except (OSError, ValueError):
        idle_error = True
        idle = {
            "seconds": args.seconds,
            "load1_mean": 0.0,
            "load1_max": 0.0,
            "busy_percent_mean": 0.0,
            "steal_percent_mean": 0.0,
            "steal_percent_max": 0.0,
            "swap_in_pages": 0,
            "swap_out_pages": 0,
            "samples": [],
        }
    if cgroup_reader is not None:
        try:
            facts["cgroup_end"] = cgroup_reader.read_state()
        except cgroup.CgroupError as exc:
            facts["cgroup_end"] = {"v2": False, "errors": [schema.error("cgroup", exc.category)]}
    bracket.close()
    clock = bracket.fields()
    clock["duration_ns"] = bracket.cost_ns
    clock["wall_mono_offset_drift_ns"] = (
        clock["wall_mono_offset_end_ns"] - clock["wall_mono_offset_start_ns"]
    )
    report = {
        "schema": schema.SCHEMA,
        "type": "host_gate",
        "role": args.role,
        "clock_domain": args.clock_domain,
        "host_alias": args.host_alias or args.role,
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started)),
        "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "policy": policy,
        "clock": clock,
        "facts": facts,
        "idle_baseline": idle,
        "idle_error": idle_error,
    }
    checks = evaluate(report, policy)
    report["checks"] = checks
    report["status"] = _status(checks)
    if args.output:
        try:
            schema.write_json_atomic(args.output, report)
        except OSError:
            print("host gate: cannot write output", file=sys.stderr)
            return 2
    else:
        print(json.dumps(report, indent=2, sort_keys=True))
    if not args.quiet and args.output:
        print(
            f"host gate: role={args.role} clock_domain={args.clock_domain} "
            f"status={report['status']} checks={len(checks)} out={args.output}"
        )
        for check in checks:
            print(f"  [{check['status'].upper():4}] {check['name']}: {check['detail']}")
    if report["status"] == "FAIL":
        return 1
    if args.strict and report["status"] == "WARN":
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
