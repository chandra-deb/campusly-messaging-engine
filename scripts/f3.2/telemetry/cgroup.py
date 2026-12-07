"""cgroup v2 reader for CPU, throttle, memory, OOM, pids and pressure.

The reader never uses Docker and never prints a cgroup path.  A role process can
be selected by explicit cgroup path (relative to the cgroup mount) or by PID;
the default is the collector's own cgroup.  Resolved paths are confined to the
mount root, so ``..`` or a symlink cannot read an unrelated host path.

An optional operator-chosen container alias is copied onto every metric label,
so one collector can sample several containers without exposing a Docker name.
Optional kernel files (``cpu.pressure`` and ``memory.pressure``) are reported
once when the kernel omits them or refuses reads (``psi=0``) and are then
skipped for the rest of the run.
"""

from __future__ import annotations

import errno
import os
from pathlib import Path
from typing import Any, Callable

from schema import SAFE_SOURCE, error, metric

# These kernel files are genuinely optional for the lab kernels we run on.
# A kernel built without PSI support omits ``cpu.pressure`` and
# ``memory.pressure`` entirely; treating that as a per-sample error would
# flood every record with a condition that can never change.
OPTIONAL_FILES = frozenset({"cpu.pressure", "memory.pressure"})

MEMORY_STAT_BYTES = frozenset(
    {
        "anon",
        "file",
        "kernel",
        "kernel_stack",
        "slab",
        "sock",
        "shmem",
        "file_mapped",
        "file_dirty",
        "file_writeback",
        "anon_thp",
        "file_thp",
        "shmem_thp",
        "inactive_anon",
        "active_anon",
        "inactive_file",
        "active_file",
        "unevictable",
        "percpu",
        "pagetables",
        "sec_pagetables",
        "slab_reclaimable",
        "slab_unreclaimable",
        "swapcached",
        "zswap",
        "zswapped",
        "zswap_incomp",
        "vmalloc",
    }
)
MEMORY_STAT_COUNTERS = frozenset(
    {
        "pgfault",
        "pgmajfault",
        "pgscan",
        "pgsteal",
        "pgactivate",
        "pgdeactivate",
        "pgrefill",
        "pgscan_direct",
        "pgscan_kswapd",
        "pgscan_khugepaged",
        "pgscan_proactive",
        "pgsteal_direct",
        "pgsteal_kswapd",
        "pgsteal_khugepaged",
        "pgsteal_proactive",
        "pgdemote_direct",
        "pgdemote_kswapd",
        "pgdemote_khugepaged",
        "pgdemote_proactive",
        "pglazyfree",
        "pglazyfreed",
        "pgpromote_success",
        "pswpin",
        "pswpout",
        "swpin_zero",
        "swpout_zero",
        "zswpin",
        "zswpout",
        "zswpwb",
        "thp_swpout",
        "thp_swpout_fallback",
        "thp_fault_alloc",
        "thp_collapse_alloc",
        "numa_hint_faults",
        "numa_pages_migrated",
        "numa_pte_updates",
        "workingset_refault_anon",
        "workingset_refault_file",
        "workingset_activate_anon",
        "workingset_activate_file",
        "workingset_restore_anon",
        "workingset_restore_file",
        "workingset_nodereclaim",
    }
)


class CgroupError(Exception):
    """A sanitized cgroup setup failure category."""

    def __init__(self, category: str) -> None:
        super().__init__(category)
        self.category = category


def parse_key_values(text: str) -> dict[str, int]:
    values: dict[str, int] = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) != 2:
            continue
        try:
            values[parts[0]] = int(parts[1])
        except ValueError:
            continue
    return values


def parse_cpu_max(text: str) -> tuple[int | None, int]:
    parts = text.split()
    if not parts:
        raise ValueError("empty cpu.max")
    quota = None if parts[0] == "max" else int(parts[0])
    period = int(parts[1]) if len(parts) > 1 else 100000
    if period <= 0:
        raise ValueError("invalid cpu.max period")
    if quota is not None and quota < 0:
        raise ValueError("invalid cpu.max quota")
    return quota, period


def parse_limit(text: str) -> int | None:
    value = text.strip()
    if value == "max":
        return None
    parsed = int(value)
    if parsed < 0:
        raise ValueError("negative limit")
    return parsed


def parse_pressure_file(text: str) -> dict[str, dict[str, float]]:
    from procfs import parse_pressure

    return parse_pressure(text)


def _cgroup_path(pid: int | None) -> str:
    target = os.getpid() if pid is None else int(pid)
    if target < 1:
        raise CgroupError("cgroup_invalid_pid")
    try:
        text = Path(f"/proc/{target}/cgroup").read_text(encoding="utf-8")
    except OSError:
        raise CgroupError("cgroup_proc_unreadable") from None
    for line in text.splitlines():
        parts = line.split(":", 2)
        if len(parts) == 3 and parts[0] == "0" and parts[1] == "":
            return parts[2]
    raise CgroupError("cgroup_v2_missing")


class Cgroup:
    def __init__(
        self,
        root: Path = Path("/sys/fs/cgroup"),
        path: str | None = None,
        pid: int | None = None,
        container: str | None = None,
    ) -> None:
        if container is not None and (
            not isinstance(container, str) or not SAFE_SOURCE.fullmatch(container)
        ):
            raise CgroupError("cgroup_invalid_container")
        self.container = container
        # Optional files already known to be absent on this kernel.  They are
        # reported once and never read again, so a PSI-less kernel does not
        # add two errors to every one-second sample.
        self.missing_optional: set[str] = set()
        self.root = Path(root)
        if not self.root.is_dir():
            raise CgroupError("cgroup_mount_missing")
        if path is not None:
            if not isinstance(path, str) or "\x00" in path:
                raise CgroupError("cgroup_invalid_path")
            if any(part == ".." for part in Path(path).parts):
                raise CgroupError("cgroup_invalid_path")
            relative = path
            self.scope = "explicit"
        else:
            relative = _cgroup_path(pid)
            self.scope = "pid" if pid is not None else "self"
        resolved_root = self.root.resolve()
        candidate = resolved_root / relative.lstrip("/")
        try:
            resolved = candidate.resolve()
            resolved.relative_to(resolved_root)
        except (OSError, ValueError):
            raise CgroupError("cgroup_path_outside_mount") from None
        if not resolved.is_dir():
            raise CgroupError("cgroup_path_missing")
        self.directory = resolved
        self.v2 = (resolved_root / "cgroup.controllers").is_file()

    def _read(self, name: str, limit: int = 256 * 1024) -> str:
        with (self.directory / name).open("r", encoding="utf-8", errors="replace") as source:
            return source.read(limit + 1)[:limit]

    def _labels(self) -> dict[str, str]:
        labels = {"scope": self.scope}
        if self.container is not None:
            labels["container"] = self.container
        return labels

    def read_state(self) -> dict[str, Any]:
        errors: list[dict[str, Any]] = []
        if not self.v2:
            errors.append(error("cgroup", "cgroup_v2_missing", detail="cgroup.controllers"))
        state: dict[str, Any] = {
            "scope": self.scope,
            "v2": self.v2,
            "cpu_stat": {},
            "cpu_max": {},
            "cpu_pressure": {},
            "memory_current": None,
            "memory_max": None,
            "memory_max_present": (self.directory / "memory.max").is_file(),
            "memory_high": None,
            "memory_events": {},
            "memory_stat": {},
            "memory_pressure": {},
            "pids_current": None,
            "pids_max": None,
            "pids_max_present": (self.directory / "pids.max").is_file(),
            "errors": errors,
        }

        def read(name: str, parser: Callable[[str], Any]) -> Any:
            if name in self.missing_optional:
                return None
            try:
                return parser(self._read(name))
            except OSError as exc:
                # PSI files can be absent (no PSI kernel) or refuse reads with
                # EOPNOTSUPP/ENOTSUP (kernel booted with ``psi=0``).  Both are
                # permanent conditions for this mount, so cache the optional
                # file as missing after reporting it once.
                unsupported = exc.errno in (
                    errno.EOPNOTSUPP,
                    errno.ENOTSUP,
                    errno.ENOENT,
                )
                missing = isinstance(exc, FileNotFoundError) or (
                    name in OPTIONAL_FILES and unsupported
                )
                if missing:
                    if name in OPTIONAL_FILES:
                        self.missing_optional.add(name)
                    errors.append(error("cgroup", "cgroup_missing_file", detail=name))
                else:
                    errors.append(error("cgroup", "cgroup_read", detail=name))
            except ValueError:
                errors.append(error("cgroup", "cgroup_parse", detail=name))
            return None

        state["cpu_stat"] = read("cpu.stat", parse_key_values) or {}
        parsed_max = read("cpu.max", parse_cpu_max)
        if parsed_max:
            state["cpu_max"] = {"quota_usec": parsed_max[0], "period_usec": parsed_max[1]}
        state["cpu_pressure"] = read("cpu.pressure", parse_pressure_file) or {}
        state["memory_current"] = read("memory.current", parse_limit)
        state["memory_max"] = read("memory.max", parse_limit)
        state["memory_high"] = read("memory.high", parse_limit)
        state["memory_events"] = read("memory.events", parse_key_values) or {}
        state["memory_stat"] = read("memory.stat", parse_key_values) or {}
        state["memory_pressure"] = read("memory.pressure", parse_pressure_file) or {}
        state["pids_current"] = read("pids.current", parse_limit)
        state["pids_max"] = read("pids.max", parse_limit)
        return state

    def _pressure_metrics(
        self, source: str, prefix: str, pressure: dict[str, dict[str, float]]
    ) -> list[dict[str, Any]]:
        metrics: list[dict[str, Any]] = []
        labels = self._labels()
        for kind in ("some", "full"):
            values = pressure.get(kind, {})
            for field in ("avg10", "avg60", "avg300"):
                if field in values:
                    metrics.append(
                        metric(
                            source,
                            f"{prefix}_pressure_{kind}_{field}_percent",
                            values[field],
                            labels=labels,
                            unit="percent",
                        )
                    )
            if "total" in values:
                metrics.append(
                    metric(
                        source,
                        f"{prefix}_pressure_{kind}_usec_total",
                        int(values["total"]),
                        kind="counter",
                        labels=labels,
                        unit="usec",
                    )
                )
        return metrics

    def snapshot(self, state: dict[str, Any] | None = None) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        if state is None:
            state = self.read_state()
        labels = self._labels()
        metrics: list[dict[str, Any]] = []
        errors = list(state.get("errors", []))

        cpu_stat = state.get("cpu_stat") or {}
        for key, name in (
            ("usage_usec", "cgroup_cpu_usage_usec_total"),
            ("user_usec", "cgroup_cpu_user_usec_total"),
            ("system_usec", "cgroup_cpu_system_usec_total"),
            ("nr_periods", "cgroup_cpu_periods_total"),
            ("nr_throttled", "cgroup_cpu_throttled_periods_total"),
            ("throttled_usec", "cgroup_cpu_throttled_usec_total"),
        ):
            if key in cpu_stat:
                metrics.append(
                    metric("cgroup", name, int(cpu_stat[key]), kind="counter", labels=labels, unit="usec" if "usec" in key else "count")
                )
        cpu_max = state.get("cpu_max") or {}
        if "period_usec" in cpu_max and "quota_usec" in cpu_max:
            period = int(cpu_max["period_usec"])
            quota = cpu_max["quota_usec"]
            metrics.append(
                metric("cgroup", "cgroup_cpu_period_usec", period, labels=labels, unit="usec")
            )
            if quota is None:
                metrics.append(
                    metric("cgroup", "cgroup_cpu_quota_usec", -1, labels=labels, unit="usec")
                )
                metrics.append(metric("cgroup", "cgroup_cpu_quota_vcpus", -1.0, labels=labels))
            else:
                metrics.append(
                    metric("cgroup", "cgroup_cpu_quota_usec", int(quota), labels=labels, unit="usec")
                )
                metrics.append(
                    metric(
                        "cgroup",
                        "cgroup_cpu_quota_vcpus",
                        round(int(quota) / period, 6),
                        labels=labels,
                    )
                )
        metrics.extend(
            self._pressure_metrics("cgroup", "cgroup_cpu", state.get("cpu_pressure") or {})
        )

        current = state.get("memory_current")
        maximum = state.get("memory_max")
        high = state.get("memory_high")
        if current is not None:
            metrics.append(
                metric(
                    "cgroup",
                    "cgroup_memory_current_bytes",
                    int(current),
                    labels=labels,
                    unit="bytes",
                )
            )
        if maximum is not None:
            metrics.append(
                metric(
                    "cgroup",
                    "cgroup_memory_max_bytes",
                    int(maximum),
                    labels=labels,
                    unit="bytes",
                )
            )
            if current is not None and maximum > 0:
                available = max(0, int(maximum) - int(current))
                metrics.append(
                    metric(
                        "cgroup",
                        "cgroup_memory_available_bytes",
                        available,
                        labels=labels,
                        unit="bytes",
                    )
                )
                metrics.append(
                    metric(
                        "cgroup",
                        "cgroup_memory_used_percent",
                        round(100.0 * int(current) / int(maximum), 6),
                        labels=labels,
                        unit="percent",
                    )
                )
        elif state.get("memory_max_present"):
            metrics.append(
                metric("cgroup", "cgroup_memory_max_bytes", -1, labels=labels, unit="bytes")
            )
        if high is not None:
            metrics.append(
                metric("cgroup", "cgroup_memory_high_bytes", int(high), labels=labels, unit="bytes")
            )
        for key, value in sorted((state.get("memory_events") or {}).items()):
            if key not in ("low", "high", "max", "oom", "oom_kill", "oom_group_kill"):
                continue
            metrics.append(
                metric(
                    "cgroup",
                    f"cgroup_memory_events_{key}_total",
                    int(value),
                    kind="counter",
                    labels=labels,
                    unit="count",
                )
            )
        for key, value in sorted((state.get("memory_stat") or {}).items()):
            if key in MEMORY_STAT_BYTES:
                name = f"cgroup_memory_stat_{key}_bytes"
                unit = "bytes"
                kind = "gauge"
            elif key in MEMORY_STAT_COUNTERS:
                name = f"cgroup_memory_stat_{key}_total"
                unit = "count"
                kind = "counter"
            else:
                name = f"cgroup_memory_stat_{key}_value"
                unit = "unknown"
                kind = "gauge"
            metrics.append(
                metric("cgroup", name, int(value), kind=kind, labels=labels, unit=unit)
            )
        metrics.extend(
            self._pressure_metrics("cgroup", "cgroup_memory", state.get("memory_pressure") or {})
        )
        pids_current = state.get("pids_current")
        pids_max = state.get("pids_max")
        if pids_current is not None:
            metrics.append(
                metric("cgroup", "cgroup_pids_current", int(pids_current), labels=labels, unit="count")
            )
        if pids_max is not None:
            metrics.append(
                metric("cgroup", "cgroup_pids_max", int(pids_max), labels=labels, unit="count")
            )
        elif state.get("pids_max_present"):
            metrics.append(metric("cgroup", "cgroup_pids_max", -1, labels=labels, unit="count"))
        return metrics, errors
