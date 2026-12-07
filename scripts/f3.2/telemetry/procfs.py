"""Bounded Linux /proc and /sys readers for role-local telemetry.

All readers accept an optional filesystem root so unit tests can use fixtures.
Production callers use ``Path("/")``.  The module does not call Docker, sudo or
any network service.
"""

from __future__ import annotations

import os
import re
import resource
from pathlib import Path
from typing import Iterable

CPU_FIELDS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")
PRESSURE_FIELDS = ("avg10", "avg60", "avg300", "total")
IFACE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,31}$")
NIC_STATS = (
    "rx_bytes",
    "rx_packets",
    "rx_errors",
    "rx_dropped",
    "tx_bytes",
    "tx_packets",
    "tx_errors",
    "tx_dropped",
    "multicast",
)
VMSTAT_KEEP = (
    "pswpin",
    "pswpout",
    "pgfault",
    "pgmajfault",
    "pgscan_direct",
    "pgsteal_direct",
)
MEMINFO_KEEP = (
    "MemTotal",
    "MemFree",
    "MemAvailable",
    "Buffers",
    "Cached",
    "SwapCached",
    "SwapTotal",
    "SwapFree",
    "Dirty",
    "Writeback",
    "AnonPages",
    "Mapped",
    "Shmem",
    "Slab",
    "SReclaimable",
    "SUnreclaim",
    "KernelStack",
    "PageTables",
    "CommitLimit",
    "Committed_AS",
)

try:
    USER_HZ = int(os.sysconf("SC_CLK_TCK"))
except (AttributeError, OSError, ValueError):
    USER_HZ = 100


def _read_text(root: Path, relative: str, limit: int = 256 * 1024) -> str:
    path = Path(root) / relative
    with path.open("r", encoding="utf-8", errors="replace") as source:
        return source.read(limit + 1)[:limit]


def parse_cpu_times(text: str) -> dict[str, int]:
    for line in text.splitlines():
        fields = line.split()
        if fields and fields[0] == "cpu":
            values = {}
            for name, raw in zip(CPU_FIELDS, fields[1:]):
                try:
                    values[name] = int(raw)
                except ValueError:
                    values[name] = 0
            for name in CPU_FIELDS:
                values.setdefault(name, 0)
            return values
    raise ValueError("missing aggregate cpu line")


def read_cpu_times(root: Path = Path("/")) -> dict[str, int]:
    return parse_cpu_times(_read_text(root, "proc/stat"))


def parse_vmstat(text: str) -> dict[str, int]:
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


def read_vmstat(root: Path = Path("/")) -> dict[str, int]:
    return parse_vmstat(_read_text(root, "proc/vmstat"))


def parse_meminfo(text: str) -> dict[str, int]:
    values: dict[str, int] = {}
    for line in text.splitlines():
        if ":" not in line:
            continue
        key, raw = line.split(":", 1)
        parts = raw.split()
        if not parts:
            continue
        try:
            values[key] = int(parts[0]) * 1024
        except ValueError:
            continue
    return values


def read_meminfo(root: Path = Path("/")) -> dict[str, int]:
    return parse_meminfo(_read_text(root, "proc/meminfo"))


def read_loadavg(root: Path = Path("/")) -> dict[str, float]:
    parts = _read_text(root, "proc/loadavg").split()
    if len(parts) < 3:
        raise ValueError("invalid loadavg")
    return {"load1": float(parts[0]), "load5": float(parts[1]), "load15": float(parts[2])}


def read_uptime(root: Path = Path("/")) -> float:
    parts = _read_text(root, "proc/uptime").split()
    if not parts:
        raise ValueError("invalid uptime")
    return float(parts[0])


def parse_pressure(text: str) -> dict[str, dict[str, float]]:
    result: dict[str, dict[str, float]] = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 2 or parts[0] not in ("some", "full"):
            continue
        values: dict[str, float] = {}
        for item in parts[1:]:
            if "=" not in item:
                continue
            key, raw = item.split("=", 1)
            if key not in PRESSURE_FIELDS:
                continue
            try:
                values[key] = float(raw)
            except ValueError:
                continue
        if values:
            result[parts[0]] = values
    return result


def read_pressure(root: Path = Path("/"), resource_name: str = "cpu") -> dict[str, dict[str, float]]:
    if resource_name not in ("cpu", "memory", "io", "irq"):
        raise ValueError("invalid pressure resource")
    return parse_pressure(_read_text(root, f"proc/pressure/{resource_name}"))


def read_fd_limits() -> dict[str, int]:
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    return {
        "soft": -1 if soft == resource.RLIM_INFINITY else int(soft),
        "hard": -1 if hard == resource.RLIM_INFINITY else int(hard),
    }


def read_file_nr(root: Path = Path("/")) -> dict[str, int]:
    parts = _read_text(root, "proc/sys/fs/file-nr").split()
    if len(parts) < 3:
        raise ValueError("invalid file-nr")
    return {"allocated": int(parts[0]), "free": int(parts[1]), "max": int(parts[2])}


def count_open_fds(pid: int | None = None) -> int:
    target = os.getpid() if pid is None else int(pid)
    if target < 1:
        raise ValueError("invalid pid")
    return len(os.listdir(f"/proc/{target}/fd"))


def _int_file(path: Path) -> int | None:
    try:
        return int(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return None


def _nic_stats(base: Path) -> dict[str, int]:
    values: dict[str, int] = {}
    for name in NIC_STATS:
        value = _int_file(base / "statistics" / name)
        if value is not None:
            values[name] = value
    return values


def read_nics(
    root: Path = Path("/"),
    names: Iterable[str] | None = None,
    max_nics: int = 8,
) -> list[dict]:
    """Read selected NIC counters.  Interface names stay internal; aliases only."""

    if max_nics < 1 or max_nics > 64:
        raise ValueError("max_nics must be in 1..64")
    sys_net = Path(root) / "sys/class/net"
    if sys_net.is_dir():
        available = sorted(entry.name for entry in sys_net.iterdir() if entry.is_dir())
        fallback = False
    else:
        net_dev = parse_net_dev(_read_text(root, "proc/net/dev"))
        available = sorted(net_dev)
        fallback = True
    if names is None:
        selected = [name for name in available if name != "lo"][:max_nics]
    else:
        selected = []
        for name in names:
            if not IFACE.fullmatch(name):
                raise ValueError("invalid interface name")
            if name not in available:
                raise ValueError("interface not present")
            if name not in selected:
                selected.append(name)
        if len(selected) > max_nics:
            raise ValueError("too many interfaces")
    result: list[dict] = []
    for index, name in enumerate(selected):
        if fallback:
            record = {"name": name, "stats": {}}
            net_dev = parse_net_dev(_read_text(root, "proc/net/dev"))
            record["stats"] = net_dev.get(name, {})
        else:
            base = sys_net / name
            record = {
                "name": name,
                "stats": _nic_stats(base),
                "operstate": _read_text(root, f"sys/class/net/{name}/operstate").strip()
                if (base / "operstate").is_file()
                else None,
                "mtu": _int_file(base / "mtu"),
                "speed_mbps": _int_file(base / "speed"),
            }
        record["alias"] = f"nic{index}"
        result.append(record)
    return result


def parse_net_dev(text: str) -> dict[str, dict[str, int]]:
    result: dict[str, dict[str, int]] = {}
    for line in text.splitlines():
        if ":" not in line:
            continue
        name, raw = line.split(":", 1)
        name = name.strip()
        if not name or not IFACE.fullmatch(name):
            continue
        parts = raw.split()
        if len(parts) < 16:
            continue
        keys = (
            "rx_bytes",
            "rx_packets",
            "rx_errors",
            "rx_dropped",
            "rx_fifo",
            "rx_frame",
            "rx_compressed",
            "rx_multicast",
            "tx_bytes",
            "tx_packets",
            "tx_errors",
            "tx_dropped",
            "tx_fifo",
            "tx_collisions",
            "tx_carrier",
            "tx_compressed",
        )
        values: dict[str, int] = {}
        for key, raw_value in zip(keys, parts[:16]):
            try:
                values[key] = int(raw_value)
            except ValueError:
                continue
        result[name] = values
    return result


DISK_STATS = (
    "reads_completed",
    "reads_merged",
    "sectors_read",
    "read_ms",
    "writes_completed",
    "writes_merged",
    "sectors_written",
    "write_ms",
    "in_flight",
    "io_ms",
    "weighted_io_ms",
)


def read_diskstats(
    root: Path = Path("/"), names: Iterable[str] | None = None, max_devices: int = 8
) -> list[dict]:
    """Read block-device counters with synthetic aliases; no device names escape."""

    text = _read_text(root, "proc/diskstats")
    entries: list[tuple[str, dict[str, int]]] = []
    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 14:
            continue
        name = parts[2]
        if name.startswith(("loop", "ram", "dm-", "sr")):
            continue
        values: dict[str, int] = {}
        for key, raw in zip(DISK_STATS, parts[3:14]):
            try:
                values[key] = int(raw)
            except ValueError:
                continue
        entries.append((name, values))
    if names is not None:
        wanted = list(names)
        lookup = dict(entries)
        selected = [(name, lookup[name]) for name in wanted if name in lookup]
    else:
        selected = entries[:max_devices]
    return [
        {"name": name, "alias": f"disk{index}", "stats": values}
        for index, (name, values) in enumerate(selected[:max_devices])
    ]
