#!/usr/bin/env python3
"""Collect role-local F3.2 resource and service telemetry as JSONL.

One invocation runs on one role host.  It samples the local cgroup v2, Linux
/proc and /sys counters, optional loopback Prometheus ops endpoints, and
optional loopback PostgreSQL/Redis counters.  It never opens a public service
port, never uses Docker, and never writes a credential to its output.

Every sample is one record with a paired wall/monotonic bracket and all of its
metrics.  Collection errors are records, not exceptions; malformed command-line
configuration is the only fatal error.
"""

from __future__ import annotations

import argparse
import os
import shutil
import signal
import sys
import threading
import time
from pathlib import Path
from types import ModuleType
from typing import Any, Callable

import cgroup
import procfs
import prometheus
import schema
import services
from schema import metric

ROLE = schema.SAFE_SOURCE
DURATION_MAX_S = 24 * 60 * 60
INTERVAL_MIN_S = 0.2
INTERVAL_MAX_S = 60.0
MEMORY_MAP = {
    "MemTotal": "host_memory_total_bytes",
    "MemFree": "host_memory_free_bytes",
    "MemAvailable": "host_memory_available_bytes",
    "Buffers": "host_memory_buffers_bytes",
    "Cached": "host_memory_cached_bytes",
    "SwapCached": "host_swap_cached_bytes",
    "SwapTotal": "host_swap_total_bytes",
    "SwapFree": "host_swap_free_bytes",
    "Dirty": "host_memory_dirty_bytes",
    "Writeback": "host_memory_writeback_bytes",
    "AnonPages": "host_memory_anon_bytes",
    "Mapped": "host_memory_mapped_bytes",
    "Shmem": "host_memory_shmem_bytes",
    "Slab": "host_memory_slab_bytes",
    "SReclaimable": "host_memory_sreclaimable_bytes",
    "SUnreclaim": "host_memory_sunreclaim_bytes",
    "KernelStack": "host_memory_kernel_stack_bytes",
    "PageTables": "host_memory_page_tables_bytes",
    "CommitLimit": "host_memory_commit_limit_bytes",
    "Committed_AS": "host_memory_committed_bytes",
}


def _snake(name: str) -> str:
    out = []
    for index, char in enumerate(name):
        if char.isupper() and index and name[index - 1].islower():
            out.append("_")
        out.append(char.lower())
    return "".join(out)


def _parse_metadata(value: str) -> tuple[str, str]:
    if "=" not in value:
        raise argparse.ArgumentTypeError("expected alias=url")
    alias, raw = value.split("=", 1)
    return alias.strip(), raw.strip()


def parse_cgroup_targets(
    parser: argparse.ArgumentParser, entries: list[str]
) -> list[tuple[str, dict[str, Any]]]:
    """Parse repeatable ``--cgroup-target`` values into alias selectors."""

    if len(entries) > 8:
        parser.error("at most eight --cgroup-target entries")
    parsed: list[tuple[str, dict[str, Any]]] = []
    seen: set[str] = set()
    for entry in entries:
        alias, separator, selector = entry.partition("=")
        alias = alias.strip()
        selector = selector.strip()
        if not separator or not alias or not selector:
            parser.error("--cgroup-target must be <alias>=pid:<pid> or <alias>=path:<relpath>")
        if not schema.SAFE_SOURCE.fullmatch(alias):
            parser.error("invalid --cgroup-target alias")
        if alias in seen:
            parser.error("duplicate --cgroup-target alias")
        seen.add(alias)
        kind, _, value = selector.partition(":")
        value = value.strip()
        if kind == "pid":
            try:
                pid = int(value)
            except ValueError:
                parser.error("--cgroup-target pid must be an integer")
            if pid < 1:
                parser.error("--cgroup-target pid must be positive")
            parsed.append((alias, {"pid": pid, "path": None}))
        elif kind == "path":
            if not value or "\x00" in value:
                parser.error("invalid --cgroup-target path")
            parsed.append((alias, {"pid": None, "path": value}))
        else:
            parser.error("--cgroup-target selector must be pid or path")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--role", required=True)
    parser.add_argument("--clock-domain", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--append", action="store_true")
    parser.add_argument("--run-id")
    parser.add_argument("--cell", choices=("C", "D"))
    parser.add_argument("--rep", type=int, default=0)
    parser.add_argument("--host-alias")
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--duration", type=float, default=0.0)
    parser.add_argument("--stop-file", type=Path)
    parser.add_argument("--sync-uncertainty-ns", type=int, default=0)
    parser.add_argument("--cgroup-root", type=Path, default=Path("/sys/fs/cgroup"))
    parser.add_argument("--cgroup-path")
    parser.add_argument("--cgroup-pid", type=int)
    parser.add_argument("--cgroup-target", action="append", default=[])
    parser.add_argument("--no-cgroup", action="store_true")
    parser.add_argument("--nic", action="append")
    parser.add_argument("--max-nics", type=int, default=8)
    parser.add_argument("--fd-pid", type=int)
    parser.add_argument("--diskstats", action="store_true")
    parser.add_argument("--ops", action="append", type=_parse_metadata, default=[])
    parser.add_argument("--ops-timeout", type=float, default=1.0)
    parser.add_argument("--ops-max-bytes", type=int, default=1_048_576)
    parser.add_argument("--ops-ca-file", type=Path)
    parser.add_argument("--metric-prefix", action="append")
    parser.add_argument("--service-env", type=Path)
    parser.add_argument("--pg-dsn-var", default="F3_PG_DSN")
    parser.add_argument("--redis-url-var", default="F3_REDIS_URL")
    parser.add_argument("--pg-psql")
    parser.add_argument("--pg-data-path", type=Path)
    parser.add_argument("--rooms-file", type=Path)
    parser.add_argument("--no-pg", action="store_true")
    parser.add_argument("--no-redis", action="store_true")
    parser.add_argument("--quiet", action="store_true")
    return parser


def validate_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    if not ROLE.fullmatch(args.role):
        parser.error("--role must be a short safe token")
    try:
        schema.validate_clock_domain(args.clock_domain)
        if args.run_id:
            schema.validate_alias(args.run_id, "run id")
        if args.host_alias:
            schema.validate_alias(args.host_alias, "host alias")
        elif not ROLE.fullmatch(args.role):
            parser.error("invalid host alias")
    except ValueError as exc:
        parser.error(str(exc))
    if not INTERVAL_MIN_S <= args.interval <= INTERVAL_MAX_S:
        parser.error(f"--interval must be in [{INTERVAL_MIN_S}, {INTERVAL_MAX_S}]")
    if args.duration < 0 or args.duration > DURATION_MAX_S:
        parser.error("--duration is out of bounds")
    if args.duration == 0 and args.stop_file is None:
        parser.error("a bounded run needs --duration or --stop-file")
    if args.rep < 0:
        parser.error("--rep must be non-negative")
    if args.sync_uncertainty_ns < 0:
        parser.error("--sync-uncertainty-ns must be non-negative")
    if args.cgroup_path and args.cgroup_pid is not None:
        parser.error("choose --cgroup-path or --cgroup-pid, not both")
    if args.no_cgroup and (args.cgroup_path or args.cgroup_pid is not None):
        parser.error("--no-cgroup cannot be combined with a cgroup selector")
    if args.cgroup_target:
        if args.cgroup_path or args.cgroup_pid is not None:
            parser.error("--cgroup-target cannot be combined with --cgroup-path or --cgroup-pid")
        if args.no_cgroup:
            parser.error("--cgroup-target cannot be combined with --no-cgroup")
    args.cgroup_targets = parse_cgroup_targets(parser, args.cgroup_target)
    if args.max_nics < 1 or args.max_nics > 64:
        parser.error("--max-nics must be in 1..64")
    if args.fd_pid is not None and args.fd_pid < 1:
        parser.error("--fd-pid must be positive")
    if args.ops_timeout <= 0 or args.ops_timeout > 10:
        parser.error("--ops-timeout must be in (0, 10]")
    if not 1024 <= args.ops_max_bytes <= 8 * 1024 * 1024:
        parser.error("--ops-max-bytes is out of bounds")
    if len(args.ops) > 8:
        parser.error("at most eight --ops targets")
    aliases = [alias for alias, _ in args.ops]
    if len(set(aliases)) != len(aliases):
        parser.error("duplicate --ops alias")
    for alias, raw in args.ops:
        try:
            prometheus.validate_ops_url(alias, raw)
        except prometheus.OpsError as exc:
            parser.error(f"invalid --ops target ({exc.category})")
    if args.metric_prefix:
        for prefix in args.metric_prefix:
            if not prefix or not prefix[0].isalpha() and prefix[0] != "_":
                parser.error("metric prefixes must start with a letter or underscore")
            if not all(char.isalnum() or char in "_:" for char in prefix):
                parser.error("invalid metric prefix")
    for variable in (args.pg_dsn_var, args.redis_url_var):
        if not variable or not (variable[0].isalpha() or variable[0] == "_"):
            parser.error("invalid credential environment variable name")
        if not all(char.isalnum() or char == "_" for char in variable):
            parser.error("invalid credential environment variable name")


def _wait_until(deadline_ns: int, stop: threading.Event, stop_file: Path | None) -> bool:
    while True:
        if stop.is_set():
            return True
        if stop_file is not None and stop_file.exists():
            return True
        remaining = deadline_ns - time.monotonic_ns()
        if remaining <= 0:
            return False
        stop.wait(min(0.2, remaining / 1e9))


def _source_metrics(
    source: str,
    func: Callable[[], tuple[list[dict[str, Any]], list[dict[str, Any]]]],
    costs: dict[str, int],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    started = time.monotonic_ns()
    try:
        metrics, errors = func()
    except Exception:  # noqa: BLE001 - any source failure is evidence, never fatal
        metrics, errors = [], [schema.error(source, "source_exception")]
    costs[source] = time.monotonic_ns() - started
    return metrics, errors


class Collector:
    def __init__(self, args: argparse.Namespace, writer: schema.JsonlWriter) -> None:
        self.args = args
        self.writer = writer
        self.startup_errors: list[dict[str, Any]] = []
        self.sources_config: dict[str, Any] = {}
        self.missing_pressure: set[str] = set()
        self.cgroup_reader: cgroup.Cgroup | None = None
        self.cgroup_readers: list[tuple[str, cgroup.Cgroup]] = []
        self.pg: services.PostgresSource | None = None
        self.redis: services.RedisSource | None = None
        self.rooms: list[str] = []
        self.ops: list[tuple[prometheus.OpsTarget, str]] = []
        self.prefixes = tuple(args.metric_prefix or ["messaging_"])
        self.setup()

    def setup(self) -> None:
        args = self.args
        if args.no_cgroup:
            self.sources_config["cgroup"] = {"enabled": False, "status": "disabled"}
        elif args.cgroup_target:
            self.setup_cgroup_targets()
        else:
            try:
                self.cgroup_reader = cgroup.Cgroup(
                    root=args.cgroup_root, path=args.cgroup_path, pid=args.cgroup_pid
                )
                state = self.cgroup_reader.read_state()
                self.sources_config["cgroup"] = {
                    "enabled": True,
                    "scope": self.cgroup_reader.scope,
                    "v2": self.cgroup_reader.v2,
                    "status": "ready" if self.cgroup_reader.v2 else "v2_missing",
                }
                # read_state() already reports cgroup_v2_missing exactly once;
                # extending that list here keeps startup_errors duplicate-free.
                if state.get("errors"):
                    self.startup_errors.extend(state["errors"])
            except cgroup.CgroupError as exc:
                self.startup_errors.append(schema.error("cgroup", exc.category))
                self.sources_config["cgroup"] = {"enabled": False, "status": "error"}
        nics: list[dict[str, Any]] = []
        try:
            nics = procfs.read_nics(names=args.nic, max_nics=args.max_nics)
            procfs_error = None
        except (OSError, ValueError):
            procfs_error = schema.error("host", "nic_read")
        self.sources_config["procfs"] = {
            "enabled": True,
            "nics": [{"alias": nic["alias"]} for nic in nics],
            "fd_pid": args.fd_pid,
            "diskstats": args.diskstats,
        }
        if procfs_error:
            self.startup_errors.append(procfs_error)

        for alias, raw in args.ops:
            try:
                target = prometheus.validate_ops_url(alias, raw)
            except prometheus.OpsError as exc:
                raise SystemExit(f"collect: invalid --ops target ({exc.category})") from None
            self.ops.append((target, f"ops:{alias}"))
        self.sources_config["ops"] = [target.public() for target, _ in self.ops]

        pg_dsn, redis_url, credential_errors = services.load_service_credentials(
            args.service_env,
            pg_var=args.pg_dsn_var,
            redis_var=args.redis_url_var,
        )
        if args.no_pg:
            credential_errors = [
                item for item in credential_errors if item.get("category") != "pg_config_missing"
            ]
        if args.no_redis:
            credential_errors = [
                item for item in credential_errors if item.get("category") != "redis_config_missing"
            ]
        self.startup_errors.extend(credential_errors)
        if args.no_pg:
            self.sources_config["pg"] = {"enabled": False, "status": "disabled"}
        elif pg_dsn:
            try:
                config = services.parse_pg_dsn(pg_dsn)
            except services.ServiceConfigError as exc:
                self.startup_errors.append(schema.error("pg", exc.category))
                self.sources_config["pg"] = {"enabled": False, "status": "config_error"}
            else:
                self.pg = services.PostgresSource(config, psql=args.pg_psql)
                errors = self.pg.initialize()
                self.startup_errors.extend(errors)
                self.sources_config["pg"] = {
                    "enabled": self.pg.available,
                    "status": "ready" if self.pg.available else "error",
                    "version": self.pg.version or None,
                    "statements": self.pg.has_statements,
                }
        else:
            self.sources_config["pg"] = {"enabled": False, "status": "missing_config"}
        if args.no_redis:
            self.sources_config["redis"] = {"enabled": False, "status": "disabled"}
        elif redis_url:
            try:
                config = services.parse_redis_url(redis_url)
            except services.ServiceConfigError as exc:
                self.startup_errors.append(schema.error("redis", exc.category))
                self.sources_config["redis"] = {"enabled": False, "status": "config_error"}
            else:
                self.redis = services.RedisSource(config)
                self.sources_config["redis"] = {"enabled": True, "status": "ready"}
        else:
            self.sources_config["redis"] = {"enabled": False, "status": "missing_config"}
        if args.rooms_file is not None:
            self.rooms, room_errors = services.load_rooms(args.rooms_file)
            self.startup_errors.extend(room_errors)
        self.sources_config["redis"]["rooms"] = len(self.rooms)

    def setup_cgroup_targets(self) -> None:
        """Build one reader per ``--cgroup-target`` and record its readiness."""

        targets: list[dict[str, Any]] = []
        for alias, selector in getattr(self.args, "cgroup_targets", []):
            entry: dict[str, Any] = {"container": alias, "scope": None, "v2": False}
            try:
                reader = cgroup.Cgroup(
                    root=self.args.cgroup_root,
                    path=selector.get("path"),
                    pid=selector.get("pid"),
                    container=alias,
                )
            except cgroup.CgroupError as exc:
                entry.update({"status": "error", "error": exc.category})
                targets.append(entry)
                self.startup_errors.append(
                    schema.error("cgroup", exc.category, detail=alias)
                )
                continue
            state = reader.read_state()
            entry.update(
                {
                    "scope": reader.scope,
                    "v2": reader.v2,
                    "status": "ready" if reader.v2 else "v2_missing",
                }
            )
            if not reader.v2:
                self.startup_errors.append(
                    schema.error("cgroup", "cgroup_v2_missing", detail=alias)
                )
            if state.get("errors"):
                # The per-target error carries the container alias; skip the
                # unlabelled duplicate read_state() added for the same mount.
                self.startup_errors.extend(
                    item
                    for item in state["errors"]
                    if item.get("category") != "cgroup_v2_missing"
                )
            self.cgroup_readers.append((alias, reader))
            targets.append(entry)
        if not targets:
            status = "error"
        else:
            ready = sum(1 for item in targets if item["status"] == "ready")
            if ready == 0:
                status = "error"
            elif ready == len(targets):
                status = "ready"
            else:
                status = "partial"
        self.sources_config["cgroup"] = {
            "enabled": bool(self.cgroup_readers),
            "targets": targets,
            "status": status,
        }

    def collect_procfs(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        args = self.args
        metrics: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        labels = {"role": args.role}
        try:
            cpu = procfs.read_cpu_times()
            for name, value in cpu.items():
                metrics.append(
                    metric("host", f"host_cpu_{name}_ticks_total", value, kind="counter", labels=labels, unit="ticks")
                )
            metrics.append(metric("host", "host_user_hz", procfs.USER_HZ, labels=labels, unit="hz"))
            if hasattr(os, "sched_getaffinity"):
                metrics.append(
                    metric("host", "host_affinity_cpus", len(os.sched_getaffinity(0)), labels=labels, unit="count")
                )
            metrics.append(metric("host", "host_logical_cpus", os.cpu_count() or 0, labels=labels, unit="count"))
        except (OSError, ValueError):
            errors.append(schema.error("host", "cpu_read"))
        try:
            vmstat = procfs.read_vmstat()
            for key in ("pswpin", "pswpout"):
                if key in vmstat:
                    metrics.append(
                        metric("host", f"host_vmstat_{key}_total", vmstat[key], kind="counter", labels=labels, unit="pages")
                    )
        except (OSError, ValueError):
            errors.append(schema.error("host", "swap_read"))
        try:
            load = procfs.read_loadavg()
            for key, value in load.items():
                metrics.append(metric("host", f"host_{key}", value, labels=labels, unit="load"))
        except (OSError, ValueError):
            errors.append(schema.error("host", "loadavg_read"))
        try:
            memory = procfs.read_meminfo()
            for key, name in MEMORY_MAP.items():
                if key in memory:
                    metrics.append(metric("host", name, memory[key], labels=labels, unit="bytes"))
        except (OSError, ValueError):
            errors.append(schema.error("host", "meminfo_read"))
        for resource in ("cpu", "memory", "io"):
            if resource in self.missing_pressure:
                continue
            try:
                pressure = procfs.read_pressure(resource_name=resource)
            except (OSError, ValueError):
                self.missing_pressure.add(resource)
                errors.append(schema.error("host", "pressure_missing", detail=resource))
                continue
            for kind, values in pressure.items():
                for field in ("avg10", "avg60", "avg300"):
                    if field in values:
                        metrics.append(
                            metric(
                                "host",
                                f"host_pressure_{resource}_{kind}_{field}_percent",
                                values[field],
                                labels=labels,
                                unit="percent",
                            )
                        )
                if "total" in values:
                    metrics.append(
                        metric(
                            "host",
                            f"host_pressure_{resource}_{kind}_usec_total",
                            int(values["total"]),
                            kind="counter",
                            labels=labels,
                            unit="usec",
                        )
                    )
        try:
            limits = procfs.read_fd_limits()
            metrics.append(
                metric("host", "host_fd_limit_soft", limits["soft"], labels=labels, unit="count")
            )
            metrics.append(
                metric("host", "host_fd_limit_hard", limits["hard"], labels=labels, unit="count")
            )
            metrics.append(
                metric("host", "host_fd_open_self", procfs.count_open_fds(), labels=labels, unit="count")
            )
            if args.fd_pid:
                metrics.append(
                    metric(
                        "host",
                        "host_fd_open_target",
                        procfs.count_open_fds(args.fd_pid),
                        labels=labels,
                        unit="count",
                    )
                )
            file_nr = procfs.read_file_nr()
            for key, value in file_nr.items():
                metrics.append(
                    metric("host", f"host_file_nr_{key}", value, labels=labels, unit="count")
                )
        except (OSError, ValueError):
            errors.append(schema.error("host", "fd_read"))
        try:
            for nic in procfs.read_nics(names=args.nic, max_nics=args.max_nics):
                nic_labels = {"iface": nic["alias"], "role": args.role}
                for key, value in nic["stats"].items():
                    if key in ("rx_fifo", "tx_fifo", "rx_frame", "rx_compressed", "tx_collisions", "tx_carrier", "tx_compressed", "rx_multicast"):
                        continue
                    metrics.append(
                        metric(
                            "host",
                            f"host_nic_{key}_total",
                            value,
                            kind="counter",
                            labels=nic_labels,
                        )
                    )
                if nic.get("speed_mbps") is not None:
                    metrics.append(
                        metric("host", "host_nic_speed_mbps", nic["speed_mbps"], labels=nic_labels, unit="mbps")
                    )
                if nic.get("mtu") is not None:
                    metrics.append(
                        metric("host", "host_nic_mtu_bytes", nic["mtu"], labels=nic_labels, unit="bytes")
                    )
        except (OSError, ValueError):
            errors.append(schema.error("host", "nic_counters"))
        if args.diskstats:
            try:
                for disk in procfs.read_diskstats():
                    disk_labels = {"device": disk["alias"], "role": args.role}
                    for key, value in disk["stats"].items():
                        kind = "counter" if key not in ("in_flight",) else "gauge"
                        unit = "ms" if key.endswith("_ms") else ("sectors" if "sectors" in key else "count")
                        metrics.append(
                            metric("host", f"host_disk_{key}_total", value, kind=kind, labels=disk_labels, unit=unit)
                        )
            except (OSError, ValueError):
                errors.append(schema.error("host", "diskstats"))
        return metrics, errors

    def collect_cgroup(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        if self.cgroup_reader is not None:
            try:
                return self.cgroup_reader.snapshot()
            except cgroup.CgroupError as exc:
                return [], [schema.error("cgroup", exc.category)]
        metrics: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        for alias, reader in self.cgroup_readers:
            try:
                target_metrics, target_errors = reader.snapshot()
            except cgroup.CgroupError as exc:
                errors.append(schema.error("cgroup", exc.category, detail=alias))
                continue
            metrics.extend(target_metrics)
            # Each target samples its own container, so a per-sample cgroup
            # error must name that container; otherwise two targets reporting
            # the same failed file are indistinguishable in evidence.
            for item in target_errors:
                tagged = dict(item)
                tagged.setdefault("container", alias)
                errors.append(tagged)
        return metrics, errors

    def collect_ops(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        metrics: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        for target, source in self.ops:
            try:
                text, stats = prometheus.fetch_ops(
                    target,
                    timeout=self.args.ops_timeout,
                    max_bytes=self.args.ops_max_bytes,
                    ca_file=self.args.ops_ca_file,
                )
                samples, parse_stats = prometheus.parse_prometheus(text)
                converted, convert_stats = prometheus.convert_samples(
                    source,
                    samples,
                    prefixes=self.prefixes,
                    types=parse_stats.get("types", {}),
                )
                metrics.extend(converted)
                dropped = (
                    convert_stats["dropped_labels"]
                    + parse_stats["unparsed"]
                    + parse_stats["nonfinite"]
                )
                if dropped:
                    metrics.append(
                        metric(
                            source,
                            "ops_dropped_samples_total",
                            dropped,
                            kind="counter",
                            labels={"role": self.args.role},
                            unit="count",
                        )
                    )
                if stats.get("truncated"):
                    errors.append(schema.error(source, "ops_truncated"))
            except prometheus.OpsError as exc:
                errors.append(schema.error(source, exc.category, detail=exc.detail))
            except ValueError:
                errors.append(schema.error(source, "ops_parse"))
        return metrics, errors

    def collect_pg(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        if self.pg is None:
            return [], []
        metrics, errors = self.pg.collect()
        if self.args.pg_data_path is not None:
            try:
                usage = shutil.disk_usage(self.args.pg_data_path)
                labels = {"mountpoint": "pg_data"}
                metrics.append(metric("pg", "pg_data_disk_total_bytes", usage.total, labels=labels, unit="bytes"))
                metrics.append(metric("pg", "pg_data_disk_free_bytes", usage.free, labels=labels, unit="bytes"))
                metrics.append(
                    metric(
                        "pg",
                        "pg_data_disk_used_percent",
                        round(100.0 * usage.used / usage.total, 6) if usage.total else 0.0,
                        labels=labels,
                        unit="percent",
                    )
                )
            except OSError:
                errors.append(schema.error("pg", "data_disk_unavailable"))
        return metrics, errors

    def collect_redis(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        if self.redis is None:
            return [], []
        return self.redis.collect(self.rooms)

    def run(self) -> int:
        args = self.args
        stop = threading.Event()

        def handle_signal(_signum: int, _frame: Any) -> None:
            stop.set()

        previous_term = signal.signal(signal.SIGTERM, handle_signal)
        previous_int = signal.signal(signal.SIGINT, handle_signal)
        start_bracket = schema.Bracket.open(args.clock_domain)
        host_alias = args.host_alias or args.role
        start = {
            "schema": schema.SCHEMA,
            "type": "sample_start",
            "role": args.role,
            "clock_domain": args.clock_domain,
            "run_id": args.run_id,
            "cell": args.cell,
            "rep": args.rep,
            "host_alias": host_alias,
            "seq": 0,
            "config": {
                "interval_ns": int(args.interval * 1e9),
                "duration_s": args.duration,
                "time_clock": "CLOCK_MONOTONIC",
                "wall_clock": "CLOCK_REALTIME",
                "sync_uncertainty_ns": args.sync_uncertainty_ns,
                "metric_prefixes": list(self.prefixes),
                "label_allowlist": sorted(schema.LABEL_ALLOWLIST),
                "user_hz": procfs.USER_HZ,
                "python": sys.version.split()[0],
                "kernel": os.uname().release,
                "sources": self.sources_config,
            },
            "startup_errors": self.startup_errors,
        }
        start_bracket.close()
        start.update(start_bracket.fields())
        self.writer.write(start)

        sources: list[tuple[str, Callable[[], tuple[list[dict[str, Any]], list[dict[str, Any]]]]]] = [
            ("procfs", self.collect_procfs),
            ("cgroup", self.collect_cgroup),
            ("ops", self.collect_ops),
            ("pg", self.collect_pg),
            ("redis", self.collect_redis),
        ]
        interval_ns = int(args.interval * 1e9)
        duration_ns = int(args.duration * 1e9)
        run_start = time.monotonic_ns()
        previous_start: int | None = None
        seq = 0
        total_errors = 0
        overruns = 0
        stop_reason = "complete"
        try:
            while True:
                if stop.is_set():
                    stop_reason = "stop_signal"
                    break
                if args.stop_file is not None and args.stop_file.exists():
                    stop_reason = "stop_file"
                    break
                now = time.monotonic_ns()
                if duration_ns and now - run_start >= duration_ns:
                    stop_reason = "duration"
                    break
                expected = run_start + seq * interval_ns
                if now < expected:
                    if _wait_until(expected, stop, args.stop_file):
                        stop_reason = "stop_signal" if stop.is_set() else "stop_file"
                        break
                bracket = schema.Bracket.open(args.clock_domain)
                metrics: list[dict[str, Any]] = []
                errors: list[dict[str, Any]] = []
                costs: dict[str, int] = {}
                for name, function in sources:
                    if (
                        name == "cgroup"
                        and self.cgroup_reader is None
                        and not self.cgroup_readers
                    ):
                        continue
                    if name == "pg" and self.pg is None:
                        continue
                    if name == "redis" and self.redis is None:
                        continue
                    if name == "ops" and not self.ops:
                        continue
                    source_metrics, source_errors = _source_metrics(name, function, costs)
                    metrics.extend(source_metrics)
                    errors.extend(source_errors)
                bracket.close()
                record = {
                    "schema": schema.SCHEMA,
                    "type": "sample",
                    "role": args.role,
                    "clock_domain": args.clock_domain,
                    "run_id": args.run_id,
                    "cell": args.cell,
                    "rep": args.rep,
                    "host_alias": host_alias,
                    "seq": seq,
                    "interval_ns": (bracket.t_mono_start_ns - previous_start) if previous_start else 0,
                    "schedule_slip_ns": bracket.t_mono_start_ns - expected,
                    "source_cost_ns": costs,
                    "metrics": metrics,
                    "errors": errors,
                }
                record.update(bracket.fields())
                overrun = bracket.cost_ns > interval_ns
                record["overrun"] = overrun
                overruns += 1 if overrun else 0
                total_errors += len(errors)
                self.writer.write(record)
                previous_start = bracket.t_mono_start_ns
                seq += 1
        finally:
            stop_bracket = schema.Bracket.open(args.clock_domain)
            stop_record = {
                "schema": schema.SCHEMA,
                "type": "sample_stop",
                "role": args.role,
                "clock_domain": args.clock_domain,
                "run_id": args.run_id,
                "cell": args.cell,
                "rep": args.rep,
                "host_alias": host_alias,
                "seq": seq,
                "samples": seq,
                "errors": total_errors,
                "overruns": overruns,
                "stop_reason": stop_reason,
                "duration_ns": time.monotonic_ns() - run_start,
                "records_written": self.writer.records + 1,
            }
            stop_bracket.close()
            stop_record.update(stop_bracket.fields())
            self.writer.write(stop_record)
            self.writer.close()
            signal.signal(signal.SIGTERM, previous_term)
            signal.signal(signal.SIGINT, previous_int)
        if not args.quiet:
            print(
                f"telemetry: role={args.role} clock_domain={args.clock_domain} "
                f"samples={seq} errors={total_errors} overruns={overruns} "
                f"stop={stop_reason} out={args.out}"
            )
        return 0 if seq > 0 else 1


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    validate_args(parser, args)
    out = args.out
    if out.parent and not out.parent.exists():
        out.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        writer = schema.JsonlWriter(out, append=args.append)
    except (OSError, ValueError) as exc:
        print(f"collect: cannot open output ({type(exc).__name__})", file=sys.stderr)
        return 2
    collector = Collector(args, writer)
    return collector.run()


if __name__ == "__main__":
    sys.exit(main())
