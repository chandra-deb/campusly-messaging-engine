#!/usr/bin/env python3
"""F3.1 analysis: regenerate tables and a figure from raw JSONL records.

This script is deliberately pure standard library so the pilot and baseline can
be regenerated on the Codespace without a package install. It reads one
immutable run directory, validates the record shape, joins writes to expected
recipients, reports missing/duplicate/extra records instead of smoothing them,
and writes summary JSON, CSV tables and an SVG CDF.

Usage:
    python3 analyze.py --run-dir fixtures/hand-computable --out /tmp/f3.1-fixture
    python3 analyze.py --run-dir runs/baseline-001 --out results/baseline-001

The CLI exits 0 when the input is structurally valid, even when it reports
missing completions or failed fetches: those are experimental results. It exits
2 when a required file or record is malformed.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import math
import random
import statistics
import sys
from pathlib import Path
from typing import Any, Iterable

SCHEMA_VERSION = 1
MAX_HISTORY_PAGE_SIZE = 100
RECORD_SINGULAR = {
    "writes": "write",
    "fetches": "fetch",
    "recipients": "recipient",
    "metrics": "metric",
    "events": "event",
    "generator-events": "event",
    "reader-events": "event",
}


class AnalysisError(Exception):
    """Raised when the run directory or a record cannot be interpreted."""


def _open_text(path: Path):
    if path.suffix == ".gz":
        return gzip.open(path, "rt", encoding="utf-8")
    return path.open("r", encoding="utf-8")


def load_manifest(run_dir: Path) -> tuple[dict[str, Any], str]:
    path = run_dir / "manifest.json"
    if not path.is_file():
        raise AnalysisError(f"missing manifest: {path}")
    raw = path.read_bytes()
    try:
        manifest = json.loads(raw)
    except json.JSONDecodeError as error:
        raise AnalysisError(f"{path}: {error}") from error
    if not isinstance(manifest, dict):
        raise AnalysisError(f"{path}: manifest must be an object")
    if manifest.get("schema_version") != SCHEMA_VERSION:
        raise AnalysisError(
            f"{path}: schema_version must be {SCHEMA_VERSION}, "
            f"got {manifest.get('schema_version')!r}"
        )
    rooms = manifest.get("rooms")
    if not isinstance(rooms, list) or not rooms:
        raise AnalysisError(f"{path}: rooms must be a non-empty list")
    for room in rooms:
        if not isinstance(room, dict):
            raise AnalysisError(f"{path}: each room must be an object")
        if not isinstance(room.get("id"), str) or not room["id"]:
            raise AnalysisError(f"{path}: each room needs a non-empty id")
        if not isinstance(room.get("readers"), list):
            raise AnalysisError(f"{path}: each room needs a readers list")
        for reader in room["readers"]:
            if not isinstance(reader, str) or not reader:
                raise AnalysisError(f"{path}: readers must be non-empty strings")
    return manifest, hashlib.sha256(raw).hexdigest()


def _candidate_paths(run_dir: Path, name: str) -> list[Path]:
    return [
        run_dir / "raw" / f"{name}.jsonl",
        run_dir / "raw" / f"{name}.jsonl.gz",
        run_dir / f"{name}.jsonl",
        run_dir / f"{name}.jsonl.gz",
    ]


def load_records(run_dir: Path, name: str) -> list[dict[str, Any]]:
    path = next((candidate for candidate in _candidate_paths(run_dir, name) if candidate.is_file()), None)
    if path is None:
        return []
    records: list[dict[str, Any]] = []
    with _open_text(path) as handle:
        for lineno, line in enumerate(handle, 1):
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as error:
                raise AnalysisError(f"{path}:{lineno}: {error}") from error
            if not isinstance(record, dict):
                raise AnalysisError(f"{path}:{lineno}: record must be an object")
            if record.get("v") != SCHEMA_VERSION:
                raise AnalysisError(
                    f"{path}:{lineno}: v must be {SCHEMA_VERSION}, got {record.get('v')!r}"
                )
            expected_type = RECORD_SINGULAR[name]
            if record.get("type") != expected_type:
                raise AnalysisError(
                    f"{path}:{lineno}: expected type {expected_type!r}, "
                    f"got {record.get('type')!r}"
                )
            if not isinstance(record.get("run_id"), str) or not record["run_id"]:
                raise AnalysisError(f"{path}:{lineno}: missing run_id")
            records.append(record)
    return records


def nearest_rank(sorted_values: list[float], percentile: float) -> float | None:
    """Nearest-rank percentile. `percentile` is in [0, 100]."""
    if not sorted_values:
        return None
    if percentile <= 0:
        return sorted_values[0]
    rank = math.ceil((percentile / 100.0) * len(sorted_values))
    rank = max(1, min(len(sorted_values), rank))
    return sorted_values[rank - 1]


def percentile_block(values: Iterable[float], p99_min: int) -> dict[str, Any]:
    ordered = sorted(values)
    count = len(ordered)
    if not ordered:
        return {
            "count": 0,
            "min": None,
            "p50": None,
            "p95": None,
            "p99": None,
            "max": None,
            "mean": None,
            "underpowered": True,
        }
    return {
        "count": count,
        "min": ordered[0],
        "p50": nearest_rank(ordered, 50),
        "p95": nearest_rank(ordered, 95),
        "p99": nearest_rank(ordered, 99),
        "max": ordered[-1],
        "mean": statistics.fmean(ordered),
        "underpowered": count < p99_min,
    }


def _key_dict(key: tuple[Any, ...]) -> dict[str, Any]:
    run_id, rep, room_id, seq, recipient = key
    return {
        "run_id": run_id,
        "rep": rep,
        "room_id": room_id,
        "seq": seq,
        "recipient": recipient,
    }


def _message_key(key: tuple[Any, ...]) -> tuple[Any, ...]:
    return key[:4]


def _require(record: dict[str, Any], fields: tuple[str, ...], source: str) -> None:
    for field in fields:
        if field not in record:
            raise AnalysisError(f"{source}: missing field {field!r}")


def _bootstrap_p99(
    groups: list[list[float]], resamples: int, seed: int
) -> dict[str, Any] | None:
    if len(groups) < 2 or resamples < 1:
        return None
    rng = random.Random(seed)
    estimates: list[float] = []
    for _ in range(resamples):
        sample: list[float] = []
        for _ in range(len(groups)):
            sample.extend(groups[rng.randrange(len(groups))])
        estimate = nearest_rank(sorted(sample), 99)
        if estimate is not None:
            estimates.append(estimate)
    if not estimates:
        return None
    estimates.sort()
    return {
        "resamples": resamples,
        "groups": len(groups),
        "low": nearest_rank(estimates, 2.5),
        "high": nearest_rank(estimates, 97.5),
    }


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _write_csv(path: Path, rows: list[dict[str, Any]], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def _svg_escape(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def write_cdf_svg(values: list[float], path: Path, title: str, p99_min: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    width, height = 720, 380
    left, right, top, bottom = 70, 30, 50, 55
    plot_w = width - left - right
    plot_h = height - top - bottom
    ordered = sorted(values)
    if not ordered:
        svg = (
            f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}">'
            f'<rect width="100%" height="100%" fill="white"/>'
            f'<text x="{width / 2}" y="{height / 2}" text-anchor="middle" '
            f'font-family="sans-serif" font-size="16">{_svg_escape(title)}: no completions</text>'
            "</svg>\n"
        )
        path.write_text(svg, encoding="utf-8")
        return
    x_max = max(ordered) if max(ordered) > 0 else 1
    x_max *= 1.05

    def x(value: float) -> float:
        return left + (value / x_max) * plot_w

    def y(fraction: float) -> float:
        return top + (1.0 - fraction) * plot_h

    points = [f"M {x(0):.2f} {y(0):.2f}"]
    for index, value in enumerate(ordered, 1):
        points.append(f"L {x(value):.2f} {y((index - 1) / len(ordered)):.2f}")
        points.append(f"L {x(value):.2f} {y(index / len(ordered)):.2f}")
    points.append(f"L {x(x_max):.2f} {y(1.0):.2f}")
    p50 = nearest_rank(ordered, 50)
    p95 = nearest_rank(ordered, 95)
    p99 = nearest_rank(ordered, 99)
    underpowered = " (underpowered p99)" if len(ordered) < p99_min else ""
    subtitle = (
        f"n={len(ordered)}, p50={p50:.0f}, p95={p95:.0f}, p99={p99:.0f} ns"
        f"{underpowered}"
    )
    tick_count = 5
    ticks = []
    for index in range(tick_count + 1):
        fraction = index / tick_count
        y_pos = y(fraction)
        ticks.append(
            f'<line x1="{left}" y1="{y_pos:.2f}" x2="{left + plot_w}" y2="{y_pos:.2f}" '
            f'stroke="#e5e7eb" stroke-width="1"/>'
            f'<text x="{left - 10}" y="{y_pos + 4:.2f}" text-anchor="end" '
            f'font-family="sans-serif" font-size="11">{fraction:.1f}</text>'
        )
    x_ticks = []
    for index in range(tick_count + 1):
        value = (index / tick_count) * x_max
        x_pos = x(value)
        x_ticks.append(
            f'<line x1="{x_pos:.2f}" y1="{top + plot_h}" x2="{x_pos:.2f}" '
            f'y2="{top + plot_h + 5}" stroke="#111827" stroke-width="1"/>'
            f'<text x="{x_pos:.2f}" y="{top + plot_h + 20}" text-anchor="middle" '
            f'font-family="sans-serif" font-size="11">{value:.0f}</text>'
        )
    svg = (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">'
        f'<rect width="100%" height="100%" fill="white"/>'
        f'<text x="{left}" y="24" font-family="sans-serif" font-size="16" '
        f'font-weight="600">{_svg_escape(title)}</text>'
        f'<text x="{left}" y="42" font-family="sans-serif" font-size="11" '
        f'fill="#374151">{_svg_escape(subtitle)}</text>'
        f'<line x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}" '
        f'stroke="#111827" stroke-width="1"/>'
        f'<line x1="{left}" y1="{top + plot_h}" x2="{left + plot_w}" '
        f'y2="{top + plot_h}" stroke="#111827" stroke-width="1"/>'
        + "".join(ticks)
        + "".join(x_ticks)
        + f'<path d="{" ".join(points)}" fill="none" stroke="#2563eb" stroke-width="2"/>'
        + f'<text x="{left + plot_w / 2}" y="{height - 12}" text-anchor="middle" '
        f'font-family="sans-serif" font-size="12">scheduled send to body applied (ns, monotonic)</text>'
        + f'<text x="18" y="{top + plot_h / 2}" text-anchor="middle" '
        f'font-family="sans-serif" font-size="12" transform="rotate(-90 18 {top + plot_h / 2})">'
        f'fraction of completions</text>'
        "</svg>\n"
    )
    path.write_text(svg, encoding="utf-8")


def metric_series(metrics: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    series_map: dict[tuple[str, str, str, str], list[float]] = {}
    for metric in metrics:
        key = tuple(str(metric.get(field, "")) for field in ("source", "name", "container", "detail"))
        try:
            value = float(metric["value"])
        except (KeyError, TypeError, ValueError):
            continue
        if math.isfinite(value):
            series_map.setdefault(key, []).append(value)
    return [
        {
            "source": source,
            "name": name,
            "container": container,
            "detail": detail,
            "samples": len(values),
            "first": values[0],
            "last": values[-1],
            "delta": values[-1] - values[0],
            "min": min(values),
            "max": max(values),
            "mean": statistics.fmean(values),
        }
        for (source, name, container, detail), values in sorted(series_map.items())
    ]


def cpu_headroom(series: list[dict[str, Any]], cpuset: dict[str, str]) -> dict[str, Any]:
    container_cpu = {
        item["container"]: {"mean": item["mean"], "max": item["max"]}
        for item in series
        if item["source"] == "container" and item["name"] == "container_cpu_percent"
    }
    group_roles: dict[tuple[str, ...], list[str]] = {}
    per_core = {}
    for role, block in container_cpu.items():
        cpus = tuple(sorted({cpu.strip() for cpu in str(cpuset.get(role, "")).split(",") if cpu.strip()}))
        group_roles.setdefault(cpus or (role,), []).append(role)
        cores = len(cpus) or 1
        per_core[role] = {
            "cores": cores,
            "mean": block["mean"] / cores,
            "max": block["max"] / cores,
        }
    cpuset_groups = {}
    for cpus, roles in group_roles.items():
        mean = sum(container_cpu[role]["mean"] for role in roles)
        cpuset_groups[",".join(cpus)] = {
            "roles": sorted(roles),
            "cores": len(cpus),
            "mean": mean,
            "per_core_mean": mean / len(cpus),
            "max": sum(container_cpu[role]["max"] for role in roles),
        }
    return {
        "container_cpu_percent": container_cpu,
        "container_cpu_per_core": per_core,
        "cpuset_groups": cpuset_groups,
        "cpu_saturated": any(item["per_core_mean"] > 80.0 for item in cpuset_groups.values()),
    }


def measure_window(events: list[dict[str, Any]], run_id: str) -> tuple[int, int] | None:
    for event in events:
        if event["run_id"] == run_id and event.get("event") == "run_start":
            detail = event.get("detail", {})
            start, end = detail.get("warmup_end_ns"), detail.get("measure_end_ns")
            if type(start) is int and type(end) is int and 0 <= start < end:
                return start, end
    return None


def additional_headroom(
    series: list[dict[str, Any]], fsync: Any, reader_events: list[dict[str, Any]]
) -> dict[str, Any]:
    # ClientRead is idle waiting for a command. Backends with no wait remain in
    # the denominator, with each snapshot weighted by its backend count.
    waits = [row for row in series if row["source"] == "postgres" and row["name"] == "pg_wait_event"]
    total = sum(row["mean"] * row["samples"] for row in waits)
    waiting = sum(
        row["mean"] * row["samples"]
        for row in waits
        if row["detail"] not in ("none|none", "Client|ClientRead")
    )
    wait_fraction = waiting / total if total else None

    swap = {
        row["name"]: row["delta"]
        for row in series
        if row["source"] == "host"
        and row["name"] in ("host_pswpin", "host_pswpout")
        and row["samples"] >= 2
        and row["delta"] >= 0
    }
    if type(fsync) not in (float, int) or not math.isfinite(fsync) or fsync < 0:
        fsync = None
    socket_events = sum(
        event.get("event") in ("reader_socket_error", "socket_reconnect")
        for event in reader_events
    )
    return {
        "pg_non_idle_wait_fraction": wait_fraction,
        "swap_in_pages": swap.get("host_pswpin"),
        "swap_out_pages": swap.get("host_pswpout"),
        "host_qualification_fsync_median_ms": fsync,
        "reader_socket_losses_or_reconnects": socket_events if reader_events else None,
    }


def analyze(
    run_dir: Path, out_dir: Path | None = None, *, strict_headroom: bool = False
) -> dict[str, Any]:
    manifest, manifest_sha = load_manifest(run_dir)
    cpuset = {}
    resources = manifest.get("resources")
    if isinstance(resources, dict):
        cpuset = resources.get("cpuset") or {}
    analysis = manifest.get("analysis") or {}
    p99_min = int(analysis.get("p99_min_completions", 10_000))
    bootstrap_resamples = int(analysis.get("bootstrap_resamples", 2_000))
    bootstrap_seed = int(analysis.get("bootstrap_seed", 12_345))
    manifest_run_id = str(manifest.get("run_id") or run_dir.name)

    writes = load_records(run_dir, "writes")
    fetches = load_records(run_dir, "fetches")
    recipients = load_records(run_dir, "recipients")
    metrics = load_records(run_dir, "metrics")
    generator_events = load_records(run_dir, "generator-events")
    reader_events = load_records(run_dir, "reader-events")

    for write in writes:
        _require(
            write,
            (
                "rep",
                "room_id",
                "client_key",
                "scheduled_ns",
                "send_start_ns",
                "ack_ns",
                "status",
            ),
            "write",
        )
    for fetch in fetches:
        _require(
            fetch,
            ("rep", "room_id", "seq", "recipient", "attempt", "start_ns", "end_ns", "status", "messages"),
            "fetch",
        )
        if "applied_through" in fetch:
            _require(fetch, ("after",), "fetch")
            after, through, messages = (fetch[field] for field in ("after", "applied_through", "messages"))
            if (
                any(type(value) is not int for value in (after, through, messages))
                or not 0 <= through - after <= messages <= MAX_HISTORY_PAGE_SIZE
            ):
                raise AnalysisError("fetch: invalid applied sequence range")
    for recipient in recipients:
        _require(
            recipient,
            ("rep", "room_id", "seq", "recipient", "hint_ns", "applied_ns", "status", "fetch_count"),
            "recipient",
        )

    flags: dict[str, list[dict[str, Any]]] = {
        "missing": [],
        "duplicate": [],
        "extra": [],
        "errors": [],
        "fetch_mismatch": [],
        "fetch_missing": [],
        "fetch_errors": [],
        "underpowered": [],
        "unknown_room": [],
        "write_missing_seq": [],
        "recipient_count_mismatch": [],
        "hint_before_send": [],
        "run_id_mismatch": [],
    }

    for record in writes + fetches + recipients:
        if record["run_id"] != manifest_run_id:
            flags["run_id_mismatch"].append(
                {"record_type": record["type"], "run_id": record["run_id"]}
            )

    writes_by_client: dict[tuple[Any, ...], dict[str, Any]] = {}
    for write in writes:
        key = (write["run_id"], write["rep"], write["client_key"])
        if key in writes_by_client:
            flags["duplicate"].append(
                {"record_type": "write", "key": list(key), "message": "duplicate write"}
            )
            continue
        writes_by_client[key] = write

    writes_by_message: dict[tuple[Any, ...], dict[str, Any]] = {}
    failed_writes = 0
    for write in writes_by_client.values():
        status = write.get("status")
        if status is None or not isinstance(status, int) or not (200 <= status < 300):
            failed_writes += 1
            continue
        if write.get("seq") is None:
            flags["write_missing_seq"].append(
                {"key": list((write["run_id"], write["rep"], write["room_id"], write.get("seq")))}
            )
            failed_writes += 1
            continue
        message_key = (write["run_id"], write["rep"], write["room_id"], write["seq"])
        if message_key in writes_by_message:
            flags["duplicate"].append(
                {
                    "record_type": "write",
                    "key": list(message_key),
                    "message": "duplicate message sequence",
                }
            )
            continue
        writes_by_message[message_key] = write

    room_readers = {room["id"]: list(room["readers"]) for room in manifest["rooms"]}
    phase_by_message: dict[tuple[Any, ...], str] = {}
    for message_key, write in writes_by_message.items():
        phase = write.get("phase")
        if not isinstance(phase, str) or phase == "":
            phase = "measure"
        phase_by_message[message_key] = phase
    expected: set[tuple[Any, ...]] = set()
    expected_by_message: dict[tuple[Any, ...], set[str]] = {}
    for write in writes_by_message.values():
        readers = room_readers.get(write["room_id"])
        if readers is None:
            flags["unknown_room"].append(
                {"key": list((write["run_id"], write["rep"], write["room_id"], write["seq"]))}
            )
            continue
        declared = write.get("recipients")
        if declared is not None and int(declared) != len(readers):
            flags["recipient_count_mismatch"].append(
                {
                    "key": list((write["run_id"], write["rep"], write["room_id"], write["seq"])),
                    "declared": int(declared),
                    "manifest": len(readers),
                }
            )
        message_key = (write["run_id"], write["rep"], write["room_id"], write["seq"])
        expected_by_message[message_key] = set(readers)
        for reader in readers:
            expected.add((*message_key, reader))

    recipient_by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for recipient in recipients:
        key = (
            recipient["run_id"],
            recipient["rep"],
            recipient["room_id"],
            recipient["seq"],
            recipient["recipient"],
        )
        if key in recipient_by_key:
            flags["duplicate"].append(
                {"record_type": "recipient", "key": list(key), "message": "duplicate recipient"}
            )
            continue
        recipient_by_key[key] = recipient

    for key in expected:
        if key not in recipient_by_key:
            flags["missing"].append(_key_dict(key))
    for key in recipient_by_key:
        if key not in expected:
            flags["extra"].append(_key_dict(key))

    fetch_by_key: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for fetch in fetches:
        key = (
            fetch["run_id"],
            fetch["rep"],
            fetch["room_id"],
            fetch["seq"],
            fetch["recipient"],
        )
        fetch_by_key.setdefault(key, []).append(fetch)
        # A request is also evidence for each body it applied. Legacy fetches
        # already have a separate record per applied message.
        if "applied_through" in fetch:
            for seq in range(fetch["after"] + 1, fetch["applied_through"] + 1):
                if seq != fetch["seq"]:
                    fetch_by_key.setdefault((*key[:3], seq, key[4]), []).append(fetch)
        if fetch["status"] != 200 or fetch.get("error") not in ("", None, "not_visible"):
            flags["fetch_errors"].append(
                {**_key_dict(key), "attempt": fetch["attempt"], "status": fetch["status"]}
            )

    completed_rows: list[dict[str, Any]] = []
    missing_fetch_count = 0
    hint_before_ack_count = 0
    fetch_attempts_total = len(fetches)
    fetch_mismatch_count = 0

    for key in sorted(expected):
        write = writes_by_message.get(_message_key(key))
        if write is None:
            flags["errors"].append({**_key_dict(key), "error": "missing write"})
            continue
        recipient = recipient_by_key.get(key)
        if recipient is None:
            continue
        attempts = sorted(
            fetch_by_key.get(key, []), key=lambda item: int(item["start_ns"])
        )
        missing_fetch = False
        for earlier, later in zip(attempts, attempts[1:]):
            if (
                earlier.get("status") == 200
                and int(earlier.get("messages", 0)) == 0
                and later.get("status") == 200
                and int(later.get("messages", 0)) > 0
            ):
                missing_fetch = True
                break
        if missing_fetch:
            missing_fetch_count += 1

        declared_fetches = int(recipient.get("fetch_count", 0))
        if declared_fetches != len(attempts):
            fetch_mismatch_count += 1
            flags["fetch_mismatch"].append(
                {
                    **_key_dict(key),
                    "recipient_fetch_count": declared_fetches,
                    "fetch_records": len(attempts),
                }
            )
        if recipient.get("status") == "ok" and len(attempts) == 0:
            flags["fetch_missing"].append(_key_dict(key))

        hint_ns = recipient.get("hint_ns")
        ack_ns = write.get("ack_ns")
        if hint_ns is not None and write.get("send_start_ns") is not None:
            if int(hint_ns) < int(write["send_start_ns"]):
                flags["hint_before_send"].append(_key_dict(key))
        hint_before_ack = hint_ns is not None and ack_ns is not None and int(hint_ns) < int(ack_ns)
        if hint_before_ack:
            hint_before_ack_count += 1

        applied_ns = recipient.get("applied_ns")
        if recipient.get("status") != "ok" or applied_ns is None:
            flags["errors"].append(
                {
                    **_key_dict(key),
                    "status": recipient.get("status"),
                    "error": recipient.get("error", ""),
                }
            )
            continue

        applied_ns = int(applied_ns)
        if attempts:
            last_end = max(int(attempt["end_ns"]) for attempt in attempts)
            if applied_ns < last_end:
                flags["errors"].append(
                    {**_key_dict(key), "error": "applied before last fetch ended"}
                )

        completed_rows.append(
            {
                "run_id": key[0],
                "rep": key[1],
                "room_id": key[2],
                "seq": key[3],
                "recipient": key[4],
                "phase": phase_by_message.get(_message_key(key), "measure"),
                "hint_ns": hint_ns,
                "ack_ns": ack_ns,
                "scheduled_ns": int(write["scheduled_ns"]),
                "send_start_ns": int(write["send_start_ns"]),
                "applied_ns": applied_ns,
                "body_bytes": int(write.get("body_bytes", 0)),
                "scheduled_to_body_ns": applied_ns - int(write["scheduled_ns"]),
                "actual_to_body_ns": applied_ns - int(write["send_start_ns"]),
                "hint_to_body_ns": (applied_ns - int(hint_ns)) if hint_ns is not None else None,
                "hint_latency_ns": (
                    int(hint_ns) - int(write["send_start_ns"]) if hint_ns is not None else None
                ),
                "hint_before_ack": hint_before_ack,
                "fetch_count": declared_fetches,
                "missing_fetch": missing_fetch,
                "status": recipient.get("status"),
            }
        )

    measure_rows = [row for row in completed_rows if row["phase"] == "measure"]
    warmup_rows = [row for row in completed_rows if row["phase"] != "measure"]
    scheduled_values = [row["scheduled_to_body_ns"] for row in measure_rows]
    actual_values = [row["actual_to_body_ns"] for row in measure_rows]
    hint_body_values = [
        row["hint_to_body_ns"] for row in measure_rows if row["hint_to_body_ns"] is not None
    ]
    hint_latency_values = [
        row["hint_latency_ns"] for row in measure_rows if row["hint_latency_ns"] is not None
    ]

    latency = {
        "scheduled_to_body_ns": percentile_block(scheduled_values, p99_min),
        "actual_to_body_ns": percentile_block(actual_values, p99_min),
        "hint_to_body_ns": percentile_block(hint_body_values, p99_min),
        "hint_latency_ns": percentile_block(hint_latency_values, p99_min),
    }
    for name, block in latency.items():
        if block["count"] and not block["underpowered"]:
            continue
        if block["count"]:
            flags["underpowered"].append({"metric": name, "count": block["count"], "minimum": p99_min})

    message_values: dict[tuple[Any, ...], list[float]] = {}
    for row in measure_rows:
        message_key = (row["run_id"], row["rep"], row["room_id"], row["seq"])
        message_values.setdefault(message_key, []).append(float(row["scheduled_to_body_ns"]))

    per_message_values: list[float] = []
    incomplete_messages = 0
    for message_key, readers in expected_by_message.items():
        if phase_by_message.get(message_key, "measure") != "measure":
            continue
        values = message_values.get(message_key, [])
        if len(values) != len(readers):
            incomplete_messages += 1
            continue
        per_message_values.append(max(values))

    per_message = {
        "count": len(per_message_values),
        "incomplete": incomplete_messages,
        "scheduled_to_all_ns": percentile_block(per_message_values, p99_min),
        "p99_exploratory": True,
    }
    if per_message_values and per_message["scheduled_to_all_ns"]["underpowered"]:
        flags["underpowered"].append(
            {
                "metric": "per_message_scheduled_to_all_ns",
                "count": per_message["count"],
                "minimum": p99_min,
            }
        )

    by_payload: dict[str, Any] = {}
    payload_groups: dict[int, list[float]] = {}
    for row in measure_rows:
        payload_groups.setdefault(row["body_bytes"], []).append(float(row["scheduled_to_body_ns"]))
    for payload, values in sorted(payload_groups.items()):
        by_payload[str(payload)] = percentile_block(values, p99_min)

    by_hint: dict[str, Any] = {}
    for flag_value in (True, False):
        values = [
            float(row["scheduled_to_body_ns"])
            for row in measure_rows
            if row["hint_before_ack"] is flag_value
        ]
        by_hint[str(flag_value).lower()] = percentile_block(values, p99_min)

    by_rep: dict[str, Any] = {}
    rep_groups: dict[int, list[dict[str, Any]]] = {}
    for row in measure_rows:
        rep_groups.setdefault(int(row["rep"]), []).append(row)
    for rep, rows in sorted(rep_groups.items()):
        by_rep[str(rep)] = {
            "completed": len(rows),
            "scheduled_to_body_ns": percentile_block(
                [float(row["scheduled_to_body_ns"]) for row in rows], p99_min
            ),
        }

    by_phase: dict[str, Any] = {}
    phase_groups: dict[str, list[dict[str, Any]]] = {}
    for row in completed_rows:
        phase_groups.setdefault(str(row["phase"]), []).append(row)
    for phase, rows in sorted(phase_groups.items()):
        by_phase[phase] = {
            "completed": len(rows),
            "scheduled_to_body_ns": percentile_block(
                [float(row["scheduled_to_body_ns"]) for row in rows], p99_min
            ),
        }

    recipient_groups = list(message_values.values())
    all_message_groups = [
        [max(values)]
        for key, values in message_values.items()
        if len(values) == len(expected_by_message.get(key, set()))
    ]
    bootstrap = {
        "per_recipient_p99_ns": _bootstrap_p99(
            recipient_groups, bootstrap_resamples, bootstrap_seed
        ),
        "per_message_p99_ns": _bootstrap_p99(
            all_message_groups, bootstrap_resamples, bootstrap_seed
        ),
    }

    completed_keys = {
        (row["run_id"], row["rep"], row["room_id"], row["seq"], row["recipient"])
        for row in completed_rows
    }
    expected_measure = {
        key for key in expected if phase_by_message.get(_message_key(key), "measure") == "measure"
    }
    missing_measure = sum(1 for key in expected_measure if key not in completed_keys)

    writes_sent = 0
    writes_skipped = 0
    writes_skipped_warmup = 0
    writes_skipped_measure = 0
    writes_http_failed = 0
    negative_lag = 0
    lag_values: list[float] = []
    measure_lag_values: list[float] = []
    for write in writes_by_client.values():
        status = write.get("status")
        error = str(write.get("error", ""))
        if error == "in_flight_limit":
            writes_skipped += 1
            if str(write.get("phase") or "measure") == "measure":
                writes_skipped_measure += 1
            else:
                writes_skipped_warmup += 1
        elif isinstance(status, int) and 200 <= status < 300:
            writes_sent += 1
        else:
            writes_http_failed += 1
        if write.get("send_start_ns") and write.get("scheduled_ns"):
            lag = int(write["send_start_ns"]) - int(write["scheduled_ns"])
            if lag < 0:
                negative_lag += 1
            lag_values.append(float(lag))
            if (write.get("phase") or "measure") == "measure":
                measure_lag_values.append(float(lag))
    lag_block = percentile_block(lag_values, 0)
    measure_lag = percentile_block(measure_lag_values, 0)
    lag_limit_ns = 10_000_000
    series = metric_series(metrics)
    metrics_summary = {"samples": len(metrics), "series": series}
    whole_run_cpu = cpu_headroom(series, cpuset)
    window = measure_window(generator_events, manifest_run_id)
    measure_metrics = []
    if window is not None:
        start, end = window
        measure_metrics = [
            row for row in metrics
            if row["run_id"] == manifest_run_id
            and isinstance(row.get("t_ns"), int) and start <= row["t_ns"] < end
        ]
    window_series = metric_series(measure_metrics)
    measured_cpu = cpu_headroom(window_series, cpuset)
    window_cpu = None
    if window is not None:
        window_cpu = {
            "start_ns": window[0],
            "end_ns": window[1],
            **measured_cpu,
        }
    strict_headroom = strict_headroom or any(
        row["run_id"] == manifest_run_id
        and row.get("source") == "collector"
        and row.get("name") == "headroom_policy_v2"
        for row in metrics
    )
    fsync = ((manifest.get("host") or {}).get("fsync") or {}).get("median_ms")
    checks = additional_headroom(
        window_series, fsync, [row for row in reader_events if row["run_id"] == manifest_run_id]
    )
    missing_telemetry = [name for name, value in checks.items() if value is None]
    if window is None:
        missing_telemetry.append("measure_window")
    cpu_roles = {"db", "api", "edge", "worker", "redis"} & cpuset.keys()
    sampled_roles = measured_cpu["container_cpu_percent"].keys()
    if not sampled_roles or cpu_roles - sampled_roles:
        missing_telemetry.append("measure_window_cpu")
    resource_breach = (
        (checks["pg_non_idle_wait_fraction"] or 0) > 0.10
        or (checks["swap_in_pages"] or 0) > 0
        or (checks["swap_out_pages"] or 0) > 0
        or (checks["host_qualification_fsync_median_ms"] or 0) > 2.0
        or (checks["reader_socket_losses_or_reconnects"] or 0) > 0
    )
    validity_cpu = measured_cpu if strict_headroom else whole_run_cpu
    cpu_saturated = validity_cpu["cpu_saturated"]
    extra_invalid = strict_headroom and (resource_breach or bool(missing_telemetry))
    container_cpu = validity_cpu["container_cpu_percent"]
    core1_mean = container_cpu.get("api", {}).get("mean", 0.0) + container_cpu.get(
        "edge", {}
    ).get("mean", 0.0)
    core2_mean = container_cpu.get("worker", {}).get("mean", 0.0) + container_cpu.get(
        "redis", {}
    ).get("mean", 0.0)
    harness_rusage = {}
    for label, records in (("generator", generator_events), ("readers", reader_events)):
        for event in records:
            if event.get("event") == "rusage":
                harness_rusage[label] = event.get("detail", {})
    validity_lag = measure_lag if strict_headroom else lag_block
    headroom = {
        **validity_cpu,
        "policy": "measure-window-v2" if strict_headroom else "legacy-v1",
        "whole_run_cpu": whole_run_cpu,
        "measure_window_cpu": window_cpu,
        "additional_checks": {**checks, "missing_telemetry": missing_telemetry},
        "measure_generator_lag_ns": measure_lag,
        "offered": len(writes_by_client),
        "sent": writes_sent,
        "http_failed": writes_http_failed,
        "skipped": writes_skipped,
        "skipped_warmup": writes_skipped_warmup,
        "skipped_measure": writes_skipped_measure,
        "negative_lag": negative_lag,
        "generator_lag_ns": lag_block,
        "lag_limit_ns": lag_limit_ns,
        "core_utilization_percent": {
            "core1_api_edge_mean": core1_mean,
            "core2_redis_worker_mean": core2_mean,
        },
        "harness_rusage": harness_rusage,
        "invalid": bool(
            writes_skipped
            or negative_lag
            or (lag_block["p99"] is not None and lag_block["p99"] > lag_limit_ns)
            or cpu_saturated
            or extra_invalid
        ),
        "measure_invalid": bool(
            writes_skipped_measure
            or (validity_lag["min"] is not None and validity_lag["min"] < 0)
            or (validity_lag["p99"] is not None and validity_lag["p99"] > lag_limit_ns)
            or cpu_saturated
            or extra_invalid
        ),
    }
    counts = {
        "writes": len(writes_by_client),
        "writes_sent": writes_sent,
        "writes_failed": failed_writes,
        "writes_http_failed": writes_http_failed,
        "writes_skipped": writes_skipped,
        "writes_skipped_warmup": writes_skipped_warmup,
        "writes_skipped_measure": writes_skipped_measure,
        "expected_recipients": len(expected),
        "expected_measure": len(expected_measure),
        "completed": len(completed_rows),
        "completed_measure": len(measure_rows),
        "warmup_completed": len(warmup_rows),
        "missing": len(flags["missing"]),
        "missing_measure": missing_measure,
        "duplicate": len(flags["duplicate"]),
        "extra": len(flags["extra"]),
        "errors": len(flags["errors"]),
        "fetch_attempts": fetch_attempts_total,
        "missing_fetch": missing_fetch_count,
        "hint_before_ack": hint_before_ack_count,
        "fetch_errors": len(flags["fetch_errors"]),
        "fetch_mismatch": fetch_mismatch_count,
        "fetch_missing": len(flags["fetch_missing"]),
    }

    summary = {
        "schema_version": SCHEMA_VERSION,
        "run_id": manifest_run_id,
        "manifest_sha256": manifest_sha,
        "git_sha": manifest.get("git_sha"),
        "counts": counts,
        "latency": latency,
        "per_message": per_message,
        "by_payload": by_payload,
        "by_hint_before_ack": by_hint,
        "by_rep": by_rep,
        "by_phase": by_phase,
        "metrics_summary": metrics_summary,
        "headroom": headroom,
        "bootstrap": bootstrap,
        "flags": flags,
    }

    if out_dir is not None:
        out_dir.mkdir(parents=True, exist_ok=True)
        _write_json(out_dir / "summary.json", summary)
        _write_json(out_dir / "flags.json", flags)
        _write_csv(
            out_dir / "recipients.csv",
            completed_rows,
            [
                "run_id",
                "rep",
                "room_id",
                "seq",
                "recipient",
                "phase",
                "hint_ns",
                "ack_ns",
                "scheduled_ns",
                "send_start_ns",
                "applied_ns",
                "scheduled_to_body_ns",
                "actual_to_body_ns",
                "hint_to_body_ns",
                "hint_latency_ns",
                "hint_before_ack",
                "fetch_count",
                "missing_fetch",
                "status",
            ],
        )
        _write_csv(
            out_dir / "writes.csv",
            [
                {
                    "run_id": write["run_id"],
                    "rep": write["rep"],
                    "room_id": write["room_id"],
                    "seq": write.get("seq"),
                    "phase": write.get("phase") or "measure",
                    "message_id": write.get("message_id"),
                    "scheduled_ns": write["scheduled_ns"],
                    "send_start_ns": write["send_start_ns"],
                    "ack_ns": write.get("ack_ns"),
                    "status": write.get("status"),
                    "body_bytes": write.get("body_bytes"),
                    "recipients": write.get("recipients"),
                    "error": write.get("error", ""),
                }
                for write in sorted(
                    writes_by_client.values(),
                    key=lambda item: (item["rep"], item["room_id"], item.get("seq") or 0),
                )
            ],
            [
                "run_id",
                "rep",
                "room_id",
                "seq",
                "phase",
                "message_id",
                "scheduled_ns",
                "send_start_ns",
                "ack_ns",
                "status",
                "body_bytes",
                "recipients",
                "error",
            ],
        )
        percentile_rows = []
        for metric_name, block in latency.items():
            percentile_rows.append({"metric": metric_name, **block})
        percentile_rows.append(
            {"metric": "per_message_scheduled_to_all_ns", **per_message["scheduled_to_all_ns"]}
        )
        _write_csv(
            out_dir / "percentiles.csv",
            percentile_rows,
            ["metric", "count", "min", "p50", "p95", "p99", "max", "mean", "underpowered"],
        )
        write_cdf_svg(
            [float(value) for value in scheduled_values],
            out_dir / "figures" / "latency-cdf.svg",
            f"{manifest_run_id}: scheduled send to body",
            p99_min,
        )

    return summary


def print_summary(summary: dict[str, Any]) -> None:
    counts = summary["counts"]
    latency = summary["latency"]
    per_message = summary["per_message"]
    print(f"run: {summary['run_id']}")
    print(f"manifest sha256: {summary['manifest_sha256']}")
    print(
        f"writes: {counts['writes']} (sent {counts['writes_sent']}, "
        f"skipped {counts['writes_skipped']}, http_failed {counts['writes_http_failed']})"
    )
    headroom = summary.get("headroom", {})
    if headroom:
        lag = headroom.get("generator_lag_ns", {})
        print(
            f"generator lag: p50={lag.get('p50')} p95={lag.get('p95')} "
            f"p99={lag.get('p99')} ns; skipped={headroom.get('skipped')} "
            f"cpu_saturated={headroom.get('cpu_saturated')} "
            f"invalid={headroom.get('invalid')}"
        )
    print(
        "recipients: "
        f"expected {counts['expected_recipients']} (measure {counts['expected_measure']}), "
        f"completed {counts['completed']} (measure {counts['completed_measure']}), "
        f"missing {counts['missing']} (measure {counts['missing_measure']}), "
        f"duplicate {counts['duplicate']}, "
        f"extra {counts['extra']}, "
        f"errors {counts['errors']}"
    )
    print(
        f"fetch attempts: {counts['fetch_attempts']}; "
        f"missing_fetch {counts['missing_fetch']}; "
        f"hint_before_ack {counts['hint_before_ack']}; "
        f"fetch_errors {counts['fetch_errors']}; "
        f"fetch_mismatch {counts['fetch_mismatch']}; "
        f"fetch_missing {counts['fetch_missing']}"
    )
    for metric_name in ("scheduled_to_body_ns", "actual_to_body_ns"):
        block = latency[metric_name]
        print(
            f"{metric_name}: "
            f"n={block['count']} p50={block['p50']} p95={block['p95']} "
            f"p99={block['p99']} underpowered={block['underpowered']}"
        )
    block = per_message["scheduled_to_all_ns"]
    print(
        f"per-message_scheduled_to_all_ns: "
        f"n={per_message['count']} incomplete={per_message['incomplete']} "
        f"p50={block['p50']} p95={block['p95']} p99={block['p99']} "
        f"exploratory={per_message['p99_exploratory']}"
    )
    if counts["missing"] or counts["duplicate"] or counts["extra"] or counts["errors"]:
        print("FLAGS present; see flags.json")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", required=True, type=Path)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--quiet", action="store_true")
    parser.add_argument(
        "--strict-headroom", action="store_true",
        help="enforce measure-window CPU and require headroom telemetry even for legacy runs",
    )
    args = parser.parse_args(argv)
    try:
        summary = analyze(args.run_dir, args.out, strict_headroom=args.strict_headroom)
    except AnalysisError as error:
        print(f"analysis error: {error}", file=sys.stderr)
        return 2
    if not args.quiet:
        print_summary(summary)
        if args.out is not None:
            print(f"outputs: {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
