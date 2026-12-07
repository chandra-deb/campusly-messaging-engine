#!/usr/bin/env python3
"""F3.2 companion telemetry analysis: clocks, bottlenecks, Gate 5 and figures.

Pure Python standard library.  Five role-local telemetry files each live in
their own monotonic clock domain; this script never subtracts monotonic
timestamps from two different hosts.  It maps the generator's scheduled
windows into wall time with the generator's own ``wall - mono`` brackets,
computes every counter rate from one role's own monotonic clock, and uses a
quiescent outer envelope (first to last sample) for exact integer conservation.

Outputs, all deterministic for the same input bytes:

    <out>/telemetry_summary.json        metrics, windows, provenance
    <out>/telemetry_checks.json         file/run-id/health/coverage/cap/hygiene
    <out>/gate5_reconciliation.json     6-point A2/A3 conservation check
    <out>/figures/latency-waterfall.svg
    <out>/figures/role-utilization.svg
    <out>/figures/fanout-conservation.svg

The script does not modify the run, does not contact a service and never
decides that a trial is accepted.  A missing telemetry role is reported as
``incomplete`` rather than being silently ignored.

Usage:
    python3 -B docs/experiments/f3.2/analysis/analyze_telemetry.py \
        --run-dir <run-dir> --out <analysis-dir> \
        [--summary <analysis/summary.json>] [--architecture A2|A3] \
        [--strict-redis-cap]

Exit codes:
    0  an analysis artifact was written (checks may still fail)
    2  a required file is missing/malformed, or arguments are incoherent
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import statistics
import sys
from html import escape
from pathlib import Path
from typing import Any, Iterable

ANALYSIS_VERSION = "f3.2-telemetry-analysis-v1"
SUMMARY_CONTRACT = "f3.2-telemetry-summary/v1"
CHECK_CONTRACT = "f3.2-telemetry-checks/v1"
GATE5_CONTRACT = "f3.2-gate5-reconciliation/v1"
SCRIPT = "docs/experiments/f3.2/analysis/analyze_telemetry.py"

ROLES = ("api", "edge", "postgres", "redis", "generator")
ARCHITECTURES = ("A2", "A3")
NTP_STEP_NS = 5_000_000
REDIS_MEMORY_CAP_BYTES = 2 * 1024**3
REDIS_CPU_CAP_VCPUS = 1.0
GENERATOR_CPU_LIMIT_PCT = 70.0
STEAL_LIMIT_PCT = 5.0

CPU_FIELDS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")


class TelemetryError(Exception):
    """Raised when the input cannot be analysed coherently."""


# ---------------------------------------------------------------------------
# Small helpers


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_bytes())
    except json.JSONDecodeError as error:
        raise TelemetryError(f"{path}: {error}") from error
    if not isinstance(value, dict):
        raise TelemetryError(f"{path}: expected a JSON object")
    return value


def _load_jsonl(path: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        try:
            value = json.loads(line)
        except json.JSONDecodeError as error:
            raise TelemetryError(f"{path}:{lineno}: {error}") from error
        if not isinstance(value, dict):
            raise TelemetryError(f"{path}:{lineno}: record must be an object")
        records.append(value)
    return records


def _percentile(values: Iterable[float], q: float) -> float | None:
    """Nearest-rank percentile to match analyze.py's headline method."""
    ordered = sorted(float(value) for value in values)
    if not ordered:
        return None
    rank = max(1, math.ceil(q / 100.0 * len(ordered)))
    return ordered[rank - 1]


def _describe_ns(values: Iterable[float]) -> dict[str, Any]:
    ordered = sorted(float(value) for value in values)
    if not ordered:
        return {"count": 0, "p50": None, "p95": None, "p99": None, "max": None,
                "mean": None, "min": None}
    return {
        "count": len(ordered),
        "p50": _percentile(ordered, 50),
        "p95": _percentile(ordered, 95),
        "p99": _percentile(ordered, 99),
        "max": ordered[-1],
        "mean": sum(ordered) / len(ordered),
        "min": ordered[0],
    }


def _ms(value_ns: float | None) -> float | None:
    return None if value_ns is None else round(value_ns / 1e6, 3)


def _ns(value_s: float | None) -> float | None:
    return None if value_s is None else value_s * 1e9


def _rate(numerator: float, denominator: float) -> float | None:
    if denominator <= 0:
        return None
    return numerator / denominator


def _int_or(value: Any, default: int = 0) -> int:
    return value if _is_int(value) else default


def _round(value: float | None, digits: int = 6) -> float | None:
    if value is None:
        return None
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    return round(float(value), digits)


def _labels_tuple(labels: dict[str, Any] | None) -> tuple[tuple[str, str], ...]:
    if not labels:
        return ()
    return tuple(sorted((str(key), str(value)) for key, value in labels.items()))


def _labels_dict(key: tuple[Any, ...]) -> dict[str, str]:
    return {name: value for name, value in key[2]}


def _match_labels(
    key: tuple[Any, ...],
    *,
    subset: dict[str, str] | None = None,
    exclude: Iterable[str] = (),
) -> bool:
    labels = _labels_dict(key)
    for name, value in (subset or {}).items():
        if labels.get(name) != value:
            return False
    for name in exclude:
        if name in labels:
            return False
    return True


# ---------------------------------------------------------------------------
# Loading


def load_manifest(run_dir: Path) -> dict[str, Any]:
    path = run_dir / "manifest.json"
    if not path.is_file():
        raise TelemetryError(f"missing required file: {path}")
    manifest = _load_json(path)
    for field in ("run_id", "cell", "rep", "seed", "rooms"):
        if field not in manifest:
            raise TelemetryError(f"{path}: missing {field}")
    if not isinstance(manifest["rooms"], list):
        raise TelemetryError(f"{path}: rooms must be a list")
    for index, room in enumerate(manifest["rooms"]):
        if not isinstance(room, dict) or not isinstance(room.get("room_id"), str):
            raise TelemetryError(f"{path}: rooms[{index}] needs a room_id")
        readers = room.get("readers")
        if not isinstance(readers, list) or not all(isinstance(r, str) for r in readers):
            raise TelemetryError(f"{path}: rooms[{index}].readers must be strings")
    return manifest


def load_send_done(run_dir: Path) -> dict[str, Any]:
    path = run_dir / "run" / "send.done"
    if not path.is_file():
        raise TelemetryError(f"missing required file: {path}")
    data = _load_json(path)
    for field in (
        "start_ns",
        "warmup_end_ns",
        "measure_end_ns",
        "actual_end_ns",
        "drain_cutoff_ns",
        "sent",
    ):
        if not _is_int(data.get(field)):
            raise TelemetryError(f"{path}: {field} must be an integer")
    if not (data["start_ns"] <= data["warmup_end_ns"] < data["measure_end_ns"]):
        raise TelemetryError(f"{path}: require start_ns <= warmup_end_ns < measure_end_ns")
    if data["drain_cutoff_ns"] < data["measure_end_ns"]:
        raise TelemetryError(f"{path}: drain_cutoff_ns precedes measure_end_ns")
    return data


def _sample_sort_key(record: dict[str, Any]) -> tuple[int, int]:
    seq = record.get("seq")
    return (_int_or(seq, 1 << 60), 0)


def load_role(run_dir: Path, role: str) -> dict[str, Any]:
    """Load one role file, tolerating absence and malformed samples.

    A missing file becomes ``present: False`` and never raises.  A malformed
    JSONL line does raise: silently dropping evidence would be worse than a
    loud exit.
    """
    relative = Path("telemetry") / f"{role}.jsonl"
    path = run_dir / relative
    block: dict[str, Any] = {
        "role": role,
        "file": str(relative),
        "present": False,
        "records": 0,
        "sha256": None,
        "samples": [],
        "raw_samples": 0,
        "config": {},
        "sync_uncertainty_ns": 0,
        "sample_start": None,
        "sample_stop": None,
        "startup_errors": [],
        "wall_mono_offset_drift_ns": 0,
        "window_anomaly_ns": 0,
        "parse_errors": [],
        "run_id_mismatched": 0,
        "run_id_missing": 0,
        "schema_errors": 0,
        "series": {},
        "kinds": {},
    }
    if not path.is_file():
        return block
    block["present"] = True
    block["sha256"] = _sha256_file(path)
    records = _load_jsonl(path)
    block["records"] = len(records)
    expected_run_id = None
    if starts_hint := [record for record in records if record.get("type") == "sample_start"]:
        expected_run_id = starts_hint[0].get("run_id")
    block["file_run_id"] = expected_run_id
    for record in records:
        if record.get("run_id") is None:
            block["run_id_missing"] += 1
        elif expected_run_id is not None and record.get("run_id") != expected_run_id:
            block["run_id_mismatched"] += 1
        if record.get("schema") != "f3.2-telemetry/1":
            block["schema_errors"] += 1

    starts = [record for record in records if record.get("type") == "sample_start"]
    stops = [record for record in records if record.get("type") == "sample_stop"]
    raw_samples = [record for record in records if record.get("type") == "sample"]
    block["raw_samples"] = len(raw_samples)
    if starts:
        start = starts[0]
        block["sample_start"] = {
            "present": True,
            "seq": start.get("seq"),
            "run_id": start.get("run_id"),
            "clock_domain": start.get("clock_domain"),
            "config": start.get("config") or {},
            "startup_errors": start.get("startup_errors") or [],
        }
        block["config"] = start.get("config") or {}
        uncertainty = block["config"].get("sync_uncertainty_ns", 0)
        if not _is_int(uncertainty) or uncertainty < 0:
            block["parse_errors"].append("sync_uncertainty_ns is not a non-negative integer")
        else:
            block["sync_uncertainty_ns"] = uncertainty
        block["startup_errors"] = start.get("startup_errors") or []
    if stops:
        stop = stops[-1]
        block["sample_stop"] = {
            "present": True,
            "seq": stop.get("seq"),
            "run_id": stop.get("run_id"),
            "samples": stop.get("samples"),
            "overruns": stop.get("overruns"),
            "errors": stop.get("errors"),
            "stop_reason": stop.get("stop_reason"),
            "records_written": stop.get("records_written"),
        }

    samples: list[dict[str, Any]] = []
    offsets: list[int] = []
    for index, sample in enumerate(raw_samples):
        required = (
            "t_mono_start_ns",
            "t_mono_end_ns",
            "t_wall_start_ns",
            "t_wall_end_ns",
        )
        missing = [field for field in required if not _is_int(sample.get(field))]
        if missing:
            block["parse_errors"].append(
                f"sample {sample.get('seq', index)}: missing {','.join(missing)}"
            )
            continue
        if sample["t_mono_end_ns"] < sample["t_mono_start_ns"]:
            block["parse_errors"].append(
                f"sample {sample.get('seq', index)}: monotonic bracket is reversed"
            )
            continue
        if sample["t_wall_end_ns"] < sample["t_wall_start_ns"]:
            block["parse_errors"].append(
                f"sample {sample.get('seq', index)}: wall bracket is reversed"
            )
            continue
        for key in ("wall_mono_offset_start_ns", "wall_mono_offset_end_ns"):
            value = sample.get(key)
            if _is_int(value):
                offsets.append(value)
        anomaly = abs(
            (sample["t_wall_end_ns"] - sample["t_wall_start_ns"])
            - (sample["t_mono_end_ns"] - sample["t_mono_start_ns"])
        )
        block["window_anomaly_ns"] = max(block["window_anomaly_ns"], anomaly)
        samples.append(sample)

    samples.sort(key=_sample_sort_key)
    block["samples"] = samples
    if offsets:
        block["wall_mono_offset_drift_ns"] = max(offsets) - min(offsets)

    series: dict[tuple[str, str, tuple[tuple[str, str], ...]], list[tuple[int, Any]]] = {}
    for index, sample in enumerate(samples):
        for metric in sample.get("metrics") or []:
            if not isinstance(metric, dict):
                block["parse_errors"].append(f"sample {sample.get('seq')}: metric is not an object")
                continue
            name = metric.get("name")
            source = metric.get("source")
            value = metric.get("value")
            if not isinstance(name, str) or not isinstance(source, str) or not _is_number(value):
                block["parse_errors"].append(
                    f"sample {sample.get('seq')}: invalid metric record"
                )
                continue
            key = (source, name, _labels_tuple(metric.get("labels")))
            series.setdefault(key, []).append((index, value))
            kind = metric.get("kind")
            if kind in ("counter", "gauge"):
                block["kinds"][key] = kind
    block["series"] = series
    return block


def load_probes(run_dir: Path) -> dict[str, Any]:
    directory = run_dir / "probes"
    block: dict[str, Any] = {
        "present": directory.is_dir(),
        "files": [],
        "records": 0,
        "attempts": 0,
        "failures": 0,
        "targets": {},
        "tcp_retransmits_total": 0,
        "errors": [],
    }
    if not directory.is_dir():
        return block
    for path in sorted(directory.glob("*.jsonl")):
        block["files"].append(path.name)
        for record in _load_jsonl(path):
            block["records"] += 1
            if record.get("type") != "probe":
                continue
            block["attempts"] += 1
            alias = str(record.get("target_alias") or "unknown")
            target = block["targets"].setdefault(
                alias,
                {
                    "attempts": 0,
                    "failures": 0,
                    "dns_ms": [],
                    "tcp_connect_ms": [],
                    "tls_ms": [],
                    "http_ttfb_ms": [],
                    "http_total_ms": [],
                    "tcp_retransmits": 0,
                    "statuses": {},
                },
            )
            target["attempts"] += 1
            if not record.get("ok"):
                block["failures"] += 1
                target["failures"] += 1
                if record.get("error_class"):
                    block["errors"].append(
                        {"target_alias": alias, "error_class": record["error_class"]}
                    )
            durations = record.get("durations_ns") or {}
            mapping = {
                "dns_ns": "dns_ms",
                "connect_ns": "tcp_connect_ms",
                "tls_ns": "tls_ms",
                "http_ttfb_ns": "http_ttfb_ms",
                "http_total_ns": "http_total_ms",
            }
            for source, destination in mapping.items():
                value = durations.get(source)
                if _is_number(value):
                    target[destination].append(float(value) / 1e6)
            retransmits = record.get("tcp_retransmits")
            if _is_number(retransmits):
                target["tcp_retransmits"] += int(retransmits)
                block["tcp_retransmits_total"] += int(retransmits)
            status = record.get("http_status")
            if _is_number(status):
                key = str(int(status))
                target["statuses"][key] = target["statuses"].get(key, 0) + 1
    for target in block["targets"].values():
        for field in (
            "dns_ms",
            "tcp_connect_ms",
            "tls_ms",
            "http_ttfb_ms",
            "http_total_ms",
        ):
            values = target.pop(field)
            stats = _describe_ns(values)
            target[field] = {
                "count": stats["count"],
                "p50_ms": stats["p50"],
                "p95_ms": stats["p95"],
                "max_ms": stats["max"],
            }
    return block


# ---------------------------------------------------------------------------
# Clock-domain alignment


def _map_mono_to_wall(generator: dict[str, Any], mono_ns: int) -> int | None:
    """Map a generator monotonic timestamp through the nearest own bracket.

    Only the generator's own samples are used.  The offset is constant in a
    healthy run; a step is measured separately and reported, never hidden.
    """
    samples = generator["samples"]
    if not samples:
        return None
    chosen = samples[0]
    for sample in samples:
        if sample["t_mono_start_ns"] <= mono_ns:
            chosen = sample
        else:
            break
    if mono_ns <= chosen["t_mono_end_ns"] or mono_ns < chosen["t_mono_start_ns"]:
        offset = chosen.get("wall_mono_offset_start_ns")
    else:
        offset = chosen.get("wall_mono_offset_end_ns")
    if not _is_int(offset):
        offset = chosen["t_wall_start_ns"] - chosen["t_mono_start_ns"]
    return mono_ns + offset


def align_windows(
    send_done: dict[str, Any], roles: dict[str, dict[str, Any]]
) -> dict[str, Any]:
    generator = roles["generator"]
    measure_ns = send_done["measure_end_ns"] - send_done["warmup_end_ns"]
    drain_ns = send_done["drain_cutoff_ns"] - send_done["measure_end_ns"]
    if not generator["present"] or not generator["samples"]:
        return {
            "generator_monotonic_ns": {
                "start": send_done["start_ns"],
                "warmup_end": send_done["warmup_end_ns"],
                "measure_end": send_done["measure_end_ns"],
                "actual_end": send_done["actual_end_ns"],
                "drain_cutoff": send_done["drain_cutoff_ns"],
            },
            "wall_ns": {
                "start": None,
                "warmup_end": None,
                "measure_end": None,
                "drain_cutoff": None,
            },
            "measure_ns": measure_ns,
            "drain_ns": drain_ns,
            "mapping_available": False,
            "generator": {
                "clock_domain": None,
                "sync_uncertainty_ns": generator["sync_uncertainty_ns"],
                "wall_mono_offset_drift_ns": generator["wall_mono_offset_drift_ns"],
                "ntp_step_detected": generator["wall_mono_offset_drift_ns"] > NTP_STEP_NS,
                "samples": 0,
                "offset_mapping": "unavailable: generator telemetry missing or empty",
            },
        }
    mapping = {}
    for field in ("start_ns", "warmup_end_ns", "measure_end_ns", "drain_cutoff_ns"):
        mapped = _map_mono_to_wall(generator, send_done[field])
        if mapped is None:
            raise TelemetryError(f"cannot map {field} into generator wall time")
        mapping[field] = mapped
    drift = generator["wall_mono_offset_drift_ns"]
    generator_block = {
        "clock_domain": (generator.get("sample_start") or {}).get("clock_domain"),
        "sync_uncertainty_ns": generator["sync_uncertainty_ns"],
        "wall_mono_offset_drift_ns": drift,
        "ntp_step_detected": drift > NTP_STEP_NS,
        "samples": len(generator["samples"]),
        "offset_mapping": "own wall_mono_offset_start_ns/end_ns brackets",
    }
    return {
        "generator_monotonic_ns": {
            "start": send_done["start_ns"],
            "warmup_end": send_done["warmup_end_ns"],
            "measure_end": send_done["measure_end_ns"],
            "actual_end": send_done["actual_end_ns"],
            "drain_cutoff": send_done["drain_cutoff_ns"],
        },
        "wall_ns": {
            "start": mapping["start_ns"],
            "warmup_end": mapping["warmup_end_ns"],
            "measure_end": mapping["measure_end_ns"],
            "drain_cutoff": mapping["drain_cutoff_ns"],
        },
        # Durations never come from wall time: a generator NTP step must not
        # change the declared measure or drain length.
        "measure_ns": measure_ns,
        "drain_ns": drain_ns,
        "mapping_available": True,
        "generator": generator_block,
    }


def select_windows(
    windows: dict[str, Any], roles: dict[str, dict[str, Any]]
) -> dict[str, dict[str, Any]]:
    """Choose per-role interior and outer sample indices.

    ``interior`` excludes the alignment-uncertain boundary bands and is used
    for rates.  ``fallback_bracket`` names the closest bracketing samples for
    short runs with fewer than two interior samples.  ``outer`` is first to
    last sample and is used for exact integer conservation.
    """
    warmup = windows["wall_ns"]["warmup_end"]
    measure_end = windows["wall_ns"]["measure_end"]
    start = windows["wall_ns"]["start"]
    cutoff = windows["wall_ns"]["drain_cutoff"]
    generator_uncertainty = windows["generator"]["sync_uncertainty_ns"]
    generator_drift = windows["generator"]["wall_mono_offset_drift_ns"]
    selected: dict[str, dict[str, Any]] = {}
    for role_name in ROLES:
        role = roles[role_name]
        samples = role["samples"]
        # The generator's own offset drift is already the cross-host anchor
        # drift; adding it twice would shrink every window without evidence.
        role_drift = 0 if role_name == "generator" else role["wall_mono_offset_drift_ns"]
        delta = (
            generator_uncertainty
            + role["sync_uncertainty_ns"]
            + generator_drift
            + role_drift
        )
        if warmup is None or measure_end is None or start is None or cutoff is None:
            outer = [0, len(samples) - 1] if len(samples) >= 2 else list(range(len(samples)))
            selected[role_name] = {
                "delta_ns": delta,
                "sync_uncertainty_ns": role["sync_uncertainty_ns"],
                "generator_sync_uncertainty_ns": generator_uncertainty,
                "generator_offset_drift_ns": generator_drift,
                "role_offset_drift_ns": role["wall_mono_offset_drift_ns"],
                "window_mode": "unavailable",
                "interior_indices": [],
                "interior_seqs": [],
                "interior_samples": 0,
                "interior_coverage_ns": 0,
                "interior_coverage_ratio": None,
                "outer_indices": outer,
                "outer_seqs": [samples[index].get("seq") for index in outer],
                "outer_quiescent_start": False,
                "outer_quiescent_end": False,
                "sample_count": len(samples),
                "clock_domain": (role.get("sample_start") or {}).get("clock_domain"),
                "wall_mono_offset_drift_ns": role["wall_mono_offset_drift_ns"],
            }
            continue
        interior = [
            index
            for index, sample in enumerate(samples)
            if sample["t_wall_start_ns"] >= warmup + delta
            and sample["t_wall_end_ns"] <= measure_end - delta
        ]
        mode = "interior"
        if len(interior) < 2:
            before = next(
                (
                    index
                    for index in range(len(samples) - 1, -1, -1)
                    if samples[index]["t_wall_end_ns"] <= warmup - delta
                ),
                None,
            )
            after = next(
                (
                    index
                    for index, sample in enumerate(samples)
                    if sample["t_wall_start_ns"] >= measure_end + delta
                ),
                None,
            )
            if before is not None and after is not None and after > before:
                mode = "fallback_bracket"
                interior = [before, after]
            else:
                # The file does not cover both edges of the measure window.
                # Rates over an uncovered window would be fabricated, so keep
                # the empty set and report the window as unavailable.
                mode = "unavailable"
                interior = []
        outer = [0, len(samples) - 1] if len(samples) >= 2 else list(range(len(samples)))
        coverage_ns = 0
        if interior:
            # Coverage is a duration and therefore must come from the role's
            # own monotonic clock, never from two wall anchors.
            coverage_ns = (
                samples[interior[-1]]["t_mono_end_ns"]
                - samples[interior[0]]["t_mono_start_ns"]
            )
        quiescent_start = bool(
            samples and samples[0]["t_wall_end_ns"] <= start - delta
        )
        quiescent_end = bool(
            samples and samples[-1]["t_wall_start_ns"] >= cutoff + delta
        )
        selected[role_name] = {
            "delta_ns": delta,
            "sync_uncertainty_ns": role["sync_uncertainty_ns"],
            "generator_sync_uncertainty_ns": generator_uncertainty,
            "generator_offset_drift_ns": generator_drift,
            "role_offset_drift_ns": role["wall_mono_offset_drift_ns"],
            "window_mode": mode,
            "interior_indices": interior,
            "interior_seqs": [samples[index].get("seq") for index in interior],
            "interior_samples": len(interior),
            "interior_coverage_ns": coverage_ns,
            "interior_coverage_ratio": _round(
                _rate(coverage_ns, windows["measure_ns"])
            ),
            "outer_indices": outer,
            "outer_seqs": [samples[index].get("seq") for index in outer],
            "outer_quiescent_start": quiescent_start,
            "outer_quiescent_end": quiescent_end,
            "sample_count": len(samples),
            "clock_domain": (role.get("sample_start") or {}).get("clock_domain"),
            "wall_mono_offset_drift_ns": role["wall_mono_offset_drift_ns"],
        }
    return selected


# ---------------------------------------------------------------------------
# Series access


def _matching_series(
    role: dict[str, Any],
    name: str,
    *,
    source: str | None = None,
    labels: dict[str, str] | None = None,
    exclude: Iterable[str] = (),
) -> list[tuple[tuple[str, str, tuple[tuple[str, str], ...]], list[tuple[int, Any]]]]:
    matches = []
    for key, points in role["series"].items():
        if key[1] != name:
            continue
        if source is not None and key[0] != source:
            continue
        if not _match_labels(key, subset=labels, exclude=exclude):
            continue
        matches.append((key, points))
    matches.sort(key=lambda item: item[0])
    return matches


def _series_window(
    role: dict[str, Any],
    points: list[tuple[int, Any]],
    indices: list[int],
) -> dict[str, Any] | None:
    if not indices:
        return None
    low, high = min(indices), max(indices)
    inside = [(index, value) for index, value in points if low <= index <= high]
    if len(inside) < 2:
        return None
    first_index, first = inside[0]
    last_index, last = inside[-1]
    if last_index == first_index:
        return None
    seconds = (
        role["samples"][last_index]["t_mono_start_ns"]
        - role["samples"][first_index]["t_mono_start_ns"]
    ) / 1e9
    return {
        "delta": last - first,
        "first": first,
        "last": last,
        "seconds": _round(seconds),
        "rate_per_s": _round(_rate(last - first, seconds)),
        # A counter that goes backwards means the producing container
        # restarted mid-trial; the delta is no longer a rate numerator.
        "counter_reset": last < first,
        "first_seq": role["samples"][first_index].get("seq"),
        "last_seq": role["samples"][last_index].get("seq"),
        "samples": len(inside),
    }


def counter_series(
    role: dict[str, Any],
    selected: dict[str, Any],
    name: str,
    *,
    source: str | None = None,
    labels: dict[str, str] | None = None,
    window: str = "interior",
) -> dict[str, Any] | None:
    matches = _matching_series(role, name, source=source, labels=labels)
    if not matches:
        return None
    indices = (
        selected["outer_indices"] if window == "outer" else selected["interior_indices"]
    )
    blocks = []
    for key, points in matches:
        block = _series_window(role, points, indices)
        if block is not None:
            block["labels"] = _labels_dict(key)
            blocks.append(block)
    if not blocks:
        return None
    delta = sum(block["delta"] for block in blocks)
    seconds = max(block["seconds"] for block in blocks)
    return {
        "delta": delta,
        "rate_per_s": _round(_rate(delta, seconds)),
        "seconds": _round(seconds),
        "series": blocks,
        "window": window,
        "samples": sum(block["samples"] for block in blocks),
    }


def gauge_series(
    role: dict[str, Any],
    selected: dict[str, Any],
    name: str,
    *,
    source: str | None = None,
    labels: dict[str, str] | None = None,
    window: str = "auto",
) -> dict[str, Any] | None:
    matches = _matching_series(role, name, source=source, labels=labels)
    if not matches:
        return None
    if window == "outer":
        indices = selected["outer_indices"]
    elif window == "interior":
        indices = selected["interior_indices"]
    else:
        indices = selected["interior_indices"] or selected["outer_indices"]
    if not indices:
        return None
    low, high = min(indices), max(indices)
    values: list[float] = []
    per_series = []
    for key, points in matches:
        inside = [value for index, value in points if low <= index <= high]
        if not inside:
            continue
        values.extend(inside)
        steady = statistics.median(inside)
        if isinstance(steady, float) and steady.is_integer():
            steady = int(steady)
        per_series.append(
            {
                "labels": _labels_dict(key),
                "steady": steady,
                "peak": max(inside),
                "min": min(inside),
                "end": inside[-1],
                "samples": len(inside),
            }
        )
    if not values:
        return None
    steady = statistics.median(values)
    if isinstance(steady, float) and steady.is_integer():
        steady = int(steady)
    return {
        "steady": steady,
        "peak": max(values),
        "min": min(values),
        "mean": _round(sum(values) / len(values)),
        "end": values[-1],
        "samples": len(values),
        "series": per_series,
    }


def _counter_total(
    role: dict[str, Any],
    selected: dict[str, Any],
    name: str,
    *,
    source: str | None = None,
    window: str = "outer",
) -> dict[str, Any] | None:
    return counter_series(role, selected, name, source=source, window=window)


# ---------------------------------------------------------------------------
# Histograms


def _parse_le(raw: str) -> float:
    if raw in ("+Inf", "Inf", "inf"):
        return math.inf
    try:
        return float(raw)
    except ValueError:
        return math.nan


def histogram_summary(
    role: dict[str, Any],
    selected: dict[str, Any],
    family: str,
    *,
    source: str | None = None,
    labels: dict[str, str] | None = None,
    window: str = "interior",
) -> dict[str, Any] | None:
    """Linear-interpolated quantiles plus the exact sum/count mean.

    Bucket boundaries are sampled on one role's own clock.  The reported
    ``upper_bound_ms`` is the bucket edge that contains the quantile; the
    interpolated value assumes a uniform distribution inside that bucket.
    """
    indices = (
        selected["outer_indices"] if window == "outer" else selected["interior_indices"]
    )
    if not indices:
        return None
    low, high = min(indices), max(indices)

    buckets: dict[float, float] = {}
    for key, points in role["series"].items():
        if key[1] != family + "_bucket":
            continue
        if source is not None and key[0] != source:
            continue
        if not _match_labels(key, subset=labels):
            continue
        le = _labels_dict(key).get("le")
        if le is None:
            continue
        parsed = _parse_le(le)
        if math.isnan(parsed):
            continue
        inside = [value for index, value in points if low <= index <= high]
        if len(inside) < 2:
            continue
        buckets[parsed] = buckets.get(parsed, 0.0) + (inside[-1] - inside[0])

    count = 0.0
    for key, points in role["series"].items():
        if key[1] != family + "_count":
            continue
        if source is not None and key[0] != source:
            continue
        if not _match_labels(key, subset=labels):
            continue
        inside = [value for index, value in points if low <= index <= high]
        if len(inside) >= 2:
            count += inside[-1] - inside[0]
    total_sum = 0.0
    has_sum = False
    for key, points in role["series"].items():
        if key[1] != family + "_sum":
            continue
        if source is not None and key[0] != source:
            continue
        if not _match_labels(key, subset=labels):
            continue
        inside = [value for index, value in points if low <= index <= high]
        if len(inside) >= 2:
            total_sum += inside[-1] - inside[0]
            has_sum = True
    if not buckets:
        return None
    ordered = sorted(buckets.items())
    cumulative: list[tuple[float, float]] = []
    running = 0.0
    for le, value in ordered:
        running = max(running, value)
        cumulative.append((le, running))
    infinity_count = cumulative[-1][1] if math.isinf(cumulative[-1][0]) else None
    if count <= 0:
        count = cumulative[-1][1]
    if count <= 0:
        return None
    # The +Inf bucket is the authoritative observation total when the exporter
    # emits it; a stale or missing ``_count`` must not shorten the ranks.
    if infinity_count is not None and infinity_count > 0:
        rank_count = infinity_count
        rank_source = "+Inf bucket"
    else:
        rank_count = count
        rank_source = "_count"

    def quantile(q: float) -> dict[str, Any]:
        rank = q / 100.0 * rank_count
        previous_le = 0.0
        previous_cumulative = 0.0
        for le, cum in cumulative:
            if cum >= rank:
                if math.isinf(le):
                    # The quantile lands beyond the highest finite bucket;
                    # only a lower bound (the last finite edge) is knowable.
                    return {
                        "interpolated_ms": round(previous_le * 1e3, 3),
                        "upper_bound_ms": None,
                        "overflow": True,
                        "method": "linear_bucket_interpolation_approx",
                    }
                span = cum - previous_cumulative
                fraction = 0.0 if span <= 0 else (rank - previous_cumulative) / span
                value = previous_le + (le - previous_le) * fraction
                return {
                    "interpolated_ms": round(value * 1e3, 3),
                    "upper_bound_ms": round(le * 1e3, 3),
                    "overflow": False,
                    "method": "linear_bucket_interpolation_approx",
                }
            previous_le = le
            previous_cumulative = cum
        return {
            "interpolated_ms": None,
            "upper_bound_ms": None,
            "overflow": True,
            "method": "linear_bucket_interpolation_approx",
        }

    return {
        "count": _round(count, 3),
        "rank_count": _round(rank_count, 3),
        "rank_source": rank_source,
        "mean_ms": (
            round(total_sum / count * 1e3, 3) if has_sum and count > 0 else None
        ),
        "p50": quantile(50),
        "p95": quantile(95),
        "p99": quantile(99),
        "buckets": [
            {"le": le if not math.isinf(le) else "+Inf", "count": _round(value, 3)}
            for le, value in cumulative
        ],
    }


# ---------------------------------------------------------------------------
# Host and cgroup resources


def _role_outer(selected: dict[str, Any]) -> list[int]:
    return selected["outer_indices"]


def host_resources(
    role: dict[str, Any], selected: dict[str, Any]
) -> dict[str, Any]:
    outer = selected["outer_indices"]
    interior = selected["interior_indices"]

    def cpu_field(name: str) -> float:
        block = counter_series(role, selected, f"host_cpu_{name}_ticks_total",
                               source="host", window="interior")
        return 0.0 if block is None else float(block["delta"])

    fields = {name: cpu_field(name) for name in CPU_FIELDS}
    total = sum(fields.values())
    cpu = {
        "ticks": {name: fields[name] for name in CPU_FIELDS},
        "total_ticks": total,
        "busy_pct": None,
        "user_pct": None,
        "system_pct": None,
        "iowait_pct": None,
        "steal_pct": None,
    }
    if total > 0:
        cpu["busy_pct"] = _round(100.0 * (total - fields["idle"] - fields["iowait"]) / total)
        cpu["user_pct"] = _round(100.0 * (fields["user"] + fields["nice"]) / total)
        cpu["system_pct"] = _round(100.0 * fields["system"] / total)
        cpu["iowait_pct"] = _round(100.0 * fields["iowait"] / total)
        cpu["steal_pct"] = _round(100.0 * fields["steal"] / total)
    cpu["logical_cpus"] = (
        gauge_series(role, selected, "host_logical_cpus", source="host") or {}
    ).get("end")
    cpu["host_user_hz"] = (
        gauge_series(role, selected, "host_user_hz", source="host") or {}
    ).get("end")

    memory_available = None
    matches = _matching_series(role, "host_memory_available_bytes", source="host")
    if matches:
        values = [
            value
            for _key, points in matches
            for index, value in points
            if min(interior or outer) <= index <= max(interior or outer)
        ]
        if values:
            memory_available = min(values)

    swap_in = counter_series(role, selected, "host_vmstat_pswpin_total",
                             source="host", window="outer")
    swap_out = counter_series(role, selected, "host_vmstat_pswpout_total",
                              source="host", window="outer")
    swap_delta = None
    if swap_in is not None or swap_out is not None:
        swap_delta = float((swap_in or {}).get("delta", 0)) + float(
            (swap_out or {}).get("delta", 0)
        )

    nic_series = _matching_series(role, "host_nic_rx_bytes_total", source="host")
    seconds = None
    if nic_series:
        block = counter_series(role, selected, "host_nic_rx_bytes_total",
                               source="host", window="interior")
        if block is not None:
            seconds = block["seconds"]
    nic: dict[str, Any] = {
        "rx_bytes_per_s": None,
        "tx_bytes_per_s": None,
        "rx_errors_delta": None,
        "tx_errors_delta": None,
        "rx_dropped_delta": None,
        "tx_dropped_delta": None,
        "interfaces": len(nic_series),
    }
    if seconds and seconds > 0:
        for direction, out_key in (("rx", "rx_bytes_per_s"), ("tx", "tx_bytes_per_s")):
            block = counter_series(
                role, selected, f"host_nic_{direction}_bytes_total",
                source="host", window="interior",
            )
            if block is not None:
                nic[out_key] = _round(block["delta"] / seconds)
    for direction in ("rx", "tx"):
        for stat in ("errors", "dropped"):
            block = counter_series(
                role, selected, f"host_nic_{direction}_{stat}_total",
                source="host", window="interior",
            )
            if block is not None:
                nic[f"{direction}_{stat}_delta"] = block["delta"]

    return {
        "cpu": cpu,
        "memory_available_min_bytes": memory_available,
        "swap_delta": swap_delta,
        "nic": nic,
    }


def container_resources(
    role: dict[str, Any], selected: dict[str, Any]
) -> dict[str, dict[str, Any]]:
    """Group cgroup series by container label, or by legacy scope label."""
    groups: dict[str, list[tuple[Any, list[tuple[int, Any]]]]] = {}
    for key, points in role["series"].items():
        if key[0] != "cgroup":
            continue
        labels = _labels_dict(key)
        if "container" in labels:
            alias = labels["container"]
        elif labels.get("scope") in ("self", "pid", "explicit"):
            # Legacy --cgroup-pid/--cgroup-path selectors label a single
            # reader as self/pid/explicit; the role itself owns that cgroup.
            alias = role["role"]
        elif "scope" in labels:
            alias = labels["scope"]
        else:
            alias = role["role"]
        groups.setdefault(alias, []).append((key, points))

    logical = (
        gauge_series(role, selected, "host_logical_cpus", source="host") or {}
    ).get("end")
    result: dict[str, dict[str, Any]] = {}
    for alias in sorted(groups):
        group_keys = groups[alias]
        group_role = {
            "role": role["role"],
            "samples": role["samples"],
            "series": {key: points for key, points in group_keys},
        }
        interior = selected["interior_indices"]
        usage = counter_series(group_role, selected, "cgroup_cpu_usage_usec_total",
                               source="cgroup", window="interior")
        quota = gauge_series(group_role, selected, "cgroup_cpu_quota_vcpus",
                             source="cgroup")
        memory_max = gauge_series(group_role, selected, "cgroup_memory_max_bytes",
                                  source="cgroup")
        memory_current = gauge_series(group_role, selected,
                                      "cgroup_memory_current_bytes", source="cgroup")
        periods = counter_series(group_role, selected, "cgroup_cpu_periods_total",
                                 source="cgroup", window="interior")
        throttled_periods = counter_series(
            group_role, selected, "cgroup_cpu_throttled_periods_total",
            source="cgroup", window="interior",
        )
        throttled_usec = counter_series(
            group_role, selected, "cgroup_cpu_throttled_usec_total",
            source="cgroup", window="interior",
        )
        oom = counter_series(group_role, selected,
                             "cgroup_memory_events_oom_kill_total",
                             source="cgroup", window="outer")
        quota_vcpus = quota.get("end") if quota else None
        effective = (
            float(quota_vcpus)
            if _is_number(quota_vcpus) and float(quota_vcpus) > 0
            else float(logical or 1)
        )
        cpu_pct = None
        cpu_pct_single = None
        if usage is not None and usage["seconds"] and usage["seconds"] > 0:
            cpu_pct_single = _round(usage["delta"] / (usage["seconds"] * 1e6) * 100.0)
            cpu_pct = _round(
                usage["delta"] / (usage["seconds"] * 1e6 * effective) * 100.0
            )
        throttled_ratio = None
        if (
            throttled_periods is not None
            and periods is not None
            and periods["delta"] > 0
        ):
            throttled_ratio = _round(throttled_periods["delta"] / periods["delta"])
        throttled_usec_ratio = None
        if (
            throttled_usec is not None
            and usage is not None
            and usage["seconds"] and usage["seconds"] > 0
        ):
            throttled_usec_ratio = _round(
                throttled_usec["delta"] / (usage["seconds"] * 1e6 * effective)
            )
        gpu = gauge_series(group_role, selected, "cgroup_memory_events_max_total",
                           source="cgroup")
        result[alias] = {
            "labels": _labels_dict(group_keys[0][0]),
            "cpu_pct": cpu_pct,
            "cpu_pct_of_one_vcpu": cpu_pct_single,
            "effective_vcpus": _round(effective),
            "quota_vcpus": quota_vcpus,
            "quota_is_unlimited": _is_number(quota_vcpus) and float(quota_vcpus) < 0,
            "usage_usec_delta": None if usage is None else usage["delta"],
            "memory_max_bytes": memory_max.get("end") if memory_max else None,
            "memory_max_is_unlimited": (
                memory_max is not None and _is_number(memory_max.get("end"))
                and int(memory_max["end"]) < 0
            ),
            "memory_current_max_bytes": memory_current.get("peak") if memory_current else None,
            "memory_events_max": gpu.get("peak") if gpu else None,
            "throttled_periods_delta": (
                throttled_periods.get("delta") if throttled_periods else None
            ),
            "throttled_usec_delta": (
                throttled_usec.get("delta") if throttled_usec else None
            ),
            "throttled_ratio": throttled_ratio,
            "throttled_usec_ratio": throttled_usec_ratio,
            "oom_kill_delta": oom.get("delta") if oom else None,
            "samples": len(interior),
        }
    return result


def per_sample_cgroup_cpu(
    role: dict[str, Any], alias: str
) -> list[tuple[int, float]]:
    """Raw container CPU% between consecutive samples on the role clock."""
    usage = None
    for key, points in role["series"].items():
        labels = _labels_dict(key)
        if key[0] != "cgroup" or key[1] != "cgroup_cpu_usage_usec_total":
            continue
        candidate = labels.get("container")
        if candidate is None:
            scope = labels.get("scope")
            candidate = (
                role["role"]
                if scope in ("self", "pid", "explicit")
                else scope
            )
        if candidate == alias:
            usage = points
            break
    if usage is None:
        return []
    series: list[tuple[int, float]] = []
    for (index_a, value_a), (index_b, value_b) in zip(usage, usage[1:]):
        seconds = (
            role["samples"][index_b]["t_mono_start_ns"]
            - role["samples"][index_a]["t_mono_start_ns"]
        ) / 1e9
        if seconds <= 0:
            continue
        series.append((index_b, (value_b - value_a) / (seconds * 1e6) * 100.0))
    return series


def per_sample_host_cpu(role: dict[str, Any]) -> list[tuple[int, float]]:
    fields = {}
    for name in CPU_FIELDS:
        matches = _matching_series(role, f"host_cpu_{name}_ticks_total", source="host")
        if matches:
            fields[name] = matches[0][1]
    if "idle" not in fields:
        return []
    indices = sorted(
        set(index for points in fields.values() for index, _value in points)
    )
    series: list[tuple[int, float]] = []
    previous: dict[str, float] | None = None
    previous_index: int | None = None
    for index in indices:
        values = {}
        for name, points in fields.items():
            value = next((v for i, v in points if i == index), None)
            if value is None:
                values = {}
                break
            values[name] = float(value)
        if not values:
            continue
        if previous is not None and previous_index is not None:
            delta = {name: values[name] - previous[name] for name in CPU_FIELDS if name in values}
            total = sum(delta.values())
            if total > 0:
                busy = 100.0 * (total - delta.get("idle", 0) - delta.get("iowait", 0)) / total
                series.append((index, busy))
        previous = values
        previous_index = index
    return series


# ---------------------------------------------------------------------------
# Engine metric extraction


class OpsTable:
    def __init__(
        self,
        alias: str,
        role: dict[str, Any],
        selected: dict[str, Any],
        series: dict[Any, list[tuple[int, Any]]],
        kinds: dict[Any, str],
    ) -> None:
        self.alias = alias
        self.role = role
        self.selected = selected
        self.series = series
        self.kinds = {key: kinds[key] for key in series if key in kinds}
        self.view = {
            "role": role["role"],
            "samples": role["samples"],
            "series": series,
        }

    def counter(self, name: str, *, window: str = "interior",
                labels: dict[str, str] | None = None) -> dict[str, Any] | None:
        return counter_series(self.view, self.selected, name, window=window, labels=labels)

    def gauge(self, name: str, labels: dict[str, str] | None = None,
              window: str = "auto") -> dict[str, Any] | None:
        return gauge_series(self.view, self.selected, name, labels=labels,
                            window=window)

    def histogram(self, family: str, labels: dict[str, str] | None = None,
                  window: str = "interior") -> dict[str, Any] | None:
        return histogram_summary(self.view, self.selected, family, labels=labels,
                                 window=window)

    def counter_by_labels(self, name: str, label_name: str,
                          window: str = "outer") -> dict[str, dict[str, Any]]:
        grouped: dict[str, list[Any]] = {}
        for key, _points in self.series.items():
            if key[1] != name:
                continue
            label_value = _labels_dict(key).get(label_name)
            if label_value is None:
                continue
            grouped.setdefault(label_value, []).append(key)
        output = {}
        for label_value in sorted(grouped):
            keys = set(grouped[label_value])
            view = {
                "role": self.role["role"],
                "samples": self.role["samples"],
                "series": {key: points for key, points in self.series.items() if key in keys},
            }
            block = counter_series(view, self.selected, name, window=window)
            if block is not None:
                output[label_value] = block
        return output

    def gauge_by_labels(self, name: str, label_name: str) -> dict[str, dict[str, Any]]:
        grouped: dict[str, list[Any]] = {}
        for key, _points in self.series.items():
            if key[1] != name:
                continue
            label_value = _labels_dict(key).get(label_name)
            if label_value is None:
                continue
            grouped.setdefault(label_value, []).append(key)
        output = {}
        for label_value in sorted(grouped):
            keys = set(grouped[label_value])
            view = {
                "role": self.role["role"],
                "samples": self.role["samples"],
                "series": {key: points for key, points in self.series.items() if key in keys},
            }
            block = gauge_series(view, self.selected, name)
            if block is not None:
                output[label_value] = block
        return output


def build_ops_tables(
    roles: dict[str, dict[str, Any]], selected: dict[str, dict[str, Any]]
) -> dict[str, OpsTable]:
    by_alias: dict[str, tuple[str, dict[Any, list[tuple[int, Any]]]]] = {}
    for role_name in ROLES:
        role = roles[role_name]
        for key, points in role["series"].items():
            source = key[0]
            if not source.startswith("ops:"):
                continue
            alias = source[4:]
            if alias not in by_alias:
                by_alias[alias] = (role_name, {})
            by_alias[alias][1][key] = points
    return {
        alias: OpsTable(
            alias,
            roles[role_name],
            selected[role_name],
            series,
            roles[role_name].get("kinds") or {},
        )
        for alias, (role_name, series) in sorted(by_alias.items())
    }


def _db_pool_block(table: OpsTable) -> dict[str, Any] | None:
    names = sorted(
        {key[1] for key in table.series if key[1].startswith("messaging_db_pool_")}
    )
    if not names:
        return None
    output: dict[str, Any] = {}
    for name in names:
        matched = [key for key in table.series if key[1] == name]
        if not matched:
            continue
        kinds = {table.kinds.get(key) for key in matched}
        if kinds == {"counter"}:
            block = table.counter(name, window="interior")
        else:
            block = table.gauge(name)
            if block is None:
                block = table.counter(name, window="interior")
        if block is not None:
            short = name[len("messaging_db_pool_"):]
            output[short] = block
    return output or None


def api_metrics(tables: dict[str, OpsTable]) -> dict[str, Any]:
    table = tables.get("api")
    if table is None:
        return {"available": False, "reason": "no ops:api source"}
    requests = table.counter("messaging_requests_total", window="interior")
    requests_outer = table.counter("messaging_requests_total", window="outer")
    by_route_status = table.counter_by_labels(
        "messaging_api_requests_total", "status", window="interior"
    )
    route_status: dict[str, dict[str, dict[str, Any]]] = {}
    for status, block in by_route_status.items():
        for series_block in block.get("series", []):
            route = series_block["labels"].get("route", "other")
            route_status.setdefault(route, {})[status] = {
                "delta": series_block["delta"],
                "rate_per_s": _round(
                    _rate(series_block["delta"], block.get("seconds") or 0)
                ),
            }
    status_totals: dict[str, Any] = {}
    for route in sorted(route_status):
        for status, block in route_status[route].items():
            status_totals[status] = status_totals.get(status, 0) + block["delta"]
    def is_error_status(status: str) -> bool:
        if status.isdigit():
            return int(status) >= 400
        # The API exposes closed status classes ("2xx", "4xx", "5xx").
        return (
            len(status) == 3
            and status[0].isdigit()
            and status[1:] == "xx"
            and int(status[0]) >= 4
        )

    errors = sum(
        value for status, value in status_totals.items() if is_error_status(status)
    )
    latency = {}
    for route in ("send", "history", "other"):
        block = table.histogram(
            "messaging_api_request_duration_seconds", labels={"route": route}
        )
        if block is not None:
            latency[route] = block
    if "other" not in latency:
        has_route_label = any(
            "route" in _labels_dict(key)
            for key in table.series
            if key[1].startswith("messaging_api_request_duration_seconds_")
        )
        if not has_route_label:
            block = table.histogram("messaging_api_request_duration_seconds")
            if block is not None:
                latency["other"] = block
    return {
        "available": bool(
            requests or route_status or latency or _db_pool_block(table)
        ),
        "source_role": table.role["role"],
        "requests": requests,
        "requests_outer": requests_outer,
        "api_requests_by_route_status": route_status,
        "status_totals": {key: status_totals[key] for key in sorted(status_totals)},
        "http_error_delta": errors,
        "request_duration_seconds": latency,
        "db_pool": _db_pool_block(table),
    }


def _counter_map(table: OpsTable, names: Iterable[str]) -> dict[str, Any]:
    output = {}
    for name in names:
        block = table.counter(name, window="interior")
        if block is not None:
            output[name] = block
    return output


def worker_metrics(tables: dict[str, OpsTable]) -> dict[str, Any]:
    table = tables.get("worker")
    if table is None:
        return {"available": False, "reason": "no ops:worker source"}
    counters = _counter_map(
        table,
        (
            "messaging_outbox_published_total",
            "messaging_outbox_publish_success_total",
            "messaging_outbox_publish_attempts_total",
            "messaging_outbox_publish_errors_total",
            "messaging_outbox_delivered_subscribers_total",
            "messaging_outbox_retries_scheduled_total",
            "messaging_outbox_claims_total",
            "messaging_outbox_claim_errors_total",
            "messaging_outbox_lease_recoveries_total",
            "messaging_outbox_zero_subscriber_publishes_total",
        ),
    )
    outer = {}
    for name in (
        "messaging_outbox_published_total",
        "messaging_outbox_delivered_subscribers_total",
        "messaging_outbox_retries_scheduled_total",
        "messaging_outbox_publish_success_total",
        "messaging_outbox_publish_attempts_total",
    ):
        block = table.counter(name, window="outer")
        if block is not None:
            outer[name] = block
    phases = {}
    for phase in ("claim", "publish", "mark"):
        block = table.histogram(
            "messaging_outbox_phase_duration_seconds", labels={"phase": phase}
        )
        if block is None:
            # The current worker labels the phase as ``kind``.
            block = table.histogram(
                "messaging_outbox_phase_duration_seconds", labels={"kind": phase}
            )
        if block is not None:
            phases[phase] = block
    backlog = table.gauge("messaging_outbox_backlog", window="outer")
    oldest = table.gauge("messaging_outbox_oldest_unpublished_age_seconds",
                         window="outer")
    return {
        "available": bool(counters or backlog or oldest or phases or _db_pool_block(table)),
        "source_role": table.role["role"],
        "counters": counters,
        "counters_outer": outer,
        "backlog": backlog,
        "backlog_end": backlog.get("end") if backlog else None,
        "backlog_max": backlog.get("peak") if backlog else None,
        "oldest_age_max_s": oldest.get("peak") if oldest else None,
        "phase_duration_seconds": phases,
        "db_pool": _db_pool_block(table),
    }


def ingress_metrics(tables: dict[str, OpsTable]) -> dict[str, Any]:
    table = tables.get("proxy")
    if table is None:
        return {"available": False, "reason": "no ops:proxy source"}
    counters = _counter_map(
        table,
        (
            "messaging_proxy_requests_total",
            "messaging_proxy_upstream_errors_total",
            "messaging_proxy_ws_upgrades_total",
        ),
    )
    ws_active = table.gauge("messaging_proxy_ws_active")
    duration = table.histogram("messaging_proxy_request_duration_seconds")
    return {
        "available": bool(counters or ws_active or duration),
        "source_role": table.role["role"],
        "counters": counters,
        "requests_outer": table.counter("messaging_proxy_requests_total", window="outer"),
        "ws_active_peak": ws_active.get("peak") if ws_active else None,
        "ws_active_steady": ws_active.get("steady") if ws_active else None,
        "request_duration_seconds": duration,
    }


def edge_metrics(tables: dict[str, OpsTable],
                 roles: dict[str, dict[str, Any]],
                 selected: dict[str, dict[str, Any]]) -> dict[str, Any]:
    table = tables.get("edge")
    fallback_role = roles["edge"]
    fallback_selected = selected["edge"]

    def gauge(name: str) -> dict[str, Any] | None:
        if table is not None:
            block = table.gauge(name)
            if block is not None:
                return block
        return gauge_series(fallback_role, fallback_selected, name, source="ops:edge")

    def counter(name: str, window: str = "interior") -> dict[str, Any] | None:
        if table is not None:
            block = table.counter(name, window=window)
            if block is not None:
                return block
        return counter_series(
            fallback_role, fallback_selected, name, source="ops:edge", window=window
        )

    def histogram(family: str, labels: dict[str, str] | None = None) -> dict[str, Any] | None:
        if table is not None:
            block = table.histogram(family, labels=labels)
            if block is not None:
                return block
        return histogram_summary(
            fallback_role, fallback_selected, family, source="ops:edge", labels=labels
        )

    counters = {}
    outer = {}
    for name in (
        "messaging_ws_broker_frames_received_total",
        "messaging_ws_hints_enqueued_total",
        "messaging_ws_hints_duplicates_total",
        "messaging_ws_hints_sent_total",
        "messaging_ws_revalidations_total",
        "messaging_ws_revalidation_errors_total",
        "messaging_ws_slow_consumer_closes_total",
        "messaging_ws_revocation_closes_total",
        "messaging_ws_admissions_total",
        "messaging_ws_admission_failures_total",
        "messaging_ws_subscribe_errors_total",
    ):
        interior = counter(name, "interior")
        if interior is not None:
            counters[name] = interior
        value = counter(name, "outer")
        if value is not None:
            outer[name] = value
    connections = gauge("messaging_ws_connections_active")
    pending = gauge("messaging_ws_connections_pending")
    subscriptions = gauge("messaging_ws_subscriptions_active")

    def outer_peak(name: str, block: dict[str, Any] | None) -> Any:
        if block is None:
            return None
        outer = (
            table.gauge(name, window="outer") if table is not None
            else gauge_series(
                fallback_role, fallback_selected, name, source="ops:edge"
            )
        )
        if outer is None:
            return block.get("peak")
        block["peak_outer"] = outer.get("peak")
        return outer.get("peak")

    connections_peak = outer_peak("messaging_ws_connections_active", connections)
    pending_peak = outer_peak("messaging_ws_connections_pending", pending)
    subscriptions_peak = outer_peak(
        "messaging_ws_subscriptions_active", subscriptions
    )
    revalidation_duration = {}
    for kind in ("hint", "idle"):
        block = histogram("messaging_ws_revalidation_duration_seconds",
                          labels={"kind": kind})
        if block is not None:
            revalidation_duration[kind] = block
    return {
        "available": table is not None or bool(counters) or connections is not None,
        "source_role": (table.role["role"] if table is not None else "edge"),
        "counters": counters,
        "counters_outer": outer,
        "connections_active": connections,
        "connections_active_steady": connections.get("steady") if connections else None,
        "connections_active_peak": connections_peak,
        "connections_pending_peak": pending_peak,
        "subscriptions_active": subscriptions,
        "subscriptions_active_steady": (
            subscriptions.get("steady") if subscriptions else None
        ),
        "subscriptions_active_peak": subscriptions_peak,
        "revalidation_duration_seconds": revalidation_duration,
        "hint_write_duration_seconds": histogram(
            "messaging_ws_hint_write_duration_seconds"
        ),
        "db_pool": _db_pool_block(table) if table is not None else None,
    }


def postgres_metrics(role: dict[str, Any],
                     selected: dict[str, Any]) -> dict[str, Any]:
    def counter(name: str, window: str = "interior") -> dict[str, Any] | None:
        return counter_series(role, selected, name, source="pg", window=window)

    def gauge(name: str) -> dict[str, Any] | None:
        return gauge_series(role, selected, name, source="pg")

    counters = {}
    outer = {}
    for name in (
        "pg_db_xact_commit_total",
        "pg_db_xact_rollback_total",
        "pg_db_blocks_read_total",
        "pg_db_blocks_hit_total",
        "pg_db_temp_bytes_total",
        "pg_db_deadlocks_total",
        "pg_wal_wal_bytes_total",
        "pg_wal_wal_sync_time_total",
        "pg_statements_calls_total",
        "pg_statements_exec_time_ms_total",
    ):
        block = counter(name)
        if block is not None:
            counters[name] = block
        value = counter(name, "outer")
        if value is not None:
            outer[name] = value
    hits = outer.get("pg_db_blocks_hit_total", {}).get("delta", 0)
    reads = outer.get("pg_db_blocks_read_total", {}).get("delta", 0)
    cache_hit_ratio = None
    if hits + reads > 0:
        cache_hit_ratio = _round(hits / (hits + reads))

    wait = None
    matches = _matching_series(role, "pg_wait_backends", source="pg")
    if matches:
        indices = selected["interior_indices"] or selected["outer_indices"]
        low, high = min(indices), max(indices)
        rows = []
        for key, points in matches:
            inside = [value for index, value in points if low <= index <= high]
            if inside:
                rows.append(
                    {
                        "wait_event_type": _labels_dict(key).get("wait_event_type"),
                        "wait_event": _labels_dict(key).get("wait_event"),
                        "state": _labels_dict(key).get("state"),
                        "backend_type": _labels_dict(key).get("backend_type"),
                        "peak": max(inside),
                        "steady": statistics.median(inside),
                    }
                )
        rows.sort(key=lambda row: (-(row["peak"] or 0), str(row["wait_event_type"]),
                                   str(row["wait_event"])))
        wait = {"top": rows[:8], "backends": sum(row["peak"] for row in rows)}

    statements = []
    for key, points in role["series"].items():
        if key[0] != "pg" or key[1] != "pg_statement_total_exec_time_ms":
            continue
        alias = _labels_dict(key).get("stmt_alias")
        if alias is None:
            continue
        block = _series_window(role, points, selected["interior_indices"])
        if block is None:
            block = _series_window(role, points, selected["outer_indices"])
        if block is not None:
            statements.append(
                {
                    "stmt_alias": alias,
                    "exec_time_ms_delta": _round(block["delta"], 3),
                    "calls_delta": None,
                }
            )
    calls = {}
    for key, points in role["series"].items():
        if key[0] != "pg" or key[1] != "pg_statement_calls_total":
            continue
        alias = _labels_dict(key).get("stmt_alias")
        if alias is None:
            continue
        block = _series_window(role, points, selected["interior_indices"])
        if block is not None:
            calls[alias] = block["delta"]
    for row in statements:
        row["calls_delta"] = calls.get(row["stmt_alias"])
    statements.sort(key=lambda row: (-(row["exec_time_ms_delta"] or 0), row["stmt_alias"]))
    return {
        "available": bool(counters) or wait is not None or bool(statements),
        "counters": counters,
        "counters_outer": outer,
        "cache_hit_ratio": cache_hit_ratio,
        "wait_backends": wait,
        "statements_top": statements[:8],
    }


def redis_metrics(role: dict[str, Any],
                  selected: dict[str, Any]) -> dict[str, Any]:
    def gauge(name: str) -> dict[str, Any] | None:
        return gauge_series(role, selected, name, source="redis")

    def counter(name: str) -> dict[str, Any] | None:
        return counter_series(role, selected, name, source="redis", window="interior")

    gauges = {}
    for name in (
        "redis_connected_clients",
        "redis_used_memory",
        "redis_used_memory_rss",
        "redis_pubsub_channels",
        "redis_pubsub_patterns",
        "redis_pubsub_numsub_total",
        "redis_pubsub_numsub_zero",
        "redis_pubsub_numsub_max",
        "redis_pubsub_numsub_rooms",
    ):
        block = gauge(name)
        if block is None:
            continue
        outer = gauge_series(role, selected, name, source="redis", window="outer")
        if outer is not None:
            block["peak_outer"] = outer.get("peak")
            block["end_outer"] = outer.get("end")
        gauges[name] = block
    rooms: dict[str, Any] = {}
    matches = _matching_series(role, "redis_pubsub_numsub", source="redis")
    indices = selected["interior_indices"] or selected["outer_indices"]
    if matches and indices:
        low, high = min(indices), max(indices)
        for key, points in matches:
            alias = _labels_dict(key).get("room_alias")
            if alias is None:
                continue
            inside = [value for index, value in points if low <= index <= high]
            if inside:
                steady = statistics.median(inside)
                if isinstance(steady, float) and steady.is_integer():
                    steady = int(steady)
                rooms[alias] = {"steady": steady, "peak": max(inside), "end": inside[-1]}
    counters = {}
    counters_outer = {}
    for name in (
        "redis_total_commands_processed",
        "redis_total_net_input_bytes",
        "redis_total_net_output_bytes",
    ):
        block = counter(name)
        if block is not None:
            counters[name] = block
        outer = counter_series(role, selected, name, source="redis", window="outer")
        if outer is not None:
            counters_outer[name] = outer
    return {
        "available": bool(gauges) or bool(rooms) or bool(counters),
        "gauges": gauges,
        "pubsub_rooms": {key: rooms[key] for key in sorted(rooms)},
        "counters": counters,
        "counters_outer": counters_outer,
    }


def generator_metrics(role: dict[str, Any],
                      selected: dict[str, Any]) -> dict[str, Any]:
    return {
        "available": role["present"],
        "host": host_resources(role, selected),
        "containers": container_resources(role, selected),
    }


# ---------------------------------------------------------------------------
# Telemetry checks


def _check(status: str, detail: dict[str, Any], **extra: Any) -> dict[str, Any]:
    block = {"status": status, "detail": detail}
    block.update(extra)
    return block


def telemetry_checks(
    manifest: dict[str, Any],
    roles: dict[str, dict[str, Any]],
    selected: dict[str, dict[str, Any]],
    windows: dict[str, Any],
    containers: dict[str, dict[str, Any]],
    strict_redis_cap: bool,
    probes: dict[str, Any],
) -> dict[str, Any]:
    checks: dict[str, Any] = {}
    warnings: list[str] = []

    # 1. files_present
    missing = [
        role for role in ROLES
        if not roles[role]["present"] or roles[role]["records"] == 0
    ]
    checks["files_present"] = _check(
        "pass" if not missing else "fail",
        {
            "missing_or_empty": missing,
            "files": {
                role: {
                    "present": roles[role]["present"],
                    "records": roles[role]["records"],
                    "sha256": roles[role]["sha256"],
                }
                for role in ROLES
            },
        },
    )

    # 2. run_id_integrity
    run_id_issues: dict[str, Any] = {}
    for role in ROLES:
        block = roles[role]
        if not block["present"]:
            run_id_issues[role] = "missing file"
            continue
        mismatched = 0
        missing_run_id = 0
        path = Path("telemetry") / f"{role}.jsonl"
        # Re-read only the cheap envelope fields from parsed samples/start/stop;
        # records without ids are counted as missing.
        if block["sample_start"] is None:
            run_id_issues[role] = "sample_start missing"
        if block["sample_stop"] is None:
            run_id_issues[role] = "sample_stop missing"
        mismatched = block.get("run_id_mismatched", 0)
        missing_run_id = block.get("run_id_missing", 0)
        start_run = (block["sample_start"] or {}).get("run_id")
        stop_run = (block["sample_stop"] or {}).get("run_id")
        if block.get("file_run_id") != manifest["run_id"]:
            mismatched += 1
        if block["sample_start"] is not None and start_run != manifest["run_id"]:
            mismatched += 1
        if block["sample_stop"] is not None and stop_run != manifest["run_id"]:
            mismatched += 1
        if mismatched or missing_run_id:
            run_id_issues[role] = {
                "mismatched": mismatched,
                "missing": missing_run_id,
                "file": str(path),
            }
    if any(role not in roles or not roles[role]["present"] for role in ROLES):
        integrity_status = "incomplete"
    elif run_id_issues:
        integrity_status = "fail"
    else:
        integrity_status = "pass"
    checks["run_id_integrity"] = _check(
        integrity_status,
        {"run_id": manifest["run_id"], "issues": run_id_issues},
    )

    # 3. collector_health
    health: dict[str, Any] = {}
    health_fail = False
    health_incomplete = False
    for role in ROLES:
        block = roles[role]
        if not block["present"]:
            health_incomplete = True
            continue
        overruns = sum(1 for sample in block["samples"] if sample.get("overrun") is True)
        stop = block["sample_stop"] or {}
        stop_overruns = stop.get("overruns")
        if _is_int(stop_overruns):
            overruns = max(overruns, stop_overruns)
        stop_errors_raw = stop.get("errors")
        if isinstance(stop_errors_raw, list):
            stop_errors = len(stop_errors_raw)
        elif _is_int(stop_errors_raw):
            stop_errors = stop_errors_raw
        else:
            stop_errors = 0
        observed_pressure_resources = {
            resource
            for resource in ("cpu", "memory", "io")
            if any(
                key[0] == "host" and key[1].startswith(f"host_pressure_{resource}_")
                for key in block["series"]
            )
        }
        startup_errors = block.get("startup_errors") or []
        config = block.get("config") or {}
        sources = config.get("sources") or {}
        enabled_pg = bool((sources.get("pg") or {}).get("enabled"))
        enabled_redis = bool((sources.get("redis") or {}).get("enabled"))
        ops_aliases = [
            entry.get("alias")
            for entry in (sources.get("ops") or [])
            if isinstance(entry, dict) and isinstance(entry.get("alias"), str)
        ]
        startup_sources = {
            str(error.get("source")): error.get("category")
            for error in startup_errors
            if isinstance(error, dict)
        }
        missing_required_sources: list[str] = []
        required_ops = {
            "api": ("api", "worker", "proxy"),
            "edge": ("edge",),
        }.get(role, ())
        for alias in required_ops:
            if alias not in ops_aliases:
                missing_required_sources.append(f"ops:{alias}")
        if role == "postgres" and not enabled_pg:
            missing_required_sources.append("pg")
        if role == "redis" and not enabled_redis:
            missing_required_sources.append("redis")
        enabled_errors = []
        if enabled_pg:
            for name in ("pg", "services"):
                if name in startup_sources:
                    enabled_errors.append(
                        {"source": name, "category": startup_sources[name]}
                    )
        if enabled_redis:
            for name in ("redis", "services"):
                if name in startup_sources:
                    enabled_errors.append(
                        {"source": name, "category": startup_sources[name]}
                    )
        for alias in ops_aliases:
            source = f"ops:{alias}"
            if source in startup_sources:
                enabled_errors.append(
                    {"source": source, "category": startup_sources[source]}
                )
        sample_error_counts: dict[str, int] = {}
        optional_capability_notices: list[dict[str, str]] = []
        seen_pressure_notices: set[str] = set()
        for sample_idx, sample in enumerate(block["samples"]):
            for error in sample.get("errors") or []:
                if not isinstance(error, dict):
                    continue
                source = str(error.get("source"))
                category = error.get("category")
                detail = error.get("detail")
                if (
                    sample_idx == 0
                    and source == "host"
                    and category == "pressure_missing"
                    and isinstance(detail, str)
                    and detail in ("cpu", "memory", "io")
                    and detail not in observed_pressure_resources
                    and detail not in seen_pressure_notices
                ):
                    seen_pressure_notices.add(detail)
                    optional_capability_notices.append(
                        {"source": source, "category": category, "detail": detail}
                    )
                    continue
                sample_error_counts[source] = sample_error_counts.get(source, 0) + 1
        benign_notice_count = len(optional_capability_notices)
        if isinstance(stop_errors_raw, list):
            seen_stop_notices: set[str] = set()
            actionable_stop_errors = 0
            for entry in stop_errors_raw:
                if (
                    isinstance(entry, dict)
                    and str(entry.get("source")) == "host"
                    and entry.get("category") == "pressure_missing"
                    and isinstance(entry.get("detail"), str)
                    and entry["detail"] in ("cpu", "memory", "io")
                    and entry["detail"] not in observed_pressure_resources
                    and entry["detail"] not in seen_stop_notices
                ):
                    seen_stop_notices.add(entry["detail"])
                else:
                    actionable_stop_errors += 1
        else:
            # collector.py accumulates every sample error (including sample-0
            # kernel PSI notices) into the scalar sample_stop.errors counter.
            actionable_stop_errors = (
                stop_errors - benign_notice_count
                if stop_errors >= benign_notice_count
                else stop_errors
            )
        block_ok = (
            block["sample_stop"] is not None
            and overruns == 0
            and actionable_stop_errors == 0
            and not enabled_errors
            and not missing_required_sources
            and not block["parse_errors"]
            and block["schema_errors"] == 0
            and not any(sample_error_counts.values())
        )
        if not block_ok:
            health_fail = True
        health[role] = {
            "ok": block_ok,
            "overruns": overruns,
            "sample_stop_errors": stop_errors,
            "actionable_stop_errors": actionable_stop_errors,
            "optional_capability_notices": optional_capability_notices,
            "stop_reason": stop.get("stop_reason"),
            "enabled_source_startup_errors": enabled_errors,
            "missing_required_sources": missing_required_sources,
            "startup_errors": startup_errors,
            "sample_error_counts": {
                key: sample_error_counts[key] for key in sorted(sample_error_counts)
            },
            "configured_ops": ops_aliases,
            "parse_errors": block["parse_errors"],
            "schema_errors": block["schema_errors"],
        }
    checks["collector_health"] = _check(
        "incomplete" if health_incomplete else ("fail" if health_fail else "pass"),
        {"roles": health},
    )

    # 4. coverage
    measure_seconds = float((manifest.get("workload") or {}).get("measure_seconds") or 0)
    coverage_roles: dict[str, Any] = {}
    coverage_fail = False
    coverage_incomplete = False
    for role in ROLES:
        block = roles[role]
        if not block["present"] or not block["samples"]:
            coverage_incomplete = True
            continue
        selection = selected[role]
        ok = False
        if measure_seconds and measure_seconds < 10:
            ok = (
                selection["window_mode"] == "interior"
                and selection["interior_samples"] >= 2
            )
        else:
            # A fallback bracket spans the measure window with boundary
            # samples; it never contains an interior sample, so it cannot
            # demonstrate rate coverage for a run of ten seconds or more.
            ok = (
                selection["window_mode"] == "interior"
                and selection["interior_coverage_ratio"] is not None
                and selection["interior_coverage_ratio"] >= 0.85
            )
        if not ok:
            coverage_fail = True
        coverage_roles[role] = {
            "ok": ok,
            "window_mode": selection["window_mode"],
            "interior_samples": selection["interior_samples"],
            "coverage_ns": selection["interior_coverage_ns"],
            "coverage_ratio": selection["interior_coverage_ratio"],
            "outer_quiescent_start": selection["outer_quiescent_start"],
            "outer_quiescent_end": selection["outer_quiescent_end"],
            "short_run": bool(measure_seconds and measure_seconds < 10),
        }
    checks["coverage"] = _check(
        "incomplete" if coverage_incomplete else ("fail" if coverage_fail else "pass"),
        {
            "measure_seconds": measure_seconds,
            "threshold_ratio": 0.85,
            "require_interior_mode": True,
            "roles": coverage_roles,
        },
    )

    # 5. redis_cap
    redis_groups = containers.get("redis") or {}
    cap_name = None
    if "redis" in redis_groups:
        cap_name = "redis"
    else:
        for name in redis_groups:
            if "redis" in name.lower():
                cap_name = name
                break
    if cap_name is None:
        status = "fail" if strict_redis_cap else "warn"
        checks["redis_cap"] = _check(
            status,
            {
                "strict": strict_redis_cap,
                "reason": "no Redis container cgroup in telemetry/redis.jsonl",
                "containers": sorted(redis_groups),
            },
        )
        if not strict_redis_cap:
            warnings.append("redis_cap unavailable: no Redis container cgroup")
    else:
        group = redis_groups[cap_name]
        quota = group.get("quota_vcpus")
        memory = group.get("memory_max_bytes")
        quota_ok = _is_number(quota) and abs(float(quota) - REDIS_CPU_CAP_VCPUS) <= 1e-9
        memory_ok = _is_number(memory) and int(memory) == REDIS_MEMORY_CAP_BYTES
        if quota_ok and memory_ok:
            status = "pass"
        elif strict_redis_cap:
            status = "fail"
        else:
            status = "warn"
            warnings.append(
                "redis_cap mismatch "
                f"(quota_vcpus={quota!r}, memory_max_bytes={memory!r})"
            )
        checks["redis_cap"] = _check(
            status,
            {
                "strict": strict_redis_cap,
                "container": cap_name,
                "quota_vcpus": quota,
                "expected_quota_vcpus": REDIS_CPU_CAP_VCPUS,
                "memory_max_bytes": memory,
                "expected_memory_max_bytes": REDIS_MEMORY_CAP_BYTES,
                "quota_ok": quota_ok,
                "memory_ok": memory_ok,
            },
        )

    # 6. resource_hygiene
    oom_delta = 0
    swap_delta = 0.0
    steal_max = 0.0
    generator_busy = None
    present_roles = [role for role in ROLES if roles[role]["present"]]
    container_roles = {"api", "edge", "postgres", "redis"}
    oom_expected_roles: list[str] = []
    oom_not_applicable_roles: list[str] = []
    oom_known_roles: list[str] = []
    oom_missing_roles: list[str] = []
    oom_missing_containers: list[str] = []
    any_oom_observed = False
    swap_known_roles: list[str] = []
    steal_known_roles: list[str] = []
    for role in present_roles:
        cgroup_cfg = ((roles[role].get("config") or {}).get("sources") or {}).get("cgroup")
        is_oom_na = (
            role not in container_roles
            and isinstance(cgroup_cfg, dict)
            and cgroup_cfg.get("enabled") is False
        )
        if is_oom_na:
            oom_not_applicable_roles.append(role)
        else:
            oom_expected_roles.append(role)
        role_groups = containers.get(role) or {}
        for group in role_groups.values():
            if _is_number(group.get("oom_kill_delta")):
                any_oom_observed = True
                oom_delta += int(group["oom_kill_delta"])
        raw_targets = cgroup_cfg.get("targets") if isinstance(cgroup_cfg, dict) else None
        targets_list = raw_targets if isinstance(raw_targets, list) else []
        configured_containers = [
            target["container"]
            for target in targets_list
            if isinstance(target, dict) and isinstance(target.get("container"), str)
        ]
        expected_containers = sorted(set(role_groups.keys()) | set(configured_containers))
        if not is_oom_na:
            if not expected_containers:
                oom_missing_roles.append(role)
            else:
                role_missing = [
                    cname
                    for cname in expected_containers
                    if cname not in role_groups
                    or not _is_number(role_groups[cname].get("oom_kill_delta"))
                ]
                if role_missing:
                    oom_missing_roles.append(role)
                    oom_missing_containers.extend(
                        f"{role}:{cname}" for cname in role_missing
                    )
                else:
                    oom_known_roles.append(role)
        elif expected_containers and all(
            cname in role_groups and _is_number(role_groups[cname].get("oom_kill_delta"))
            for cname in expected_containers
        ):
            oom_known_roles.append(role)
        host = host_resources(roles[role], selected[role])
        swap = host.get("swap_delta")
        if _is_number(swap):
            swap_known_roles.append(role)
            swap_delta += float(swap)
        steal = (host.get("cpu") or {}).get("steal_pct")
        if _is_number(steal):
            steal_known_roles.append(role)
            steal_max = max(steal_max, float(steal))
        if role == "generator":
            generator_busy = (host.get("cpu") or {}).get("busy_pct")
    swap_missing_roles = [role for role in present_roles if role not in swap_known_roles]
    steal_missing_roles = [role for role in present_roles if role not in steal_known_roles]
    oom_known = (
        not oom_missing_roles
        and not oom_missing_containers
        and bool(oom_expected_roles)
    )
    swap_known = not swap_missing_roles and bool(present_roles)
    steal_known = not steal_missing_roles and bool(present_roles)
    hygiene_failures = []
    # A violation seen on any role is a failure even when another role is
    # missing the same metric; missing evidence only downgrades a clean run.
    if any_oom_observed and oom_delta != 0:
        hygiene_failures.append(f"oom_kill_delta={oom_delta}")
    if swap_known_roles and swap_delta != 0:
        hygiene_failures.append(f"swap_delta={swap_delta}")
    if steal_known_roles and steal_max > STEAL_LIMIT_PCT:
        hygiene_failures.append(f"steal_pct={steal_max}")
    if _is_number(generator_busy) and generator_busy >= GENERATOR_CPU_LIMIT_PCT:
        hygiene_failures.append(f"generator_host_cpu_pct={generator_busy}")
    ntp = windows["generator"].get("ntp_step_detected")
    if ntp:
        hygiene_failures.append(
            f"ntp_step: generator wall-mono drift {windows['generator']['wall_mono_offset_drift_ns']} ns"
        )
    role_ntp_steps = [
        role for role in ROLES
        if selected[role]["role_offset_drift_ns"] > NTP_STEP_NS
    ]
    if role_ntp_steps:
        hygiene_failures.append(
            "ntp_step_role: " + ",".join(role_ntp_steps)
        )
    hygiene_known = oom_known and swap_known and steal_known and _is_number(generator_busy)
    if hygiene_failures:
        hygiene_status = "fail"
    elif not hygiene_known:
        hygiene_status = "incomplete"
    else:
        hygiene_status = "pass"
    checks["resource_hygiene"] = _check(
        hygiene_status,
        {
            "oom_kill_delta": oom_delta,
            "swap_delta": swap_delta,
            "steal_pct_max": steal_max,
            "generator_host_cpu_pct": generator_busy,
            "generator_cpu_limit_pct": GENERATOR_CPU_LIMIT_PCT,
            "oom_known_roles": oom_known_roles,
            "oom_missing_roles": oom_missing_roles,
            "oom_missing_containers": oom_missing_containers,
            "oom_not_applicable_roles": oom_not_applicable_roles,
            "swap_known_roles": swap_known_roles,
            "swap_missing_roles": swap_missing_roles,
            "steal_known_roles": steal_known_roles,
            "steal_missing_roles": steal_missing_roles,
            "ntp_step_detected": bool(ntp),
            "role_ntp_steps": role_ntp_steps,
            "violations": hygiene_failures,
        },
    )

    # 7. probes
    checks["probes"] = _check(
        "pass" if probes["present"] else "warn",
        {
            "present": probes["present"],
            "files": probes["files"],
            "attempts": probes["attempts"],
            "failures": probes["failures"],
            "targets": probes["targets"],
        },
    )
    if not probes["present"]:
        warnings.append("probes absent: <run-dir>/probes/*.jsonl not found")

    checks["files_present"]["detail"]["missing_or_empty"] = missing
    statuses = [block["status"] for block in checks.values()]
    if missing:
        # A missing role file makes the evidence set incomplete even though
        # the files_present check itself is a hard failure.
        overall = "incomplete"
    elif "fail" in statuses:
        overall = "fail"
    elif "incomplete" in statuses:
        overall = "incomplete"
    else:
        overall = "pass"
    return {
        "contract": CHECK_CONTRACT,
        "analysis_version": ANALYSIS_VERSION,
        "run_id": manifest["run_id"],
        "cell": manifest.get("cell"),
        "rep": manifest.get("rep"),
        "seed": manifest.get("seed"),
        "status": overall,
        "checks": checks,
        "warnings": warnings,
    }


# ---------------------------------------------------------------------------
# Raw accounting and Gate 5


def _read_raw(run_dir: Path, relative: str) -> dict[str, Any]:
    path = run_dir / relative
    if not path.is_file():
        return {"present": False, "path": relative, "records": [], "sha256": None}
    return {
        "present": True,
        "path": relative,
        "records": _load_jsonl(path),
        "sha256": _sha256_file(path),
    }


def load_raw(run_dir: Path) -> dict[str, Any]:
    return {
        "canonical": _read_raw(run_dir, "raw/canonical.jsonl"),
        "recipients": _read_raw(run_dir, "raw/recipients.jsonl"),
        "writes": _read_raw(run_dir, "raw/writes.jsonl"),
        "fetches": _read_raw(run_dir, "raw/fetches.jsonl"),
    }


def load_summary(
    run_dir: Path, out_dir: Path, explicit: Path | None, manifest: dict[str, Any]
) -> dict[str, Any] | None:
    if explicit is not None:
        if not explicit.is_file():
            raise TelemetryError(f"missing --summary file: {explicit}")
        summary = _load_json(explicit)
        _check_summary_identity(summary, manifest, explicit)
        return summary
    candidate = out_dir / "summary.json"
    if candidate.is_file():
        summary = _load_json(candidate)
        _check_summary_identity(summary, manifest, candidate)
        return summary
    return None


def _check_summary_identity(
    summary: dict[str, Any], manifest: dict[str, Any], path: Path
) -> None:
    if summary.get("run_id") != manifest["run_id"]:
        raise TelemetryError(
            f"{path}: run_id {summary.get('run_id')!r} does not match manifest"
        )
    for field in ("cell", "rep", "seed"):
        if field in summary and summary[field] != manifest.get(field):
            raise TelemetryError(
                f"{path}: {field} {summary[field]!r} does not match manifest "
                f"{manifest.get(field)!r}"
            )


def _writes_by_room(raw: dict[str, Any], manifest: dict[str, Any]) -> tuple[dict[str, int], int, str]:
    rooms = {room["room_id"]: 0 for room in manifest["rooms"]}
    canonical = raw["canonical"]
    if canonical["present"]:
        seen = set()
        count = 0
        for record in canonical["records"]:
            key = (record.get("room_id"), record.get("seq"))
            if key in seen:
                continue
            seen.add(key)
            count += 1
            if key[0] in rooms:
                rooms[key[0]] += 1
        return rooms, count, "canonical"
    writes = raw["writes"]
    count = 0
    if writes["present"]:
        for record in writes["records"]:
            status = record.get("status")
            if (
                _is_int(status) and 200 <= status < 300
                and record.get("seq") is not None
                and record.get("room_id") in rooms
            ):
                rooms[record["room_id"]] += 1
                count += 1
        return rooms, count, "writes"
    return rooms, 0, "none"


def _verified_recipients(
    raw: dict[str, Any], manifest: dict[str, Any]
) -> tuple[int | None, str]:
    recipients = raw["recipients"]
    if not recipients["present"]:
        return None, "unavailable"
    declared = {
        room["room_id"]: {str(reader) for reader in room.get("readers") or []}
        for room in manifest["rooms"]
    }

    def declared_recipient(record: dict[str, Any]) -> bool:
        readers = declared.get(record.get("room_id"))
        if readers is None:
            return False
        return str(record.get("recipient")) in readers

    canonical = raw["canonical"]
    if not canonical["present"]:
        seen = set()
        count = 0
        for record in recipients["records"]:
            if record.get("status") != "ok" or not declared_recipient(record):
                continue
            key = (
                record.get("room_id"),
                record.get("seq"),
                record.get("recipient"),
            )
            if key in seen:
                continue
            seen.add(key)
            count += 1
        return count, "recipients_status_ok_declared"
    messages = {
        (record.get("room_id"), record.get("seq")): record
        for record in canonical["records"]
    }
    seen = set()
    count = 0
    for record in recipients["records"]:
        if record.get("status") != "ok" or not declared_recipient(record):
            continue
        key = (record.get("room_id"), record.get("seq"), record.get("recipient"))
        if key in seen:
            continue
        seen.add(key)
        message = messages.get((record.get("room_id"), record.get("seq")))
        if message is None:
            continue
        if (
            record.get("message_id") == message.get("message_id")
            and record.get("body_sha256") == message.get("body_sha256")
            and record.get("body_bytes") == message.get("body_bytes")
        ):
            count += 1
    return count, "recipients_joined_to_canonical"


def _gate_check(
    status: str,
    expected: Any,
    observed: Any,
    delta: Any,
    detail: dict[str, Any],
) -> dict[str, Any]:
    return {
        "status": status,
        "expected": expected,
        "observed": observed,
        "delta": delta,
        "detail": detail,
    }


def gate5_reconciliation(
    manifest: dict[str, Any],
    send_done: dict[str, Any],
    architecture: str,
    raw: dict[str, Any],
    summary: dict[str, Any] | None,
    tables: dict[str, OpsTable],
    roles: dict[str, dict[str, Any]],
    selected: dict[str, dict[str, Any]],
    probes: dict[str, Any],
) -> dict[str, Any]:
    writes_by_room, canonical_count, source = _writes_by_room(raw, manifest)
    readers_by_room = {
        room["room_id"]: len(room["readers"]) for room in manifest["rooms"]
    }
    expected_writes = send_done["sent"]
    expected_deliveries = sum(
        writes_by_room.get(room_id, 0) * readers_by_room.get(room_id, 0)
        for room_id in readers_by_room
    )
    rooms_with_readers = {
        room_id for room_id, readers in readers_by_room.items() if readers > 0
    }
    writes_in_read_rooms = sum(
        writes_by_room.get(room_id, 0) for room_id in rooms_with_readers
    )
    assumption_holds = all(
        writes_by_room.get(room_id, 0) == 0 or readers_by_room.get(room_id, 0) > 0
        for room_id in readers_by_room
    )
    if architecture == "A3":
        expected_subs = len(rooms_with_readers)
        expected_broker_frames = writes_in_read_rooms
    else:
        expected_subs = sum(readers_by_room.values())
        expected_broker_frames = expected_deliveries
    checks: dict[str, Any] = {}
    # With neither canonical nor writes accounting, every per-room and
    # per-delivery expectation collapses to zero.  Comparing real counters
    # against that fabricated zero would turn missing evidence into a false
    # pass, so checks that depend on the write cohort become unavailable.
    accounting_missing = source == "none" and expected_writes > 0

    worker = tables.get("worker")
    edge = tables.get("edge")

    def worker_outer(name: str) -> dict[str, Any] | None:
        return worker.counter(name, window="outer") if worker is not None else None

    def edge_outer(name: str) -> dict[str, Any] | None:
        return edge.counter(name, window="outer") if edge is not None else None

    def edge_gauge(name: str) -> dict[str, Any] | None:
        return edge.gauge(name) if edge is not None else None

    outbox = worker_outer("messaging_outbox_published_total")
    delivered = worker_outer("messaging_outbox_delivered_subscribers_total")
    broker_frames = edge_outer("messaging_ws_broker_frames_received_total")
    hints = edge_outer("messaging_ws_hints_sent_total")
    slow_closes = edge_outer("messaging_ws_slow_consumer_closes_total")
    revocations = edge_outer("messaging_ws_revocation_closes_total")
    retries = worker_outer("messaging_outbox_retries_scheduled_total")
    backlog = (
        worker.gauge("messaging_outbox_backlog", window="outer")
        if worker is not None else None
    )
    publishes_delta = outbox["delta"] if outbox is not None else None
    end_backlog = backlog.get("end") if backlog else None

    # 1. writes_to_outbox
    if outbox is None or publishes_delta is None or end_backlog is None:
        checks["writes_to_outbox"] = _gate_check(
            "unavailable", expected_writes, None, None,
            {
                "sent": expected_writes,
                "canonical": canonical_count,
                "canonical_source": source,
                "outbox_published_delta": publishes_delta,
                "end_outbox_backlog": end_backlog,
                "reason": "outbox counters or backlog absent",
            },
        )
    else:
        ok = (
            expected_writes == canonical_count == publishes_delta
            and end_backlog == 0
        )
        checks["writes_to_outbox"] = _gate_check(
            "pass" if ok else "fail",
            expected_writes,
            publishes_delta,
            publishes_delta - expected_writes,
            {
                "sent": expected_writes,
                "canonical": canonical_count,
                "canonical_source": source,
                "outbox_published_delta": publishes_delta,
                "end_outbox_backlog": end_backlog,
            },
        )

    # 2. active_subscriptions
    redis_role = roles["redis"]
    redis_selected = selected["redis"]
    numsub = gauge_series(redis_role, redis_selected, "redis_pubsub_numsub_total",
                         source="redis")
    subscriptions = edge_gauge("messaging_ws_subscriptions_active")
    subscription_source = "messaging_ws_subscriptions_active"
    if subscriptions is None and architecture == "A2":
        subscriptions = edge_gauge("messaging_ws_connections_active")
        if subscriptions is not None:
            subscription_source = "messaging_ws_connections_active (A2 fallback)"
    per_room_expected: dict[str, int] = {}
    for index, room in enumerate(manifest["rooms"], start=1):
        alias = f"room_{index:04d}"
        if architecture == "A3":
            per_room_expected[alias] = 1 if readers_by_room.get(room["room_id"], 0) > 0 else 0
        else:
            per_room_expected[alias] = readers_by_room.get(room["room_id"], 0)
    per_room_observed: dict[str, Any] = {}
    for key, points in redis_role["series"].items():
        if key[0] != "redis" or key[1] != "redis_pubsub_numsub":
            continue
        alias = _labels_dict(key).get("room_alias")
        if alias is None:
            continue
        indices = redis_selected["interior_indices"] or redis_selected["outer_indices"]
        if not indices:
            continue
        low, high = min(indices), max(indices)
        inside = [value for index, value in points if low <= index <= high]
        if inside:
            steady = statistics.median(inside)
            if isinstance(steady, float) and steady.is_integer():
                steady = int(steady)
            per_room_observed[alias] = steady
    numsub_steady = numsub.get("steady") if numsub else None
    subs_steady = subscriptions.get("steady") if subscriptions else None
    per_room_ok = all(
        per_room_observed.get(alias) == expected
        for alias, expected in per_room_expected.items()
    )
    if numsub is None or subscriptions is None:
        checks["active_subscriptions"] = _gate_check(
            "unavailable", expected_subs, None, None,
            {
                "redis_pubsub_numsub_total": numsub_steady,
                "edge_subscriptions": subs_steady,
                "edge_metric": subscription_source if subscriptions is not None else None,
                "per_room_expected": per_room_expected,
                "per_room_observed": per_room_observed,
                "reason": "subscription gauges absent",
            },
        )
    else:
        ok = numsub_steady == subs_steady == expected_subs and per_room_ok
        checks["active_subscriptions"] = _gate_check(
            "pass" if ok else "fail",
            expected_subs,
            subs_steady,
            (subs_steady - expected_subs) if _is_number(subs_steady) else None,
            {
                "redis_pubsub_numsub_total": numsub_steady,
                "edge_subscriptions": subs_steady,
                "edge_metric": subscription_source,
                "per_room_expected": per_room_expected,
                "per_room_observed": per_room_observed,
                "per_room_ok": per_room_ok,
            },
        )

    # 3. publish_subscriber_sum
    publish_success = worker_outer("messaging_outbox_publish_success_total")
    lease_recoveries = worker_outer("messaging_outbox_lease_recoveries_total")
    publish_success_delta = (
        publish_success["delta"] if publish_success is not None else None
    )
    lease_recoveries_delta = (
        lease_recoveries["delta"] if lease_recoveries is not None else None
    )
    publish_retries = retries["delta"] if retries is not None else None
    success_excess = (
        publish_success_delta - publishes_delta
        if _is_number(publish_success_delta) and _is_number(publishes_delta)
        else None
    )
    # At-least-once redelivery is only provable from positive evidence.  An
    # absent counter is not evidence of zero retries, and an excess publish
    # success over published rows is exactly the duplicate-hint signature.
    redelivery_observed = bool(
        (success_excess is not None and success_excess > 0)
        or (_is_number(lease_recoveries_delta) and lease_recoveries_delta > 0)
        or (_is_number(publish_retries) and publish_retries > 0)
    )
    edge_enqueued = edge_outer("messaging_ws_hints_enqueued_total")
    edge_duplicates = edge_outer("messaging_ws_hints_duplicates_total")
    enqueued_delta = edge_enqueued["delta"] if edge_enqueued is not None else None
    duplicates_delta = edge_duplicates["delta"] if edge_duplicates is not None else None
    frames_delta = broker_frames["delta"] if broker_frames is not None else None
    hint_sum = (
        enqueued_delta + duplicates_delta
        if _is_number(enqueued_delta) and _is_number(duplicates_delta)
        else None
    )
    edge_conservation = {
        "formula": (
            "messaging_ws_broker_frames_received_total == "
            "messaging_ws_hints_enqueued_total + "
            "messaging_ws_hints_duplicates_total"
        ),
        "broker_frames_received": frames_delta,
        "hints_enqueued": enqueued_delta,
        "hints_duplicates": duplicates_delta,
        "observed_enqueued_plus_duplicates": hint_sum,
        "delta": (
            frames_delta - hint_sum
            if _is_number(frames_delta) and hint_sum is not None
            else None
        ),
        "status": (
            "unavailable"
            if not _is_number(frames_delta) or hint_sum is None
            else ("pass" if frames_delta == hint_sum else "fail")
        ),
    }
    if delivered is None:
        checks["publish_subscriber_sum"] = _gate_check(
            "unavailable", expected_broker_frames, None, None,
            {
                "reason": "messaging_outbox_delivered_subscribers_total absent",
                "publish_retries": publish_retries,
                "assumption_holds": assumption_holds,
                "edge_frame_conservation": edge_conservation,
            },
        )
    elif accounting_missing:
        checks["publish_subscriber_sum"] = _gate_check(
            "unavailable", None, None, None,
            {
                "reason": (
                    "canonical and writes accounting absent; expected delivery "
                    "count is unknown"
                ),
                "publish_success": publish_success_delta,
                "published_total": publishes_delta,
                "lease_recoveries": lease_recoveries_delta,
                "publish_retries": publish_retries,
                "assumption_holds": assumption_holds,
                "edge_frame_conservation": edge_conservation,
            },
        )
    else:
        observed = delivered["delta"]
        exact = (
            observed == expected_broker_frames
            and (
                publish_success_delta is None
                or (
                    _is_number(publishes_delta)
                    and publish_success_delta == publishes_delta
                )
            )
            and (lease_recoveries_delta is None or lease_recoveries_delta == 0)
            and (publish_retries is None or publish_retries == 0)
        )
        # Relax equality only when duplicate delivery was actually observed;
        # a missing counter is never a licence to accept a shortfall.
        ok = observed >= expected_broker_frames if redelivery_observed else exact
        checks["publish_subscriber_sum"] = _gate_check(
            "pass" if ok else "fail",
            expected_broker_frames,
            observed,
            observed - expected_broker_frames,
            {
                "publish_success": publish_success_delta,
                "published_total": publishes_delta,
                "lease_recoveries": lease_recoveries_delta,
                "publish_retries": publish_retries,
                "publish_success_excess": success_excess,
                "redelivery_observed": redelivery_observed,
                "exact": exact,
                "assumption_holds": assumption_holds,
                "architecture": architecture,
                "edge_frame_conservation": edge_conservation,
            },
        )

    # 4. broker_frames_received
    if broker_frames is None or delivered is None:
        checks["broker_frames_received"] = _gate_check(
            "unavailable", delivered["delta"] if delivered else None, None, None,
            {
                "reason": "edge broker frames or delivered subscribers absent",
            },
        )
    else:
        observed = broker_frames["delta"]
        expected = delivered["delta"]
        checks["broker_frames_received"] = _gate_check(
            "pass" if observed == expected else "fail",
            expected,
            observed,
            observed - expected,
            {
                "edge_counter": "messaging_ws_broker_frames_received_total",
                "worker_counter": "messaging_outbox_delivered_subscribers_total",
            },
        )

    # 5. ws_hints_written
    slow = slow_closes["delta"] if slow_closes is not None else None
    revoked = revocations["delta"] if revocations is not None else None
    if accounting_missing:
        checks["ws_hints_written"] = _gate_check(
            "unavailable", None, None, None,
            {
                "reason": (
                    "canonical and writes accounting absent; expected delivery "
                    "count is unknown"
                ),
                "slow_consumer_closes": slow,
                "revocation_closes": revoked,
            },
        )
    elif hints is None:
        checks["ws_hints_written"] = _gate_check(
            "unavailable", expected_deliveries, None, None,
            {"reason": "messaging_ws_hints_sent_total absent"},
        )
    elif (slow or 0) > 0 or (revoked or 0) > 0:
        checks["ws_hints_written"] = _gate_check(
            "unavailable", expected_deliveries, hints["delta"], None,
            {
                "slow_consumer_closes": slow,
                "revocation_closes": revoked,
                "reason": "connection closes make the hint count a lower bound",
            },
        )
    else:
        observed = hints["delta"]
        checks["ws_hints_written"] = _gate_check(
            "pass" if observed == expected_deliveries else "fail",
            expected_deliveries,
            observed,
            observed - expected_deliveries,
            {
                "slow_consumer_closes": slow,
                "revocation_closes": revoked,
            },
        )

    # 6. recipient_bodies_applied
    summary_verified = None
    if summary is not None:
        counts = summary.get("counts") or {}
        value = counts.get("verified_recipients")
        if _is_int(value):
            summary_verified = value
    raw_verified, verified_source = _verified_recipients(raw, manifest)
    verified = summary_verified if summary_verified is not None else raw_verified
    source_note = "summary" if summary_verified is not None else verified_source
    if accounting_missing:
        checks["recipient_bodies_applied"] = _gate_check(
            "unavailable", None, None, None,
            {
                "reason": (
                    "canonical and writes accounting absent; expected delivery "
                    "count is unknown"
                ),
                "source": source_note,
            },
        )
    elif verified is None:
        checks["recipient_bodies_applied"] = _gate_check(
            "unavailable", expected_deliveries, None, None,
            {"reason": "no summary or recipient evidence"},
        )
    else:
        checks["recipient_bodies_applied"] = _gate_check(
            "pass" if verified == expected_deliveries else "fail",
            expected_deliveries,
            verified,
            verified - expected_deliveries,
            {
                "source": source_note,
                "canonical_source": source,
                "writes_by_room": {
                    room["room_id"]: writes_by_room.get(room["room_id"], 0)
                    for room in manifest["rooms"]
                },
                "readers_by_room": {
                    room["room_id"]: readers_by_room.get(room["room_id"], 0)
                    for room in manifest["rooms"]
                },
            },
        )

    statuses = [block["status"] for block in checks.values()]
    if "fail" in statuses:
        overall = "fail"
    elif "unavailable" in statuses:
        overall = "incomplete"
    else:
        overall = "pass"
    return {
        "contract": GATE5_CONTRACT,
        "analysis_version": ANALYSIS_VERSION,
        "run_id": manifest["run_id"],
        "cell": manifest.get("cell"),
        "rep": manifest.get("rep"),
        "seed": manifest.get("seed"),
        "status": overall,
        "architecture": architecture,
        "assumptions": {
            "expected_writes": "send.done.sent",
            "expected_deliveries": "sum(writes_in_room * readers_in_room)",
            "expected_subs": (
                "rooms with at least one reader" if architecture == "A3"
                else "sum(readers_in_room)"
            ),
            "expected_broker_frames": (
                "writes in rooms with at least one reader" if architecture == "A3"
                else "expected_deliveries"
            ),
            "a3_fanout_assumption_holds": assumption_holds,
        },
        "denominators": {
            "send_done_sent": expected_writes,
            "canonical_count": canonical_count,
            "writes_by_room": {
                room["room_id"]: writes_by_room.get(room["room_id"], 0)
                for room in manifest["rooms"]
            },
            "readers_by_room": {
                room["room_id"]: readers_by_room.get(room["room_id"], 0)
                for room in manifest["rooms"]
            },
            "expected_subs": expected_subs,
            "expected_deliveries": expected_deliveries,
            "expected_broker_frames": expected_broker_frames,
            "probe_attempts": probes["attempts"],
        },
        "edge_frame_conservation": edge_conservation,
        "checks": checks,
    }


# ---------------------------------------------------------------------------
# Deterministic SVG


FONT = "Inter, 'Helvetica Neue', Helvetica, Arial, sans-serif"
INK = "#1b2430"
MUTED = "#5d6b7a"
GRID = "#d9e1e8"
PANEL = "#f7f9fb"
ACCENT = "#2f6f9f"
GOOD = "#1f7a4d"
BAD = "#b23a3a"
WARN = "#9a6b00"
SHADE = "#bcd3e6"


def _svg_text(
    x: float,
    y: float,
    text: Any,
    *,
    size: int = 12,
    fill: str = INK,
    anchor: str = "start",
    weight: str = "normal",
    family: str = FONT,
    opacity: float | None = None,
) -> str:
    extra = f' font-weight="{weight}"' if weight != "normal" else ""
    alpha = f' opacity="{opacity:.2f}"' if opacity is not None else ""
    return (
        f'<text x="{x:.2f}" y="{y:.2f}" font-family="{escape(family)}" '
        f'font-size="{size}" fill="{fill}" text-anchor="{anchor}"{extra}{alpha}>'
        f"{escape(str(text))}</text>"
    )


def _svg_rect(
    x: float, y: float, width: float, height: float,
    *, fill: str, stroke: str | None = None, opacity: float | None = None,
    rx: float = 0,
) -> str:
    stroke_attr = f' stroke="{stroke}"' if stroke else ""
    alpha = f' opacity="{opacity:.2f}"' if opacity is not None else ""
    return (
        f'<rect x="{x:.2f}" y="{y:.2f}" width="{max(0.0, width):.2f}" '
        f'height="{max(0.0, height):.2f}" rx="{rx:.1f}" fill="{fill}"'
        f"{stroke_attr}{alpha}/>"
    )


def _svg_line(
    x1: float, y1: float, x2: float, y2: float,
    *, stroke: str = GRID, width: float = 1, dash: str | None = None,
    opacity: float | None = None,
) -> str:
    dash_attr = f' stroke-dasharray="{dash}"' if dash else ""
    alpha = f' opacity="{opacity:.2f}"' if opacity is not None else ""
    return (
        f'<line x1="{x1:.2f}" y1="{y1:.2f}" x2="{x2:.2f}" y2="{y2:.2f}" '
        f'stroke="{stroke}" stroke-width="{width:.2f}"{dash_attr}{alpha}/>'
    )


def _svg_polyline(points: list[tuple[float, float]], *, stroke: str,
                  width: float = 1.6, dash: str | None = None) -> str:
    if len(points) < 2:
        return ""
    raw = " ".join(f"{x:.2f},{y:.2f}" for x, y in points)
    dash_attr = f' stroke-dasharray="{dash}"' if dash else ""
    return (
        f'<polyline points="{raw}" fill="none" stroke="{stroke}" '
        f'stroke-width="{width:.2f}" stroke-linejoin="round" '
        f'stroke-linecap="round"{dash_attr}/>'
    )


def _svg_document(
    width: int,
    height: int,
    title: str,
    subtitle: str,
    body: list[str],
    provenance: list[str],
) -> str:
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" role="img">',
        f"<title>{escape(title)}</title>",
        f"<desc>{escape(subtitle)}</desc>",
        _svg_rect(0, 0, width, height, fill="#ffffff"),
        _svg_text(28, 34, title, size=19, weight="600"),
        _svg_text(28, 56, subtitle, size=12, fill=MUTED),
        *body,
    ]
    footer_y = height - (18 * len(provenance) + 18)
    lines.append(_svg_line(28, footer_y - 8, width - 28, footer_y - 8, stroke=GRID))
    for index, line in enumerate(provenance):
        lines.append(
            _svg_text(28, footer_y + 10 + index * 17, line, size=10, fill=MUTED)
        )
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def _provenance_lines(provenance: dict[str, Any]) -> list[str]:
    return [
        f"run {provenance['run_id']} · cell {provenance['cell']} · rep {provenance['rep']} "
        f"· seed {provenance['seed']} · {provenance['architecture']}",
        f"git {provenance['git_sha']} · manifest sha256 {provenance['manifest_sha256']}",
        "Independent stage durations — percentiles are never subtracted or pooled "
        "across hosts or trials.",
    ]


def _bar_value(value_ms: float | None) -> str:
    if value_ms is None:
        return "n/a"
    if value_ms >= 100:
        return f"{value_ms:.0f}"
    if value_ms >= 10:
        return f"{value_ms:.1f}"
    if value_ms >= 1:
        return f"{value_ms:.2f}"
    return f"{value_ms:.3f}"


def write_latency_waterfall(
    path: Path,
    stages: list[dict[str, Any]],
    provenance: dict[str, Any],
) -> None:
    width, height = 1240, 120 + len(stages) * 46 + 120
    plotted = [stage for stage in stages if stage["p50_ms"] is not None]
    values = [
        value
        for stage in plotted
        for value in (stage["p50_ms"], stage["p95_ms"], stage["p99_ms"])
        if value is not None and value > 0
    ]
    low = min([0.001] + values)
    high = max([1.0] + values)
    log_low = math.floor(math.log10(low))
    log_high = math.ceil(math.log10(high))
    if log_high - log_low < 1:
        log_high = log_low + 1
    plot_left, plot_right = 380, 1010

    def x(value_ms: float) -> float:
        clipped = min(max(value_ms, 10**log_low), 10**log_high)
        fraction = (math.log10(clipped) - log_low) / (log_high - log_low)
        return plot_left + fraction * (plot_right - plot_left)

    body: list[str] = []
    body.append(
        _svg_text(
            28, 80,
            "Independent stage durations — not additive percentiles",
            size=12, fill=BAD, weight="600",
        )
    )
    body.append(
        _svg_text(28, 98, "Stage p50 / p95 / p99 (ms, log scale) · server histogram rows: "
                  "13-bucket linear approximation · client rows: exact nearest-rank",
                  size=10, fill=MUTED)
    )
    for tick in range(log_low, log_high + 1):
        tick_x = x(10**tick)
        body.append(_svg_line(tick_x, 108, tick_x, height - 100, stroke=GRID))
        body.append(
            _svg_text(tick_x, height - 86, f"{10**tick:g}", size=10, anchor="middle",
                      fill=MUTED)
        )
    body.append(_svg_text((plot_left + plot_right) / 2, height - 70,
                          "milliseconds (log10)", size=10, anchor="middle", fill=MUTED))
    body.append(_svg_text(28, height - 86, "stage", size=10, weight="600", fill=MUTED))
    legend_x = 700
    for index, (label, color) in enumerate(
        (("p50", "#2f6f9f"), ("p95", "#cc7a2b"), ("p99", "#8a3f63"))
    ):
        body.append(_svg_rect(legend_x + index * 70, 72, 12, 10, fill=color, rx=2))
        body.append(_svg_text(legend_x + index * 70 + 18, 81, label, size=11, fill=MUTED))

    y = 126
    for stage in stages:
        body.append(_svg_text(28, y + 12, stage["label"], size=11))
        body.append(
            _svg_text(
                28, y + 27,
                stage.get("note") or f"n={stage['count']}",
                size=9, fill=MUTED,
            )
        )
        if stage["p50_ms"] is None:
            body.append(_svg_text(plot_left + 6, y + 12, "not available", size=10,
                                  fill=MUTED))
        else:
            for offset, key, color in (
                (0, "p50_ms", "#2f6f9f"),
                (10, "p95_ms", "#cc7a2b"),
                (20, "p99_ms", "#8a3f63"),
            ):
                value = stage[key]
                if value is None:
                    continue
                overflow = bool(
                    (stage.get("overflow") or {}).get(key.removesuffix("_ms"))
                )
                end_x = plot_right if overflow else x(value)
                body.append(_svg_rect(plot_left, y + offset - 4,
                                      end_x - plot_left, 7, fill=color, rx=2))
                label = f">{_bar_value(value)} ms" if overflow else _bar_value(value)
                body.append(
                    _svg_text(end_x + 6, y + offset + 2, label,
                              size=9, fill=MUTED)
                )
        y += 46

    provenance = dict(provenance)
    provenance_lines = _provenance_lines(provenance)
    path.write_text(
        _svg_document(
            width,
            height,
            "F3.2 latency waterfall · independent stage durations",
            "Each row is measured on the host that owns it; no percentile is "
            "subtracted from another stage. Server histogram rows are "
            "13-bucket linear approximations; client raw rows are exact "
            "nearest-rank percentiles. Overflow rows read > last finite bucket.",
            body,
            provenance_lines,
        ),
        encoding="utf-8",
    )


def _panel(
    x0: float,
    y0: float,
    width: float,
    height: float,
    title: str,
    series: list[dict[str, Any]],
    *,
    x_min: float,
    x_max: float,
    y_max: float,
    measure_seconds: float,
    delta_seconds: float,
    cap_line: float | None,
    empty_note: str | None,
) -> list[str]:
    body: list[str] = []
    plot_left = x0 + 44
    plot_top = y0 + 26
    plot_width = width - 60
    plot_height = height - 54
    body.append(_svg_rect(x0, y0, width, height, fill=PANEL, stroke=GRID, rx=6))
    body.append(_svg_text(x0 + 10, y0 + 17, title, size=11, weight="600"))

    def px(value: float) -> float:
        span = x_max - x_min or 1.0
        return plot_left + (value - x_min) / span * plot_width

    def py(value: float) -> float:
        return plot_top + plot_height - min(value, y_max) / (y_max or 1.0) * plot_height

    body.append(_svg_line(plot_left, plot_top + plot_height, plot_left + plot_width,
                          plot_top + plot_height, stroke=GRID))
    body.append(_svg_line(plot_left, plot_top, plot_left, plot_top + plot_height,
                          stroke=GRID))
    body.append(_svg_text(plot_left - 6, plot_top + 8, f"{y_max:g}", size=8,
                          anchor="end", fill=MUTED))
    body.append(_svg_text(plot_left - 6, plot_top + plot_height, "0", size=8,
                          anchor="end", fill=MUTED))
    body.append(_svg_text(plot_left - 6, plot_top + plot_height / 2, "%", size=8,
                          anchor="end", fill=MUTED))
    if x_min < 0 < x_max:
        body.append(_svg_line(px(0), plot_top, px(0), plot_top + plot_height,
                              stroke=MUTED, width=1.2))
        body.append(_svg_text(px(0), plot_top + plot_height + 12, "warmup end",
                              size=8, anchor="middle", fill=MUTED))
    if x_min < measure_seconds < x_max:
        body.append(_svg_line(px(measure_seconds), plot_top, px(measure_seconds),
                              plot_top + plot_height, stroke=MUTED, width=1.2,
                              dash="3 3"))
        body.append(_svg_text(px(measure_seconds), plot_top + plot_height + 12,
                              "measure end", size=8, anchor="middle", fill=MUTED))
    if delta_seconds > 0:
        for boundary, label in ((0.0, "±delta"), (measure_seconds, "±delta")):
            left = px(boundary - delta_seconds)
            right = px(boundary + delta_seconds)
            if right > left:
                body.append(_svg_rect(left, plot_top, right - left, plot_height,
                                      fill=SHADE, opacity=0.45))
    if cap_line is not None and cap_line <= y_max:
        body.append(_svg_line(plot_left, py(cap_line), plot_left + plot_width, py(cap_line),
                              stroke=ACCENT, width=1, dash="4 3", opacity=0.8))
    if empty_note:
        body.append(_svg_text(plot_left + plot_width / 2, plot_top + plot_height / 2,
                              empty_note, size=10, anchor="middle", fill=MUTED))
    for entry in series:
        points = [(px(t), py(v)) for t, v in entry["points"] if x_min <= t <= x_max]
        color = entry["color"]
        dash = entry.get("dash")
        body.append(_svg_polyline(points, stroke=color, dash=dash))
        if points:
            body.append(_svg_text(points[-1][0], points[-1][1] - 3,
                                  entry.get("label", ""), size=8, fill=color,
                                  anchor="end"))
    return body


def write_role_utilization(
    path: Path,
    panels: list[dict[str, Any]],
    windows: dict[str, Any],
    provenance: dict[str, Any],
    selected: dict[str, dict[str, Any]],
) -> None:
    columns = 4
    rows = max(1, math.ceil((len(panels) + 1) / columns))
    panel_width, panel_height = 290, 190
    width = columns * panel_width + 40
    height = 96 + rows * panel_height + 110
    x_min = -float((provenance.get("warmup_seconds") or 0))
    x_max = float(windows["measure_ns"] + windows["drain_ns"]) / 1e9
    if x_max <= 0:
        x_max = 1.0
    body: list[str] = []
    body.append(
        _svg_text(28, 80,
                  "CPU% sampled on each role's own monotonic clock; x = t - warmup end",
                  size=11, fill=MUTED)
    )
    legend = [
        ("container CPU%", "#2f6f9f"),
        ("host CPU%", "#8a3f63"),
        ("db pool in_use", "#1f7a4d"),
        ("db pool wait", "#9a6b00"),
        ("1 vCPU cap", ACCENT),
        ("±delta alignment band", SHADE),
    ]
    for index, (label, color) in enumerate(legend):
        lx = 620 + (index % 2) * 190
        ly = 80 + (index // 2) * 16
        body.append(_svg_rect(lx, ly - 8, 10, 10, fill=color, rx=2))
        body.append(_svg_text(lx + 14, ly, label, size=9, fill=MUTED))
    for index, panel in enumerate(panels):
        row, column = divmod(index, columns)
        x0 = 20 + column * panel_width
        y0 = 104 + row * panel_height
        delta_seconds = panel.get("delta_ns", 0) / 1e9
        body.extend(
            _panel(
                x0, y0, panel_width - 6, panel_height - 10,
                panel["title"], panel["series"],
                x_min=x_min, x_max=x_max, y_max=panel.get("y_max", 100.0),
                measure_seconds=windows["measure_ns"] / 1e9,
                delta_seconds=delta_seconds,
                cap_line=100.0,
                empty_note=panel.get("empty_note"),
            )
        )
    slot = len(panels)
    row, column = divmod(slot, columns)
    x0 = 20 + column * panel_width
    y0 = 104 + row * panel_height
    body.append(_svg_rect(x0, y0, panel_width - 6, panel_height - 10, fill=PANEL,
                          stroke=GRID, rx=6))
    body.append(_svg_text(x0 + 12, y0 + 22, "How to read this", size=11, weight="600"))
    notes = [
        "Rates use one role's own monotonic pair.",
        "Samples inside the alignment bands are excluded.",
        "Outer first→last samples carry exact integers.",
        "A missing container panel is absent evidence, not zero usage.",
    ]
    for offset, note in enumerate(notes):
        body.append(_svg_text(x0 + 12, y0 + 44 + offset * 17, note, size=9, fill=MUTED))
    provenance_lines = _provenance_lines(provenance)
    provenance_lines.append(
        "Alignment delta per role = generator uncertainty + role uncertainty + "
        "generator wall-mono drift + role wall-mono drift."
    )
    path.write_text(
        _svg_document(
            width,
            height,
            "F3.2 role utilization · five clock domains",
            "Container CPU is % of one vCPU (the dashed cap line marks 1 vCPU); "
            "host CPU is % of all logical CPUs. Cross-host monotonic times are "
            "never subtracted.",
            body,
            provenance_lines,
        ),
        encoding="utf-8",
    )


def write_fanout_conservation(
    path: Path,
    stages: list[dict[str, Any]],
    gate5: dict[str, Any],
    provenance: dict[str, Any],
) -> None:
    width, height = 1240, 560
    body: list[str] = []
    box_width, box_height, gap = 124, 86, 17
    left = 28
    top = 110
    for index, stage in enumerate(stages):
        x = left + index * (box_width + gap)
        ok = stage.get("ok")
        stroke = GOOD if ok is True else (BAD if ok is False else GRID)
        body.append(_svg_rect(x, top, box_width, box_height, fill="#ffffff",
                              stroke=stroke, rx=6))
        body.append(_svg_text(x + box_width / 2, top + 18, stage["label"], size=10,
                              anchor="middle", weight="600"))
        body.append(_svg_text(x + box_width / 2, top + 44, stage["value"], size=17,
                              anchor="middle"))
        body.append(_svg_text(x + box_width / 2, top + 60, stage["detail"], size=8,
                              anchor="middle", fill=MUTED))
        if stage.get("delta") not in (None, 0):
            body.append(_svg_text(x + box_width / 2, top + 74,
                                  f"Δ {stage['delta']:+g}", size=9, anchor="middle",
                                  fill=BAD))
        if index < len(stages) - 1:
            start = x + box_width + 2
            end = x + box_width + gap - 2
            body.append(_svg_line(start, top + box_height / 2, end, top + box_height / 2,
                                  stroke=MUTED, width=1.4))
            body.append(
                f'<path d="M {end - 4:.2f} {top + box_height / 2 - 4:.2f} '
                f'L {end:.2f} {top + box_height / 2:.2f} '
                f'L {end - 4:.2f} {top + box_height / 2 + 4:.2f}" '
                f'fill="none" stroke="{MUTED}" stroke-width="1.4"/>'
            )
    body.append(_svg_text(28, 84,
                          f"Architecture {gate5['architecture']} · stage-flow conservation "
                          "(Gate 5)", size=13, weight="600"))
    body.append(_svg_text(28, 230, "Gate 5 checks", size=13, weight="600"))
    badge_y = 248
    for index, (name, check) in enumerate(sorted(gate5["checks"].items())):
        x = 28 + (index % 3) * 396
        y = badge_y + (index // 3) * 52
        color = {"pass": GOOD, "fail": BAD}.get(check["status"], WARN)
        body.append(_svg_rect(x, y, 374, 40, fill="#ffffff", stroke=color, rx=5))
        body.append(_svg_rect(x, y, 6, 40, fill=color, rx=2))
        body.append(_svg_text(x + 16, y + 17, name, size=10, weight="600"))
        body.append(_svg_text(x + 16, y + 31,
                              f"{check['status'].upper()} · expected {check['expected']!r} "
                              f"· observed {check['observed']!r}",
                              size=8, fill=MUTED))
    body.append(_svg_text(28, 370,
                          "Broker frames differ by architecture; WS hints and verified "
                          "bodies are per recipient.", size=10, fill=MUTED))
    body.append(_svg_text(28, 388,
                          "A failed stage is retained: no recipient is dropped to make "
                          "the cell green.", size=10, fill=MUTED))
    provenance_lines = _provenance_lines(provenance)
    path.write_text(
        _svg_document(
            width,
            height,
            "F3.2 fanout conservation · Gate 5",
            "Writes to outbox to broker frames to verified recipient bodies, "
            "with per-check badges.",
            body,
            provenance_lines,
        ),
        encoding="utf-8",
    )


# ---------------------------------------------------------------------------
# Assembly


def _stage_blocks(
    raw: dict[str, Any],
    summary: dict[str, Any] | None,
    tables: dict[str, OpsTable],
    gate5: dict[str, Any],
    *,
    drain_cutoff_ns: int | None = None,
) -> list[dict[str, Any]]:
    stages: list[dict[str, Any]] = []
    writes = raw["writes"]["records"] if raw["writes"]["present"] else []
    # Match the headline metric: only successful writes offered during the
    # measure phase enter the latency cohort.  The harness records HTTP
    # status integers; a literal "ok" is tolerated for imported fixtures.
    def successful(write: dict[str, Any]) -> bool:
        status = write.get("status")
        if status == "ok":
            return True
        return _is_int(status) and 200 <= int(status) < 300

    measure_writes = [
        write
        for write in writes
        if write.get("phase") == "measure" and successful(write)
    ]
    schedule_lag = []
    ack_latency = []
    for write in measure_writes:
        scheduled = write.get("scheduled_ns")
        start = write.get("send_start_ns")
        ack = write.get("ack_ns")
        if _is_int(scheduled) and _is_int(start) and start >= scheduled:
            schedule_lag.append(start - scheduled)
        if _is_int(start) and _is_int(ack) and ack >= start:
            ack_latency.append(ack - start)

    def add(label: str, values: list[float], note: str | None = None,
            percentiles: dict[str, Any] | None = None) -> None:
        block = percentiles if percentiles is not None else _describe_ns(values)
        overflow: dict[str, bool] = {}
        if isinstance(block.get("p50"), dict):
            # Histogram blocks already carry millisecond quantiles.
            quantile = lambda key: (block.get(key) or {}).get("interpolated_ms")
            count = block.get("count")
            overflow = {
                key: bool((block.get(key) or {}).get("overflow"))
                for key in ("p50", "p95", "p99")
            }
        else:
            quantile = lambda key: _ms(block.get(key))
            count = block.get("count")
        stages.append(
            {
                "label": label,
                "count": count,
                "p50_ms": quantile("p50"),
                "p95_ms": quantile("p95"),
                "p99_ms": quantile("p99"),
                "overflow": overflow,
                "kind": (
                    "histogram_approx"
                    if isinstance(block.get("p50"), dict)
                    else "raw_nearest_rank"
                ),
                "note": note,
            }
        )

    add("Generator schedule lag", schedule_lag, "scheduled → send_start (generator clock)")
    add("Sender HTTP ACK", ack_latency, "send_start → ACK (generator clock)")

    api = tables.get("api")
    if api is not None:
        block = api.histogram("messaging_api_request_duration_seconds",
                              labels={"route": "send"})
        if block is not None:
            add("API send handler", [], "server histogram (route=send)",
                percentiles=block)

    worker = tables.get("worker")
    if worker is not None:
        for phase in ("claim", "publish", "mark"):
            block = worker.histogram("messaging_outbox_phase_duration_seconds",
                                     labels={"phase": phase})
            if block is None:
                block = worker.histogram(
                    "messaging_outbox_phase_duration_seconds",
                    labels={"kind": phase},
                )
            if block is not None:
                add(f"Outbox {phase}", [], "outbox phase histogram",
                    percentiles=block)

    edge = tables.get("edge")
    if edge is not None:
        block = edge.histogram("messaging_ws_revalidation_duration_seconds",
                               labels={"kind": "hint"})
        if block is not None:
            add("Edge revalidation (hint)", [], "membership check histogram",
                percentiles=block)
        block = edge.histogram("messaging_ws_hint_write_duration_seconds")
        if block is not None:
            add("Edge hint write", [], "WebSocket hint write histogram",
                percentiles=block)

    recipients = raw["recipients"]["records"] if raw["recipients"]["present"] else []
    scheduled_by_message = {}
    for write in measure_writes:
        if write.get("seq") is None:
            continue
        scheduled_by_message[(write.get("room_id"), write.get("seq"))] = write.get("scheduled_ns")
    client_values = []
    for recipient in recipients:
        if recipient.get("trigger") != "hint":
            continue
        if recipient.get("status") != "ok":
            continue
        key = (recipient.get("room_id"), recipient.get("seq"))
        if key not in scheduled_by_message:
            continue
        applied = recipient.get("applied_ns")
        if (
            drain_cutoff_ns is not None
            and _is_int(applied)
            and applied > drain_cutoff_ns
        ):
            continue
        hint = recipient.get("hint_ns")
        scheduled = scheduled_by_message.get(key)
        if _is_int(hint) and _is_int(scheduled) and hint >= scheduled:
            client_values.append(hint - scheduled)
    add("Client scheduled → hint", client_values,
        "generator/reader shared clock" if client_values else "not recorded")

    if api is not None:
        block = api.histogram("messaging_api_request_duration_seconds",
                              labels={"route": "history"})
        if block is not None:
            add("API history handler", [], "server histogram (route=history)",
                percentiles=block)

    headline = None
    if summary is not None:
        headline = (
            (summary.get("latency") or {}).get("measure_through_drain")
        )
    if isinstance(headline, dict) and headline.get("p50") is not None:
        add("Headline scheduled → applied", [], "verified measure cohort through drain",
            percentiles=headline)
    else:
        add("Headline scheduled → applied", [], "summary latency block absent")
    return stages


def _utilization_panels(
    roles: dict[str, dict[str, Any]],
    selected: dict[str, dict[str, Any]],
    containers: dict[str, dict[str, Any]],
    tables: dict[str, OpsTable],
    windows: dict[str, Any],
) -> list[dict[str, Any]]:
    order = ("api", "worker", "ingress", "edge", "postgres", "redis", "generator")
    owners = {
        "api": ("api", "api"),
        "worker": ("api", "worker"),
        "ingress": ("api", "ingress"),
        "edge": ("edge", "edge"),
        "postgres": ("postgres", "postgres"),
        "redis": ("redis", "redis"),
        "generator": ("generator", "generator"),
    }
    warmup = windows["wall_ns"].get("warmup_end")
    panels: list[dict[str, Any]] = []
    pool = tables.get("api")

    def relative(role: dict[str, Any], index: int) -> float | None:
        if warmup is None:
            return None
        return (role["samples"][index]["t_wall_start_ns"] - warmup) / 1e9

    for role_name in order:
        owner_name, container_name = owners[role_name]
        role = roles[owner_name]
        container_groups = containers.get(owner_name) or {}
        has_container = container_name in container_groups
        series: list[dict[str, Any]] = []
        cpu_values: list[float] = []
        if has_container:
            points = []
            for index, value in per_sample_cgroup_cpu(role, container_name):
                t = relative(role, index)
                if t is not None:
                    points.append((t, value))
            if points:
                series.append(
                    {"points": points, "color": "#2f6f9f", "label": container_name}
                )
                cpu_values.extend(value for _t, value in points)
        elif role_name == owner_name:
            points = []
            for index, value in per_sample_host_cpu(role):
                t = relative(role, index)
                if t is not None:
                    points.append((t, value))
            if points:
                series.append(
                    {"points": points, "color": "#8a3f63", "label": "host"}
                )
                cpu_values.extend(value for _t, value in points)
        if role_name == "api" and pool is not None:
            overlays = (
                ("messaging_db_pool_in_use_connections", "#1f7a4d", "5 3",
                 "in_use", "gauge"),
                ("messaging_db_pool_in_use", "#1f7a4d", "5 3", "in_use", "gauge"),
                ("messaging_db_pool_wait", "#9a6b00", "2 3", "wait", "gauge"),
                ("messaging_db_pool_waiting", "#9a6b00", "2 3", "waiting", "gauge"),
                ("messaging_db_pool_wait_total", "#9a6b00", "2 3", "wait/s", "counter"),
            )
            used_labels = set()
            for name, color, dash, label, kind in overlays:
                if label.split("/")[0] in used_labels:
                    continue
                if kind == "counter":
                    points = _ops_counter_points(pool, name, warmup)
                else:
                    points = _ops_gauge_points(pool, name, warmup)
                if not points:
                    continue
                used_labels.add(label.split("/")[0])
                peak = max(value for _t, value in points)
                scale = 100.0 / peak if peak > 0 else 0.0
                series.append(
                    {
                        "points": [(t, value * scale) for t, value in points],
                        "color": color,
                        "dash": dash,
                        "label": f"{label} max {peak:g}",
                    }
                )
        panels.append(
            {
                "title": f"{role_name}"
                + (" (container)" if has_container else " (host)"),
                "series": series,
                "y_max": max([100.0] + cpu_values),
                "delta_ns": selected[owner_name]["delta_ns"],
                "empty_note": (
                    None if series
                    else ("no container cgroup" if role_name != owner_name
                          else "no CPU samples")
                ),
            }
        )
    return panels


def _ops_gauge_points(
    table: OpsTable, name: str, warmup_wall: int | None
) -> list[tuple[float, float]]:
    if warmup_wall is None:
        return []
    points: list[tuple[float, float]] = []
    for key, values in table.series.items():
        if key[1] != name:
            continue
        for index, value in values:
            wall = table.role["samples"][index]["t_wall_start_ns"]
            points.append(((wall - warmup_wall) / 1e9, float(value)))
        break
    points.sort()
    return points


def _ops_counter_points(
    table: OpsTable, name: str, warmup_wall: int | None
) -> list[tuple[float, float]]:
    """Per-second increases of a counter, on the owner role's own clock."""
    if warmup_wall is None:
        return []
    points: list[tuple[float, float]] = []
    for key, values in table.series.items():
        if key[1] != name:
            continue
        samples = table.role["samples"]
        for (index_a, value_a), (index_b, value_b) in zip(values, values[1:]):
            seconds = (
                samples[index_b]["t_mono_start_ns"]
                - samples[index_a]["t_mono_start_ns"]
            ) / 1e9
            if seconds <= 0:
                continue
            wall = samples[index_b]["t_wall_start_ns"]
            points.append(
                ((wall - warmup_wall) / 1e9, (value_b - value_a) / seconds)
            )
        break
    points.sort()
    return points


def _fanout_stages(
    gate5: dict[str, Any],
    summary: dict[str, Any] | None,
    raw: dict[str, Any],
    tables: dict[str, OpsTable],
) -> list[dict[str, Any]]:
    checks = gate5["checks"]
    d = gate5["denominators"]

    def value_of(check_name: str, fallback: Any = None) -> Any:
        check = checks.get(check_name) or {}
        observed = check.get("observed")
        return fallback if observed is None else observed

    fetches = None
    if summary is not None:
        fetches = (summary.get("counts") or {}).get("fetch_attempts")
    if fetches is None and raw["fetches"]["present"]:
        fetches = len(raw["fetches"]["records"])
    revalidations = None
    edge = tables.get("edge")
    if edge is not None:
        block = edge.counter("messaging_ws_revalidations_total", window="outer")
        if block is not None:
            revalidations = block["delta"]
    stages = [
        ("Writes", d["send_done_sent"], "send.done"),
        ("Outbox Publishes", value_of("writes_to_outbox", d["send_done_sent"]),
         "published_total"),
        ("Active Subs", value_of("active_subscriptions", d["expected_subs"]),
         gate5["architecture"] + " steady"),
        ("Broker Frames", value_of("broker_frames_received", d["expected_broker_frames"]),
         "edge frames received"),
        ("Revalidations", revalidations, "edge counter"),
        ("WS Hints", value_of("ws_hints_written", d["expected_deliveries"]),
         "hints_sent_total"),
        ("History Fetches", fetches, "fetch attempts"),
        ("Verified Bodies", value_of("recipient_bodies_applied", d["expected_deliveries"]),
         "joined bodies"),
    ]
    output = []
    expected_by_label = {
        "Writes": d["send_done_sent"],
        "Outbox Publishes": d["send_done_sent"],
        "Active Subs": d["expected_subs"],
        "Broker Frames": d["expected_broker_frames"],
        "WS Hints": d["expected_deliveries"],
        "Verified Bodies": d["expected_deliveries"],
    }
    for label, value, detail in stages:
        expected = expected_by_label.get(label)
        delta = None if value is None or expected is None else value - expected
        output.append(
            {
                "label": label,
                "value": "n/a" if value is None else f"{int(value):,}"
                if float(value).is_integer() else f"{value:,.1f}",
                "detail": detail,
                "delta": delta,
                "ok": None if delta is None else delta == 0,
            }
        )
    return output


def _provenance(manifest: dict[str, Any], run_dir: Path, architecture: str,
                roles: dict[str, dict[str, Any]], summary: dict[str, Any] | None,
                summary_file: Path | None) -> dict[str, Any]:
    manifest_path = run_dir / "manifest.json"
    provenance = {
        "run_id": manifest["run_id"],
        "cell": manifest.get("cell"),
        "rep": manifest.get("rep"),
        "seed": manifest.get("seed"),
        "git_sha": manifest.get("git_sha"),
        "architecture": architecture,
        "manifest_sha256": _sha256_file(manifest_path),
        "telemetry_sha256": {
            role: roles[role]["sha256"] for role in ROLES
            if roles[role]["sha256"] is not None
        },
        "summary_sha256": (
            _sha256_file(summary_file)
            if summary is not None and summary_file is not None and summary_file.is_file()
            else None
        ),
        "analysis_version": ANALYSIS_VERSION,
        "generated_by": SCRIPT,
        "warmup_seconds": (manifest.get("workload") or {}).get("warmup_seconds"),
        "measure_seconds": (manifest.get("workload") or {}).get("measure_seconds"),
        "drain_seconds": (manifest.get("workload") or {}).get("drain_seconds"),
    }
    return provenance


def analyze(run_dir: Path, out_dir: Path, *, summary_path: Path | None = None,
            architecture: str | None = None,
            strict_redis_cap: bool = False) -> dict[str, Any]:
    manifest = load_manifest(run_dir)
    send_done = load_send_done(run_dir)
    manifest_architecture = manifest.get("architecture")
    if architecture is None:
        architecture = manifest_architecture
    if architecture not in ARCHITECTURES:
        raise TelemetryError(
            f"architecture must be A2 or A3 (manifest={manifest_architecture!r}, "
            f"argument={architecture!r})"
        )
    if manifest_architecture in ARCHITECTURES and architecture != manifest_architecture:
        raise TelemetryError(
            f"--architecture {architecture} conflicts with manifest architecture "
            f"{manifest_architecture}"
        )
    summary = load_summary(run_dir, out_dir, summary_path, manifest)
    roles = {role: load_role(run_dir, role) for role in ROLES}
    windows = align_windows(send_done, roles)
    selected = select_windows(windows, roles)
    tables = build_ops_tables(roles, selected)
    containers = {
        role: container_resources(roles[role], selected[role]) for role in ROLES
    }
    probes = load_probes(run_dir)
    raw = load_raw(run_dir)

    checks = telemetry_checks(
        manifest, roles, selected, windows, containers, strict_redis_cap, probes
    )
    gate5 = gate5_reconciliation(
        manifest, send_done, architecture, raw, summary, tables, roles, selected, probes
    )
    summary_file = summary_path
    if summary_file is None and summary is not None:
        candidate = out_dir / "summary.json"
        summary_file = candidate if candidate.is_file() else None
    provenance = _provenance(
        manifest, run_dir, architecture, roles, summary, summary_file
    )
    checks["provenance"] = provenance
    gate5["provenance"] = provenance

    engine = {
        "api": api_metrics(tables),
        "worker": worker_metrics(tables),
        "ingress": ingress_metrics(tables),
        "edge": edge_metrics(tables, roles, selected),
        "postgres": postgres_metrics(roles["postgres"], selected["postgres"]),
        "redis": redis_metrics(roles["redis"], selected["redis"]),
        "generator": generator_metrics(roles["generator"], selected["generator"]),
    }
    role_blocks = {
        role: {
            "host": host_resources(roles[role], selected[role]),
            "containers": containers[role],
        }
        for role in ROLES
    }
    writes_by_room, canonical_count, canonical_source = _writes_by_room(raw, manifest)
    verified_count, verified_source = _verified_recipients(raw, manifest)
    basic_counts = {
        "source": "raw",
        "offers": send_done.get("offered"),
        "sent": send_done["sent"],
        "canonical_messages": canonical_count,
        "canonical_source": canonical_source,
        "writes_by_room": writes_by_room,
        "recipient_rows": (
            len(raw["recipients"]["records"]) if raw["recipients"]["present"] else None
        ),
        "verified_recipients": verified_count,
        "verified_source": verified_source,
        "fetch_attempts": (
            len(raw["fetches"]["records"]) if raw["fetches"]["present"] else None
        ),
        "probe_attempts": probes["attempts"],
    }
    if summary is not None:
        summary_counts = summary.get("counts") or {}
        basic_counts = {
            **basic_counts,
            "source": "summary",
            "summary_counts": {
                key: summary_counts[key]
                for key in sorted(summary_counts)
                if isinstance(summary_counts[key], (int, float))
            },
        }
    summary_artifact = {
        "contract": SUMMARY_CONTRACT,
        "analysis_version": ANALYSIS_VERSION,
        "run_id": manifest["run_id"],
        "cell": manifest.get("cell"),
        "rep": manifest.get("rep"),
        "seed": manifest.get("seed"),
        "provenance": provenance,
        "architecture": architecture,
        "windows": {**windows, "roles": selected},
        "roles": role_blocks,
        "counts": basic_counts,
        "engine": engine,
        "probes": probes,
        "telemetry_checks_status": checks["status"],
        "gate5_status": gate5["status"],
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    figures = out_dir / "figures"
    figures.mkdir(parents=True, exist_ok=True)

    waterfall = _stage_blocks(
        raw,
        summary,
        tables,
        gate5,
        drain_cutoff_ns=windows["generator_monotonic_ns"].get("drain_cutoff"),
    )
    write_latency_waterfall(figures / "latency-waterfall.svg", waterfall, provenance)

    panels = _utilization_panels(roles, selected, containers, tables, windows)
    write_role_utilization(figures / "role-utilization.svg", panels, windows,
                           provenance, selected)

    stages = _fanout_stages(gate5, summary, raw, tables)
    write_fanout_conservation(figures / "fanout-conservation.svg", stages, gate5,
                              provenance)

    (out_dir / "telemetry_summary.json").write_text(
        json.dumps(summary_artifact, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (out_dir / "telemetry_checks.json").write_text(
        json.dumps(checks, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (out_dir / "gate5_reconciliation.json").write_text(
        json.dumps(gate5, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return summary_artifact


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="F3.2 companion telemetry analysis")
    parser.add_argument("--run-dir", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--summary", type=Path, default=None)
    parser.add_argument("--architecture", choices=ARCHITECTURES, default=None)
    parser.add_argument("--strict-redis-cap", action="store_true")
    args = parser.parse_args(argv)
    try:
        artifact = analyze(
            args.run_dir,
            args.out,
            summary_path=args.summary,
            architecture=args.architecture,
            strict_redis_cap=args.strict_redis_cap,
        )
    except TelemetryError as error:
        print(f"analyze_telemetry: {error}", file=sys.stderr)
        return 2
    print(
        f"run: {artifact['provenance']['run_id']} "
        f"architecture={artifact['architecture']} "
        f"checks={artifact['telemetry_checks_status']} "
        f"gate5={artifact['gate5_status']}"
    )
    print(f"outputs: {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
