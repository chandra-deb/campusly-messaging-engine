#!/usr/bin/env python3
"""F3.2 per-trial analysis: exact accounting, latency, and qualification.

This script is deliberately pure standard library. It reads one immutable trial
directory, validates the proposed F3.2 manifest and raw record schema, joins
canonical history, sender ACKs and recipient bodies by room and sequence, and
reports accounting holes instead of smoothing them.

The headline latency is the per-recipient interval from the generator's
scheduled send to the first verified contiguous body application, over the
measure cohort through the drain cutoff. An "apply-in-window" subset is
reported separately so a reader cannot confuse "applied before measure_end"
with "completed by the drain cutoff".

The script never marks a trial accepted. It emits an analysis summary, flags,
and a deterministic qualification artifact. A separate owner approval artifact
must reference the qualification SHA-256 before a cell aggregator can mark the
trial accepted.

Usage:
    python3 analyze.py \
        --run-dir fixtures/hand-computable \
        --out /tmp/f3.2-fixture

Exit codes:
    0  input structurally valid; experimental failures are reported as results
    2  a required file or record is missing/malformed, or the manifest violates
       the frozen F3.2 minimum schema
"""

from __future__ import annotations

import argparse
import copy
import csv
import gzip
import hashlib
import json
import math
import re
import statistics
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Iterable

MANIFEST_SCHEMA_VERSION = 2
RECORD_SCHEMA_VERSION = 1
ANALYSIS_VERSION = "f3.2-analysis-v1"
QUALIFICATION_CONTRACT = "f3.2-qualification/v1"
APPROVAL_CONTRACT = "f3.2-owner-approval/v1"

MAX_CHECK_ITEMS = 25
MAX_FETCH_RANGE = 10_000
WINDOW_TOLERANCE_NS = 1_000_000  # 1 ms; the harness computes windows in ns.

RUN_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,80}$")
UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

PHASES = ("warmup", "measure")
TRIGGERS = ("hint", "recovery")
RECIPIENT_STATUSES = ("ok", "missing", "error")

ADMISSION_EVENTS = {
    "reader_dial_error",
    "reader_auth_error",
    "reader_ready_error",
}
SOCKET_EVENTS = {"reader_socket_error", "socket_reconnect"}
INVALID_HINT_EVENTS = {"reader_invalid_hint", "invalid_hint"}
DRAIN_TIMEOUT_EVENTS = {"reader_drain_timeout"}
TERMINAL_READER_FAILURE_EVENTS = (
    ADMISSION_EVENTS
    | {"reader_socket_error", "reader_invalid_hint", "invalid_hint", "reader_fetch_error",
       "reader_drain_timeout"}
)
ALL_READER_FAILURE_EVENTS = TERMINAL_READER_FAILURE_EVENTS | SOCKET_EVENTS
GENERATOR_FAILURE_EVENTS = {"send_error", "fetch_error", "resource_floor_breach"}
KNOWN_EVENTS = {
    "run_start",
    "warmup_end",
    "measure_start",
    "measure_end",
    "send_done",
    "drain_end",
    "reader_done",
    "rusage",
    *ALL_READER_FAILURE_EVENTS,
    *GENERATOR_FAILURE_EVENTS,
}

# Criteria are frozen in the manifest at authoring time. Defaults below are the
# F3.2 minimum; every effective value is echoed into qualification.json and
# covered by criteria_sha256. Changing a default changes the audit artifact.
DEFAULT_CRITERIA: dict[str, Any] = {
    "percentile_method": "nearest-rank",
    "min_measure_completions": None,  # resolved to analysis.p99_min_completions
    "max_measure_skipped": 0,
    "max_warmup_skipped": None,  # recorded, not a hard failure by default
    "max_http_failed": 0,
    "max_run_id_mismatch": 0,
    "max_rep_mismatch": 0,
    "max_seed_mismatch": 0,
    "max_window_mismatch": 0,
    "max_counter_mismatch": 0,
    "max_last_seq_mismatch": 0,
    "max_last_seq_room_missing": 0,
    "max_last_seq_room_extra": 0,
    "max_drain_cutoff_mismatch": 0,
    "max_schedule_span_mismatch": 0,
    "max_offer_gap": 0,
    "max_offer_duplicate": 0,
    "max_offer_extra": 0,
    "max_offer_order": 0,
    "max_routing_mismatch": 0,
    "max_phase_mismatch": 0,
    "max_negative_lag": 0,
    "max_ack_after_actual_end": 0,
    "max_unexpected_payload_size": 0,
    "max_duplicate_client_key": 0,
    "max_duplicate_body": 0,
    "max_duplicate_ack": 0,
    "max_canonical_missing": 0,
    "max_canonical_unacked": 0,
    "max_canonical_extra": 0,
    "max_canonical_mismatch": 0,
    "max_canonical_duplicate": 0,
    "max_canonical_sequence_gap": 0,
    "max_canonical_message_id_duplicate": 0,
    "max_canonical_sender_mismatch": 0,
    "max_canonical_sender_missing": 0,
    "max_canonical_client_key_mismatch": 0,
    "max_missing": 0,
    "max_duplicate": 0,
    "max_extra": 0,
    "max_identity_mismatch": 0,
    "max_body_mismatch": 0,
    "max_after_drain": 0,
    "max_after_reader_failure": 0,
    "max_errors": 0,
    "max_applied_before_scheduled": 0,
    "max_recipient_status_inconsistent": 0,
    "max_unknown_recipient": 0,
    "max_unknown_room": 0,
    "max_unknown_reader": 0,
    "max_fetch_errors": 0,
    "max_fetch_missing": 0,
    "max_fetch_mismatch": 0,
    "max_fetch_window_mismatch": 0,
    "max_fetch_invalid_range": 0,
    "max_reader_failures": 0,
    "max_readers_done_failures": 0,
    "max_admission_errors": 0,
    "max_socket_events": 0,
    "max_invalid_hints": 0,
    "max_drain_timeouts": 0,
    "max_fetch_after_reader_failure": 0,
    "max_readers_ready_after_start": 0,
    "max_readers_after_drain": 0,
    "max_readers_done_completed_mismatch": 0,
    "max_unclassified_failure_event": 0,
    "max_runtime_errors": 0,
    "max_generator_lag_p99_ns": None,
    "require_power": True,
}

BOOL_CRITERIA = {"require_power"}
OPTIONAL_INT_CRITERIA = {
    "min_measure_completions",
    "max_warmup_skipped",
    "max_generator_lag_p99_ns",
}
STRING_CRITERIA = {"percentile_method"}


class AnalysisError(Exception):
    """Raised when a trial directory or record cannot be interpreted."""


# ---------------------------------------------------------------------------
# Generic helpers


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _need_int(
    record: dict[str, Any], field: str, source: str, minimum: int | None = None
) -> int:
    if field not in record:
        raise AnalysisError(f"{source}: missing field {field!r}")
    value = record[field]
    if not _is_int(value):
        raise AnalysisError(f"{source}: {field} must be an integer, got {value!r}")
    if minimum is not None and value < minimum:
        raise AnalysisError(f"{source}: {field} must be >= {minimum}, got {value}")
    return value


def _need_optional_int(
    record: dict[str, Any], field: str, source: str, minimum: int | None = None
) -> int | None:
    value = record.get(field)
    if value is None:
        return None
    if not _is_int(value):
        raise AnalysisError(f"{source}: {field} must be an integer or null, got {value!r}")
    if minimum is not None and value < minimum:
        raise AnalysisError(f"{source}: {field} must be >= {minimum}, got {value}")
    return value


def _need_str(
    record: dict[str, Any], field: str, source: str, *, allow_empty: bool = False
) -> str:
    if field not in record:
        raise AnalysisError(f"{source}: missing field {field!r}")
    value = record[field]
    if not isinstance(value, str):
        raise AnalysisError(f"{source}: {field} must be a string, got {value!r}")
    if not allow_empty and not value:
        raise AnalysisError(f"{source}: {field} must be non-empty")
    return value


def _need_bool(record: dict[str, Any], field: str, source: str) -> bool:
    if field not in record:
        raise AnalysisError(f"{source}: missing field {field!r}")
    value = record[field]
    if not isinstance(value, bool):
        raise AnalysisError(f"{source}: {field} must be a boolean, got {value!r}")
    return value


def _need_number(record: dict[str, Any], field: str, source: str) -> float:
    if field not in record:
        raise AnalysisError(f"{source}: missing field {field!r}")
    value = record[field]
    if not _is_number(value) or not math.isfinite(value):
        raise AnalysisError(f"{source}: {field} must be a finite number, got {value!r}")
    return float(value)


def _check_uuid(value: str, source: str, field: str) -> str:
    if not UUID_RE.match(value):
        raise AnalysisError(f"{source}: {field} must be a lowercase UUID, got {value!r}")
    return value


def _check_sha256(value: str, source: str, field: str) -> str:
    if not SHA256_RE.match(value):
        raise AnalysisError(f"{source}: {field} must be a lowercase SHA-256, got {value!r}")
    return value


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: Path) -> str:
    return _sha256_bytes(path.read_bytes())


def _stable_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n"


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _write_csv(path: Path, rows: list[dict[str, Any]], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def _open_text(path: Path):
    if path.suffix == ".gz":
        return gzip.open(path, "rt", encoding="utf-8")
    return path.open("r", encoding="utf-8")


def _candidate_paths(run_dir: Path, name: str) -> list[Path]:
    return [
        run_dir / "raw" / f"{name}.jsonl",
        run_dir / "raw" / f"{name}.jsonl.gz",
        run_dir / f"{name}.jsonl",
        run_dir / f"{name}.jsonl.gz",
    ]


def nearest_rank(sorted_values: list[float], percentile: float) -> float | None:
    """Nearest-rank percentile. `percentile` is in [0, 100]."""
    if not sorted_values:
        return None
    if percentile <= 0:
        return sorted_values[0]
    rank = math.ceil((percentile / 100.0) * len(sorted_values))
    rank = max(1, min(len(sorted_values), rank))
    return sorted_values[rank - 1]


def rate(numerator: float, denominator: float | None) -> dict[str, Any]:
    """A rate with an explicit numerator and denominator."""
    if denominator is None or denominator <= 0:
        return {
            "numerator": numerator,
            "denominator": denominator,
            "value": None,
            "defined": False,
        }
    return {
        "numerator": numerator,
        "denominator": denominator,
        "value": numerator / denominator,
        "defined": True,
    }


def percentile_block(
    values: Iterable[float], p99_min: int, *, cohort: int | None = None
) -> dict[str, Any]:
    """Nearest-rank percentiles plus an honest small-tail description."""
    ordered = sorted(float(value) for value in values)
    count = len(ordered)
    if not ordered:
        return {
            "count": 0,
            "cohort": cohort,
            "coverage": rate(0, cohort),
            "min": None,
            "p50": None,
            "p95": None,
            "p99": None,
            "max": None,
            "mean": None,
            "underpowered": True,
            "p99_rank": None,
            "p99_equals_max": None,
            "tail": {
                "observations_above_p95": 0,
                "observations_above_p99": 0,
                "p99_is_max": None,
                "max_over_p50": None,
                "count_above_2x_p50": 0,
                "count_above_5x_p50": 0,
                "top10_ns": [],
                "small_tail": True,
            },
        }
    p50 = nearest_rank(ordered, 50)
    p95 = nearest_rank(ordered, 95)
    p99 = nearest_rank(ordered, 99)
    p99_rank = math.ceil(0.99 * count) if count else None
    above_p95 = count - math.ceil(0.95 * count)
    above_p99 = count - math.ceil(0.99 * count)
    assert p50 is not None
    max_over_p50 = (ordered[-1] / p50) if p50 > 0 else None
    return {
        "count": count,
        "cohort": cohort,
        "coverage": rate(count, cohort),
        "min": ordered[0],
        "p50": p50,
        "p95": p95,
        "p99": p99,
        "max": ordered[-1],
        "mean": statistics.fmean(ordered),
        "underpowered": count < p99_min,
        "p99_rank": p99_rank,
        "p99_equals_max": p99 == ordered[-1],
        "tail": {
            "observations_above_p95": above_p95,
            "observations_above_p99": above_p99,
            "p99_is_max": p99 == ordered[-1],
            "max_over_p50": max_over_p50,
            "count_above_2x_p50": sum(1 for value in ordered if value > 2 * p50),
            "count_above_5x_p50": sum(1 for value in ordered if value > 5 * p50),
            "top10_ns": list(reversed(ordered[-10:])),
            "small_tail": above_p95 < 5 or count < 100 or p99 == ordered[-1],
        },
    }


def describe(values: Iterable[float | None]) -> dict[str, Any]:
    ordered = sorted(float(value) for value in values if value is not None)
    if not ordered:
        return {"count": 0, "median": None, "min": None, "max": None}
    return {
        "count": len(ordered),
        "median": statistics.median(ordered),
        "min": ordered[0],
        "max": ordered[-1],
    }


def _flag(flags: dict[str, list[dict[str, Any]]], name: str, **detail: Any) -> None:
    flags[name].append(detail)


def _new_flags(names: Iterable[str]) -> dict[str, list[dict[str, Any]]]:
    return {name: [] for name in names}


# ---------------------------------------------------------------------------
# Manifest schema


def _validate_manifest(manifest: dict[str, Any], source: str) -> None:
    if manifest.get("schema_version") != MANIFEST_SCHEMA_VERSION:
        raise AnalysisError(
            f"{source}: schema_version must be {MANIFEST_SCHEMA_VERSION}, "
            f"got {manifest.get('schema_version')!r}"
        )
    run_id = _need_str(manifest, "run_id", source)
    if not RUN_ID_RE.match(run_id):
        raise AnalysisError(f"{source}: run_id must match ^[A-Za-z0-9._-]{{1,80}}$")
    _need_int(manifest, "rep", source, minimum=0)
    _need_int(manifest, "seed", source)
    cell = _need_str(manifest, "cell", source)
    if cell not in ("C", "D"):
        raise AnalysisError(f"{source}: cell must be C or D, got {cell!r}")
    run_kind = _need_str(manifest, "run_kind", source)
    if run_kind not in ("functional", "pilot", "accepted_candidate"):
        raise AnalysisError(
            f"{source}: run_kind must be functional, pilot or accepted_candidate, "
            f"got {run_kind!r}"
        )
    _need_str(manifest, "git_sha", source)
    if "created_utc" in manifest:
        _need_str(manifest, "created_utc", source)
    if "seeds" in manifest:
        seeds = manifest["seeds"]
        if not isinstance(seeds, list) or any(not _is_int(seed) for seed in seeds):
            raise AnalysisError(f"{source}: seeds must be a list of integers")
        if manifest["seed"] not in seeds:
            raise AnalysisError(f"{source}: seed is not listed in seeds")

    rooms = manifest.get("rooms")
    if not isinstance(rooms, list) or not rooms:
        raise AnalysisError(f"{source}: rooms must be a non-empty list")
    room_ids: set[str] = set()
    for index, room in enumerate(rooms):
        label = f"{source}: rooms[{index}]"
        if not isinstance(room, dict):
            raise AnalysisError(f"{label} must be an object")
        if "room_id" not in room:
            hint = " (F3.1 used 'id'; F3.2 requires 'room_id')" if "id" in room else ""
            raise AnalysisError(f"{label}: missing field 'room_id'{hint}")
        room_id = _need_str(room, "room_id", label)
        if room_id in room_ids:
            raise AnalysisError(f"{label}: duplicate room_id {room_id!r}")
        room_ids.add(room_id)
        readers = room.get("readers")
        if not isinstance(readers, list) or not readers:
            raise AnalysisError(f"{label}: readers must be a non-empty list")
        seen: set[str] = set()
        for reader_index, reader in enumerate(readers):
            if not isinstance(reader, str) or not reader:
                raise AnalysisError(
                    f"{label}: readers[{reader_index}] must be a non-empty string"
                )
            if reader in seen:
                raise AnalysisError(f"{label}: duplicate reader {reader!r}")
            seen.add(reader)
        if "sender" in room:
            _need_str(room, "sender", label)
        if "parity_readers" in room:
            parity = room["parity_readers"]
            if not isinstance(parity, list) or any(
                not isinstance(item, str) or not item for item in parity
            ):
                raise AnalysisError(
                    f"{label}: parity_readers must be a list of non-empty strings"
                )

    workload = manifest.get("workload")
    if not isinstance(workload, dict):
        raise AnalysisError(f"{source}: workload must be an object")
    wlabel = f"{source}: workload"
    arrival = _need_str(workload, "arrival", wlabel)
    if arrival not in ("poisson", "fixed"):
        raise AnalysisError(f"{wlabel}: arrival must be poisson or fixed")
    offered_rate = _need_number(workload, "offered_rate_per_second", wlabel)
    if offered_rate <= 0:
        raise AnalysisError(f"{wlabel}: offered_rate_per_second must be positive")
    _need_int(workload, "warmup_seconds", wlabel, minimum=0)
    _need_int(workload, "measure_seconds", wlabel, minimum=1)
    _need_int(workload, "drain_seconds", wlabel, minimum=0)
    payload_sizes = workload.get("payload_sizes")
    payload_mix = workload.get("payload_mix")
    if (
        not isinstance(payload_sizes, list)
        or not payload_sizes
        or any(not _is_int(size) or size < 1 or size > 8192 for size in payload_sizes)
    ):
        raise AnalysisError(f"{wlabel}: payload_sizes must be a non-empty list in 1..8192")
    if (
        not isinstance(payload_mix, list)
        or len(payload_mix) != len(payload_sizes)
        or any(not _is_number(mix) or not math.isfinite(mix) or mix < 0 for mix in payload_mix)
    ):
        raise AnalysisError(
            f"{wlabel}: payload_mix must be a non-negative finite list of equal length"
        )
    if abs(sum(float(mix) for mix in payload_mix) - 1.0) > 1e-6:
        raise AnalysisError(f"{wlabel}: payload_mix must sum to 1.0")
    _need_int(workload, "max_in_flight", wlabel, minimum=1)
    _need_int(workload, "history_page_limit", wlabel, minimum=1)
    _need_int(workload, "fetch_retry_millis", wlabel, minimum=1)
    fetch_timeout = _need_int(workload, "fetch_timeout_millis", wlabel, minimum=1)
    if fetch_timeout < workload["fetch_retry_millis"]:
        raise AnalysisError(f"{wlabel}: fetch_timeout_millis must be >= fetch_retry_millis")
    if workload["max_in_flight"] > 1024:
        raise AnalysisError(f"{wlabel}: max_in_flight must be <= 1024")
    if workload["history_page_limit"] > 100:
        raise AnalysisError(f"{wlabel}: history_page_limit must be <= 100")

    analysis = manifest.get("analysis")
    if not isinstance(analysis, dict):
        raise AnalysisError(f"{source}: analysis must be an object")
    alabel = f"{source}: analysis"
    _need_int(analysis, "p99_min_completions", alabel, minimum=1)
    method = _need_str(analysis, "percentile_method", alabel)
    if method != "nearest-rank":
        raise AnalysisError(f"{alabel}: percentile_method must be nearest-rank")
    if "criteria" in analysis and not isinstance(analysis["criteria"], dict):
        raise AnalysisError(f"{alabel}: criteria must be an object")

    if "resources" in manifest:
        resources = manifest["resources"]
        if not isinstance(resources, dict):
            raise AnalysisError(f"{source}: resources must be an object")
        cpuset = resources.get("cpuset")
        if cpuset is not None:
            if not isinstance(cpuset, dict) or any(
                not isinstance(key, str) or not isinstance(value, str) or not value
                for key, value in cpuset.items()
            ):
                raise AnalysisError(f"{source}: resources.cpuset must map strings to strings")
    if "host" in manifest and not isinstance(manifest["host"], dict):
        raise AnalysisError(f"{source}: host must be an object")


def _effective_criteria(manifest: dict[str, Any]) -> dict[str, Any]:
    criteria = copy.deepcopy(DEFAULT_CRITERIA)
    analysis = manifest["analysis"]
    criteria["min_measure_completions"] = analysis["p99_min_completions"]
    overrides = analysis.get("criteria") or {}
    for key, value in overrides.items():
        if key not in DEFAULT_CRITERIA:
            raise AnalysisError(
                f"manifest analysis.criteria: unknown key {key!r}; "
                f"allowed keys are {sorted(DEFAULT_CRITERIA)}"
            )
        if key in BOOL_CRITERIA:
            if not isinstance(value, bool):
                raise AnalysisError(f"manifest analysis.criteria.{key} must be a boolean")
        elif key in STRING_CRITERIA:
            if not isinstance(value, str):
                raise AnalysisError(f"manifest analysis.criteria.{key} must be a string")
            if value != "nearest-rank":
                raise AnalysisError(
                    "manifest analysis.criteria.percentile_method only supports nearest-rank"
                )
        elif key in OPTIONAL_INT_CRITERIA:
            if value is not None and (not _is_int(value) or value < 0):
                raise AnalysisError(
                    f"manifest analysis.criteria.{key} must be null or an integer >= 0"
                )
        else:
            if not _is_int(value) or value < 0:
                raise AnalysisError(
                    f"manifest analysis.criteria.{key} must be an integer >= 0"
                )
        criteria[key] = value
    if criteria["min_measure_completions"] is None:
        criteria["min_measure_completions"] = analysis["p99_min_completions"]
    if criteria["percentile_method"] != "nearest-rank":
        raise AnalysisError("only nearest-rank percentiles are supported")
    return criteria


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
    _validate_manifest(manifest, str(path))
    return manifest, _sha256_bytes(raw)


# ---------------------------------------------------------------------------
# Raw file loading


def load_jsonl(
    run_dir: Path,
    name: str,
    *,
    kind: str,
    required: bool = False,
    common: bool = True,
    expect_type: str | None = None,
) -> dict[str, Any]:
    path = next((candidate for candidate in _candidate_paths(run_dir, name) if candidate.is_file()), None)
    if path is None:
        if required:
            raise AnalysisError(f"missing required raw file: {run_dir / 'raw' / (name + '.jsonl')}")
        return {"name": name, "path": None, "present": False, "sha256": None, "records": []}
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
            if common:
                if record.get("v") != RECORD_SCHEMA_VERSION:
                    raise AnalysisError(
                        f"{path}:{lineno}: v must be {RECORD_SCHEMA_VERSION}, "
                        f"got {record.get('v')!r}"
                    )
                if expect_type is not None and record.get("type") != expect_type:
                    raise AnalysisError(
                        f"{path}:{lineno}: expected type {expect_type!r}, "
                        f"got {record.get('type')!r}"
                    )
                if not isinstance(record.get("run_id"), str) or not record["run_id"]:
                    raise AnalysisError(f"{path}:{lineno}: missing run_id")
                if not _is_int(record.get("rep")):
                    raise AnalysisError(f"{path}:{lineno}: missing integer rep")
            records.append(record)
    return {
        "name": name,
        "path": str(path),
        "present": True,
        "sha256": _sha256_file(path),
        "records": records,
    }


def load_send_done(run_dir: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    path = run_dir / "run" / "send.done"
    if not path.is_file():
        raise AnalysisError(f"missing required file: {path}")
    try:
        payload = json.loads(path.read_bytes())
    except json.JSONDecodeError as error:
        raise AnalysisError(f"{path}: {error}") from error
    if not isinstance(payload, dict):
        raise AnalysisError(f"{path}: send.done must be an object")
    label = str(path)
    for field in (
        "start_ns",
        "warmup_end_ns",
        "measure_end_ns",
        "actual_end_ns",
        "drain_cutoff_ns",
        "offered",
        "sent",
        "failed",
        "skipped",
    ):
        _need_int(payload, field, label, minimum=0)
    if payload["start_ns"] <= 0:
        raise AnalysisError(f"{label}: start_ns must be positive")
    last_seq = payload.get("last_seq_by_room")
    if not isinstance(last_seq, dict):
        hint = " (drain_end_ns is not the F3.2 field; use drain_cutoff_ns)" if "drain_end_ns" in payload else ""
        raise AnalysisError(f"{label}: last_seq_by_room must be an object{hint}")
    for room_id, value in last_seq.items():
        if not isinstance(room_id, str) or not room_id:
            raise AnalysisError(f"{label}: last_seq_by_room keys must be non-empty strings")
        if not _is_int(value) or value < 0:
            raise AnalysisError(
                f"{label}: last_seq_by_room[{room_id!r}] must be an integer >= 0"
            )
    if "drain_end_ns" in payload:
        raise AnalysisError(
            f"{label}: drain_end_ns is not part of F3.2; send drain_cutoff_ns"
        )
    if not (
        payload["start_ns"] <= payload["warmup_end_ns"] < payload["measure_end_ns"]
    ):
        raise AnalysisError(
            f"{label}: require start_ns <= warmup_end_ns < measure_end_ns"
        )
    return {
        "data": payload,
        "path": str(path),
        "sha256": _sha256_file(path),
    }


def load_optional_json(run_dir: Path, relative: str) -> dict[str, Any] | None:
    path = run_dir / relative
    if not path.is_file():
        return None
    try:
        value = json.loads(path.read_bytes())
    except json.JSONDecodeError as error:
        raise AnalysisError(f"{path}: {error}") from error
    if not isinstance(value, dict):
        raise AnalysisError(f"{path}: expected a JSON object")
    return value


# ---------------------------------------------------------------------------
# Validation and joins


def _window_checks(
    manifest: dict[str, Any], send_done: dict[str, Any], flags: dict[str, list[dict[str, Any]]]
) -> None:
    """Check the frozen F3.2 window contract.

    ``internal/f3/trial.go`` derives the drain deadline from the *scheduled*
    measure boundary, not from the last ACK:

        drain_cutoff_ns = measure_end_ns + drain_seconds * 1e9

    A scheduled offer may finish its HTTP ACK a little after ``measure_end_ns``
    (for example 25 ms into the drain) and ``runOffers`` then records that
    later time as ``actual_end_ns``.  The drain length must therefore be
    measured from ``measure_end_ns``; anchoring it to ``actual_end_ns``
    manufactures a ``window_mismatch`` for a perfectly valid trial.

    The harness also clamps ``actual_end_ns`` up to ``measure_end_ns`` when the
    last offer finished early, so ``actual_end_ns`` is either the scheduled
    boundary or the final ACK, whichever is later.  It must never pass the
    drain cutoff: ``sendOne`` rejects an ACK at or after the cutoff.

    Older hand-built artifacts (including the checked-in fixture) instead
    encoded ``drain_cutoff_ns = actual_end_ns + drain_seconds * 1e9``.  When the
    cutoff does not sit exactly on the scheduled boundary, fall back to that
    legacy anchor so pre-harness evidence stays readable.  Real harness output
    always takes the scheduled-boundary branch, where a late ACK is legal.
    """
    workload = manifest["workload"]
    data = send_done["data"]
    drain_ns = int(workload["drain_seconds"]) * 1_000_000_000
    warmup_actual = data["warmup_end_ns"] - data["start_ns"]
    measure_actual = data["measure_end_ns"] - data["warmup_end_ns"]
    for field, actual in (
        ("warmup_seconds", warmup_actual),
        ("measure_seconds", measure_actual),
    ):
        wanted = int(workload[field]) * 1_000_000_000
        if abs(actual - wanted) > WINDOW_TOLERANCE_NS:
            _flag(
                flags,
                "window_mismatch",
                field=field,
                expected_ns=wanted,
                actual_ns=actual,
            )

    # Primary (harness) contract: the cutoff is anchored to measure_end_ns.
    # A late final ACK only moves actual_end_ns and must not change the drain.
    cutoff_from_measure = data["drain_cutoff_ns"] - data["measure_end_ns"]
    legacy_anchor = abs(cutoff_from_measure - drain_ns) > WINDOW_TOLERANCE_NS
    if legacy_anchor:
        drain_actual = data["drain_cutoff_ns"] - data["actual_end_ns"]
    else:
        drain_actual = cutoff_from_measure
    if abs(drain_actual - drain_ns) > WINDOW_TOLERANCE_NS:
        _flag(
            flags,
            "window_mismatch",
            field="drain_seconds",
            expected_ns=drain_ns,
            actual_ns=drain_actual,
            anchor="actual_end_ns" if legacy_anchor else "measure_end_ns",
        )
    if data["actual_end_ns"] < data["measure_end_ns"]:
        _flag(
            flags,
            "window_mismatch",
            field="actual_end_ns",
            expected_ns=f">= {data['measure_end_ns']}",
            actual_ns=data["actual_end_ns"],
        )
    if data["drain_cutoff_ns"] < data["actual_end_ns"]:
        _flag(
            flags,
            "drain_cutoff_mismatch",
            actual_end_ns=data["actual_end_ns"],
            measure_end_ns=data["measure_end_ns"],
            drain_cutoff_ns=data["drain_cutoff_ns"],
        )


def _validate_writes(writes: list[dict[str, Any]]) -> None:
    for index, write in enumerate(writes):
        source = f"write[{index}]"
        _need_int(write, "offer_index", source, minimum=1)
        phase = _need_str(write, "phase", source)
        if phase not in PHASES:
            raise AnalysisError(f"{source}: phase must be warmup or measure, got {phase!r}")
        _need_str(write, "client_key", source)
        _need_str(write, "room_id", source)
        _need_int(write, "scheduled_ns", source, minimum=1)
        send_start = _need_int(write, "send_start_ns", source, minimum=0)
        status = _need_int(write, "status", source, minimum=0)
        _need_int(write, "body_bytes", source, minimum=1)
        _need_int(write, "recipients", source, minimum=0)
        _need_str(write, "error", source, allow_empty=True)
        if "seed" in write and not _is_int(write["seed"]):
            raise AnalysisError(f"{source}: seed must be an integer")
        ack_ns = _need_optional_int(write, "ack_ns", source, minimum=1)
        seq = _need_optional_int(write, "seq", source, minimum=1)
        message_id = write.get("message_id")
        if message_id is not None and not isinstance(message_id, str):
            raise AnalysisError(f"{source}: message_id must be a string or null")
        body_sha = write.get("body_sha256", "")
        if not isinstance(body_sha, str):
            raise AnalysisError(f"{source}: body_sha256 must be a string")
        is_ok = 200 <= status < 300
        if is_ok:
            if seq is None:
                raise AnalysisError(f"{source}: successful write needs seq")
            if message_id is None:
                raise AnalysisError(f"{source}: successful write needs message_id")
            _check_uuid(message_id, source, "message_id")
            if ack_ns is None:
                raise AnalysisError(f"{source}: successful write needs ack_ns")
            if send_start <= 0:
                raise AnalysisError(f"{source}: successful write needs send_start_ns > 0")
            _check_sha256(body_sha, source, "body_sha256")
        else:
            # A non-2xx write may still have an uncertain commit; the canonical
            # audit decides. It must not claim an ACK identity, but a failed
            # record may carry seq/message_id when the harness captured them.
            pass


def _validate_recipients(recipients: list[dict[str, Any]]) -> None:
    for index, recipient in enumerate(recipients):
        source = f"recipient[{index}]"
        _need_str(recipient, "room_id", source)
        _need_int(recipient, "seq", source, minimum=1)
        _need_str(recipient, "recipient", source)
        status = _need_str(recipient, "status", source)
        if status not in RECIPIENT_STATUSES:
            raise AnalysisError(
                f"{source}: status must be ok, missing or error, got {status!r}"
            )
        _need_int(recipient, "fetch_count", source, minimum=0)
        _need_str(recipient, "error", source, allow_empty=True)
        trigger = _need_str(recipient, "trigger", source)
        if trigger not in TRIGGERS:
            raise AnalysisError(
                f"{source}: trigger must be hint or recovery, got {trigger!r}"
            )
        applied = _need_optional_int(recipient, "applied_ns", source, minimum=1)
        _need_optional_int(recipient, "hint_ns", source, minimum=1)
        message_id = recipient.get("message_id")
        body_sha = recipient.get("body_sha256")
        body_bytes = recipient.get("body_bytes")
        if status == "ok":
            if applied is None:
                raise AnalysisError(f"{source}: ok recipient needs applied_ns")
            if not isinstance(message_id, str):
                raise AnalysisError(f"{source}: ok recipient needs message_id")
            _check_uuid(message_id, source, "message_id")
            if not isinstance(body_sha, str):
                raise AnalysisError(f"{source}: ok recipient needs body_sha256")
            _check_sha256(body_sha, source, "body_sha256")
            if not _is_int(body_bytes) or body_bytes < 1:
                raise AnalysisError(f"{source}: ok recipient needs body_bytes >= 1")
        else:
            if message_id is not None and not isinstance(message_id, str):
                raise AnalysisError(f"{source}: message_id must be a string or null")
            if body_sha is not None and not isinstance(body_sha, str):
                raise AnalysisError(f"{source}: body_sha256 must be a string or null")
            if body_bytes is not None and not _is_int(body_bytes):
                raise AnalysisError(f"{source}: body_bytes must be an integer or null")


def _validate_fetches(fetches: list[dict[str, Any]]) -> None:
    for index, fetch in enumerate(fetches):
        source = f"fetch[{index}]"
        _need_str(fetch, "room_id", source)
        _need_int(fetch, "seq", source, minimum=1)
        _need_str(fetch, "recipient", source)
        _need_int(fetch, "attempt", source, minimum=1)
        after = _need_int(fetch, "after", source, minimum=0)
        start = _need_int(fetch, "start_ns", source, minimum=1)
        end = _need_int(fetch, "end_ns", source, minimum=1)
        if end < start:
            raise AnalysisError(f"{source}: end_ns must be >= start_ns")
        _need_int(fetch, "status", source, minimum=0)
        _need_int(fetch, "pages", source, minimum=0)
        messages = _need_int(fetch, "messages", source, minimum=0)
        max_seq = _need_int(fetch, "max_seq", source, minimum=0)
        _need_str(fetch, "error", source, allow_empty=True)
        trigger = _need_str(fetch, "trigger", source)
        if trigger not in TRIGGERS:
            raise AnalysisError(
                f"{source}: trigger must be hint or recovery, got {trigger!r}"
            )
        through = _need_optional_int(fetch, "applied_through", source, minimum=0)
        if through is not None:
            if through < after:
                raise AnalysisError(f"{source}: applied_through must be >= after")
            if through - after > messages:
                raise AnalysisError(
                    f"{source}: applied_through-after ({through - after}) exceeds messages ({messages})"
                )
            if messages == 0 and through != after:
                raise AnalysisError(
                    f"{source}: an empty fetch must have applied_through == after"
                )
            if max_seq < through:
                raise AnalysisError(f"{source}: max_seq must be >= applied_through")
        if max_seq < after:
            raise AnalysisError(f"{source}: max_seq must be >= after")


def _validate_canonical(records: list[dict[str, Any]]) -> None:
    for index, record in enumerate(records):
        source = f"canonical[{index}]"
        _need_str(record, "room_id", source)
        _need_int(record, "seq", source, minimum=1)
        message_id = _need_str(record, "message_id", source)
        _check_uuid(message_id, source, "message_id")
        body_sha = _need_str(record, "body_sha256", source)
        _check_sha256(body_sha, source, "body_sha256")
        _need_int(record, "body_bytes", source, minimum=1)
        if "client_key" in record and not isinstance(record["client_key"], str):
            raise AnalysisError(f"{source}: client_key must be a string")
        if "sender" in record and not isinstance(record["sender"], str):
            raise AnalysisError(f"{source}: sender must be a string")
        if "v" in record and record["v"] != RECORD_SCHEMA_VERSION:
            raise AnalysisError(f"{source}: v must be {RECORD_SCHEMA_VERSION}")
        if "type" in record and record["type"] != "canonical":
            raise AnalysisError(f"{source}: type must be canonical when present")
        if "run_id" in record and not isinstance(record["run_id"], str):
            raise AnalysisError(f"{source}: run_id must be a string")
        if "rep" in record and not _is_int(record["rep"]):
            raise AnalysisError(f"{source}: rep must be an integer")


def _validate_events(events: list[dict[str, Any]], kind: str) -> None:
    for index, event in enumerate(events):
        source = f"{kind}[{index}]"
        _need_int(event, "t_ns", source, minimum=0)
        _need_str(event, "event", source)
        detail = event.get("detail")
        if not isinstance(detail, dict):
            raise AnalysisError(f"{source}: detail must be an object")


def _validate_client_resources(records: list[dict[str, Any]]) -> None:
    for index, record in enumerate(records):
        source = f"client-resources[{index}]"
        if record.get("event") != "rusage":
            raise AnalysisError(f"{source}: event must be rusage")
        _need_int(record, "t_ns", source, minimum=0)
        detail = record.get("detail")
        if not isinstance(detail, dict):
            raise AnalysisError(f"{source}: detail must be an object")
        for field in ("utime_ns", "stime_ns", "maxrss_kb", "rss_kb", "open_fds"):
            _need_int(detail, field, source, minimum=0)
        if "v" in record and record["v"] != RECORD_SCHEMA_VERSION:
            raise AnalysisError(f"{source}: v must be {RECORD_SCHEMA_VERSION}")
        if "type" in record and record["type"] != "event":
            raise AnalysisError(f"{source}: type must be event when present")


# ---------------------------------------------------------------------------
# Audit


def _expected_room_index(seed: int, offer_index: int, room_count: int) -> int:
    # Nonnegative modulo, zero-based room order from the manifest.
    return ((seed % room_count) + offer_index - 1) % room_count


def _phase_for_schedule(manifest: dict[str, Any], send_done: dict[str, Any], scheduled_ns: int) -> str:
    data = send_done["data"]
    if scheduled_ns < data["warmup_end_ns"]:
        return "warmup"
    return "measure"


def _reader_failure_timeline(
    reader_events: list[dict[str, Any]],
    flags: dict[str, list[dict[str, Any]]],
    manifest: dict[str, Any],
) -> dict[str, int]:
    all_readers = {
        reader for room in manifest["rooms"] for reader in room["readers"]
    }
    failure_time: dict[str, int] = {}
    for event in reader_events:
        name = event["event"]
        detail = event.get("detail") or {}
        reader = detail.get("reader")
        t_ns = event["t_ns"]
        if isinstance(reader, str) and reader and reader not in all_readers:
            _flag(flags, "unknown_reader", reader=reader, source="reader-event", event=name)
        if name not in KNOWN_EVENTS and ("error" in name or "fail" in name):
            _flag(flags, "unclassified_failure_event", event=name, t_ns=t_ns)
        if name in ADMISSION_EVENTS:
            _flag(flags, "admission_errors", event=name, reader=reader, t_ns=t_ns)
        if name in SOCKET_EVENTS:
            _flag(flags, "socket_events", event=name, reader=reader, t_ns=t_ns)
        if name in INVALID_HINT_EVENTS:
            _flag(flags, "invalid_hints", event=name, reader=reader, t_ns=t_ns)
        if name in DRAIN_TIMEOUT_EVENTS:
            _flag(flags, "drain_timeouts", event=name, reader=reader, t_ns=t_ns)
        if name in TERMINAL_READER_FAILURE_EVENTS:
            if not isinstance(reader, str) or not reader:
                _flag(flags, "unattributed_reader_failure", event=name, t_ns=t_ns)
                continue
            _flag(flags, "reader_failures", event=name, reader=reader, t_ns=t_ns)
            failure_time[reader] = min(failure_time.get(reader, t_ns), t_ns)
        elif name in GENERATOR_FAILURE_EVENTS:
            _flag(flags, "runtime_errors", event=name, t_ns=t_ns, source="reader")
    return failure_time


def _audit(
    run_dir: Path,
    manifest: dict[str, Any],
    send_done: dict[str, Any],
    writes_file: dict[str, Any],
    recipients_file: dict[str, Any],
    fetches_file: dict[str, Any],
    canonical_file: dict[str, Any],
    generator_events_file: dict[str, Any],
    reader_events_file: dict[str, Any],
    client_resources_file: dict[str, Any],
    readers_ready: dict[str, Any] | None,
    readers_done: dict[str, Any] | None,
    criteria: dict[str, Any],
) -> dict[str, Any]:
    manifest_run_id = manifest["run_id"]
    manifest_rep = manifest["rep"]
    manifest_seed = manifest["seed"]
    room_readers = {room["room_id"]: list(room["readers"]) for room in manifest["rooms"]}
    room_order = [room["room_id"] for room in manifest["rooms"]]
    room_sender = {
        room["room_id"]: room.get("sender") for room in manifest["rooms"] if room.get("sender")
    }
    data = send_done["data"]
    start_ns = data["start_ns"]
    warmup_end_ns = data["warmup_end_ns"]
    measure_end_ns = data["measure_end_ns"]
    actual_end_ns = data["actual_end_ns"]
    drain_cutoff_ns = data["drain_cutoff_ns"]
    p99_min = int(criteria["min_measure_completions"])

    flags = _new_flags(
        [
            "run_id_mismatch",
            "rep_mismatch",
            "seed_mismatch",
            "window_mismatch",
            "counter_mismatch",
            "last_seq_mismatch",
            "last_seq_room_missing",
            "last_seq_room_extra",
            "drain_cutoff_mismatch",
            "schedule_span_mismatch",
            "offer_gap",
            "offer_duplicate",
            "offer_extra",
            "offer_order",
            "routing_mismatch",
            "phase_mismatch",
            "negative_lag",
            "ack_after_actual_end",
            "unexpected_payload_size",
            "duplicate_client_key",
            "duplicate_body",
            "duplicate_ack",
            "canonical_missing",
            "canonical_unacked",
            "canonical_extra",
            "canonical_mismatch",
            "canonical_duplicate",
            "canonical_sequence_gap",
            "canonical_message_id_duplicate",
            "canonical_sender_mismatch",
            "canonical_sender_missing",
            "canonical_client_key_mismatch",
            "missing",
            "duplicate",
            "extra",
            "identity_mismatch",
            "body_mismatch",
            "after_drain",
            "after_reader_failure",
            "errors",
            "applied_before_scheduled",
            "recipient_status_inconsistent",
            "unknown_recipient",
            "unknown_room",
            "fetch_errors",
            "fetch_missing",
            "fetch_mismatch",
            "fetch_window_mismatch",
            "fetch_invalid_range",
            "missing_fetch",
            "fetch_empty",
            "reader_failures",
            "readers_done_failures",
            "admission_errors",
            "socket_events",
            "invalid_hints",
            "drain_timeouts",
            "fetch_after_reader_failure",
            "readers_ready_after_start",
            "readers_after_drain",
            "readers_done_completed_mismatch",
            "unclassified_failure_event",
            "runtime_errors",
            "unattributed_reader_failure",
            "unknown_reader",
            "phase_unknown",
            "applied_outside_fetch",
        ]
    )

    _window_checks(manifest, send_done, flags)

    writes = writes_file["records"]
    recipients = recipients_file["records"]
    fetches = fetches_file["records"]
    canonical = canonical_file["records"]
    generator_events = generator_events_file["records"]
    reader_events = reader_events_file["records"]
    client_resources = client_resources_file["records"]

    _validate_writes(writes)
    _validate_recipients(recipients)
    _validate_fetches(fetches)
    _validate_canonical(canonical)
    _validate_events(generator_events, "generator-events")
    _validate_events(reader_events, "reader-events")
    _validate_client_resources(client_resources)

    # Event provenance and generator lifecycle reconciliation.
    for event in generator_events + reader_events:
        if event["run_id"] != manifest_run_id:
            _flag(flags, "run_id_mismatch", record="event", event=event["event"])
        if event["rep"] != manifest_rep:
            _flag(flags, "rep_mismatch", record="event", event=event["event"])
    for event in client_resources:
        if "run_id" in event and event["run_id"] != manifest_run_id:
            _flag(flags, "run_id_mismatch", record="client-resources")
        if "rep" in event and event["rep"] != manifest_rep:
            _flag(flags, "rep_mismatch", record="client-resources")

    for event in generator_events:
        name = event["event"]
        detail = event.get("detail") or {}
        if name == "run_start":
            for field in ("start_ns", "warmup_end_ns", "measure_end_ns"):
                if field in detail:
                    if not _is_int(detail[field]):
                        raise AnalysisError(
                            f"generator-events: run_start.{field} must be an integer"
                        )
                    if detail[field] != data[field]:
                        _flag(
                            flags,
                            "window_mismatch",
                            source="run_start",
                            field=field,
                            event_value=detail[field],
                            send_done=data[field],
                        )
        if name in ("measure_end", "send_done"):
            for field in ("offered", "sent", "failed", "skipped", "actual_end_ns"):
                if field in detail:
                    if not _is_int(detail[field]):
                        raise AnalysisError(
                            f"generator-events: {name}.{field} must be an integer"
                        )
                    if detail[field] != data[field]:
                        _flag(
                            flags,
                            "counter_mismatch",
                            source=name,
                            field=field,
                            event_value=detail[field],
                            send_done=data[field],
                        )
        if name in GENERATOR_FAILURE_EVENTS:
            _flag(
                flags,
                "runtime_errors",
                source="generator",
                event=name,
                t_ns=event["t_ns"],
            )
        elif name not in KNOWN_EVENTS and ("error" in name or "fail" in name):
            _flag(
                flags,
                "unclassified_failure_event",
                source="generator",
                event=name,
                t_ns=event["t_ns"],
            )

    # ---- Offer accounting -------------------------------------------------
    offer_indices = [write["offer_index"] for write in writes]
    expected_indices = set(range(1, len(writes) + 1))
    actual_indices = set(offer_indices)
    for missing_index in sorted(expected_indices - actual_indices):
        _flag(flags, "offer_gap", offer_index=missing_index)
    for extra_index in sorted(actual_indices - expected_indices):
        _flag(flags, "offer_extra", offer_index=extra_index)
    for index, count in sorted(Counter(offer_indices).items()):
        if count > 1:
            _flag(flags, "offer_duplicate", offer_index=index, count=count)

    ordered_writes = sorted(writes, key=lambda item: item["offer_index"])
    previous_scheduled: int | None = None
    for write in ordered_writes:
        if previous_scheduled is not None and write["scheduled_ns"] < previous_scheduled:
            _flag(
                flags,
                "offer_order",
                offer_index=write["offer_index"],
                scheduled_ns=write["scheduled_ns"],
                previous_scheduled_ns=previous_scheduled,
            )
        previous_scheduled = write["scheduled_ns"]
        scheduled = write["scheduled_ns"]
        if scheduled < start_ns or scheduled >= measure_end_ns:
            _flag(
                flags,
                "window_mismatch",
                field="scheduled_ns",
                offer_index=write["offer_index"],
                scheduled_ns=scheduled,
            )
        if write["room_id"] not in room_readers:
            _flag(
                flags,
                "unknown_room",
                room_id=write["room_id"],
                source="write",
                offer_index=write["offer_index"],
            )
        expected_room = room_order[
            _expected_room_index(manifest_seed, write["offer_index"], len(room_order))
        ]
        if write["room_id"] != expected_room:
            _flag(
                flags,
                "routing_mismatch",
                offer_index=write["offer_index"],
                expected_room_id=expected_room,
                actual_room_id=write["room_id"],
            )
        expected_phase = _phase_for_schedule(manifest, send_done, scheduled)
        if write["phase"] != expected_phase:
            _flag(
                flags,
                "phase_mismatch",
                offer_index=write["offer_index"],
                scheduled_ns=scheduled,
                expected=expected_phase,
                actual=write["phase"],
            )
        if write["send_start_ns"] > 0:
            if write["send_start_ns"] < scheduled:
                _flag(
                    flags,
                    "negative_lag",
                    offer_index=write["offer_index"],
                    scheduled_ns=scheduled,
                    send_start_ns=write["send_start_ns"],
                )
            if write["send_start_ns"] > actual_end_ns:
                _flag(
                    flags,
                    "ack_after_actual_end",
                    field="send_start_ns",
                    offer_index=write["offer_index"],
                )
        if write.get("ack_ns") is not None and write["ack_ns"] > actual_end_ns:
            _flag(
                flags,
                "ack_after_actual_end",
                field="ack_ns",
                offer_index=write["offer_index"],
                ack_ns=write["ack_ns"],
                actual_end_ns=actual_end_ns,
            )
        if write["body_bytes"] not in manifest["workload"]["payload_sizes"]:
            _flag(
                flags,
                "unexpected_payload_size",
                offer_index=write["offer_index"],
                body_bytes=write["body_bytes"],
            )
        expected_readers = room_readers.get(write["room_id"])
        if expected_readers is not None and write["recipients"] != len(expected_readers):
            _flag(
                flags,
                "counter_mismatch",
                field="recipients",
                offer_index=write["offer_index"],
                declared=write["recipients"],
                expected=len(expected_readers),
            )

    for client_key, count in sorted(Counter(write["client_key"] for write in writes).items()):
        if count > 1:
            _flag(flags, "duplicate_client_key", client_key=client_key, count=count)

    if writes and ordered_writes:
        if ordered_writes[0]["scheduled_ns"] < start_ns:
            _flag(
                flags,
                "schedule_span_mismatch",
                field="first_scheduled_ns",
                value=ordered_writes[0]["scheduled_ns"],
                start_ns=start_ns,
            )
        if ordered_writes[-1]["scheduled_ns"] >= measure_end_ns:
            _flag(
                flags,
                "schedule_span_mismatch",
                field="last_scheduled_ns",
                value=ordered_writes[-1]["scheduled_ns"],
                measure_end_ns=measure_end_ns,
            )

    # Independent offer-count sanity check against the frozen arrival model.
    # This is not a replay of the RNG; it catches a dropped/duplicated schedule
    # or a send.done counter that disagrees with the offered stream.
    duration_seconds = (measure_end_ns - start_ns) / 1_000_000_000
    arrival = manifest["workload"]["arrival"]
    configured_rate = float(manifest["workload"]["offered_rate_per_second"])
    if arrival == "fixed":
        interval_ns = max(1, int((1.0 / configured_rate) * 1_000_000_000))
        expected_offers = (measure_end_ns - start_ns - 1) // interval_ns + 1
        schedule = {
            "arrival": arrival,
            "configured_rate_per_second": configured_rate,
            "duration_seconds": duration_seconds,
            "interval_ns": interval_ns,
            "expected_offers": expected_offers,
            "observed_offers": len(writes),
            "exact": expected_offers == len(writes),
        }
        if expected_offers != len(writes):
            _flag(
                flags,
                "schedule_span_mismatch",
                field="offer_count",
                arrival=arrival,
                expected=expected_offers,
                observed=len(writes),
            )
    else:
        mean = configured_rate * duration_seconds
        sigma = math.sqrt(mean) if mean > 0 else 0.0
        z_score = (len(writes) - mean) / sigma if sigma > 0 else 0.0
        within_band = abs(z_score) <= 6.0
        schedule = {
            "arrival": arrival,
            "configured_rate_per_second": configured_rate,
            "duration_seconds": duration_seconds,
            "expected_offers_mean": mean,
            "expected_offers_sigma": sigma,
            "observed_offers": len(writes),
            "z_score": z_score,
            "within_6_sigma": within_band,
        }
        if not within_band:
            _flag(
                flags,
                "schedule_span_mismatch",
                field="offer_count",
                arrival=arrival,
                mean=mean,
                sigma=sigma,
                observed=len(writes),
                z_score=z_score,
            )

    acked: list[dict[str, Any]] = []
    failed_writes: list[dict[str, Any]] = []
    skipped_writes: list[dict[str, Any]] = []
    for write in writes:
        if write["run_id"] != manifest_run_id:
            _flag(flags, "run_id_mismatch", record="write", offer_index=write["offer_index"])
        if write["rep"] != manifest_rep:
            _flag(flags, "rep_mismatch", record="write", offer_index=write["offer_index"])
        if "seed" in write and write["seed"] != manifest_seed:
            _flag(flags, "seed_mismatch", record="write", offer_index=write["offer_index"])
        status = write["status"]
        if 200 <= status < 300:
            acked.append(write)
        elif write.get("error") == "in_flight_limit" and status == 0:
            skipped_writes.append(write)
        else:
            failed_writes.append(write)

    sent_count = len(acked)
    failed_count = len(failed_writes)
    skipped_count = len(skipped_writes)
    sent_measure = sum(1 for write in acked if write["phase"] == "measure")
    failed_measure = sum(1 for write in failed_writes if write["phase"] == "measure")
    skipped_measure = sum(1 for write in skipped_writes if write["phase"] == "measure")
    skipped_warmup = skipped_count - skipped_measure
    http_failed = sum(
        1
        for write in failed_writes
        if write["status"] != 0 and not (200 <= write["status"] < 300)
    )
    for field, derived in (
        ("offered", len(writes)),
        ("sent", sent_count),
        ("failed", failed_count),
        ("skipped", skipped_count),
    ):
        if data[field] != derived:
            _flag(
                flags,
                "counter_mismatch",
                field=field,
                send_done=data[field],
                records=derived,
            )
    if data["offered"] != data["sent"] + data["failed"] + data["skipped"]:
        _flag(
            flags,
            "counter_mismatch",
            field="offered_sum",
            offered=data["offered"],
            parts=data["sent"] + data["failed"] + data["skipped"],
        )

    # ---- Canonical audit --------------------------------------------------
    canonical_by_key: dict[tuple[str, int], dict[str, Any]] = {}
    canonical_present = canonical_file["present"]
    canonical_last_seq: dict[str, int] = {}
    for record in canonical:
        key = (record["room_id"], record["seq"])
        if key in canonical_by_key:
            _flag(flags, "canonical_duplicate", room_id=key[0], seq=key[1])
            continue
        canonical_by_key[key] = record
        canonical_last_seq[key[0]] = max(canonical_last_seq.get(key[0], 0), key[1])
        if key[0] not in room_readers:
            _flag(flags, "unknown_room", room_id=key[0], source="canonical")
        if "run_id" in record and record["run_id"] != manifest_run_id:
            _flag(flags, "run_id_mismatch", record="canonical", room_id=key[0], seq=key[1])
        if "rep" in record and record["rep"] != manifest_rep:
            _flag(flags, "rep_mismatch", record="canonical", room_id=key[0], seq=key[1])
        expected_sender = room_sender.get(key[0])
        if expected_sender is not None:
            if "sender" not in record:
                _flag(flags, "canonical_sender_missing", room_id=key[0], seq=key[1])
            elif record["sender"] != expected_sender:
                _flag(
                    flags,
                    "canonical_sender_mismatch",
                    room_id=key[0],
                    seq=key[1],
                    expected=expected_sender,
                    actual=record["sender"],
                )

    canonical_ids: dict[str, tuple[str, int]] = {}
    for key, record in canonical_by_key.items():
        message_id = record["message_id"]
        existing = canonical_ids.get(message_id)
        if existing is not None and existing != key:
            _flag(
                flags,
                "canonical_message_id_duplicate",
                message_id=message_id,
                first={"room_id": existing[0], "seq": existing[1]},
                second={"room_id": key[0], "seq": key[1]},
            )
        canonical_ids[message_id] = key

    if canonical_present:
        for room_id in room_order:
            sequences = sorted(
                record["seq"] for (record_room, _), record in canonical_by_key.items() if record_room == room_id
            )
            if not sequences:
                continue
            expected_sequence = 1
            for sequence in sequences:
                while expected_sequence < sequence:
                    _flag(
                        flags,
                        "canonical_sequence_gap",
                        room_id=room_id,
                        missing_seq=expected_sequence,
                    )
                    expected_sequence += 1
                expected_sequence = sequence + 1
        for room_id, value in data["last_seq_by_room"].items():
            if room_id not in room_readers:
                _flag(flags, "last_seq_room_extra", room_id=room_id)
                continue
            actual = canonical_last_seq.get(room_id, 0)
            if value != actual:
                _flag(
                    flags,
                    "last_seq_mismatch",
                    room_id=room_id,
                    send_done=value,
                    canonical=actual,
                )
        for room_id in room_order:
            if room_id not in data["last_seq_by_room"]:
                _flag(flags, "last_seq_room_missing", room_id=room_id)
    else:
        # Without a canonical snapshot, the ACK stream is the only lower bound.
        acked_last: dict[str, int] = {}
        for write in acked:
            acked_last[write["room_id"]] = max(acked_last.get(write["room_id"], 0), write["seq"])
        for room_id, value in data["last_seq_by_room"].items():
            if value < acked_last.get(room_id, 0):
                _flag(
                    flags,
                    "last_seq_mismatch",
                    room_id=room_id,
                    send_done=value,
                    acked=acked_last.get(room_id, 0),
                    note="canonical snapshot missing",
                )

    acked_by_key: dict[tuple[str, int], dict[str, Any]] = {}
    for write in acked:
        key = (write["room_id"], write["seq"])
        if key in acked_by_key:
            _flag(
                flags,
                "duplicate_ack",
                room_id=key[0],
                seq=key[1],
                offer_indices=[acked_by_key[key]["offer_index"], write["offer_index"]],
            )
            continue
        acked_by_key[key] = write

    message_ids: dict[str, tuple[str, int]] = {}
    for write in acked:
        message_id = write["message_id"]
        existing = message_ids.get(message_id)
        if existing is not None and existing != (write["room_id"], write["seq"]):
            _flag(
                flags,
                "duplicate_body",
                message_id=message_id,
                first={"room_id": existing[0], "seq": existing[1]},
                second={"room_id": write["room_id"], "seq": write["seq"]},
            )
        message_ids[message_id] = (write["room_id"], write["seq"])

    failed_by_client_key: dict[str, list[dict[str, Any]]] = {}
    for write in failed_writes:
        failed_by_client_key.setdefault(write["client_key"], []).append(write)

    messages: dict[tuple[str, int], dict[str, Any]] = {}
    for key, record in canonical_by_key.items():
        messages[key] = {
            "room_id": key[0],
            "seq": key[1],
            "message_id": record["message_id"],
            "body_sha256": record["body_sha256"],
            "body_bytes": record["body_bytes"],
            "client_key": record.get("client_key"),
            "sender": record.get("sender"),
            "canonical": record,
            "write": None,
            "source": "canonical",
            "phase": "unknown",
            "scheduled_ns": None,
            "send_start_ns": None,
            "ack_ns": None,
        }

    for key, write in acked_by_key.items():
        if key in messages:
            message = messages[key]
            message["write"] = write
            message["phase"] = write["phase"]
            message["scheduled_ns"] = write["scheduled_ns"]
            message["send_start_ns"] = write["send_start_ns"]
            message["ack_ns"] = write.get("ack_ns")
            message["message_id"] = message["canonical"]["message_id"]
            message["body_sha256"] = message["canonical"]["body_sha256"]
            message["body_bytes"] = message["canonical"]["body_bytes"]
            if message["canonical"]["message_id"] != write["message_id"]:
                _flag(
                    flags,
                    "canonical_mismatch",
                    field="message_id",
                    room_id=key[0],
                    seq=key[1],
                    write=write["message_id"],
                    canonical=message["canonical"]["message_id"],
                )
            if message["canonical"]["body_sha256"] != write["body_sha256"]:
                _flag(
                    flags,
                    "canonical_mismatch",
                    field="body_sha256",
                    room_id=key[0],
                    seq=key[1],
                )
            if message["canonical"]["body_bytes"] != write["body_bytes"]:
                _flag(
                    flags,
                    "canonical_mismatch",
                    field="body_bytes",
                    room_id=key[0],
                    seq=key[1],
                    write=write["body_bytes"],
                    canonical=message["canonical"]["body_bytes"],
                )
            canonical_client_key = message["canonical"].get("client_key")
            if canonical_client_key is not None and canonical_client_key != write["client_key"]:
                _flag(
                    flags,
                    "canonical_client_key_mismatch",
                    room_id=key[0],
                    seq=key[1],
                    write=write["client_key"],
                    canonical=canonical_client_key,
                )
        else:
            messages[key] = {
                "room_id": key[0],
                "seq": key[1],
                "message_id": write["message_id"],
                "body_sha256": write["body_sha256"],
                "body_bytes": write["body_bytes"],
                "client_key": write["client_key"],
                "sender": None,
                "canonical": None,
                "write": write,
                "source": "ack",
                "phase": write["phase"],
                "scheduled_ns": write["scheduled_ns"],
                "send_start_ns": write["send_start_ns"],
                "ack_ns": write.get("ack_ns"),
            }
            if canonical_present:
                _flag(flags, "canonical_missing", room_id=key[0], seq=key[1])

    for key, message in messages.items():
        if message["write"] is not None:
            continue
        record = message["canonical"]
        client_key = record.get("client_key")
        candidates = failed_by_client_key.get(client_key, []) if client_key else []
        if candidates:
            write = sorted(candidates, key=lambda item: item["scheduled_ns"])[0]
            message["write"] = write
            message["phase"] = write["phase"]
            message["scheduled_ns"] = write["scheduled_ns"]
            message["send_start_ns"] = write["send_start_ns"]
            message["ack_ns"] = write.get("ack_ns")
            message["source"] = "canonical_unacked"
            _flag(
                flags,
                "canonical_unacked",
                room_id=key[0],
                seq=key[1],
                client_key=client_key,
                write_error=write.get("error", ""),
                write_status=write.get("status"),
            )
        else:
            _flag(
                flags,
                "canonical_extra",
                room_id=key[0],
                seq=key[1],
                message_id=record["message_id"],
                client_key=client_key,
            )

    for key, message in messages.items():
        if message["phase"] == "unknown":
            _flag(
                flags,
                "phase_unknown",
                room_id=key[0],
                seq=key[1],
                reason="canonical message has no matching write",
            )

    # ---- Expected recipients from room membership -------------------------
    expected_by_key: dict[tuple[str, int, str], dict[str, Any]] = {}
    expected_measure_keys: set[tuple[str, int, str]] = set()
    expected_warmup_keys: set[tuple[str, int, str]] = set()
    room_expected_measure: Counter[str] = Counter()
    for key, message in messages.items():
        readers = room_readers.get(key[0])
        if readers is None:
            continue
        for reader in readers:
            expected_key = (key[0], key[1], reader)
            expected_by_key[expected_key] = message
            if message["phase"] == "measure":
                expected_measure_keys.add(expected_key)
                room_expected_measure[key[0]] += 1
            elif message["phase"] == "warmup":
                expected_warmup_keys.add(expected_key)

    # ---- Fetch validation and coverage ------------------------------------
    coverage: dict[tuple[str, int, str], list[tuple[int, int, int]]] = {}
    target_fetches: dict[tuple[str, str, int], list[dict[str, Any]]] = {}
    fetch_errors_count = 0
    fetch_invalid_count = 0
    fetch_empty_count = 0
    for index, fetch in enumerate(fetches):
        room_id = fetch["room_id"]
        recipient = fetch["recipient"]
        if room_id not in room_readers:
            _flag(flags, "unknown_room", room_id=room_id, source="fetch")
            continue
        if recipient not in room_readers[room_id]:
            _flag(
                flags,
                "unknown_recipient",
                room_id=room_id,
                recipient=recipient,
                source="fetch",
            )
        if fetch["run_id"] != manifest_run_id:
            _flag(flags, "run_id_mismatch", record="fetch", index=index)
        if fetch["rep"] != manifest_rep:
            _flag(flags, "rep_mismatch", record="fetch", index=index)
        if fetch["status"] != 200 or fetch.get("error") not in ("", "not_visible"):
            fetch_errors_count += 1
            _flag(
                flags,
                "fetch_errors",
                room_id=room_id,
                recipient=recipient,
                seq=fetch["seq"],
                attempt=fetch["attempt"],
                status=fetch["status"],
                error=fetch.get("error", ""),
            )
        through = fetch.get("applied_through")
        if through is not None:
            span = through - fetch["after"]
            if span > MAX_FETCH_RANGE:
                fetch_invalid_count += 1
                _flag(
                    flags,
                    "fetch_invalid_range",
                    room_id=room_id,
                    recipient=recipient,
                    seq=fetch["seq"],
                    after=fetch["after"],
                    applied_through=through,
                    reason="range too large",
                )
                continue
            if fetch["status"] == 200:
                for sequence in range(fetch["after"] + 1, through + 1):
                    coverage.setdefault((room_id, sequence, recipient), []).append(
                        (fetch["start_ns"], fetch["end_ns"], fetch["seq"])
                    )
        elif fetch["status"] == 200 and fetch["messages"] > 0:
            coverage.setdefault((room_id, fetch["seq"], recipient), []).append(
                (fetch["start_ns"], fetch["end_ns"], fetch["seq"])
            )
        if fetch["status"] == 200 and fetch["messages"] == 0 and fetch.get("error", "") == "":
            fetch_empty_count += 1
            _flag(
                flags,
                "fetch_empty",
                room_id=room_id,
                recipient=recipient,
                seq=fetch["seq"],
                attempt=fetch["attempt"],
            )
        target_fetches.setdefault((room_id, recipient, fetch["seq"]), []).append(fetch)

    for target_key, attempts in target_fetches.items():
        ordered_attempts = sorted(attempts, key=lambda item: item["start_ns"])
        saw_empty = False
        for attempt in ordered_attempts:
            if attempt["status"] == 200 and attempt["messages"] == 0:
                saw_empty = True
            elif saw_empty and attempt["status"] == 200 and attempt["messages"] > 0:
                _flag(
                    flags,
                    "missing_fetch",
                    room_id=target_key[0],
                    recipient=target_key[1],
                    target_seq=target_key[2],
                )
                break

    failure_time = _reader_failure_timeline(reader_events, flags, manifest)
    for fetch in fetches:
        failure_ns = failure_time.get(fetch["recipient"])
        if failure_ns is not None and fetch["start_ns"] > failure_ns:
            _flag(
                flags,
                "fetch_after_reader_failure",
                room_id=fetch["room_id"],
                recipient=fetch["recipient"],
                fetch_seq=fetch["seq"],
                start_ns=fetch["start_ns"],
                failure_ns=failure_ns,
            )

    # ---- Recipient join and verification ----------------------------------
    recipient_by_key: dict[tuple[str, int, str], dict[str, Any]] = {}
    for index, recipient in enumerate(recipients):
        key = (recipient["room_id"], recipient["seq"], recipient["recipient"])
        if recipient["run_id"] != manifest_run_id:
            _flag(flags, "run_id_mismatch", record="recipient", index=index)
        if recipient["rep"] != manifest_rep:
            _flag(flags, "rep_mismatch", record="recipient", index=index)
        if key in recipient_by_key:
            _flag(flags, "duplicate", room_id=key[0], seq=key[1], recipient=key[2])
            continue
        recipient_by_key[key] = recipient
        if recipient["room_id"] not in room_readers:
            _flag(flags, "unknown_room", room_id=recipient["room_id"], source="recipient")
        elif recipient["recipient"] not in room_readers[recipient["room_id"]]:
            _flag(
                flags,
                "unknown_recipient",
                room_id=recipient["room_id"],
                recipient=recipient["recipient"],
                source="recipient",
            )
        if recipient["status"] != "ok":
            _flag(
                flags,
                "errors",
                room_id=key[0],
                seq=key[1],
                recipient=key[2],
                status=recipient["status"],
                error=recipient.get("error", ""),
            )
        if recipient["status"] != "ok" and recipient.get("applied_ns") is not None:
            _flag(
                flags,
                "recipient_status_inconsistent",
                room_id=key[0],
                seq=key[1],
                recipient=key[2],
                status=recipient["status"],
            )
        if recipient["trigger"] == "hint" and recipient.get("hint_ns") is None:
            _flag(
                flags,
                "recipient_status_inconsistent",
                room_id=key[0],
                seq=key[1],
                recipient=key[2],
                reason="hint trigger without hint_ns",
            )
        if recipient["trigger"] == "recovery" and recipient.get("hint_ns") is not None:
            _flag(
                flags,
                "recipient_status_inconsistent",
                room_id=key[0],
                seq=key[1],
                recipient=key[2],
                reason="recovery trigger with hint_ns",
            )

    verified_rows: list[dict[str, Any]] = []
    recipient_rows: list[dict[str, Any]] = []
    missing_count = 0
    missing_measure = 0
    after_drain_count = 0
    after_reader_failure_count = 0
    applied_before_scheduled_count = 0
    identity_mismatch_count = 0
    body_mismatch_count = 0
    fetch_missing_count = 0
    fetch_mismatch_count = 0
    fetch_window_mismatch_count = 0

    for key in sorted(expected_by_key, key=lambda item: (item[0], item[1], item[2])):
        message = expected_by_key[key]
        recipient = recipient_by_key.get(key)
        if recipient is None:
            missing_count += 1
            if key in expected_measure_keys:
                missing_measure += 1
            _flag(flags, "missing", room_id=key[0], seq=key[1], recipient=key[2])
            continue
        if recipient["status"] != "ok":
            continue
        applied_ns = recipient["applied_ns"]
        assert applied_ns is not None
        identity_ok = recipient["message_id"] == message["message_id"]
        body_ok = (
            recipient["body_sha256"] == message["body_sha256"]
            and recipient["body_bytes"] == message["body_bytes"]
        )
        if not identity_ok:
            identity_mismatch_count += 1
            _flag(
                flags,
                "identity_mismatch",
                room_id=key[0],
                seq=key[1],
                recipient=key[2],
                expected=message["message_id"],
                actual=recipient["message_id"],
            )
        if not body_ok:
            body_mismatch_count += 1
            _flag(
                flags,
                "body_mismatch",
                room_id=key[0],
                seq=key[1],
                recipient=key[2],
                expected_sha256=message["body_sha256"],
                actual_sha256=recipient["body_sha256"],
                expected_bytes=message["body_bytes"],
                actual_bytes=recipient["body_bytes"],
            )
        scheduled_ns = message["scheduled_ns"]
        time_ok = True
        if scheduled_ns is None:
            time_ok = False
        elif applied_ns < scheduled_ns:
            applied_before_scheduled_count += 1
            time_ok = False
            _flag(
                flags,
                "applied_before_scheduled",
                room_id=key[0],
                seq=key[1],
                recipient=key[2],
                applied_ns=applied_ns,
                scheduled_ns=scheduled_ns,
            )
        if applied_ns > drain_cutoff_ns:
            after_drain_count += 1
            time_ok = False
            _flag(
                flags,
                "after_drain",
                room_id=key[0],
                seq=key[1],
                recipient=key[2],
                applied_ns=applied_ns,
                drain_cutoff_ns=drain_cutoff_ns,
            )
        failure_ns = failure_time.get(key[2])
        after_failure = failure_ns is not None and applied_ns > failure_ns
        if after_failure:
            after_reader_failure_count += 1
            _flag(
                flags,
                "after_reader_failure",
                room_id=key[0],
                seq=key[1],
                recipient=key[2],
                applied_ns=applied_ns,
                failure_ns=failure_ns,
            )

        covering_ranges = coverage.get(key, [])
        covering_count = len(covering_ranges)
        declared_fetch_count = recipient["fetch_count"]
        # The harness counts requests that targeted this sequence, and adds
        # one when the request that applied the body targeted a different
        # sequence. Counting only successful covering requests would flag
        # every retry as a mismatch.
        attempts_targeting = len(target_fetches.get((key[0], key[2], key[1]), []))
        cross_target = sum(
            1 for start, end, target in covering_ranges
            if target != key[1] and start <= applied_ns <= end
        )
        expected_fetch_count = attempts_targeting + cross_target
        if fetches_file["present"]:
            if covering_count == 0:
                fetch_missing_count += 1
                _flag(
                    flags,
                    "fetch_missing",
                    room_id=key[0],
                    seq=key[1],
                    recipient=key[2],
                )
            if expected_fetch_count != declared_fetch_count:
                fetch_mismatch_count += 1
                _flag(
                    flags,
                    "fetch_mismatch",
                    room_id=key[0],
                    seq=key[1],
                    recipient=key[2],
                    declared=declared_fetch_count,
                    expected=expected_fetch_count,
                    covering=covering_count,
                )
            if covering_ranges and not any(
                start <= applied_ns <= end for start, end, _target in covering_ranges
            ):
                fetch_window_mismatch_count += 1
                _flag(
                    flags,
                    "fetch_window_mismatch",
                    room_id=key[0],
                    seq=key[1],
                    recipient=key[2],
                    applied_ns=applied_ns,
                    ranges=covering_ranges[:5],
                )
        verified = (
            identity_ok
            and body_ok
            and time_ok
            and not after_failure
        )
        row = {
            "room_id": key[0],
            "seq": key[1],
            "recipient": key[2],
            "phase": message["phase"],
            "trigger": recipient["trigger"],
            "status": recipient["status"],
            "scheduled_ns": scheduled_ns,
            "send_start_ns": message["send_start_ns"],
            "ack_ns": message["ack_ns"],
            "applied_ns": applied_ns,
            "scheduled_to_body_ns": (
                applied_ns - scheduled_ns if scheduled_ns is not None else None
            ),
            "actual_to_body_ns": (
                applied_ns - message["send_start_ns"]
                if message["send_start_ns"] is not None
                else None
            ),
            "message_id": recipient["message_id"],
            "body_sha256": recipient["body_sha256"],
            "body_bytes": recipient["body_bytes"],
            "identity_ok": identity_ok,
            "body_ok": body_ok,
            "fetch_count": declared_fetch_count,
            "covering_fetches": covering_count,
            "after_drain": applied_ns > drain_cutoff_ns,
            "after_reader_failure": after_failure,
            "verified": verified,
            "error": recipient.get("error", ""),
        }
        recipient_rows.append(row)
        if verified:
            verified_rows.append(row)

    expected_keys = set(expected_by_key)
    observed_keys = set(recipient_by_key)
    for key in sorted(observed_keys - expected_keys, key=lambda item: (item[0], item[1], item[2])):
        recipient = recipient_by_key[key]
        _flag(
            flags,
            "extra",
            room_id=key[0],
            seq=key[1],
            recipient=key[2],
            status=recipient["status"],
        )

    # ---- Latency cohorts and rates ----------------------------------------
    verified_measure = [row for row in verified_rows if row["phase"] == "measure"]
    verified_warmup = [row for row in verified_rows if row["phase"] == "warmup"]
    verified_measure_through_drain = [
        row for row in verified_measure if row["applied_ns"] <= drain_cutoff_ns
    ]
    verified_measure_in_window = [
        row for row in verified_measure_through_drain if row["applied_ns"] < measure_end_ns
    ]
    verified_all_through_drain = [
        row for row in verified_rows if row["applied_ns"] <= drain_cutoff_ns
    ]
    verified_all_in_window = [
        row
        for row in verified_all_through_drain
        if warmup_end_ns <= row["applied_ns"] < measure_end_ns
    ]
    measure_values = [row["scheduled_to_body_ns"] for row in verified_measure_through_drain]
    measure_window_values = [row["scheduled_to_body_ns"] for row in verified_measure_in_window]
    warmup_values = [row["scheduled_to_body_ns"] for row in verified_warmup]
    all_values = [row["scheduled_to_body_ns"] for row in verified_all_through_drain]
    actual_measure_values = [
        row["actual_to_body_ns"]
        for row in verified_measure_through_drain
        if row["actual_to_body_ns"] is not None
    ]

    latency = {
        "measure_through_drain": percentile_block(
            measure_values, p99_min, cohort=len(expected_measure_keys)
        ),
        "measure_in_window": percentile_block(
            measure_window_values, p99_min, cohort=len(expected_measure_keys)
        ),
        "warmup_through_drain": percentile_block(
            warmup_values, p99_min, cohort=len(expected_warmup_keys)
        ),
        "all_through_drain": percentile_block(
            all_values, p99_min, cohort=len(expected_keys)
        ),
        "actual_to_body_measure_through_drain": percentile_block(
            actual_measure_values, p99_min, cohort=len(expected_measure_keys)
        ),
    }

    by_phase: dict[str, Any] = {}
    for phase in (*PHASES, "unknown"):
        phase_rows = [
            row for row in verified_rows if row["phase"] == phase
        ]
        cohort = sum(
            1 for message in expected_by_key.values() if message["phase"] == phase
        )
        by_phase[phase] = percentile_block(
            [row["scheduled_to_body_ns"] for row in phase_rows],
            p99_min,
            cohort=cohort,
        )

    by_trigger: dict[str, Any] = {}
    for trigger in TRIGGERS:
        trigger_rows = [
            row for row in verified_measure_through_drain if row["trigger"] == trigger
        ]
        by_trigger[trigger] = percentile_block(
            [row["scheduled_to_body_ns"] for row in trigger_rows], p99_min
        )

    by_room: dict[str, Any] = {}
    for room_id in room_order:
        room_rows = [
            row for row in verified_measure_through_drain if row["room_id"] == room_id
        ]
        by_room[room_id] = percentile_block(
            [row["scheduled_to_body_ns"] for row in room_rows],
            p99_min,
            cohort=room_expected_measure.get(room_id, 0),
        )

    by_payload: dict[str, Any] = {}
    payload_groups: dict[int, list[float]] = {}
    for row in verified_measure_through_drain:
        payload_groups.setdefault(row["body_bytes"], []).append(row["scheduled_to_body_ns"])
    for payload, values in sorted(payload_groups.items()):
        by_payload[str(payload)] = percentile_block(values, p99_min)

    # Per-message all-reader metrics are exploratory. Each value is the slowest
    # verified reader for one message; messages are never pooled across trials.
    message_values: dict[tuple[str, int], list[float]] = {}
    verified_by_message: dict[tuple[str, int], list[dict[str, Any]]] = {}
    for row in verified_measure_through_drain:
        message_key = (row["room_id"], row["seq"])
        verified_by_message.setdefault(message_key, []).append(row)
    measure_message_keys = [
        key for key, message in messages.items() if message["phase"] == "measure"
    ]
    per_message_values: list[float] = []
    per_message_incomplete = 0
    for message_key in measure_message_keys:
        expected_readers = room_readers.get(message_key[0], [])
        rows = verified_by_message.get(message_key, [])
        if len(rows) != len(expected_readers):
            per_message_incomplete += 1
            continue
        values = [row["scheduled_to_body_ns"] for row in rows]
        per_message_values.append(max(values))
    per_message_block = percentile_block(
        per_message_values, p99_min, cohort=len(measure_message_keys)
    )
    per_message = {
        "count": len(per_message_values),
        "measure_messages": len(measure_message_keys),
        "incomplete": per_message_incomplete,
        "coverage": rate(len(per_message_values), len(measure_message_keys)),
        "scheduled_to_all_ns": per_message_block,
        "p99_exploratory": True,
        "note": (
            "Maximum verified reader latency per message. This is a secondary, "
            "exploratory metric; the headline is per-recipient."
        ),
    }

    # ---- Generator diagnostics --------------------------------------------
    lag_values: list[float] = []
    measure_lag_values: list[float] = []
    for write in writes:
        if write["send_start_ns"] <= 0:
            continue
        lag = write["send_start_ns"] - write["scheduled_ns"]
        lag_values.append(float(lag))
        if write["phase"] == "measure":
            measure_lag_values.append(float(lag))
    lag_block = percentile_block(lag_values, 0)
    measure_lag_block = percentile_block(measure_lag_values, 0)

    # ---- Counters and rates ------------------------------------------------
    distinct_bodies = {write["message_id"] for write in acked}
    distinct_bodies_measure = {
        write["message_id"] for write in acked if write["phase"] == "measure"
    }
    canonical_bodies = {record["message_id"] for record in canonical}
    offers_measure = sum(1 for write in writes if write["phase"] == "measure")
    offers_warmup = sum(1 for write in writes if write["phase"] == "warmup")
    ok_recipient_rows = sum(1 for row in recipient_rows if row["status"] == "ok")
    counts = {
        "offers": len(writes),
        "offers_measure": offers_measure,
        "offers_warmup": offers_warmup,
        "sent": sent_count,
        "sent_measure": sent_measure,
        "failed": failed_count,
        "failed_measure": failed_measure,
        "http_failed": http_failed,
        "skipped": skipped_count,
        "skipped_measure": skipped_measure,
        "skipped_warmup": skipped_warmup,
        "distinct_bodies": len(distinct_bodies),
        "distinct_bodies_measure": len(distinct_bodies_measure),
        "canonical_messages": len(canonical),
        "canonical_distinct_bodies": len(canonical_bodies),
        "expected_recipients": len(expected_keys),
        "expected_measure": len(expected_measure_keys),
        "expected_warmup": len(expected_warmup_keys),
        "recipient_rows": len(recipient_rows),
        "ok_recipients": ok_recipient_rows,
        "verified_recipients": len(verified_rows),
        "verified_measure": len(verified_measure_through_drain),
        "verified_warmup": len(verified_warmup),
        "measure_in_window": len(verified_measure_in_window),
        "measure_through_drain": len(verified_measure_through_drain),
        "all_in_window": len(verified_all_in_window),
        "all_through_drain": len(verified_all_through_drain),
        "after_drain": after_drain_count,
        "missing": missing_count,
        "missing_measure": missing_measure,
        "errors": len(flags["errors"]),
        "duplicate": len(flags["duplicate"]),
        "extra": len(flags["extra"]),
        "identity_mismatch": identity_mismatch_count,
        "body_mismatch": body_mismatch_count,
        "after_reader_failure": after_reader_failure_count,
        "applied_before_scheduled": applied_before_scheduled_count,
        "fetch_attempts": len(fetches),
        "fetch_errors": fetch_errors_count,
        "fetch_missing": fetch_missing_count,
        "fetch_mismatch": fetch_mismatch_count,
        "fetch_window_mismatch": fetch_window_mismatch_count,
        "fetch_invalid_range": fetch_invalid_count,
        "fetch_empty": fetch_empty_count,
        "missing_fetch": len(flags["missing_fetch"]),
        "reader_failures": len(flags["reader_failures"]),
        "readers_done_failures": len(flags["readers_done_failures"]),
        "admission_errors": len(flags["admission_errors"]),
        "socket_events": len(flags["socket_events"]),
        "invalid_hints": len(flags["invalid_hints"]),
        "drain_timeouts": len(flags["drain_timeouts"]),
        "fetch_after_reader_failure": len(flags["fetch_after_reader_failure"]),
        "canonical_missing": len(flags["canonical_missing"]),
        "canonical_unacked": len(flags["canonical_unacked"]),
        "canonical_extra": len(flags["canonical_extra"]),
        "canonical_mismatch": len(flags["canonical_mismatch"]),
        "canonical_duplicate": len(flags["canonical_duplicate"]),
        "canonical_sequence_gap": len(flags["canonical_sequence_gap"]),
        "canonical_message_id_duplicate": len(flags["canonical_message_id_duplicate"]),
        "offer_gap": len(flags["offer_gap"]),
        "offer_duplicate": len(flags["offer_duplicate"]),
        "offer_extra": len(flags["offer_extra"]),
        "routing_mismatch": len(flags["routing_mismatch"]),
        "phase_mismatch": len(flags["phase_mismatch"]),
        "phase_unknown": len(flags["phase_unknown"]),
        "negative_lag": len(flags["negative_lag"]),
        "ack_after_actual_end": len(flags["ack_after_actual_end"]),
        "unexpected_payload_size": len(flags["unexpected_payload_size"]),
        "duplicate_client_key": len(flags["duplicate_client_key"]),
        "duplicate_body": len(flags["duplicate_body"]),
        "duplicate_ack": len(flags["duplicate_ack"]),
        "client_resources_records": len(client_resources),
    }
    # Expose every flag count under the same name. Explicit entries above stay
    # authoritative where a derived count is not simply len(flags[name]).
    for flag_name, entries in flags.items():
        counts.setdefault(flag_name, len(entries))
    counts["measure_unverified"] = len(expected_measure_keys) - len(verified_measure_through_drain)

    rates = {
        "offers": {
            "sent_per_offered": rate(sent_count, len(writes)),
            "failed_per_offered": rate(failed_count, len(writes)),
            "skipped_per_offered": rate(skipped_count, len(writes)),
            "distinct_bodies_per_offered": rate(len(distinct_bodies), len(writes)),
            "distinct_bodies_per_sent": rate(len(distinct_bodies), sent_count),
            "measure_sent_per_measure_offered": rate(sent_measure, offers_measure),
            "measure_distinct_bodies_per_measure_offered": rate(
                len(distinct_bodies_measure), offers_measure
            ),
            "measure_distinct_bodies_per_measure_sent": rate(
                len(distinct_bodies_measure), sent_measure
            ),
            "canonical_distinct_bodies_per_offered": rate(
                len(canonical_bodies), len(writes)
            ),
            "canonical_distinct_bodies_per_sent": rate(len(canonical_bodies), sent_count),
            "observed_measure_offers_per_second": rate(
                offers_measure, manifest["workload"]["measure_seconds"]
            ),
            "observed_measure_sent_per_second": rate(
                sent_measure, manifest["workload"]["measure_seconds"]
            ),
            "observed_measure_distinct_bodies_per_second": rate(
                len(distinct_bodies_measure), manifest["workload"]["measure_seconds"]
            ),
            "configured_offers_per_second": manifest["workload"][
                "offered_rate_per_second"
            ],
        },
        "delivery": {
            "measure_in_window_per_cohort": rate(
                len(verified_measure_in_window), len(expected_measure_keys)
            ),
            "measure_through_drain_per_cohort": rate(
                len(verified_measure_through_drain), len(expected_measure_keys)
            ),
            "measure_missing_per_cohort": rate(missing_measure, len(expected_measure_keys)),
            "measure_unverified_per_cohort": rate(
                counts["measure_unverified"], len(expected_measure_keys)
            ),
            "all_apply_in_window_per_expected": rate(
                len(verified_all_in_window), len(expected_keys)
            ),
            "per_message_all_readers_per_measure_messages": rate(
                len(per_message_values), len(measure_message_keys)
            ),
        },
        "denominators": {
            "offers": len(writes),
            "offers_measure": offers_measure,
            "sent": sent_count,
            "sent_measure": sent_measure,
            "distinct_bodies": len(distinct_bodies),
            "distinct_bodies_measure": len(distinct_bodies_measure),
            "expected_recipients": len(expected_keys),
            "expected_measure": len(expected_measure_keys),
            "measure_verified_in_window": len(verified_measure_in_window),
            "measure_verified_through_drain": len(verified_measure_through_drain),
            "all_expected": len(expected_keys),
            "all_verified_in_window": len(verified_all_in_window),
            "measure_messages": len(measure_message_keys),
        },
    }

    # ---- Admission and resource evidence ----------------------------------
    if readers_ready is not None:
        for field in ("count", "expected", "t_ns"):
            _need_int(readers_ready, field, "run/readers.ready", minimum=0)
        total_memberships = sum(len(room["readers"]) for room in manifest["rooms"])
        if readers_ready["count"] < readers_ready["expected"]:
            _flag(
                flags,
                "admission_errors",
                source="readers.ready",
                count=readers_ready["count"],
                expected=readers_ready["expected"],
            )
        if readers_ready["expected"] != total_memberships:
            _flag(
                flags,
                "admission_errors",
                source="readers.ready",
                reason="expected memberships differ",
                expected=readers_ready["expected"],
                manifest=total_memberships,
            )
        if readers_ready["t_ns"] > start_ns:
            _flag(
                flags,
                "readers_ready_after_start",
                ready_ns=readers_ready["t_ns"],
                start_ns=start_ns,
            )
    if readers_done is not None:
        for field in ("completed", "failures", "t_ns"):
            _need_int(readers_done, field, "run/readers.done", minimum=0)
        if readers_done["failures"] > 0:
            _flag(
                flags,
                "readers_done_failures",
                failures=readers_done["failures"],
            )
        if readers_done["t_ns"] > drain_cutoff_ns:
            _flag(
                flags,
                "readers_after_drain",
                done_ns=readers_done["t_ns"],
                drain_cutoff_ns=drain_cutoff_ns,
            )
        if readers_done["completed"] != ok_recipient_rows:
            _flag(
                flags,
                "readers_done_completed_mismatch",
                completed=readers_done["completed"],
                recipient_rows=ok_recipient_rows,
            )

    # Admission records were validated after the base counters; refresh the
    # counters that can gain entries here.
    for count_name, flag_name in (
        ("admission_errors", "admission_errors"),
        ("readers_done_failures", "readers_done_failures"),
        ("readers_ready_after_start", "readers_ready_after_start"),
        ("readers_after_drain", "readers_after_drain"),
        ("readers_done_completed_mismatch", "readers_done_completed_mismatch"),
    ):
        counts[count_name] = len(flags[flag_name])

    client_resource_max = {
        "utime_ns": max((record["detail"]["utime_ns"] for record in client_resources), default=None),
        "stime_ns": max((record["detail"]["stime_ns"] for record in client_resources), default=None),
        "maxrss_kb": max((record["detail"]["maxrss_kb"] for record in client_resources), default=None),
        "rss_kb": max((record["detail"]["rss_kb"] for record in client_resources), default=None),
        "open_fds": max((record["detail"]["open_fds"] for record in client_resources), default=None),
    }
    client_resources_summary = {
        "present": client_resources_file["present"],
        "records": len(client_resources),
        "max": client_resource_max,
    }

    # ---- Qualification checks ---------------------------------------------
    structural = _check_flags(
        flags,
        ["run_id_mismatch", "rep_mismatch", "seed_mismatch"],
        criteria,
    )
    send_done_check = _check_flags(
        flags,
        [
            "window_mismatch",
            "counter_mismatch",
            "last_seq_mismatch",
            "last_seq_room_missing",
            "last_seq_room_extra",
            "drain_cutoff_mismatch",
            "schedule_span_mismatch",
        ],
        criteria,
    )
    offer_check = _check_flags(
        flags,
        [
            "offer_gap",
            "offer_duplicate",
            "offer_extra",
            "offer_order",
            "routing_mismatch",
            "phase_mismatch",
            "negative_lag",
            "ack_after_actual_end",
            "unexpected_payload_size",
            "duplicate_client_key",
            "duplicate_body",
            "duplicate_ack",
        ],
        criteria,
        extra_counts={
            "measure_skipped": (skipped_measure, "max_measure_skipped"),
            "warmup_skipped": (skipped_warmup, "max_warmup_skipped"),
            "http_failed": (http_failed, "max_http_failed"),
        },
    )
    canonical_incomplete: list[dict[str, Any]] = []
    if not canonical_present:
        canonical_incomplete.append(
            {"code": "canonical_file_missing", "note": "raw/canonical.jsonl is required"}
        )
    if len(flags["phase_unknown"]) > 0:
        canonical_incomplete.append(
            {
                "code": "phase_unknown",
                "count": len(flags["phase_unknown"]),
                "note": "canonical messages without a matching write cannot be assigned to a cohort",
            }
        )
    canonical_check = _check_flags(
        flags,
        [
            "canonical_missing",
            "canonical_unacked",
            "canonical_extra",
            "canonical_mismatch",
            "canonical_duplicate",
            "canonical_sequence_gap",
            "canonical_message_id_duplicate",
            "canonical_sender_mismatch",
            "canonical_sender_missing",
            "canonical_client_key_mismatch",
        ],
        criteria,
        incomplete=canonical_incomplete,
    )
    delivery_incomplete: list[dict[str, Any]] = []
    if not recipients_file["present"]:
        delivery_incomplete.append(
            {"code": "recipients_file_missing", "note": "raw/recipients.jsonl is required"}
        )
    if not expected_keys:
        delivery_incomplete.append(
            {"code": "no_expected_recipients", "note": "no canonical or acknowledged messages"}
        )
    delivery_check = _check_flags(
        flags,
        [
            "missing",
            "duplicate",
            "extra",
            "identity_mismatch",
            "body_mismatch",
            "after_drain",
            "after_reader_failure",
            "errors",
            "applied_before_scheduled",
            "recipient_status_inconsistent",
            "unknown_recipient",
            "unknown_room",
        ],
        criteria,
        incomplete=delivery_incomplete,
    )
    fetch_incomplete: list[dict[str, Any]] = []
    if not fetches_file["present"]:
        fetch_incomplete.append(
            {"code": "fetches_file_missing", "note": "raw/fetches.jsonl is required"}
        )
    fetch_check = _check_flags(
        flags,
        [
            "fetch_errors",
            "fetch_missing",
            "fetch_mismatch",
            "fetch_window_mismatch",
            "fetch_invalid_range",
            "unknown_room",
            "unknown_recipient",
        ],
        criteria,
        incomplete=fetch_incomplete,
    )
    reader_incomplete: list[dict[str, Any]] = []
    required_for_acceptance = manifest["run_kind"] == "accepted_candidate"
    if required_for_acceptance:
        if not reader_events_file["present"]:
            reader_incomplete.append(
                {"code": "reader_events_missing", "note": "accepted_candidate requires reader-events"}
            )
        if readers_ready is None:
            reader_incomplete.append(
                {"code": "readers_ready_missing", "note": "accepted_candidate requires run/readers.ready"}
            )
        if readers_done is None:
            reader_incomplete.append(
                {"code": "readers_done_missing", "note": "accepted_candidate requires run/readers.done"}
            )
    if len(flags["unattributed_reader_failure"]) > 0:
        reader_incomplete.append(
            {
                "code": "unattributed_reader_failure",
                "count": len(flags["unattributed_reader_failure"]),
                "note": "fail-closed cannot be attributed without detail.reader",
            }
        )
    reader_check = _check_flags(
        flags,
        [
            "reader_failures",
            "readers_done_failures",
            "admission_errors",
            "socket_events",
            "invalid_hints",
            "drain_timeouts",
            "fetch_after_reader_failure",
            "readers_ready_after_start",
            "readers_after_drain",
            "readers_done_completed_mismatch",
            "unclassified_failure_event",
            "runtime_errors",
            "unknown_reader",
        ],
        criteria,
        incomplete=reader_incomplete,
    )
    required_evidence = ["canonical", "recipients", "fetches"]
    if required_for_acceptance:
        required_evidence += [
            "generator-events",
            "reader-events",
            "readers.ready",
            "readers.done",
            "client-resources",
        ]
    evidence_items: list[dict[str, Any]] = []
    evidence_files = {
        "canonical": canonical_file,
        "recipients": recipients_file,
        "fetches": fetches_file,
        "generator-events": generator_events_file,
        "reader-events": reader_events_file,
        "client-resources": client_resources_file,
    }
    for name in required_evidence:
        if name in evidence_files and not evidence_files[name]["present"]:
            evidence_items.append({"code": f"{name}_missing"})
        elif name == "readers.ready" and readers_ready is None:
            evidence_items.append({"code": "readers.ready_missing"})
        elif name == "readers.done" and readers_done is None:
            evidence_items.append({"code": "readers.done_missing"})
    if required_for_acceptance and client_resources_file["present"] and not client_resources:
        evidence_items.append({"code": "client_resources_empty"})
    if required_for_acceptance and generator_events_file["present"] and not generator_events:
        evidence_items.append({"code": "generator_events_empty"})
    if required_for_acceptance and reader_events_file["present"] and not reader_events:
        evidence_items.append({"code": "reader_events_empty"})
    evidence_check = {
        "status": "incomplete" if evidence_items else "pass",
        "criteria": {},
        "violations": 0,
        "items": evidence_items[:MAX_CHECK_ITEMS],
    }

    measure_count = len(verified_measure_through_drain)
    power_items: list[dict[str, Any]] = []
    if criteria["require_power"]:
        if len(expected_measure_keys) == 0:
            power_items.append({"code": "no_measure_cohort"})
        elif measure_count < p99_min:
            power_items.append(
                {
                    "code": "underpowered",
                    "count": measure_count,
                    "minimum": p99_min,
                }
            )
    power_check = {
        "status": "incomplete" if power_items else "pass",
        "criteria": {
            "min_measure_completions": p99_min,
            "require_power": criteria["require_power"],
        },
        "violations": 0,
        "items": power_items,
    }

    max_lag = criteria["max_generator_lag_p99_ns"]
    generator_items: list[dict[str, Any]] = []
    generator_failed = False
    if max_lag is not None:
        if lag_block["p99"] is None:
            generator_items.append({"code": "generator_lag_missing"})
        elif lag_block["p99"] > max_lag:
            generator_failed = True
            generator_items.append(
                {
                    "code": "generator_lag_p99_exceeded",
                    "p99_ns": lag_block["p99"],
                    "limit_ns": max_lag,
                }
            )
    generator_check = {
        "status": "fail" if generator_failed else ("incomplete" if generator_items else "pass"),
        "criteria": {"max_generator_lag_p99_ns": max_lag},
        "violations": 1 if generator_failed else 0,
        "items": generator_items,
    }

    client_resource_items: list[dict[str, Any]] = []
    if required_for_acceptance and (not client_resources_file["present"] or not client_resources):
        client_resource_items.append({"code": "client_resources_missing"})
    client_resource_check = {
        "status": "incomplete" if client_resource_items else "pass",
        "criteria": {"required_for_accepted_candidate": True},
        "violations": 0,
        "items": client_resource_items,
    }

    checks = {
        "structural": structural,
        "send_done": send_done_check,
        "offers": offer_check,
        "canonical": canonical_check,
        "delivery": delivery_check,
        "fetch": fetch_check,
        "reader_safety": reader_check,
        "evidence": evidence_check,
        "power": power_check,
        "generator": generator_check,
        "client_resources": client_resource_check,
    }
    status, reasons = _qualification_status(checks, manifest["run_kind"])
    claim_scope = {
        "functional": "functional_equivalence_only",
        "pilot": "pilot_only_not_a_baseline",
        "accepted_candidate": (
            "baseline_candidate_pending_owner_approval"
            if status == "candidate"
            else "not_eligible"
        ),
    }[manifest["run_kind"]]
    if status == "candidate":
        reasons = ["owner approval required; analysis never grants acceptance"]

    headroom = {
        "generator_lag_ns": lag_block,
        "measure_generator_lag_ns": measure_lag_block,
        "max_generator_lag_p99_ns": max_lag,
        "skipped": skipped_count,
        "skipped_measure": skipped_measure,
        "skipped_warmup": skipped_warmup,
        "http_failed": http_failed,
        "reader_failures": len(flags["reader_failures"]),
        "socket_events": len(flags["socket_events"]),
        "client_resources": client_resources_summary,
    }

    evidence = {
        "manifest": {
            "path": "manifest.json",
            "present": True,
            "sha256": None,  # filled by analyze()
            "records": None,
        },
        "send_done": {
            "path": "run/send.done",
            "present": True,
            "sha256": send_done["sha256"],
            "records": None,
        },
        "writes": _evidence_file(writes_file, run_dir),
        "recipients": _evidence_file(recipients_file, run_dir),
        "fetches": _evidence_file(fetches_file, run_dir),
        "canonical": _evidence_file(canonical_file, run_dir),
        "generator-events": _evidence_file(generator_events_file, run_dir),
        "reader-events": _evidence_file(reader_events_file, run_dir),
        "client-resources": _evidence_file(client_resources_file, run_dir),
        "readers.ready": {
            "path": "run/readers.ready",
            "present": readers_ready is not None,
            "sha256": _sha256_file(run_dir / "run" / "readers.ready")
            if readers_ready is not None
            else None,
            "records": None,
        },
        "readers.done": {
            "path": "run/readers.done",
            "present": readers_done is not None,
            "sha256": _sha256_file(run_dir / "run" / "readers.done")
            if readers_done is not None
            else None,
            "records": None,
        },
    }

    summary = {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "analysis_version": ANALYSIS_VERSION,
        "run_id": manifest_run_id,
        "rep": manifest_rep,
        "seed": manifest_seed,
        "cell": manifest["cell"],
        "run_kind": manifest["run_kind"],
        "git_sha": manifest["git_sha"],
        "claim_scope": claim_scope,
        "criteria": criteria,
        "criteria_sha256": hashlib.sha256(_stable_json(criteria).encode("utf-8")).hexdigest(),
        "windows": {
            "start_ns": start_ns,
            "warmup_end_ns": warmup_end_ns,
            "measure_end_ns": measure_end_ns,
            "actual_end_ns": actual_end_ns,
            "drain_cutoff_ns": drain_cutoff_ns,
            "warmup_seconds": manifest["workload"]["warmup_seconds"],
            "measure_seconds": manifest["workload"]["measure_seconds"],
            "drain_seconds": manifest["workload"]["drain_seconds"],
        },
        "schedule": schedule,
        "counts": counts,
        "rates": rates,
        "latency": latency,
        "per_message": per_message,
        "by_phase": by_phase,
        "by_trigger": by_trigger,
        "by_room": by_room,
        "by_payload": by_payload,
        "headroom": headroom,
        "client_resources": client_resources_summary,
        "events": {
            "generator": dict(sorted(Counter(event["event"] for event in generator_events).items())),
            "reader": dict(sorted(Counter(event["event"] for event in reader_events).items())),
        },
        "evidence": evidence,
        "flags": flags,
        "checks": {
            name: {
                "status": check["status"],
                "violations": check.get("violations", 0),
                "items": check.get("items", [])[:MAX_CHECK_ITEMS],
            }
            for name, check in checks.items()
        },
        "qualification_status": status,
        "eligible_for_owner_approval": status == "candidate",
        "acceptance": {
            "accepted": False,
            "state": (
                "requires_owner_approval"
                if status == "candidate"
                else status
            ),
            "note": (
                "Analysis never marks a trial accepted. Provide "
                "run_dir/approval.json referencing the qualification SHA-256."
            ),
        },
        "pooling": {
            "recipients_pooled_across_trials": False,
            "policy": (
                "Per-trial percentiles use recipient rows within one trial. "
                "Trials are described separately and are never concatenated."
            ),
        },
        "notes": [
            f"nearest-rank percentiles with p99_min_completions={p99_min}",
            "measure cohort through drain is the headline; measure cohort in window is secondary",
            "per-message all-reader metrics are exploratory",
        ],
    }
    return {
        "summary": summary,
        "checks": checks,
        "status": status,
        "reasons": reasons,
        "manifest": manifest,
        "criteria": criteria,
        "send_done": send_done,
        "recipient_rows": recipient_rows,
        "verified_rows": verified_rows,
        "writes": ordered_writes,
        "evidence": evidence,
    }


def _evidence_file(loaded: dict[str, Any], run_dir: Path) -> dict[str, Any]:
    path = loaded["path"]
    relative = None
    if path is not None:
        try:
            relative = str(Path(path).relative_to(run_dir))
        except ValueError:
            relative = path
    return {
        "path": relative,
        "present": loaded["present"],
        "sha256": loaded["sha256"],
        "records": len(loaded["records"]) if loaded["present"] else None,
    }


def _check_flags(
    flags: dict[str, list[dict[str, Any]]],
    codes: list[str],
    criteria: dict[str, Any],
    *,
    extra_counts: dict[str, tuple[int, str]] | None = None,
    incomplete: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    failed = False
    by_code: dict[str, int] = {}
    criteria_used: dict[str, Any] = {}
    items: list[dict[str, Any]] = []
    for code in codes:
        count = len(flags.get(code, []))
        limit = criteria.get(f"max_{code}", 0)
        by_code[code] = count
        criteria_used[code] = limit
        if limit is not None and count > limit:
            failed = True
            for entry in flags.get(code, [])[:MAX_CHECK_ITEMS]:
                items.append({"code": code, "count": count, "limit": limit, "detail": entry})
    if extra_counts:
        for code, (count, criterion_key) in extra_counts.items():
            limit = criteria.get(criterion_key, 0)
            by_code[code] = count
            criteria_used[code] = limit
            if limit is not None and count > limit:
                failed = True
                items.append({"code": code, "count": count, "limit": limit})
    incomplete = incomplete or []
    return {
        "status": "fail" if failed else ("incomplete" if incomplete else "pass"),
        "criteria": criteria_used,
        "violations": sum(by_code.values()) if failed else 0,
        "by_code": by_code,
        "items": (items + incomplete)[:MAX_CHECK_ITEMS],
    }


def _qualification_status(
    checks: dict[str, dict[str, Any]], run_kind: str
) -> tuple[str, list[str]]:
    failing = [name for name, check in checks.items() if check["status"] == "fail"]
    incomplete = [name for name, check in checks.items() if check["status"] == "incomplete"]
    if failing:
        reasons = [f"{name} failed" for name in failing]
        return "rejected", reasons
    if incomplete:
        reasons = [f"{name} incomplete" for name in incomplete]
        return "incomplete", reasons
    if run_kind != "accepted_candidate":
        return "not_eligible", [f"run_kind={run_kind} is descriptive only"]
    return "candidate", []


# ---------------------------------------------------------------------------
# Figures and output


def _svg_escape(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def write_cdf_svg(
    values: list[float],
    path: Path,
    title: str,
    p99_min: int,
    cohort: int | None,
    provenance: list[str],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    width, height = 760, 480
    left, right, top, bottom = 70, 30, 60, 95
    plot_w = width - left - right
    plot_h = height - top - bottom
    ordered = sorted(values)
    if not ordered:
        svg = (
            f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}">'
            f'<rect width="100%" height="100%" fill="white"/>'
            f'<text x="{width / 2}" y="{height / 2}" text-anchor="middle" '
            f'font-family="sans-serif" font-size="16">{_svg_escape(title)}: no verified completions</text>'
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
        f"n={len(ordered)}, cohort={cohort}, p50={p50:.0f}, p95={p95:.0f}, "
        f"p99={p99:.0f} ns{underpowered}"
    )
    ticks = []
    for index in range(6):
        fraction = index / 5
        y_pos = y(fraction)
        ticks.append(
            f'<line x1="{left}" y1="{y_pos:.2f}" x2="{left + plot_w}" y2="{y_pos:.2f}" '
            f'stroke="#e5e7eb" stroke-width="1"/>'
            f'<text x="{left - 10}" y="{y_pos + 4:.2f}" text-anchor="end" '
            f'font-family="sans-serif" font-size="11">{fraction:.1f}</text>'
        )
    x_ticks = []
    for index in range(6):
        value = (index / 5) * x_max
        x_pos = x(value)
        x_ticks.append(
            f'<line x1="{x_pos:.2f}" y1="{top + plot_h}" x2="{x_pos:.2f}" '
            f'y2="{top + plot_h + 5}" stroke="#111827" stroke-width="1"/>'
            f'<text x="{x_pos:.2f}" y="{top + plot_h + 20}" text-anchor="middle" '
            f'font-family="sans-serif" font-size="11">{value:.0f}</text>'
        )
    footer = "".join(
        f'<text x="{left}" y="{top + plot_h + 42 + 13 * index}" '
        f'font-family="monospace" font-size="10" fill="#374151">{_svg_escape(line)}</text>'
        for index, line in enumerate(provenance)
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
        + f'<text x="{left + plot_w / 2}" y="{top + plot_h + 20}" text-anchor="middle" '
        f'font-family="sans-serif" font-size="12">scheduled send to verified body applied (ns, monotonic)</text>'
        + f'<text x="18" y="{top + plot_h / 2}" text-anchor="middle" '
        f'font-family="sans-serif" font-size="12" transform="rotate(-90 18 {top + plot_h / 2})">'
        f'fraction of verified completions</text>'
        + footer
        + "</svg>\n"
    )
    path.write_text(svg, encoding="utf-8")


def _percentile_csv_row(metric: str, block: dict[str, Any]) -> dict[str, Any]:
    coverage = block.get("coverage") or {}
    tail = block.get("tail") or {}
    return {
        "metric": metric,
        "count": block.get("count"),
        "cohort": block.get("cohort"),
        "coverage_numerator": coverage.get("numerator"),
        "coverage_denominator": coverage.get("denominator"),
        "coverage_value": coverage.get("value"),
        "min": block.get("min"),
        "p50": block.get("p50"),
        "p95": block.get("p95"),
        "p99": block.get("p99"),
        "max": block.get("max"),
        "mean": block.get("mean"),
        "underpowered": block.get("underpowered"),
        "p99_rank": block.get("p99_rank"),
        "p99_equals_max": block.get("p99_equals_max"),
        "small_tail": tail.get("small_tail"),
        "observations_above_p95": tail.get("observations_above_p95"),
        "observations_above_p99": tail.get("observations_above_p99"),
        "max_over_p50": tail.get("max_over_p50"),
        "count_above_2x_p50": tail.get("count_above_2x_p50"),
        "count_above_5x_p50": tail.get("count_above_5x_p50"),
    }


def _write_outputs(
    out_dir: Path,
    result: dict[str, Any],
    manifest_sha: str,
) -> dict[str, Any]:
    summary = result["summary"]
    summary["evidence"]["manifest"]["sha256"] = manifest_sha
    out_dir.mkdir(parents=True, exist_ok=True)
    _write_json(out_dir / "summary.json", summary)
    _write_json(out_dir / "flags.json", summary["flags"])
    summary_sha = _sha256_file(out_dir / "summary.json")
    flags_sha = _sha256_file(out_dir / "flags.json")

    rows = result["recipient_rows"]
    _write_csv(
        out_dir / "recipients.csv",
        rows,
        [
            "room_id",
            "seq",
            "recipient",
            "phase",
            "trigger",
            "status",
            "scheduled_ns",
            "send_start_ns",
            "ack_ns",
            "applied_ns",
            "scheduled_to_body_ns",
            "actual_to_body_ns",
            "message_id",
            "body_sha256",
            "body_bytes",
            "identity_ok",
            "body_ok",
            "fetch_count",
            "covering_fetches",
            "after_drain",
            "after_reader_failure",
            "verified",
            "error",
        ],
    )
    _write_csv(
        out_dir / "writes.csv",
        [
            {
                "offer_index": write["offer_index"],
                "room_id": write["room_id"],
                "seq": write.get("seq"),
                "phase": write["phase"],
                "message_id": write.get("message_id"),
                "scheduled_ns": write["scheduled_ns"],
                "send_start_ns": write["send_start_ns"],
                "ack_ns": write.get("ack_ns"),
                "status": write["status"],
                "body_bytes": write["body_bytes"],
                "body_sha256": write.get("body_sha256", ""),
                "client_key": write["client_key"],
                "recipients_declared": write["recipients"],
                "error": write.get("error", ""),
            }
            for write in result["writes"]
        ],
        [
            "offer_index",
            "room_id",
            "seq",
            "phase",
            "message_id",
            "scheduled_ns",
            "send_start_ns",
            "ack_ns",
            "status",
            "body_bytes",
            "body_sha256",
            "client_key",
            "recipients_declared",
            "error",
        ],
    )
    percentile_rows = []
    for name, block in summary["latency"].items():
        percentile_rows.append(_percentile_csv_row(name, block))
    percentile_rows.append(
        _percentile_csv_row(
            "per_message_scheduled_to_all_ns",
            summary["per_message"]["scheduled_to_all_ns"],
        )
    )
    _write_csv(
        out_dir / "percentiles.csv",
        percentile_rows,
        [
            "metric",
            "count",
            "cohort",
            "coverage_numerator",
            "coverage_denominator",
            "coverage_value",
            "min",
            "p50",
            "p95",
            "p99",
            "max",
            "mean",
            "underpowered",
            "p99_rank",
            "p99_equals_max",
            "small_tail",
            "observations_above_p95",
            "observations_above_p99",
            "max_over_p50",
            "count_above_2x_p50",
            "count_above_5x_p50",
        ],
    )
    rate_rows = []
    for section, values in summary["rates"].items():
        if section == "denominators":
            continue
        for name, value in values.items():
            if isinstance(value, dict) and "numerator" in value:
                rate_rows.append(
                    {
                        "section": section,
                        "name": name,
                        "numerator": value["numerator"],
                        "denominator": value["denominator"],
                        "value": value["value"],
                        "defined": value["defined"],
                    }
                )
    _write_csv(
        out_dir / "rates.csv",
        rate_rows,
        ["section", "name", "numerator", "denominator", "value", "defined"],
    )
    evidence_rows = [
        {"name": name, **item} for name, item in summary["evidence"].items()
    ]
    _write_csv(
        out_dir / "evidence.csv",
        evidence_rows,
        ["name", "path", "present", "records", "sha256"],
    )

    provenance = [
        f"run {summary['run_id']} rep {summary['rep']} seed {summary['seed']} "
        f"cell {summary['cell']} kind {summary['run_kind']}",
        f"git {summary['git_sha']} manifest {manifest_sha[:16]}…",
        f"analysis {ANALYSIS_VERSION} {QUALIFICATION_CONTRACT}",
        f"qualification {summary['qualification_status']}; owner approval required",
        "percentiles nearest-rank; per-recipient measure cohort through drain",
        "no pooling of recipients across trials",
    ]
    write_cdf_svg(
        [
            row["scheduled_to_body_ns"]
            for row in result["verified_rows"]
            if row["phase"] == "measure"
            and row["scheduled_to_body_ns"] is not None
        ],
        out_dir / "figures" / "latency-cdf.svg",
        f"{summary['run_id']}: measure cohort through drain",
        int(summary["criteria"]["min_measure_completions"]),
        summary["latency"]["measure_through_drain"]["cohort"],
        provenance,
    )

    qualification = _qualification_artifact(
        manifest_sha=manifest_sha,
        summary=summary,
        summary_sha=summary_sha,
        flags_sha=flags_sha,
        result=result,
    )
    _write_json(out_dir / "qualification.json", qualification)
    return {
        "summary_sha256": summary_sha,
        "flags_sha256": flags_sha,
        "qualification_sha256": _sha256_file(out_dir / "qualification.json"),
        "qualification": qualification,
    }


def _qualification_artifact(
    *,
    manifest_sha: str,
    summary: dict[str, Any],
    summary_sha: str,
    flags_sha: str,
    result: dict[str, Any],
) -> dict[str, Any]:
    latency = summary["latency"]["measure_through_drain"]
    script_path = Path(__file__)
    return {
        "contract": QUALIFICATION_CONTRACT,
        "analysis_version": ANALYSIS_VERSION,
        "analysis_script_sha256": _sha256_file(script_path),
        "run_id": summary["run_id"],
        "rep": summary["rep"],
        "seed": summary["seed"],
        "cell": summary["cell"],
        "run_kind": summary["run_kind"],
        "git_sha": summary["git_sha"],
        "manifest_sha256": manifest_sha,
        "summary_sha256": summary_sha,
        "flags_sha256": flags_sha,
        "criteria": summary["criteria"],
        "criteria_sha256": summary["criteria_sha256"],
        "windows": summary["windows"],
        "schedule": summary["schedule"],
        "headline": {
            "offered": summary["counts"]["offers"],
            "sent": summary["counts"]["sent"],
            "skipped_measure": summary["counts"]["skipped_measure"],
            "http_failed": summary["counts"]["http_failed"],
            "canonical_messages": summary["counts"]["canonical_messages"],
            "measure_cohort": summary["counts"]["expected_measure"],
            "measure_in_window": summary["counts"]["measure_in_window"],
            "measure_through_drain": summary["counts"]["measure_through_drain"],
            "measure_missing": summary["counts"]["missing_measure"],
            "measure_unverified": summary["counts"]["measure_unverified"],
            "distinct_bodies": summary["counts"]["distinct_bodies"],
            "p50_ns": latency["p50"],
            "p95_ns": latency["p95"],
            "p99_ns": latency["p99"],
            "underpowered": latency["underpowered"],
            "rates": {
                "measure_in_window_per_cohort": summary["rates"]["delivery"][
                    "measure_in_window_per_cohort"
                ],
                "measure_through_drain_per_cohort": summary["rates"]["delivery"][
                    "measure_through_drain_per_cohort"
                ],
                "distinct_bodies_per_offered": summary["rates"]["offers"][
                    "distinct_bodies_per_offered"
                ],
            },
        },
        "checks": result["checks"],
        "status": result["status"],
        "reasons": result["reasons"],
        "eligible_for_owner_approval": result["status"] == "candidate",
        "owner_approval_required": True,
        "acceptance_note": (
            "Analysis never marks a trial accepted. A separate run_dir/approval.json "
            "must set decision=accept, name an approver, and reference this file's "
            "SHA-256 and criteria_sha256 before a cell aggregator can accept it."
        ),
    }


def print_summary(
    summary: dict[str, Any], qualification: dict[str, Any] | None = None
) -> None:
    counts = summary["counts"]
    latency = summary["latency"]["measure_through_drain"]
    print(f"run: {summary['run_id']} rep={summary['rep']} seed={summary['seed']} "
          f"cell={summary['cell']} kind={summary['run_kind']}")
    print(
        f"qualification: {summary['qualification_status']} "
        f"(eligible_for_owner_approval={summary['eligible_for_owner_approval']}; "
        f"accepted=false)"
    )
    print(
        f"offers: {counts['offers']} (sent {counts['sent']}, "
        f"failed {counts['failed']}, skipped {counts['skipped']} "
        f"[measure {counts['skipped_measure']}, warmup {counts['skipped_warmup']}])"
    )
    print(
        f"canonical: {counts['canonical_messages']} messages; "
        f"missing {counts['canonical_missing']}, unacked {counts['canonical_unacked']}, "
        f"extra {counts['canonical_extra']}, mismatch {counts['canonical_mismatch']}"
    )
    print(
        f"recipients: expected {counts['expected_recipients']} "
        f"(measure {counts['expected_measure']}), verified {counts['verified_recipients']} "
        f"(measure {counts['verified_measure']}), missing {counts['missing']} "
        f"(measure {counts['missing_measure']}), duplicate {counts['duplicate']}, "
        f"extra {counts['extra']}, identity {counts['identity_mismatch']}, "
        f"body {counts['body_mismatch']}, after_drain {counts['after_drain']}"
    )
    print(
        f"measure cohort: {counts['expected_measure']} expected; "
        f"{counts['measure_in_window']} in window; "
        f"{counts['measure_through_drain']} through drain; "
        f"{counts['measure_unverified']} unverified"
    )
    print(
        f"latency measure-through-drain: n={latency['count']} "
        f"p50={latency['p50']} p95={latency['p95']} p99={latency['p99']} "
        f"underpowered={latency['underpowered']}"
    )
    print(
        f"offers: distinct bodies {counts['distinct_bodies']}/{counts['offers']} "
        f"(measure {counts['distinct_bodies_measure']}/{counts['offers_measure']}); "
        f"fetch attempts {counts['fetch_attempts']}, errors {counts['fetch_errors']}, "
        f"missing coverage {counts['fetch_missing']}, mismatch {counts['fetch_mismatch']}"
    )
    print(
        f"reader safety: failures {counts['reader_failures']}, "
        f"admission {counts['admission_errors']}, sockets {counts['socket_events']}, "
        f"invalid hints {counts['invalid_hints']}, drain timeouts {counts['drain_timeouts']}"
    )
    if summary["qualification_status"] != "candidate":
        reasons = summary.get("checks", {})
        failing = [
            name for name, check in reasons.items() if check["status"] in ("fail", "incomplete")
        ]
        if failing:
            print(f"qualification blockers: {', '.join(failing)}")
    else:
        print("owner approval required: analysis did not accept this trial")
    if qualification is not None:
        print(f"qualification sha256: {qualification.get('_sha256', 'see qualification.json')}")


def analyze(
    run_dir: Path, out_dir: Path | None = None
) -> dict[str, Any]:
    run_dir = Path(run_dir)
    manifest, manifest_sha = load_manifest(run_dir)
    criteria = _effective_criteria(manifest)
    send_done = load_send_done(run_dir, manifest)
    writes_file = load_jsonl(
        run_dir, "writes", kind="writes", required=True, expect_type="write"
    )
    recipients_file = load_jsonl(
        run_dir, "recipients", kind="recipients", expect_type="recipient"
    )
    fetches_file = load_jsonl(run_dir, "fetches", kind="fetches", expect_type="fetch")
    canonical_file = load_jsonl(
        run_dir, "canonical", kind="canonical", common=False
    )
    generator_events_file = load_jsonl(
        run_dir, "generator-events", kind="generator-events", expect_type="event"
    )
    reader_events_file = load_jsonl(
        run_dir, "reader-events", kind="reader-events", expect_type="event"
    )
    client_resources_file = load_jsonl(
        run_dir, "client-resources", kind="client-resources", common=False
    )
    readers_ready = load_optional_json(run_dir, "run/readers.ready")
    readers_done = load_optional_json(run_dir, "run/readers.done")

    result = _audit(
        run_dir,
        manifest,
        send_done,
        writes_file,
        recipients_file,
        fetches_file,
        canonical_file,
        generator_events_file,
        reader_events_file,
        client_resources_file,
        readers_ready,
        readers_done,
        criteria,
    )
    summary = result["summary"]
    summary["evidence"]["manifest"]["sha256"] = manifest_sha
    if out_dir is not None:
        output = _write_outputs(Path(out_dir), result, manifest_sha)
        summary["_output"] = {
            "summary_sha256": output["summary_sha256"],
            "flags_sha256": output["flags_sha256"],
            "qualification_sha256": output["qualification_sha256"],
        }
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", required=True, type=Path)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args(argv)
    try:
        summary = analyze(args.run_dir, args.out)
    except AnalysisError as error:
        print(f"analysis error: {error}", file=sys.stderr)
        return 2
    if not args.quiet:
        qualification = None
        if args.out is not None:
            qualification = json.loads((args.out / "qualification.json").read_text(encoding="utf-8"))
            qualification["_sha256"] = _sha256_file(args.out / "qualification.json")
        print_summary(summary, qualification)
        if args.out is not None:
            print(f"outputs: {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
