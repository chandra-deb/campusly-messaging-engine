#!/usr/bin/env python3
"""Aggregate F3.2 per-trial summaries into a descriptive cell.

Each trial contributes exactly one p50, p95 and p99. This script never
concatenates recipient rows across trials, so a "cell p99" is not computed from
pooled recipients. It also never treats a technically correct run as accepted:
acceptance requires

  1. qualification.status == "candidate",
  2. every eligible trial's qualification/criteria hashes to match, and
  3. a separate run_dir/approval.json with decision=accept, an approver, and
     the exact qualification SHA-256 and criteria SHA-256.

Pilot, functional, rejected, incomplete and unapproved trials are retained in
the table and figure with their status. Only accepted_candidate trials can ever
enter the accepted set.

Usage:
    python3 aggregate_trials.py --runs-dir runs --out cell
    python3 aggregate_trials.py --runs-dir runs --out cell --cell C --require-approved
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from html import escape
from pathlib import Path
from typing import Any

import analyze

CELL_CONTRACT = "f3.2-cell/v1"
ACCEPTANCE_CONTRACT = "f3.2-cell-acceptance/v1"
APPROVAL_CONTRACT = "f3.2-owner-approval/v1"
SCRIPT = "docs/experiments/f3.2/analysis/aggregate_trials.py"


class AggregateError(Exception):
    """Raised when the input set cannot form a coherent cell."""


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _load_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_bytes())
    except json.JSONDecodeError as error:
        raise AggregateError(f"{path}: {error}") from error
    if not isinstance(value, dict):
        raise AggregateError(f"{path}: expected a JSON object")
    return value


def _short(value: str | None, length: int = 12) -> str | None:
    if value is None:
        return None
    return value[:length]


def _ns_to_ms(value: float | None) -> float | None:
    return None if value is None else round(value / 1e6, 3)


def _describe(values: list[float | None]) -> dict[str, Any]:
    return analyze.describe(values)


def _approval_sha(path: Path | None) -> str | None:
    return _sha256(path) if path is not None else None


def _validate_approval(
    run_dir: Path,
    qualification: dict[str, Any],
    qualification_sha: str,
) -> dict[str, Any]:
    path = run_dir / "approval.json"
    result: dict[str, Any] = {
        "status": "missing",
        "accepted": False,
        "sha256": None,
        "approver": None,
        "approved_utc": None,
        "decision": None,
        "reasons": [],
    }
    if not path.is_file():
        result["reasons"].append("approval.json missing")
        return result
    result["sha256"] = _sha256(path)
    try:
        approval = _load_json(path)
    except AggregateError as error:
        result["status"] = "invalid"
        result["reasons"].append(str(error))
        return result
    errors: list[str] = []
    if approval.get("contract") != APPROVAL_CONTRACT:
        errors.append(f"contract must be {APPROVAL_CONTRACT}")
    if approval.get("run_id") != qualification.get("run_id"):
        errors.append("run_id does not match qualification")
    decision = approval.get("decision")
    if decision not in ("accept", "reject"):
        errors.append("decision must be accept or reject")
    result["decision"] = decision
    approver = approval.get("approver")
    if not isinstance(approver, str) or not approver.strip():
        errors.append("approver must be a non-empty string")
    result["approver"] = approver
    approved_utc = approval.get("approved_utc")
    if not isinstance(approved_utc, str) or not _valid_utc(approved_utc):
        errors.append("approved_utc must be an ISO-8601 UTC timestamp")
    result["approved_utc"] = approved_utc
    qualification_ref = approval.get("qualification_sha256")
    if qualification_ref != qualification_sha:
        errors.append("qualification_sha256 does not match qualification.json")
    criteria_ref = approval.get("criteria_sha256")
    if criteria_ref != qualification.get("criteria_sha256"):
        errors.append("criteria_sha256 does not match qualification criteria")
    if qualification.get("status") != "candidate":
        errors.append(
            f"qualification.status is {qualification.get('status')!r}, not candidate"
        )
    if errors:
        result["status"] = "invalid"
        result["reasons"].extend(errors)
        return result
    if decision == "reject":
        result["status"] = "rejected_by_owner"
        result["reasons"].append("owner decision is reject")
        return result
    result["status"] = "valid"
    result["accepted"] = True
    return result


def _valid_utc(value: str) -> bool:
    import re

    return bool(
        re.match(
            r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:Z|[+-]\d{2}:\d{2})$",
            value,
        )
    )


def _telemetry_counter_delta(summary: dict[str, Any], engine: str,
                             counter: str) -> float | None:
    block = (
        (((summary.get("engine") or {}).get(engine) or {}).get("counters_outer") or {})
        .get(counter)
    )
    if isinstance(block, dict) and isinstance(block.get("delta"), (int, float)):
        return float(block["delta"])
    return None


def _load_telemetry(run_dir: Path, manifest: dict[str, Any],
                    integrity: list[str]) -> dict[str, Any]:
    """Attach the optional companion telemetry block to one trial.

    Absence is normal: F3.2 qualification predates the telemetry analyzer.
    Presence must still agree with the manifest run_id; that is a provenance
    failure, not a reason to silently drop the evidence.
    """
    result: dict[str, Any] = {
        "present": False,
        "summary_sha256": None,
        "checks_sha256": None,
        "gate5_sha256": None,
        "checks_status": None,
        "gate5_status": None,
        "cpu_pct": {},
        "redis_broker_frames": None,
        "outbox_delivered_subscribers": None,
        "edge_revalidations": None,
        "edge_hints": None,
        "db_pool_wait_rate_max": None,
        "db_pool_wait_seconds_rate_max": None,
        "reasons": [],
    }
    summary_path = run_dir / "analysis" / "telemetry_summary.json"
    checks_path = run_dir / "analysis" / "telemetry_checks.json"
    gate5_path = run_dir / "analysis" / "gate5_reconciliation.json"
    if not summary_path.is_file():
        return result
    result["present"] = True
    result["summary_sha256"] = _sha256(summary_path)
    if checks_path.is_file():
        result["checks_sha256"] = _sha256(checks_path)
    if gate5_path.is_file():
        result["gate5_sha256"] = _sha256(gate5_path)
    try:
        summary = _load_json(summary_path)
        checks = _load_json(checks_path) if checks_path.is_file() else None
        gate5 = _load_json(gate5_path) if gate5_path.is_file() else None
    except AggregateError as error:
        result["reasons"].append(str(error))
        integrity.append("telemetry artifact is malformed")
        return result
    provenance = summary.get("provenance") or {}
    summary_run_id = summary.get("run_id")
    if (
        summary_run_id is not None
        and summary_run_id != manifest.get("run_id")
    ) or provenance.get("run_id") not in (None, manifest.get("run_id")):
        integrity.append("telemetry summary run_id does not match manifest")
    if checks is not None:
        checks_provenance = checks.get("provenance") or {}
        if checks_provenance.get("run_id") not in (None, manifest.get("run_id")):
            integrity.append("telemetry checks run_id does not match manifest")
        result["checks_status"] = checks.get("status")
    else:
        result["reasons"].append("telemetry_checks.json missing")
    if gate5 is not None:
        gate5_provenance = gate5.get("provenance") or {}
        if gate5_provenance.get("run_id") not in (None, manifest.get("run_id")):
            integrity.append("gate5 run_id does not match manifest")
        result["gate5_status"] = gate5.get("status")
    else:
        result["reasons"].append("gate5_reconciliation.json missing")
    if result["checks_status"] is None:
        result["checks_status"] = summary.get("telemetry_checks_status")
    if result["gate5_status"] is None:
        result["gate5_status"] = summary.get("gate5_status")

    cpu: dict[str, float | None] = {}
    for role, block in sorted((summary.get("roles") or {}).items()):
        if not isinstance(block, dict):
            continue
        containers = block.get("containers") or {}
        if containers:
            for alias, group in sorted(containers.items()):
                if isinstance(group, dict):
                    cpu[alias] = group.get("cpu_pct")
        else:
            cpu[role] = ((block.get("host") or {}).get("cpu") or {}).get("busy_pct")
    result["cpu_pct"] = cpu
    result["redis_broker_frames"] = _telemetry_counter_delta(
        summary, "edge", "messaging_ws_broker_frames_received_total"
    )
    result["outbox_delivered_subscribers"] = _telemetry_counter_delta(
        summary, "worker", "messaging_outbox_delivered_subscribers_total"
    )
    result["edge_revalidations"] = _telemetry_counter_delta(
        summary, "edge", "messaging_ws_revalidations_total"
    )
    result["edge_hints"] = _telemetry_counter_delta(
        summary, "edge", "messaging_ws_hints_sent_total"
    )

    def pool_metric(engine: str, name: str, field: str) -> float | None:
        pool = ((summary.get("engine") or {}).get(engine) or {}).get("db_pool") or {}
        block = pool.get(name)
        if not isinstance(block, dict):
            return None
        value = block.get(field)
        return float(value) if isinstance(value, (int, float)) else None

    # ``wait_total`` counts wait events per second; ``wait_seconds_total``
    # measures waited seconds per second.  They are different units and must
    # never be pooled into one "wait" maximum.
    wait_rates = [
        value
        for engine in ("api", "worker", "edge")
        for value in (pool_metric(engine, "wait_total", "rate_per_s"),)
        if value is not None
    ]
    wait_seconds_rates = [
        value
        for engine in ("api", "worker", "edge")
        for value in (pool_metric(engine, "wait_seconds_total", "rate_per_s"),)
        if value is not None
    ]
    result["db_pool_wait_rate_max"] = max(wait_rates) if wait_rates else None
    result["db_pool_wait_seconds_rate_max"] = (
        max(wait_seconds_rates) if wait_seconds_rates else None
    )
    return result


def _load_trial(run_dir: Path) -> dict[str, Any]:
    manifest_path = run_dir / "manifest.json"
    summary_path = run_dir / "analysis" / "summary.json"
    qualification_path = run_dir / "analysis" / "qualification.json"
    flags_path = run_dir / "analysis" / "flags.json"
    reasons: list[str] = []
    integrity: list[str] = []
    if not manifest_path.is_file():
        raise AggregateError(f"missing manifest: {manifest_path}")
    manifest = _load_json(manifest_path)
    for field, expected_type in (
        ("run_id", str),
        ("cell", str),
        ("run_kind", str),
        ("seed", int),
        ("rep", int),
    ):
        if not isinstance(manifest.get(field), expected_type) or (
            expected_type is str and not manifest.get(field)
        ):
            raise AggregateError(f"{manifest_path}: invalid or missing {field}")
    manifest_sha = _sha256(manifest_path)
    trial: dict[str, Any] = {
        "run_id": manifest.get("run_id"),
        "rep": manifest.get("rep"),
        "seed": manifest.get("seed"),
        "cell": manifest.get("cell"),
        "run_kind": manifest.get("run_kind"),
        "git_sha": manifest.get("git_sha"),
        "manifest_sha256": manifest_sha,
        "summary_sha256": None,
        "qualification_sha256": None,
        "approval_sha256": None,
        "criteria_sha256": None,
        "status": "incomplete",
        "accepted": False,
        "approval_status": "missing",
        "reasons": reasons,
        "integrity_failures": integrity,
        "p50_ns": None,
        "p95_ns": None,
        "p99_ns": None,
        "underpowered": None,
        "measure_cohort": None,
        "measure_in_window": None,
        "measure_through_drain": None,
        "measure_missing": None,
        "measure_unverified": None,
        "offers": None,
        "sent": None,
        "skipped_measure": None,
        "http_failed": None,
        "distinct_bodies": None,
        "distinct_bodies_measure": None,
        "measure_through_drain_rate": None,
        "measure_in_window_rate": None,
        "distinct_bodies_per_offered": None,
        "claim_scope": None,
        "approval": None,
        "telemetry": {
            "present": False,
            "summary_sha256": None,
            "checks_sha256": None,
            "gate5_sha256": None,
            "checks_status": None,
            "gate5_status": None,
            "cpu_pct": {},
            "redis_broker_frames": None,
            "outbox_delivered_subscribers": None,
            "edge_revalidations": None,
            "edge_hints": None,
            "db_pool_wait_rate_max": None,
            "db_pool_wait_seconds_rate_max": None,
            "reasons": [],
        },
    }
    trial["telemetry"] = _load_telemetry(run_dir, manifest, integrity)
    if not summary_path.is_file():
        reasons.append("analysis/summary.json missing")
        return trial
    if not qualification_path.is_file():
        reasons.append("analysis/qualification.json missing")
        return trial
    if not flags_path.is_file():
        integrity.append("analysis/flags.json missing")
    summary = _load_json(summary_path)
    qualification = _load_json(qualification_path)
    summary_sha = _sha256(summary_path)
    qualification_sha = _sha256(qualification_path)
    trial["summary_sha256"] = summary_sha
    trial["qualification_sha256"] = qualification_sha

    if qualification.get("run_id") != manifest.get("run_id"):
        integrity.append("qualification run_id does not match manifest")
    if summary.get("run_id") != manifest.get("run_id"):
        integrity.append("summary run_id does not match manifest")
    if qualification.get("manifest_sha256") != manifest_sha:
        integrity.append("qualification manifest_sha256 does not match manifest")
    if qualification.get("summary_sha256") != summary_sha:
        integrity.append("qualification summary_sha256 does not match summary")
    if flags_path.is_file() and qualification.get("flags_sha256") != _sha256(flags_path):
        integrity.append("qualification flags_sha256 does not match flags.json")
    if summary.get("criteria") != qualification.get("criteria"):
        integrity.append("summary criteria does not match qualification")
    if summary.get("criteria_sha256") != qualification.get("criteria_sha256"):
        integrity.append("summary criteria_sha256 does not match qualification")
    try:
        expected_criteria_sha = hashlib.sha256(
            analyze._stable_json(qualification.get("criteria") or {}).encode("utf-8")
        ).hexdigest()
    except (TypeError, ValueError):
        expected_criteria_sha = None
    if expected_criteria_sha != qualification.get("criteria_sha256"):
        integrity.append("qualification criteria_sha256 is not the hash of criteria")
    if summary.get("qualification_status") != qualification.get("status"):
        integrity.append("summary qualification_status does not match qualification")
    for field in ("rep", "seed", "cell", "run_kind"):
        if summary.get(field) != manifest.get(field):
            integrity.append(f"summary {field} does not match manifest")
    if qualification.get("cell") != manifest.get("cell"):
        integrity.append("qualification cell does not match manifest")
    if qualification.get("run_kind") != manifest.get("run_kind"):
        integrity.append("qualification run_kind does not match manifest")

    criteria_sha = qualification.get("criteria_sha256")
    if not isinstance(criteria_sha, str):
        integrity.append("qualification criteria_sha256 missing")
    trial["criteria_sha256"] = criteria_sha
    trial["claim_scope"] = summary.get("claim_scope")
    latency = (summary.get("latency") or {}).get("measure_through_drain")
    if not isinstance(latency, dict):
        integrity.append("summary latency.measure_through_drain missing")
    else:
        for field in ("p50", "p95", "p99"):
            trial[f"{field}_ns"] = latency.get(field)
        trial["underpowered"] = latency.get("underpowered")
        trial["measure_cohort"] = latency.get("cohort")
    counts = summary.get("counts") or {}
    for source, target in (
        ("expected_measure", "measure_cohort"),
        ("measure_in_window", "measure_in_window"),
        ("measure_through_drain", "measure_through_drain"),
        ("missing_measure", "measure_missing"),
        ("measure_unverified", "measure_unverified"),
        ("offers", "offers"),
        ("sent", "sent"),
        ("skipped_measure", "skipped_measure"),
        ("http_failed", "http_failed"),
        ("distinct_bodies", "distinct_bodies"),
        ("distinct_bodies_measure", "distinct_bodies_measure"),
    ):
        trial[target] = counts.get(source)
    delivery = ((summary.get("rates") or {}).get("delivery") or {})
    offers = ((summary.get("rates") or {}).get("offers") or {})
    trial["measure_through_drain_rate"] = _rate_value(
        delivery.get("measure_through_drain_per_cohort")
    )
    trial["measure_in_window_rate"] = _rate_value(
        delivery.get("measure_in_window_per_cohort")
    )
    trial["distinct_bodies_per_offered"] = _rate_value(
        offers.get("distinct_bodies_per_offered")
    )

    qualification_status = qualification.get("status")
    if qualification_status not in ("candidate", "rejected", "incomplete", "not_eligible"):
        integrity.append("qualification status is missing or unknown")
        qualification_status = "incomplete"
    trial["status"] = qualification_status
    if integrity:
        trial["status"] = "incomplete"
        reasons.extend(integrity)
    approval = _validate_approval(run_dir, qualification, qualification_sha)
    trial["approval"] = {
        "status": approval["status"],
        "sha256": approval["sha256"],
        "approver": approval["approver"],
        "approved_utc": approval["approved_utc"],
        "decision": approval["decision"],
        "reasons": approval["reasons"],
    }
    trial["approval_status"] = approval["status"]
    trial["approval_sha256"] = approval["sha256"]
    trial["accepted"] = (
        not integrity
        and trial["status"] == "candidate"
        and approval["accepted"]
    )
    if trial["status"] == "candidate" and not approval["accepted"]:
        reasons.extend(approval["reasons"])
    elif trial["status"] != "candidate":
        reasons.append(f"qualification status is {trial['status']}")
    return trial


def _rate_value(block: Any) -> float | None:
    if isinstance(block, dict):
        value = block.get("value")
        if isinstance(value, (int, float)):
            return float(value)
    return None


def _scan(runs_dir: Path) -> list[dict[str, Any]]:
    if not runs_dir.is_dir():
        raise AggregateError(f"runs directory does not exist: {runs_dir}")
    directories = sorted(
        path
        for path in runs_dir.iterdir()
        if path.is_dir() and (path / "manifest.json").is_file()
    )
    if not directories:
        raise AggregateError(f"no run directories with manifest.json under {runs_dir}")
    trials = [_load_trial(path) for path in directories]
    trials.sort(key=lambda item: (item["seed"] if item["seed"] is not None else 0, item["run_id"]))
    return trials


def _workload_key(manifest: dict[str, Any]) -> str:
    return json.dumps(manifest.get("workload"), sort_keys=True, separators=(",", ":"))


def _cell_manifest(path: Path | None, trials: list[dict[str, Any]]) -> dict[str, Any] | None:
    if path is None:
        return None
    if not path.is_file():
        raise AggregateError(f"cell manifest does not exist: {path}")
    manifest = _load_json(path)
    if not isinstance(manifest.get("runs"), list):
        raise AggregateError(f"{path}: runs must be a list")
    expected = {}
    for item in manifest["runs"]:
        if not isinstance(item, dict) or not isinstance(item.get("run_id"), str):
            raise AggregateError(f"{path}: each run needs a string run_id")
        expected[item["run_id"]] = item.get("manifest_sha256")
    actual = {trial["run_id"]: trial["manifest_sha256"] for trial in trials}
    if set(expected) != set(actual):
        raise AggregateError(
            f"{path}: run set differs from input; expected {sorted(expected)}, "
            f"got {sorted(actual)}"
        )
    for run_id, sha in expected.items():
        if sha is not None and sha != actual[run_id]:
            raise AggregateError(f"{path}: manifest SHA mismatch for {run_id}")
    return {
        "path": str(path),
        "sha256": _sha256(path),
        "cell": manifest.get("cell"),
        "archive": manifest.get("archive"),
    }


def _acceptance(trials: list[dict[str, Any]]) -> dict[str, Any]:
    eligible = [trial for trial in trials if trial["run_kind"] == "accepted_candidate"]
    accepted = [trial for trial in eligible if trial["accepted"]]
    owner_rejected = [
        trial
        for trial in eligible
        if trial["status"] == "candidate"
        and trial["approval_status"] == "rejected_by_owner"
    ]
    owner_rejected_ids = {trial["run_id"] for trial in owner_rejected}
    unapproved = [
        trial
        for trial in eligible
        if trial["status"] == "candidate"
        and not trial["accepted"]
        and trial["run_id"] not in owner_rejected_ids
    ]
    rejected = [trial for trial in eligible if trial["status"] == "rejected"]
    incomplete = [trial for trial in eligible if trial["status"] == "incomplete"]
    not_eligible = [trial for trial in trials if trial["run_kind"] != "accepted_candidate"]
    reasons: list[str] = []
    if not eligible:
        reasons.append("no accepted_candidate trials")
    for trial in unapproved:
        reasons.append(f"{trial['run_id']}: owner approval missing or invalid")
    for trial in owner_rejected:
        reasons.append(f"{trial['run_id']}: owner rejected")
    for trial in rejected:
        reasons.append(f"{trial['run_id']}: rejected")
    for trial in incomplete:
        reasons.append(f"{trial['run_id']}: incomplete")
    for trial in eligible:
        if trial["status"] not in ("candidate", "rejected", "incomplete"):
            reasons.append(f"{trial['run_id']}: unexpected status {trial['status']!r}")
    criteria = {trial["criteria_sha256"] for trial in eligible if trial["criteria_sha256"]}
    if len(criteria) > 1:
        reasons.append("eligible trials use different criteria_sha256")
    git_shas = {trial["git_sha"] for trial in eligible if trial["git_sha"]}
    if len(git_shas) > 1:
        reasons.append("eligible trials use different git_sha values")
    workloads = {
        _workload_key_placeholder(trial) for trial in eligible
    }
    if len(workloads) > 1:
        reasons.append("eligible trials use different workload manifests")
    seeds = [trial["seed"] for trial in eligible]
    if len(seeds) != len(set(seeds)):
        reasons.append("eligible trials repeat a seed")
    accepted_cell = bool(eligible) and len(accepted) == len(eligible) and not reasons
    return {
        "contract": ACCEPTANCE_CONTRACT,
        "cell": trials[0]["cell"] if trials else None,
        "accepted": accepted_cell,
        "eligible_run_ids": [trial["run_id"] for trial in eligible],
        "accepted_run_ids": [trial["run_id"] for trial in accepted],
        "unapproved_run_ids": [trial["run_id"] for trial in unapproved],
        "rejected_by_owner_run_ids": [trial["run_id"] for trial in owner_rejected],
        "rejected_run_ids": [trial["run_id"] for trial in rejected],
        "incomplete_run_ids": [trial["run_id"] for trial in incomplete],
        "not_eligible_run_ids": [trial["run_id"] for trial in not_eligible],
        "reasons": reasons,
        "criteria_sha256_by_run": {
            trial["run_id"]: trial["criteria_sha256"] for trial in trials
        },
        "qualification_sha256_by_run": {
            trial["run_id"]: trial["qualification_sha256"] for trial in trials
        },
        "approval_sha256_by_run": {
            trial["run_id"]: trial["approval_sha256"] for trial in trials
        },
        "owner_approval_required": True,
        "note": (
            "A trial is accepted only when qualification.status=candidate and "
            "run_dir/approval.json matches both its qualification SHA-256 and criteria "
            "SHA-256 with decision=accept. Analysis alone never accepts a trial."
        ),
    }


def _workload_key_placeholder(trial: dict[str, Any]) -> str:
    # The manifest is not retained on the trial row to keep cell.json compact;
    # callers attach the key before acceptance is evaluated.
    return trial.get("_workload_key", "")


def _descriptive(trials: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "p50_ns": _describe([trial["p50_ns"] for trial in trials]),
        "p95_ns": _describe([trial["p95_ns"] for trial in trials]),
        "p99_ns": _describe([trial["p99_ns"] for trial in trials]),
        "measure_through_drain_rate": _describe(
            [trial["measure_through_drain_rate"] for trial in trials]
        ),
        "measure_in_window_rate": _describe(
            [trial["measure_in_window_rate"] for trial in trials]
        ),
        "distinct_bodies_per_offered": _describe(
            [trial["distinct_bodies_per_offered"] for trial in trials]
        ),
    }


def _write_svg(
    trials: list[dict[str, Any]], path: Path, title: str, provenance: list[str]
) -> None:
    width, chart_height = 920, 430
    left, right, top, bottom = 70, 30, 60, 90
    plot_w = width - left - right
    plot_h = chart_height - top - bottom
    height = chart_height + 18 + 15 * len(provenance)
    values = [
        trial[key]
        for trial in trials
        for key in ("p50_ns", "p95_ns", "p99_ns")
        if trial[key] is not None
    ]
    y_max = max(values) * 1.08 if values else 1.0
    colors = ("#2563eb", "#059669", "#d97706")

    def y(value: float) -> float:
        return top + (1.0 - value / y_max) * plot_h

    bars = []
    group_w = plot_w / max(1, len(trials))
    bar_w = group_w / 5.0
    for index, trial in enumerate(trials):
        base_x = left + index * group_w
        accepted = trial["accepted"]
        for bar_index, (key, color) in enumerate(
            (("p50_ns", colors[0]), ("p95_ns", colors[1]), ("p99_ns", colors[2]))
        ):
            value = trial[key] or 0.0
            x = base_x + (bar_index + 0.5) * bar_w
            stroke = 'stroke="#dc2626" stroke-width="1.5" stroke-dasharray="4 3"' if not accepted else ""
            bars.append(
                f'<rect x="{x:.2f}" y="{y(value):.2f}" width="{bar_w * 0.8:.2f}" '
                f'height="{top + plot_h - y(value):.2f}" fill="{color}" '
                f'fill-opacity="{1.0 if accepted else 0.55}" {stroke}/>'
            )
        status = (
            "A"
            if accepted
            else "O"
            if trial["approval_status"] == "rejected_by_owner"
            else {
                "candidate": "U",
                "rejected": "R",
                "incomplete": "I",
                "not_eligible": "N",
            }.get(trial["status"], "?")
        )
        bars.append(
            f'<text x="{base_x + group_w / 2:.2f}" y="{top + plot_h + 20}" '
            f'text-anchor="middle" font-family="sans-serif" font-size="11">'
            f'{escape(str(trial["rep"]))}/{escape(str(trial["seed"]))}</text>'
        )
        bars.append(
            f'<text x="{base_x + group_w / 2:.2f}" y="{top + plot_h + 35}" '
            f'text-anchor="middle" font-family="sans-serif" font-size="10" '
            f'fill="#b91c1c">{status}</text>'
        )
    ticks = []
    for index in range(6):
        value = (index / 5) * y_max / 1e6
        y_pos = y((index / 5) * y_max)
        ticks.append(
            f'<line x1="{left}" y1="{y_pos:.2f}" x2="{left + plot_w}" y2="{y_pos:.2f}" '
            f'stroke="#e5e7eb"/>'
            f'<text x="{left - 8}" y="{y_pos + 4:.2f}" text-anchor="end" '
            f'font-family="sans-serif" font-size="11">{value:.0f}</text>'
        )
    legend = (
        f'<rect x="{left}" y="28" width="12" height="12" fill="{colors[0]}"/>'
        f'<text x="{left + 18}" y="38" font-family="sans-serif" font-size="11">p50</text>'
        f'<rect x="{left + 70}" y="28" width="12" height="12" fill="{colors[1]}"/>'
        f'<text x="{left + 88}" y="38" font-family="sans-serif" font-size="11">p95</text>'
        f'<rect x="{left + 140}" y="28" width="12" height="12" fill="{colors[2]}"/>'
        f'<text x="{left + 158}" y="38" font-family="sans-serif" font-size="11">p99</text>'
        f'<text x="{left + 220}" y="38" font-family="sans-serif" font-size="11">'
        f'red dashed outline = not accepted; A accepted, U unapproved, O owner-rejected, '
        f'R analysis-rejected, I incomplete, N not eligible</text>'
    )
    footer = "".join(
        f'<text x="{left}" y="{chart_height + 14 + 15 * index}" '
        f'font-family="monospace" font-size="10" fill="#374151">{escape(line)}</text>'
        for index, line in enumerate(provenance)
    )
    svg = (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">'
        f'<rect width="100%" height="100%" fill="white"/>'
        f'<text x="{left}" y="20" font-family="sans-serif" font-size="16" '
        f'font-weight="600">{escape(title)}</text>'
        + legend
        + "".join(ticks)
        + f'<line x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}" '
        f'stroke="#111827"/>'
        + f'<line x1="{left}" y1="{top + plot_h}" x2="{left + plot_w}" '
        f'y2="{top + plot_h}" stroke="#111827"/>'
        + "".join(bars)
        + f'<text x="{left + plot_w / 2}" y="{chart_height - 32}" text-anchor="middle" '
        f'font-family="sans-serif" font-size="12">repetition / seed</text>'
        + f'<text x="18" y="{top + plot_h / 2}" text-anchor="middle" '
        f'font-family="sans-serif" font-size="12" transform="rotate(-90 18 {top + plot_h / 2})">'
        f'per-trial latency (ms)</text>'
        + footer
        + "</svg>\n"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(svg, encoding="utf-8")


def _write_markdown(cell: dict[str, Any], path: Path) -> None:
    lines = [
        f"# F3.2 Cell {cell['cell']} · trial-level description",
        "",
        "| run | rep | seed | kind | qualification | approval | accepted | p50 ms | p95 ms | p99 ms | measure cohort | in window | through drain | distinct bodies |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for trial in cell["per_trial"]:
        lines.append(
            "| {run} | {rep} | {seed} | {kind} | {status} | {approval} | {accepted} | "
            "{p50} | {p95} | {p99} | {cohort} | {window} | {drain} | {bodies} |".format(
                run=trial["run_id"],
                rep=trial["rep"],
                seed=trial["seed"],
                kind=trial["run_kind"],
                status=trial["status"],
                approval=trial["approval_status"],
                accepted=trial["accepted"],
                p50=_ns_to_ms(trial["p50_ns"]),
                p95=_ns_to_ms(trial["p95_ns"]),
                p99=_ns_to_ms(trial["p99_ns"]),
                cohort=trial["measure_cohort"],
                window=trial["measure_in_window"],
                drain=trial["measure_through_drain"],
                bodies=trial["distinct_bodies"],
            )
        )
    telemetry_rows = [
        trial for trial in cell["per_trial"]
        if (trial.get("telemetry") or {}).get("present")
    ]
    if telemetry_rows:
        lines += [
            "",
            "## Companion telemetry",
            "",
            "| run | checks | gate 5 | api % | worker % | ingress % | edge % | postgres % | redis % | generator % | broker frames | outbox deliveries | edge revalidations | db pool wait/s | db pool wait s/s |",
            "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
        ]
        for trial in telemetry_rows:
            telemetry = trial["telemetry"]
            cpu = telemetry.get("cpu_pct") or {}

            def pct(role: str) -> str:
                value = cpu.get(role)
                return "—" if value is None else f"{value:.2f}"

            lines.append(
                "| {run} | {checks} | {gate5} | {api} | {worker} | {ingress} | "
                "{edge} | {postgres} | {redis} | {generator} | {frames} | "
                "{delivered} | {revalidations} | {wait_rate} | {wait_seconds} |".format(
                    run=trial["run_id"],
                    checks=telemetry.get("checks_status") or "—",
                    gate5=telemetry.get("gate5_status") or "—",
                    api=pct("api"),
                    worker=pct("worker"),
                    ingress=pct("ingress"),
                    edge=pct("edge"),
                    postgres=pct("postgres"),
                    redis=pct("redis"),
                    generator=pct("generator"),
                    frames=telemetry.get("redis_broker_frames"),
                    delivered=telemetry.get("outbox_delivered_subscribers"),
                    revalidations=telemetry.get("edge_revalidations"),
                    wait_rate=telemetry.get("db_pool_wait_rate_max"),
                    wait_seconds=telemetry.get("db_pool_wait_seconds_rate_max"),
                )
            )
        lines.append("")
        lines.append(
            "Companion telemetry never substitutes for qualification and never "
            "pools recipients across trials."
        )
    lines += [
        "",
        f"acceptance: **{cell['acceptance']['accepted']}** "
        f"({len(cell['acceptance']['accepted_run_ids'])}/"
        f"{len(cell['acceptance']['eligible_run_ids'])} eligible trials accepted)",
        "",
        "Percentiles are nearest-rank per trial. Cell figures are descriptive "
        "median/min/max across trials; recipients are never pooled across trials.",
        "",
    ]
    if cell["acceptance"]["reasons"]:
        lines.append("Acceptance blockers:")
        lines.extend(f"- {reason}" for reason in cell["acceptance"]["reasons"])
        lines.append("")
    if cell["warnings"]:
        lines.append("Warnings:")
        lines.extend(f"- {warning}" for warning in cell["warnings"])
        lines.append("")
    path.write_text("\n".join(lines), encoding="utf-8")


def aggregate(
    runs_dir: Path,
    out_dir: Path,
    *,
    cell: str | None = None,
    cell_manifest_path: Path | None = None,
) -> dict[str, Any]:
    trials = _scan(runs_dir)
    cell_ids = {trial["cell"] for trial in trials}
    if len(cell_ids) != 1:
        raise AggregateError(f"mixed cells in input: {sorted(cell_ids)}")
    actual_cell = next(iter(cell_ids))
    if cell is not None and cell != actual_cell:
        raise AggregateError(f"--cell {cell} does not match input cell {actual_cell}")
    manifest_info = _cell_manifest(cell_manifest_path, trials)
    if manifest_info and manifest_info.get("cell") not in (None, actual_cell):
        raise AggregateError("cell manifest cell does not match input")

    warnings: list[str] = []
    # Attach workload keys for the acceptance consistency check without
    # emitting manifests into the public cell artifact.
    for trial in trials:
        run_dir = runs_dir / trial["run_id"]
        if (run_dir / "manifest.json").is_file():
            manifest = _load_json(run_dir / "manifest.json")
            trial["_workload_key"] = _workload_key(manifest)
    workloads = {trial.get("_workload_key") for trial in trials if trial["run_kind"] == "accepted_candidate"}
    if len(workloads) > 1:
        warnings.append("eligible trials use different workload manifests")
    git_shas = {trial["git_sha"] for trial in trials if trial["git_sha"]}
    if len(git_shas) > 1:
        warnings.append("trials use different git_sha values")
    for trial in trials:
        if trial["run_kind"] == "accepted_candidate" and trial["status"] == "candidate" and not trial["accepted"]:
            warnings.append(f"{trial['run_id']}: candidate is not accepted")
        if trial["run_kind"] != "accepted_candidate":
            warnings.append(f"{trial['run_id']}: {trial['run_kind']} trial retained, not eligible")
        telemetry = trial.get("telemetry") or {}
        if telemetry.get("present"):
            if telemetry.get("checks_status") not in (None, "pass"):
                warnings.append(
                    f"{trial['run_id']}: telemetry checks {telemetry['checks_status']}"
                )
            if telemetry.get("gate5_status") not in (None, "pass"):
                warnings.append(
                    f"{trial['run_id']}: Gate 5 {telemetry['gate5_status']}"
                )
            for reason in telemetry.get("reasons") or []:
                warnings.append(f"{trial['run_id']}: telemetry: {reason}")
        elif trial["run_kind"] == "accepted_candidate":
            warnings.append(f"{trial['run_id']}: telemetry artifacts absent")

    acceptance = _acceptance(trials)

    all_descriptive = _descriptive(trials)
    accepted_trials = [trial for trial in trials if trial["accepted"]]
    accepted_descriptive = _descriptive(accepted_trials)
    totals = {
        key: sum(
            (trial[key] or 0)
            for trial in trials
            if isinstance(trial.get(key), (int, float))
        )
        for key in (
            "offers",
            "sent",
            "skipped_measure",
            "http_failed",
            "measure_cohort",
            "measure_in_window",
            "measure_through_drain",
            "measure_missing",
            "measure_unverified",
            "distinct_bodies",
            "distinct_bodies_measure",
        )
    }
    provenance = {
        "script": SCRIPT,
        "claim_scopes": sorted(
            {
                str(trial.get("claim_scope"))
                for trial in trials
                if trial.get("claim_scope") is not None
            }
        ),
        "run_ids": [trial["run_id"] for trial in trials],
        "seeds": [trial["seed"] for trial in trials],
        "reps": [trial["rep"] for trial in trials],
        "git_shas": sorted(git_shas),
        "manifest_sha256": {
            trial["run_id"]: trial["manifest_sha256"] for trial in trials
        },
        "summary_sha256": {
            trial["run_id"]: trial["summary_sha256"] for trial in trials
        },
        "qualification_sha256": {
            trial["run_id"]: trial["qualification_sha256"] for trial in trials
        },
        "approval_sha256": {
            trial["run_id"]: trial["approval_sha256"] for trial in trials
        },
        "telemetry_summary_sha256": {
            trial["run_id"]: (trial.get("telemetry") or {}).get("summary_sha256")
            for trial in trials
            if (trial.get("telemetry") or {}).get("present")
        },
        "gate5_sha256": {
            trial["run_id"]: (trial.get("telemetry") or {}).get("gate5_sha256")
            for trial in trials
            if (trial.get("telemetry") or {}).get("present")
        },
        "criteria_sha256": sorted(
            {trial["criteria_sha256"] for trial in trials if trial["criteria_sha256"]}
        ),
        "cell_manifest": manifest_info,
    }
    cell_artifact = {
        "contract": CELL_CONTRACT,
        "cell": actual_cell,
        "trials": len(trials),
        "run_kind_counts": {
            kind: sum(1 for trial in trials if trial["run_kind"] == kind)
            for kind in ("functional", "pilot", "accepted_candidate")
        },
        "acceptance": acceptance,
        "per_trial": [
            {
                key: value
                for key, value in trial.items()
                if key not in ("_workload_key", "approval")
            }
            for trial in trials
        ],
        "descriptive": {
            "all_trials": all_descriptive,
            "accepted_trials": accepted_descriptive,
            "accepted_trial_count": len(accepted_trials),
            "totals": totals,
            "method": (
                "per-trial nearest-rank p50/p95/p99, then descriptive "
                "median/min/max across trials; recipients are never pooled"
            ),
            "pooled_recipients": False,
            "inference": "none; descriptive only",
        },
        "provenance": provenance,
        "warnings": warnings,
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "acceptance.json").write_text(
        json.dumps(acceptance, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (out_dir / "cell.json").write_text(
        json.dumps(cell_artifact, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    rows = []
    for trial in cell_artifact["per_trial"]:
        rows.append(
            {
                "run_id": trial["run_id"],
                "rep": trial["rep"],
                "seed": trial["seed"],
                "cell": trial["cell"],
                "run_kind": trial["run_kind"],
                "status": trial["status"],
                "approval_status": trial["approval_status"],
                "accepted": trial["accepted"],
                "p50_ns": trial["p50_ns"],
                "p95_ns": trial["p95_ns"],
                "p99_ns": trial["p99_ns"],
                "underpowered": trial["underpowered"],
                "measure_cohort": trial["measure_cohort"],
                "measure_in_window": trial["measure_in_window"],
                "measure_through_drain": trial["measure_through_drain"],
                "measure_missing": trial["measure_missing"],
                "measure_unverified": trial["measure_unverified"],
                "offers": trial["offers"],
                "sent": trial["sent"],
                "skipped_measure": trial["skipped_measure"],
                "http_failed": trial["http_failed"],
                "distinct_bodies": trial["distinct_bodies"],
                "git_sha": trial["git_sha"],
                "manifest_sha256": trial["manifest_sha256"],
                "qualification_sha256": trial["qualification_sha256"],
                "approval_sha256": trial["approval_sha256"],
                "telemetry_checks_status": (trial.get("telemetry") or {}).get(
                    "checks_status"
                ),
                "gate5_status": (trial.get("telemetry") or {}).get("gate5_status"),
                "api_cpu_pct": ((trial.get("telemetry") or {}).get("cpu_pct") or {}).get(
                    "api"
                ),
                "worker_cpu_pct": ((trial.get("telemetry") or {}).get("cpu_pct") or {}).get(
                    "worker"
                ),
                "ingress_cpu_pct": ((trial.get("telemetry") or {}).get("cpu_pct") or {}).get(
                    "ingress"
                ),
                "edge_cpu_pct": ((trial.get("telemetry") or {}).get("cpu_pct") or {}).get(
                    "edge"
                ),
                "postgres_cpu_pct": ((trial.get("telemetry") or {}).get("cpu_pct") or {}).get(
                    "postgres"
                ),
                "redis_cpu_pct": ((trial.get("telemetry") or {}).get("cpu_pct") or {}).get(
                    "redis"
                ),
                "generator_cpu_pct": ((trial.get("telemetry") or {}).get("cpu_pct") or {}).get(
                    "generator"
                ),
                "redis_broker_frames": (trial.get("telemetry") or {}).get(
                    "redis_broker_frames"
                ),
                "outbox_delivered_subscribers": (trial.get("telemetry") or {}).get(
                    "outbox_delivered_subscribers"
                ),
                "edge_revalidations": (trial.get("telemetry") or {}).get(
                    "edge_revalidations"
                ),
                "db_pool_wait_rate_max": (trial.get("telemetry") or {}).get(
                    "db_pool_wait_rate_max"
                ),
                "db_pool_wait_seconds_rate_max": (trial.get("telemetry") or {}).get(
                    "db_pool_wait_seconds_rate_max"
                ),
            }
        )
    analyze._write_csv(
        out_dir / "trials.csv",
        rows,
        list(rows[0]),
    )
    _write_markdown(cell_artifact, out_dir / "cell.md")
    provenance_lines = [
        "runs: " + ", ".join(trial["run_id"] for trial in trials),
        "seeds: " + ", ".join(str(trial["seed"]) for trial in trials),
        "git: " + ", ".join(sorted(git_shas)),
        "criteria: " + ", ".join(provenance["criteria_sha256"]),
    ]
    for trial in trials:
        provenance_lines.append(
            f"{trial['run_id']}: manifest {_short(trial['manifest_sha256'])} "
            f"qualification {_short(trial['qualification_sha256'])} "
            f"approval {_short(trial['approval_sha256']) or 'missing'} "
            f"status {trial['status']}"
        )
    if manifest_info:
        provenance_lines.append(
            f"cell manifest {_short(manifest_info['sha256'])}"
        )
    provenance_lines.append("no recipient pooling across trials; descriptive only")
    _write_svg(
        trials,
        out_dir / "cell.svg",
        f"F3.2 Cell {actual_cell} · per-trial latency (measure cohort through drain)",
        provenance_lines,
    )
    return cell_artifact


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs-dir", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--cell", choices=("C", "D"))
    parser.add_argument("--cell-manifest", type=Path)
    parser.add_argument(
        "--require-approved",
        action="store_true",
        help="exit 1 unless every eligible trial has a valid owner approval",
    )
    args = parser.parse_args(argv)
    try:
        cell = aggregate(
            args.runs_dir,
            args.out,
            cell=args.cell,
            cell_manifest_path=args.cell_manifest,
        )
    except (AggregateError, analyze.AnalysisError) as error:
        print(f"aggregate error: {error}", file=sys.stderr)
        return 2
    for trial in cell["per_trial"]:
        print(
            f"{trial['run_id']}: rep={trial['rep']} seed={trial['seed']} "
            f"kind={trial['run_kind']} status={trial['status']} "
            f"approval={trial['approval_status']} accepted={trial['accepted']} "
            f"p99={trial['p99_ns']}"
        )
    print(
        f"cell {cell['cell']}: accepted={cell['acceptance']['accepted']} "
        f"({len(cell['acceptance']['accepted_run_ids'])}/"
        f"{len(cell['acceptance']['eligible_run_ids'])} eligible)"
    )
    if cell["acceptance"]["reasons"]:
        print("acceptance blockers: " + "; ".join(cell["acceptance"]["reasons"]))
    print(f"outputs: {args.out}")
    if args.require_approved and not cell["acceptance"]["accepted"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
