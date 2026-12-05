#!/usr/bin/env python3
"""Aggregate F3.1 per-repetition summaries into one cell table and figure.

The cell is never built by pooling deliveries as independent samples. Each
repetition keeps its own p50/p95/p99; the cell reports median/min/max variation
across repetitions and the measure-window validity flags.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import statistics
from html import escape
from pathlib import Path

SCRIPT = "docs/experiments/f3.1/analysis/aggregate_cell.py"
CELL_TITLES = {
    "f3.1-baseline-": "F3.1 Cell A · constrained baseline",
    "f3.1-b2c-": "F3.1 Cell B · resource sensitivity",
}


def load(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def ns_to_ms(value: float | None) -> float | None:
    return None if value is None else round(value / 1e6, 3)


def summary_stats(values: list[float]) -> dict:
    ordered = sorted(value for value in values if value is not None)
    if not ordered:
        return {"count": 0, "median": None, "min": None, "max": None}
    return {
        "count": len(ordered),
        "median": statistics.median(ordered),
        "min": ordered[0],
        "max": ordered[-1],
    }


def write_svg(reps: list[dict], path: Path, title: str, provenance: list[str]) -> None:
    width, chart_height = 820, 400
    left, right, top, bottom = 70, 30, 55, 70
    plot_w = width - left - right
    plot_h = chart_height - top - bottom
    height = chart_height + 20 + 16 * len(provenance)
    values = [rep["p99_ns"] for rep in reps if rep["p99_ns"] is not None]
    y_max = max(values) * 1.08 if values else 1.0
    colors = ("#2563eb", "#059669", "#d97706")

    def y(value: float) -> float:
        return top + (1.0 - value / y_max) * plot_h

    groups = []
    for index, rep in enumerate(reps):
        group_w = plot_w / max(1, len(reps))
        base_x = left + index * group_w
        bar_w = group_w / 5.0
        for bar_index, (key, color) in enumerate(
            (("p50_ns", colors[0]), ("p95_ns", colors[1]), ("p99_ns", colors[2]))
        ):
            value = rep[key] or 0.0
            x = base_x + (bar_index + 0.5) * bar_w
            groups.append(
                f'<rect x="{x:.2f}" y="{y(value):.2f}" width="{bar_w * 0.8:.2f}" '
                f'height="{top + plot_h - y(value):.2f}" fill="{color}"/>'
            )
        groups.append(
            f'<text x="{base_x + group_w / 2:.2f}" y="{top + plot_h + 20}" '
            f'text-anchor="middle" font-family="sans-serif" font-size="11">'
            f'{rep["rep"]}</text>'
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
    )
    footer = "".join(
        f'<text x="{left}" y="{chart_height + 16 * (index + 1)}" '
        f'font-family="monospace" font-size="11" fill="#374151">{escape(line)}</text>'
        for index, line in enumerate(provenance)
    )
    svg = (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">'
        f'<rect width="100%" height="100%" fill="white"/>'
        f'<text x="{left}" y="20" font-family="sans-serif" font-size="16" '
        f'font-weight="600">{escape(title)} · scheduled send to body</text>'
        + legend
        + "".join(ticks)
        + f'<line x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}" '
        f'stroke="#111827"/>'
        + f'<line x1="{left}" y1="{top + plot_h}" x2="{left + plot_w}" '
        f'y2="{top + plot_h}" stroke="#111827"/>'
        + "".join(groups)
        + f'<text x="{left + plot_w / 2}" y="{chart_height - 20}" text-anchor="middle" '
        f'font-family="sans-serif" font-size="12">repetition (seed order)</text>'
        + f'<text x="18" y="{top + plot_h / 2}" text-anchor="middle" '
        f'font-family="sans-serif" font-size="12" transform="rotate(-90 18 {top + plot_h / 2})">'
        f'latency (ms)</text>'
        + footer
        + "</svg>\n"
    )
    path.write_text(svg, encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs-dir", required=True, type=Path)
    parser.add_argument("--prefix", default="f3.1-baseline-")
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--title", help="cell title shown above the chart")
    parser.add_argument("--cell-manifest", type=Path, help="cell manifest containing the archive provenance")
    args = parser.parse_args()

    run_dirs = sorted(
        path
        for path in args.runs_dir.iterdir()
        if path.is_dir()
        and path.name.startswith(args.prefix)
        and (path / "manifest.json").is_file()
        and (path / "analysis" / "summary.json").is_file()
    )
    if not run_dirs:
        raise SystemExit(f"no matching run directories under {args.runs_dir}")

    reps = []
    run_manifests = {}
    git_shas = set()
    for run_dir in run_dirs:
        manifest_bytes = (run_dir / "manifest.json").read_bytes()
        manifest = json.loads(manifest_bytes)
        run_manifests[manifest["run_id"]] = hashlib.sha256(manifest_bytes).hexdigest()
        if manifest.get("git_sha"):
            git_shas.add(manifest["git_sha"])
        summary = load(run_dir / "analysis" / "summary.json")
        parity_path = run_dir / "analysis" / "parity.json"
        parity = load(parity_path) if parity_path.is_file() else {}
        latency = summary["latency"]
        headroom = summary["headroom"]
        counts = summary["counts"]
        db = headroom.get("container_cpu_percent", {}).get("db", {})
        db_per_core = headroom.get("container_cpu_per_core", {}).get("db", {})
        rep = {
            "run_id": manifest["run_id"],
            "rep": manifest.get("rep"),
            "seed": manifest.get("seed"),
            "rate": manifest["workload"]["offered_rate_per_second"],
            "readers": len(manifest["rooms"][0]["readers"]),
            "parity_readers": len(manifest["rooms"][0].get("parity_readers", [])),
            "sent": counts["writes_sent"],
            "skipped": counts["writes_skipped"],
            "skipped_warmup": counts.get("writes_skipped_warmup", 0),
            "skipped_measure": counts.get("writes_skipped_measure", 0),
            "expected_measure": counts["expected_measure"],
            "completed_measure": counts["completed_measure"],
            "missing_measure": counts["missing_measure"],
            "duplicate": counts["duplicate"],
            "extra": counts["extra"],
            "errors": counts["errors"],
            "parity_ok": parity.get("ok"),
            "parity_records": parity.get("parity_records"),
            "p50_ns": latency["scheduled_to_body_ns"]["p50"],
            "p95_ns": latency["scheduled_to_body_ns"]["p95"],
            "p99_ns": latency["scheduled_to_body_ns"]["p99"],
            "hint_p50_ns": latency["hint_latency_ns"]["p50"],
            "hint_p99_ns": latency["hint_latency_ns"]["p99"],
            "body_p50_ns": latency["hint_to_body_ns"]["p50"],
            "body_p99_ns": latency["hint_to_body_ns"]["p99"],
            "db_mean": db.get("mean"),
            "db_max": db.get("max"),
            "db_cores": db_per_core.get("cores"),
            "db_per_core_mean": db_per_core.get("mean"),
            "db_per_core_max": db_per_core.get("max"),
            "lag_p99_ns": headroom["generator_lag_ns"]["p99"],
            "invalid": headroom["invalid"],
            "measure_invalid": headroom.get("measure_invalid", headroom["invalid"]),
        }
        reps.append(rep)
    reps.sort(key=lambda item: (item["seed"] if item["seed"] is not None else 0, item["run_id"]))

    provenance = ["Runs " + ", ".join(rep["run_id"] for rep in reps)]
    provenance.extend(f"Git SHA {sha}" for sha in sorted(git_shas))
    cell_path = args.cell_manifest or (
        Path(__file__).resolve().parents[1] / "cells" / f"{args.prefix}cell" / "manifest.json"
    )
    matched_manifest = False
    if cell_path.is_file():
        cell_bytes = cell_path.read_bytes()
        cell_manifest = json.loads(cell_bytes)
        expected_manifests = {run["run_id"]: run["manifest_sha256"] for run in cell_manifest["runs"]}
        if expected_manifests == run_manifests:
            matched_manifest = True
            provenance.append(f"Cell manifest SHA-256 {hashlib.sha256(cell_bytes).hexdigest()}")
            if archive_path := (cell_manifest.get("archive") or {}).get("path"):
                provenance.append(f"Archive {archive_path}")
    if not matched_manifest:
        if args.cell_manifest:
            parser.error("--cell-manifest does not match the input run manifests")
        provenance.extend(f"{run_id} manifest SHA-256 {sha}" for run_id, sha in sorted(run_manifests.items()))
    provenance.append(f"Generated by {SCRIPT}")

    measure_valid = [
        rep
        for rep in reps
        if not rep["measure_invalid"]
        and rep["missing_measure"] == 0
        and rep["duplicate"] == 0
        and rep["extra"] == 0
        and rep["errors"] == 0
        and rep["parity_ok"] is True
    ]
    cell = {
        "runs": len(reps),
        "measure_valid_runs": len(measure_valid),
        "overall_valid_runs": sum(1 for rep in reps if not rep["invalid"]),
        "accepted": len(measure_valid) == len(reps),
        "per_rep": reps,
        "p50_ns": summary_stats([rep["p50_ns"] for rep in reps]),
        "p95_ns": summary_stats([rep["p95_ns"] for rep in reps]),
        "p99_ns": summary_stats([rep["p99_ns"] for rep in reps]),
        "db_mean": summary_stats([rep["db_mean"] for rep in reps]),
        "db_max": summary_stats([rep["db_max"] for rep in reps]),
        "db_per_core_mean": summary_stats([rep["db_per_core_mean"] for rep in reps]),
        "db_per_core_max": summary_stats([rep["db_per_core_max"] for rep in reps]),
        "skipped_measure_total": sum(rep["skipped_measure"] for rep in reps),
        "skipped_warmup_total": sum(rep["skipped_warmup"] for rep in reps),
        "parity_all_ok": all(rep["parity_ok"] is True for rep in reps),
    }
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "cell.json").write_text(
        json.dumps(cell, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    lines = [
        "| rep | seed | sent | measure | p50 ms | p95 ms | p99 ms | DB cores | DB/core mean | DB/core max | measure skips | parity | measure valid |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for rep in reps:
        lines.append(
            "| {rep} | {seed} | {sent} | {measure} | {p50} | {p95} | {p99} | "
            "{db_cores} | {db_mean} | {db_max} | {skips} | {parity} | {valid} |".format(
                rep=rep["rep"],
                seed=rep["seed"],
                sent=rep["sent"],
                measure=rep["completed_measure"],
                p50=ns_to_ms(rep["p50_ns"]),
                p95=ns_to_ms(rep["p95_ns"]),
                p99=ns_to_ms(rep["p99_ns"]),
                db_cores=rep["db_cores"],
                db_mean=round(rep["db_per_core_mean"], 1) if rep["db_per_core_mean"] is not None else None,
                db_max=round(rep["db_per_core_max"], 1) if rep["db_per_core_max"] is not None else None,
                skips=rep["skipped_measure"],
                parity=rep["parity_ok"],
                valid=not rep["measure_invalid"],
            )
        )
    lines.append("")
    lines.append(
        f"measure-valid runs: {len(measure_valid)}/{len(reps)}; "
        f"warmup-only skips: {cell['skipped_warmup_total']}; "
        f"measure skips: {cell['skipped_measure_total']}; "
        f"accepted: {cell['accepted']}"
    )
    (args.out / "cell.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    title = args.title or CELL_TITLES.get(args.prefix, args.prefix.rstrip("-"))
    write_svg(reps, args.out / "cell.svg", title, provenance)
    print("\n".join(lines))
    print(f"outputs: {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
