#!/usr/bin/env python3
"""Freeze F3.1 run directories into the repository evidence layout.

Copies the immutable run directories, gzips the raw JSONL, regenerates each
run checksum file, writes the two cell manifests, and reports the committed
size. It never edits a run's manifest or raw content.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RUNS = [
    "f3.1-smoke-001",
    "f3.1-pilot-a-001",
    "f3.1-pilot-a2-001",
    *[f"f3.1-baseline-{seed}" for seed in (501, 502, 503, 504, 505)],
    *[f"f3.1-b2c-{seed}" for seed in (601, 602, 603, 604, 605)],
]
CELLS = {
    "f3.1-baseline-cell": {
        "kind": "constrained-baseline",
        "prefix": "f3.1-baseline-",
        "description": "20 Go readers + 5 Python parity, 10 sends/s, Postgres on one core",
        "run_ids": [f"f3.1-baseline-{seed}" for seed in (501, 502, 503, 504, 505)],
        "notes": "One warmup-only skipped offer in rep 501; all five measure windows clean.",
    },
    "f3.1-b2c-cell": {
        "kind": "resource-sensitivity",
        "prefix": "f3.1-b2c-",
        "description": "20 Go readers + 5 Python parity, 20 sends/s, Postgres on two cores, max_in_flight 16",
        "run_ids": [f"f3.1-b2c-{seed}" for seed in (601, 602, 603, 604, 605)],
        "notes": "Postgres on cores 0,1; services on core 2; readers on core 3. Zero warmup or measure skips.",
    },
}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def gzip_raw(run_dir: Path) -> None:
    for path in sorted((run_dir / "raw").glob("*.jsonl")):
        target = Path(str(path) + ".gz")
        with path.open("rb") as source, gzip.open(target, "wb", compresslevel=9) as sink:
            shutil.copyfileobj(source, sink)
        path.unlink()


def write_checksums(directory: Path) -> None:
    lines = []
    for path in sorted(
        child
        for child in directory.rglob("*")
        if child.is_file() and child.name != "checksums.sha256"
    ):
        relative = "./" + path.relative_to(directory).as_posix()
        lines.append(f"{sha256(path)}  {relative}\n")
    (directory / "checksums.sha256").write_text("".join(lines), encoding="utf-8")


def copy_run(source_root: Path, dest_root: Path, run_id: str) -> Path:
    source = source_root / run_id
    dest = dest_root / run_id
    if not source.is_dir():
        raise SystemExit(f"missing run {source}")
    shutil.rmtree(dest, ignore_errors=True)
    shutil.copytree(source, dest)
    gzip_raw(dest)
    write_checksums(dest)
    return dest


def cell_manifest(cell_dir: Path, config: dict) -> dict:
    runs = []
    git_shas = set()
    for run_id in config["run_ids"]:
        run_dir = cell_dir.parent / run_id
        manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
        summary = json.loads((run_dir / "analysis" / "summary.json").read_text(encoding="utf-8"))
        parity = json.loads((run_dir / "analysis" / "parity.json").read_text(encoding="utf-8"))
        git_shas.add(manifest.get("git_sha", "unknown"))
        db_per_core = summary["headroom"].get("container_cpu_per_core", {}).get("db", {})
        runs.append(
            {
                "run_id": run_id,
                "manifest_sha256": sha256(run_dir / "manifest.json"),
                "seed": manifest.get("seed"),
                "rep": manifest.get("rep"),
                "rate": manifest["workload"]["offered_rate_per_second"],
                "readers": len(manifest["rooms"][0]["readers"]),
                "cpuset": manifest.get("resources", {}).get("cpuset"),
                "measure_completions": summary["counts"]["completed_measure"],
                "p99_ns": summary["latency"]["scheduled_to_body_ns"]["p99"],
                "db_per_core_mean": db_per_core.get("mean"),
                "db_per_core_max": db_per_core.get("max"),
                "parity_ok": parity.get("ok"),
                "measure_invalid": summary["headroom"].get("measure_invalid"),
            }
        )
    scripts = {
        name: sha256(ROOT / "docs" / "experiments" / "f3.1" / "analysis" / name)
        for name in ("analyze.py", "aggregate_cell.py", "test_analysis.py")
    }
    manifest = {
        "schema_version": 1,
        "cell_id": cell_dir.name,
        "kind": config["kind"],
        "description": config["description"],
        "accepted": json.loads((cell_dir / "cell.json").read_text(encoding="utf-8"))["accepted"],
        "notes": config["notes"],
        "run_git_shas": sorted(git_shas),
        "analysis_scripts_sha256": scripts,
        "runs": runs,
        "raw_retention": "gzipped JSONL; each run has its own checksums.sha256",
        "commands": {
            "analyze_one": (
                "python3 docs/experiments/f3.1/analysis/analyze.py "
                f"--run-dir docs/experiments/f3.1/runs/{config['run_ids'][0]} "
                f"--out docs/experiments/f3.1/runs/{config['run_ids'][0]}/analysis"
            ),
            "aggregate_cell": (
                "python3 docs/experiments/f3.1/analysis/aggregate_cell.py "
                f"--runs-dir docs/experiments/f3.1/runs --prefix {config['prefix']} "
                f"--out docs/experiments/f3.1/runs/{cell_dir.name}"
            ),
        },
    }
    (cell_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    write_checksums(cell_dir)
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / ".local" / "f3.1" / "runs")
    parser.add_argument(
        "--dest",
        type=Path,
        default=ROOT / "docs" / "experiments" / "f3.1" / "runs",
    )
    args = parser.parse_args()
    args.dest.mkdir(parents=True, exist_ok=True)
    for run_id in RUNS:
        dest = copy_run(args.source, args.dest, run_id)
        print(f"{run_id}: {sum(p.stat().st_size for p in dest.rglob('*') if p.is_file()) / 1024**2:.1f} MiB")
    for cell_id, config in CELLS.items():
        source_cell = args.source / cell_id
        dest_cell = args.dest / cell_id
        shutil.rmtree(dest_cell, ignore_errors=True)
        dest_cell.mkdir(parents=True)
        for name in ("cell.json", "cell.md", "cell.svg"):
            shutil.copy2(source_cell / name, dest_cell / name)
        manifest = cell_manifest(dest_cell, config)
        print(f"{cell_id}: accepted={manifest['accepted']} runs={len(manifest['runs'])}")
    total = sum(p.stat().st_size for p in args.dest.rglob("*") if p.is_file())
    print(f"total committed evidence size: {total / 1024**2:.1f} MiB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
