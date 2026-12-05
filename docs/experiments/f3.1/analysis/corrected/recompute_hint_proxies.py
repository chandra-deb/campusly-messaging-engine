#!/usr/bin/env python3
"""Recompute two hint-latency proxies from the verified, restored F3.1 archive."""

import argparse
from collections import defaultdict
import csv
import gzip
import json
from pathlib import Path
import sys


def load(run: Path, name: str) -> list[dict]:
    with gzip.open(run / "raw" / f"{name}.jsonl.gz", "rt", encoding="utf-8") as records:
        return [json.loads(line) for line in records]


def message_key(record: dict) -> tuple:
    return tuple(record[field] for field in ("run_id", "rep", "room_id", "seq"))


def hint_key(record: dict) -> tuple:
    return (*message_key(record)[:3], record["recipient"], record["hint_ns"])


def p50_ms(values: list[int]) -> str:
    return f"{sorted(values)[(len(values) - 1) // 2] / 1e6:.3f}" if values else ""


def proxies(run: Path) -> tuple[list[int], list[int]]:
    writes = {
        message_key(record): record
        for record in load(run, "writes")
        if record["seq"] is not None and 200 <= record["status"] < 300
    }
    completions = [
        record for record in load(run, "recipients")
        if record["status"] == "ok" and record["applied_ns"] is not None
        and record["hint_ns"] is not None and message_key(record) in writes
    ]
    groups = defaultdict(set)
    for record in completions:
        groups[hint_key(record)].add(record["seq"])

    unique, minimum = [], []
    for record in completions:
        write = writes[message_key(record)]
        if write["phase"] != "measure" or write["ack_ns"] > record["hint_ns"]:
            continue
        sequences = groups[hint_key(record)]
        latency = record["hint_ns"] - write["send_start_ns"]
        if len(sequences) == 1:
            unique.append(latency)
        if record["seq"] == min(sequences):
            minimum.append(latency)
    return unique, minimum


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs_dir", type=Path)
    args = parser.parse_args()
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(("run_id", "unique_n", "unique_p50_ms", "min_seq_n", "min_seq_p50_ms"))
    for prefix, first_seed in (("baseline", 501), ("b2c", 601)):
        for seed in range(first_seed, first_seed + 5):
            run_id = f"f3.1-{prefix}-{seed}"
            unique, minimum = proxies(args.runs_dir / run_id)
            writer.writerow((run_id, len(unique), p50_ms(unique), len(minimum), p50_ms(minimum)))


if __name__ == "__main__":
    main()
