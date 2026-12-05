#!/usr/bin/env python3
"""Verify the Python RoomSyncer parity subset against the canonical writes."""

from __future__ import annotations

import argparse
import gzip
import json
import sys
from pathlib import Path


def load_jsonl(path: Path) -> list[dict]:
    target = path if path.is_file() else Path(str(path) + ".gz")
    if not target.is_file():
        return []
    opener = gzip.open if target.suffix == ".gz" else open
    records = []
    with opener(target, "rt", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", required=True, type=Path)
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()
    run_dir = args.run_dir
    manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
    writes = load_jsonl(run_dir / "raw" / "writes.jsonl")
    parity = load_jsonl(run_dir / "raw" / "python-parity.jsonl")

    successful = {}
    for write in writes:
        status = write.get("status")
        if isinstance(status, int) and 200 <= status < 300 and write.get("seq") is not None:
            key = (write["run_id"], write["rep"], write["room_id"], write["seq"])
            successful[key] = write
    expected_seqs = {key[3] for key in successful}

    errors = []
    missing = []
    extra = []
    duplicate = []
    wrong_body = []
    seen = set()
    readers: dict[str, dict] = {}
    for record in parity:
        reader = record.get("reader")
        seq = record.get("seq")
        key = (record.get("run_id"), record.get("rep"), record.get("room_id"), seq)
        if not isinstance(seq, int) or seq < 1:
            errors.append({"reader": reader, "error": "invalid_seq"})
            continue
        readers.setdefault(reader, {"records": 0, "seqs": []})
        readers[reader]["records"] += 1
        readers[reader]["seqs"].append(seq)
        identity = (reader, seq)
        if identity in seen:
            duplicate.append({"reader": reader, "seq": seq})
            continue
        seen.add(identity)
        write = successful.get(key)
        if write is None:
            extra.append({"reader": reader, "seq": seq})
            continue
        if record.get("message_id") != write.get("message_id"):
            errors.append({"reader": reader, "seq": seq, "error": "message_id"})
        if int(record.get("body_bytes", -1)) != int(write.get("body_bytes", -2)):
            wrong_body.append({"reader": reader, "seq": seq, "error": "body_bytes"})
        expected_hash = write.get("body_sha256")
        actual_hash = record.get("text_sha256")
        if expected_hash and actual_hash and expected_hash != actual_hash:
            wrong_body.append({"reader": reader, "seq": seq, "error": "body_sha256"})

    for reader, summary in readers.items():
        observed = set(summary["seqs"])
        for seq in sorted(expected_seqs - observed):
            missing.append({"reader": reader, "seq": seq})
        for seq in sorted(observed - expected_seqs):
            extra.append({"reader": reader, "seq": seq})
        summary["missing"] = len(expected_seqs - observed)
        summary["extra"] = len(observed - expected_seqs)
        summary["duplicate"] = sum(
            1 for item in duplicate if item["reader"] == reader
        )
        summary["contiguous"] = observed == set(range(1, max(observed) + 1)) if observed else True

    result = {
        "ok": not (missing or extra or duplicate or wrong_body or errors),
        "run_id": manifest.get("run_id"),
        "writes": len(successful),
        "parity_records": len(parity),
        "readers": readers,
        "missing": missing,
        "extra": extra,
        "duplicate": duplicate,
        "wrong_body": wrong_body,
        "errors": errors,
    }
    out = args.out or (run_dir / "analysis" / "parity.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(
        f"parity: records={result['parity_records']} readers={len(readers)} "
        f"missing={len(missing)} extra={len(extra)} duplicate={len(duplicate)} "
        f"wrong_body={len(wrong_body)} ok={result['ok']}"
    )
    return 0 if result["ok"] else 2


if __name__ == "__main__":
    sys.exit(main())
