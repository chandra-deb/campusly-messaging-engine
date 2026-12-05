#!/usr/bin/env python3
"""Run the Python RoomSyncer parity subset for one F3.1 run.

The Go readers are the primary measurement. This process runs the reference
SDK against five dedicated room members on the same edge, records every message
it applies, and writes a separate raw file for the parity check. It does not
feed the headline latency table.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk/python"))
from messaging import Client, MessagingError, RoomSyncer, SyncGapError, WebSocketError  # noqa: E402


def read_send_done(run_dir: Path) -> dict | None:
    try:
        return json.loads((run_dir / "run" / "send.done").read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--run-dir", required=True, type=Path)
    parser.add_argument("--stop-file", type=Path, default=None)
    parser.add_argument("--ready-file", type=Path, default=None)
    parser.add_argument("--done-file", type=Path, default=None)
    args = parser.parse_args()

    config = json.loads(args.config.read_text(encoding="utf-8"))
    manifest = json.loads((args.run_dir / "manifest.json").read_text(encoding="utf-8"))
    run_id = manifest["run_id"]
    rep = manifest.get("rep", 0)
    room_id = manifest["rooms"][0]["id"]
    parity_readers = config.get("parity_readers") or []
    drain = int(config.get("workload", {}).get("drain_seconds", 10))

    stop_file = args.stop_file or (args.run_dir / "run" / "python.stop")
    ready_file = args.ready_file or (args.run_dir / "run" / "python.ready")
    done_file = args.done_file or (args.run_dir / "run" / "python.done")
    records_path = args.run_dir / "raw" / "python-parity.jsonl"
    records: list[dict] = []
    errors: list[str] = []
    record_lock = threading.Lock()

    def record_message(reader_id: str, message: dict) -> None:
        text = message.get("text", "")
        if not isinstance(text, str):
            raise SyncGapError("message text is not a string")
        encoded = text.encode("utf-8")
        record = {
            "v": 1,
            "type": "python_parity",
            "run_id": run_id,
            "rep": rep,
            "room_id": room_id,
            "reader": reader_id,
            "seq": message.get("seq"),
            "message_id": message.get("id"),
            "applied_ns": time.monotonic_ns(),
            "body_bytes": len(encoded),
            "text_sha256": hashlib.sha256(encoded).hexdigest(),
        }
        with record_lock:
            records.append(record)

    if not parity_readers:
        ready_file.write_text(
            json.dumps({"count": 0, "expected": 0, "t_ns": time.monotonic_ns()}) + "\n",
            encoding="utf-8",
        )
        done_file.write_text(
            json.dumps({"completed": 0, "expected": 0, "errors": [], "t_ns": time.monotonic_ns()})
            + "\n",
            encoding="utf-8",
        )
        records_path.write_text("", encoding="utf-8")
        return 0

    syncers = []
    failures: dict[str, str] = {}
    for reader in parity_readers:
        reader_id = reader["id"]
        try:
            client = Client(config["api_base"], lambda token=reader["token"]: token)
            syncer = RoomSyncer(
                client,
                config["edge_ws_url"],
                room_id,
                cursor=0,
                page_limit=100,
                on_message=lambda message, rid=reader_id: record_message(rid, message),
                timeout=10.0,
                max_empty_retries=5,
            )
            syncer.start()
            syncers.append((reader_id, syncer))
        except (MessagingError, WebSocketError, SyncGapError, OSError, TimeoutError) as error:
            failures[reader_id] = type(error).__name__
            errors.append(f"{reader_id}:{type(error).__name__}")

    ready_file.write_text(
        json.dumps(
            {
                "count": len(syncers),
                "expected": len(parity_readers),
                "failures": failures,
                "t_ns": time.monotonic_ns(),
            }
        )
        + "\n",
        encoding="utf-8",
    )

    done: dict | None = None
    gap_retries: dict[str, int] = {reader_id: 0 for reader_id, _ in syncers}
    while True:
        if done is None:
            done = read_send_done(args.run_dir)
        progressed = False
        for reader_id, syncer in list(syncers):
            try:
                if syncer.max_hint_seq > syncer.cursor:
                    syncer.catch_up()
                    gap_retries[reader_id] = 0
                    progressed = True
            except SyncGapError:
                gap_retries[reader_id] += 1
                if gap_retries[reader_id] > 200:
                    failures[reader_id] = "SyncGapError"
                    errors.append(f"{reader_id}:SyncGapError")
                    syncers = [(rid, item) for rid, item in syncers if rid != reader_id]
            except (MessagingError, WebSocketError, OSError, TimeoutError) as error:
                failures[reader_id] = type(error).__name__
                errors.append(f"{reader_id}:{type(error).__name__}")
                syncers = [(rid, item) for rid, item in syncers if rid != reader_id]
        if done is not None and all(item.cursor >= done.get("last_seq", 0) for _, item in syncers):
            break
        if stop_file.exists():
            break
        if not syncers:
            break
        if not progressed:
            time.sleep(0.02)

    if done is not None:
        for reader_id, syncer in list(syncers):
            try:
                syncer.wait_for_seq(done.get("last_seq", 0), timeout=drain, reconnect=False)
            except (MessagingError, WebSocketError, SyncGapError, OSError, TimeoutError) as error:
                failures[reader_id] = type(error).__name__
                errors.append(f"{reader_id}:{type(error).__name__}")

    for _, syncer in syncers:
        try:
            syncer.close()
        except (OSError, WebSocketError):
            pass

    records.sort(key=lambda item: (str(item.get("reader")), int(item.get("seq") or 0)))
    with records_path.open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record, separators=(",", ":")) + "\n")
    done_file.write_text(
        json.dumps(
            {
                "completed": len(records),
                "expected_readers": len(parity_readers),
                "active_readers": len(syncers),
                "failures": failures,
                "t_ns": time.monotonic_ns(),
            }
        )
        + "\n",
        encoding="utf-8",
    )
    return 0 if not failures else 2


if __name__ == "__main__":
    sys.exit(main())
