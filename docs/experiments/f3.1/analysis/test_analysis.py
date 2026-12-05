#!/usr/bin/env python3
"""Tests for the F3.1 analysis, including deleted and duplicated records.

Run directly:
    python3 docs/experiments/f3.1/analysis/test_analysis.py
"""

from __future__ import annotations

import csv
import json
import shutil
import tempfile
import unittest
from pathlib import Path

import analyze

HERE = Path(__file__).resolve().parent
FIXTURE = HERE / "fixtures" / "hand-computable"


def copy_fixture(tmp: str) -> Path:
    destination = Path(tmp) / "fixture"
    shutil.copytree(FIXTURE, destination)
    return destination


def read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def write_jsonl(path: Path, records: list[dict]) -> None:
    path.write_text(
        "\n".join(json.dumps(record, separators=(",", ":")) for record in records) + "\n",
        encoding="utf-8",
    )


def recipient_rows(out_dir: Path) -> list[dict[str, str]]:
    with (out_dir / "recipients.csv").open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


class HandComputableFixtureTest(unittest.TestCase):
    def test_summary_is_hand_computable(self) -> None:
        summary = analyze.analyze(FIXTURE)
        counts = summary["counts"]
        self.assertEqual(counts["writes"], 2)
        self.assertEqual(counts["writes_sent"], 2)
        self.assertEqual(counts["writes_skipped"], 0)
        self.assertEqual(counts["writes_skipped_warmup"], 0)
        self.assertEqual(counts["writes_skipped_measure"], 0)
        self.assertEqual(counts["writes_http_failed"], 0)
        self.assertEqual(counts["writes_failed"], 0)
        self.assertEqual(counts["expected_recipients"], 4)
        self.assertEqual(counts["expected_measure"], 4)
        self.assertEqual(counts["completed"], 4)
        self.assertEqual(counts["completed_measure"], 4)
        self.assertEqual(counts["warmup_completed"], 0)
        self.assertEqual(counts["missing"], 0)
        self.assertEqual(counts["missing_measure"], 0)
        self.assertEqual(counts["duplicate"], 0)
        self.assertEqual(counts["extra"], 0)
        self.assertEqual(counts["errors"], 0)
        self.assertEqual(counts["fetch_attempts"], 5)
        self.assertEqual(counts["missing_fetch"], 1)
        self.assertEqual(counts["hint_before_ack"], 2)
        self.assertEqual(counts["fetch_errors"], 0)
        self.assertEqual(counts["fetch_mismatch"], 0)

        scheduled = summary["latency"]["scheduled_to_body_ns"]
        self.assertEqual(scheduled["count"], 4)
        self.assertEqual(scheduled["min"], 9)
        self.assertEqual(scheduled["p50"], 11)
        self.assertEqual(scheduled["p95"], 25)
        self.assertEqual(scheduled["p99"], 25)
        self.assertEqual(scheduled["max"], 25)
        self.assertFalse(scheduled["underpowered"])

        actual = summary["latency"]["actual_to_body_ns"]
        self.assertEqual(actual["count"], 4)
        self.assertEqual(actual["min"], 8)
        self.assertEqual(actual["p50"], 10)
        self.assertEqual(actual["p95"], 24)
        self.assertEqual(actual["p99"], 24)
        self.assertEqual(actual["max"], 24)

        hint_body = summary["latency"]["hint_to_body_ns"]
        self.assertEqual(hint_body["count"], 4)
        self.assertEqual(hint_body["p50"], 4)
        self.assertEqual(hint_body["p95"], 5)

        hint_latency = summary["latency"]["hint_latency_ns"]
        self.assertEqual(hint_latency["count"], 4)
        self.assertEqual(hint_latency["p50"], 5)
        self.assertEqual(hint_latency["p95"], 21)

        per_message = summary["per_message"]
        self.assertEqual(per_message["count"], 2)
        self.assertEqual(per_message["incomplete"], 0)
        all_recipients = per_message["scheduled_to_all_ns"]
        self.assertEqual(all_recipients["p50"], 16)
        self.assertEqual(all_recipients["p95"], 25)
        self.assertEqual(all_recipients["p99"], 25)
        self.assertTrue(all_recipients["underpowered"])
        self.assertTrue(per_message["p99_exploratory"])

        payload_256 = summary["by_payload"]["256"]
        self.assertEqual(payload_256["count"], 2)
        self.assertEqual(payload_256["p50"], 9)
        self.assertEqual(payload_256["p95"], 16)

        payload_1024 = summary["by_payload"]["1024"]
        self.assertEqual(payload_1024["count"], 2)
        self.assertEqual(payload_1024["p50"], 11)
        self.assertEqual(payload_1024["p95"], 25)

        before_ack = summary["by_hint_before_ack"]["true"]
        self.assertEqual(before_ack["count"], 2)
        self.assertEqual(before_ack["p50"], 9)
        self.assertEqual(before_ack["p95"], 11)

        after_ack = summary["by_hint_before_ack"]["false"]
        self.assertEqual(after_ack["count"], 2)
        self.assertEqual(after_ack["p50"], 16)
        self.assertEqual(after_ack["p95"], 25)

        rep = summary["by_rep"]["0"]
        self.assertEqual(rep["completed"], 4)
        self.assertEqual(rep["scheduled_to_body_ns"]["p50"], 11)

        bootstrap = summary["bootstrap"]["per_recipient_p99_ns"]
        self.assertIsNotNone(bootstrap)
        self.assertLessEqual(bootstrap["low"], 25)
        self.assertGreaterEqual(bootstrap["high"], 25)

        headroom = summary["headroom"]
        self.assertFalse(headroom["invalid"])
        self.assertFalse(headroom["measure_invalid"])
        self.assertEqual(headroom["skipped"], 0)
        self.assertEqual(headroom["generator_lag_ns"]["p99"], 1)

    def test_outputs_are_written(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "out"
            summary = analyze.analyze(FIXTURE, out)
            for relative in (
                "summary.json",
                "flags.json",
                "recipients.csv",
                "writes.csv",
                "percentiles.csv",
                "figures/latency-cdf.svg",
            ):
                self.assertTrue((out / relative).is_file(), relative)
            written = json.loads((out / "summary.json").read_text(encoding="utf-8"))
            self.assertEqual(written["run_id"], "fixture-hand-computable")
            self.assertEqual(written["counts"], summary["counts"])
            svg = (out / "figures" / "latency-cdf.svg").read_text(encoding="utf-8")
            self.assertIn("<svg", svg)
            self.assertIn("n=4", svg)

    def test_per_message_bootstrap_uses_slowest_recipient_per_message(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            manifest_path = run / "manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            readers = [f"human:r{index}" for index in range(20)]
            manifest["rooms"][0]["readers"] = readers
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            write = read_jsonl(run / "writes.jsonl")[0]
            recipient = read_jsonl(run / "recipients.jsonl")[0]
            write_jsonl(run / "writes.jsonl", [
                {**write, "seq": seq, "client_key": f"fixture-{seq}", "recipients": len(readers)}
                for seq in range(1, 101)
            ])
            write_jsonl(run / "recipients.jsonl", [
                {**recipient, "seq": seq, "recipient": reader, "hint_ns": None, "fetch_count": 0,
                 "applied_ns": 1100 if seq > 95 and reader == readers[0] else 1010}
                for seq in range(1, 101) for reader in readers
            ])
            (run / "fetches.jsonl").unlink()
            summary = analyze.analyze(run)
            point = summary["per_message"]["scheduled_to_all_ns"]["p99"]
            message_ci = summary["bootstrap"]["per_message_p99_ns"]
            recipient_ci = summary["bootstrap"]["per_recipient_p99_ns"]
            self.assertEqual(point, 100)
            self.assertLessEqual(message_ci["low"], point)
            self.assertGreaterEqual(message_ci["high"], point)
            self.assertNotEqual(message_ci, recipient_ci)

    def test_one_request_is_joined_to_target_and_piggybacked_completion(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            fetches = read_jsonl(run / "fetches.jsonl")
            write_jsonl(run / "fetches.jsonl", [
                *[record for record in fetches if record["recipient"] != "human:r1"],
                {**fetches[2], "after": 0, "messages": 2, "applied_through": 2},
            ])
            recipients = read_jsonl(run / "recipients.jsonl")
            recipients[0].update(hint_ns=None, applied_ns=2025)
            write_jsonl(run / "recipients.jsonl", recipients)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["fetch_attempts"], 4)
            self.assertEqual(summary["counts"]["fetch_mismatch"], 0)
            self.assertEqual(summary["counts"]["fetch_missing"], 0)
            self.assertEqual(summary["counts"]["errors"], 0)
            self.assertEqual(summary["latency"]["hint_latency_ns"]["count"], 3)

    def test_hint_before_ack_and_missing_fetch_rows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "out"
            analyze.analyze(FIXTURE, out)
            rows = recipient_rows(out)
            before = next(
                row for row in rows if row["seq"] == "1" and row["recipient"] == "human:r1"
            )
            self.assertEqual(before["hint_before_ack"], "True")
            self.assertEqual(before["scheduled_to_body_ns"], "9")
            self.assertEqual(before["phase"], "measure")

            retried = next(
                row for row in rows if row["seq"] == "2" and row["recipient"] == "human:r2"
            )
            self.assertEqual(retried["fetch_count"], "2")
            self.assertEqual(retried["missing_fetch"], "True")
            self.assertEqual(retried["scheduled_to_body_ns"], "11")

    def test_warmup_is_excluded_from_the_headline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            writes = read_jsonl(run / "writes.jsonl")
            writes[0]["phase"] = "warmup"
            write_jsonl(run / "writes.jsonl", writes)
            summary = analyze.analyze(run)
            counts = summary["counts"]
            self.assertEqual(counts["expected_recipients"], 4)
            self.assertEqual(counts["expected_measure"], 2)
            self.assertEqual(counts["completed"], 4)
            self.assertEqual(counts["completed_measure"], 2)
            self.assertEqual(counts["warmup_completed"], 2)
            self.assertEqual(counts["missing_measure"], 0)
            self.assertEqual(summary["latency"]["scheduled_to_body_ns"]["count"], 2)
            self.assertEqual(summary["latency"]["scheduled_to_body_ns"]["p50"], 11)
            self.assertEqual(summary["per_message"]["count"], 1)
            self.assertEqual(summary["by_phase"]["warmup"]["completed"], 2)
            self.assertEqual(
                summary["by_phase"]["warmup"]["scheduled_to_body_ns"]["p50"], 9
            )

    def test_skipped_offer_invalidates_headroom(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            writes = read_jsonl(run / "writes.jsonl")
            writes[1]["status"] = 0
            writes[1]["error"] = "in_flight_limit"
            writes[1]["send_start_ns"] = 0
            write_jsonl(run / "writes.jsonl", writes)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["writes_skipped"], 1)
            self.assertEqual(summary["counts"]["writes_skipped_measure"], 1)
            self.assertTrue(summary["headroom"]["invalid"])
            self.assertTrue(summary["headroom"]["measure_invalid"])

    def test_warmup_skip_is_separate_from_measure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            writes = read_jsonl(run / "writes.jsonl")
            writes[1]["phase"] = "warmup"
            writes[1]["status"] = 0
            writes[1]["error"] = "in_flight_limit"
            writes[1]["send_start_ns"] = 0
            write_jsonl(run / "writes.jsonl", writes)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["writes_skipped"], 1)
            self.assertEqual(summary["counts"]["writes_skipped_warmup"], 1)
            self.assertEqual(summary["counts"]["writes_skipped_measure"], 0)
            self.assertTrue(summary["headroom"]["invalid"])
            self.assertFalse(summary["headroom"]["measure_invalid"])

    def test_per_core_cpu_accounting(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            manifest = json.loads((run / "manifest.json").read_text(encoding="utf-8"))
            manifest["resources"] = {
                "cpuset": {
                    "db": "0,1",
                    "api": "2",
                    "edge": "2",
                    "worker": "2",
                    "redis": "2",
                }
            }
            (run / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            (run / "raw").mkdir()
            metrics = [
                {
                    "v": 1,
                    "type": "metric",
                    "run_id": "fixture-hand-computable",
                    "rep": 0,
                    "t_ns": 1,
                    "source": "container",
                    "name": "container_cpu_percent",
                    "value": value,
                    "container": role,
                    "detail": "",
                }
                for role, value in (
                    ("db", 160),
                    ("api", 20),
                    ("edge", 30),
                    ("worker", 2),
                    ("redis", 2),
                )
            ]
            write_jsonl(run / "raw" / "metrics.jsonl", metrics)
            summary = analyze.analyze(run)
            db = summary["headroom"]["container_cpu_per_core"]["db"]
            self.assertEqual(db["cores"], 2)
            self.assertEqual(db["mean"], 80.0)
            self.assertFalse(summary["headroom"]["cpu_saturated"])

            manifest["resources"]["cpuset"]["db"] = "0"
            (run / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            summary = analyze.analyze(run)
            db = summary["headroom"]["container_cpu_per_core"]["db"]
            self.assertEqual(db["cores"], 1)
            self.assertEqual(db["mean"], 160.0)
            self.assertTrue(summary["headroom"]["cpu_saturated"])

    def test_measure_window_headroom_and_legacy_compatibility(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            base = {"v": 1, "run_id": "fixture-hand-computable", "rep": 0}
            generator_event = {
                **base, "type": "event", "t_ns": 0, "event": "run_start",
                "detail": {"warmup_end_ns": 10, "measure_end_ns": 40},
            }
            write_jsonl(run / "generator-events.jsonl", [generator_event])
            reader_event = {**generator_event, "event": "rusage", "t_ns": 50, "detail": {}}
            write_jsonl(run / "reader-events.jsonl", [reader_event])
            manifest_path = run / "manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest["host"] = {"fsync": {"median_ms": 2.0}}
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            metrics_path = run / "metrics.jsonl"

            def metric(t, source, name, value, *, container="", detail=""):
                return {**base, "type": "metric", "t_ns": t, "source": source, "name": name,
                        "value": value, "container": container, "detail": detail}

            metrics = [
                metric(t, "container", "container_cpu_percent", cpu, container="db")
                for t, cpu in ((0, 150), (10, 60), (20, 80), (40, 150))
            ] + [
                metric(15, "postgres", "pg_wait_event", 1, detail="Lock|tuple"),
                metric(15, "postgres", "pg_wait_event", 8, detail="Client|ClientRead"),
                metric(15, "postgres", "pg_wait_event", 1, detail="none|none"),
                *[metric(t, "host", name, 2) for t in (10, 30) for name in ("host_pswpin", "host_pswpout")],
            ]
            write_jsonl(metrics_path, metrics)
            legacy = analyze.analyze(run)["headroom"]
            self.assertEqual(legacy["policy"], "legacy-v1")
            self.assertTrue(legacy["measure_invalid"])
            self.assertEqual(legacy["container_cpu_per_core"]["db"]["mean"], 110.0)
            metrics.append(metric(0, "collector", "headroom_policy_v2", 1))
            write_jsonl(metrics_path, metrics)
            strict = analyze.analyze(run)["headroom"]
            self.assertEqual(strict["policy"], "measure-window-v2")
            cpu = strict["measure_window_cpu"]["container_cpu_per_core"]["db"]
            self.assertEqual(cpu["mean"], 70.0)
            self.assertEqual(cpu["max"], 80.0)
            self.assertEqual(strict["container_cpu_per_core"]["db"], cpu)
            self.assertEqual(strict["additional_checks"]["pg_non_idle_wait_fraction"], 0.10)
            self.assertFalse(strict["measure_invalid"])

            for name, replacement in (
                ("cpu", metric(15, "container", "container_cpu_percent", 150, container="db")),
                ("wait", metric(15, "postgres", "pg_wait_event", 1, detail="Lock|transactionid")),
                ("swap", metric(39, "host", "host_pswpout", 3)),
            ):
                with self.subTest(breach=name):
                    write_jsonl(metrics_path, [*metrics, replacement])
                    self.assertTrue(analyze.analyze(run)["headroom"]["measure_invalid"])

            write_jsonl(metrics_path, metrics)
            for name in ("reader_socket_error", "socket_reconnect"):
                with self.subTest(event=name):
                    write_jsonl(run / "reader-events.jsonl", [reader_event, {**reader_event, "event": name}])
                    self.assertTrue(analyze.analyze(run)["headroom"]["measure_invalid"])
            write_jsonl(run / "reader-events.jsonl", [reader_event])
            manifest["host"]["fsync"]["median_ms"] = 2.1
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            self.assertTrue(analyze.analyze(run)["headroom"]["measure_invalid"])
            for name in ("host_pswpin", "host_pswpout"):
                metrics = [record for record in metrics if record["name"] != name]
            write_jsonl(metrics_path, metrics)
            checks = analyze.analyze(run)["headroom"]["additional_checks"]
            self.assertEqual(checks["missing_telemetry"], ["swap_in_pages", "swap_out_pages"])


class NegativeRecordTest(unittest.TestCase):
    def test_deleted_recipient_is_flagged(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            records = read_jsonl(run / "recipients.jsonl")
            records = [
                record
                for record in records
                if not (record["seq"] == 1 and record["recipient"] == "human:r2")
            ]
            write_jsonl(run / "recipients.jsonl", records)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["expected_recipients"], 4)
            self.assertEqual(summary["counts"]["completed"], 3)
            self.assertEqual(summary["counts"]["missing"], 1)
            missing = summary["flags"]["missing"]
            self.assertEqual(len(missing), 1)
            self.assertEqual(missing[0]["seq"], 1)
            self.assertEqual(missing[0]["recipient"], "human:r2")

    def test_duplicated_recipient_is_flagged(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            records = read_jsonl(run / "recipients.jsonl")
            records.append(dict(records[1]))
            write_jsonl(run / "recipients.jsonl", records)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["completed"], 4)
            self.assertEqual(summary["counts"]["duplicate"], 1)
            duplicate = summary["flags"]["duplicate"]
            self.assertEqual(len(duplicate), 1)
            self.assertEqual(duplicate[0]["record_type"], "recipient")

    def test_extra_recipient_is_flagged(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            records = read_jsonl(run / "recipients.jsonl")
            extra = dict(records[0])
            extra["recipient"] = "human:r9"
            records.append(extra)
            write_jsonl(run / "recipients.jsonl", records)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["completed"], 4)
            self.assertEqual(summary["counts"]["extra"], 1)
            self.assertEqual(summary["flags"]["extra"][0]["recipient"], "human:r9")

    def test_deleted_fetch_is_a_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            records = read_jsonl(run / "fetches.jsonl")
            records = [
                record
                for record in records
                if not (record["seq"] == 1 and record["recipient"] == "human:r1")
            ]
            write_jsonl(run / "fetches.jsonl", records)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["fetch_mismatch"], 1)
            self.assertEqual(summary["counts"]["fetch_missing"], 1)
            self.assertEqual(summary["counts"]["fetch_attempts"], 4)

    def test_non_200_fetch_is_flagged(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            records = read_jsonl(run / "fetches.jsonl")
            records[0]["status"] = 500
            write_jsonl(run / "fetches.jsonl", records)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["fetch_errors"], 1)
            self.assertEqual(len(summary["flags"]["fetch_errors"]), 1)

    def test_malformed_record_is_an_analysis_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = copy_fixture(tmp)
            (run / "writes.jsonl").write_text("{not json}\n", encoding="utf-8")
            with self.assertRaises(analyze.AnalysisError):
                analyze.analyze(run)


if __name__ == "__main__":
    unittest.main(verbosity=2)
