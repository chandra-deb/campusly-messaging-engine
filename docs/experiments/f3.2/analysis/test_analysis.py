#!/usr/bin/env python3
"""F3.2 analysis tests: hand-computable joins and malformed/negative cases.

Run directly:
    python3 docs/experiments/f3.2/analysis/test_analysis.py

Or with discovery:
    python3 -m unittest discover -s docs/experiments/f3.2/analysis -p 'test_*.py'
"""

from __future__ import annotations

import copy
import csv
import hashlib
import json
import shutil
import tempfile
import unittest
from pathlib import Path

import aggregate_trials
import analyze

HERE = Path(__file__).resolve().parent
FIXTURE = HERE / "fixtures" / "hand-computable"
SHA256_256 = hashlib.sha256(("x" * 256).encode()).hexdigest()
SHA256_1024 = hashlib.sha256(("x" * 1024).encode()).hexdigest()
A = "00000000-0000-0000-0000-0000000000a1"
B = "00000000-0000-0000-0000-0000000000b1"
M1 = "00000000-0000-0000-0000-000000000101"
M2 = "00000000-0000-0000-0000-000000000102"
M3 = "00000000-0000-0000-0000-000000000103"
M4 = "00000000-0000-0000-0000-000000000104"
MS = 1_000_000


def read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def write_jsonl(path: Path, records: list[dict]) -> None:
    path.write_text(
        "\n".join(json.dumps(record, separators=(",", ":")) for record in records) + "\n",
        encoding="utf-8",
    )


def clone_fixture(
    tmp: str,
    name: str,
    *,
    rep: int = 0,
    seed: int = 0,
    run_kind: str = "accepted_candidate",
    p99_min: int | None = None,
) -> Path:
    destination = Path(tmp) / name
    shutil.copytree(FIXTURE, destination)
    manifest_path = destination / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["run_id"] = name
    manifest["rep"] = rep
    manifest["seed"] = seed
    manifest["run_kind"] = run_kind
    manifest["seeds"] = [seed]
    if p99_min is not None:
        manifest["analysis"]["p99_min_completions"] = p99_min
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    for relative in (
        "raw/writes.jsonl",
        "raw/recipients.jsonl",
        "raw/fetches.jsonl",
        "raw/generator-events.jsonl",
        "raw/reader-events.jsonl",
        "raw/client-resources.jsonl",
    ):
        path = destination / relative
        records = read_jsonl(path)
        for record in records:
            record["run_id"] = name
            if "rep" in record:
                record["rep"] = rep
            if relative == "raw/writes.jsonl" and "seed" in record:
                record["seed"] = seed
        write_jsonl(path, records)
    return destination


def prepare_trial(run_dir: Path) -> dict:
    return analyze.analyze(run_dir, run_dir / "analysis")


def write_approval(
    run_dir: Path,
    *,
    approver: str = "fixture-owner",
    decision: str = "accept",
    qualification_sha: str | None = None,
    criteria_sha: str | None = None,
) -> Path:
    qualification_path = run_dir / "analysis" / "qualification.json"
    qualification = json.loads(qualification_path.read_text(encoding="utf-8"))
    approval = {
        "contract": "f3.2-owner-approval/v1",
        "run_id": qualification["run_id"],
        "decision": decision,
        "approver": approver,
        "approved_utc": "2026-12-07T12:00:00Z",
        "qualification_sha256": qualification_sha
        or hashlib.sha256(qualification_path.read_bytes()).hexdigest(),
        "criteria_sha256": criteria_sha or qualification["criteria_sha256"],
        "notes": "fixture owner approval",
    }
    path = run_dir / "approval.json"
    path.write_text(json.dumps(approval, indent=2) + "\n", encoding="utf-8")
    return path


def recipient_rows(out_dir: Path) -> list[dict[str, str]]:
    with (out_dir / "recipients.csv").open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


class HandComputableFixtureTest(unittest.TestCase):
    def test_summary_is_hand_computable(self) -> None:
        summary = analyze.analyze(FIXTURE)
        counts = summary["counts"]
        self.assertEqual(counts["offers"], 4)
        self.assertEqual(counts["sent"], 4)
        self.assertEqual(counts["failed"], 0)
        self.assertEqual(counts["skipped"], 0)
        self.assertEqual(counts["distinct_bodies"], 4)
        self.assertEqual(counts["expected_recipients"], 6)
        self.assertEqual(counts["expected_measure"], 3)
        self.assertEqual(counts["verified_recipients"], 6)
        self.assertEqual(counts["verified_measure"], 3)
        self.assertEqual(counts["measure_in_window"], 2)
        self.assertEqual(counts["measure_through_drain"], 3)
        self.assertEqual(counts["measure_unverified"], 0)
        self.assertEqual(counts["missing"], 0)
        self.assertEqual(counts["duplicate"], 0)
        self.assertEqual(counts["extra"], 0)
        self.assertEqual(counts["identity_mismatch"], 0)
        self.assertEqual(counts["body_mismatch"], 0)
        self.assertEqual(counts["after_drain"], 0)
        self.assertEqual(counts["fetch_attempts"], 6)
        self.assertEqual(counts["fetch_errors"], 0)
        self.assertEqual(counts["fetch_missing"], 0)
        self.assertEqual(counts["fetch_mismatch"], 0)
        self.assertEqual(counts["canonical_messages"], 4)
        self.assertEqual(counts["canonical_missing"], 0)
        self.assertEqual(counts["canonical_unacked"], 0)
        self.assertEqual(counts["canonical_mismatch"], 0)

        latency = summary["latency"]["measure_through_drain"]
        self.assertEqual(latency["count"], 3)
        self.assertEqual(latency["p50"], 250 * MS)
        self.assertEqual(latency["p95"], 800 * MS)
        self.assertEqual(latency["p99"], 800 * MS)
        self.assertFalse(latency["underpowered"])
        self.assertTrue(latency["tail"]["p99_is_max"])
        self.assertTrue(latency["tail"]["small_tail"])
        self.assertEqual(latency["tail"]["top10_ns"][0], 800 * MS)

        in_window = summary["latency"]["measure_in_window"]
        self.assertEqual(in_window["count"], 2)
        self.assertEqual(in_window["p50"], 150 * MS)
        self.assertEqual(in_window["p99"], 250 * MS)
        self.assertTrue(in_window["underpowered"])

        all_window = summary["rates"]["delivery"]["all_apply_in_window_per_expected"]
        self.assertEqual(all_window["numerator"], 2)
        self.assertEqual(all_window["denominator"], 6)
        self.assertAlmostEqual(all_window["value"], 1 / 3)

        per_message = summary["per_message"]
        self.assertEqual(per_message["count"], 2)
        self.assertEqual(per_message["measure_messages"], 2)
        self.assertEqual(per_message["incomplete"], 0)
        self.assertEqual(per_message["scheduled_to_all_ns"]["p50"], 250 * MS)
        self.assertEqual(per_message["scheduled_to_all_ns"]["p99"], 800 * MS)
        self.assertTrue(per_message["scheduled_to_all_ns"]["underpowered"])
        self.assertTrue(per_message["p99_exploratory"])

        self.assertEqual(summary["by_room"][A]["p50"], 150 * MS)
        self.assertEqual(summary["by_room"][B]["p99"], 800 * MS)
        self.assertEqual(summary["by_trigger"]["hint"]["p50"], 150 * MS)
        self.assertEqual(summary["by_trigger"]["recovery"]["p99"], 800 * MS)

        rates = summary["rates"]
        self.assertEqual(rates["offers"]["distinct_bodies_per_offered"]["numerator"], 4)
        self.assertEqual(rates["offers"]["distinct_bodies_per_offered"]["denominator"], 4)
        self.assertEqual(rates["delivery"]["measure_through_drain_per_cohort"]["numerator"], 3)
        self.assertEqual(rates["delivery"]["measure_through_drain_per_cohort"]["denominator"], 3)
        self.assertEqual(rates["delivery"]["measure_in_window_per_cohort"]["numerator"], 2)
        self.assertEqual(rates["delivery"]["measure_in_window_per_cohort"]["denominator"], 3)

        self.assertEqual(summary["qualification_status"], "candidate")
        self.assertTrue(summary["eligible_for_owner_approval"])
        self.assertFalse(summary["acceptance"]["accepted"])
        self.assertFalse(summary["pooling"]["recipients_pooled_across_trials"])
        for check in summary["checks"].values():
            self.assertEqual(check["status"], "pass")

    def test_outputs_are_written_and_qualification_is_not_acceptance(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "out"
            summary = analyze.analyze(FIXTURE, out)
            for relative in (
                "summary.json",
                "flags.json",
                "qualification.json",
                "recipients.csv",
                "writes.csv",
                "percentiles.csv",
                "rates.csv",
                "evidence.csv",
                "figures/latency-cdf.svg",
            ):
                self.assertTrue((out / relative).is_file(), relative)
            written = json.loads((out / "summary.json").read_text(encoding="utf-8"))
            self.assertEqual(written["counts"], summary["counts"])
            qualification = json.loads((out / "qualification.json").read_text(encoding="utf-8"))
            self.assertEqual(qualification["status"], "candidate")
            self.assertTrue(qualification["eligible_for_owner_approval"])
            self.assertNotIn("accepted", qualification)
            self.assertNotIn("approval", qualification)
            self.assertEqual(qualification["headline"]["p99_ns"], 800 * MS)
            svg = (out / "figures" / "latency-cdf.svg").read_text(encoding="utf-8")
            self.assertIn("<svg", svg)
            self.assertIn("n=3", svg)
            rows = recipient_rows(out)
            self.assertEqual(len(rows), 6)
            verified = [row for row in rows if row["verified"] == "True"]
            self.assertEqual(len(verified), 6)
            self.assertTrue(all(row["identity_ok"] == "True" for row in verified))
            self.assertTrue(all(row["body_ok"] == "True" for row in verified))


class AccountingRegressionTest(unittest.TestCase):
    def test_room_routing_formula(self) -> None:
        self.assertEqual(analyze._expected_room_index(0, 1, 2), 0)
        self.assertEqual(analyze._expected_room_index(0, 2, 2), 1)
        self.assertEqual(analyze._expected_room_index(0, 3, 2), 0)
        self.assertEqual(analyze._expected_room_index(1, 1, 2), 1)
        self.assertEqual(analyze._expected_room_index(1, 2, 2), 0)
        self.assertEqual(analyze._expected_room_index(-1, 1, 2), 1)  # nonnegative modulo

    def test_routing_mismatch_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            writes = read_jsonl(run / "raw" / "writes.jsonl")
            writes[1]["room_id"] = A
            write_jsonl(run / "raw" / "writes.jsonl", writes)
            summary = analyze.analyze(run)
            self.assertEqual(summary["flags"]["routing_mismatch"][0]["expected_room_id"], B)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_offer_gap_and_duplicate_are_reported(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            writes = read_jsonl(run / "raw" / "writes.jsonl")
            writes[3]["offer_index"] = 3
            write_jsonl(run / "raw" / "writes.jsonl", writes)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["offer_duplicate"], 1)
            self.assertEqual(summary["counts"]["offer_gap"], 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_send_done_counter_mismatch_is_reported(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            done = json.loads((run / "run" / "send.done").read_text(encoding="utf-8"))
            done["offered"] = 5
            (run / "run" / "send.done").write_text(json.dumps(done), encoding="utf-8")
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["offers"], 4)
            self.assertGreaterEqual(len(summary["flags"]["counter_mismatch"]), 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_wrong_body_is_not_a_verified_delivery(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            recipients = read_jsonl(run / "raw" / "recipients.jsonl")
            target = next(
                row for row in recipients if row["room_id"] == A and row["seq"] == 2 and row["recipient"] == "human:r1"
            )
            target["body_sha256"] = SHA256_1024
            write_jsonl(run / "raw" / "recipients.jsonl", recipients)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["body_mismatch"], 1)
            self.assertEqual(summary["counts"]["verified_measure"], 2)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_wrong_message_identity_is_not_a_verified_delivery(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            recipients = read_jsonl(run / "raw" / "recipients.jsonl")
            target = next(
                row for row in recipients if row["room_id"] == A and row["seq"] == 2 and row["recipient"] == "human:r2"
            )
            target["message_id"] = M1
            write_jsonl(run / "raw" / "recipients.jsonl", recipients)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["identity_mismatch"], 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_missing_duplicate_and_extra_recipients(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            records = read_jsonl(run / "raw" / "recipients.jsonl")
            records = [
                row
                for row in records
                if not (row["room_id"] == A and row["seq"] == 2 and row["recipient"] == "human:r2")
            ]
            duplicate = copy.deepcopy(records[0])
            extra = copy.deepcopy(records[0])
            extra["seq"] = 99
            records.extend([duplicate, extra])
            write_jsonl(run / "raw" / "recipients.jsonl", records)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["missing"], 1)
            self.assertEqual(summary["counts"]["missing_measure"], 1)
            self.assertEqual(summary["counts"]["duplicate"], 1)
            self.assertEqual(summary["counts"]["extra"], 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_canonical_missing_is_flagged(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            canonical = read_jsonl(run / "raw" / "canonical.jsonl")
            canonical = [
                row for row in canonical if not (row["room_id"] == B and row["seq"] == 2)
            ]
            write_jsonl(run / "raw" / "canonical.jsonl", canonical)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["canonical_missing"], 1)
            self.assertEqual(summary["counts"]["last_seq_mismatch"], 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_canonical_extra_and_unacked_are_distinguished(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            canonical = read_jsonl(run / "raw" / "canonical.jsonl")
            extra = {
                "room_id": A,
                "seq": 3,
                "message_id": "00000000-0000-0000-0000-000000000199",
                "body_sha256": SHA256_256,
                "body_bytes": 256,
                "client_key": "fx-99",
                "sender": "human:sender",
            }
            canonical.append(extra)
            write_jsonl(run / "raw" / "canonical.jsonl", canonical)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["canonical_extra"], 1)
            self.assertEqual(summary["qualification_status"], "rejected")

        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            writes = read_jsonl(run / "raw" / "writes.jsonl")
            writes[2]["status"] = 0
            writes[2]["ack_ns"] = None
            writes[2]["error"] = "timeout"
            write_jsonl(run / "raw" / "writes.jsonl", writes)
            done = json.loads((run / "run" / "send.done").read_text(encoding="utf-8"))
            done["sent"] = 3
            done["failed"] = 1
            (run / "run" / "send.done").write_text(json.dumps(done), encoding="utf-8")
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["canonical_unacked"], 1)
            self.assertEqual(summary["counts"]["sent"], 3)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_canonical_body_mismatch_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            canonical = read_jsonl(run / "raw" / "canonical.jsonl")
            target = next(row for row in canonical if row["room_id"] == A and row["seq"] == 2)
            target["body_sha256"] = SHA256_1024
            write_jsonl(run / "raw" / "canonical.jsonl", canonical)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["canonical_mismatch"], 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_arrival_after_drain_is_excluded(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            recipients = read_jsonl(run / "raw" / "recipients.jsonl")
            target = next(
                row for row in recipients if row["room_id"] == B and row["seq"] == 2
            )
            target["applied_ns"] = 5200 * MS
            write_jsonl(run / "raw" / "recipients.jsonl", recipients)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["after_drain"], 1)
            self.assertEqual(summary["counts"]["measure_in_window"], 2)
            self.assertEqual(summary["counts"]["measure_through_drain"], 2)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_fetch_coverage_and_count_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            fetches = read_jsonl(run / "raw" / "fetches.jsonl")
            fetches = [
                row
                for row in fetches
                if not (row["room_id"] == A and row["seq"] == 2 and row["recipient"] == "human:r1")
            ]
            write_jsonl(run / "raw" / "fetches.jsonl", fetches)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["fetch_missing"], 1)
            self.assertEqual(summary["counts"]["fetch_mismatch"], 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_fetch_window_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            fetches = read_jsonl(run / "raw" / "fetches.jsonl")
            target = next(
                row for row in fetches if row["room_id"] == A and row["seq"] == 2 and row["recipient"] == "human:r1"
            )
            target["end_ns"] = 2600 * MS
            write_jsonl(run / "raw" / "fetches.jsonl", fetches)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["fetch_window_mismatch"], 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_generator_runtime_error_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            events = read_jsonl(run / "raw" / "generator-events.jsonl")
            events.append(
                {
                    "v": 1,
                    "type": "event",
                    "run_id": "trial",
                    "rep": 0,
                    "t_ns": 3000 * MS,
                    "event": "send_error",
                    "detail": {"error": "timeout"},
                }
            )
            write_jsonl(run / "raw" / "generator-events.jsonl", events)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["runtime_errors"], 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_run_start_window_mismatch_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            events = read_jsonl(run / "raw" / "generator-events.jsonl")
            events[0]["detail"]["start_ns"] = 999 * MS
            write_jsonl(run / "raw" / "generator-events.jsonl", events)
            summary = analyze.analyze(run)
            self.assertGreaterEqual(
                len(summary["flags"]["window_mismatch"]), 1
            )
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_fetch_after_reader_failure_is_counted_once(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            events = read_jsonl(run / "raw" / "reader-events.jsonl")
            events.append(
                {
                    "v": 1,
                    "type": "event",
                    "run_id": "trial",
                    "rep": 0,
                    "t_ns": 2600 * MS,
                    "event": "reader_socket_error",
                    "detail": {"reader": "human:r1", "error": "read"},
                }
            )
            write_jsonl(run / "raw" / "reader-events.jsonl", events)
            fetches = read_jsonl(run / "raw" / "fetches.jsonl")
            fetches.append(
                {
                    "v": 1,
                    "type": "fetch",
                    "run_id": "trial",
                    "rep": 0,
                    "room_id": A,
                    "seq": 2,
                    "recipient": "human:r1",
                    "attempt": 2,
                    "after": 1,
                    "start_ns": 2700 * MS,
                    "end_ns": 2750 * MS,
                    "status": 200,
                    "pages": 1,
                    "messages": 1,
                    "max_seq": 2,
                    "error": "",
                    "trigger": "recovery",
                    "applied_through": 2,
                }
            )
            write_jsonl(run / "raw" / "fetches.jsonl", fetches)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["fetch_after_reader_failure"], 1)

    def test_reader_failure_must_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            events = read_jsonl(run / "raw" / "reader-events.jsonl")
            events.append(
                {
                    "v": 1,
                    "type": "event",
                    "run_id": "trial",
                    "rep": 0,
                    "t_ns": 2600 * MS,
                    "event": "reader_socket_error",
                    "detail": {"reader": "human:r1", "error": "read"},
                }
            )
            write_jsonl(run / "raw" / "reader-events.jsonl", events)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["reader_failures"], 1)
            self.assertEqual(summary["counts"]["after_reader_failure"], 1)
            self.assertEqual(summary["counts"]["verified_measure"], 2)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_measure_skip_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            writes = read_jsonl(run / "raw" / "writes.jsonl")
            writes[2]["status"] = 0
            writes[2]["ack_ns"] = None
            writes[2]["seq"] = None
            writes[2]["message_id"] = None
            writes[2]["send_start_ns"] = 0
            writes[2]["error"] = "in_flight_limit"
            write_jsonl(run / "raw" / "writes.jsonl", writes)
            done = json.loads((run / "run" / "send.done").read_text(encoding="utf-8"))
            done["sent"] = 3
            done["skipped"] = 1
            (run / "run" / "send.done").write_text(json.dumps(done), encoding="utf-8")
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["skipped_measure"], 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_underpowered_is_incomplete_not_candidate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial", p99_min=4)
            summary = analyze.analyze(run)
            self.assertTrue(summary["latency"]["measure_through_drain"]["underpowered"])
            self.assertEqual(summary["qualification_status"], "incomplete")
            self.assertFalse(summary["eligible_for_owner_approval"])

    def test_functional_and_pilot_are_not_eligible(self) -> None:
        for run_kind in ("functional", "pilot"):
            with self.subTest(run_kind=run_kind), tempfile.TemporaryDirectory() as tmp:
                run = clone_fixture(tmp, "trial", run_kind=run_kind)
                summary = analyze.analyze(run)
                self.assertEqual(summary["qualification_status"], "not_eligible")
                self.assertFalse(summary["eligible_for_owner_approval"])
                self.assertEqual(summary["claim_scope"], {
                    "functional": "functional_equivalence_only",
                    "pilot": "pilot_only_not_a_baseline",
                }[run_kind])

    def test_missing_client_resources_blocks_accepted_candidate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            (run / "raw" / "client-resources.jsonl").unlink()
            summary = analyze.analyze(run)
            self.assertEqual(summary["qualification_status"], "incomplete")

    def test_window_mismatch_and_last_seq_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            done = json.loads((run / "run" / "send.done").read_text(encoding="utf-8"))
            done["actual_end_ns"] = 4500 * MS
            done["last_seq_by_room"][B] = 3
            (run / "run" / "send.done").write_text(json.dumps(done), encoding="utf-8")
            summary = analyze.analyze(run)
            self.assertGreaterEqual(len(summary["flags"]["window_mismatch"]), 1)
            self.assertGreaterEqual(len(summary["flags"]["last_seq_mismatch"]), 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_final_ack_after_measure_end_is_not_a_window_mismatch(self) -> None:
        # internal/f3/trial.go anchors the drain cutoff to the scheduled
        # measure boundary. A scheduled offer may finish its HTTP ACK a few
        # milliseconds into the drain: actual_end_ns moves past measure_end_ns
        # while drain_cutoff_ns - measure_end_ns still equals drain_seconds.
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            done_path = run / "run" / "send.done"
            done = json.loads(done_path.read_text(encoding="utf-8"))
            done["measure_end_ns"] = 4000 * MS
            done["actual_end_ns"] = 4025 * MS  # final ACK 25 ms into the drain
            done["drain_cutoff_ns"] = 5000 * MS  # measure_end + 1 s drain
            done_path.write_text(json.dumps(done), encoding="utf-8")
            events_path = run / "raw" / "generator-events.jsonl"
            events = read_jsonl(events_path)
            for event in events:
                if event["event"] in ("measure_end", "send_done"):
                    event["detail"]["actual_end_ns"] = 4025 * MS
                    event["detail"]["drain_cutoff_ns"] = 5000 * MS
            write_jsonl(events_path, events)

            summary = analyze.analyze(run)
            self.assertEqual(summary["flags"]["window_mismatch"], [])
            self.assertEqual(summary["flags"]["drain_cutoff_mismatch"], [])
            self.assertEqual(summary["counts"]["drain_cutoff_mismatch"], 0)
            self.assertEqual(summary["qualification_status"], "candidate")

    def test_final_ack_past_drain_cutoff_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            done_path = run / "run" / "send.done"
            done = json.loads(done_path.read_text(encoding="utf-8"))
            done["measure_end_ns"] = 4000 * MS
            done["actual_end_ns"] = 5050 * MS  # past measure_end + 1 s
            done["drain_cutoff_ns"] = 5000 * MS
            done_path.write_text(json.dumps(done), encoding="utf-8")

            summary = analyze.analyze(run)
            self.assertGreaterEqual(len(summary["flags"]["drain_cutoff_mismatch"]), 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_zero_warmup_window_is_accepted_when_consistent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial", run_kind="functional")
            manifest_path = run / "manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest["workload"]["warmup_seconds"] = 0
            manifest["workload"]["measure_seconds"] = 3
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

            done_path = run / "run" / "send.done"
            done = json.loads(done_path.read_text(encoding="utf-8"))
            done["warmup_end_ns"] = done["start_ns"]
            done["measure_end_ns"] = done["start_ns"] + 3000 * MS
            done["actual_end_ns"] = done["measure_end_ns"]
            done["drain_cutoff_ns"] = done["measure_end_ns"] + 1000 * MS
            done_path.write_text(json.dumps(done), encoding="utf-8")

            writes_path = run / "raw" / "writes.jsonl"
            writes = read_jsonl(writes_path)
            for row in writes:
                row["phase"] = "measure"
            write_jsonl(writes_path, writes)

            events_path = run / "raw" / "generator-events.jsonl"
            events = read_jsonl(events_path)
            for event in events:
                if event["event"] == "run_start":
                    event["detail"]["warmup_end_ns"] = done["start_ns"]
                    event["detail"]["measure_end_ns"] = done["measure_end_ns"]
                elif event["event"] in ("measure_end", "send_done"):
                    event["detail"]["actual_end_ns"] = done["actual_end_ns"]
                    event["detail"]["drain_cutoff_ns"] = done["drain_cutoff_ns"]
            write_jsonl(events_path, events)

            summary = analyze.analyze(run)
            self.assertEqual(summary["flags"]["window_mismatch"], [])
            self.assertEqual(summary["flags"]["phase_mismatch"], [])
            self.assertEqual(summary["qualification_status"], "not_eligible")

    def test_zero_warmup_mismatch_with_nonzero_plan_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            done_path = run / "run" / "send.done"
            done = json.loads(done_path.read_text(encoding="utf-8"))
            done["warmup_end_ns"] = done["start_ns"]
            done_path.write_text(json.dumps(done), encoding="utf-8")
            summary = analyze.analyze(run)
            self.assertGreaterEqual(len(summary["flags"]["window_mismatch"]), 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_piggybacked_recovery_uses_recovery_trigger_without_hint(self) -> None:
        # 61d09ec: a body applied by a fetch that targeted another sequence is
        # a recovery, not a hint; the covering fetch may legitimately carry
        # trigger="hint" for the other sequence. Neither the trigger nor the
        # cross-target fetch may be reported as an inconsistency.
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            recipients = read_jsonl(run / "raw" / "recipients.jsonl")
            r1_seq1 = next(
                row for row in recipients
                if row["room_id"] == A and row["seq"] == 1 and row["recipient"] == "human:r1"
            )
            r1_seq1.update(
                trigger="recovery",
                hint_ns=None,
                applied_ns=2600 * MS,
            )
            r1_seq2 = next(
                row for row in recipients
                if row["room_id"] == A and row["seq"] == 2 and row["recipient"] == "human:r1"
            )
            r1_seq2["applied_ns"] = 2650 * MS
            write_jsonl(run / "raw" / "recipients.jsonl", recipients)

            fetches = [
                row for row in read_jsonl(run / "raw" / "fetches.jsonl")
                if not (row["room_id"] == A and row["recipient"] == "human:r1")
            ]
            fetches.append(
                {
                    "v": 1, "type": "fetch", "run_id": "trial", "rep": 0,
                    "room_id": A, "seq": 2, "recipient": "human:r1",
                    "attempt": 1, "after": 0,
                    "start_ns": 2500 * MS, "end_ns": 2700 * MS,
                    "status": 200, "pages": 1, "messages": 2, "max_seq": 2,
                    "error": "", "trigger": "hint", "applied_through": 2,
                }
            )
            write_jsonl(run / "raw" / "fetches.jsonl", fetches)

            summary = analyze.analyze(run)
            self.assertEqual(summary["flags"]["recipient_status_inconsistent"], [])
            self.assertEqual(summary["flags"]["fetch_mismatch"], [])
            self.assertEqual(summary["flags"]["fetch_window_mismatch"], [])
            self.assertEqual(summary["flags"]["fetch_missing"], [])
            self.assertEqual(summary["counts"]["verified_recipients"], 6)
            self.assertEqual(summary["by_trigger"]["hint"]["count"], 2)
            self.assertEqual(summary["by_trigger"]["recovery"]["count"], 1)

    def test_duplicate_canonical_is_reported(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            canonical = read_jsonl(run / "raw" / "canonical.jsonl")
            canonical.append(copy.deepcopy(canonical[0]))
            write_jsonl(run / "raw" / "canonical.jsonl", canonical)
            summary = analyze.analyze(run)
            self.assertEqual(summary["counts"]["canonical_duplicate"], 1)
            self.assertEqual(summary["qualification_status"], "rejected")

    def test_invalid_trigger_is_a_malformed_record(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            recipients = read_jsonl(run / "raw" / "recipients.jsonl")
            recipients[0]["trigger"] = "scheduled"
            write_jsonl(run / "raw" / "recipients.jsonl", recipients)
            with self.assertRaises(analyze.AnalysisError):
                analyze.analyze(run)

    def test_malformed_json_is_an_analysis_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            (run / "raw" / "writes.jsonl").write_text("{not json}\n", encoding="utf-8")
            with self.assertRaises(analyze.AnalysisError):
                analyze.analyze(run)

    def test_manifest_requires_room_id_key(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = clone_fixture(tmp, "trial")
            manifest = json.loads((run / "manifest.json").read_text(encoding="utf-8"))
            manifest["rooms"][0]["id"] = manifest["rooms"][0].pop("room_id")
            (run / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            with self.assertRaises(analyze.AnalysisError):
                analyze.analyze(run)

    def test_cli_exit_codes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "out"
            self.assertEqual(
                analyze.main(
                    ["--run-dir", str(FIXTURE), "--out", str(out), "--quiet"]
                ),
                0,
            )
            run = clone_fixture(tmp, "trial")
            (run / "raw" / "writes.jsonl").write_text("{}\n", encoding="utf-8")
            self.assertEqual(
                analyze.main(["--run-dir", str(run), "--quiet"]),
                2,
            )


class AggregatorTest(unittest.TestCase):
    def _two_trials(self, tmp: str) -> tuple[Path, Path]:
        first = clone_fixture(tmp, "trial-a", rep=0, seed=0)
        second = clone_fixture(tmp, "trial-b", rep=1, seed=2)
        prepare_trial(first)
        prepare_trial(second)
        return first, second

    def test_aggregate_requires_owner_approval(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            first, second = self._two_trials(tmp)
            cell = aggregate_trials.aggregate(Path(tmp), Path(tmp) / "cell")
            self.assertFalse(cell["acceptance"]["accepted"])
            self.assertEqual(len(cell["acceptance"]["unapproved_run_ids"]), 2)
            self.assertFalse(cell["descriptive"]["pooled_recipients"])
            for trial in cell["per_trial"]:
                self.assertEqual(trial["approval_status"], "missing")
                self.assertFalse(trial["accepted"])

    def test_one_valid_approval_does_not_accept_the_cell(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            first, second = self._two_trials(tmp)
            write_approval(first)
            cell = aggregate_trials.aggregate(Path(tmp), Path(tmp) / "cell")
            self.assertFalse(cell["acceptance"]["accepted"])
            self.assertEqual(cell["acceptance"]["accepted_run_ids"], ["trial-a"])
            self.assertEqual(cell["acceptance"]["unapproved_run_ids"], ["trial-b"])

    def test_valid_approvals_accept_the_cell_only_with_matching_hashes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            first, second = self._two_trials(tmp)
            write_approval(first)
            write_approval(second)
            cell = aggregate_trials.aggregate(Path(tmp), Path(tmp) / "cell")
            self.assertTrue(cell["acceptance"]["accepted"])
            self.assertEqual(
                sorted(cell["acceptance"]["accepted_run_ids"]),
                ["trial-a", "trial-b"],
            )
            self.assertEqual(cell["acceptance"]["reasons"], [])

    def test_tampered_approval_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            first, second = self._two_trials(tmp)
            write_approval(first)
            write_approval(second)
            approval_path = first / "approval.json"
            approval = json.loads(approval_path.read_text(encoding="utf-8"))
            approval["qualification_sha256"] = "0" * 64
            approval_path.write_text(json.dumps(approval), encoding="utf-8")
            cell = aggregate_trials.aggregate(Path(tmp), Path(tmp) / "cell")
            self.assertFalse(cell["acceptance"]["accepted"])
            self.assertIn("trial-a", cell["acceptance"]["unapproved_run_ids"])
            self.assertNotIn("trial-a", cell["acceptance"]["accepted_run_ids"])

    def test_owner_reject_decision_is_retained_and_not_accepted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            trial = clone_fixture(tmp, "trial")
            prepare_trial(trial)
            write_approval(trial, decision="reject")
            cell = aggregate_trials.aggregate(Path(tmp), Path(tmp) / "cell")
            self.assertFalse(cell["acceptance"]["accepted"])
            row = cell["per_trial"][0]
            self.assertEqual(row["approval_status"], "rejected_by_owner")
            self.assertFalse(row["accepted"])

    def test_pilot_is_retained_but_never_accepted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pilot = clone_fixture(tmp, "pilot", run_kind="pilot")
            prepare_trial(pilot)
            write_approval(pilot)
            cell = aggregate_trials.aggregate(Path(tmp), Path(tmp) / "cell")
            self.assertFalse(cell["acceptance"]["accepted"])
            self.assertEqual(cell["acceptance"]["not_eligible_run_ids"], ["pilot"])
            trial = cell["per_trial"][0]
            self.assertEqual(trial["status"], "not_eligible")
            self.assertFalse(trial["accepted"])

    def test_trial_level_aggregation_never_pools_recipients(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            first = clone_fixture(tmp, "trial-a", rep=0, seed=0)
            second = clone_fixture(tmp, "trial-b", rep=1, seed=2)
            # Make trial B's slowest completion 1000 ms instead of 800 ms.
            recipients = read_jsonl(second / "raw" / "recipients.jsonl")
            target = next(row for row in recipients if row["room_id"] == B and row["seq"] == 2)
            target["applied_ns"] = 4500 * MS
            write_jsonl(second / "raw" / "recipients.jsonl", recipients)
            fetches = read_jsonl(second / "raw" / "fetches.jsonl")
            target_fetch = next(
                row for row in fetches if row["room_id"] == B and row["seq"] == 2
            )
            target_fetch["end_ns"] = 4600 * MS
            write_jsonl(second / "raw" / "fetches.jsonl", fetches)
            readers_done = json.loads((second / "run" / "readers.done").read_text(encoding="utf-8"))
            readers_done["t_ns"] = 4600 * MS
            (second / "run" / "readers.done").write_text(json.dumps(readers_done), encoding="utf-8")
            events = read_jsonl(second / "raw" / "reader-events.jsonl")
            for event in events:
                if event.get("event") == "reader_done" and event.get("detail", {}).get("reader") == "human:r3":
                    event["t_ns"] = 4600 * MS
            write_jsonl(second / "raw" / "reader-events.jsonl", events)
            prepare_trial(first)
            prepare_trial(second)
            write_approval(first)
            write_approval(second)
            cell = aggregate_trials.aggregate(Path(tmp), Path(tmp) / "cell")
            p99_first = next(t["p99_ns"] for t in cell["per_trial"] if t["run_id"] == "trial-a")
            p99_second = next(t["p99_ns"] for t in cell["per_trial"] if t["run_id"] == "trial-b")
            self.assertEqual(p99_first, 800 * MS)
            self.assertEqual(p99_second, 1000 * MS)
            descriptive = cell["descriptive"]["all_trials"]["p99_ns"]
            self.assertEqual(descriptive["count"], 2)
            self.assertEqual(descriptive["median"], 900 * MS)
            self.assertEqual(descriptive["max"], 1000 * MS)
            self.assertFalse(cell["descriptive"]["pooled_recipients"])

    def test_telemetry_block_is_added_only_when_present(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            first, second = self._two_trials(tmp)
            analysis = first / "analysis"
            summary = {
                "run_id": "trial-a",
                "cell": "C",
                "rep": 0,
                "seed": 0,
                "provenance": {"run_id": "trial-a"},
                "roles": {
                    "api": {
                        "containers": {
                            "api": {"cpu_pct": 12.5},
                            "worker": {"cpu_pct": 3.0},
                            "ingress": {"cpu_pct": 1.5},
                        }
                    },
                    "edge": {"containers": {"edge": {"cpu_pct": 7.0}}},
                    "postgres": {"containers": {"postgres": {"cpu_pct": 20.0}}},
                    "redis": {"containers": {"redis": {"cpu_pct": 4.0}}},
                    "generator": {"containers": {"generator": {"cpu_pct": 5.0}}},
                },
                "engine": {
                    "edge": {
                        "counters_outer": {
                            "messaging_ws_broker_frames_received_total": {"delta": 6},
                            "messaging_ws_revalidations_total": {"delta": 6},
                            "messaging_ws_hints_sent_total": {"delta": 6},
                        }
                    },
                    "worker": {
                        "counters_outer": {
                            "messaging_outbox_delivered_subscribers_total": {"delta": 6}
                        },
                        "db_pool": {
                            "wait_total": {"rate_per_s": 2.0},
                            "wait_seconds_total": {"rate_per_s": 0.25},
                        },
                    },
                },
                "telemetry_checks_status": "pass",
                "gate5_status": "pass",
            }
            (analysis / "telemetry_summary.json").write_text(
                json.dumps(summary), encoding="utf-8"
            )
            checks = {
                "run_id": "trial-a",
                "status": "pass",
                "provenance": {"run_id": "trial-a"},
            }
            (analysis / "telemetry_checks.json").write_text(
                json.dumps(checks), encoding="utf-8"
            )
            gate5 = {
                "run_id": "trial-a",
                "status": "pass",
                "provenance": {"run_id": "trial-a"},
            }
            (analysis / "gate5_reconciliation.json").write_text(
                json.dumps(gate5), encoding="utf-8"
            )
            cell = aggregate_trials.aggregate(Path(tmp), Path(tmp) / "cell")
            by_run = {trial["run_id"]: trial for trial in cell["per_trial"]}
            self.assertTrue(by_run["trial-a"]["telemetry"]["present"])
            self.assertEqual(
                by_run["trial-a"]["telemetry"]["checks_status"], "pass"
            )
            self.assertEqual(by_run["trial-a"]["telemetry"]["cpu_pct"]["api"], 12.5)
            self.assertEqual(
                by_run["trial-a"]["telemetry"]["redis_broker_frames"], 6
            )
            self.assertEqual(
                by_run["trial-a"]["telemetry"]["db_pool_wait_rate_max"], 2.0
            )
            self.assertEqual(
                by_run["trial-a"]["telemetry"]["db_pool_wait_seconds_rate_max"],
                0.25,
            )
            self.assertFalse(by_run["trial-b"]["telemetry"]["present"])
            markdown = (Path(tmp) / "cell" / "cell.md").read_text(encoding="utf-8")
            self.assertIn("Companion telemetry", markdown)
            with (Path(tmp) / "cell" / "trials.csv").open(
                newline="", encoding="utf-8"
            ) as handle:
                header = next(csv.reader(handle))
            self.assertIn("telemetry_checks_status", header)
            self.assertIn("gate5_status", header)

    def test_missing_summary_is_retained_as_incomplete(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            first, second = self._two_trials(tmp)
            (second / "analysis" / "summary.json").unlink()
            cell = aggregate_trials.aggregate(Path(tmp), Path(tmp) / "cell")
            self.assertFalse(cell["acceptance"]["accepted"])
            trial = next(t for t in cell["per_trial"] if t["run_id"] == "trial-b")
            self.assertEqual(trial["status"], "incomplete")
            self.assertFalse(trial["accepted"])
            self.assertIn("analysis/summary.json missing", trial["reasons"])

    def test_require_approved_exit_code(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            first, second = self._two_trials(tmp)
            out = Path(tmp) / "cell"
            self.assertEqual(
                aggregate_trials.main(
                    [
                        "--runs-dir",
                        tmp,
                        "--out",
                        str(out),
                        "--require-approved",
                    ]
                ),
                1,
            )
            write_approval(first)
            write_approval(second)
            self.assertEqual(
                aggregate_trials.main(
                    [
                        "--runs-dir",
                        tmp,
                        "--out",
                        str(out),
                        "--require-approved",
                    ]
                ),
                0,
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
