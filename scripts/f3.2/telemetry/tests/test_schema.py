from __future__ import annotations

import json
import os
import stat
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import schema  # noqa: E402


class BracketTest(unittest.TestCase):
    def test_bracket_pairs_clocks_and_costs(self) -> None:
        bracket = schema.Bracket.open("f3.2/api/host-a/monotonic")
        bracket.close()
        fields = bracket.fields()
        self.assertEqual(fields["clock_domain"], "f3.2/api/host-a/monotonic")
        self.assertGreaterEqual(fields["t_mono_end_ns"], fields["t_mono_start_ns"])
        self.assertGreaterEqual(fields["t_wall_end_ns"], fields["t_wall_start_ns"])
        self.assertEqual(
            fields["sampling_cost_ns"],
            fields["t_mono_end_ns"] - fields["t_mono_start_ns"],
        )
        self.assertEqual(
            fields["wall_mono_offset_start_ns"],
            fields["t_wall_start_ns"] - fields["t_mono_start_ns"],
        )

    def test_invalid_clock_domain(self) -> None:
        for value in ("", "has space", "a" * 121, "-leading"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    schema.Bracket.open(value)


class LabelTest(unittest.TestCase):
    def test_metric_rejects_unknown_labels(self) -> None:
        with self.assertRaises(ValueError):
            schema.metric("host", "host_x", 1, labels={"instance": "10.0.0.1"})

    def test_sanitize_drops_unknown_and_control_values(self) -> None:
        clean, dropped = schema.sanitize_labels(
            {"role": "api", "instance": "10.0.0.1", "state": "bad\nvalue"}
        )
        self.assertEqual(clean, {"role": "api"})
        self.assertEqual(dropped, 2)

    def test_metric_rejects_nonfinite_and_bad_names(self) -> None:
        for value in (float("nan"), float("inf"), float("-inf")):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    schema.metric("host", "host_x", value)
        with self.assertRaises(ValueError):
            schema.metric("host", "bad name", 1)
        with self.assertRaises(ValueError):
            schema.metric("host", "host_x", 1, kind="summary")

    def test_metric_preserves_counter_kind_and_unit(self) -> None:
        entry = schema.metric("cgroup", "cgroup_cpu_usage_usec_total", 12, kind="counter", unit="usec")
        self.assertEqual(entry["kind"], "counter")
        self.assertEqual(entry["unit"], "usec")


class WriterTest(unittest.TestCase):
    def test_writer_envelope_and_mode(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "raw" / "telemetry.jsonl"
            bracket = schema.Bracket.open("f3.2/api/host-a/monotonic")
            bracket.close()
            record = {
                "schema": schema.SCHEMA,
                "type": "sample",
                "role": "api",
                "clock_domain": "f3.2/api/host-a/monotonic",
                "seq": 0,
                "metrics": [],
                "errors": [],
            }
            record.update(bracket.fields())
            with schema.JsonlWriter(path) as writer:
                writer.write(record)
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            rows = [json.loads(line) for line in path.read_text().splitlines()]
            self.assertEqual(rows[0]["type"], "sample")
            with self.assertRaises(ValueError):
                schema.JsonlWriter(path)

    def test_writer_rejects_bad_envelope(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "x.jsonl"
            with schema.JsonlWriter(path) as writer:
                with self.assertRaises(ValueError):
                    writer.write({"schema": "wrong", "type": "sample", "role": "api", "clock_domain": "x/y"})
                with self.assertRaises(ValueError):
                    writer.write(
                        {
                            "schema": schema.SCHEMA,
                            "type": "sample",
                            "role": "api",
                            "clock_domain": "x/y",
                            "t_mono_start_ns": 1,
                        }
                    )


class PrivateEnvTest(unittest.TestCase):
    def test_loads_mode_600(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "service.env"
            path.write_text("# comment\nF3_PG_DSN=postgresql://u:p@127.0.0.1:5432/db\n")
            os.chmod(path, 0o600)
            values, error = schema.load_private_env(path)
            self.assertIsNone(error)
            self.assertEqual(values["F3_PG_DSN"], "postgresql://u:p@127.0.0.1:5432/db")

    def test_rejects_group_or_world_readable(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "service.env"
            path.write_text("F3_PG_DSN=x\n")
            os.chmod(path, 0o644)
            values, error = schema.load_private_env(path)
            self.assertEqual(values, {})
            self.assertEqual(error, "credential_file_permissions")

    def test_missing_file_is_a_category(self) -> None:
        values, error = schema.load_private_env(Path("/nonexistent/f3.2/service.env"))
        self.assertEqual(values, {})
        self.assertEqual(error, "credential_file_missing")


class AtomicJsonTest(unittest.TestCase):
    def test_writes_mode_600_and_parent(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "host" / "gate.json"
            schema.write_json_atomic(path, {"schema": schema.SCHEMA, "status": "PASS"})
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertEqual(json.loads(path.read_text())["status"], "PASS")


if __name__ == "__main__":
    unittest.main()
