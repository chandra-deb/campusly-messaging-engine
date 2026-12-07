from __future__ import annotations

import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import host_gate  # noqa: E402


def report() -> dict:
    cgroup = {
        "v2": True,
        "scope": "self",
        "errors": [],
        "cpu_max": {"quota_usec": 200000, "period_usec": 100000},
        "cpu_stat": {"nr_periods": 100, "nr_throttled": 0, "usage_usec": 1000},
        "cpu_pressure": {"some": {"avg10": 0.0}},
        "memory_pressure": {"some": {"avg10": 0.0}},
        "memory_current": 1024**3,
        "memory_max": 8 * 1024**3,
        "memory_max_present": True,
        "memory_events": {"oom": 0, "oom_kill": 0},
        "pids_current": 2,
        "pids_max": 100,
        "pids_max_present": True,
    }
    return {
        "facts": {
            "logical_cpus": 4,
            "affinity_cpus": 4,
            "memory": {"MemAvailable": 8 * 1024**3},
            "disk": {"total_bytes": 100 * 1024**3, "free_bytes": 20 * 1024**3, "used_percent": 80, "scope": "data"},
            "ulimit_nofile": [8192, 8192],
            "file_nr": {"allocated": 100, "max": 100000},
            "pressure": {
                "cpu": {"some": {"avg10": 0.0}},
                "memory": {"some": {"avg10": 0.0}},
                "io": {"some": {"avg10": 0.0}},
            },
            "cgroup_start": copy.deepcopy(cgroup),
            "cgroup_end": copy.deepcopy(cgroup),
            "fsync": {"median_ms": 1.0, "p95_ms": 2.0, "max_ms": 3.0, "scope": "fsync"},
            "docker": {"docker": "/usr/bin/docker", "server_version": "29.0", "compose": "2.0"},
        },
        "idle_baseline": {
            "seconds": 30,
            "load1_mean": 0.2,
            "load1_max": 0.3,
            "busy_percent_mean": 1.0,
            "steal_percent_mean": 0.1,
            "steal_percent_max": 0.2,
            "swap_in_pages": 0,
            "swap_out_pages": 0,
            "samples": [],
        },
        "clock": {"wall_mono_offset_drift_ns": 0},
    }


class EvaluateTest(unittest.TestCase):
    def test_clean_generator_passes_without_docker(self) -> None:
        data = report()
        data["facts"]["docker"] = None
        checks = host_gate.evaluate(data, dict(host_gate.ROLE_POLICIES["generator"]))
        statuses = {check["name"]: check["status"] for check in checks}
        self.assertEqual(host_gate._status(checks), "PASS")
        self.assertEqual(statuses["docker"], "skip")
        self.assertEqual(statuses["fsync"], "skip")

    def test_postgres_role_requires_fsync(self) -> None:
        data = report()
        data["facts"]["fsync"] = None
        checks = host_gate.evaluate(data, dict(host_gate.ROLE_POLICIES["postgres"]))
        status = {check["name"]: check["status"] for check in checks}
        self.assertEqual(status["fsync"], "fail")

    def test_cgroup_missing_warns_or_fails(self) -> None:
        data = report()
        data["facts"]["cgroup_start"] = {}
        data["facts"]["cgroup_end"] = {}
        policy = dict(host_gate.ROLE_POLICIES["api"])
        checks = host_gate.evaluate(data, policy)
        status = {check["name"]: check["status"] for check in checks}
        self.assertEqual(status["cgroup_v2"], "warn")
        policy["require_cgroup"] = True
        checks = host_gate.evaluate(data, policy)
        status = {check["name"]: check["status"] for check in checks}
        self.assertEqual(status["cgroup_v2"], "fail")

    def test_oom_throttle_limit_and_pressure_fail(self) -> None:
        data = report()
        data["facts"]["cgroup_end"]["memory_events"]["oom_kill"] = 1
        data["facts"]["cgroup_end"]["cpu_stat"]["nr_throttled"] = 100
        data["facts"]["cgroup_end"]["cpu_stat"]["nr_periods"] = 200
        data["facts"]["cgroup_end"]["memory_max"] = 512 * 1024**2
        data["facts"]["pressure"]["cpu"]["some"]["avg10"] = 50.0
        checks = host_gate.evaluate(data, dict(host_gate.ROLE_POLICIES["api"]))
        status = {check["name"]: check["status"] for check in checks}
        self.assertEqual(status["cgroup_oom"], "fail")
        self.assertEqual(status["cpu_throttle"], "fail")
        self.assertEqual(status["memory_limit"], "fail")
        self.assertEqual(status["pressure_cpu"], "fail")
        self.assertEqual(host_gate._status(checks), "FAIL")

    def test_swap_steal_load_and_system_fd_regressions(self) -> None:
        data = report()
        data["idle_baseline"]["swap_in_pages"] = 1
        data["idle_baseline"]["steal_percent_mean"] = 2.0
        data["idle_baseline"]["load1_mean"] = 10.0
        data["facts"]["file_nr"] = {"allocated": 999, "max": 1000}
        checks = host_gate.evaluate(data, dict(host_gate.ROLE_POLICIES["api"]))
        status = {check["name"]: check["status"] for check in checks}
        self.assertEqual(status["swap"], "fail")
        self.assertEqual(status["cpu_steal"], "fail")
        self.assertEqual(status["idle_load"], "fail")
        self.assertEqual(status["system_fds"], "fail")

    def test_clock_drift_and_fd_limit(self) -> None:
        data = report()
        data["clock"]["wall_mono_offset_drift_ns"] = 2_000_000_000
        data["facts"]["ulimit_nofile"] = [100, 100]
        checks = host_gate.evaluate(data, dict(host_gate.ROLE_POLICIES["api"]))
        status = {check["name"]: check["status"] for check in checks}
        self.assertEqual(status["clock"], "fail")
        self.assertEqual(status["fd_limit"], "fail")

    def test_strict_is_a_cli_decision(self) -> None:
        data = report()
        data["facts"]["memory"]["MemAvailable"] = 1.2 * 1024**3
        checks = host_gate.evaluate(data, dict(host_gate.ROLE_POLICIES["generator"]))
        self.assertEqual(host_gate._status(checks), "WARN")


class CliTest(unittest.TestCase):
    def test_gate_writes_json(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "gate.json"
            code = host_gate.main(
                [
                    "--role",
                    "generator",
                    "--clock-domain",
                    "f3.2/generator/host-a/monotonic",
                    "--seconds",
                    "1",
                    "--fsync-count",
                    "10",
                    "--no-cgroup",
                    "--docker",
                    "skip",
                    "--output",
                    str(output),
                    "--quiet",
                ]
            )
            self.assertIn(code, (0, 1))
            data = json.loads(output.read_text())
            self.assertEqual(data["type"], "host_gate")
            self.assertIn(data["status"], ("PASS", "WARN", "FAIL"))
            self.assertIn("t_mono_start_ns", data["clock"])
            self.assertNotIn("hostname", data)
            self.assertNotIn("path", data["facts"]["disk"])


if __name__ == "__main__":
    unittest.main()
