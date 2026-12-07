from __future__ import annotations

import http.server
import io
import json
import os
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stderr
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import collector  # noqa: E402
from tests.test_services import RedisServer  # noqa: E402


class Handler(http.server.BaseHTTPRequestHandler):
    body = b"# TYPE messaging_requests_total counter\nmessaging_requests_total 7\n"

    def do_GET(self) -> None:  # noqa: N802
        self.send_response(200)
        self.send_header("Content-Length", str(len(self.body)))
        self.end_headers()
        self.wfile.write(self.body)

    def log_message(self, *_args: object) -> None:
        return


def write_cgroup_unit(root: Path, name: str, usage_usec: int) -> Path:
    """Write a minimal cgroup v2 unit without the optional PSI files."""

    unit = root / name
    unit.mkdir(parents=True)
    (unit / "cpu.stat").write_text(
        f"usage_usec {usage_usec}\nuser_usec 1\nsystem_usec 2\nnr_periods 1\n"
    )
    (unit / "cpu.max").write_text("max 100000\n")
    (unit / "memory.current").write_text("1024\n")
    (unit / "memory.max").write_text("max\n")
    (unit / "memory.high").write_text("max\n")
    (unit / "memory.events").write_text("oom 0\noom_kill 0\n")
    (unit / "memory.stat").write_text("anon 1\n")
    (unit / "pids.current").write_text("1\n")
    (unit / "pids.max").write_text("10\n")
    return unit


def write_cgroup_root(base: Path) -> Path:
    root = base / "cgroup"
    root.mkdir(parents=True)
    (root / "cgroup.controllers").write_text("cpu memory pids\n")
    return root


class CollectorTest(unittest.TestCase):
    def _run(self, argv: list[str]) -> list[dict]:
        out = Path(argv[argv.index("--out") + 1])
        code = collector.main(argv)
        self.assertEqual(code, 0)
        return [json.loads(line) for line in out.read_text().splitlines()]

    def test_host_only_run_has_brackets_and_costs(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory) / "raw" / "telemetry.jsonl"
            rows = self._run(
                [
                    "--role",
                    "generator",
                    "--clock-domain",
                    "f3.2/generator/host-a/monotonic",
                    "--out",
                    str(out),
                    "--duration",
                    "0.3",
                    "--interval",
                    "0.2",
                    "--no-cgroup",
                    "--no-pg",
                    "--no-redis",
                    "--quiet",
                ]
            )
            self.assertEqual(rows[0]["type"], "sample_start")
            self.assertEqual(rows[-1]["type"], "sample_stop")
            samples = [row for row in rows if row["type"] == "sample"]
            self.assertGreaterEqual(len(samples), 1)
            for sample in samples:
                self.assertEqual(sample["clock_domain"], "f3.2/generator/host-a/monotonic")
                self.assertIn("t_mono_start_ns", sample)
                self.assertIn("t_wall_start_ns", sample)
                self.assertIn("sampling_cost_ns", sample)
                self.assertIn("source_cost_ns", sample)
                self.assertIn("procfs", sample["source_cost_ns"])
                self.assertTrue(sample["metrics"])
                self.assertFalse(any("127.0.0.1" in json.dumps(row) for row in rows))
            self.assertEqual(rows[0]["config"]["sources"]["cgroup"]["enabled"], False)
            self.assertEqual(rows[-1]["samples"], len(samples))

    def test_cgroup_fixture(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "cgroup"
            unit = root / "unit"
            (unit).mkdir(parents=True)
            (root / "cgroup.controllers").write_text("cpu memory pids\n")
            (unit / "cpu.stat").write_text("usage_usec 100\nnr_periods 1\nnr_throttled 0\n")
            (unit / "cpu.max").write_text("max 100000\n")
            (unit / "cpu.pressure").write_text("some avg10=0.1 avg60=0.1 avg300=0.1 total=1\n")
            (unit / "memory.current").write_text("1024\n")
            (unit / "memory.max").write_text("max\n")
            (unit / "memory.events").write_text("oom 0\noom_kill 0\n")
            (unit / "memory.stat").write_text("anon 1\n")
            (unit / "memory.pressure").write_text("some avg10=0.1 avg60=0.1 avg300=0.1 total=1\n")
            (unit / "pids.current").write_text("1\n")
            (unit / "pids.max").write_text("10\n")
            out = Path(directory) / "telemetry.jsonl"
            rows = self._run(
                [
                    "--role",
                    "api",
                    "--clock-domain",
                    "f3.2/api/host-a/monotonic",
                    "--out",
                    str(out),
                    "--duration",
                    "0.2",
                    "--interval",
                    "0.2",
                    "--cgroup-root",
                    str(root),
                    "--cgroup-path",
                    "unit",
                    "--no-pg",
                    "--no-redis",
                    "--quiet",
                ]
            )
            sample = [row for row in rows if row["type"] == "sample"][0]
            names = {entry["name"] for entry in sample["metrics"]}
            self.assertIn("cgroup_cpu_usage_usec_total", names)
            self.assertIn("cgroup_memory_current_bytes", names)
            self.assertIn("cgroup_pids_current", names)
            self.assertEqual(rows[0]["config"]["sources"]["cgroup"]["scope"], "explicit")
            self.assertEqual(rows[0]["config"]["sources"]["cgroup"]["v2"], True)

    def _base_argv(self, out: Path) -> list[str]:
        return [
            "--role",
            "api",
            "--clock-domain",
            "f3.2/api/host-a/monotonic",
            "--out",
            str(out),
            "--no-pg",
            "--no-redis",
            "--quiet",
        ]

    def test_cgroup_targets_label_each_container(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            root = write_cgroup_root(base)
            write_cgroup_unit(root, "api-unit", 100)
            write_cgroup_unit(root, "worker-unit", 200)
            out = base / "telemetry.jsonl"
            rows = self._run(
                self._base_argv(out)
                + [
                    "--duration",
                    "0.45",
                    "--interval",
                    "0.2",
                    "--cgroup-root",
                    str(root),
                    "--cgroup-target",
                    "api=path:api-unit",
                    "--cgroup-target",
                    "worker=path:worker-unit",
                ]
            )
            config = rows[0]["config"]["sources"]["cgroup"]
            self.assertTrue(config["enabled"])
            self.assertEqual(config["status"], "ready")
            self.assertEqual(
                [target["container"] for target in config["targets"]], ["api", "worker"]
            )
            for target in config["targets"]:
                self.assertEqual(target["scope"], "explicit")
                self.assertTrue(target["v2"])
                self.assertEqual(target["status"], "ready")
            startup_cgroup = [
                item for item in rows[0]["startup_errors"] if item["source"] == "cgroup"
            ]
            self.assertEqual(
                {item["detail"] for item in startup_cgroup},
                {"cpu.pressure", "memory.pressure"},
            )
            self.assertTrue(
                all(item["category"] == "cgroup_missing_file" for item in startup_cgroup)
            )
            samples = [row for row in rows if row["type"] == "sample"]
            self.assertGreaterEqual(len(samples), 2)
            seen: set[str] = set()
            for sample in samples:
                cgroup_metrics = [
                    entry for entry in sample["metrics"] if entry["source"] == "cgroup"
                ]
                self.assertTrue(cgroup_metrics)
                for entry in cgroup_metrics:
                    self.assertEqual(entry["labels"]["scope"], "explicit")
                    self.assertIn(entry["labels"]["container"], {"api", "worker"})
                seen.update(entry["labels"]["container"] for entry in cgroup_metrics)
                self.assertEqual(
                    [item for item in sample["errors"] if item["source"] == "cgroup"], []
                )
                self.assertIn("cgroup", sample["source_cost_ns"])
            self.assertEqual(seen, {"api", "worker"})
            usage = {
                entry["labels"]["container"]: entry["value"]
                for entry in samples[0]["metrics"]
                if entry["name"] == "cgroup_cpu_usage_usec_total"
            }
            self.assertEqual(usage, {"api": 100, "worker": 200})

    def test_cgroup_target_reports_partial_readiness(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            root = write_cgroup_root(base)
            write_cgroup_unit(root, "api-unit", 100)
            out = base / "telemetry.jsonl"
            rows = self._run(
                self._base_argv(out)
                + [
                    "--duration",
                    "0.2",
                    "--interval",
                    "0.2",
                    "--cgroup-root",
                    str(root),
                    "--cgroup-target",
                    "api=path:api-unit",
                    "--cgroup-target",
                    "ghost=path:missing-unit",
                ]
            )
            config = rows[0]["config"]["sources"]["cgroup"]
            self.assertTrue(config["enabled"])
            self.assertEqual(config["status"], "partial")
            statuses = {
                target["container"]: target["status"] for target in config["targets"]
            }
            self.assertEqual(statuses, {"api": "ready", "ghost": "error"})
            ghost = [
                target for target in config["targets"] if target["container"] == "ghost"
            ][0]
            self.assertEqual(ghost["error"], "cgroup_path_missing")
            self.assertTrue(
                any(
                    item["source"] == "cgroup" and item.get("detail") == "ghost"
                    for item in rows[0]["startup_errors"]
                )
            )
            sample = [row for row in rows if row["type"] == "sample"][0]
            containers = {
                entry["labels"]["container"]
                for entry in sample["metrics"]
                if entry["source"] == "cgroup"
            }
            self.assertEqual(containers, {"api"})

    def test_cgroup_target_all_invalid_disables_source(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            root = write_cgroup_root(base)
            out = base / "telemetry.jsonl"
            rows = self._run(
                self._base_argv(out)
                + [
                    "--duration",
                    "0.2",
                    "--interval",
                    "0.2",
                    "--cgroup-root",
                    str(root),
                    "--cgroup-target",
                    "api=path:missing-one",
                    "--cgroup-target",
                    "worker=path:missing-two",
                ]
            )
            config = rows[0]["config"]["sources"]["cgroup"]
            self.assertFalse(config["enabled"])
            self.assertEqual(config["status"], "error")
            self.assertEqual(
                [target["status"] for target in config["targets"]], ["error", "error"]
            )
            sample = [row for row in rows if row["type"] == "sample"][0]
            self.assertNotIn("cgroup", sample["source_cost_ns"])
            self.assertEqual(
                [item for item in sample["metrics"] if item["source"] == "cgroup"], []
            )

    def test_cgroup_target_validation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory) / "telemetry.jsonl"
            base = self._base_argv(out) + ["--duration", "0.2", "--interval", "0.2"]
            nine = [
                item
                for index in range(9)
                for item in ("--cgroup-target", f"c{index}=path:unit")
            ]
            cases = [
                (["--cgroup-path", "unit", "--cgroup-target", "api=path:unit"], 2),
                (["--cgroup-pid", "1", "--cgroup-target", "api=path:unit"], 2),
                (["--no-cgroup", "--cgroup-target", "api=path:unit"], 2),
                (
                    [
                        "--cgroup-target",
                        "api=path:unit",
                        "--cgroup-target",
                        "api=path:other",
                    ],
                    2,
                ),
                (["--cgroup-target", "api/host=path:unit"], 2),
                (["--cgroup-target", "api=cgroup:1"], 2),
                (["--cgroup-target", "api=pid:abc"], 2),
                (["--cgroup-target", "api=pid:0"], 2),
                (["--cgroup-target", "api=path:"], 2),
                (["--cgroup-target", "=path:unit"], 2),
                (nine, 2),
            ]
            for extra, expected in cases:
                with self.subTest(extra=extra):
                    with redirect_stderr(io.StringIO()) as captured:
                        with self.assertRaises(SystemExit) as raised:
                            collector.main(base + extra)
                    self.assertEqual(raised.exception.code, expected)
                    self.assertIn("cgroup-target", captured.getvalue())

    def test_ops_scrape(self) -> None:
        server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with tempfile.TemporaryDirectory() as directory:
                out = Path(directory) / "telemetry.jsonl"
                rows = self._run(
                    [
                        "--role",
                        "api",
                        "--clock-domain",
                        "f3.2/api/host-a/monotonic",
                        "--out",
                        str(out),
                        "--duration",
                        "0.2",
                        "--interval",
                        "0.2",
                        "--no-cgroup",
                        "--no-pg",
                        "--no-redis",
                        "--ops",
                        f"api=http://127.0.0.1:{server.server_address[1]}/metrics",
                        "--quiet",
                    ]
                )
                sample = [row for row in rows if row["type"] == "sample"][0]
                names = {entry["name"] for entry in sample["metrics"]}
                self.assertIn("messaging_requests_total", names)
                self.assertEqual(rows[0]["config"]["sources"]["ops"][0]["alias"], "api")
                self.assertNotIn("127.0.0.1", json.dumps(rows))
        finally:
            server.shutdown()
            server.server_close()

    def test_service_env_wiring(self) -> None:
        info = "connected_clients:2\r\nused_memory:1024\r\npubsub_channels:1\r\n"
        redis = RedisServer(info=info, counts={"room-a": 1})
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fake = root / "psql"
            fake.write_text(
                f"""#!{sys.executable}
import sys
sql = sys.stdin.read()
if "server_version_num" in sql:
    print("150016|0")
else:
    print("db|1|0|2|3|4|5|1|2|3|0|0|0|0|0")
    print("db_size|1024")
    print("wait|none|none|idle|client backend|2")
    print("bg|1|2|3|4|5|6|7|8|9|10")
    print("wal|1|2|3|4|5|6")
""",
                encoding="utf-8",
            )
            os.chmod(fake, 0o700)
            env_file = root / "service.env"
            env_file.write_text(
                "F3_PG_DSN=postgresql://telemetry:s3cret@127.0.0.1:5432/messaging\n"
                f"F3_REDIS_URL=redis://monitor:s3cret@127.0.0.1:{redis.port}/0\n",
                encoding="utf-8",
            )
            os.chmod(env_file, 0o600)
            rooms = root / "rooms.txt"
            rooms.write_text("room-a\n")
            out = root / "telemetry.jsonl"
            try:
                rows = self._run(
                    [
                        "--role",
                        "api",
                        "--clock-domain",
                        "f3.2/api/host-a/monotonic",
                        "--out",
                        str(out),
                        "--duration",
                        "0.2",
                        "--interval",
                        "0.2",
                        "--no-cgroup",
                        "--service-env",
                        str(env_file),
                        "--pg-psql",
                        str(fake),
                        "--rooms-file",
                        str(rooms),
                        "--quiet",
                    ]
                )
            finally:
                redis.close()
            sample = [row for row in rows if row["type"] == "sample"][0]
            names = {entry["name"] for entry in sample["metrics"]}
            self.assertIn("pg_db_xact_commit_total", names)
            self.assertIn("redis_pubsub_numsub", names)
            self.assertIn("redis_connected_clients", names)
            encoded = json.dumps(rows)
            self.assertNotIn("s3cret", encoded)
            self.assertNotIn("room-a", encoded)
            self.assertEqual(rows[0]["config"]["sources"]["pg"]["statements"], False)
            self.assertNotIn(str(env_file), encoded)

    def test_stop_file_is_bounded_and_recorded(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stop = root / "stop"
            stop.write_text("")
            out = root / "telemetry.jsonl"
            code = collector.main(
                [
                    "--role",
                    "generator",
                    "--clock-domain",
                    "f3.2/generator/host-a/monotonic",
                    "--out",
                    str(out),
                    "--stop-file",
                    str(stop),
                    "--no-cgroup",
                    "--no-pg",
                    "--no-redis",
                    "--quiet",
                ]
            )
            self.assertEqual(code, 1)
            rows = [json.loads(line) for line in out.read_text().splitlines()]
            self.assertEqual([row["type"] for row in rows], ["sample_start", "sample_stop"])
            self.assertEqual(rows[-1]["stop_reason"], "stop_file")
            self.assertEqual(rows[-1]["samples"], 0)

    def test_append_and_exclusive_output(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory) / "telemetry.jsonl"
            base = [
                "--role",
                "generator",
                "--clock-domain",
                "f3.2/generator/host-a/monotonic",
                "--out",
                str(out),
                "--duration",
                "0.2",
                "--interval",
                "0.2",
                "--no-cgroup",
                "--no-pg",
                "--no-redis",
                "--quiet",
            ]
            self._run(base)
            with redirect_stderr(io.StringIO()):
                self.assertEqual(collector.main(base), 2)
            self._run(base + ["--append"])
            types = [json.loads(line)["type"] for line in out.read_text().splitlines()]
            self.assertEqual(types.count("sample_start"), 2)
            self.assertEqual(types.count("sample_stop"), 2)


if __name__ == "__main__":
    unittest.main()
