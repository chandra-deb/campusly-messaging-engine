from __future__ import annotations

import errno
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import cgroup  # noqa: E402
import compat  # noqa: E402
import procfs  # noqa: E402


def write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


class ProcfsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        write(
            self.root / "proc/stat",
            "cpu  10 20 30 40 50 60 70 80 90 100\ncpu0 1 2 3 4 5 6 7 8 9 10\n",
        )
        write(self.root / "proc/vmstat", "pswpin 3\npswpout 4\npgmajfault 5\nbad x\n")
        write(
            self.root / "proc/meminfo",
            "MemTotal:       1000 kB\nMemAvailable:    500 kB\nSwapTotal:       200 kB\n",
        )
        write(self.root / "proc/loadavg", "0.50 0.25 0.10 1/100 123\n")
        write(self.root / "proc/uptime", "123.50 456.00\n")
        write(self.root / "proc/sys/fs/file-nr", "100 0 200\n")
        write(
            self.root / "proc/net/dev",
            "Inter-|   Receive                                                |  Transmit\n"
            " face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed\n"
            "    lo: 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16\n"
            "  eth0: 100 2 0 1 0 0 0 0 200 3 0 0 0 0 0 0\n",
        )
        write(self.root / "proc/diskstats", "8 0 sda 100 10 200 30 40 5 60 7 0 80 90\n")
        for resource, totals in (("cpu", 100), ("memory", 200), ("io", 300)):
            write(
                self.root / f"proc/pressure/{resource}",
                f"some avg10=1.00 avg60=2.00 avg300=3.00 total={totals}\n",
            )
        for name in ("eth0", "lo"):
            base = self.root / f"sys/class/net/{name}"
            base.mkdir(parents=True)
            write(base / "operstate", "up\n")
            write(base / "mtu", "1500\n")
            write(base / "speed", "1000\n")
            for key, value in (("rx_bytes", 100), ("tx_bytes", 200), ("rx_packets", 3)):
                write(base / f"statistics/{key}", f"{value}\n")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_parsers(self) -> None:
        self.assertEqual(procfs.read_cpu_times(self.root)["steal"], 80)
        self.assertEqual(procfs.read_vmstat(self.root)["pswpin"], 3)
        self.assertEqual(procfs.read_meminfo(self.root)["MemTotal"], 1000 * 1024)
        self.assertEqual(procfs.read_loadavg(self.root)["load1"], 0.5)
        self.assertEqual(procfs.read_uptime(self.root), 123.5)
        self.assertEqual(procfs.read_file_nr(self.root), {"allocated": 100, "free": 0, "max": 200})
        pressure = procfs.read_pressure(self.root, "io")
        self.assertEqual(pressure["some"]["avg10"], 1.0)
        self.assertEqual(pressure["some"]["total"], 300.0)

    def test_nics_use_aliases_and_skip_loopback(self) -> None:
        nics = procfs.read_nics(self.root)
        self.assertEqual([nic["alias"] for nic in nics], ["nic0"])
        self.assertEqual(nics[0]["name"], "eth0")
        self.assertEqual(nics[0]["stats"]["rx_bytes"], 100)
        explicit = procfs.read_nics(self.root, names=["lo"])
        self.assertEqual(explicit[0]["alias"], "nic0")
        self.assertEqual(explicit[0]["name"], "lo")

    def test_net_dev_fallback(self) -> None:
        parsed = procfs.parse_net_dev((self.root / "proc/net/dev").read_text())
        self.assertEqual(parsed["eth0"]["rx_bytes"], 100)
        self.assertEqual(parsed["eth0"]["tx_packets"], 3)

    def test_diskstats_alias(self) -> None:
        disks = procfs.read_diskstats(self.root)
        self.assertEqual(disks[0]["alias"], "disk0")
        self.assertEqual(disks[0]["stats"]["reads_completed"], 100)
        self.assertEqual(disks[0]["stats"]["sectors_written"], 60)

    def test_reuses_frozen_f31_cpu_parser(self) -> None:
        ours = procfs.read_cpu_times()
        theirs = compat.cpu_times()
        self.assertEqual(set(ours), set(theirs))
        self.assertEqual(compat.COLLECT_METRICS.CPU_FIELDS, procfs.CPU_FIELDS)
        self.assertTrue(callable(compat.HOST_QUALIFY._cpu_facts))


class CgroupTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name) / "cgroup"
        self.unit = self.root / "test"
        write(self.root / "cgroup.controllers", "cpu memory pids\n")
        write(self.unit / "cgroup.controllers", "cpu memory pids\n")
        write(
            self.unit / "cpu.stat",
            "usage_usec 1000\nuser_usec 600\nsystem_usec 400\n"
            "nr_periods 10\nnr_throttled 2\nthrottled_usec 50\n",
        )
        write(self.unit / "cpu.max", "50000 100000\n")
        write(
            self.unit / "cpu.pressure",
            "some avg10=1.00 avg60=0.50 avg300=0.20 total=10\n",
        )
        write(self.unit / "memory.current", "1048576\n")
        write(self.unit / "memory.max", "8388608\n")
        write(self.unit / "memory.high", "max\n")
        write(
            self.unit / "memory.events",
            "low 0\nhigh 1\nmax 2\noom 3\noom_kill 4\noom_group_kill 0\n",
        )
        write(
            self.unit / "memory.stat",
            "anon 10\nfile 20\npgfault 30\npgscan_direct 40\nweird 50\n",
        )
        write(
            self.unit / "memory.pressure",
            "some avg10=0.10 avg60=0.20 avg300=0.30 total=20\n",
        )
        write(self.unit / "pids.current", "3\n")
        write(self.unit / "pids.max", "100\n")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_state_and_metrics(self) -> None:
        reader = cgroup.Cgroup(root=self.root, path="test")
        state = reader.read_state()
        self.assertTrue(state["v2"])
        self.assertEqual(state["scope"], "explicit")
        self.assertEqual(state["cpu_stat"]["usage_usec"], 1000)
        self.assertEqual(state["cpu_max"]["quota_usec"], 50000)
        metrics, errors = reader.snapshot(state)
        self.assertEqual(errors, [])
        by_name = {entry["name"]: entry for entry in metrics}
        self.assertEqual(by_name["cgroup_cpu_usage_usec_total"]["kind"], "counter")
        self.assertEqual(by_name["cgroup_cpu_quota_vcpus"]["value"], 0.5)
        self.assertEqual(by_name["cgroup_memory_max_bytes"]["value"], 8388608)
        self.assertEqual(by_name["cgroup_memory_events_oom_kill_total"]["value"], 4)
        self.assertEqual(by_name["cgroup_memory_stat_anon_bytes"]["unit"], "bytes")
        self.assertEqual(by_name["cgroup_memory_stat_pgfault_total"]["kind"], "counter")
        self.assertEqual(by_name["cgroup_memory_stat_pgscan_direct_total"]["kind"], "counter")
        self.assertEqual(by_name["cgroup_memory_stat_weird_value"]["unit"], "unknown")
        self.assertEqual(by_name["cgroup_pids_current"]["value"], 3)
        self.assertTrue(all(entry["labels"] == {"scope": "explicit"} for entry in metrics))

    def test_unlimited_memory_and_missing_files(self) -> None:
        write(self.unit / "memory.max", "max\n")
        (self.unit / "pids.max").unlink()
        reader = cgroup.Cgroup(root=self.root, path="test")
        state = reader.read_state()
        self.assertIsNone(state["memory_max"])
        self.assertTrue(state["memory_max_present"])
        self.assertFalse(state["pids_max_present"])
        metrics, errors = reader.snapshot(state)
        by_name = {entry["name"]: entry for entry in metrics}
        self.assertEqual(by_name["cgroup_memory_max_bytes"]["value"], -1)
        self.assertNotIn("cgroup_pids_max", by_name)
        self.assertTrue(any(item["category"] == "cgroup_missing_file" for item in errors))

    def test_path_escape_and_missing_mount(self) -> None:
        with self.assertRaises(cgroup.CgroupError) as raised:
            cgroup.Cgroup(root=self.root, path="../test")
        self.assertEqual(raised.exception.category, "cgroup_invalid_path")
        with self.assertRaises(cgroup.CgroupError):
            cgroup.Cgroup(root=Path(self.temp.name) / "missing", path="test")

    def test_parse_cpu_max(self) -> None:
        self.assertEqual(cgroup.parse_cpu_max("max 100000"), (None, 100000))
        self.assertEqual(cgroup.parse_cpu_max("25000 100000"), (25000, 100000))
        with self.assertRaises(ValueError):
            cgroup.parse_cpu_max("0 0")

    def test_container_label_on_every_metric(self) -> None:
        reader = cgroup.Cgroup(root=self.root, path="test", container="api")
        metrics, errors = reader.snapshot()
        self.assertEqual(errors, [])
        self.assertTrue(metrics)
        for entry in metrics:
            self.assertEqual(entry["labels"], {"scope": "explicit", "container": "api"})

    def test_container_is_optional_and_validated(self) -> None:
        reader = cgroup.Cgroup(root=self.root, path="test")
        self.assertIsNone(reader.container)
        metrics, _errors = reader.snapshot()
        self.assertTrue(all(entry["labels"] == {"scope": "explicit"} for entry in metrics))
        for bad in ("", "api/host", "a" * 65, "../escape"):
            with self.subTest(container=bad):
                with self.assertRaises(cgroup.CgroupError) as raised:
                    cgroup.Cgroup(root=self.root, path="test", container=bad)
                self.assertEqual(raised.exception.category, "cgroup_invalid_container")

    def test_missing_psi_reported_once_then_skipped(self) -> None:
        (self.unit / "cpu.pressure").unlink()
        (self.unit / "memory.pressure").unlink()
        reader = cgroup.Cgroup(root=self.root, path="test")
        first = reader.read_state()
        details = sorted(
            item["detail"] for item in first["errors"] if item["category"] == "cgroup_missing_file"
        )
        self.assertEqual(details, ["cpu.pressure", "memory.pressure"])
        self.assertEqual(reader.missing_optional, {"cpu.pressure", "memory.pressure"})
        for _ in range(3):
            state = reader.read_state()
            self.assertEqual(state["errors"], [])
            metrics, errors = reader.snapshot(state)
            self.assertEqual(errors, [])
            names = {entry["name"] for entry in metrics}
            self.assertFalse(any("pressure" in name for name in names))
            self.assertIn("cgroup_cpu_usage_usec_total", names)

    def test_unsupported_psi_is_cached_like_a_missing_file(self) -> None:
        # A kernel booted with ``psi=0`` keeps the files but fails the read
        # with EOPNOTSUPP; that is just as permanent as an absent file.
        reader = cgroup.Cgroup(root=self.root, path="test")
        original_read = reader._read

        def read_with_unsupported_psi(name: str, limit: int = 256 * 1024) -> str:
            if name in ("cpu.pressure", "memory.pressure"):
                raise OSError(errno.EOPNOTSUPP, "Operation not supported")
            return original_read(name, limit)

        reader._read = read_with_unsupported_psi  # type: ignore[method-assign]
        first = reader.read_state()
        details = sorted(
            item["detail"] for item in first["errors"] if item["category"] == "cgroup_missing_file"
        )
        self.assertEqual(details, ["cpu.pressure", "memory.pressure"])
        self.assertEqual(reader.missing_optional, {"cpu.pressure", "memory.pressure"})
        for _ in range(3):
            state = reader.read_state()
            self.assertEqual(state["errors"], [])
            self.assertEqual(state["cpu_pressure"], {})
            metrics, errors = reader.snapshot(state)
            self.assertEqual(errors, [])
            self.assertFalse(any("pressure" in entry["name"] for entry in metrics))

    def test_pressure_read_error_is_not_cached(self) -> None:
        reader = cgroup.Cgroup(root=self.root, path="test")

        def read_with_io_error(name: str, limit: int = 256 * 1024) -> str:
            if name == "cpu.pressure":
                raise OSError(errno.EIO, "Input/output error")
            return (self.unit / name).read_text(encoding="utf-8")

        reader._read = read_with_io_error  # type: ignore[method-assign]
        state = reader.read_state()
        self.assertIn(
            "cpu.pressure",
            [
                item["detail"]
                for item in state["errors"]
                if item["category"] == "cgroup_read"
            ],
        )
        self.assertNotIn("cpu.pressure", reader.missing_optional)
        self.assertTrue(reader.read_state()["errors"])

    def test_missing_core_file_is_still_reported_each_tick(self) -> None:
        (self.unit / "cpu.stat").unlink()
        reader = cgroup.Cgroup(root=self.root, path="test")
        for _ in range(3):
            state = reader.read_state()
            self.assertTrue(
                any(
                    item["category"] == "cgroup_missing_file"
                    and item["detail"] == "cpu.stat"
                    for item in state["errors"]
                )
            )


if __name__ == "__main__":
    unittest.main()
