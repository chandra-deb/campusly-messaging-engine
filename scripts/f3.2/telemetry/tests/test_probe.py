from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import ssl
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import probe  # noqa: E402


def free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class TcpServer:
    def __init__(self) -> None:
        self.server = socket.socket()
        self.server.bind(("127.0.0.1", 0))
        self.server.listen(8)
        self.port = self.server.getsockname()[1]
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self) -> None:
        while True:
            try:
                connection, _ = self.server.accept()
            except OSError:
                return
            connection.close()

    def close(self) -> None:
        self.server.close()


class TlsServer:
    def __init__(self, cert: Path, key: Path, status: int = 200) -> None:
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.context.load_cert_chain(str(cert), str(key))
        reason = "OK" if status == 200 else "Declared"
        self.response = (
            f"HTTP/1.1 {status} {reason}\r\n"
            "Content-Length: 2\r\nConnection: close\r\n\r\nok"
        ).encode("ascii")
        self.server = socket.socket()
        self.server.bind(("127.0.0.1", 0))
        self.server.listen(8)
        self.port = self.server.getsockname()[1]
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self) -> None:
        while True:
            try:
                connection, _ = self.server.accept()
            except OSError:
                return
            try:
                tls = self.context.wrap_socket(connection, server_side=True)
                tls.recv(8192)
                tls.sendall(self.response)
                tls.close()
            except (OSError, ssl.SSLError):
                connection.close()

    def close(self) -> None:
        self.server.close()


def self_signed(directory: Path) -> tuple[Path, Path]:
    cert = directory / "cert.pem"
    key = directory / "key.pem"
    completed = subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        ],
        capture_output=True,
        check=False,
    )
    if completed.returncode != 0:
        raise unittest.SkipTest("openssl unavailable")
    return cert, key


class TargetTest(unittest.TestCase):
    def test_parse_tcp_and_https(self) -> None:
        tcp = probe.parse_target("pg", "tcp://10.1.2.3:5432")
        self.assertEqual((tcp.proto, tcp.port, tcp.path), ("tcp", 5432, "/"))
        https = probe.parse_target("ingress", "https://lab.example/healthz")
        self.assertEqual((https.proto, https.port, https.path), ("https", 443, "/healthz"))
        with self.assertRaises(ValueError):
            probe.parse_target("bad", "http://lab.example/")
        with self.assertRaises(ValueError):
            probe.parse_target("bad", "https://user:pass@lab.example/")
        with self.assertRaises(ValueError):
            probe.parse_target("bad", "https://lab.example/?token=x")
        with self.assertRaises(ValueError):
            probe.parse_target("bad", "tcp://lab.example:5432/path")

    def test_public_start_has_no_host(self) -> None:
        target = probe.parse_target("pg", "tcp://10.1.2.3:5432")
        self.assertNotIn("10.1.2.3", json.dumps(target.public()))


class ProbeTest(unittest.TestCase):
    def _run(self, argv: list[str]) -> list[dict]:
        out = Path(argv[argv.index("--out") + 1])
        code = probe.main(argv)
        self.assertIn(code, (0, 1))
        return [json.loads(line) for line in out.read_text().splitlines()]

    def test_tcp_probe_and_no_host_leak(self) -> None:
        server = TcpServer()
        try:
            with tempfile.TemporaryDirectory() as directory:
                out = Path(directory) / "tcp.jsonl"
                rows = self._run(
                    [
                        "--role",
                        "generator",
                        "--clock-domain",
                        "f3.2/generator/host-a/monotonic",
                        "--out",
                        str(out),
                        "--count",
                        "2",
                        "--interval",
                        "0.2",
                        "--target",
                        f"pg=tcp://127.0.0.1:{server.port}",
                        "--quiet",
                    ]
                )
                attempts = [row for row in rows if row["type"] == "probe"]
                self.assertEqual(len(attempts), 2)
                self.assertTrue(all(row["ok"] for row in attempts))
                self.assertTrue(all(row["target_alias"] == "pg" for row in attempts))
                self.assertTrue(all("connect_ns" in row["durations_ns"] for row in attempts))
                self.assertFalse(any("127.0.0.1" in json.dumps(row) for row in rows))
                self.assertFalse(any("localhost" in json.dumps(row) for row in rows))
        finally:
            server.close()

    def test_tcp_refused_is_classified(self) -> None:
        port = free_port()
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory) / "refused.jsonl"
            rows = self._run(
                [
                    "--role",
                    "generator",
                    "--clock-domain",
                    "f3.2/generator/host-a/monotonic",
                    "--out",
                    str(out),
                    "--count",
                    "1",
                    "--interval",
                    "0.2",
                    "--target",
                    f"pg=tcp://127.0.0.1:{port}",
                    "--quiet",
                ]
            )
            attempt = [row for row in rows if row["type"] == "probe"][0]
            self.assertFalse(attempt["ok"])
            self.assertEqual(attempt["error_class"], "connect_refused")
            self.assertFalse(any("127.0.0.1" in json.dumps(row) for row in rows))

    def test_certificate_validated_https(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cert, key = self_signed(root)
            server = TlsServer(cert, key)
            try:
                out = root / "https.jsonl"
                rows = self._run(
                    [
                        "--role",
                        "generator",
                        "--clock-domain",
                        "f3.2/generator/host-a/monotonic",
                        "--out",
                        str(out),
                        "--count",
                        "1",
                        "--interval",
                        "0.2",
                        "--target",
                        f"ingress=https://127.0.0.1:{server.port}/healthz",
                        "--server-name",
                        "ingress=localhost",
                        "--ca-file",
                        str(cert),
                        "--quiet",
                    ]
                )
                attempt = [row for row in rows if row["type"] == "probe"][0]
                self.assertTrue(attempt["ok"], attempt)
                self.assertTrue(attempt["tls_verified"])
                self.assertIn(attempt["tls_version"], ("TLSv1.2", "TLSv1.3"))
                self.assertEqual(attempt["http_status"], 200)
                self.assertGreater(attempt["durations_ns"]["tls_ns"], 0)
                self.assertGreater(attempt["durations_ns"]["http_ttfb_ns"], 0)
                self.assertFalse(any("127.0.0.1" in json.dumps(row) for row in rows))
            finally:
                server.close()

    def test_untrusted_certificate_fails_verification(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cert, key = self_signed(root)
            server = TlsServer(cert, key)
            try:
                out = root / "https.jsonl"
                rows = self._run(
                    [
                        "--role",
                        "generator",
                        "--clock-domain",
                        "f3.2/generator/host-a/monotonic",
                        "--out",
                        str(out),
                        "--count",
                        "1",
                        "--interval",
                        "0.2",
                        "--target",
                        f"ingress=https://127.0.0.1:{server.port}/healthz",
                        "--server-name",
                        "ingress=localhost",
                        "--quiet",
                    ]
                )
                attempt = [row for row in rows if row["type"] == "probe"][0]
                self.assertFalse(attempt["ok"])
                self.assertEqual(attempt["error_class"], "tls_verify")
                self.assertFalse(attempt["tls_verified"])
            finally:
                server.close()

    def test_allowed_status_is_ok_only_when_declared(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cert, key = self_signed(root)
            server = TlsServer(cert, key, status=404)
            try:
                base = [
                    "--role",
                    "generator",
                    "--clock-domain",
                    "f3.2/generator/host-a/monotonic",
                    "--count",
                    "1",
                    "--interval",
                    "0.2",
                    "--target",
                    f"ingress=https://127.0.0.1:{server.port}/",
                    "--server-name",
                    "ingress=localhost",
                    "--ca-file",
                    str(cert),
                    "--quiet",
                ]
                default = self._run([*base, "--out", str(root / "default.jsonl")])
                attempt = [row for row in default if row["type"] == "probe"][0]
                self.assertFalse(attempt["ok"])
                self.assertEqual(attempt["error_class"], "http_status")
                self.assertEqual(attempt["http_status"], 404)

                allowed = self._run(
                    [*base, "--out", str(root / "allowed.jsonl"), "--allow-status", "404"]
                )
                attempt = [row for row in allowed if row["type"] == "probe"][0]
                self.assertTrue(attempt["ok"], attempt)
                self.assertIsNone(attempt["error_class"])
                self.assertEqual(attempt["http_status"], 404)
                start = [row for row in allowed if row["type"] == "probe_start"][0]
                self.assertEqual(start["config"]["allow_status"], [404])
            finally:
                server.close()

    def test_allow_status_accepts_only_http_status_codes(self) -> None:
        self.assertEqual(probe._http_status("100"), 100)
        self.assertEqual(probe._http_status("404"), 404)
        self.assertEqual(probe._http_status("599"), 599)
        for raw in ("99", "600", "not-a-status", ""):
            with self.assertRaises(argparse.ArgumentTypeError):
                probe._http_status(raw)

    def test_icmp_is_reported_separately(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            ping = root / "ping"
            ping.write_text(
                "#!/bin/sh\n"
                "echo '1 packets transmitted, 1 received, 0% packet loss, time 0ms'\n"
                "echo 'rtt min/avg/max/mdev = 0.100/0.200/0.300/0.010 ms'\n"
            )
            os.chmod(ping, 0o700)
            with mock.patch.dict(os.environ, {"PATH": str(root) + ":" + os.environ.get("PATH", "")}):
                result = probe._ping("127.0.0.1", 1.0)
            self.assertEqual(result["status"], "ok")
            self.assertEqual(result["loss_percent"], 0.0)
            self.assertEqual(result["rtt_avg_ms"], 0.2)
            ping.write_text("#!/bin/sh\necho '1 packets transmitted, 0 received, 100% packet loss, time 0ms'\n")
            with mock.patch.dict(os.environ, {"PATH": str(root) + ":" + os.environ.get("PATH", "")}):
                result = probe._ping("127.0.0.1", 1.0)
            self.assertEqual(result["status"], "loss")
            self.assertEqual(result["loss_percent"], 100.0)


class TcpInfoTest(unittest.TestCase):
    def test_tcp_info_is_advisory(self) -> None:
        server = TcpServer()
        try:
            sock = socket.create_connection(("127.0.0.1", server.port), timeout=1)
            try:
                info = probe.tcp_info(sock)
                if info is not None:
                    self.assertIn("total_retransmits", info)
                    self.assertGreaterEqual(info["total_retransmits"], 0)
            finally:
                sock.close()
        finally:
            server.close()


if __name__ == "__main__":
    unittest.main()
