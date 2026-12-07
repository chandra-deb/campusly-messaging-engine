from __future__ import annotations

import http.server
import sys
import tempfile
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import prometheus  # noqa: E402


class ParseTest(unittest.TestCase):
    def test_labels_types_and_escapes(self) -> None:
        text = """
# HELP messaging_requests_total requests
# TYPE messaging_requests_total counter
messaging_requests_total{route="/v1/messages",method="GET"} 12
messaging_ws_connections_active 3
messaging_ws_histogram_bucket{le="0.1",state="ok"} 7
# TYPE messaging_latency gauge
messaging_latency{quantile="0.5"} 0.25
"""
        samples, stats = prometheus.parse_prometheus(text)
        self.assertEqual(len(samples), 4)
        self.assertEqual(stats["unparsed"], 0)
        self.assertEqual(samples[0][1], {"route": "/v1/messages", "method": "GET"})
        self.assertEqual(stats["types"]["messaging_requests_total"], "counter")
        metrics, converted = prometheus.convert_samples(
            "ops:api", samples, prefixes=("messaging_",)
        )
        self.assertEqual(converted["dropped_labels"], 0)
        self.assertEqual(metrics[0]["kind"], "counter")
        self.assertEqual(metrics[0]["labels"]["route"], "/v1/messages")
        # Unknown label keys are dropped, not emitted.
        metrics, converted = prometheus.convert_samples(
            "ops:api",
            [("messaging_x", {"instance": "10.0.0.1", "state": "ok"}, 1.0)],
            prefixes=("messaging_",),
        )
        self.assertEqual(metrics[0]["labels"], {"state": "ok"})
        self.assertEqual(converted["dropped_labels"], 1)

    def test_drops_nonfinite_and_nonprefix(self) -> None:
        samples, stats = prometheus.parse_prometheus("a 1\nb +Inf\nc NaN\nd 2\n")
        self.assertEqual([sample[0] for sample in samples], ["a", "d"])
        self.assertEqual(stats["nonfinite"], 2)
        metrics, converted = prometheus.convert_samples("ops:api", samples, prefixes=("a",))
        self.assertEqual(len(metrics), 1)
        self.assertEqual(converted["dropped_metrics"], 1)

    def test_unparsed_lines_are_counted(self) -> None:
        samples, stats = prometheus.parse_prometheus("bad line\nworse\n")
        self.assertEqual(len(samples), 0)
        self.assertEqual(stats["unparsed"], 2)

    def test_label_escapes(self) -> None:
        labels = prometheus.parse_labels(r'route="/a",note="x\\y\"z"')
        self.assertEqual(labels["route"], "/a")
        self.assertEqual(labels["note"], 'x\\y"z')

    def test_histogram_and_summary_derivatives_are_counters(self) -> None:
        text = """
# TYPE messaging_latency_seconds histogram
messaging_latency_seconds_bucket{le="0.1",route="/v1/messages",method="POST",status="200",container="api"} 5
messaging_latency_seconds_sum{route="/v1/messages"} 1.5
messaging_latency_seconds_count{route="/v1/messages"} 9
# TYPE messaging_rpc_seconds summary
messaging_rpc_seconds{quantile="0.5"} 0.2
messaging_rpc_seconds_sum 3.0
messaging_rpc_seconds_count 4
# TYPE messaging_queue_depth gauge
messaging_queue_depth{kind="outbox",role="api"} 7
# TYPE messaging_jobs_total counter
messaging_jobs_total{kind="outbox",container="worker"} 11
"""
        samples, stats = prometheus.parse_prometheus(text)
        self.assertEqual(stats["unparsed"], 0)
        metrics, _converted = prometheus.convert_samples(
            "ops:api", samples, prefixes=("messaging_",), types=stats["types"]
        )
        by_name = {entry["name"]: entry for entry in metrics}
        for name in (
            "messaging_latency_seconds_bucket",
            "messaging_latency_seconds_sum",
            "messaging_latency_seconds_count",
            "messaging_rpc_seconds_sum",
            "messaging_rpc_seconds_count",
            "messaging_jobs_total",
        ):
            self.assertEqual(by_name[name]["kind"], "counter", name)
        self.assertEqual(by_name["messaging_rpc_seconds"]["kind"], "gauge")
        self.assertEqual(by_name["messaging_queue_depth"]["kind"], "gauge")
        # The label filter keeps every dashboard dimension we rely on.
        self.assertEqual(
            by_name["messaging_latency_seconds_bucket"]["labels"],
            {
                "le": "0.1",
                "route": "/v1/messages",
                "method": "POST",
                "status": "200",
                "container": "api",
            },
        )
        self.assertEqual(
            by_name["messaging_queue_depth"]["labels"], {"kind": "outbox", "role": "api"}
        )
        self.assertEqual(
            by_name["messaging_jobs_total"]["labels"],
            {"kind": "outbox", "container": "worker"},
        )

    def test_undeclared_derivative_suffixes(self) -> None:
        samples, stats = prometheus.parse_prometheus(
            "messaging_orphan_sum 1\nmessaging_bare_count 2\nmessaging_legacy_bucket 3\n"
        )
        metrics, _converted = prometheus.convert_samples(
            "ops:api", samples, prefixes=("messaging_",), types=stats["types"]
        )
        kinds = {entry["name"]: entry["kind"] for entry in metrics}
        self.assertEqual(kinds["messaging_orphan_sum"], "gauge")
        self.assertEqual(kinds["messaging_bare_count"], "gauge")
        # Buckets without a TYPE line keep the historical counter treatment.
        self.assertEqual(kinds["messaging_legacy_bucket"], "counter")


class UrlTest(unittest.TestCase):
    def test_loopback_only(self) -> None:
        target = prometheus.validate_ops_url("api", "http://127.0.0.1:8093/metrics")
        self.assertEqual(target.alias, "api")
        self.assertEqual(target.path, "/metrics")
        self.assertEqual(prometheus.validate_ops_url("api", "http://localhost:1/").host, "localhost")
        with self.assertRaises(prometheus.OpsError):
            prometheus.validate_ops_url("api", "http://10.0.0.2:8093/metrics")
        with self.assertRaises(prometheus.OpsError):
            prometheus.validate_ops_url("api", "http://127.0.0.1:8093/metrics?token=x")
        with self.assertRaises(prometheus.OpsError):
            prometheus.validate_ops_url("api", "ftp://127.0.0.1/metrics")

    def test_target_public_has_no_host(self) -> None:
        target = prometheus.validate_ops_url("api", "http://127.0.0.1:8093/metrics")
        public = target.public()
        self.assertNotIn("host", public)
        self.assertNotIn("127.0.0.1", str(public))


class _Handler(http.server.BaseHTTPRequestHandler):
    status = 200
    body = b"messaging_requests_total 5\n"

    def do_GET(self) -> None:  # noqa: N802
        self.send_response(self.status)
        self.send_header("Content-Length", str(len(self.body)))
        self.end_headers()
        self.wfile.write(self.body)

    def log_message(self, *_args: object) -> None:
        return


class FetchTest(unittest.TestCase):
    def _server(self, status: int, body: bytes) -> tuple[http.server.HTTPServer, int]:
        handler = type("Handler", (_Handler,), {"status": status, "body": body})
        server = http.server.HTTPServer(("127.0.0.1", 0), handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        return server, server.server_address[1]

    def test_fetch_and_truncate(self) -> None:
        server, port = self._server(200, b"x" * 4096)
        try:
            target = prometheus.validate_ops_url("api", f"http://127.0.0.1:{port}/metrics")
            body, stats = prometheus.fetch_ops(target, max_bytes=1024)
            self.assertEqual(len(body), 1024)
            self.assertTrue(stats["truncated"])
        finally:
            server.shutdown()
            server.server_close()

    def test_non_200_is_sanitized(self) -> None:
        server, port = self._server(503, b"nope")
        try:
            target = prometheus.validate_ops_url("api", f"http://127.0.0.1:{port}/metrics")
            with self.assertRaises(prometheus.OpsError) as raised:
                prometheus.fetch_ops(target)
            self.assertEqual(raised.exception.category, "ops_http_status")
            self.assertEqual(raised.exception.detail, "http_503")
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
