from __future__ import annotations

import json
import os
import socket
import stat
import sys
import tempfile
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import services  # noqa: E402


def write_private(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")
    os.chmod(path, 0o600)


class DsnTest(unittest.TestCase):
    def test_pg_dsn(self) -> None:
        config = services.parse_pg_dsn(
            "postgresql://telemetry:s3cret@127.0.0.1:5544/messaging?sslmode=disable&connect_timeout=3"
        )
        self.assertEqual(config.user, "telemetry")
        self.assertEqual(config.password, "s3cret")
        self.assertEqual(config.port, 5544)
        self.assertEqual(config.database, "messaging")
        self.assertEqual(config.sslmode, "disable")
        self.assertNotIn("s3cret", repr(config))
        socket_config = services.parse_pg_dsn(
            "postgresql://telemetry:s3cret@/messaging?host=/var/run/postgresql"
        )
        self.assertEqual(socket_config.host, "/var/run/postgresql")

    def test_pg_dsn_rejects_public_and_query_password(self) -> None:
        with self.assertRaises(services.ServiceConfigError):
            services.parse_pg_dsn("postgresql://u:p@10.0.0.2:5432/messaging")
        with self.assertRaises(services.ServiceConfigError):
            services.parse_pg_dsn("postgresql://u@127.0.0.1/messaging?password=x")
        with self.assertRaises(services.ServiceConfigError):
            services.parse_pg_dsn("postgresql://u@127.0.0.1:5432/")
        with self.assertRaises(services.ServiceConfigError):
            services.parse_pg_dsn("postgresql://u@127.0.0.1:5432/a/b")

    def test_redis_url(self) -> None:
        config = services.parse_redis_url("redis://monitor:s3cret@127.0.0.1:6380/2")
        self.assertEqual(config.database, 2)
        self.assertNotIn("s3cret", repr(config))
        with self.assertRaises(services.ServiceConfigError):
            services.parse_redis_url("redis://monitor:s3cret@10.0.0.2:6379/0")
        with self.assertRaises(services.ServiceConfigError):
            services.parse_redis_url("redis://monitor:s3cret@127.0.0.1:6379/0?x=1")
        with self.assertRaises(services.ServiceConfigError):
            services.parse_redis_url("redis://127.0.0.1:6379/0")


class CredentialsTest(unittest.TestCase):
    def test_env_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "service.env"
            write_private(
                path,
                "F3_PG_DSN=postgresql://u:p@127.0.0.1:5432/db\n"
                "F3_REDIS_URL=redis://u:p@127.0.0.1:6379/0\n",
            )
            pg, redis, errors = services.load_service_credentials(path)
            self.assertIn("postgresql", pg or "")
            self.assertIn("redis://", redis or "")
            self.assertEqual(errors, [])

    def test_env_file_permissions_are_a_category(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "service.env"
            path.write_text("F3_PG_DSN=x\n")
            os.chmod(path, 0o644)
            pg, redis, errors = services.load_service_credentials(path)
            self.assertIsNone(pg)
            self.assertIsNone(redis)
            self.assertEqual(errors[0]["category"], "credential_file_permissions")
            self.assertNotIn(str(path), json.dumps(errors))

    def test_process_environment(self) -> None:
        pg, redis, errors = services.load_service_credentials(
            None,
            environ={
                "F3_PG_DSN": "postgresql://u:p@127.0.0.1/db",
                "F3_REDIS_URL": "redis://u:p@127.0.0.1:6379/0",
            },
        )
        self.assertIsNotNone(pg)
        self.assertIsNotNone(redis)
        self.assertEqual(errors, [])


class PgSourceTest(unittest.TestCase):
    def _fake_psql(self, directory: Path, rows: list[str]) -> tuple[Path, Path]:
        log = directory / "psql.log.jsonl"
        script = directory / "psql"
        body = f"""#!{sys.executable}
import json, os, sys
sql = sys.stdin.read()
with open({str(log)!r}, "a", encoding="utf-8") as out:
    out.write(json.dumps({{"argv": sys.argv[1:], "env": dict(os.environ), "sql": sql}}) + "\\n")
if "server_version_num" in sql:
    print("150016|1")
else:
    print("\\n".join({rows!r}))
"""
        script.write_text(body, encoding="utf-8")
        os.chmod(script, 0o700)
        return script, log

    def test_collect_uses_read_only_session_and_aliases(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = [
                "db|10|1|20|30|40|50|1|2|3|0|0|0|0.5|0.2",
                "db_size|1048576",
                "wait|Lock|relation|active|client backend|2",
                "bg|1|2|3|4|5|6|7|8|9|10",
                "wal|1|2|3|4|5|6",
                "stmt_meta|1",
                "stmt_total|4|100|250.5",
                "stmt|987654321|10|50|200.5|20.05|1|2|3|4|0|0",
            ]
            script, log = self._fake_psql(root, rows)
            config = services.parse_pg_dsn("postgresql://telemetry:s3cret@127.0.0.1:5432/messaging")
            source = services.PostgresSource(config, psql=str(script))
            self.assertEqual(source.initialize(), [])
            self.assertTrue(source.available)
            self.assertEqual(source.version, 150016)
            metrics, errors = source.collect()
            self.assertEqual(errors, [])
            names = {entry["name"] for entry in metrics}
            self.assertIn("pg_db_xact_commit_total", names)
            self.assertIn("pg_statements_calls_total", names)
            statement = [entry for entry in metrics if entry["name"] == "pg_statement_calls_total"]
            self.assertEqual(len(statement), 1)
            self.assertTrue(statement[0]["labels"]["stmt_alias"].startswith("stmt_"))
            encoded = json.dumps(metrics)
            self.assertNotIn("987654321", encoded)
            self.assertNotIn("s3cret", encoded)
            log_rows = [json.loads(line) for line in log.read_text().splitlines()]
            self.assertEqual(len(log_rows), 2)
            for item in log_rows:
                self.assertNotIn("s3cret", " ".join(item["argv"]))
                self.assertEqual(item["env"]["PGPASSWORD"], "s3cret")
                self.assertNotIn("s3cret", item["sql"])
                self.assertIn("default_transaction_read_only=on", item["env"]["PGOPTIONS"])
                self.assertNotIn("SELECT query,", item["sql"])

    def test_missing_psql_is_an_error_record(self) -> None:
        config = services.parse_pg_dsn("postgresql://telemetry:s3cret@127.0.0.1:5432/messaging")
        source = services.PostgresSource(config, psql="/nonexistent/psql")
        errors = source.initialize()
        self.assertEqual(errors[0]["category"], "psql_missing")
        self.assertFalse(source.available)


class RedisServer:
    def __init__(self, *, info: str, counts: dict[str, int], auth_error: str | None = None) -> None:
        self.info = info
        self.counts = counts
        self.auth_error = auth_error
        self.server = socket.socket()
        self.server.bind(("127.0.0.1", 0))
        self.server.listen(5)
        self.port = self.server.getsockname()[1]
        self.commands: list[list[str]] = []
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.close()

    def _read_line(self, file) -> str:
        return file.readline().decode().rstrip("\r\n")

    def _command(self, file) -> list[str]:
        line = self._read_line(file)
        if not line:
            raise EOFError
        count = int(line[1:])
        parts = []
        for _ in range(count):
            length = int(self._read_line(file)[1:])
            parts.append(file.read(length).decode())
            if file.read(2) != b"\r\n":
                raise ValueError("bad bulk")
        return parts

    def _serve(self) -> None:
        try:
            connection, _ = self.server.accept()
        except OSError:
            return
        with connection:
            file = connection.makefile("rb")
            while True:
                try:
                    parts = self._command(file)
                except (EOFError, ValueError):
                    break
                self.commands.append(parts)
                command = parts[0].upper() if parts else ""
                if command == "AUTH":
                    if self.auth_error:
                        connection.sendall(f"-{self.auth_error} nope\r\n".encode())
                    else:
                        connection.sendall(b"+OK\r\n")
                elif command == "SELECT":
                    connection.sendall(b"+OK\r\n")
                elif command == "INFO":
                    body = self.info.encode()
                    connection.sendall(b"$" + str(len(body)).encode() + b"\r\n" + body + b"\r\n")
                elif command == "PUBSUB":
                    keys = parts[2:]
                    payload = [b"*" + str(2 * len(keys)).encode() + b"\r\n"]
                    for key in keys:
                        encoded = key.encode()
                        payload.append(b"$" + str(len(encoded)).encode() + b"\r\n" + encoded + b"\r\n")
                        payload.append(b":" + str(self.counts.get(key, 0)).encode() + b"\r\n")
                    connection.sendall(b"".join(payload))
                else:
                    connection.sendall(b"-ERR unknown\r\n")
            file.close()


class RedisSourceTest(unittest.TestCase):
    def test_info_and_all_rooms_alias(self) -> None:
        info = (
            "# Stats\r\nconnected_clients:3\r\nused_memory:1024\r\n"
            "total_commands_processed:50\r\npubsub_channels:2\r\nkeyspace_hits:4\r\n"
        )
        server = RedisServer(info=info, counts={"room-a": 2, "room-b": 0})
        try:
            config = services.parse_redis_url(f"redis://monitor:s3cret@127.0.0.1:{server.port}/0")
            metrics, errors = services.RedisSource(config).collect(["room-a", "room-b"])
            self.assertEqual(errors, [])
            encoded = json.dumps(metrics)
            self.assertNotIn("room-a", encoded)
            self.assertNotIn("s3cret", encoded)
            by_name = {}
            for entry in metrics:
                by_name.setdefault(entry["name"], []).append(entry)
            self.assertEqual(len(by_name["redis_pubsub_numsub"]), 2)
            self.assertEqual(
                [entry["labels"]["room_alias"] for entry in by_name["redis_pubsub_numsub"]],
                ["room_0001", "room_0002"],
            )
            self.assertEqual(by_name["redis_pubsub_numsub_total"][0]["value"], 2)
            self.assertEqual(by_name["redis_pubsub_numsub_zero"][0]["value"], 1)
            self.assertEqual(by_name["redis_connected_clients"][0]["value"], 3)
            self.assertEqual(by_name["redis_total_commands_processed"][0]["kind"], "counter")
            self.assertEqual(server.commands[0], ["AUTH", "monitor", "s3cret"])
        finally:
            server.close()

    def test_auth_error_is_sanitized(self) -> None:
        server = RedisServer(info="", counts={}, auth_error="WRONGPASS")
        try:
            config = services.parse_redis_url(f"redis://monitor:s3cret@127.0.0.1:{server.port}/0")
            metrics, errors = services.RedisSource(config).collect([])
            self.assertEqual(metrics, [])
            self.assertEqual(errors[0]["category"], "redis_wrongpass")
            self.assertNotIn("s3cret", json.dumps(errors))
        finally:
            server.close()


class RoomsTest(unittest.TestCase):
    def test_rooms_aliases_are_assigned_later(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "rooms.txt"
            path.write_text("# rooms\nroom-a\nroom-b\nroom-a\nbad id\n")
            rooms, errors = services.load_rooms(path)
            self.assertEqual(rooms, ["room-a", "room-b"])
            self.assertEqual([item["category"] for item in errors], ["room_id_duplicate", "room_id_invalid"])

    def test_empty_rooms_is_an_error(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "rooms.txt"
            path.write_text("# none\n")
            rooms, errors = services.load_rooms(path)
            self.assertEqual(rooms, [])
            self.assertEqual(errors[0]["category"], "rooms_empty")


if __name__ == "__main__":
    unittest.main()
