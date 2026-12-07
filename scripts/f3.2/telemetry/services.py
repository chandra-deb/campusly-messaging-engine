"""Read-only PostgreSQL and Redis sampling for one role-local host.

Both services are reached over a loopback endpoint or a local Unix socket.  A
credential DSN/URL is read from a private env file (or a named process
environment variable), never from argv, logs or evidence records.  The
PostgreSQL client forces a read-only session and never selects query text.
Redis uses ``INFO`` and ``PUBSUB NUMSUB`` only.  Room and statement identifiers
are replaced by synthetic aliases before a metric is emitted.
"""

from __future__ import annotations

import hashlib
import ipaddress
import os
import re
import shutil
import socket
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping
from urllib.parse import parse_qs, unquote, urlsplit

from schema import error, metric

ROOM_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9:._-]{0,199}$")
PG_DSN_SCHEMES = {"postgres", "postgresql"}
REDIS_SCHEMES = {"redis"}
SSLMODES = {"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}
REDIS_INFO_FIELDS = (
    "connected_clients",
    "blocked_clients",
    "tracking_clients",
    "used_memory",
    "used_memory_rss",
    "used_memory_peak",
    "used_memory_dataset",
    "mem_fragmentation_ratio",
    "total_commands_processed",
    "instantaneous_ops_per_sec",
    "pubsub_channels",
    "pubsub_patterns",
    "keyspace_hits",
    "keyspace_misses",
    "rejected_connections",
    "total_net_input_bytes",
    "total_net_output_bytes",
    "expired_keys",
    "evicted_keys",
    "total_connections_received",
    "sync_full",
    "sync_partial_ok",
    "sync_partial_err",
    "uptime_in_seconds",
    "latest_fork_usec",
)
REDIS_COUNTERS = frozenset(
    {
        "total_commands_processed",
        "keyspace_hits",
        "keyspace_misses",
        "rejected_connections",
        "total_net_input_bytes",
        "total_net_output_bytes",
        "expired_keys",
        "evicted_keys",
        "total_connections_received",
        "sync_full",
        "sync_partial_ok",
        "sync_partial_err",
    }
)
DB_COUNTERS = (
    ("xact_commit", "pg_db_xact_commit_total", "count"),
    ("xact_rollback", "pg_db_xact_rollback_total", "count"),
    ("blks_read", "pg_db_blocks_read_total", "blocks"),
    ("blks_hit", "pg_db_blocks_hit_total", "blocks"),
    ("tup_returned", "pg_db_tuples_returned_total", "count"),
    ("tup_fetched", "pg_db_tuples_fetched_total", "count"),
    ("tup_inserted", "pg_db_tuples_inserted_total", "count"),
    ("tup_updated", "pg_db_tuples_updated_total", "count"),
    ("tup_deleted", "pg_db_tuples_deleted_total", "count"),
    ("temp_files", "pg_db_temp_files_total", "count"),
    ("temp_bytes", "pg_db_temp_bytes_total", "bytes"),
    ("deadlocks", "pg_db_deadlocks_total", "count"),
    ("blk_read_time", "pg_db_block_read_time_ms_total", "ms"),
    ("blk_write_time", "pg_db_block_write_time_ms_total", "ms"),
)
BG_FIELDS = (
    "checkpoints_timed",
    "checkpoints_req",
    "checkpoint_write_time",
    "checkpoint_sync_time",
    "buffers_checkpoint",
    "buffers_clean",
    "maxwritten_clean",
    "buffers_backend",
    "buffers_backend_fsync",
    "buffers_alloc",
)
WAL_FIELDS = (
    "wal_records",
    "wal_fpi",
    "wal_bytes",
    "wal_buffers_full",
    "wal_write_time",
    "wal_sync_time",
)
STMT_FIELDS = (
    "calls",
    "rows",
    "total_exec_time",
    "mean_exec_time",
    "shared_blks_hit",
    "shared_blks_read",
    "shared_blks_dirtied",
    "shared_blks_written",
    "temp_blks_read",
    "temp_blks_written",
)


class ServiceConfigError(Exception):
    def __init__(self, category: str) -> None:
        super().__init__(category)
        self.category = category


class RedisError(Exception):
    def __init__(self, category: str, *, errno_name: str | None = None) -> None:
        super().__init__(category)
        self.category = category
        self.errno_name = errno_name


def _loopback(host: str) -> bool:
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return host.lower() == "localhost"
    return address.is_loopback


@dataclass(frozen=True)
class PgConfig:
    user: str
    password: str
    host: str
    port: int
    database: str
    sslmode: str | None
    connect_timeout: int

    def __repr__(self) -> str:
        return (
            f"PgConfig(user={self.user!r}, host={self.host!r}, port={self.port}, "
            f"database={self.database!r}, sslmode={self.sslmode!r})"
        )


@dataclass(frozen=True)
class RedisConfig:
    host: str
    port: int
    database: int
    username: str | None
    password: str

    def __repr__(self) -> str:
        return (
            f"RedisConfig(host={self.host!r}, port={self.port}, "
            f"database={self.database}, username={self.username!r})"
        )


def parse_pg_dsn(raw: str) -> PgConfig:
    try:
        parsed = urlsplit(raw)
    except ValueError as exc:
        raise ServiceConfigError("pg_dsn_invalid") from exc
    if parsed.scheme not in PG_DSN_SCHEMES:
        raise ServiceConfigError("pg_dsn_scheme")
    if parsed.fragment:
        raise ServiceConfigError("pg_dsn_fragment")
    query = parse_qs(parsed.query, keep_blank_values=True)
    for key in query:
        if key not in ("host", "port", "sslmode", "connect_timeout", "dbname"):
            raise ServiceConfigError("pg_dsn_query")
    if "password" in query:
        raise ServiceConfigError("pg_dsn_password_in_query")
    user = unquote(parsed.username or "")
    password = unquote(parsed.password or "")
    if not user:
        raise ServiceConfigError("pg_dsn_user")
    path_database = unquote(parsed.path.lstrip("/"))
    query_database = query.get("dbname", [None])[-1]
    if parsed.path.count("/") > 1 or (path_database and "/" in path_database):
        raise ServiceConfigError("pg_dsn_database")
    if path_database and query_database and path_database != query_database:
        raise ServiceConfigError("pg_dsn_database_conflict")
    database = path_database or query_database or ""
    if not database:
        raise ServiceConfigError("pg_dsn_database")
    host = parsed.hostname
    if host is None and "host" in query:
        host = query["host"][-1]
    if not host:
        raise ServiceConfigError("pg_dsn_host")
    if "host" in query and parsed.hostname and query["host"][-1] != parsed.hostname:
        raise ServiceConfigError("pg_dsn_host_conflict")
    try:
        port = parsed.port if parsed.port is not None else int(query.get("port", ["5432"])[-1])
    except (TypeError, ValueError):
        raise ServiceConfigError("pg_dsn_port") from None
    if not 1 <= port <= 65535:
        raise ServiceConfigError("pg_dsn_port")
    sslmode = query.get("sslmode", [None])[-1]
    if sslmode is not None and sslmode not in SSLMODES:
        raise ServiceConfigError("pg_dsn_sslmode")
    try:
        connect_timeout = int(query.get("connect_timeout", ["5"])[-1])
    except (TypeError, ValueError):
        raise ServiceConfigError("pg_dsn_connect_timeout") from None
    if not 1 <= connect_timeout <= 10:
        raise ServiceConfigError("pg_dsn_connect_timeout")
    if not host.startswith("/") and not _loopback(host):
        raise ServiceConfigError("pg_dsn_not_loopback")
    if host.startswith("/") and not host.startswith(("/var/run/", "/run/", "/tmp/")):
        raise ServiceConfigError("pg_dsn_socket_path")
    return PgConfig(
        user=user,
        password=password,
        host=host,
        port=port,
        database=database,
        sslmode=sslmode,
        connect_timeout=connect_timeout,
    )


def parse_redis_url(raw: str) -> RedisConfig:
    try:
        parsed = urlsplit(raw)
    except ValueError as exc:
        raise ServiceConfigError("redis_url_invalid") from exc
    if parsed.scheme != "redis":
        raise ServiceConfigError("redis_url_scheme")
    if parsed.query or parsed.fragment:
        raise ServiceConfigError("redis_url_query")
    host = parsed.hostname
    if not host:
        raise ServiceConfigError("redis_url_host")
    if not _loopback(host):
        raise ServiceConfigError("redis_url_not_loopback")
    try:
        port = parsed.port or 6379
    except ValueError as exc:
        raise ServiceConfigError("redis_url_port") from exc
    if not 1 <= port <= 65535:
        raise ServiceConfigError("redis_url_port")
    database = 0
    path = parsed.path.lstrip("/")
    if path:
        try:
            database = int(path)
        except ValueError as exc:
            raise ServiceConfigError("redis_url_database") from exc
        if not 0 <= database <= 15:
            raise ServiceConfigError("redis_url_database")
    username = unquote(parsed.username) if parsed.username is not None else None
    password = unquote(parsed.password or "")
    if username is not None and not password:
        raise ServiceConfigError("redis_url_password")
    if not password:
        raise ServiceConfigError("redis_url_password")
    return RedisConfig(
        host=host,
        port=port,
        database=database,
        username=username,
        password=password,
    )


def load_service_credentials(
    env_file: Path | None,
    *,
    pg_var: str = "F3_PG_DSN",
    redis_var: str = "F3_REDIS_URL",
    environ: Mapping[str, str] | None = None,
) -> tuple[str | None, str | None, list[dict[str, Any]]]:
    """Load DSN/URL strings without exposing values or the credential path."""

    errors: list[dict[str, Any]] = []
    if env_file is not None:
        from schema import load_private_env

        values, category = load_private_env(env_file)
        if category:
            errors.append(error("services", category))
            return None, None, errors
    else:
        values = dict(os.environ if environ is None else environ)
    pg = values.get(pg_var) or None
    redis = values.get(redis_var) or None
    if pg is None:
        errors.append(error("services", "pg_config_missing", detail=pg_var))
    if redis is None:
        errors.append(error("services", "redis_config_missing", detail=redis_var))
    return pg, redis, errors


class PostgresSource:
    """Read-only PostgreSQL counters with statement fingerprint aliases."""

    def __init__(
        self,
        config: PgConfig,
        *,
        psql: str | None = None,
        statement_limit: int = 50,
        timeout: float = 5.0,
    ) -> None:
        if not 1 <= statement_limit <= 200:
            raise ValueError("statement limit must be in 1..200")
        if not 0.5 <= timeout <= 30:
            raise ValueError("psql timeout is out of bounds")
        self.config = config
        self.psql = psql or shutil.which("psql")
        if self.psql and "/" in self.psql and not Path(self.psql).is_file():
            self.psql = None
        self.statement_limit = statement_limit
        self.timeout = timeout
        self.version = 0
        self.has_statements = False
        self.available = False

    def _psql(self, sql: str) -> tuple[int, str]:
        if not self.psql:
            raise ServiceConfigError("psql_missing")
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "LANG": "C",
            "LC_ALL": "C",
            "TZ": "UTC",
            "PGAPPNAME": "f3.2-telemetry",
            "PGCONNECT_TIMEOUT": str(self.config.connect_timeout),
            "PGOPTIONS": (
                "-c default_transaction_read_only=on "
                "-c statement_timeout=5000 "
                "-c lock_timeout=1000 "
                "-c idle_in_transaction_session_timeout=5000"
            ),
        }
        if self.config.password:
            env["PGPASSWORD"] = self.config.password
        if self.config.sslmode:
            env["PGSSLMODE"] = self.config.sslmode
        command = [
            self.psql,
            "-X",
            "-q",
            "-A",
            "-t",
            "-F",
            "|",
            "-v",
            "ON_ERROR_STOP=0",
            "-h",
            self.config.host,
            "-p",
            str(self.config.port),
            "-U",
            self.config.user,
            "-d",
            self.config.database,
        ]
        try:
            completed = subprocess.run(
                command,
                input=sql,
                text=True,
                capture_output=True,
                timeout=self.timeout,
                env=env,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise ServiceConfigError("psql_timeout") from None
        except (OSError, subprocess.SubprocessError):
            raise ServiceConfigError("psql_exec") from None
        output = completed.stdout
        if len(output) > 4 * 1024 * 1024:
            raise ServiceConfigError("psql_output_too_large")
        return completed.returncode, output

    def initialize(self) -> list[dict[str, Any]]:
        if not self.psql:
            return [error("pg", "psql_missing")]
        sql = (
            "SELECT current_setting('server_version_num') || '|' || "
            "(SELECT count(*) FROM pg_extension WHERE extname = 'pg_stat_statements');\n"
        )
        try:
            code, output = self._psql(sql)
        except ServiceConfigError as exc:
            return [error("pg", exc.category)]
        rows = [line for line in output.splitlines() if line.strip()]
        if code != 0 or not rows or "|" not in rows[-1]:
            return [error("pg", "pg_unavailable", detail="initialize")]
        parts = rows[-1].split("|")
        try:
            self.version = int(parts[0])
            self.has_statements = int(parts[1]) > 0
        except (TypeError, ValueError, IndexError):
            return [error("pg", "pg_version_parse")]
        if self.version < 130000:
            self.has_statements = False
        self.available = True
        return []

    def _sql(self) -> str:
        db_columns = ", ".join(field for field, _, _ in DB_COUNTERS)
        statements = [
            "SELECT 'db', " + db_columns + " FROM pg_stat_database WHERE datname = current_database();",
            "SELECT 'db_size', pg_database_size(current_database());",
            (
                "SELECT 'wait', coalesce(wait_event_type, 'none'), coalesce(wait_event, 'none'), "
                "coalesce(state, 'unknown'), coalesce(backend_type, 'unknown'), count(*) "
                "FROM pg_stat_activity WHERE pid <> pg_backend_pid() "
                "GROUP BY coalesce(wait_event_type, 'none'), coalesce(wait_event, 'none'), "
                "coalesce(state, 'unknown'), coalesce(backend_type, 'unknown');"
            ),
        ]
        if self.version >= 170000:
            statements.append(
                "SELECT 'bg17', buffers_clean, maxwritten_clean, buffers_alloc "
                "FROM pg_stat_bgwriter;"
            )
            statements.append(
                "SELECT 'checkpointer', num_timed, num_requested, write_time, sync_time, "
                "buffers_written FROM pg_stat_checkpointer;"
            )
        else:
            statements.append(
                "SELECT 'bg', " + ", ".join(BG_FIELDS) + " FROM pg_stat_bgwriter;"
            )
        if self.version >= 140000:
            statements.append(
                "SELECT 'wal', " + ", ".join(WAL_FIELDS) + " FROM pg_stat_wal;"
            )
        if self.has_statements:
            statements.append(
                "SELECT 'stmt_meta', count(*) FROM pg_extension "
                "WHERE extname = 'pg_stat_statements';"
            )
            statements.append(
                "SELECT 'stmt_total', count(*), coalesce(sum(calls), 0), "
                "coalesce(sum(total_exec_time), 0) FROM pg_stat_statements;"
            )
            statements.append(
                "SELECT 'stmt', queryid, "
                + ", ".join(STMT_FIELDS)
                + " FROM pg_stat_statements WHERE queryid IS NOT NULL "
                "ORDER BY total_exec_time DESC LIMIT "
                + str(self.statement_limit)
                + ";"
            )
        return "\n".join(statements) + "\n"

    def _alias(self, queryid: str) -> str:
        return "stmt_" + hashlib.sha256(queryid.encode("utf-8")).hexdigest()[:12]

    def collect(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        if not self.available:
            return [], []
        metrics: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        try:
            code, output = self._psql(self._sql())
        except ServiceConfigError as exc:
            return [], [error("pg", exc.category)]
        if code != 0:
            errors.append(error("pg", "psql_exit", detail=f"code_{code}"))
        sections: set[str] = set()
        for line in output.splitlines():
            if not line or "|" not in line:
                continue
            parts = line.split("|")
            section = parts[0]
            sections.add(section)
            try:
                if section == "db" and len(parts) == len(DB_COUNTERS) + 1:
                    for index, (_, name, unit) in enumerate(DB_COUNTERS, start=1):
                        value = float(parts[index]) if unit == "ms" else int(float(parts[index]))
                        metrics.append(
                            metric(
                                "pg",
                                name,
                                value,
                                kind="counter",
                                unit=unit,
                                labels={"database": "current"},
                            )
                        )
                elif section == "db_size" and len(parts) == 2:
                    metrics.append(
                        metric(
                            "pg",
                            "pg_db_size_bytes",
                            int(float(parts[1])),
                            labels={"database": "current"},
                            unit="bytes",
                        )
                    )
                elif section == "wait" and len(parts) == 6:
                    metrics.append(
                        metric(
                            "pg",
                            "pg_wait_backends",
                            int(float(parts[5])),
                            labels={
                                "wait_event_type": parts[1],
                                "wait_event": parts[2],
                                "state": parts[3],
                                "backend_type": parts[4],
                            },
                            unit="count",
                        )
                    )
                elif section == "bg" and len(parts) == len(BG_FIELDS) + 1:
                    for index, field in enumerate(BG_FIELDS, start=1):
                        unit = "ms" if field.endswith("_time") else "count"
                        value = float(parts[index]) if field.endswith("_time") else int(float(parts[index]))
                        metrics.append(
                            metric(
                                "pg",
                                f"pg_bg_{field}_total",
                                value,
                                kind="counter",
                                unit=unit,
                            )
                        )
                elif section == "bg17" and len(parts) == 4:
                    for index, field in enumerate(
                        ("buffers_clean", "maxwritten_clean", "buffers_alloc"), start=1
                    ):
                        metrics.append(
                            metric(
                                "pg",
                                f"pg_bg_{field}_total",
                                int(float(parts[index])),
                                kind="counter",
                                unit="count",
                            )
                        )
                elif section == "checkpointer" and len(parts) == 6:
                    for index, field in enumerate(
                        ("num_timed", "num_requested", "write_time", "sync_time", "buffers_written"),
                        start=1,
                    ):
                        unit = "ms" if field.endswith("_time") else "count"
                        value = float(parts[index]) if field.endswith("_time") else int(float(parts[index]))
                        metrics.append(
                            metric(
                                "pg",
                                f"pg_checkpointer_{field}_total",
                                value,
                                kind="counter",
                                unit=unit,
                            )
                        )
                elif section == "wal" and len(parts) == len(WAL_FIELDS) + 1:
                    for index, field in enumerate(WAL_FIELDS, start=1):
                        unit = "bytes" if field == "wal_bytes" else (
                            "ms" if field.endswith("_time") else "count"
                        )
                        value = float(parts[index]) if field.endswith("_time") else int(float(parts[index]))
                        metrics.append(
                            metric(
                                "pg",
                                f"pg_wal_{field}_total",
                                value,
                                kind="counter",
                                unit=unit,
                            )
                        )
                elif section == "stmt_meta" and len(parts) == 2:
                    metrics.append(
                        metric("pg", "pg_statements_available", 1, unit="count")
                    )
                elif section == "stmt_total" and len(parts) == 4:
                    metrics.append(
                        metric(
                            "pg",
                            "pg_statements_entries",
                            int(float(parts[1])),
                            unit="count",
                        )
                    )
                    metrics.append(
                        metric(
                            "pg",
                            "pg_statements_calls_total",
                            int(float(parts[2])),
                            kind="counter",
                            unit="count",
                        )
                    )
                    metrics.append(
                        metric(
                            "pg",
                            "pg_statements_exec_time_ms_total",
                            float(parts[3]),
                            kind="counter",
                            unit="ms",
                        )
                    )
                elif section == "stmt" and len(parts) == len(STMT_FIELDS) + 2:
                    alias = self._alias(parts[1])
                    for index, field in enumerate(STMT_FIELDS, start=2):
                        if field in ("total_exec_time", "mean_exec_time"):
                            name = f"pg_statement_{field}_ms"
                            unit = "ms"
                            kind = "counter" if field == "total_exec_time" else "gauge"
                        else:
                            name = f"pg_statement_{field}_total"
                            unit = "count"
                            kind = "counter"
                        metrics.append(
                            metric(
                                "pg",
                                name,
                                float(parts[index]),
                                kind=kind,
                                unit=unit,
                                labels={"stmt_alias": alias},
                            )
                        )
            except (TypeError, ValueError, IndexError):
                errors.append(error("pg", "row_parse", detail=section))
        expected = {"db", "db_size", "wait"}
        if self.version >= 170000:
            expected.update({"bg17", "checkpointer"})
        else:
            expected.add("bg")
        if self.version >= 140000:
            expected.add("wal")
        if self.has_statements:
            expected.update({"stmt_meta", "stmt_total"})
        for missing in sorted(expected - sections):
            errors.append(error("pg", "pg_section_missing", detail=missing))
        return metrics, errors


class _Resp:
    """Minimal bounded RESP2 reader/writer over one socket."""

    def __init__(self, sock: socket.socket, max_bytes: int = 2 * 1024 * 1024) -> None:
        self.sock = sock
        self.file = sock.makefile("rb")
        self.max_bytes = max_bytes
        self.bytes_read = 0

    def close(self) -> None:
        try:
            self.file.close()
        finally:
            self.sock.close()

    def _read(self, amount: int) -> bytes:
        try:
            data = self.file.read(amount)
        except socket.timeout:
            raise RedisError("redis_timeout") from None
        except OSError as exc:
            raise RedisError("redis_transport", errno_name=_errno_name(exc)) from None
        if data is None or len(data) != amount:
            raise RedisError("redis_protocol")
        self.bytes_read += len(data)
        if self.bytes_read > self.max_bytes:
            raise RedisError("redis_response_too_large")
        return data

    def _line(self) -> bytes:
        try:
            data = self.file.readline(65537)
        except socket.timeout:
            raise RedisError("redis_timeout") from None
        except OSError as exc:
            raise RedisError("redis_transport", errno_name=_errno_name(exc)) from None
        if not data or len(data) > 65536 or not data.endswith(b"\r\n"):
            raise RedisError("redis_protocol")
        self.bytes_read += len(data)
        if self.bytes_read > self.max_bytes:
            raise RedisError("redis_response_too_large")
        return data[:-2]

    def command(self, *parts: str) -> Any:
        encoded = [str(part).encode("utf-8") for part in parts]
        payload = [f"*{len(encoded)}\r\n".encode()]
        for item in encoded:
            payload.append(f"${len(item)}\r\n".encode())
            payload.append(item + b"\r\n")
        try:
            self.sock.sendall(b"".join(payload))
        except socket.timeout:
            raise RedisError("redis_timeout") from None
        except OSError as exc:
            raise RedisError("redis_transport", errno_name=_errno_name(exc)) from None
        return self._reply()

    def _reply(self, depth: int = 0) -> Any:
        if depth > 3:
            raise RedisError("redis_protocol")
        prefix = self._read(1)
        line = self._line()
        if prefix == b"+":
            return line.decode("utf-8", "replace")
        if prefix == b"-":
            first = line.decode("utf-8", "replace").split(" ", 1)[0].lower()
            category = {
                "noauth": "redis_noauth",
                "wrongpass": "redis_wrongpass",
                "noperm": "redis_noperm",
                "err": "redis_command",
            }.get(first, "redis_error")
            raise RedisError(category)
        if prefix == b":":
            try:
                return int(line)
            except ValueError:
                raise RedisError("redis_protocol") from None
        if prefix == b"$":
            try:
                length = int(line)
            except ValueError:
                raise RedisError("redis_protocol") from None
            if length == -1:
                return None
            if length < 0 or length > self.max_bytes:
                raise RedisError("redis_protocol")
            data = self._read(length)
            if self._read(2) != b"\r\n":
                raise RedisError("redis_protocol")
            return data.decode("utf-8", "replace")
        if prefix == b"*":
            try:
                count = int(line)
            except ValueError:
                raise RedisError("redis_protocol") from None
            if count == -1:
                return None
            if count < 0 or count > 10000:
                raise RedisError("redis_protocol")
            return [self._reply(depth + 1) for _ in range(count)]
        raise RedisError("redis_protocol")


def _errno_name(exc: BaseException) -> str | None:
    from schema import errno_name

    return errno_name(exc)


class RedisSource:
    def __init__(self, config: RedisConfig, *, timeout: float = 2.0) -> None:
        if not 0.2 <= timeout <= 10:
            raise ValueError("redis timeout is out of bounds")
        self.config = config
        self.timeout = timeout

    def _connect(self) -> _Resp:
        try:
            sock = socket.create_connection(
                (self.config.host, self.config.port), timeout=self.timeout
            )
        except socket.timeout:
            raise RedisError("redis_timeout") from None
        except OSError as exc:
            raise RedisError("redis_transport", errno_name=_errno_name(exc)) from None
        sock.settimeout(self.timeout)
        reader = _Resp(sock)
        try:
            if self.config.password:
                if self.config.username:
                    reader.command("AUTH", self.config.username, self.config.password)
                else:
                    reader.command("AUTH", self.config.password)
            if self.config.database:
                reader.command("SELECT", str(self.config.database))
        except RedisError:
            reader.close()
            raise
        return reader

    def collect(
        self, rooms: Iterable[str]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        metrics: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        room_list = list(rooms)
        try:
            reader = self._connect()
        except RedisError as exc:
            return [], [
                error("redis", exc.category, errno_name=exc.errno_name)
            ]
        try:
            info = reader.command("INFO")
            if not isinstance(info, str):
                raise RedisError("redis_protocol")
            for line in info.splitlines():
                if ":" not in line or line.startswith("#"):
                    continue
                key, raw = line.split(":", 1)
                if key not in REDIS_INFO_FIELDS:
                    continue
                try:
                    value = float(raw)
                except ValueError:
                    continue
                if value != value or value in (float("inf"), float("-inf")):
                    continue
                metrics.append(
                    metric(
                        "redis",
                        f"redis_{key}",
                        value,
                        kind="counter" if key in REDIS_COUNTERS else "gauge",
                    )
                )
            if room_list:
                counts: dict[str, int] = {}
                for start in range(0, len(room_list), 128):
                    chunk = room_list[start : start + 128]
                    reply = reader.command("PUBSUB", "NUMSUB", *chunk)
                    if not isinstance(reply, list) or len(reply) != 2 * len(chunk):
                        raise RedisError("redis_numsub_protocol")
                    for index in range(0, len(reply), 2):
                        name = reply[index]
                        value = reply[index + 1]
                        if not isinstance(name, str) or not isinstance(value, int):
                            raise RedisError("redis_numsub_protocol")
                        counts[name] = value
                total = 0
                zero = 0
                peak = 0
                for index, room in enumerate(room_list, start=1):
                    count = counts.get(room)
                    if count is None:
                        errors.append(error("redis", "redis_numsub_missing"))
                        continue
                    total += count
                    zero += 1 if count == 0 else 0
                    peak = max(peak, count)
                    metrics.append(
                        metric(
                            "redis",
                            "redis_pubsub_numsub",
                            count,
                            labels={"room_alias": f"room_{index:04d}"},
                            unit="count",
                        )
                    )
                metrics.append(
                    metric("redis", "redis_pubsub_numsub_rooms", len(room_list), unit="count")
                )
                metrics.append(
                    metric("redis", "redis_pubsub_numsub_total", total, unit="count")
                )
                metrics.append(
                    metric("redis", "redis_pubsub_numsub_zero", zero, unit="count")
                )
                metrics.append(
                    metric("redis", "redis_pubsub_numsub_max", peak, unit="count")
                )
            else:
                metrics.append(
                    metric("redis", "redis_pubsub_numsub_rooms", 0, unit="count")
                )
        except RedisError as exc:
            errors.append(error("redis", exc.category, errno_name=exc.errno_name))
        finally:
            reader.close()
        return metrics, errors


def load_rooms(path: Path, *, max_rooms: int = 1000) -> tuple[list[str], list[dict[str, Any]]]:
    errors: list[dict[str, Any]] = []
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return [], [error("redis", "rooms_file_unreadable")]
    rooms: list[str] = []
    seen: set[str] = set()
    for line in text.splitlines():
        value = line.strip()
        if not value or value.startswith("#"):
            continue
        if not ROOM_ID.fullmatch(value):
            errors.append(error("redis", "room_id_invalid"))
            continue
        if value in seen:
            errors.append(error("redis", "room_id_duplicate"))
            continue
        seen.add(value)
        rooms.append(value)
        if len(rooms) > max_rooms:
            return [], [error("redis", "rooms_too_many")]
    if not rooms:
        errors.append(error("redis", "rooms_empty"))
    return rooms, errors
